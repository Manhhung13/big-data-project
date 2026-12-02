param([string]$Artifact = 'artifacts/current', [string]$Start, [string]$End)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$writerLock = [IO.File]::Open([IO.Path]::GetFullPath("$Artifact/batch-writer.lock"), [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
try {
    $manifest = Get-Content -Raw -LiteralPath "$Artifact/source_manifest.json" | ConvertFrom-Json
    if (-not $Start) { $Start = $manifest.start }
    if (-not $End) { $End = $manifest.end }
    $cursor = [datetime]::ParseExact($Start, 'yyyy-MM-dd', [Globalization.CultureInfo]::InvariantCulture)
    $last = [datetime]::ParseExact($End, 'yyyy-MM-dd', [Globalization.CultureInfo]::InvariantCulture)
    if ($cursor -gt $last) { throw 'Start must not be after End' }
    function Invoke-Compose {
        & docker compose -f docker-compose.yml -f compose.integration.yaml --profile tools @args
        if ($LASTEXITCODE -ne 0) { throw "Event backfill failed: $args" }
    }
    Invoke-Compose stop speed
    while ($cursor -le $last) {
        $monthEnd = [datetime]::new($cursor.Year, $cursor.Month, [datetime]::DaysInMonth($cursor.Year, $cursor.Month))
        if ($monthEnd -gt $last) { $monthEnd = $last }
        $lo, $hi = $cursor.ToString('yyyy-MM-dd'), $monthEnd.ToString('yyyy-MM-dd')
        Write-Output "Backfill B5-B7: $lo -> $hi"
        Invoke-Compose run --rm spark-job --config "$Artifact/config.yml" run --from-job B5 --start $lo --end $hi
        $cursor = $monthEnd.AddDays(1)
    }
    Invoke-Compose run --rm pipeline --config "$Artifact/config.yml" serve --start $Start --end $End --only events --finalize-start $Start --finalize-end $End
    @{start=$Start;end=$End;completed_at=(Get-Date).ToUniversalTime().ToString('o');method='B5-B7 in monthly chunks'} | ConvertTo-Json | Set-Content -LiteralPath "$Artifact/event_backfill.json" -Encoding utf8
} finally {
    $writerLock.Dispose()
}
