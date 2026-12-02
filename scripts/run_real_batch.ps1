param([string]$Artifact = 'artifacts/current', [switch]$SkipLoad)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$writerLock = [IO.File]::Open([IO.Path]::GetFullPath("$Artifact/batch-writer.lock"), [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
try {
$manifest = Get-Content -Raw -LiteralPath "$Artifact/source_manifest.json" | ConvertFrom-Json
$config = "$Artifact/config.yml"
function Invoke-Compose {
    & docker compose -f docker-compose.yml -f compose.integration.yaml --profile tools @args
    if ($LASTEXITCODE -ne 0) { throw "Pipeline failed: $args" }
}
if (-not $SkipLoad) {
    Invoke-Compose run --rm pipeline --config $config load-bronze --input "/opt/project/$Artifact/envelopes.jsonl"
}
Invoke-Compose run --rm pipeline --config $config refresh-observed-reference
foreach ($job in @('B1', 'B2', 'B3', 'B4')) {
    Invoke-Compose run --rm spark-job --config $config run --job $job --start $manifest.start --end $manifest.end
}
# Build/scoring at latest observed date; training contains only preceding dates.
foreach ($job in @('B5', 'B6', 'B7')) {
    Invoke-Compose run --rm spark-job --config $config run --job $job --start $manifest.end --end $manifest.end
}
Invoke-Compose run --rm pipeline --config $config publish-latest-baseline --for-date $manifest.end
Invoke-Compose run --rm pipeline --config $config serve --start $manifest.start --end $manifest.end --finalize-start $manifest.end --finalize-end $manifest.end
} finally {
    $writerLock.Dispose()
}
