param(
    [string]$Artifact = 'artifacts/current',
    [string]$Start,
    [string]$End,
    [switch]$NoStart
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$writerLock = [IO.File]::Open([IO.Path]::GetFullPath("$Artifact/batch-writer.lock"), [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
try {
$manifest = Get-Content -Raw -LiteralPath "$Artifact/source_manifest.json" | ConvertFrom-Json
$statePath = "$Artifact/live_sync.json"
if (-not $Start) {
    $Start = if (Test-Path -LiteralPath $statePath) { (Get-Content -Raw -LiteralPath $statePath | ConvertFrom-Json).end } else { $manifest.end }
}
function Invoke-Compose {
    & docker compose -f docker-compose.yml -f compose.integration.yaml --profile tools @args
    if ($LASTEXITCODE -ne 0) { throw "Live sync failed: $args" }
}
# Một writer Batch; dừng Speed trong lúc cập nhật reference CSV của pilot.
Invoke-Compose stop speed
Invoke-Compose run --rm spark-job --config "$Artifact/config.yml" ingest-kafka --brokers kafka:9092
Invoke-Compose run --rm pipeline --config "$Artifact/config.yml" refresh-observed-reference --out "$Artifact/observed-reference.json"
$observed = Get-Content -Raw -LiteralPath "$Artifact/observed-reference.json" | ConvertFrom-Json
if (-not $End) { $End = $observed.latest_observed_date }
if (-not $End -or $Start -gt $End) { throw 'No observed trading date in the requested interval' }
foreach ($job in @('B1', 'B2', 'B3', 'B4')) {
    Invoke-Compose run --rm spark-job --config "$Artifact/config.yml" run --job $job --start $Start --end $End
}
# Hoàn tất event các ngày trước End; ngày hiện tại chỉ dựng baseline, không khóa Speed event.
$calendar = Import-Csv -LiteralPath "$Artifact/reference/trading_calendar.csv"
$completed = @($calendar | Where-Object { $_.is_trading_day -eq 'true' -and $_.trading_date -ge $Start -and $_.trading_date -lt $End } | Select-Object -ExpandProperty trading_date -Unique | Sort-Object)
foreach ($day in $completed) {
    foreach ($job in @('B5', 'B6', 'B7')) {
        Invoke-Compose run --rm spark-job --config "$Artifact/config.yml" run --job $job --start $day --end $day
    }
}
Invoke-Compose run --rm spark-job --config "$Artifact/config.yml" run --job B5 --start $End --end $End
Invoke-Compose run --rm pipeline --config "$Artifact/config.yml" publish-latest-baseline
Invoke-Compose run --rm pipeline --config "$Artifact/config.yml" serve --start $Start --end $End --provisional-from $End
foreach ($day in $completed) {
    Invoke-Compose run --rm pipeline --config "$Artifact/config.yml" finalize --start $day --end $day
}
if (-not $NoStart) {
    Invoke-Compose --profile streaming --profile live up -d speed collector bronze-sink news-collector
}
@{start=$Start; end=$End; completed_at=(Get-Date).ToUniversalTime().ToString('o')} | ConvertTo-Json | Set-Content -LiteralPath $statePath -Encoding utf8
} finally {
    $writerLock.Dispose()
}
