param([string]$Artifact = 'artifacts/current', [int]$PollSeconds = 60)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$statePath = "$Artifact/live_sync.json"
if (-not (Test-Path -LiteralPath $statePath)) { throw 'Run sync_live.ps1 successfully before starting the daily watcher' }
$lockPath = [IO.Path]::GetFullPath("$Artifact/live-watch.lock")
$lock = [IO.File]::Open($lockPath, [IO.FileMode]::OpenOrCreate, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
try {
    while ($true) {
        try {
            $lastSync = (Get-Content -Raw -LiteralPath $statePath | ConvertFrom-Json).end
            $observed = & docker compose -f docker-compose.yml -f compose.integration.yaml exec -T collector python -c 'import json; from pathlib import Path; p=Path("/app/state/.last_stock_timestamps.json"); rows=json.loads(p.read_text()) if p.exists() else {}; print(max((v[:10] for v in rows.values()),default=""))'
            if ($LASTEXITCODE -ne 0) { throw 'Collector unavailable; retrying next poll' }
            $day = ($observed | Select-Object -Last 1).Trim()
            if ($day -match '^\d{4}-\d{2}-\d{2}$' -and $day -gt $lastSync) {
                Write-Output "Observed new trading day $day; refreshing Batch and baseline"
                & "$PSScriptRoot/sync_live.ps1" -Artifact $Artifact -End $day
            }
        } catch {
            Write-Warning $_
        }
        Start-Sleep -Seconds ([Math]::Max(15, $PollSeconds))
    }
} finally {
    $lock.Dispose()
}
