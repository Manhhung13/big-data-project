$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$artifact = 'artifacts/current'
if (-not (Test-Path -LiteralPath "$artifact/live_sync.json")) { throw 'Run sync_live.ps1 before enabling daily baseline refresh' }
$pidPath = "$artifact/live-watch.pid"
if (Test-Path -LiteralPath $pidPath) {
    $currentWatchId = [int](Get-Content -Raw -LiteralPath $pidPath).Trim()
    $existing = Get-CimInstance Win32_Process -Filter "ProcessId = $currentWatchId" -ErrorAction SilentlyContinue
    if ($existing -and $existing.CommandLine -like '*watch_live.ps1*') {
        Write-Output "Daily baseline watcher already running: $currentWatchId"
        return
    }
}
$shellPath = (Get-Process -Id $PID).Path
$watchScript = Join-Path $PSScriptRoot 'watch_live.ps1'
$watchProcess = Start-Process -FilePath $shellPath -WindowStyle Hidden -ArgumentList @('-NoProfile', '-File', "`"$watchScript`"") -RedirectStandardOutput "$artifact/live-watch.log" -RedirectStandardError "$artifact/live-watch-error.log" -PassThru
$watchProcess.Id | Set-Content -LiteralPath $pidPath -Encoding ascii
Write-Output "Daily baseline watcher started: $($watchProcess.Id)"
