# Kiểm tra điều phối bằng Docker giả trong scope test; không gọi dịch vụ thật.
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
Set-Location $projectRoot
$artifact = 'artifacts/script-test-' + [Guid]::NewGuid().ToString('N')
New-Item -ItemType Directory -Path "$artifact/reference" -Force | Out-Null
@{end='2026-11-26'} | ConvertTo-Json | Set-Content -LiteralPath "$artifact/source_manifest.json" -Encoding utf8
@'
exchange,trading_date,session_id,session_start,session_end,is_trading_day,calendar_version
HOSE,2026-11-26,morning,09:00,11:30,true,test
HOSE,2026-12-02,morning,09:00,11:30,true,test
'@ | Set-Content -LiteralPath "$artifact/reference/trading_calendar.csv" -Encoding utf8
$global:liveScriptCalls = [Collections.Generic.List[object]]::new()
$global:liveScriptFailJob = ''
function global:docker {
    $callArgs = @($args)
    $global:liveScriptCalls.Add($callArgs)
    $global:LASTEXITCODE = 0
    if ($callArgs -contains 'refresh-observed-reference') {
        $outIndex = [Array]::IndexOf($callArgs, '--out')
        @{latest_observed_date='2026-12-02'} | ConvertTo-Json | Set-Content -LiteralPath $callArgs[$outIndex+1] -Encoding utf8
    }
    if ($global:liveScriptFailJob -and $callArgs -contains $global:liveScriptFailJob) {
        $global:LASTEXITCODE = 1
    }
}
try {
    & "$projectRoot/scripts/sync_live.ps1" -Artifact $artifact
    $commands = @($global:liveScriptCalls | ForEach-Object { $_ -join ' ' })
    if (-not ($commands -match 'run --job B6 --start 2026-11-26 --end 2026-11-26')) { throw 'Prior-day B6 was not run' }
    if (-not ($commands -match 'run --job B7 --start 2026-11-26 --end 2026-11-26')) { throw 'Prior-day B7 was not run' }
    if ($commands -match 'finalize --start 2026-12-02') { throw 'Current day must remain owned by Speed' }
    if (-not ($commands -match 'finalize --start 2026-11-26 --end 2026-11-26')) { throw 'Completed day was not reconciled' }
    $state = Get-Content -Raw -LiteralPath "$artifact/live_sync.json" | ConvertFrom-Json
    if ($state.end -ne '2026-12-02') { throw 'Success state missing' }
    $writerLock = [IO.File]::Open([IO.Path]::GetFullPath("$artifact/batch-writer.lock"), [IO.FileMode]::Open, [IO.FileAccess]::ReadWrite, [IO.FileShare]::None)
    try {
        $before = $global:liveScriptCalls.Count
        $blocked = $false
        try { & "$projectRoot/scripts/sync_live.ps1" -Artifact $artifact } catch { $blocked = $true }
        if (-not $blocked -or $global:liveScriptCalls.Count -ne $before) { throw 'Concurrent writer was not blocked before Docker calls' }
    } finally { $writerLock.Dispose() }
    $global:liveScriptCalls.Clear()
    $global:liveScriptFailJob = 'B3'
    $failed = $false
    try { & "$projectRoot/scripts/sync_live.ps1" -Artifact $artifact } catch { $failed = $true }
    if (-not $failed) { throw 'Failed Batch job was not propagated' }
    if (@($global:liveScriptCalls | ForEach-Object { $_ -join ' ' }) -match ' up -d | publish-latest-baseline| serve ') { throw 'Failure must not publish, serve or restart as success' }
    $report = @{status='PASS';artifact=$artifact;checks=@('prior_day_B6_B7','no_current_day_finalization','single_writer','failed_job_stops_pipeline','success_state')}
    $report | ConvertTo-Json -Depth 5 | Set-Content -LiteralPath 'artifacts/current/script-verification.json' -Encoding utf8
    $report | ConvertTo-Json -Depth 5
} finally {
    Remove-Item Function:\docker
    Remove-Variable liveScriptCalls,liveScriptFailJob -Scope Global
}
