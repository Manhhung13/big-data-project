param([switch]$Speed, [switch]$Live, [switch]$Dashboard, [switch]$Watch)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
function Invoke-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "docker failed: $args" }
}
Invoke-Docker compose -f stock_market_serving_dashboard_v2/compose.yaml up -d --wait --wait-timeout 180 elasticsearch
Invoke-Docker compose -f docker-compose.yml -f compose.integration.yaml --profile kafka up -d --wait --wait-timeout 180 namenode datanode kafka
Invoke-Docker compose -f docker-compose.yml -f compose.integration.yaml --profile tools build spark-job
$ready = $false
for ($attempt = 0; $attempt -lt 60; $attempt++) {
    & docker compose -f docker-compose.yml -f compose.integration.yaml exec -T namenode hdfs dfs -test -d / 2>$null
    if ($LASTEXITCODE -eq 0) { $ready = $true; break }
    Start-Sleep -Seconds 2
}
if (-not $ready) { throw 'HDFS did not become ready within 120 seconds' }
Invoke-Docker compose -f docker-compose.yml -f compose.integration.yaml exec -T namenode hdfs dfs -mkdir -p /data
Invoke-Docker compose -f docker-compose.yml -f compose.integration.yaml exec -T namenode hdfs dfs -chmod 777 /data
foreach ($topic in @('stock-price-topic', 'news-topic')) {
    Invoke-Docker compose -f docker-compose.yml -f compose.integration.yaml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1
}
if ($Speed) {
    Invoke-Docker compose -f docker-compose.yml -f compose.integration.yaml --profile streaming up -d speed
}
if ($Live) {
    Invoke-Docker compose -f docker-compose.yml -f compose.integration.yaml --profile live build collector
    Invoke-Docker compose -f docker-compose.yml -f compose.integration.yaml --profile live up -d collector bronze-sink news-collector
}
if ($Dashboard) {
    Invoke-Docker compose -f docker-compose.yml -f compose.integration.yaml --profile dashboard up -d --build --wait --wait-timeout 120 dashboard
}
if ($Watch) { & "$PSScriptRoot/start_live_watch.ps1" }
Write-Output 'HDFS, Kafka, Elasticsearch ready. See docs/LAMBDA_LOCAL.md for data processing and dashboard.'
