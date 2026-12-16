param([switch]$SkipBuild)
$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot

function Invoke-Compose {
    docker compose @args
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose failed: $args" }
}

function Wait-Until($description, [scriptblock]$probe) {
    $ErrorActionPreference = 'Continue'
    for ($attempt = 0; $attempt -lt 60; $attempt++) {
        if (& $probe) { Write-Host "$description ready"; return }
        Start-Sleep -Seconds 2
    }
    throw "$description did not become ready. Run docker compose logs."
}

if (-not $SkipBuild) { Invoke-Compose build db1 api }
Invoke-Compose up -d --no-build etcd1 etcd2 etcd3 db1 db2 db3 router kafka
Wait-Until 'PostgreSQL writer and a quorum standby' {
    $ready = docker compose exec -T -e PGPASSWORD=password db1 psql -h router -U postgres -d postgres -Atc "SELECT EXISTS (SELECT FROM pg_stat_replication WHERE state = 'streaming' AND sync_state = 'quorum')" 2>$null
    $LASTEXITCODE -eq 0 -and $ready -eq 't'
}
Invoke-Compose run --rm -T --no-deps sql -d postgres -f /auction-sql/schema.sql

Wait-Until 'Kafka topic' {
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic auction.closed.v1 --partitions 3 --replication-factor 1 *> $null
    $LASTEXITCODE -eq 0
}

Invoke-Compose up -d --no-build api notifications
foreach ($port in 8091, 8092) {
    Wait-Until "HTTP $port" {
        try { (Invoke-RestMethod "http://127.0.0.1:$port/api/health" -TimeoutSec 2).service -ne $null }
        catch { $false }
    }
}
