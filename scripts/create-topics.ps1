<#
.SYNOPSIS
  Create the OrderFlow Kafka topics. Idempotent: safe to run any number of times.

.DESCRIPTION
  Creates orderflow.orders.v1, orderflow.inventory.v1 and their .dlq topics with
  3 partitions and replication factor 1 (single dev broker).

  --if-not-exists makes a re-run a no-op. After creating, every topic is
  described and its partition count checked. If an existing topic has a
  DIFFERENT partition count the script fails and does NOT alter it: adding
  partitions changes which partition a key (orderId) hashes to, which would
  break per-order ordering for in-flight orders (rule 8).

  Retention (Task 28, ADR-048): every topic gets an EXPLICIT retention.ms, default 7 days
  (-RetentionDays or TOPIC_RETENTION_DAYS), set on create and re-applied to an existing topic
  (kafka-configs --alter: changing retention never remaps keys). The services keep their inbox
  tables for at least twice this long, so a redelivery or replay of anything still on a topic
  is always recognised as a duplicate.

  Requires the kafka container to be running (.\scripts\dev.ps1 up).
#>
[CmdletBinding()]
param(
    [int]$Partitions = 3,
    [int]$ReplicationFactor = 1,
    [int]$RetentionDays = $(if ($env:TOPIC_RETENTION_DAYS) { [int]$env:TOPIC_RETENTION_DAYS } else { 7 })
)

$ErrorActionPreference = 'Continue'   # native stderr must not throw in PS 5.1
$Bootstrap = 'kafka:19092'
$KafkaBin  = '/opt/kafka/bin'
$RetentionMs = [long]$RetentionDays * 24 * 60 * 60 * 1000
$Topics = @(
    'orderflow.orders.v1',
    'orderflow.inventory.v1',
    'orderflow.orders.v1.dlq',
    'orderflow.inventory.v1.dlq'
)

function Invoke-KafkaTopics {
    param([string[]]$KafkaArgs)
    $out = & docker compose exec -T kafka "$KafkaBin/kafka-topics.sh" --bootstrap-server $Bootstrap @KafkaArgs 2>&1 |
        ForEach-Object { "$_" }
    return [pscustomobject]@{ ExitCode = $LASTEXITCODE; Output = ($out -join "`n") }
}

Push-Location (Join-Path $PSScriptRoot '..')
try {
    $failed = $false
    foreach ($t in $Topics) {
        $r = Invoke-KafkaTopics @('--create', '--if-not-exists', '--topic', $t,
            '--partitions', "$Partitions", '--replication-factor', "$ReplicationFactor", '--config', "retention.ms=$RetentionMs")
        if ($r.ExitCode -ne 0) {
            Write-Host "[FAIL] create $t`n$($r.Output)" -ForegroundColor Red
            $failed = $true
            continue
        }

        # an existing topic keeps its old config on --if-not-exists: set retention explicitly
        $c = & docker compose exec -T kafka "$KafkaBin/kafka-configs.sh" --bootstrap-server $Bootstrap --alter --entity-type topics `
            --entity-name $t --add-config "retention.ms=$RetentionMs" 2>&1 | ForEach-Object { "$_" }
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[FAIL] set retention.ms on $t`n$($c -join "`n")" -ForegroundColor Red
            $failed = $true
            continue
        }

        $d = Invoke-KafkaTopics @('--describe', '--topic', $t)
        if ($d.ExitCode -ne 0 -or $d.Output -notmatch 'PartitionCount:\s*(\d+)') {
            Write-Host "[FAIL] describe $t`n$($d.Output)" -ForegroundColor Red
            $failed = $true
            continue
        }
        $actual = [int]$Matches[1]
        $retention = if ($d.Output -match 'retention\.ms=(\d+)') { [long]$Matches[1] } else { -1 }
        if ($retention -ne $RetentionMs) {
            Write-Host "[FAIL] $t retention.ms=$retention, expected $RetentionMs" -ForegroundColor Red
            $failed = $true
        } elseif ($actual -ne $Partitions) {
            Write-Host "[FAIL] $t has $actual partitions, expected $Partitions. Not altering it (would remap orderId keys). Use dev.ps1 reset in dev." -ForegroundColor Red
            $failed = $true
        } else {
            Write-Host "[OK]   $t (partitions=$actual, retention.ms=$retention = $RetentionDays days)" -ForegroundColor Green
        }
    }
    if ($failed) { exit 1 }
    exit 0
}
finally {
    Pop-Location
}
