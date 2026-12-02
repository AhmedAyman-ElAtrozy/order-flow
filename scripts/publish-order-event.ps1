<#
.SYNOPSIS
  DEV/DEMO ONLY: publish a contract-valid OrderCancelled or OrderConfirmed to
  orderflow.orders.v1, or re-publish exact bytes (a redelivery).

.DESCRIPTION
  There is no payment yet (Week 4), so nothing produces OrderConfirmed. This
  helper builds the envelope from the contract (contracts/events.md), VALIDATES
  it with scripts/validate-contracts.mjs --event (the same validator as
  .\scripts\dev.ps1 contracts) and refuses to send anything that does not pass.
  Then it produces it with key = orderId (rule 8) through the broker's console
  producer, acks=all. Prints the eventId.

    .\scripts\publish-order-event.ps1 -Type OrderConfirmed -OrderId <uuid>
    .\scripts\publish-order-event.ps1 -Type OrderCancelled -OrderId <uuid> -Reason CUSTOMER
    .\scripts\publish-order-event.ps1 -OrderId <uuid> -RawFile event.json   # re-publish exact bytes

  Normally only the Orchestrator's outbox relay produces to this topic
  (contracts/topics.md); this is a test-and-demo exception (ADR-034).
  Windows PowerShell 5.1 compatible, ASCII only.
#>
[CmdletBinding()]
param(
    [ValidateSet('OrderCancelled', 'OrderConfirmed')]
    [string]$Type,
    [Parameter(Mandatory = $true)]
    [string]$OrderId,
    [ValidateSet('CUSTOMER', 'EXPIRED', 'PAYMENT_FAILED', 'OPS')]
    [string]$Reason = 'CUSTOMER',
    [string]$EventId = ([guid]::NewGuid().ToString()),
    [string]$CorrelationId = ([guid]::NewGuid().ToString()),
    [string]$RawFile,
    [string]$Topic = 'orderflow.orders.v1'
)

$ErrorActionPreference = 'Continue'
$Root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$tmp = Join-Path ([System.IO.Path]::GetTempPath()) ('orderflow-publish-' + [guid]::NewGuid().ToString('N') + '.json')

if ($RawFile) {
    $json = ([System.IO.File]::ReadAllText($RawFile)).Trim()
} else {
    if (-not $Type) { Write-Host 'publish-order-event: -Type is required (or -RawFile)' -ForegroundColor Red; exit 2 }
    $now = (Get-Date).ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'")
    $data = '{}'
    if ($Type -eq 'OrderCancelled') { $data = '{"reason":"' + $Reason + '"}' }
    # Field order as the Orchestrator writes it (contracts/events.md, "Envelope").
    $json = '{"eventId":"' + $EventId + '","type":"' + $Type + '","version":1,"occurredAt":"' + $now +
        '","orderId":"' + $OrderId + '","correlationId":"' + $CorrelationId + '","causationId":"' + $CorrelationId +
        '","producer":"order-orchestrator","data":' + $data + '}'
}

[System.IO.File]::WriteAllText($tmp, $json, (New-Object System.Text.UTF8Encoding($false)))
try {
    $v = & node (Join-Path $PSScriptRoot 'validate-contracts.mjs') --event $tmp
    if ($LASTEXITCODE -ne 0) {
        $v | ForEach-Object { Write-Host "    $_" }
        Write-Host 'publish-order-event: the envelope does not match contracts/: NOT sent' -ForegroundColor Red
        exit 1
    }
} finally {
    Remove-Item $tmp -ErrorAction SilentlyContinue
}

Push-Location $Root
try {
    $line = $OrderId + '|' + $json
    $line | & docker compose -f docker-compose.yml -f docker-compose.dev.yml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh `
        --bootstrap-server kafka:19092 --topic $Topic --producer-property acks=all `
        --property parse.key=true --property 'key.separator=|' 2>$null
    if ($LASTEXITCODE -ne 0) { Write-Host 'publish-order-event: produce failed' -ForegroundColor Red; exit 1 }
} finally {
    Pop-Location
}
$id = ($json | ConvertFrom-Json).eventId
Write-Output $id
