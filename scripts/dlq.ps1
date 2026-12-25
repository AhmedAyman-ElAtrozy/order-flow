<#
.SYNOPSIS
  Dead-letter topics: list, show one record, replay one record (Task 28, ADR-047).

.DESCRIPTION
  Wraps the Go operator tool services/order-orchestrator/cmd/dlq (built to .run\dlq.exe on first
  use or when its sources change).

    list                       counts per partition and the latest records with their headers
    show <partition> <offset>  one record: headers and the original bytes
    replay <partition> <offset> [-Force]
                               produce the ORIGINAL key and value bytes to the SOURCE topic
                               (x-original-topic) and partition (x-original-partition), with an
                               x-replayed-from header. The consumers' inbox makes a replay of an
                               already applied event a no-op.

  -Topic orders    = orderflow.orders.v1.dlq    (dead-lettered by Inventory)
  -Topic inventory = orderflow.inventory.v1.dlq (dead-lettered by the Orchestrator)

  A record dead-lettered for an envelope problem (x-dlq-reason NOT_JSON, ENVELOPE_INVALID,
  DATA_INVALID, KEY_MISMATCH) is REFUSED: the same bytes fail the same way. Use -Force only after
  the consumer that rejected it was fixed. Replay a HANDLER_FAILED record after its cause is fixed.
  docs/runbook.md says which DLQ'd events need a human decision first.

  WARNING: do NOT replay an OrderCreated whose order is already CANCELLED if that order was
  cancelled before the D-82 fix (docs/release/defects.md): Inventory would reserve stock that
  nothing releases. This script does NOT check the order's status: check it before the replay
  (GET /orders/{id} or scripts/trace-order.ps1 <orderId>).

.EXAMPLE
  .\scripts\dlq.ps1 list
  .\scripts\dlq.ps1 show 1 14 -Topic orders
  .\scripts\dlq.ps1 replay 1 14 -Topic orders
#>
param(
    [Parameter(Mandatory = $true, Position = 0)][ValidateSet('list', 'show', 'replay', 'unreplayed')][string]$Command,
    [Parameter(Position = 1)][int]$Partition = -1,
    [Parameter(Position = 2)][long]$Offset = -1,
    [ValidateSet('orders', 'inventory', 'all')][string]$Topic = 'all',
    [int]$Latest = 10,
    [switch]$Force
)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$exe = Join-Path $root '.run\dlq.exe'
$src = Join-Path $root 'services\order-orchestrator'

# (re)build when missing or older than its sources
$newest = Get-ChildItem -Path (Join-Path $src 'cmd\dlq'), (Join-Path $src 'internal\dlqtool') -Filter *.go -Recurse |
    Sort-Object LastWriteTime -Descending | Select-Object -First 1
if (-not (Test-Path $exe) -or (Get-Item $exe).LastWriteTime -lt $newest.LastWriteTime) {
    New-Item -ItemType Directory -Force -Path (Split-Path $exe) | Out-Null
    Push-Location $src
    try { & go build -o $exe ./cmd/dlq; if ($LASTEXITCODE -ne 0) { throw 'go build ./cmd/dlq failed' } } finally { Pop-Location }
}

$a = @($Command, '-topic', $Topic)
switch ($Command) {
    'list' { $a += @('-n', "$Latest") }
    { $_ -in 'show', 'replay' } {
        if ($Topic -eq 'all') { throw "$Command needs -Topic orders or -Topic inventory" }
        if ($Partition -lt 0 -or $Offset -lt 0) { throw "$Command needs <partition> <offset>" }
        $a += @('-partition', "$Partition", '-offset', "$Offset")
        if ($Force) { $a += '-force' }
    }
}
& $exe @a
exit $LASTEXITCODE
