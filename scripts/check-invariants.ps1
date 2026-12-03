<#
.SYNOPSIS
  Check the Task 18 invariants I1-I5 for one scenario run.

.DESCRIPTION
    .\scripts\check-invariants.ps1 -Prefix SKU-S1R1-AB12-
    .\scripts\check-invariants.ps1 -Prefix SKU-S1R1-AB12- -SelfTest
  The initial stock per SKU is read from .run\initial-<prefix>.json, which
  scripts\scenarios.ps1 writes when it seeds the run. Prints PASS/FAIL per
  invariant with the numbers; exit 1 if any invariant fails.

  -SelfTest proves the checker can still SEE violations (regression guard for
  the Task 18 finding where a one-row SQL result was read as its first
  character, ADR-035). On a passing run it (1) adds one unit of stock out of
  nowhere and requires I1 to FAIL, (2) moves one STOCK_RESERVED order to
  CANCELLED behind the system's back and requires I4 to FAIL, restoring the
  data after each step, (3) renames one published outbox event_id so it no longer
  matches the topic and requires I3 to FAIL, then requires everything to PASS again.
  See scripts\lib\invariants.ps1 for the exact rules.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][string]$Prefix,
    [switch]$SelfTest
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib\services.ps1')
. (Join-Path $PSScriptRoot 'lib\invariants.ps1')

$file = Join-Path $script:RunDir ("initial-" + $Prefix.TrimEnd('-') + ".json")
if (-not (Test-Path $file)) { throw "no initial stock file $file" }
$json = Get-Content $file -Raw | ConvertFrom-Json
$initial = @{}
foreach ($p in $json.PSObject.Properties) { $initial[$p.Name] = [int]$p.Value }

function Failed($r) { return @($r.Keys | Where-Object { -not $r[$_].ok } | ForEach-Object { ($_ -split ' ')[0] }) }

if (-not $SelfTest) {
    Write-Host "==> invariants for $Prefix" -ForegroundColor Cyan
    $r = Test-Invariants $Prefix $initial
    $failed = @(Failed $r).Count
    if ($failed -eq 0) { Write-Host 'INVARIANTS: PASS' -ForegroundColor Green; exit 0 }
    Write-Host "INVARIANTS: FAIL ($failed)" -ForegroundColor Red
    exit 1
}

# ---- self-test ----------------------------------------------------------------------
Write-Host "==> self-test of the invariant checker on $Prefix" -ForegroundColor Cyan
$bad = 0
$base = Failed (Test-Invariants $Prefix $initial -Quiet)
if ($base.Count -ne 0) { Write-Host "    the run must pass before the self-test (failing: $($base -join ','))" -ForegroundColor Red; exit 1 }

$sku = ($initial.Keys | Sort-Object | Select-Object -First 1)
Invoke-AdminSql "UPDATE inventory.stock SET available = available + 1 WHERE sku = '$sku';" | Out-Null
try { $f1 = Failed (Test-Invariants $Prefix $initial -Quiet) }
finally { Invoke-AdminSql "UPDATE inventory.stock SET available = available - 1 WHERE sku = '$sku';" | Out-Null }
if ($f1 -contains 'I1') { Write-Host "    [PASS] +1 phantom unit on $sku is caught by I1 (failing: $($f1 -join ','))" -ForegroundColor Green }
else { Write-Host "    [FAIL] +1 phantom unit on $sku was NOT caught" -ForegroundColor Red; $bad++ }

$oid = @(Invoke-AdminSql "SELECT o.id FROM orders.orders o WHERE o.status = 'STOCK_RESERVED' AND o.id IN (SELECT order_id FROM orders.order_items WHERE sku LIKE '$Prefix%') LIMIT 1;")[0]
if ($oid) {
    Invoke-AdminSql "UPDATE orders.orders SET status = 'CANCELLED' WHERE id = '$oid';" | Out-Null
    try { $f2 = Failed (Test-Invariants $Prefix $initial -Quiet) }
    finally { Invoke-AdminSql "UPDATE orders.orders SET status = 'STOCK_RESERVED' WHERE id = '$oid';" | Out-Null }
    if ($f2 -contains 'I4') { Write-Host "    [PASS] a silently cancelled order still holding stock is caught by I4 (failing: $($f2 -join ','))" -ForegroundColor Green }
    else { Write-Host "    [FAIL] the tampered order $oid was NOT caught" -ForegroundColor Red; $bad++ }
} else {
    Write-Host '    [FAIL] no STOCK_RESERVED order in the run to tamper with' -ForegroundColor Red; $bad++
}

# 3) topic vs outbox: rename one published OrderCreated outbox row's event_id. The
#    real id is now on the topic but in no outbox (ghost) and the new id is in the
#    outbox but never on the topic (missing): I3 must FAIL. Then restore the id.
$ev = @(Invoke-AdminSql "SELECT o.seq, o.event_id::text FROM orders.outbox o WHERE o.event_type = 'OrderCreated' AND o.published_at IS NOT NULL AND o.msg_key IN (SELECT order_id::text FROM orders.order_items WHERE sku LIKE '$Prefix%') ORDER BY o.seq LIMIT 1;")
if ($ev.Count -gt 0) {
    $seq, $realId = $ev[0] -split '\|'
    $fake = [guid]::NewGuid().ToString()
    Invoke-AdminSql "UPDATE orders.outbox SET event_id = '$fake' WHERE seq = $seq;" | Out-Null
    try { $f3 = Failed (Test-Invariants $Prefix $initial -Quiet) }
    finally { Invoke-AdminSql "UPDATE orders.outbox SET event_id = '$realId' WHERE seq = $seq;" | Out-Null }
    if ($f3 -contains 'I3') { Write-Host "    [PASS] an outbox event_id that is not on the topic (and its ghost on the topic) is caught by I3 (failing: $($f3 -join ','))" -ForegroundColor Green }
    else { Write-Host "    [FAIL] the renamed outbox event_id (seq $seq) was NOT caught by I3" -ForegroundColor Red; $bad++ }
} else {
    Write-Host '    [FAIL] no published OrderCreated row in the run to tamper with' -ForegroundColor Red; $bad++
}

$after = Failed (Test-Invariants $Prefix $initial -Quiet)
if ($after.Count -eq 0) { Write-Host '    [PASS] data restored, all invariants pass again' -ForegroundColor Green }
else { Write-Host "    [FAIL] still failing after restore: $($after -join ',')" -ForegroundColor Red; $bad++ }

if ($bad -eq 0) { Write-Host 'SELF-TEST: PASS' -ForegroundColor Green; exit 0 }
Write-Host "SELF-TEST: FAIL ($bad)" -ForegroundColor Red
exit 1
