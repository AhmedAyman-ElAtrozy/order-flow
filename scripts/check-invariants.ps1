<#
.SYNOPSIS
  Check the invariants I1-I9 for one scenario run (I1-I5 Task 18, I6-I8 Task 24, I9 Task 28: a warning).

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
  matches the topic and requires I3 to FAIL; for a run with payments (Task 24) it
  (4) deletes the charge of a CONFIRMED order (I6 must FAIL), (5) adds a charge to a
  payment-failed CANCELLED order (I7 must FAIL), (6) puts the attempt of a CONFIRMED
  order back to INITIATING (I8 must FAIL), (7) puts a CONFIRMED order's reservation back to
  RESERVED with that order as an unreplayed DLQ key (I9, a warning, must list it); then
  requires everything to PASS again.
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

# 2) an order still holding stock (STOCK_RESERVED, or CONFIRMED since payments) is
#    silently moved to CANCELLED: I4 must FAIL.
$row2 = (Invoke-AdminSql "SELECT o.id || '|' || o.status FROM orders.orders o WHERE o.status IN ('STOCK_RESERVED', 'CONFIRMED') AND o.id IN (SELECT order_id FROM orders.order_items WHERE sku LIKE '$Prefix%') ORDER BY o.status DESC LIMIT 1;")[0]
$oid = $null
if ($row2) { $oid, $oldStatus = $row2 -split '\|' }
if ($oid) {
    Invoke-AdminSql "UPDATE orders.orders SET status = 'CANCELLED' WHERE id = '$oid';" | Out-Null
    try { $f2 = Failed (Test-Invariants $Prefix $initial -Quiet) }
    finally { Invoke-AdminSql "UPDATE orders.orders SET status = '$oldStatus' WHERE id = '$oid';" | Out-Null }
    if ($f2 -contains 'I4') { Write-Host "    [PASS] a silently cancelled order still holding stock is caught by I4 (failing: $($f2 -join ','))" -ForegroundColor Green }
    else { Write-Host "    [FAIL] the tampered order $oid was NOT caught" -ForegroundColor Red; $bad++ }
} else {
    Write-Host '    [FAIL] no STOCK_RESERVED or CONFIRMED order in the run to tamper with' -ForegroundColor Red; $bad++
}

# 3) topic vs outbox: rename one published OrderCreated outbox row's event_id. The
#    real id is now on the topic but in no outbox (ghost) and the new id is in the
#    outbox but never on the topic (missing): I3 must FAIL. Then restore the id.
$ev = Invoke-AdminSql "SELECT o.seq, o.event_id::text FROM orders.outbox o WHERE o.event_type = 'OrderCreated' AND o.published_at IS NOT NULL AND o.msg_key IN (SELECT order_id::text FROM orders.order_items WHERE sku LIKE '$Prefix%') ORDER BY o.seq LIMIT 1;"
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

# 3b) envelope content (Task 38: I3 now validates every envelope in one process): drop the
#     required correlationId from one outbox payload. The event_id still matches the topic, so
#     only the envelope validation can see it: I3 must FAIL with invalid=1. Then restore it.
if ($ev.Count -gt 0) {
    $seq = ($ev[0] -split '\|')[0]
    # payload is a json column (text kept as written): restore the exact original text afterwards
    $orig = (Invoke-AdminSql "SELECT payload::text FROM orders.outbox WHERE seq = $seq;")[0]
    $tag = '$o' + [guid]::NewGuid().ToString('N').Substring(0, 8) + '$'
    Invoke-AdminSql "UPDATE orders.outbox SET payload = (payload::jsonb - 'correlationId')::json WHERE seq = $seq;" | Out-Null
    try { $r3b = Test-Invariants $Prefix $initial -Quiet }
    finally { Invoke-AdminSql "UPDATE orders.outbox SET payload = $($tag)$($orig)$($tag)::json WHERE seq = $seq;" | Out-Null }
    $restored = ((Invoke-AdminSql "SELECT payload::text FROM orders.outbox WHERE seq = $seq;")[0] -ceq $orig)
    $i3b = $r3b.Keys | Where-Object { $_ -like 'I3*' } | Select-Object -First 1
    if ((Failed $r3b) -contains 'I3' -and $r3b[$i3b].numbers -match 'invalid=1\b' -and $restored) { Write-Host "    [PASS] an envelope without correlationId is caught by I3 (invalid=1); payload restored byte for byte" -ForegroundColor Green }
    else { Write-Host "    [FAIL] the broken envelope (seq $seq) was NOT caught by I3 or not restored (restored=$restored): $($r3b[$i3b].numbers)" -ForegroundColor Red; $bad++ }
}

# 4-6) payments (Task 24). A run without payments (the Week 3 scenarios) SKIPs them.
$paid = [int](Invoke-AdminSql "SELECT count(*) FROM orders.payment_attempts p WHERE p.order_id IN (SELECT order_id FROM orders.order_items WHERE sku LIKE '$Prefix%');")[0]
if ($paid -eq 0) {
    Write-Host '    [SKIP] I6-I8 tampers: no payment attempts in this run' -ForegroundColor Yellow
} else {
    # 4) I6: the charge of a CONFIRMED order disappears.
    $c = (Invoke-AdminSql "SELECT c.attempt_id || '|' || c.amount_minor || '|' || c.currency || '|' || c.charged_at FROM payments.charges c JOIN payments.payments pp ON pp.attempt_id = c.attempt_id JOIN orders.orders o ON o.id = pp.order_id WHERE o.status = 'CONFIRMED' AND o.id IN (SELECT order_id FROM orders.order_items WHERE sku LIKE '$Prefix%') LIMIT 1;")[0]
    if ($c) {
        $att, $amt, $cur, $at = $c -split '\|'
        Invoke-AdminSql "DELETE FROM payments.charges WHERE attempt_id = '$att';" | Out-Null
        try { $f4 = Failed (Test-Invariants $Prefix $initial -Quiet) }
        finally { Invoke-AdminSql "INSERT INTO payments.charges (attempt_id, amount_minor, currency, charged_at) VALUES ('$att', $amt, '$cur', '$at');" | Out-Null }
        if ($f4 -contains 'I6') { Write-Host "    [PASS] a CONFIRMED order without its charge is caught by I6 (failing: $($f4 -join ','))" -ForegroundColor Green }
        else { Write-Host "    [FAIL] the removed charge of attempt $att was NOT caught" -ForegroundColor Red; $bad++ }
    } else { Write-Host '    [SKIP] I6 tamper: no charged CONFIRMED order in this run' -ForegroundColor Yellow }

    # 5) I7: a charge appears for an order that is not CONFIRMED (a payment-failed CANCELLED order).
    $fa = (Invoke-AdminSql "SELECT pp.attempt_id || '|' || pp.amount_minor || '|' || pp.currency FROM payments.payments pp JOIN orders.orders o ON o.id = pp.order_id WHERE o.status = 'CANCELLED' AND pp.status = 'FAILED' AND o.id IN (SELECT order_id FROM orders.order_items WHERE sku LIKE '$Prefix%') LIMIT 1;")[0]
    if ($fa) {
        $att, $amt, $cur = $fa -split '\|'
        Invoke-AdminSql "INSERT INTO payments.charges (attempt_id, amount_minor, currency) VALUES ('$att', $amt, '$cur');" | Out-Null
        try { $f5 = Failed (Test-Invariants $Prefix $initial -Quiet) }
        finally { Invoke-AdminSql "DELETE FROM payments.charges WHERE attempt_id = '$att';" | Out-Null }
        if ($f5 -contains 'I7') { Write-Host "    [PASS] money taken for a CANCELLED order is caught by I7 (failing: $($f5 -join ','))" -ForegroundColor Green }
        else { Write-Host "    [FAIL] the fake charge for attempt $att was NOT caught" -ForegroundColor Red; $bad++ }
    } else { Write-Host '    [SKIP] I7 tamper: no payment-failed CANCELLED order in this run (all payments succeeded)' -ForegroundColor Yellow }

    # 6) I8: the attempt of a final order is put back to INITIATING.
    $fin = (Invoke-AdminSql "SELECT p.attempt_id || '|' || p.status FROM orders.payment_attempts p JOIN orders.orders o ON o.id = p.order_id WHERE o.status = 'CONFIRMED' AND o.id IN (SELECT order_id FROM orders.order_items WHERE sku LIKE '$Prefix%') LIMIT 1;")[0]
    if ($fin) {
        $att, $st = $fin -split '\|'
        Invoke-AdminSql "UPDATE orders.payment_attempts SET status = 'INITIATING' WHERE attempt_id = '$att';" | Out-Null
        try { $f6 = Failed (Test-Invariants $Prefix $initial -Quiet) }
        finally { Invoke-AdminSql "UPDATE orders.payment_attempts SET status = '$st' WHERE attempt_id = '$att';" | Out-Null }
        if ($f6 -contains 'I8') { Write-Host "    [PASS] a final order whose attempt is INITIATING again is caught by I8 (failing: $($f6 -join ','))" -ForegroundColor Green }
        else { Write-Host "    [FAIL] the reopened attempt $att was NOT caught" -ForegroundColor Red; $bad++ }
    } else { Write-Host '    [SKIP] I8 tamper: no CONFIRMED order with an attempt in this run' -ForegroundColor Yellow }
}

# 7) I9 (Task 28, a warning): a CONFIRMED order's reservation is put back to RESERVED (what a
# DLQ'd OrderConfirmed leaves) and that order is given as an unreplayed DLQ key: I9 must list it.
# A run without payments (the Week 3 scenarios) has no CONFIRMED order: the other final state,
# a CANCELLED order with a RELEASED reservation, is tampered the same way (Task 31: this step
# used to FAIL there instead of testing I9). Only a run with neither SKIPs.
$pick = (Invoke-AdminSql "SELECT r.order_id || '|' || r.status FROM inventory.reservations r JOIN orders.orders o ON o.id = r.order_id WHERE ((o.status = 'CONFIRMED' AND r.status = 'COMMITTED') OR (o.status = 'CANCELLED' AND r.status = 'RELEASED')) AND o.id IN (SELECT order_id FROM orders.order_items WHERE sku LIKE '$Prefix%') ORDER BY (o.status = 'CONFIRMED') DESC LIMIT 1;")[0]
$conf = $null
if ($pick) { $conf, $resStatus = $pick -split '\|' }
if (-not $conf) {
    Write-Host '    [SKIP] I9 tamper: no final order (CONFIRMED + COMMITTED or CANCELLED + RELEASED) in this run' -ForegroundColor Yellow
} else {
    Invoke-AdminSql "UPDATE inventory.reservations SET status = 'RESERVED' WHERE order_id = '$conf';" | Out-Null
    try { $r7 = Test-Invariants $Prefix $initial -Quiet -DlqKeysOverride @($conf) }
    finally { Invoke-AdminSql "UPDATE inventory.reservations SET status = '$resStatus' WHERE order_id = '$conf';" | Out-Null }
    $i9 = @($r7.Keys | Where-Object { $_ -like 'I9*' })[0]
    $n9 = $r7[$i9].numbers
    if ($n9 -match 'warnings=1 ' -and $n9 -match [regex]::Escape($conf)) { Write-Host "    [PASS] a final order left RESERVED with an unreplayed DLQ record is listed by I9 ($n9)" -ForegroundColor Green }
    else { Write-Host "    [FAIL] I9 did not list order $conf ($n9)" -ForegroundColor Red; $bad++ }
}

$after = Failed (Test-Invariants $Prefix $initial -Quiet)
if ($after.Count -eq 0) { Write-Host '    [PASS] data restored, all invariants pass again' -ForegroundColor Green }
else { Write-Host "    [FAIL] still failing after restore: $($after -join ',')" -ForegroundColor Red; $bad++ }

if ($bad -eq 0) { Write-Host 'SELF-TEST: PASS' -ForegroundColor Green; exit 0 }
Write-Host "SELF-TEST: FAIL ($bad)" -ForegroundColor Red
exit 1
