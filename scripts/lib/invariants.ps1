<#
  Task 18 invariants (dot-source after lib\services.ps1). Scoped to ONE
  scenario run: its SKUs share a prefix, and its orders are the orders that
  contain those SKUs. Every check prints PASS/FAIL with the numbers.

  I1  per SKU: initial = available + held (RESERVED or COMMITTED reservations)
  I2  per order: at most one reservation and at most one InventoryReserved/Rejected
  I3  no unpublished outbox rows (both services); TOPIC = OUTBOX for the run's orders
      (both topics read from the beginning, key = orderId): (a) every outbox event_id
      is on its topic at least once, (b) every event_id on the topics for those keys
      exists in an outbox (no ghost events), (c) event_ids on a topic more than once
      are counted (allowed: at-least-once, report only); every event of the run
      validates against contracts/ (validate-contracts.mjs)
  I4  per order: status = last history row; exactly one OrderCreated row; at most
      one OrderCancelled; PENDING never left when idle; STOCK_RESERVED <-> RESERVED;
      REJECTED_OUT_OF_STOCK <-> REJECTED tombstone; CANCELLED never leaves a
      RESERVED (or COMMITTED) reservation; RELEASED <-> one InventoryReleased row
  I5  inboxes: every Order* event of the run is in inventory.processed_events once,
      every Inventory* event of the run is in orders.processed_events once
  I6  (Task 24) every CONFIRMED order: exactly one CONFIRMED payment attempt, exactly
      one payments.charges row, and Inventory's reservation COMMITTED
  I7  (Task 24) no CANCELLED order has a charge; no charge for an order that is not
      CONFIRMED, except orders still PAYMENT_PENDING / PAYMENT_UNKNOWN (listed, not failed)
  I8  (Task 24) the attempt of a final order is final; no attempt INITIATING when
      idle; every DELIVERED adapter callback of the run is in orders.callback_inbox;
      duplicate provider_event_id in callback_inbox (sanity: PRIMARY KEY)
  I9  (Task 28) WARNING, never a failure: final orders whose reservation is still
      RESERVED while an unreplayed DLQ record exists for the order (scriptsdlq.ps1)

  Which checks can actually fail (Gate #2): some counters are guaranteed by a
  database constraint and are kept only as sanity output, never as evidence:
    - I2 multiReservation      reservations.order_id is UNIQUE
    - I5 dup inbox ids         processed_events.event_id is the PRIMARY KEY (both)
    - outbox duplicate ids     outbox.event_id is UNIQUE (both); removed from I3
    - I8 dupInboxIds           callback_inbox.provider_event_id is the PRIMARY KEY
  (I6's "at most one charge" is also guaranteed by charges.attempt_id PRIMARY KEY and
  one attempt per order, but I6 counts "exactly one", so a MISSING charge fails it.)
  Everything else is a real check of behaviour: I1 (arithmetic over stock and
  reservations), I2 multiAnswer (no UNIQUE on answers), I3 unpublished rows,
  topic-vs-outbox (a)/(b) and envelope validity, all of I4, I5 coverage
  (every event of one service is in the other's inbox), I6, I7, and I8's open
  attempts, INITIATING and delivered-not-received counters.
#>

# Topic vs outbox for the run's orders (part of I3). Reads both topics from the
# beginning and keeps the records whose key is one of the run's orderIds.
#   missing  outbox event_ids not on their topic          (must be 0: nothing lost)
#   ghosts   event_ids on the topics not in any outbox    (must be 0: nothing invented)
#   dupIds   event_ids on a topic more than once           (allowed, at-least-once; reported)
# A record without a parsable eventId under a run key also counts as a ghost.
function Test-TopicMatchesOutbox([string]$scope) {
    $rows = Invoke-AdminSql @"
$scope
SELECT 'O|' || o.event_id::text FROM orders.outbox o JOIN so ON o.msg_key = so.order_id::text
UNION ALL
SELECT 'I|' || i.event_id::text FROM inventory.outbox i JOIN so ON i.msg_key = so.order_id::text
UNION ALL
SELECT 'K|' || so.order_id::text FROM so;
"@
    $keys = New-Object 'System.Collections.Generic.HashSet[string]'
    $expect = @{ O = (New-Object 'System.Collections.Generic.HashSet[string]'); I = (New-Object 'System.Collections.Generic.HashSet[string]') }
    foreach ($r in $rows) {
        $t, $v = $r -split '\|', 2
        if ($t -eq 'K') { [void]$keys.Add($v) } else { [void]$expect[$t].Add($v.ToLower()) }
    }
    $res = @{ outboxIds = $expect.O.Count + $expect.I.Count; records = 0; missing = 0; ghosts = 0; dupIds = 0 }
    foreach ($pair in @(@('O', 'orderflow.orders.v1'), @('I', 'orderflow.inventory.v1'))) {
        $seen = @{}
        $lines = Invoke-Kafka @('/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', 'kafka:19092', '--topic', $pair[1],
            '--from-beginning', '--property', 'print.key=true', '--timeout-ms', '10000')
        foreach ($l in $lines) {
            $tab = $l.IndexOf("`t")
            if ($tab -lt 0) { continue }
            if (-not $keys.Contains($l.Substring(0, $tab))) { continue }
            $res.records++
            if ($l -match '"eventId"\s*:\s*"([0-9a-fA-F-]{36})"') {
                $id = $Matches[1].ToLower()
                $seen[$id] = 1 + [int]$seen[$id]
                if (-not ($expect.O.Contains($id) -or $expect.I.Contains($id))) { $res.ghosts++ }
            } else { $res.ghosts++ }
        }
        foreach ($id in $expect[$pair[0]]) { if (-not $seen.ContainsKey($id)) { $res.missing++ } }
        $res.dupIds += @($seen.Values | Where-Object { $_ -gt 1 }).Count
    }
    return $res
}

# -DlqKeysOverride (self-test only): use these orderIds as the unreplayed DLQ keys for I9
# instead of reading the DLQ topics.
function Test-Invariants([string]$prefix, [hashtable]$initial, [switch]$Quiet, [string[]]$DlqKeysOverride = $null) {
    if ($prefix -notmatch '^[A-Z0-9-]+$') { throw "bad prefix $prefix" }
    $results = [ordered]@{}
    $scope = "WITH so AS (SELECT DISTINCT order_id FROM orders.order_items WHERE sku LIKE '$prefix%')"

    function Report([string]$id, [bool]$ok, [string]$numbers) {
        $results[$id] = @{ ok = $ok; numbers = $numbers }
        if (-not $Quiet) {
            if ($ok) { Write-Host ("    [PASS] {0}  {1}" -f $id, $numbers) -ForegroundColor Green }
            else { Write-Host ("    [FAIL] {0}  {1}" -f $id, $numbers) -ForegroundColor Red }
        }
    }

    # I1 stock conservation.
    $values = ($initial.Keys | ForEach-Object { "('$_', $($initial[$_]))" }) -join ','
    $rows = Invoke-AdminSql @"
WITH init(sku, initial) AS (VALUES $values),
held AS (SELECT ri.sku, SUM(ri.quantity) q FROM inventory.reservation_items ri
          JOIN inventory.reservations r ON r.id = ri.reservation_id
         WHERE r.status IN ('RESERVED','COMMITTED') GROUP BY ri.sku)
SELECT i.sku, i.initial, s.available, COALESCE(h.q, 0) FROM init i
  JOIN inventory.stock s ON s.sku = i.sku LEFT JOIN held h ON h.sku = i.sku ORDER BY i.sku;
"@
    $bad = 0; $detail = @()
    foreach ($r in $rows) {
        $f = $r -split '\|'
        if ([int]$f[1] -ne ([int]$f[2] + [int]$f[3])) { $bad++ }
        $detail += "$($f[0].Substring($prefix.Length))=$($f[1])/$($f[2])+$($f[3])"
    }
    Report 'I1 stock conserved' ($bad -eq 0 -and $rows.Count -eq $initial.Count) ("skus=$($rows.Count) violations=$bad [initial/available+held: " + ($detail -join ' ') + ']')

    # I2 at most one reservation and one answer per order.
    $r2 = (Invoke-AdminSql @"
$scope
SELECT count(*),
       count(*) FILTER (WHERE res > 1), count(*) FILTER (WHERE ans > 1), COALESCE(SUM(ans), 0)
FROM (SELECT so.order_id,
        (SELECT count(*) FROM inventory.reservations r WHERE r.order_id = so.order_id) res,
        (SELECT count(*) FROM inventory.outbox o WHERE o.msg_key = so.order_id::text
            AND o.event_type IN ('InventoryReserved','InventoryRejected')) ans FROM so) x;
"@)[0] -split '\|'
    Report 'I2 one reservation, one answer per order' ([int]$r2[1] -eq 0 -and [int]$r2[2] -eq 0) "orders=$($r2[0]) multiReservation=$($r2[1])(UNIQUE,sanity) multiAnswer=$($r2[2]) answers=$($r2[3])"

    # I3 outboxes drained, topic = outbox for the run's orders, envelopes valid.
    # (The old "no duplicate eventIds in an outbox" counter was removed: outbox.event_id
    # is UNIQUE, so it could never fail.)
    $r3 = (Invoke-AdminSql @"
SELECT (SELECT count(*) FROM orders.outbox WHERE published_at IS NULL),
       (SELECT count(*) FROM inventory.outbox WHERE published_at IS NULL);
"@)[0] -split '\|'
    $tc = Test-TopicMatchesOutbox $scope
    $ok3topic = ($tc.missing -eq 0 -and $tc.ghosts -eq 0 -and $tc.outboxIds -gt 0)
    $payloads = Invoke-AdminSql @"
$scope
SELECT payload::text FROM orders.outbox o JOIN so ON o.msg_key = so.order_id::text
UNION ALL
SELECT payload::text FROM inventory.outbox o JOIN so ON o.msg_key = so.order_id::text;
"@
    $dir = Join-Path $script:RunDir ('envelopes-' + $prefix.TrimEnd('-'))
    New-Item -ItemType Directory -Force -Path $dir | Out-Null
    Get-ChildItem $dir -Filter *.json -ErrorAction SilentlyContinue | Remove-Item
    $i = 0
    foreach ($p in $payloads) { $i++; [System.IO.File]::WriteAllText((Join-Path $dir "e$i.json"), $p, (New-Object System.Text.UTF8Encoding($false))) }
    $invalid = 0
    $validatorError = ''
    if ($i -gt 0) {
        # The validator needs scripts/node_modules (ajv, pinned by scripts/package-lock.json). A
        # fresh clone has none: install them once, as dev.ps1 does (Task 35 clean-checkout finding:
        # the missing module was counted as one invalid envelope).
        if (-not (Test-Path (Join-Path $script:Root 'scripts\node_modules\ajv'))) {
            Push-Location (Join-Path $script:Root 'scripts')
            try { $ErrorActionPreference = 'Continue'; & npm ci --no-audit --no-fund --loglevel=error 2>&1 | Out-Null } finally { Pop-Location; $ErrorActionPreference = 'Stop' }
        }
        $files = @(Get-ChildItem $dir -Filter *.json | ForEach-Object { $_.FullName })
        # ONE validator process for all of the run's envelopes, paths passed in a list file: one
        # command line with every path exceeds the Windows limit (Task 29 finding), and one node
        # process per 100 files cost ~16 s per batch on a machine where node starts slowly
        # (Task 38: 16,203 envelopes took ~50 min). Same check, same PASS/FAIL lines.
        $list = Join-Path $dir '_files.txt'
        [System.IO.File]::WriteAllLines($list, [string[]]$files, (New-Object System.Text.UTF8Encoding($false)))
        $out = @(& node (Join-Path $script:Root 'scripts\validate-contracts.mjs') --event-list $list)
        $bad = @($out | Where-Object { $_ -match '^\s*FAIL' }).Count
        $passed = @($out | Where-Object { $_ -match '^\s*PASS' }).Count
        if ($LASTEXITCODE -ne 0 -and $bad -eq 0) {
            # The validator itself failed (not an invalid envelope): still a FAIL, but say why.
            $bad = 1
            $validatorError = ' validatorError=' + ((@($out) | Select-Object -First 1) -replace '\s+', ' ')
        } elseif ($bad + $passed -ne $files.Count) {
            # Every file must get exactly one verdict line; anything else is a validator fault.
            $validatorError = " validatorError=verdicts $($bad + $passed) for $($files.Count) files"
            $bad = [Math]::Max($bad, 1)
        }
        $invalid += $bad
    }
    $ok3 = ([int]$r3[0] -eq 0 -and [int]$r3[1] -eq 0 -and $ok3topic -and $invalid -eq 0)
    Report 'I3 outboxes drained, topic = outbox, valid envelopes' $ok3 ("unpublished orders=$($r3[0]) inventory=$($r3[1]) " +
        "topic: outboxIds=$($tc.outboxIds) records=$($tc.records) missingOnTopic=$($tc.missing) ghosts=$($tc.ghosts) onTopicMoreThanOnce=$($tc.dupIds) " +
        "envelopes=$i invalid=$invalid$validatorError")

    # I4 per-order consistency.
    $r4 = (Invoke-AdminSql @"
$scope,
o AS (
  SELECT o.id, o.status,
         (SELECT h.to_status FROM orders.order_history h WHERE h.order_id = o.id ORDER BY h.at DESC, h.id DESC LIMIT 1) last_to,
         (SELECT count(*) FROM orders.order_history h WHERE h.order_id = o.id AND h."trigger" = 'OrderCreated') created_rows,
         (SELECT count(*) FROM orders.order_history h WHERE h.order_id = o.id AND h."trigger" = 'InventoryReleased') released_rows,
         (SELECT count(*) FROM orders.outbox ob WHERE ob.msg_key = o.id::text AND ob.event_type = 'OrderCancelled') cancels,
         r.status res
    FROM orders.orders o JOIN so ON so.order_id = o.id
    LEFT JOIN inventory.reservations r ON r.order_id = o.id)
SELECT count(*),
  count(*) FILTER (WHERE status <> last_to),
  count(*) FILTER (WHERE created_rows <> 1),
  count(*) FILTER (WHERE cancels > 1),
  count(*) FILTER (WHERE status = 'PENDING'),
  count(*) FILTER (WHERE status = 'STOCK_RESERVED' AND res IS DISTINCT FROM 'RESERVED'),
  count(*) FILTER (WHERE status = 'REJECTED_OUT_OF_STOCK' AND res IS DISTINCT FROM 'REJECTED'),
  count(*) FILTER (WHERE status = 'CANCELLED' AND res IN ('RESERVED','COMMITTED')),
  count(*) FILTER (WHERE (res = 'RELEASED') <> (released_rows = 1) OR released_rows > 1),
  count(*) FILTER (WHERE status = 'STOCK_RESERVED'),
  count(*) FILTER (WHERE status = 'REJECTED_OUT_OF_STOCK'),
  count(*) FILTER (WHERE status = 'CANCELLED')
FROM o;
"@)[0] -split '\|'
    $v4 = 0; for ($k = 1; $k -le 8; $k++) { $v4 += [int]$r4[$k] }
    Report 'I4 state = history = reservation' ($v4 -eq 0) ("orders=$($r4[0]) [reserved=$($r4[9]) rejected=$($r4[10]) cancelled=$($r4[11])] violations: lastHistory=$($r4[1]) createdRows=$($r4[2]) multiCancel=$($r4[3]) pending=$($r4[4]) reservedNoRes=$($r4[5]) rejectedNoTomb=$($r4[6]) cancelledHolding=$($r4[7]) releasedRows=$($r4[8])")

    # I5 inboxes match the events of the run.
    $r5 = (Invoke-AdminSql @"
$scope
SELECT (SELECT count(*) FROM orders.outbox ob JOIN so ON ob.msg_key = so.order_id::text),
       (SELECT count(*) FROM orders.outbox ob JOIN so ON ob.msg_key = so.order_id::text
          JOIN inventory.processed_events pe ON pe.event_id = ob.event_id),
       (SELECT count(*) FROM inventory.outbox ib JOIN so ON ib.msg_key = so.order_id::text),
       (SELECT count(*) FROM inventory.outbox ib JOIN so ON ib.msg_key = so.order_id::text
          JOIN orders.processed_events pe ON pe.event_id = ib.event_id),
       (SELECT count(*) - count(DISTINCT event_id) FROM inventory.processed_events),
       (SELECT count(*) - count(DISTINCT event_id) FROM orders.processed_events);
"@)[0] -split '\|'
    $ok5 = ($r5[0] -eq $r5[1] -and $r5[2] -eq $r5[3] -and [int]$r5[4] -eq 0 -and [int]$r5[5] -eq 0)
    Report 'I5 inbox = distinct events handled' $ok5 "Order* events=$($r5[0]) in inventory inbox=$($r5[1]); Inventory* events=$($r5[2]) in orchestrator inbox=$($r5[3]); dup inbox ids (PK,sanity) inventory=$($r5[4]) orchestrator=$($r5[5])"

    # ---- Week 4: payments (Task 24). Same run scope (the run's SKUs). ----------------

    # I6 every CONFIRMED order: exactly one CONFIRMED payment attempt, exactly one
    # charge row at the adapter (the money ledger), and Inventory's reservation COMMITTED.
    $r6 = (Invoke-AdminSql @"
$scope,
c AS (SELECT o.id FROM orders.orders o JOIN so ON so.order_id = o.id WHERE o.status = 'CONFIRMED')
SELECT count(*),
  count(*) FILTER (WHERE (SELECT count(*) FROM orders.payment_attempts p WHERE p.order_id = c.id AND p.status = 'CONFIRMED') <> 1),
  count(*) FILTER (WHERE (SELECT count(*) FROM payments.charges ch JOIN payments.payments pp ON pp.attempt_id = ch.attempt_id
                          WHERE pp.order_id = c.id) <> 1),
  count(*) FILTER (WHERE (SELECT r.status FROM inventory.reservations r WHERE r.order_id = c.id) IS DISTINCT FROM 'COMMITTED')
FROM c;
"@)[0] -split '\|'
    Report 'I6 confirmed = one confirmed attempt + one charge + committed' ([int]$r6[1] + [int]$r6[2] + [int]$r6[3] -eq 0) `
        "confirmed=$($r6[0]) violations: attemptNotOneConfirmed=$($r6[1]) chargesNotOne=$($r6[2]) reservationNotCommitted=$($r6[3])"

    # I7 no money for an order that did not get it: no CANCELLED order has a charge,
    # and no charge exists for an order that is not CONFIRMED, except orders still
    # waiting on the payment (PAYMENT_PENDING / PAYMENT_UNKNOWN), which are LISTED.
    $r7 = (Invoke-AdminSql @"
$scope,
oo AS (SELECT o.id, o.status FROM orders.orders o JOIN so ON so.order_id = o.id),
ch AS (SELECT pp.order_id, count(*) AS n FROM payments.charges c JOIN payments.payments pp ON pp.attempt_id = c.attempt_id
        GROUP BY pp.order_id)
SELECT count(*) FILTER (WHERE oo.status = 'CANCELLED' AND COALESCE(ch.n, 0) > 0),
       count(*) FILTER (WHERE oo.status NOT IN ('CONFIRMED', 'PAYMENT_PENDING', 'PAYMENT_UNKNOWN') AND COALESCE(ch.n, 0) > 0),
       count(*) FILTER (WHERE oo.status IN ('PAYMENT_PENDING', 'PAYMENT_UNKNOWN') AND COALESCE(ch.n, 0) > 0)
FROM oo LEFT JOIN ch ON ch.order_id = oo.id;
"@)[0] -split '\|'
    Report 'I7 no charge without a confirmed order' ([int]$r7[0] + [int]$r7[1] -eq 0) `
        "violations: cancelledWithCharge=$($r7[0]) chargeNotConfirmed=$($r7[1]); listed (charged, outcome still open)=$($r7[2])"

    # I8 payment bookkeeping: an attempt of a final order is final; no attempt is
    # INITIATING when the system is idle; every DELIVERED adapter callback reached the
    # Orchestrator's callback_inbox. Duplicate provider_event_id in callback_inbox can
    # never happen (PRIMARY KEY): that counter is a sanity check, not evidence.
    $r8 = (Invoke-AdminSql @"
$scope
SELECT
  (SELECT count(*) FROM orders.payment_attempts p JOIN orders.orders o ON o.id = p.order_id JOIN so ON so.order_id = o.id
    WHERE o.status IN ('CONFIRMED', 'CANCELLED', 'REJECTED_OUT_OF_STOCK') AND p.status NOT IN ('CONFIRMED', 'FAILED')),
  (SELECT count(*) FROM orders.payment_attempts p JOIN so ON so.order_id = p.order_id WHERE p.status = 'INITIATING'),
  (SELECT count(*) FROM payments.callbacks cb JOIN payments.payments pp ON pp.attempt_id = cb.attempt_id
     JOIN so ON so.order_id = pp.order_id
    WHERE cb.status = 'DELIVERED'
      AND NOT EXISTS (SELECT 1 FROM orders.callback_inbox ci WHERE ci.provider_event_id = cb.provider_event_id)),
  (SELECT count(*) - count(DISTINCT provider_event_id) FROM orders.callback_inbox),
  (SELECT count(*) FROM orders.payment_attempts p JOIN so ON so.order_id = p.order_id),
  (SELECT count(*) FROM payments.callbacks cb JOIN payments.payments pp ON pp.attempt_id = cb.attempt_id
     JOIN so ON so.order_id = pp.order_id WHERE cb.status = 'DELIVERED');
"@)[0] -split '\|'
    Report 'I8 attempts final, none INITIATING, delivered callbacks received' ([int]$r8[0] + [int]$r8[1] + [int]$r8[2] + [int]$r8[3] -eq 0) `
        "attempts=$($r8[4]) delivered callbacks=$($r8[5]) violations: openAttemptOnFinalOrder=$($r8[0]) initiating=$($r8[1]) deliveredNotInInbox=$($r8[2]) dupInboxIds(PK,sanity)=$($r8[3])"

    # I9 (Task 28) DLQ warning: an order that is final but whose reservation is still RESERVED,
    # while a DLQ record for that order was never replayed (a DLQ'd OrderCancelled or
    # OrderConfirmed leaves exactly this). A LISTED WARNING, never a failure: a human decides
    # (docs/runbook.md, "DLQ growth"). The DLQ side comes from scripts\dlq.ps1 unreplayed.
    # Plain assignment: Invoke-AdminSql already returns an array (,@(rows)); wrapping it in @()
    # again would count an EMPTY result as one phantom row.
    $stuck = Invoke-AdminSql @"
$scope
SELECT o.id FROM orders.orders o JOIN so ON so.order_id = o.id
  JOIN inventory.reservations r ON r.order_id = o.id
 WHERE o.status IN ('CONFIRMED', 'CANCELLED', 'REJECTED_OUT_OF_STOCK') AND r.status = 'RESERVED'
 ORDER BY o.id;
"@
    $dlqKeys = @{}
    $dlqNote = ''
    if ($null -ne $DlqKeysOverride) {
        foreach ($k in $DlqKeysOverride) { $dlqKeys[$k] = $true }
        $dlqNote = ' (DLQ keys given by the self-test)'
    } else { try {
        $json = & (Join-Path $PSScriptRoot '..\dlq.ps1') unreplayed -Topic all 2>$null
        if ($LASTEXITCODE -ne 0) { throw "dlq.ps1 exit $LASTEXITCODE" }
        # Assign first: in PowerShell 5.1, @(... | ConvertFrom-Json) wraps a JSON ARRAY as ONE element.
        $parsed = ($json -join "`n") | ConvertFrom-Json
        foreach ($rec in $parsed) { if ($rec.key) { $dlqKeys["$($rec.key)"] = $true } }
    } catch { $dlqNote = " (DLQ not readable: $($_.Exception.Message))" } }
    $warn = @($stuck | Where-Object { $dlqKeys.ContainsKey("$_") })
    Report 'I9 final orders with a RESERVED reservation and an unreplayed DLQ record (warning)' $true `
        "warnings=$($warn.Count) finalWithReserved=$($stuck.Count) unreplayedDlqKeys=$($dlqKeys.Count)$dlqNote$(if ($warn.Count) { ' orders: ' + ($warn -join ',') })"
    if ($warn.Count -gt 0 -and -not $Quiet) {
        Write-Host "    [WARN] I9: $($warn.Count) order(s) need a DLQ decision (.\scripts\dlq.ps1 list): $($warn -join ', ')" -ForegroundColor Yellow
    }

    return $results
}
