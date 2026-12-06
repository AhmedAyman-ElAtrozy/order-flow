<#
.SYNOPSIS
  Task 26: fault injection F1-F7 across the FOUR services (gateway, Orchestrator, Inventory,
  Payment Adapter), payments on. One scenario per invocation; every scenario starts the
  services fresh, injects its fault, waits for idle, checks the invariants I1-I8 and
  "nothing stuck", writes its raw result, and stops everything it started (PID files).

.DESCRIPTION
    .\scripts\dev.ps1 faults -Scenario F1        # or: .\scripts\faults.ps1 -Scenario F1 [-SkipBuild]

    F1 Kafka container stopped 120 s during a 40-order burst, then started
    F2 Postgres stopped 45 s while orders are PAYMENT_PENDING and callbacks are due;
       every service PID must stay alive
    F3 Redis stopped during a burst: the gateway fails open, reads still work
    F4 the adapter killed for 90 s while orders are initiated and callbacks pending
    F5 outbox replay: published_at = NULL on every outbox row of the run's orders in BOTH
       services (admin SQL); before/after snapshot must be identical; the number of
       republished records is read from the broker's end offsets
    F6 two Orchestrators (second one on 127.0.0.1:8090) and, with >= 6 GB free, two
       Inventories (8091), 60-order burst; with less memory only the two Orchestrators
    F7 one invalid envelope on each topic in the middle of a burst -> DLQ, bytes unchanged

  "Without data loss" = I1-I8 PASS and, when idle, no order of the run in PENDING,
  STOCK_RESERVED, PAYMENT_PENDING or PAYMENT_UNKNOWN unless it is listed in
  /admin/exceptions.

  Raw result: docs\faults\raw\<scenario>-run<N>.json (committed; numbers only). Logs:
  .run\logs\<scenario>-run<N>\. Report: node scripts\faults-report.mjs.
  Memory: refuses to start under -MinFreeMB (default 2500, the floor of scenarios.ps1).
  Windows PowerShell 5.1, ASCII only. Never pipe this script; redirect it to a file.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('F1', 'F2', 'F3', 'F4', 'F5', 'F6', 'F7')]
    [string]$Scenario,
    [int]$Run = 1,
    [switch]$SkipBuild,
    [int]$IdleTimeout = 600,
    [int]$MinFreeMB = 2500,
    [int]$SecondInventoryMinFreeMB = 6000
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib\services.ps1')
. (Join-Path $PSScriptRoot 'lib\invariants.ps1')

$GW = 'http://127.0.0.1:3000'
$INV = 'http://127.0.0.1:8081'
$RawDir = Join-Path $script:Root 'docs\faults\raw'
New-Item -ItemType Directory -Force -Path $RawDir | Out-Null
$AllSvcs = @('gateway', 'orchestrator', 'orchestrator2', 'inventory', 'inventory2', 'payment')

function FreeMB { [int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1024) }

# Orchestrator: payments on. The reconciler's back-off cap is lowered from 5 min to 60 s so
# an attempt left UNKNOWN by an outage is re-checked within a minute of the recovery (the
# harness waits, it does not change what is checked).
$OrchEnv = @{ 'PAYMENT_INITIATOR_ENABLED' = 'true'; 'PAYMENT_RECONCILE_MAX_BACKOFF' = '60s' }
$PayEnv = @{ 'PAYMENT_DELAYED_OUTCOME_MS' = '5000' }

function Start-All([hashtable]$payEnv = $PayEnv) {
    Start-Svc 'inventory' | Out-Null
    Start-Svc 'payment' $payEnv | Out-Null
    Start-Svc 'orchestrator' $OrchEnv | Out-Null
    Start-Svc 'gateway' | Out-Null
    Wait-ConsumersAssigned @('inventory-orders', 'orchestrator-inventory') | Out-Null
}
function Stop-All { foreach ($n in $AllSvcs) { Save-SvcLogs $n; Kill-Svc $n } }
function Pids { return (($AllSvcs | ForEach-Object { $p = Get-SvcProcess $_; if ($p) { "$_=$($p.Id)" } }) -join ' ') }

function Invoke-Compose([string[]]$composeArgs) {
    $ErrorActionPreference = 'Continue'   # docker prints progress on stderr
    Push-Location $script:Root
    try { & docker compose @script:ComposeFiles @composeArgs 2>$null | Out-Null } finally { Pop-Location }
}

function Login([string]$user) {
    $dev = Get-DevEnv
    $r = Invoke-Http 'POST' "$GW/auth/login" '' @{} ((@{ username = $user; password = $dev["IDENTITY_SEED_PASSWORD_$($user.ToUpper())"] }) | ConvertTo-Json -Compress)
    if ($r.Status -ne 200) { throw "login $user failed: $($r.Status)" }
    return ($r.Body | ConvertFrom-Json).accessToken
}

# Five fresh SKUs: three with plenty, two scarce (some orders are rejected on purpose).
function New-RunData {
    $prefix = "SKU-$Scenario" + "R$Run-" + ([guid]::NewGuid().ToString('N').Substring(0, 4).ToUpper()) + '-'
    $initial = @{ ($prefix + 'A') = 200; ($prefix + 'B') = 200; ($prefix + 'C') = 200; ($prefix + 'D') = 8; ($prefix + 'E') = 3 }
    foreach ($k in $initial.Keys) {
        $r = Invoke-Http 'PUT' "$INV/test/stock/$k" '' @{} ('{"available":' + $initial[$k] + '}')
        if ($r.Status -ne 200) { throw "seed $k failed: $($r.Status)" }
    }
    $json = '{' + (($initial.Keys | Sort-Object | ForEach-Object { '"' + $_ + '":' + $initial[$_] }) -join ',') + '}'
    [System.IO.File]::WriteAllText((Join-Path $script:RunDir ("initial-" + $prefix.TrimEnd('-') + ".json")), $json)
    return @{ prefix = $prefix; initial = $initial; skus = @($initial.Keys | Sort-Object) }
}

# Burst through the gateway. $kind(i) picks the payment scenario by price (contracts/http.md):
# 'S' = SUCCESS (quantity 1-3 x 100, total ends in 00), 'D' = DELAYED_SUCCESS (1 x 1091).
# $at[i] runs before order i. Every answer's status is counted.
function New-Burst($data, [hashtable]$tokens, [int]$n, [scriptblock]$kind, [hashtable]$at) {
    $made = New-Object System.Collections.ArrayList
    $codes = @{}
    for ($i = 1; $i -le $n; $i++) {
        if ($at -and $at.ContainsKey($i)) { & $at[$i] }
        $user = if ($i % 2) { 'alice' } else { 'bob' }
        $sku = $data.skus[(Get-Random -Maximum 5)]
        if ((& $kind $i) -eq 'D') { $q = 1; $price = 1091 } else { $q = Get-Random -Minimum 1 -Maximum 4; $price = 100 }
        $body = '{"items":[{"sku":"' + $sku + '","quantity":' + $q + ',"unitPriceMinor":' + $price + '}],"currency":"EGP"}'
        $r = Invoke-Http 'POST' "$GW/orders" $tokens[$user] @{ 'Idempotency-Key' = 'flt-' + [guid]::NewGuid().ToString('N') } $body
        $codes["$($r.Status)"] = 1 + [int]$codes["$($r.Status)"]
        if ($r.Status -eq 201) { [void]$made.Add(@{ id = ($r.Body | ConvertFrom-Json).orderId; user = $user }) }
    }
    return @{ made = $made; codes = $codes }
}
function Codes([hashtable]$c) { return (($c.Keys | Sort-Object | ForEach-Object { "$_ x$($c[$_])" }) -join ', ') }

function RunScope([string]$prefix) { return "SELECT DISTINCT order_id FROM orders.order_items WHERE sku LIKE '$prefix%'" }
function Sql1([string]$q) { return (Invoke-AdminSql $q)[0] }
function CountOf([string]$prefix, [string]$where) { return [int](Sql1 "SELECT count(*) FROM orders.orders WHERE id IN ($(RunScope $prefix)) AND $where;") }

# Idle = no order of the run in a non-final state, both outboxes drained, no adapter callback
# of the run still PENDING, both groups at lag 0; twice in a row. Returns seconds, or -1 on
# timeout (the final check then reports what is stuck; nothing is thrown away).
function Wait-Idle([string]$prefix) {
    $start = Get-Date
    $streak = 0
    while (((Get-Date) - $start).TotalSeconds -lt $IdleTimeout) {
        try {
            $v = (Invoke-AdminSql @"
SELECT (SELECT count(*) FROM orders.orders WHERE id IN ($(RunScope $prefix)) AND status IN ('PENDING','STOCK_RESERVED','PAYMENT_PENDING','PAYMENT_UNKNOWN')),
       (SELECT count(*) FROM orders.outbox WHERE published_at IS NULL),
       (SELECT count(*) FROM inventory.outbox WHERE published_at IS NULL),
       (SELECT count(*) FROM payments.callbacks c JOIN payments.payments p ON p.attempt_id = c.attempt_id
         WHERE c.status = 'PENDING' AND p.order_id IN ($(RunScope $prefix)));
"@)[0] -split '\|'
            $l1 = Get-GroupLag 'inventory-orders'
            $l2 = Get-GroupLag 'orchestrator-inventory'
            if (([int]$v[0] + [int]$v[1] + [int]$v[2] + [int]$v[3]) -eq 0 -and $l1 -eq 0 -and $l2 -eq 0) { $streak++ } else { $streak = 0 }
            if ($streak -ge 2) { return [math]::Round(((Get-Date) - $start).TotalSeconds) }
        } catch { $streak = 0 }
        Start-Sleep -Seconds 2
    }
    return -1
}

# Nothing stuck: non-final orders of the run, and whether each PAYMENT_* one is listed.
function Test-NothingStuck([string]$prefix, [string]$supportToken) {
    # plain assignment: Invoke-AdminSql returns ,@(rows); wrapping it in @() again would turn
    # an EMPTY result into one (empty) element and count a phantom stuck order
    $rows = Invoke-AdminSql "SELECT id || '|' || status FROM orders.orders WHERE id IN ($(RunScope $prefix)) AND status IN ('PENDING','STOCK_RESERVED','PAYMENT_PENDING','PAYMENT_UNKNOWN');"
    $listed = @{}
    $ex = Invoke-Http 'GET' "$GW/admin/exceptions?limit=100" $supportToken @{} ''
    if ($ex.Status -eq 200) { foreach ($it in ($ex.Body | ConvertFrom-Json).items) { $listed[$it.orderId] = $it.kind } }
    $stuck = 0; $paymentListed = 0; $paymentUnlisted = 0
    foreach ($r in $rows) {
        $id, $st = $r -split '\|'
        if ($st -like 'PAYMENT_*') { if ($listed.ContainsKey($id)) { $paymentListed++ } else { $paymentUnlisted++ } } else { $stuck++ }
    }
    return [ordered]@{ ok = ($stuck -eq 0 -and $paymentUnlisted -eq 0); nonFinal = $rows.Count; stuckNotPayment = $stuck; paymentListed = $paymentListed; paymentUnlisted = $paymentUnlisted }
}

function Status-Counts([string]$prefix) {
    $out = [ordered]@{}
    foreach ($r in (Invoke-AdminSql "SELECT status || coalesce('/' || status_reason, '') || '|' || count(*) FROM orders.orders WHERE id IN ($(RunScope $prefix)) GROUP BY status, status_reason ORDER BY status, status_reason;")) {
        $k, $v = $r -split '\|'; $out[$k] = [int]$v
    }
    return $out
}

function Topic-EndOffsets([string]$topic) {
    $sum = 0
    foreach ($l in (Invoke-Kafka @('/opt/kafka/bin/kafka-get-offsets.sh', '--bootstrap-server', 'kafka:19092', '--topic', $topic))) {
        if ($l -match "^$([regex]::Escape($topic)):\d+:(\d+)$") { $sum += [int64]$Matches[1] }
    }
    return $sum
}

function Save-Result($data, [string]$injected, $evidence, [int]$idle, [bool]$scenarioOk, [string]$tokenSupport) {
    $inv = Test-Invariants $data.prefix $data.initial
    $final = Test-NothingStuck $data.prefix $tokenSupport
    $invOk = @($inv.Values | Where-Object { -not $_.ok }).Count -eq 0
    $ok = $scenarioOk -and $invOk -and $final.ok -and $idle -ge 0
    $invOut = [ordered]@{}
    foreach ($k in $inv.Keys) { $invOut[($k -split ' ')[0]] = [ordered]@{ ok = $inv[$k].ok; numbers = $inv[$k].numbers } }
    $obj = [ordered]@{
        scenario = $Scenario; run = $Run; result = $(if ($ok) { 'PASS' } else { 'FAIL' })
        injected = $injected; idleSeconds = $idle; scenarioChecks = $scenarioOk
        evidence = $evidence; statuses = (Status-Counts $data.prefix); nothingStuck = $final
        invariants = $invOut; invariantsOk = $invOk; prefix = $data.prefix
        startedAt = $script:StartedAt; finishedAt = (Get-Date).ToUniversalTime().ToString('o'); freeMemoryMBAtStart = $script:FreeAtStart
    }
    $file = Join-Path $RawDir "$Scenario-run$Run.json"
    [System.IO.File]::WriteAllText($file, ($obj | ConvertTo-Json -Depth 6))
    $c = if ($ok) { 'Green' } else { 'Red' }
    Write-Host ("==> {0} run {1}: {2} (idle {3} s) scenarioChecks={4} invariants={5} nothingStuck={6}" -f $Scenario, $Run, $obj.result, $idle, $scenarioOk, $invOk, $final.ok) -ForegroundColor $c
    Write-Host "    raw: $file"
    return $ok
}

# ================================================================================================
function F1 {
    Start-All
    $data = New-RunData
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }; $sam = Login 'sam'
    $pids0 = Pids
    $script:downAt = $null
    $burst = New-Burst $data $t 40 { 'S' } @{ 10 = { Invoke-Compose @('stop', 'kafka'); $script:downAt = Get-Date } }
    # keep Kafka down for 120 s in total, sampling the outbox backlog
    $peakO = 0; $peakI = 0
    while (((Get-Date) - $script:downAt).TotalSeconds -lt 120) {
        $v = (Invoke-AdminSql 'SELECT (SELECT count(*) FROM orders.outbox WHERE published_at IS NULL), (SELECT count(*) FROM inventory.outbox WHERE published_at IS NULL);')[0] -split '\|'
        $peakO = [math]::Max($peakO, [int]$v[0]); $peakI = [math]::Max($peakI, [int]$v[1])
        Start-Sleep -Seconds 5
    }
    $downS = [math]::Round(((Get-Date) - $script:downAt).TotalSeconds)
    Invoke-Compose @('start', 'kafka')
    $idle = Wait-Idle $data.prefix
    $wrong = @($burst.codes.Keys | Where-Object { $_ -ne '201' -and $_ -ne '503' }).Count
    $same = ($pids0 -eq (Pids))
    $ev = [ordered]@{ kafkaDownSeconds = $downS; gatewayAnswers = (Codes $burst.codes); answersOtherThan201or503 = $wrong
        outboxPeakUnpublishedOrchestrator = $peakO; outboxPeakUnpublishedInventory = $peakI; samePids = $same; created = $burst.made.Count }
    return Save-Result $data 'docker compose stop kafka at order 10 of 40; started again 120 s later' $ev $idle ($wrong -eq 0 -and $peakO -gt 0 -and $same) $sam
}

function F2 {
    Start-All @{ 'PAYMENT_DELAYED_OUTCOME_MS' = '20000' }   # callbacks fall due while Postgres is down
    $data = New-RunData
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }; $sam = Login 'sam'
    $burst = New-Burst $data $t 20 { 'D' } @{}
    $deadline = (Get-Date).AddSeconds(60)
    while ((CountOf $data.prefix "status = 'PAYMENT_PENDING'") -lt 5 -and (Get-Date) -lt $deadline) { Start-Sleep -Seconds 1 }
    $pending = CountOf $data.prefix "status = 'PAYMENT_PENDING'"
    $pids0 = Pids
    Invoke-Compose @('stop', 'postgres'); $downAt = Get-Date
    $checks = 0; $aliveAll = $true
    while (((Get-Date) - $downAt).TotalSeconds -lt 45) {
        $checks++
        if ((Pids) -ne $pids0) { $aliveAll = $false }
        Start-Sleep -Seconds 3
    }
    $downS = [math]::Round(((Get-Date) - $downAt).TotalSeconds)
    Invoke-Compose @('start', 'postgres')
    $idle = Wait-Idle $data.prefix
    $same = ($pids0 -eq (Pids))
    $ev = [ordered]@{ paymentPendingWhenStopped = $pending; postgresDownSeconds = $downS; pidChecksDuringOutage = $checks; allPidsAliveDuringOutage = $aliveAll
        samePidsAfter = $same; created = $burst.made.Count; gatewayAnswers = (Codes $burst.codes)
        confirmed = (CountOf $data.prefix "status = 'CONFIRMED'") }
    return Save-Result $data 'docker compose stop postgres for 45 s with orders PAYMENT_PENDING (DELAYED_SUCCESS, outcome after 20 s)' $ev $idle ($pending -ge 5 -and $aliveAll -and $same) $sam
}

function F3 {
    Start-All
    $data = New-RunData
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }; $sam = Login 'sam'
    $failOpen0 = @(Select-String -Path (Join-Path $script:RunDir 'gateway.log') -Pattern 'rate_limit_fail_open' -SimpleMatch).Count
    $pids0 = Pids
    $script:reads = @{}
    $burst = New-Burst $data $t 30 { 'S' } @{ 10 = { Invoke-Compose @('stop', 'redis') } }
    # status reads while Redis is still down
    foreach ($o in $burst.made) { $r = Invoke-Http 'GET' "$GW/orders/$($o.id)" $t[$o.user] @{} ''; $script:reads["$($r.Status)"] = 1 + [int]$script:reads["$($r.Status)"] }
    Invoke-Compose @('start', 'redis')
    $idle = Wait-Idle $data.prefix
    $failOpen = @(Select-String -Path (Join-Path $script:RunDir 'gateway.log') -Pattern 'rate_limit_fail_open' -SimpleMatch).Count - $failOpen0
    $same = ($pids0 -eq (Pids))
    $readsOk = ($script:reads.Keys | Where-Object { $_ -ne '200' }).Count -eq 0
    $ev = [ordered]@{ gatewayAnswers = (Codes $burst.codes); statusReadsWhileRedisDown = (Codes $script:reads); failOpenWarnings = $failOpen; samePids = $same; created = $burst.made.Count }
    $allCreated = ($burst.codes.Keys | Where-Object { $_ -ne '201' }).Count -eq 0
    return Save-Result $data 'docker compose stop redis at order 10 of 30; reads of every order while it is down; then started' $ev $idle ($allCreated -and $readsOk -and $failOpen -ge 1 -and $same) $sam
}

function F4 {
    Start-All
    $data = New-RunData
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }; $sam = Login 'sam'
    $script:killAt = $null
    $burst = New-Burst $data $t 20 { param($i) if ($i % 2) { 'D' } else { 'S' } } @{ 10 = { Kill-Svc 'payment'; $script:killAt = Get-Date } }
    $peakUnknown = 0; $peakPending = 0
    while (((Get-Date) - $script:killAt).TotalSeconds -lt 90) {
        $peakUnknown = [math]::Max($peakUnknown, (CountOf $data.prefix "status = 'PAYMENT_UNKNOWN'"))
        $peakPending = [math]::Max($peakPending, (CountOf $data.prefix "status = 'PAYMENT_PENDING'"))
        Start-Sleep -Seconds 3
    }
    $downS = [math]::Round(((Get-Date) - $script:killAt).TotalSeconds)
    Start-Svc 'payment' $PayEnv | Out-Null
    $idle = Wait-Idle $data.prefix
    $failedByTimeout = CountOf $data.prefix "status = 'CANCELLED' AND status_reason = 'PAYMENT_FAILED'"
    $ev = [ordered]@{ adapterDownSeconds = $downS; peakPaymentUnknown = $peakUnknown; peakPaymentPending = $peakPending
        cancelledPaymentFailed = $failedByTimeout; confirmed = (CountOf $data.prefix "status = 'CONFIRMED'"); created = $burst.made.Count; gatewayAnswers = (Codes $burst.codes) }
    return Save-Result $data 'adapter killed (PID) at order 10 of 20 (half DELAYED_SUCCESS), restarted 90 s later' $ev $idle (($peakUnknown + $peakPending) -gt 0 -and $failedByTimeout -eq 0) $sam
}

function Get-Snapshot([string]$prefix) {
    $so = RunScope $prefix
    return (Invoke-AdminSql @"
WITH so AS ($so)
SELECT md5(COALESCE((SELECT string_agg(o.id || o.status || COALESCE(o.status_reason,'') || o.cancel_requested || o.updated_at, ',' ORDER BY o.id) FROM orders.orders o JOIN so ON so.order_id = o.id), '')),
       md5(COALESCE((SELECT string_agg(h.id::text || h.to_status, ',' ORDER BY h.id) FROM orders.order_history h JOIN so ON so.order_id = h.order_id), '')),
       md5(COALESCE((SELECT string_agg(r.order_id || r.status, ',' ORDER BY r.order_id) FROM inventory.reservations r JOIN so ON so.order_id = r.order_id), '')),
       md5(COALESCE((SELECT string_agg(s.sku || s.available, ',' ORDER BY s.sku) FROM inventory.stock s WHERE s.sku LIKE '$prefix%'), '')),
       md5(COALESCE((SELECT string_agg(p.order_id || p.status || p.attempt_id, ',' ORDER BY p.order_id) FROM orders.payment_attempts p JOIN so ON so.order_id = p.order_id), '')),
       (SELECT count(*) FROM payments.charges c JOIN payments.payments p ON p.attempt_id = c.attempt_id JOIN so ON so.order_id = p.order_id),
       (SELECT count(*) FROM orders.processed_events), (SELECT count(*) FROM inventory.processed_events);
"@)[0]
}

function F5 {
    Start-All
    $data = New-RunData
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }; $sam = Login 'sam'
    $burst = New-Burst $data $t 40 { 'S' } @{}
    foreach ($o in ($burst.made | Select-Object -First 5)) { [void](Invoke-Http 'POST' "$GW/orders/$($o.id)/cancel" $t[$o.user] @{} '') }
    $idle0 = Wait-Idle $data.prefix
    $before = Get-Snapshot $data.prefix
    $endO0 = Topic-EndOffsets 'orderflow.orders.v1'; $endI0 = Topic-EndOffsets 'orderflow.inventory.v1'
    $so = RunScope $data.prefix
    $resetO = [int](Sql1 "WITH u AS (UPDATE orders.outbox SET published_at = NULL WHERE msg_key IN (SELECT order_id::text FROM ($so) s) RETURNING 1) SELECT count(*) FROM u;")
    $resetI = [int](Sql1 "WITH u AS (UPDATE inventory.outbox SET published_at = NULL WHERE msg_key IN (SELECT order_id::text FROM ($so) s) RETURNING 1) SELECT count(*) FROM u;")
    $idle = Wait-Idle $data.prefix
    $endO1 = Topic-EndOffsets 'orderflow.orders.v1'; $endI1 = Topic-EndOffsets 'orderflow.inventory.v1'
    $after = Get-Snapshot $data.prefix
    $bp = $before -split '\|'; $ap = $after -split '\|'
    # the last two columns are the inbox sizes (global): they must not grow either
    $same = ($before -eq $after)
    $ev = [ordered]@{ outboxRowsResetOrchestrator = $resetO; outboxRowsResetInventory = $resetI
        republishedOrdersTopic = ($endO1 - $endO0); republishedInventoryTopic = ($endI1 - $endI0)
        snapshotIdentical = $same; snapshotBefore = $before; snapshotAfter = $after; idleBeforeReplaySeconds = $idle0; created = $burst.made.Count }
    $ok = $same -and ($endO1 - $endO0) -eq $resetO -and ($endI1 - $endI0) -eq $resetI -and $resetO -gt 0 -and $resetI -gt 0
    return Save-Result $data "UPDATE outbox SET published_at = NULL for every outbox row of the run's orders, both services (admin SQL), while idle" $ev $idle $ok $sam
}

function F6 {
    $free = FreeMB
    $twoInv = $free -ge $SecondInventoryMinFreeMB
    Start-All
    Start-Svc 'orchestrator2' $OrchEnv | Out-Null
    if ($twoInv) { Start-Svc 'inventory2' | Out-Null }
    Wait-ConsumersAssigned @('inventory-orders', 'orchestrator-inventory') | Out-Null
    $members = @{}
    foreach ($g in @('inventory-orders', 'orchestrator-inventory')) {
        $m = Invoke-Kafka @('/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server', 'kafka:19092', '--describe', '--group', $g, '--members')
        $members[$g] = @($m | Where-Object { $_ -match "^$g\s" }).Count
    }
    $data = New-RunData
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }; $sam = Login 'sam'
    $burst = New-Burst $data $t 60 { param($i) if ($i % 3 -eq 0) { 'D' } else { 'S' } } @{}
    $idle = Wait-Idle $data.prefix
    $so = RunScope $data.prefix
    $dups = (Invoke-AdminSql @"
WITH so AS ($so)
SELECT (SELECT count(*) FROM (SELECT msg_key FROM orders.outbox WHERE event_type = 'OrderConfirmed' AND msg_key IN (SELECT order_id::text FROM so) GROUP BY msg_key HAVING count(*) > 1) x),
       (SELECT count(*) FROM (SELECT msg_key FROM orders.outbox WHERE event_type = 'OrderCancelled' AND msg_key IN (SELECT order_id::text FROM so) GROUP BY msg_key HAVING count(*) > 1) x),
       (SELECT count(*) FROM (SELECT order_id FROM orders.order_history WHERE "trigger" IN ('PaymentInitiated','PaymentConfirmed') AND order_id IN (SELECT order_id FROM so) GROUP BY order_id, "trigger" HAVING count(*) > 1) x),
       (SELECT count(*) FROM (SELECT p.order_id FROM payments.payments p WHERE p.order_id IN (SELECT order_id FROM so) GROUP BY p.order_id HAVING count(*) > 1) x);
"@)[0] -split '\|'
    $o2log = Join-Path $script:RunDir 'orchestrator2.log'
    $o2lines = if (Test-Path $o2log) { @(Get-Content $o2log).Count } else { 0 }
    $ev = [ordered]@{ orchestrators = 2; inventories = $(if ($twoInv) { 2 } else { 1 }); freeMemoryMBBeforeStart = $free
        secondInventory = $(if ($twoInv) { 'started' } else { "not run: free memory $free MB < $SecondInventoryMinFreeMB MB" })
        groupMembersInventoryOrders = $members['inventory-orders']; groupMembersOrchestratorInventory = $members['orchestrator-inventory']
        ordersWithTwoOrderConfirmed = [int]$dups[0]; ordersWithTwoOrderCancelled = [int]$dups[1]; ordersWithRepeatedPaymentHistory = [int]$dups[2]
        ordersWithTwoAdapterPayments = [int]$dups[3]; orchestrator2LogLines = $o2lines; created = $burst.made.Count; gatewayAnswers = (Codes $burst.codes) }
    $ok = ($members['orchestrator-inventory'] -ge 2) -and ([int]$dups[0] + [int]$dups[1] + [int]$dups[2] + [int]$dups[3]) -eq 0
    if ($twoInv) { $ok = $ok -and $members['inventory-orders'] -ge 2 }
    return Save-Result $data "second Orchestrator (127.0.0.1:8090, same DB and groups)$(if ($twoInv) { ' and second Inventory (8091)' }); 60-order burst, every third DELAYED_SUCCESS" $ev $idle $ok $sam
}

function Send-Raw([string]$topic, [string]$key, [string]$value) {
    $ErrorActionPreference = 'Continue'
    Push-Location $script:Root
    try {
        ($key + '|' + $value) | & docker compose @script:ComposeFiles exec -T kafka /opt/kafka/bin/kafka-console-producer.sh `
            --bootstrap-server kafka:19092 --topic $topic --producer-property acks=all --property parse.key=true --property 'key.separator=|' 2>$null
    } finally { Pop-Location }
}

function F7 {
    Start-All
    $data = New-RunData
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }; $sam = Login 'sam'
    $k1 = [guid]::NewGuid().ToString(); $k2 = [guid]::NewGuid().ToString()
    $v1 = '{"eventId": not-json'
    $v2 = '{"type":"InventoryReserved","version":1,"occurredAt":"2026-12-06T10:00:00.000Z","orderId":"' + $k2 + '","correlationId":"' + $k2 + '","causationId":"' + $k2 + '","producer":"inventory","data":{}}'
    $burst = New-Burst $data $t 20 { 'S' } @{ 10 = { Send-Raw 'orderflow.orders.v1' $k1 $v1; Send-Raw 'orderflow.inventory.v1' $k2 $v2 } }
    $idle = Wait-Idle $data.prefix
    $res = [ordered]@{}
    foreach ($c in @(@('orders', 'orderflow.orders.v1.dlq', $k1, $v1), @('inventory', 'orderflow.inventory.v1.dlq', $k2, $v2))) {
        $lines = @(Invoke-Kafka @('/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', 'kafka:19092', '--topic', $c[1], '--from-beginning',
                '--property', 'print.key=true', '--property', 'print.headers=true', '--timeout-ms', '10000') | Where-Object { $_ -like "*$($c[2])*" })
        $reason = if ($lines.Count -gt 0 -and $lines[0] -match 'x-dlq-reason:([A-Z_]+)') { $Matches[1] } else { '-' }
        $bytesSame = $lines.Count -gt 0 -and $lines[0].EndsWith("`t" + $c[3])
        $res["$($c[0])DlqRecords"] = $lines.Count; $res["$($c[0])DlqReason"] = $reason; $res["$($c[0])ValueUnchanged"] = $bytesSame
    }
    $res['created'] = $burst.made.Count; $res['gatewayAnswers'] = (Codes $burst.codes)
    $ok = $res['ordersDlqRecords'] -ge 1 -and $res['inventoryDlqRecords'] -ge 1 -and $res['ordersValueUnchanged'] -and $res['inventoryValueUnchanged']
    return Save-Result $data 'one not-JSON record on orderflow.orders.v1 and one envelope-invalid record on orderflow.inventory.v1 at order 10 of 20' $res $idle $ok $sam
}

# ---- main ---------------------------------------------------------------------------------------
$script:FreeAtStart = FreeMB
if ($script:FreeAtStart -lt $MinFreeMB) { Write-Host "STOP: free memory $($script:FreeAtStart) MB is under the $MinFreeMB MB floor; $Scenario not run" -ForegroundColor Red; exit 3 }
$script:StartedAt = (Get-Date).ToUniversalTime().ToString('o')
Write-Host "==> $Scenario run $Run (free memory $($script:FreeAtStart) MB)" -ForegroundColor Cyan
foreach ($n in $AllSvcs) { Kill-Svc $n }
if (-not $SkipBuild) { Build-Services }
$script:LogArchiveDir = Join-Path $script:RunDir "logs\$Scenario-run$Run"
$ok = $false
try { $ok = (@(& $Scenario)[-1] -eq $true) }
catch { Write-Host "    ERROR: $_" -ForegroundColor Red; $ok = $false }
finally {
    # a fault left in place must never outlive the run
    Invoke-Compose @('start', 'kafka', 'postgres', 'redis')
    Stop-All
}
if ($ok) { Write-Host "FAULT ${Scenario}: PASS" -ForegroundColor Green; exit 0 }
Write-Host "FAULT ${Scenario}: FAIL" -ForegroundColor Red
exit 1
