<#
.SYNOPSIS
  Task 18 restart/replay scenarios S1-S8 (plus S3b) with real processes, each run followed
  by the invariants I1-I5 (scripts\lib\invariants.ps1).

.DESCRIPTION
    .\scripts\kill-restart.ps1 build          # once (jar, testhooks exe, gateway dist)
    .\scripts\scenarios.ps1                   # all scenarios, 3 runs each
    .\scripts\scenarios.ps1 -Scenario S3 -Runs 1
    .\scripts\scenarios.ps1 -Scenario S1,S2 -Out scenario-results-chunkA.md
    .\scripts\scenarios.ps1 -Scenario S4 -Runs 1 -StartRun 2 -Out scenario-results-S4-r2.md

  A hook that does not halt its service within the wait fails the run ("hook did not fire
  within N s"); the service is killed by its PID file first. Every process's log of a run
  is kept in .run\logs\<scenario>-run<N>\.

  Each run seeds 5 fresh SKUs (prefix SKU-S<n>R<run>-<rand>-; two of them scarce, so
  some orders are rejected), creates a burst of 50 orders through the gateway
  (alice and bob), cancels some, injects the scenario's fault, waits for idle
  (no PENDING order of the run, both outboxes drained, both consumer groups at
  lag 0, twice in a row) and checks the invariants.

    S1 kill Inventory (PID) in the middle of the burst, restart it
    S2 kill the Orchestrator while orders and inventory results are in flight
    S3 Inventory relay halts between send and mark (hook), restart: duplicates on the topic
    S3b Orchestrator relay halts between send and mark (testhooks build), restart: OrderCreated twice
    S4 each consumer halts between DB commit and offset commit (hooks), restart
    S5 docker compose restart kafka mid-flow
    S6 replay: reset both consumer groups to earliest when idle; nothing may change
    S7 a poisoned record in the middle of the burst on each topic -> DLQ
    S8 docker compose restart postgres mid-burst; services reconnect without a restart

  Results: .run\scenario-results.md (or -Out), rewritten after every run, and per-run
  lines on the console.
  Run it from PowerShell, or from another shell with output redirected to a
  file: the services it starts inherit its stdout.
#>
[CmdletBinding()]
param(
    [ValidateSet('S1', 'S2', 'S3', 'S3b', 'S4', 'S5', 'S6', 'S7', 'S8', 'all')]
    [string[]]$Scenario = @('all'),
    [int]$Runs = 3,
    # first run number (to run one run per invocation: -Runs 1 -StartRun 2)
    [int]$StartRun = 1,
    [int]$Orders = 50,
    [int]$IdleTimeout = 300,
    # file name under .run\; rewritten after every run so a crash keeps finished rows
    [string]$Out = 'scenario-results.md',
    # this machine has 16 GB and often little free: never start a run below this floor
    [int]$MinFreeMB = 2500
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib\services.ps1')
. (Join-Path $PSScriptRoot 'lib\invariants.ps1')

$GW = 'http://127.0.0.1:3000'
$INV = 'http://127.0.0.1:8081'
$script:Table = New-Object System.Collections.ArrayList
$script:AllPrefixes = New-Object System.Collections.ArrayList

function Ensure-Up {
    foreach ($n in @('inventory', 'orchestrator', 'gateway')) {
        if (-not (Get-SvcProcess $n)) { Start-Svc $n | Out-Null }
    }
    # Every scenario injects its fault at a fixed order number and assumes both consumers
    # are reading by then. After a kill -9 (between scenarios) the group waits out the
    # dead member's session first, so wait for live owners of all partitions.
    $waited = Measure-Command { Wait-ConsumersAssigned @('inventory-orders', 'orchestrator-inventory') | Out-Null }
    if ($waited.TotalSeconds -ge 3) { Write-Host ("    consumer groups assigned after {0:N0} s" -f $waited.TotalSeconds) }
}

function Login([string]$user) {
    $dev = Get-DevEnv
    $r = Invoke-Http 'POST' "$GW/auth/login" '' @{} ((@{ username = $user; password = $dev["IDENTITY_SEED_PASSWORD_$($user.ToUpper())"] }) | ConvertTo-Json -Compress)
    if ($r.Status -ne 200) { throw "login $user failed: $($r.Status)" }
    return ($r.Body | ConvertFrom-Json).accessToken
}

# New-RunData seeds 5 fresh SKUs: three with plenty, two scarce.
function New-RunData([string]$s, [int]$run) {
    $prefix = "SKU-$($s.ToUpper())" + "R$run-" + ([guid]::NewGuid().ToString('N').Substring(0, 4).ToUpper()) + '-'
    $initial = @{ ($prefix + 'A') = 60; ($prefix + 'B') = 60; ($prefix + 'C') = 60; ($prefix + 'D') = 8; ($prefix + 'E') = 3 }
    foreach ($k in $initial.Keys) {
        $r = Invoke-Http 'PUT' "$INV/test/stock/$k" '' @{} ('{"available":' + $initial[$k] + '}')
        if ($r.Status -ne 200) { throw "seed $k failed: $($r.Status)" }
    }
    $json = '{' + (($initial.Keys | Sort-Object | ForEach-Object { '"' + $_ + '":' + $initial[$_] }) -join ',') + '}'
    [System.IO.File]::WriteAllText((Join-Path $script:RunDir ("initial-" + $prefix.TrimEnd('-') + ".json")), $json)
    [void]$script:AllPrefixes.Add(@{ prefix = $prefix; initial = $initial })
    return @{ prefix = $prefix; initial = $initial; skus = @($initial.Keys | Sort-Object) }
}

# Burst of orders through the gateway; $at[i] (scriptblock) runs before order i.
function New-Burst($data, [hashtable]$tokens, [hashtable]$at) {
    $made = New-Object System.Collections.ArrayList
    $failed = 0
    for ($i = 1; $i -le $Orders; $i++) {
        if ($at.ContainsKey($i)) { & $at[$i] }
        $user = if ($i % 2) { 'alice' } else { 'bob' }
        $sku = $data.skus[(Get-Random -Maximum 5)]
        $q = Get-Random -Minimum 1 -Maximum 4
        $body = '{"items":[{"sku":"' + $sku + '","quantity":' + $q + ',"unitPriceMinor":100}],"currency":"EGP"}'
        $r = Invoke-Http 'POST' "$GW/orders" $tokens[$user] @{ 'Idempotency-Key' = 'scn-' + [guid]::NewGuid().ToString('N') } $body
        if ($r.Status -eq 201) { [void]$made.Add(@{ id = ($r.Body | ConvertFrom-Json).orderId; user = $user }) } else { $failed++ }
    }
    return @{ made = $made; failed = $failed }
}

# Cancel n random orders of the run (owner token); retries a 503 a few times.
function Invoke-Cancels($burst, [hashtable]$tokens, [int]$n) {
    $codes = @{}
    $pick = $burst.made | Get-Random -Count ([Math]::Min($n, $burst.made.Count))
    foreach ($o in $pick) {
        for ($try = 0; $try -lt 5; $try++) {
            $r = Invoke-Http 'POST' "$GW/orders/$($o.id)/cancel" $tokens[$o.user] @{} ''
            if ($r.Status -ne 503 -and $r.Status -ne 0) { break }
            Start-Sleep -Seconds 2
        }
        $codes["$($r.Status)"] = 1 + [int]$codes["$($r.Status)"]
    }
    return (($codes.Keys | Sort-Object | ForEach-Object { "$_ x$($codes[$_])" }) -join ', ')
}

# Idle = no PENDING order of the run, both outboxes drained, both groups at lag 0;
# twice in a row, 1 s apart.
function Wait-Idle([string]$prefix) {
    $start = Get-Date
    $streak = 0
    while (((Get-Date) - $start).TotalSeconds -lt $IdleTimeout) {
        try {
            $v = (Invoke-AdminSql @"
SELECT (SELECT count(*) FROM orders.orders o WHERE o.status = 'PENDING' AND o.id IN
          (SELECT order_id FROM orders.order_items WHERE sku LIKE '$prefix%')),
       (SELECT count(*) FROM orders.outbox WHERE published_at IS NULL),
       (SELECT count(*) FROM inventory.outbox WHERE published_at IS NULL);
"@)[0] -split '\|'
            $l1 = Get-GroupLag 'inventory-orders'
            $l2 = Get-GroupLag 'orchestrator-inventory'
            if ([int]$v[0] -eq 0 -and [int]$v[1] -eq 0 -and [int]$v[2] -eq 0 -and $l1 -eq 0 -and $l2 -eq 0) { $streak++ } else { $streak = 0 }
            if ($streak -ge 2) { return [math]::Round(((Get-Date) - $start).TotalSeconds) }
        } catch { $streak = 0 }
        Start-Sleep -Seconds 1
    }
    throw "not idle after $IdleTimeout s"
}

# Send-Raw writes one record exactly as given. D-80: Windows PowerShell 5.1 writes text piped to a
# native command with [Console]::InputEncoding, and under code page 65001 (scripts\regression.ps1
# runs every step after `chcp 65001`) that encoding emits a UTF-8 BOM, so the key became
# EF BB BF + key and the consumers rightly sent S8's "byte for byte" duplicates to the DLQ
# (KEY_MISMATCH). Pipe with UTF-8 WITHOUT a BOM, for this call only, then restore the encoding.
function Send-Raw([string]$topic, [string]$key, [string]$value) {
    $ErrorActionPreference = 'Continue'
    Push-Location $script:Root
    $savedIn = [Console]::InputEncoding
    try {
        [Console]::InputEncoding = New-Object System.Text.UTF8Encoding($false)
        ($key + '|' + $value) | & docker compose @script:ComposeFiles exec -T kafka /opt/kafka/bin/kafka-console-producer.sh `
            --bootstrap-server kafka:19092 --topic $topic --producer-property acks=all --property parse.key=true --property 'key.separator=|' 2>$null
    } finally {
        [Console]::InputEncoding = $savedIn
        Pop-Location
    }
}

function Read-Topic([string]$topic, [switch]$Headers) {
    $a = @('/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', 'kafka:19092', '--topic', $topic, '--from-beginning',
           '--property', 'print.key=true', '--timeout-ms', '10000')
    if ($Headers) { $a += @('--property', 'print.headers=true') }
    return Invoke-Kafka $a
}

function Count-LogLines([string]$name, [string]$pattern) {
    $f = Svc-Log $name
    if (-not (Test-Path $f)) { return 0 }
    return @(Select-String -Path $f -Pattern $pattern -SimpleMatch).Count
}

# Wait-HookExit: a test hook must halt the service by itself. If it does not within
# $seconds, the service is killed by its PID file (so a second copy is never started next
# to it) and the run is aborted as FAIL "hook did not fire within N s": without the halt
# the run proves nothing, so it may never pass.
function Wait-HookExit([string]$name, [int]$seconds) {
    if (Wait-SvcExit $name $seconds) { return $true }
    Write-Host "    hook of $name did not fire within $seconds s: killing it by its PID file" -ForegroundColor Yellow
    Kill-Svc $name
    throw "HOOKTIMEOUT: hook did not fire within $seconds s ($name)"
}

function Record($s, $run, $data, $killed, $evidence, $idle) {
    $r = Test-Invariants $data.prefix $data.initial
    $ok = @($r.Values | Where-Object { -not $_.ok }).Count -eq 0
    $inv = ($r.Keys | ForEach-Object { ($_ -split ' ')[0] + '=' + $(if ($r[$_].ok) { 'PASS' } else { 'FAIL' }) }) -join ' '
    [void]$script:Table.Add([pscustomobject]@{ Scenario = $s; Run = $run; Result = $(if ($ok) { 'PASS' } else { 'FAIL' }); Killed = $killed
            Evidence = $evidence; IdleS = $idle; Invariants = $inv; I1 = $r['I1 stock conserved'].numbers
            I2 = $r['I2 one reservation, one answer per order'].numbers; I3 = $r['I3 outboxes drained, topic = outbox, valid envelopes'].numbers; I4 = $r['I4 state = history = reservation'].numbers
            I5 = $r['I5 inbox = distinct events handled'].numbers; Prefix = $data.prefix })
    $color = if ($ok) { 'Green' } else { 'Red' }
    Write-Host ("==> {0} run {1}: {2} (idle after {3} s) {4}" -f $s, $run, $(if ($ok) { 'PASS' } else { 'FAIL' }), $idle, $evidence) -ForegroundColor $color
}

# ---- scenarios -----------------------------------------------------------------

function S1($run) {
    Ensure-Up
    $data = New-RunData 'S1' $run
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }
    $before = Count-LogLines 'inventory' 'duplicate OrderCreated skipped'
    $burst = New-Burst $data $t @{ 20 = { Kill-Svc 'inventory' }; 40 = { Start-Svc 'inventory' | Out-Null } }
    $c = Invoke-Cancels $burst $t 8
    $idle = Wait-Idle $data.prefix
    Record 'S1' $run $data 'inventory (pid, at order 20)' "created=$($burst.made.Count) cancels=[$c]" $idle
}

function S2($run) {
    Ensure-Up
    $data = New-RunData 'S2' $run
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }
    $burst = New-Burst $data $t @{ 20 = { Kill-Svc 'orchestrator' }; 30 = { Start-Svc 'orchestrator' | Out-Null } }
    $c = Invoke-Cancels $burst $t 8
    $idle = Wait-Idle $data.prefix
    Record 'S2' $run $data 'orchestrator (pid, at order 20)' "created=$($burst.made.Count) rejected-while-down=$($burst.failed) cancels=[$c]" $idle
}

function S3($run) {
    Ensure-Up
    Kill-Svc 'inventory'
    Start-Svc 'inventory' @{} @('inventory.test.fail-between-send-and-mark=true', 'inventory.test.fail-between-send-and-mark-mode=halt') | Out-Null
    $data = New-RunData 'S3' $run
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }
    $script:halted = $false
    $burst = New-Burst $data $t @{ 30 = { $script:halted = Wait-HookExit 'inventory' 60; Start-Svc 'inventory' | Out-Null } }
    $c = Invoke-Cancels $burst $t 8
    $idle = Wait-Idle $data.prefix
    # Duplicates on orderflow.inventory.v1 for this run's events (allowed; the Orchestrator dedupes).
    $ids = Invoke-AdminSql "SELECT event_id::text FROM inventory.outbox WHERE msg_key IN (SELECT DISTINCT order_id::text FROM orders.order_items WHERE sku LIKE '$($data.prefix)%');"
    $topic = Read-Topic 'orderflow.inventory.v1'
    $dups = 0
    foreach ($id in $ids) { if (@($topic | Where-Object { $_ -like "*$id*" }).Count -gt 1) { $dups++ } }
    Record 'S3' $run $data 'inventory relay (hook: halt between send and mark)' "halted=$($script:halted) eventsSentTwice=$dups created=$($burst.made.Count) cancels=[$c]" $idle
    if (-not $script:halted) { $script:Table[$script:Table.Count - 1].Result = 'FAIL' }
}

# S3b (Gate #2): the ORCHESTRATOR relay halts between the broker ack and published_at
# (testhooks build + ORCHESTRATOR_TEST_HALT_BETWEEN_SEND_AND_MARK=1; only rows written
# after its start). After the restart the same OrderCreated is sent again: it must be on
# orderflow.orders.v1 twice and Inventory's inbox must absorb the second copy.
function S3b($run) {
    Ensure-Up
    $data = New-RunData 'S3b' $run
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }
    $invDup0 = Count-LogLines 'inventory' 'duplicate OrderCreated skipped'
    $script:halted = $false
    $burst = New-Burst $data $t @{
        20 = { Kill-Svc 'orchestrator'; Start-Svc 'orchestrator' @{ 'ORCHESTRATOR_TEST_HALT_BETWEEN_SEND_AND_MARK' = '1' } -NoWait | Out-Null }
        30 = { $script:halted = Wait-HookExit 'orchestrator' 90; Start-Svc 'orchestrator' | Out-Null }
    }
    $c = Invoke-Cancels $burst $t 8
    $idle = Wait-Idle $data.prefix
    $ids = Invoke-AdminSql "SELECT event_id::text FROM orders.outbox WHERE event_type = 'OrderCreated' AND msg_key IN (SELECT DISTINCT order_id::text FROM orders.order_items WHERE sku LIKE '$($data.prefix)%');"
    $topic = Read-Topic 'orderflow.orders.v1'
    $twice = 0
    foreach ($id in $ids) { if (@($topic | Where-Object { $_ -like "*$id*" }).Count -gt 1) { $twice++ } }
    $invDup = (Count-LogLines 'inventory' 'duplicate OrderCreated skipped') - $invDup0
    Record 'S3b' $run $data 'orchestrator relay (hook: halt between broker ack and published_at)' "halted=$($script:halted) orderCreatedOnTopicTwice=$twice inventoryDuplicateSkipped=$invDup created=$($burst.made.Count) refusedWhileDown=$($burst.failed) cancels=[$c]" $idle
    # The scenario only proves something if the window was really hit and absorbed.
    if (-not $script:halted -or $twice -lt 1 -or $invDup -lt 1) { $script:Table[$script:Table.Count - 1].Result = 'FAIL' }
}

function S4($run) {
    Ensure-Up
    $data = New-RunData 'S4' $run
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }
    $invDup0 = Count-LogLines 'inventory' 'duplicate OrderCreated skipped'
    Kill-Svc 'inventory'
    Start-Svc 'inventory' @{} @('inventory.test.fail-after-commit=true', 'inventory.test.fail-after-commit-mode=halt') | Out-Null
    $script:h1 = $false; $script:h2 = $false
    $burst = New-Burst $data $t @{
        10 = { $script:h1 = Wait-HookExit 'inventory' 60; Start-Svc 'inventory' | Out-Null }
        20 = { Kill-Svc 'orchestrator'; Start-Svc 'orchestrator' @{ 'ORCHESTRATOR_TEST_HALT_AFTER_DB_COMMIT' = '1' } -NoWait | Out-Null }
        30 = { $script:h2 = Wait-HookExit 'orchestrator' 90; Start-Svc 'orchestrator' | Out-Null }
    }
    $c = Invoke-Cancels $burst $t 8
    $idle = Wait-Idle $data.prefix
    $invDup = (Count-LogLines 'inventory' 'duplicate OrderCreated skipped')
    $orchDup = (Count-LogLines 'orchestrator' 'duplicate event skipped (inbox)')
    Record 'S4' $run $data 'inventory consumer + orchestrator consumer (hooks: halt after DB commit, before offset commit)' "haltedInventory=$($script:h1) haltedOrchestrator=$($script:h2) redeliveredDuplicates: inventory=$invDup orchestrator=$orchDup created=$($burst.made.Count) cancels=[$c]" $idle
    if (-not $script:h1 -or -not $script:h2) { $script:Table[$script:Table.Count - 1].Result = 'FAIL' }
}

function S5($run) {
    Ensure-Up
    $data = New-RunData 'S5' $run
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }
    $burst = New-Burst $data $t @{ 25 = {
            Push-Location $script:Root
            $ErrorActionPreference = 'Continue'   # docker prints progress on stderr
            try { & docker compose @script:ComposeFiles restart kafka 2>$null | Out-Null } finally { Pop-Location }
        } }
    $c = Invoke-Cancels $burst $t 8
    $idle = Wait-Idle $data.prefix
    Record 'S5' $run $data 'kafka container (docker compose restart, at order 25)' "created=$($burst.made.Count) cancels=[$c]" $idle
}

# S8 (Gate #2): Postgres restart in the middle of the burst. Nothing is restarted by the
# script: all three services must reconnect on their own (same PIDs), both relays must lose
# and regain leadership (the advisory lock dies with its session), and both consumers must
# retry without committing offsets, then continue.
#
# The restart is done as `docker compose stop postgres` ... `docker compose start postgres`
# (what `restart` does) so the outage is long enough to prove the consumer path: while the
# database is down the script re-sends one REAL event of this run per topic, byte for byte
# from the outbox (a legal at-least-once duplicate, no ghost). Each consumer receives it with
# no database, must retry without committing its offset, and after the restart must skip it
# as a duplicate (inbox). The burst keeps going while the database is down (refused orders).
function S8($run) {
    Ensure-Up
    $data = New-RunData 'S8' $run
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }
    $pids0 = "$((Get-SvcProcess 'inventory').Id)/$((Get-SvcProcess 'orchestrator').Id)/$((Get-SvcProcess 'gateway').Id)"
    $pat = [ordered]@{
        invStepDown = @('inventory', 'stepped down'); invLeader = @('inventory', ' is leader lockKey=')
        orchStepDown = @('orchestrator', 'relay stepped down'); orchLeader = @('orchestrator', 'relay is leader')
        invRetry = @('inventory', 'transient failure, will retry (offset NOT committed)')
        orchRetry = @('orchestrator', 'transient failure, will retry (offset NOT committed)')
        invDupSkip = @('inventory', 'duplicate OrderCreated skipped')
        orchDupSkip = @('orchestrator', 'duplicate event skipped (inbox)')
    }
    $before = @{}; foreach ($k in $pat.Keys) { $before[$k] = Count-LogLines $pat[$k][0] $pat[$k][1] }
    $scopeSql = "msg_key IN (SELECT DISTINCT order_id::text FROM orders.order_items WHERE sku LIKE '$($data.prefix)%')"
    $script:pgDownAt = $null; $script:pgUpAt = $null
    $burst = New-Burst $data $t @{
        25 = {
            # Two real, already-published events of this run (read while the database is up).
            $script:dupO = (Invoke-AdminSql "SELECT msg_key || '|' || payload::text FROM orders.outbox WHERE event_type = 'OrderCreated' AND published_at IS NOT NULL AND $scopeSql ORDER BY seq LIMIT 1;")[0]
            $script:dupI = (Invoke-AdminSql "SELECT msg_key || '|' || payload::text FROM inventory.outbox WHERE published_at IS NOT NULL AND $scopeSql ORDER BY seq LIMIT 1;")[0]
            Invoke-Compose @('stop', 'postgres')
            $script:pgDownAt = Get-Date
            $k, $v = $script:dupO -split '\|', 2; Send-Raw 'orderflow.orders.v1' $k $v
            $k, $v = $script:dupI -split '\|', 2; Send-Raw 'orderflow.inventory.v1' $k $v
            Start-Sleep -Seconds 3   # let both consumers hit the dead database and retry
        }
        30 = { Invoke-Compose @('start', 'postgres'); $script:pgUpAt = Get-Date }
    }
    $down = [math]::Round(($script:pgUpAt - $script:pgDownAt).TotalSeconds)
    $c = Invoke-Cancels $burst $t 8
    $idle = Wait-Idle $data.prefix
    $d = @{}; foreach ($k in $pat.Keys) { $d[$k] = (Count-LogLines $pat[$k][0] $pat[$k][1]) - $before[$k] }
    $pids1 = "$((Get-SvcProcess 'inventory').Id)/$((Get-SvcProcess 'orchestrator').Id)/$((Get-SvcProcess 'gateway').Id)"
    $ev = (($pat.Keys | ForEach-Object { "$_=$($d[$_])" }) -join ' ')
    Record 'S8' $run $data 'postgres container (stop at order 25, start at order 30; services NOT restarted)' "samePids=$($pids0 -eq $pids1) dbDownS=$down $ev created=$($burst.made.Count) refusedWhileDown=$($burst.failed) cancels=[$c]" $idle
    $need = @('invStepDown', 'invLeader', 'orchStepDown', 'orchLeader', 'invRetry', 'orchRetry', 'invDupSkip', 'orchDupSkip')
    if ($pids0 -ne $pids1 -or @($need | Where-Object { $d[$_] -lt 1 }).Count -gt 0) {
        $script:Table[$script:Table.Count - 1].Result = 'FAIL'
    }
}

function Invoke-Compose([string[]]$composeArgs) {
    $ErrorActionPreference = 'Continue'   # docker prints progress on stderr
    Push-Location $script:Root
    try { & docker compose @script:ComposeFiles @composeArgs 2>$null | Out-Null } finally { Pop-Location }
}

function Get-Snapshot {
    return (Invoke-AdminSql @"
WITH so AS (SELECT DISTINCT order_id FROM orders.order_items WHERE sku LIKE 'SKU-S%')
SELECT md5(COALESCE((SELECT string_agg(o.id || o.status || COALESCE(o.status_reason,'') || o.cancel_requested, ',' ORDER BY o.id)
                       FROM orders.orders o JOIN so ON so.order_id = o.id), '')),
       (SELECT count(*) FROM orders.order_history h JOIN so ON so.order_id = h.order_id),
       md5(COALESCE((SELECT string_agg(r.order_id || r.status, ',' ORDER BY r.order_id)
                       FROM inventory.reservations r JOIN so ON so.order_id = r.order_id), '')),
       md5(COALESCE((SELECT string_agg(s.sku || s.available, ',' ORDER BY s.sku) FROM inventory.stock s WHERE s.sku LIKE 'SKU-S%'), '')),
       (SELECT count(*) FROM inventory.outbox ib JOIN so ON ib.msg_key = so.order_id::text),
       (SELECT count(*) FROM orders.outbox ob JOIN so ON ob.msg_key = so.order_id::text);
"@)[0]
}

function S6($run) {
    Ensure-Up
    # A fresh run first, so the replay has this run's data to (not) change.
    $data = New-RunData 'S6' $run
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }
    $burst = New-Burst $data $t @{}
    $c = Invoke-Cancels $burst $t 8
    [void](Wait-Idle $data.prefix)
    $before = Get-Snapshot
    Kill-Svc 'inventory'; Kill-Svc 'orchestrator'
    foreach ($g in @(@('inventory-orders', 'orderflow.orders.v1'), @('orchestrator-inventory', 'orderflow.inventory.v1'))) {
        # A killed consumer stays a group member until its session times out (~45 s),
        # and Kafka refuses to reset a non-empty group: wait for Empty first.
        $deadline = (Get-Date).AddSeconds(120)
        while ((Get-Date) -lt $deadline) {
            $state = Invoke-Kafka @('/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server', 'kafka:19092', '--describe', '--group', $g[0], '--state')
            if (@($state | Where-Object { $_ -match '\bEmpty\b' }).Count -gt 0) { break }
            Start-Sleep -Seconds 2
        }
        Invoke-Kafka @('/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server', 'kafka:19092', '--group', $g[0], '--topic', $g[1], '--reset-offsets', '--to-earliest', '--execute') | Out-Null
    }
    $l1 = Get-GroupLag 'inventory-orders'; $l2 = Get-GroupLag 'orchestrator-inventory'
    $replayed = $l1 + $l2
    # The replay must really happen: a reset that silently failed would pass trivially.
    if ($l1 -le 0 -or $l2 -le 0) { throw "offset reset did not take effect (lag inventory-orders=$l1 orchestrator-inventory=$l2)" }
    Start-Svc 'inventory' | Out-Null; Start-Svc 'orchestrator' | Out-Null
    $idle = Wait-Idle $data.prefix
    $after = Get-Snapshot
    $same = ($before -eq $after)
    Write-Host "    snapshot before: $before"
    Write-Host "    snapshot after:  $after"
    # Every earlier run of this session must still hold its invariants after the replay.
    $prior = @($script:AllPrefixes | ForEach-Object { $p = $_; $res = Test-Invariants $p.prefix $p.initial -Quiet; @($res.Values | Where-Object { -not $_.ok }).Count -eq 0 })
    $priorOk = @($prior | Where-Object { -not $_ }).Count -eq 0
    if (-not $same) { Write-Host '    [FAIL] replay changed state' -ForegroundColor Red }
    Record 'S6' $run $data 'both consumer groups reset to earliest (services stopped, then restarted)' "recordsReplayed=$replayed snapshotUnchanged=$same earlierRunsStillPass=$priorOk($($prior.Count))" $idle
    if (-not $same -or -not $priorOk) { $script:Table[$script:Table.Count - 1].Result = 'FAIL' }
}

function S7($run) {
    Ensure-Up
    $data = New-RunData 'S7' $run
    $t = @{ alice = (Login 'alice'); bob = (Login 'bob') }
    $k1 = [guid]::NewGuid().ToString(); $k2 = [guid]::NewGuid().ToString()
    $burst = New-Burst $data $t @{ 25 = {
            Send-Raw 'orderflow.orders.v1' $k1 '{"eventId": not-json'
            Send-Raw 'orderflow.inventory.v1' $k2 ('{"type":"InventoryReserved","version":1,"occurredAt":"2026-12-02T10:00:00.000Z","orderId":"' + $k2 + '","correlationId":"' + $k2 + '","causationId":"' + $k2 + '","producer":"inventory","data":{}}')
        } }
    $c = Invoke-Cancels $burst $t 8
    $idle = Wait-Idle $data.prefix
    $d1 = @(Read-Topic 'orderflow.orders.v1.dlq' -Headers | Where-Object { $_ -like "*$k1*" })
    $d2 = @(Read-Topic 'orderflow.inventory.v1.dlq' -Headers | Where-Object { $_ -like "*$k2*" })
    $r1 = if ($d1.Count -gt 0 -and $d1[0] -match 'x-dlq-reason:([A-Z_]+)') { $Matches[1] } else { '-' }
    $r2 = if ($d2.Count -gt 0 -and $d2[0] -match 'x-dlq-reason:([A-Z_]+)') { $Matches[1] } else { '-' }
    Record 'S7' $run $data 'nothing (poison records injected at order 25)' "dlq orders=$($d1.Count)($r1) inventory=$($d2.Count)($r2) created=$($burst.made.Count) cancels=[$c]" $idle
    if ($d1.Count -lt 1 -or $d2.Count -lt 1) { $script:Table[$script:Table.Count - 1].Result = 'FAIL' }
}

# ---- main ---------------------------------------------------------------------------
function Write-Results {
    $md = @('| Scenario | Run | Result | Killed | Evidence | Idle (s) | Invariants |', '|---|---|---|---|---|---|---|')
    foreach ($r in $script:Table) { $md += "| $($r.Scenario) | $($r.Run) | $($r.Result) | $($r.Killed) | $($r.Evidence) | $($r.IdleS) | $($r.Invariants) |" }
    $md += ''
    $md += '| Scenario | Run | I1 numbers | I2 numbers | I3 numbers | I4 numbers | I5 numbers |'
    $md += '|---|---|---|---|---|---|---|'
    foreach ($r in $script:Table) { $md += "| $($r.Scenario) | $($r.Run) | $($r.I1) | $($r.I2) | $($r.I3) | $($r.I4) | $($r.I5) |" }
    $file = Join-Path $script:RunDir $Out
    [System.IO.File]::WriteAllText($file, ($md -join "`r`n"))
    return $file
}

$list = if ($Scenario -contains 'all') { @('S1', 'S2', 'S3', 'S3b', 'S4', 'S5', 'S6', 'S7', 'S8') } else { @($Scenario) }
try {
    foreach ($s in $list) {
        for ($run = $StartRun; $run -lt $StartRun + $Runs; $run++) {
            $freeMB = [int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1024)
            if ($freeMB -lt $MinFreeMB) {
                Write-Host "STOP: free memory $freeMB MB is under the $MinFreeMB MB floor; next run would be $s run $run" -ForegroundColor Red
                [void](Write-Results)
                exit 3
            }
            Write-Host "==> $s run $run (free memory $freeMB MB)" -ForegroundColor Cyan
            # every process of this run keeps its log here (Start-Svc copies the old log before a restart)
            $script:LogArchiveDir = Join-Path $script:RunDir "logs\$s-run$run"
            try { & $s $run } catch {
                $msg = "$_"
                $result = 'ERROR'
                if ($msg -like 'HOOKTIMEOUT: *') { $result = 'FAIL'; $msg = $msg.Substring(13) }
                Write-Host "    $result`: $msg" -ForegroundColor Red
                [void]$script:Table.Add([pscustomobject]@{ Scenario = $s; Run = $run; Result = $result; Killed = ''; Evidence = $msg; IdleS = ''; Invariants = ''; I1 = ''; I2 = ''; I3 = ''; I4 = ''; I5 = ''; Prefix = '' })
                # A failed run may leave a hooked service behind: restart all three clean.
                foreach ($n in @('gateway', 'orchestrator', 'inventory')) { Save-SvcLogs $n; Kill-Svc $n }
                Ensure-Up
            }
            foreach ($n in @('inventory', 'orchestrator', 'gateway')) { Save-SvcLogs $n }
            [void](Write-Results)
        }
    }
} finally {
    Write-Host "Results: $(Write-Results)"
}
$bad = @($script:Table | Where-Object { $_.Result -ne 'PASS' }).Count
if ($bad -eq 0) { Write-Host 'SCENARIOS: PASS' -ForegroundColor Green; exit 0 }
Write-Host "SCENARIOS: FAIL ($bad)" -ForegroundColor Red
exit 1
