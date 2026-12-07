<#
.SYNOPSIS
  Task 24: end-to-end scenarios E1-E11 across the four services (gateway, Orchestrator,
  Inventory, Payment Adapter), through the public gateway with real logins. Prints
  PASS/FAIL per scenario, checks the invariants I1-I8 for the whole run, writes
  .run\e2e-results.md, and stops every service it started (by PID file).

.DESCRIPTION
    .\scripts\e2e.ps1                       # build, start, all scenarios, stop
    .\scripts\e2e.ps1 -SkipBuild            # reuse .run\orchestrator.exe, the jar and dist/
    .\scripts\e2e.ps1 -Scenarios E1,E3,E5   # a subset (scripts\demo-e2e.ps1 uses this)

  Needs the platform (.\scripts\dev.ps1 up). Services are started with
  scripts\lib\services.ps1 (PID files in .run\, gitignored): the Orchestrator is the
  -tags testhooks build (E9's crash hook is compiled in, OFF unless its env var is set),
  the adapter runs with its test API on and PAYMENT_DEFAULT_SCENARIO=TIMEOUT_FAILED, so
  a total ending in 96-99 is "declined, answer lost" without racing an override.

  Scenarios (each once):
    E1  happy path                           E7  timeout then late success (TIMEOUT_CHARGED)
    E2  out of stock                          E8  duplicate, forged and stale callbacks
    E3  payment fails                         E9  Orchestrator killed after the INITIATING commit
    E4  cancel after reserve, before payment  E10 adapter killed with undelivered callbacks
    E5  cancel while pending, then success    E11 broker restart mid-flow (needs >= 2.5 GB free, the common floor)
    E6  cancel while unknown, then FAILED

  Prices pick the adapter scenario by the total's last two digits (contracts/http.md):
  00-89 SUCCESS, 90 FAIL, 91 DELAYED_SUCCESS, 93 TIMEOUT_CHARGED, 96-99 the default.
  Windows PowerShell 5.1, ASCII only. Never pipe this script (started services inherit
  its stdout); redirect it to a file instead.
#>
[CmdletBinding()]
param(
    [switch]$SkipBuild,
    [string[]]$Scenarios = @('E1', 'E2', 'E3', 'E4', 'E5', 'E6', 'E7', 'E8', 'E9', 'E10', 'E11'),
    [int]$MinFreeMB = 2500,
    [int]$BrokerRestartMinFreeMB = 2500   # the common 2.5 GB floor (was 5000 until the Task 27 follow-up)
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib\services.ps1')
. (Join-Path $PSScriptRoot 'lib\invariants.ps1')

$GW = 'http://127.0.0.1:3000'; $INVURL = 'http://127.0.0.1:8081'; $PAYURL = 'http://127.0.0.1:8083'
$dev = Get-DevEnv
$script:Results = New-Object System.Collections.ArrayList
$want = @{}; foreach ($s in $Scenarios) { foreach ($x in ($s -split ',')) { $want[$x.Trim().ToUpper()] = $true } }

function FreeMB { [int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1024) }

function Api([string]$Method, [string]$Url, [string]$Token, [string]$Body, [hashtable]$Headers) {
    $h = @{}
    if ($Token) { $h['Authorization'] = "Bearer $Token" }
    if ($Headers) { foreach ($k in $Headers.Keys) { $h[$k] = $Headers[$k] } }
    $p = @{ Uri = $Url; Method = $Method; Headers = $h; UseBasicParsing = $true; TimeoutSec = 15 }
    if ($Body) { $p['Body'] = $Body; $p['ContentType'] = 'application/json' }
    try { $r = Invoke-WebRequest @p; return @{ Status = [int]$r.StatusCode; Body = $r.Content } }
    catch [System.Net.WebException] {
        $resp = $_.Exception.Response
        if (-not $resp) { return @{ Status = 0; Body = $_.Exception.Message } }
        $t = ''; if ($_.ErrorDetails -and $_.ErrorDetails.Message) { $t = $_.ErrorDetails.Message }
        return @{ Status = [int]$resp.StatusCode; Body = $t }
    }
}
function Json($r) { try { return ($r.Body | ConvertFrom-Json) } catch { return $null } }
function Login([string]$u) { (Json (Api 'POST' "$GW/auth/login" '' ((@{ username = $u; password = $dev["IDENTITY_SEED_PASSWORD_$($u.ToUpper())"] }) | ConvertTo-Json -Compress))).accessToken }
function WaitFor([int]$sec, [scriptblock]$cond) {
    $d = (Get-Date).AddSeconds($sec)
    while ((Get-Date) -lt $d) { if (& $cond) { return $true }; Start-Sleep -Milliseconds 300 }
    return $false
}
function Sql1([string]$q) { return (Invoke-AdminSql $q)[0] }
function Order([string]$id) { Json (Api 'GET' "$GW/orders/$id" $script:alice) }
function Status([string]$id) { (Order $id).status }
function Stock([string]$sku) { [int](Json (Api 'GET' "$INVURL/test/stock/$sku" '')).available }
function Reservation([string]$id) { $r = Api 'GET' "$INVURL/test/reservations/$id" ''; if ($r.Status -ne 200) { return 'none' }; (Json $r).status }
function Triggers([string]$id) { @((Json (Api 'GET' "$GW/orders/$id/history" $script:alice)).entries | ForEach-Object { $_.trigger }) }
function Released([string]$id) { @(Triggers $id | Where-Object { $_ -eq 'InventoryReleased' }).Count }
function AttemptOf([string]$id) { Sql1 "SELECT attempt_id FROM orders.payment_attempts WHERE order_id = '$id';" }
function Charges([string]$id) { [int](Sql1 "SELECT count(*) FROM payments.charges c JOIN payments.payments p ON p.attempt_id = c.attempt_id WHERE p.order_id = '$id';") }
function Events([string]$id, [string]$type) { [int](Sql1 "SELECT count(*) FROM orders.outbox WHERE msg_key = '$id' AND event_type = '$type';") }
function Kinds([string]$id) { (@(((Json (Api 'GET' "$GW/admin/exceptions?limit=100" $script:sam)).items | Where-Object { $_.orderId -eq $id }) | ForEach-Object { $_.kind }) | Sort-Object) -join ',' }
function PayApi([string]$Method, [string]$Path, [string]$Body) { Api $Method "$PAYURL$Path" '' $Body @{ 'X-Service-Token' = $dev['PAYMENT_SERVICE_TOKEN'] } }

# New-Order: one line of $qty x $price on a run SKU.
function New-Order([string]$sku, [int]$qty, [int]$price) {
    $body = '{"items":[{"sku":"' + $sku + '","quantity":' + $qty + ',"unitPriceMinor":' + $price + '}],"currency":"EGP"}'
    $r = Api 'POST' "$GW/orders" $script:alice $body @{ 'Idempotency-Key' = 'e2e-' + [guid]::NewGuid().ToString('N') }
    if ($r.Status -ne 201) { throw "POST /orders: $($r.Status) $($r.Body)" }
    return (Json $r).orderId
}

function Record([string]$name, [string]$title, [bool]$ok, [string]$evidence) {
    $res = if ($ok) { 'PASS' } else { 'FAIL' }
    [void]$script:Results.Add([pscustomobject]@{ Scenario = $name; Title = $title; Result = $res; Evidence = $evidence })
    $c = if ($ok) { 'Green' } else { 'Red' }
    Write-Host ("==> {0} {1}: {2}  {3}" -f $name, $title, $res, $evidence) -ForegroundColor $c
}
function Skip([string]$name, [string]$title, [string]$why) {
    [void]$script:Results.Add([pscustomobject]@{ Scenario = $name; Title = $title; Result = 'SKIPPED'; Evidence = $why })
    Write-Host "==> $name $title`: SKIPPED  $why" -ForegroundColor Yellow
}

$PayEnv = @{ 'PAYMENT_ENABLE_TEST_API' = 'true'; 'PAYMENT_DEFAULT_SCENARIO' = 'TIMEOUT_FAILED'; 'PAYMENT_DELAYED_OUTCOME_MS' = '4000' }
$OrchEnv = @{ 'PAYMENT_INITIATOR_ENABLED' = 'true'; 'PAYMENT_UNKNOWN_CHECK_AFTER' = '10s' }

function Start-Orchestrator([hashtable]$extra) {
    $e = @{}; foreach ($k in $OrchEnv.Keys) { $e[$k] = $OrchEnv[$k] }
    if ($extra) { foreach ($k in $extra.Keys) { $e[$k] = $extra[$k] } }
    Start-Svc 'orchestrator' $e | Out-Null
}

# ---- setup ---------------------------------------------------------------------------
$free = FreeMB
if ($free -lt $MinFreeMB) { Write-Host "STOP: free memory $free MB is under the $MinFreeMB MB floor" -ForegroundColor Red; exit 3 }
Write-Host "==> e2e: free memory $free MB" -ForegroundColor Cyan
foreach ($n in @('gateway', 'orchestrator', 'inventory', 'payment')) { Kill-Svc $n }   # only PID-file processes (ours)
if (-not $SkipBuild) { Build-Services }

$started = $false
try {
    Start-Svc 'inventory' | Out-Null
    Start-Svc 'payment' $PayEnv | Out-Null
    # Phase 1 runs with the initiator OFF: E2 and E4 must see the order before any payment starts.
    Start-Orchestrator @{ 'PAYMENT_INITIATOR_ENABLED' = 'false' }
    Start-Svc 'gateway' | Out-Null
    $started = $true
    Wait-ConsumersAssigned @('inventory-orders', 'orchestrator-inventory') | Out-Null

    $prefix = 'SKU-E2E-' + [guid]::NewGuid().ToString('N').Substring(0, 4).ToUpper() + '-'
    $initial = [ordered]@{}
    foreach ($s in @('A', 'B')) { $initial["$prefix$s"] = $(if ($s -eq 'B') { 1 } else { 100 }) }
    foreach ($k in $initial.Keys) {
        $r = Api 'PUT' "$INVURL/test/stock/$k" '' ('{"available":' + $initial[$k] + '}')
        if ($r.Status -ne 200) { throw "seed $k failed: $($r.Status)" }
    }
    $json = '{' + (($initial.Keys | ForEach-Object { '"' + $_ + '":' + $initial[$_] }) -join ',') + '}'
    [System.IO.File]::WriteAllText((Join-Path $script:RunDir ("initial-" + $prefix.TrimEnd('-') + ".json")), $json)
    $A = "${prefix}A"; $B = "${prefix}B"
    $script:alice = Login 'alice'; $script:sam = Login 'sam'
    Write-Host "    run prefix $prefix (A=100, B=1)"

    # ---- phase 1: no payment initiator --------------------------------------------------
    if ($want['E2']) {
        $id = New-Order $B 2 1500
        $ok = WaitFor 30 { (Status $id) -eq 'REJECTED_OUT_OF_STOCK' }
        $att = [int](Sql1 "SELECT count(*) FROM orders.payment_attempts WHERE order_id = '$id';")
        Record 'E2' 'out of stock' ($ok -and $att -eq 0 -and (Charges $id) -eq 0 -and (Stock $B) -eq 1) `
            "status=$(Status $id) reason=$((Order $id).statusReason) attempts=$att charges=$(Charges $id) stockB=$(Stock $B)"
    }
    if ($want['E4']) {
        $before = Stock $A
        $id = New-Order $A 3 1500
        $res = WaitFor 30 { (Status $id) -eq 'STOCK_RESERVED' }
        $held = Stock $A
        $c = Api 'POST' "$GW/orders/$id/cancel" $script:alice
        $ok = $res -and $c.Status -eq 200 -and (Json $c).status -eq 'CANCELLED'
        $ok = $ok -and (WaitFor 30 { (Reservation $id) -eq 'RELEASED' -and (Stock $A) -eq $before -and (Released $id) -eq 1 })
        $att = [int](Sql1 "SELECT count(*) FROM orders.payment_attempts WHERE order_id = '$id';")
        Record 'E4' 'cancel after reserve, before payment' ($ok -and $att -eq 0 -and (Events $id 'OrderCancelled') -eq 1) `
            "cancel=$($c.Status) stock $before->$held->$(Stock $A) reservation=$(Reservation $id) InventoryReleased=$(Released $id) attempts=$att"
    }

    # ---- phase 2: payments on ----------------------------------------------------------
    Kill-Svc 'orchestrator'
    Start-Orchestrator @{}
    Wait-ConsumersAssigned @('inventory-orders', 'orchestrator-inventory') | Out-Null

    if ($want['E1']) {
        $before = Stock $A
        $id = New-Order $A 2 1500
        $ok = WaitFor 30 { (Status $id) -eq 'CONFIRMED' }
        $ok = $ok -and (WaitFor 20 { (Reservation $id) -eq 'COMMITTED' })
        $h = (Triggers $id) -join ','
        Record 'E1' 'happy path' ($ok -and (Stock $A) -eq ($before - 2) -and (Charges $id) -eq 1 -and $h -eq 'OrderCreated,InventoryReserved,PaymentInitiated,PaymentConfirmed') `
            "status=$(Status $id) history=$h reservation=$(Reservation $id) stock $before->$(Stock $A) charges=$(Charges $id)"
    }
    if ($want['E3']) {
        $before = Stock $A
        $id = New-Order $A 1 1090
        $ok = WaitFor 30 { (Status $id) -eq 'CANCELLED' }
        $ok = $ok -and (WaitFor 30 { (Reservation $id) -eq 'RELEASED' -and (Released $id) -eq 1 })
        Start-Sleep -Seconds 2
        Record 'E3' 'payment fails' ($ok -and (Order $id).statusReason -eq 'PAYMENT_FAILED' -and (Stock $A) -eq $before -and (Charges $id) -eq 0 -and (Released $id) -eq 1) `
            "status=$(Status $id)/$((Order $id).statusReason) reservation=$(Reservation $id) InventoryReleased=$(Released $id) stock $before->$(Stock $A) charges=$(Charges $id)"
    }
    $e5 = $null
    if ($want['E5'] -or $want['E8']) {
        $before = Stock $A
        $e5 = New-Order $A 1 1091   # DELAYED_SUCCESS (outcome after 4 s)
        $p = WaitFor 30 { (Status $e5) -eq 'PAYMENT_PENDING' }
        $c = Api 'POST' "$GW/orders/$e5/cancel" $script:alice
        $deferred = $c.Status -eq 202 -and (Json $c).cancelRequested -eq $true
        $listedDeferred = (Kinds $e5) -like '*CANCEL_DEFERRED*'
        $ok = $p -and $deferred -and (WaitFor 30 { (Status $e5) -eq 'CONFIRMED' }) -and (WaitFor 20 { (Reservation $e5) -eq 'COMMITTED' })
        if ($want['E5']) {
            Record 'E5' 'cancel while pending, then success' ($ok -and $listedDeferred -and (Kinds $e5) -eq 'CANCEL_AFTER_CHARGE' -and (Charges $e5) -eq 1 -and (Events $e5 'OrderCancelled') -eq 0 -and (Stock $A) -eq ($before - 1)) `
                "cancel=$($c.Status) listedWhilePending=$listedDeferred status=$(Status $e5) exceptions=[$(Kinds $e5)] reservation=$(Reservation $e5) stock $before->$(Stock $A) charges=$(Charges $e5) OrderCancelled=$(Events $e5 'OrderCancelled')"
        }
    }
    if ($want['E6']) {
        $before = Stock $A
        $id = New-Order $A 1 1096  # default scenario TIMEOUT_FAILED: declined, answer lost
        $u = WaitFor 30 { (Status $id) -eq 'PAYMENT_UNKNOWN' }
        $c = Api 'POST' "$GW/orders/$id/cancel" $script:alice
        $ok = $u -and $c.Status -eq 202 -and (WaitFor 60 { (Status $id) -eq 'CANCELLED' })
        $ok = $ok -and (WaitFor 30 { (Reservation $id) -eq 'RELEASED' -and (Released $id) -eq 1 })
        Start-Sleep -Seconds 2
        Record 'E6' 'cancel while unknown, then reconciled FAILED' ($ok -and (Order $id).statusReason -eq 'PAYMENT_FAILED' -and (Stock $A) -eq $before -and (Released $id) -eq 1 -and (Charges $id) -eq 0) `
            "cancel=$($c.Status) status=$(Status $id)/$((Order $id).statusReason) reservation=$(Reservation $id) InventoryReleased=$(Released $id) stock $before->$(Stock $A) charges=$(Charges $id)"
    }
    if ($want['E7']) {
        $id = New-Order $A 1 1093  # TIMEOUT_CHARGED
        $u = WaitFor 30 { (Status $id) -eq 'PAYMENT_UNKNOWN' }
        $t0 = Get-Date
        $ok = $u -and (WaitFor 60 { (Status $id) -eq 'CONFIRMED' }) -and (WaitFor 20 { (Reservation $id) -eq 'COMMITTED' })
        Record 'E7' 'timeout then late success' ($ok -and (Charges $id) -eq 1 -and (Events $id 'OrderConfirmed') -eq 1) `
            "wentUnknown=$u confirmedByReconcilerAfter=$([int]((Get-Date) - $t0).TotalSeconds)s reservation=$(Reservation $id) charges=$(Charges $id) OrderConfirmed=$(Events $id 'OrderConfirmed')"
    }
    if ($want['E8'] -and $e5) {
        $att = AttemptOf $e5
        $cbs = @((Json (PayApi 'GET' "/admin/callbacks?attemptId=$att" '')).items)
        $ev = $cbs[0].providerEventId
        $inbox0 = [int](Sql1 "SELECT count(*) FROM orders.callback_inbox WHERE attempt_id = '$att';")
        $dup = (Json (PayApi 'POST' "/admin/callbacks/$ev/send" '{"mode":"duplicate"}')).status
        $forged = (Json (PayApi 'POST' "/admin/callbacks/$ev/send" '{"mode":"forged"}')).status
        $stale = (Json (PayApi 'POST' "/admin/callbacks/$ev/send" '{"mode":"stale"}')).status
        $inbox1 = [int](Sql1 "SELECT count(*) FROM orders.callback_inbox WHERE attempt_id = '$att';")
        $hist = @(Triggers $e5 | Where-Object { $_ -eq 'PaymentConfirmed' }).Count
        Record 'E8' 'duplicate, forged and stale callbacks' ($cbs.Count -eq 1 -and $cbs[0].status -eq 'DELIVERED' -and $dup -eq 200 -and $forged -eq 401 -and $stale -eq 401 -and $inbox0 -eq 1 -and $inbox1 -eq 1 -and $hist -eq 1 -and (Events $e5 'OrderConfirmed') -eq 1) `
            "duplicate=$dup forged=$forged stale=$stale inbox $inbox0->$inbox1 PaymentConfirmed rows=$hist OrderConfirmed=$(Events $e5 'OrderConfirmed')"
    }
    if ($want['E9']) {
        Kill-Svc 'orchestrator'
        Start-Orchestrator @{ 'ORCHESTRATOR_TEST_HALT_AFTER_INITIATING_COMMIT' = '1' }
        Wait-ConsumersAssigned @('inventory-orders', 'orchestrator-inventory') | Out-Null
        $id = New-Order $A 1 1500
        $exited = Wait-SvcExit 'orchestrator' 60
        $att = AttemptOf $id
        $afterCrash = Sql1 "SELECT p.status || '/' || o.status FROM orders.payment_attempts p JOIN orders.orders o ON o.id = p.order_id WHERE p.order_id = '$id';"
        $postsBefore = @(Select-String -Path (Svc-Log 'payment') -Pattern '"method":"POST","path":"/payments"' -SimpleMatch | Where-Object { $_.Line -like "*$att*" }).Count
        Start-Orchestrator @{}
        Wait-ConsumersAssigned @('inventory-orders', 'orchestrator-inventory') | Out-Null
        $ok = WaitFor 90 { (Status $id) -eq 'CONFIRMED' }
        $ok = $ok -and (WaitFor 20 { (Reservation $id) -eq 'COMMITTED' })
        $posts = @(Select-String -Path (Svc-Log 'payment') -Pattern '"method":"POST","path":"/payments"' -SimpleMatch | Where-Object { $_.Line -like "*$id*" })
        $ids = @($posts | ForEach-Object { if ($_.Line -match '"attemptId":"([0-9a-f-]{36})"') { $Matches[1] } } | Sort-Object -Unique)
        $ledger = Json (PayApi 'GET' "/admin/charges?attemptId=$att" '')
        Record 'E9' 'Orchestrator killed after the INITIATING commit' ($exited -and $afterCrash -eq 'INITIATING/PAYMENT_PENDING' -and $postsBefore -eq 0 -and $ok -and $posts.Count -eq 1 -and $ids.Count -eq 1 -and $ids[0] -eq $att -and $ledger.payments -eq 1 -and $ledger.charges -eq 1) `
            "exited=$exited afterCrash=$afterCrash adapterPostsBeforeRestart=$postsBefore status=$(Status $id) POSTs=$($posts.Count) attemptIds=$($ids.Count) sameAttempt=$($ids[0] -eq $att) payments=$($ledger.payments) charges=$($ledger.charges)"
    }
    if ($want['E10']) {
        Kill-Svc 'payment'
        $e = @{}; foreach ($k in $PayEnv.Keys) { $e[$k] = $PayEnv[$k] }; $e['PAYMENT_CALLBACK_DISPATCH_ENABLED'] = 'false'
        Start-Svc 'payment' $e | Out-Null
        $id = New-Order $A 1 2091   # DELAYED_SUCCESS
        $p = WaitFor 30 { (Status $id) -eq 'PAYMENT_PENDING' }
        $att = AttemptOf $id
        $queued = WaitFor 20 { @((Json (PayApi 'GET' "/admin/callbacks?attemptId=$att" '')).items).Count -eq 1 }
        $cb0 = @((Json (PayApi 'GET' "/admin/callbacks?attemptId=$att" '')).items)[0]
        Kill-Svc 'payment'   # killed with an undelivered callback
        $stillPending = (Status $id) -eq 'PAYMENT_PENDING'
        Start-Svc 'payment' $PayEnv | Out-Null
        $ok = WaitFor 30 { (Status $id) -eq 'CONFIRMED' }
        $ok = $ok -and (WaitFor 20 { (Reservation $id) -eq 'COMMITTED' })
        $cb1 = @((Json (PayApi 'GET' "/admin/callbacks?attemptId=$att" '')).items)[0]
        $inbox = [int](Sql1 "SELECT count(*) FROM orders.callback_inbox WHERE attempt_id = '$att';")
        Record 'E10' 'adapter killed with undelivered callbacks' ($p -and $queued -and $cb0.status -eq 'PENDING' -and $stillPending -and $ok -and $cb1.status -eq 'DELIVERED' -and $inbox -eq 1 -and (Charges $id) -eq 1 -and (Events $id 'OrderConfirmed') -eq 1) `
            "callback before kill=$($cb0.status)/tries $($cb0.tries) orderWhileDown=PAYMENT_PENDING:$stillPending after restart=$($cb1.status) status=$(Status $id) inbox=$inbox charges=$(Charges $id) OrderConfirmed=$(Events $id 'OrderConfirmed')"
    }
    if ($want['E11']) {
        $free = FreeMB
        if ($free -lt $BrokerRestartMinFreeMB) {
            Skip 'E11' 'broker restart mid-flow' "free memory $free MB < $BrokerRestartMinFreeMB MB: not run (no fake pass)"
        } else {
            $ids = @(1..5 | ForEach-Object { New-Order $A 1 1500 })
            Push-Location $script:Root
            try { $ErrorActionPreference = 'Continue'; & docker compose @script:ComposeFiles restart kafka 2>$null | Out-Null } finally { Pop-Location; $ErrorActionPreference = 'Stop' }
            $ok = WaitFor 180 { @($ids | Where-Object { (Status $_) -ne 'CONFIRMED' }).Count -eq 0 }
            $ok = $ok -and (WaitFor 60 { @($ids | Where-Object { (Reservation $_) -ne 'COMMITTED' }).Count -eq 0 })
            $charges = ($ids | ForEach-Object { Charges $_ }) -join ','
            Record 'E11' 'broker restart mid-flow' ($ok -and $charges -eq '1,1,1,1,1') `
                "freeAtStart=$free MB; 5 orders: statuses=$((@($ids | ForEach-Object { Status $_ })) -join ',') reservations=$((@($ids | ForEach-Object { Reservation $_ })) -join ',') charges=$charges"
        }
    }

    # ---- invariants for the whole run ---------------------------------------------------
    Write-Host '==> waiting for idle (no open order, outboxes drained, lag 0)' -ForegroundColor Cyan
    $idle = WaitFor 120 {
        $open = [int](Sql1 "SELECT count(*) FROM orders.orders o WHERE o.id IN (SELECT order_id FROM orders.order_items WHERE sku LIKE '$prefix%') AND o.status NOT IN ('CONFIRMED','CANCELLED','REJECTED_OUT_OF_STOCK');")
        $unpub = [int](Sql1 "SELECT (SELECT count(*) FROM orders.outbox WHERE published_at IS NULL) + (SELECT count(*) FROM inventory.outbox WHERE published_at IS NULL);")
        $open -eq 0 -and $unpub -eq 0 -and (Get-GroupLag 'inventory-orders') -eq 0 -and (Get-GroupLag 'orchestrator-inventory') -eq 0
    }
    Write-Host "==> invariants I1-I8 for $prefix (idle=$idle)" -ForegroundColor Cyan
    $init = @{}; foreach ($k in $initial.Keys) { $init[$k] = $initial[$k] }
    $inv = Test-Invariants $prefix $init
    $invOk = @($inv.Values | Where-Object { -not $_.ok }).Count -eq 0
    Record 'INV' 'invariants I1-I8 over the whole run' ($idle -and $invOk) (($inv.Keys | ForEach-Object { ($_ -split ' ')[0] + '=' + $(if ($inv[$_].ok) { 'PASS' } else { 'FAIL' }) }) -join ' ')
    $numbers = $inv.Keys | ForEach-Object { "| $(($_ -split ' ')[0]) | $_ | $($inv[$_].numbers) |" }
} finally {
    if ($started) { foreach ($n in @('gateway', 'orchestrator', 'payment', 'inventory')) { Kill-Svc $n } }
    $md = @('| Scenario | What | Result | Evidence |', '|---|---|---|---|')
    foreach ($r in $script:Results) { $md += "| $($r.Scenario) | $($r.Title) | $($r.Result) | $($r.Evidence) |" }
    if ($numbers) { $md += ''; $md += '| Invariant | Rule | Numbers |'; $md += '|---|---|---|'; $md += $numbers }
    if ($prefix) { $md += ''; $md += "Run prefix: ``$prefix``" }
    $out = Join-Path $script:RunDir 'e2e-results.md'
    [System.IO.File]::WriteAllText($out, ($md -join "`r`n"))
    Write-Host "Results: $out"
}
$bad = @($script:Results | Where-Object { $_.Result -eq 'FAIL' }).Count
if ($bad -eq 0) { Write-Host 'E2E: PASS' -ForegroundColor Green; exit 0 }
Write-Host "E2E: FAIL ($bad)" -ForegroundColor Red
exit 1
