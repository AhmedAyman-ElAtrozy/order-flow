<#
.SYNOPSIS
  Task 35: the interview demo. Eight scenes against the running Docker stack, each with a
  one-line narration and PASS/FAIL checks, so the demo can never silently lie.

.DESCRIPTION
    docker compose up -d --wait
    .\scripts\demo-interview.ps1             # pauses before each scene (press Enter)
    .\scripts\demo-interview.ps1 -NoPause    # unattended (tests, dry runs)
    .\scripts\demo-interview.ps1 -NoPause -Out demo-results.json

  Scenes:
    1 happy path through the gateway, then the trace of the order across the services
    2 idempotent replay of the same Idempotency-Key (and 409 for a different payload)
    3 out of stock
    4 the money story: payment times out, PAYMENT_UNKNOWN, the reconciler finds the charge,
      CONFIRMED with exactly one charge
    5 cancel while the payment is pending: deferred (202), then CONFIRMED and listed as
      CANCEL_AFTER_CHARGE
    6 kill the Inventory container mid-flow, start it, every order completes, invariants PASS
    7 the attacks that fail: another customer's order is 404; a forged callback is 404 through
      the gateway and 401 at the Orchestrator itself
    8 metrics, and a poison record going to the DLQ

  Setup (not part of the story): two demo SKUs are put in with SQL as inventory_svc (the stack's
  Inventory has no stock endpoint), and their initial stock is written to .run\ for the
  invariant checker. Payments are SIMULATED: the price's last two digits pick the adapter's
  scenario (00 success, 91 delayed success, 93 timeout but charged).
  Exit 1 if any check fails. Windows PowerShell 5.1 or pwsh.
#>
[CmdletBinding()]
param(
    [switch]$NoPause,
    [string]$Out
)
$ErrorActionPreference = 'Stop'
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
Add-Type -AssemblyName System.Net.Http

# ---- helpers -------------------------------------------------------------------------------
$envs = @{}
Get-Content (Join-Path $Root '.env') | Where-Object { $_ -match '^\s*[A-Za-z_][A-Za-z0-9_]*\s*=' } | ForEach-Object { $k, $v = $_ -split '=', 2; $envs[$k.Trim()] = $v.Trim() }
$port = if ($envs.GATEWAY_HOST_PORT) { $envs.GATEWAY_HOST_PORT } else { '3000' }
$GW = "http://127.0.0.1:$port"
$results = New-Object System.Collections.ArrayList
$scene = ''

function Api([string]$Method, [string]$Path, [string]$Token, $Body, [hashtable]$Headers = @{}) {
    $client = New-Object System.Net.Http.HttpClient
    $client.Timeout = [TimeSpan]::FromSeconds(15)
    try {
        $req = New-Object System.Net.Http.HttpRequestMessage ((New-Object System.Net.Http.HttpMethod $Method), "$GW$Path")
        $req.Headers.ConnectionClose = $true   # no pooled socket: never a stale keep-alive (D-62)
        if ($Token) { $req.Headers.Authorization = New-Object System.Net.Http.Headers.AuthenticationHeaderValue('Bearer', $Token) }
        foreach ($k in $Headers.Keys) { [void]$req.Headers.TryAddWithoutValidation($k, [string]$Headers[$k]) }
        if ($null -ne $Body) {
            $json = if ($Body -is [string]) { $Body } else { $Body | ConvertTo-Json -Depth 6 -Compress }
            $req.Content = New-Object System.Net.Http.StringContent($json, [System.Text.Encoding]::UTF8, 'application/json')
        }
        $res = $client.SendAsync($req).GetAwaiter().GetResult()
        $text = $res.Content.ReadAsStringAsync().GetAwaiter().GetResult()
        $obj = $null
        try { $obj = $text | ConvertFrom-Json } catch { }
        return [pscustomobject]@{ status = [int]$res.StatusCode; json = $obj; text = $text }
    } catch {
        return [pscustomobject]@{ status = 0; json = $null; text = "$($_.Exception.Message)" }
    } finally { $client.Dispose() }
}
function Login([string]$user) {
    $r = Api 'POST' '/auth/login' $null @{ username = $user; password = $envs["IDENTITY_SEED_PASSWORD_$($user.ToUpper())"] }
    if ($r.status -ne 200) { throw "login $user failed: $($r.status)" }
    return $r.json.accessToken
}
function Sql([string]$role, [string]$query) {
    $ErrorActionPreference = 'Continue'
    $o = & docker compose exec -T postgres psql -U $role -d orderflow -Atc $query 2>&1
    $ErrorActionPreference = 'Stop'
    return @($o | ForEach-Object { "$_".Trim() } | Where-Object { $_ })
}
function Check([string]$name, [bool]$ok, [string]$detail) {
    [void]$results.Add([pscustomobject]@{ scene = $script:scene; check = $name; result = $(if ($ok) { 'PASS' } else { 'FAIL' }); detail = $detail })
    Write-Host ("    [{0}] {1}  ({2})" -f $(if ($ok) { 'PASS' } else { 'FAIL' }), $name, $detail) -ForegroundColor $(if ($ok) { 'Green' } else { 'Red' })
}
function Scene([string]$title, [string]$narration) {
    $script:scene = $title
    Write-Host ''
    Write-Host "=== $title" -ForegroundColor Cyan
    Write-Host "    $narration"
    if (-not $NoPause) { [void](Read-Host '    press Enter') }
}
function Order([string]$token, [string]$sku, [int]$qty, [int]$price, [string]$key) {
    if (-not $key) { $key = "demo-$([guid]::NewGuid())" }
    $r = Api 'POST' '/orders' $token @{ items = @(@{ sku = $sku; quantity = $qty; unitPriceMinor = $price }); currency = 'EGP' } @{ 'Idempotency-Key' = $key }
    return [pscustomobject]@{ key = $key; status = $r.status; id = $r.json.orderId; json = $r.json }
}
function StatusOf([string]$token, [string]$id) { (Api 'GET' "/orders/$id" $token).json.status }
function WaitFor([string]$token, [string]$id, [string[]]$wanted, [int]$seconds) {
    $end = (Get-Date).AddSeconds($seconds)
    do { $s = StatusOf $token $id; if ($wanted -contains $s) { return $s }; Start-Sleep -Milliseconds 500 } while ((Get-Date) -lt $end)
    return $s
}
function Metric([string]$url, [string]$name) {
    $ErrorActionPreference = 'Continue'
    $o = & docker compose exec -T -e URL=$url api-identity node -e "fetch(process.env.URL).then(r=>r.text()).then(t=>console.log(t))" 2>$null
    $ErrorActionPreference = 'Stop'
    $line = @($o | Where-Object { "$_" -match "^$([regex]::Escape($name))(\{[^}]*\})?\s" }) | Select-Object -First 1
    if ($line) { return [double](("$line" -split '\s+')[-1]) } else { return $null }
}

# ---- setup ---------------------------------------------------------------------------------
$prefix = 'SKU-DEMO-' + ([guid]::NewGuid().ToString('N').Substring(0, 4).ToUpper()) + '-'
$skuA = "${prefix}A"; $skuB = "${prefix}B"
Write-Host "OrderFlow interview demo: gateway $GW, demo SKUs $skuA (100 units), $skuB (0 units)"
Sql 'inventory_svc' "INSERT INTO inventory.stock (sku, available) VALUES ('$skuA', 100), ('$skuB', 0);" | Out-Null
New-Item -ItemType Directory -Force (Join-Path $Root '.run') | Out-Null
[System.IO.File]::WriteAllText((Join-Path $Root (".run\initial-" + $prefix.TrimEnd('-') + '.json')), (@{ $skuA = 100; $skuB = 0 } | ConvertTo-Json -Compress))
$alice = Login 'alice'; $bob = Login 'bob'; $olga = Login 'olga'

# ---- 1 -------------------------------------------------------------------------------------
Scene '1. Happy path' 'Alice orders one item. The order goes PENDING, stock is reserved by Inventory over Kafka, the simulated payment succeeds, the order is CONFIRMED.'
$o1 = Order $alice $skuA 1 1000
Check 'POST /orders is 201 PENDING' ($o1.status -eq 201 -and $o1.json.status -eq 'PENDING') "status $($o1.status) $($o1.json.status)"
$s1 = WaitFor $alice $o1.id @('CONFIRMED') 30
Check 'the order reaches CONFIRMED' ($s1 -eq 'CONFIRMED') "status $s1"
$h1 = Api 'GET' "/orders/$($o1.id)/history" $alice
$trig = @($h1.json.entries | ForEach-Object { $_.trigger })
Check 'history: created, reserved, payment initiated, confirmed' ((@('OrderCreated', 'InventoryReserved', 'PaymentInitiated', 'PaymentConfirmed') | Where-Object { $trig -notcontains $_ }).Count -eq 0) ($trig -join ' > ')
Write-Host '    the same order in the four services'' logs (scripts\trace-order.ps1 -Compose):'
$ErrorActionPreference = 'Continue'
$trace = & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $Root 'scripts\trace-order.ps1') $o1.id -Compose 2>&1
$traceCode = $LASTEXITCODE
$ErrorActionPreference = 'Stop'
$trace | Select-Object -First 14 | ForEach-Object { Write-Host "      $_" }
$svcLine = "$(@($trace)[0])"
Check 'trace finds the order in the gateway, Orchestrator, Inventory and adapter logs' ($traceCode -eq 0 -and $svcLine -match 'api-identity' -and $svcLine -match 'order-orchestrator' -and $svcLine -match 'inventory' -and $svcLine -match 'payment-adapter') $svcLine

# ---- 2 -------------------------------------------------------------------------------------
Scene '2. Idempotent replay' 'The client did not see the answer and sends the same request again with the same Idempotency-Key: it gets the ORIGINAL order, never a second one.'
$k2 = "demo-$([guid]::NewGuid())"
$a2 = Order $alice $skuA 1 1000 $k2
$b2 = Order $alice $skuA 1 1000 $k2
Check 'same key, same payload: 201 with the same orderId' ($b2.status -eq 201 -and $b2.id -eq $a2.id) "first $($a2.id), replay $($b2.id)"
$c2 = Order $alice $skuA 2 1000 $k2
Check 'same key, different payload: 409' ($c2.status -eq 409) "status $($c2.status)"
$n2 = @(Sql 'orders_svc' "SELECT count(*) FROM orders.idempotency WHERE idem_key = '$k2';")[0]
Check 'one idempotency row, one order' ($n2 -eq '1') "rows $n2"
[void](WaitFor $alice $a2.id @('CONFIRMED') 30)

# ---- 3 -------------------------------------------------------------------------------------
Scene '3. Out of stock' 'An order for an item with no stock: Inventory answers InventoryRejected and the order ends REJECTED_OUT_OF_STOCK; no stock goes negative.'
$o3 = Order $alice $skuB 1 1000
$s3 = WaitFor $alice $o3.id @('REJECTED_OUT_OF_STOCK') 30
$r3 = (Api 'GET' "/orders/$($o3.id)" $alice).json
Check 'REJECTED_OUT_OF_STOCK, reason OUT_OF_STOCK' ($s3 -eq 'REJECTED_OUT_OF_STOCK' -and $r3.statusReason -eq 'OUT_OF_STOCK') "status $s3 reason $($r3.statusReason)"
$stockB = @(Sql 'inventory_svc' "SELECT available FROM inventory.stock WHERE sku = '$skuB';")[0]
Check 'stock of the empty item is still 0' ($stockB -eq '0') "available $stockB"

# ---- 4 -------------------------------------------------------------------------------------
Scene '4. The money story' 'The payment call times out after 3 s, but the simulated provider DID charge. A timeout is never FAILED: the order goes PAYMENT_UNKNOWN, the reconciler asks GET /payments/{attemptId} (never charges), finds the charge and confirms. Exactly one charge.'
$o4 = Order $alice $skuA 1 1093
$u4 = WaitFor $alice $o4.id @('PAYMENT_UNKNOWN', 'CONFIRMED') 30
Check 'the order goes PAYMENT_UNKNOWN (not FAILED, not CANCELLED)' ($u4 -eq 'PAYMENT_UNKNOWN') "status $u4"
$s4 = WaitFor $alice $o4.id @('CONFIRMED', 'CANCELLED') 60
Check 'the reconciler confirms it' ($s4 -eq 'CONFIRMED') "status $s4"
$ch4 = @(Sql 'payments_svc' "SELECT count(*) FROM payments.charges c JOIN payments.payments p ON p.attempt_id = c.attempt_id WHERE p.order_id = '$($o4.id)';")[0]
Check 'the adapter holds exactly one charge for the order' ($ch4 -eq '1') "charges $ch4"
$at4 = @(Sql 'orders_svc' "SELECT count(*) FROM orders.payment_attempts WHERE order_id = '$($o4.id)';")[0]
Check 'one payment attempt, reused' ($at4 -eq '1') "attempts $at4"

# ---- 5 -------------------------------------------------------------------------------------
Scene '5. Cancel while the payment is pending' 'Alice cancels while the payment is still PENDING. A charge may still succeed, so the cancel is DEFERRED (202), nothing is released. The payment succeeds: the order stays CONFIRMED and is listed for a human as CANCEL_AFTER_CHARGE.'
$o5 = Order $alice $skuA 1 1091
$p5 = WaitFor $alice $o5.id @('PAYMENT_PENDING', 'CONFIRMED') 30
$c5 = Api 'POST' "/orders/$($o5.id)/cancel" $alice
Check 'cancel during PAYMENT_PENDING is 202 (deferred)' ($p5 -eq 'PAYMENT_PENDING' -and $c5.status -eq 202) "state $p5, cancel $($c5.status)"
$s5 = WaitFor $alice $o5.id @('CONFIRMED', 'CANCELLED') 60
Check 'the payment succeeded: the order is CONFIRMED, not cancelled' ($s5 -eq 'CONFIRMED') "status $s5"
$ex5 = @((Api 'GET' '/admin/exceptions?limit=100' $olga).json.items | Where-Object { $_.orderId -eq $o5.id })
Check 'listed in /admin/exceptions as CANCEL_AFTER_CHARGE' (@($ex5 | Where-Object { $_.kind -eq 'CANCEL_AFTER_CHARGE' }).Count -eq 1) "kinds: $(@($ex5 | ForEach-Object { $_.kind }) -join ',')"
$res5 = @(Sql 'inventory_svc' "SELECT status FROM inventory.reservations WHERE order_id = '$($o5.id)';")[0]
Check 'the reservation was committed, never released' ($res5 -eq 'COMMITTED') "reservation $res5"

# ---- 6 -------------------------------------------------------------------------------------
Scene '6. Kill a service mid-flow' 'Three orders are placed and the Inventory container is killed at once (SIGKILL). The orders wait; nothing is lost. Inventory comes back, resumes from its committed offsets, and every order completes. Then the invariants are checked.'
$six = @(1..3 | ForEach-Object { Order $alice $skuA 1 1000 })
$ErrorActionPreference = 'Continue'
& docker compose kill inventory 2>&1 | Out-Null
$state6 = (& docker compose ps -a inventory --format '{{.State}}' 2>$null) -join ''
& docker compose up -d --wait --wait-timeout 180 inventory 2>&1 | Out-Null
$up6 = $LASTEXITCODE
$ErrorActionPreference = 'Stop'
Check 'Inventory was killed, then healthy again' ($up6 -eq 0) "after kill: $state6; up exit $up6"
$final6 = @($six | ForEach-Object { WaitFor $alice $_.id @('CONFIRMED') 90 })
Check 'all three orders completed' (@($final6 | Where-Object { $_ -ne 'CONFIRMED' }).Count -eq 0) ($final6 -join ',')
$ErrorActionPreference = 'Continue'
$inv = & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $Root 'scripts\check-invariants.ps1') -Prefix $prefix 2>&1
$invCode = $LASTEXITCODE
$ErrorActionPreference = 'Stop'
$inv | Where-Object { "$_" -match '^\s+\[(PASS|FAIL)\]' } | ForEach-Object { Write-Host "      $_" }
Check 'invariants I1-I9 over every demo order' ($invCode -eq 0) "check-invariants exit $invCode"

# ---- 7 -------------------------------------------------------------------------------------
Scene '7. The attacks that fail' 'Bob asks for Alice''s order: 404, never 403 and never data. A forged payment callback is 404 through the gateway (the route is internal) and 401 at the Orchestrator itself (HMAC over the raw body, constant-time compare).'
$a7 = Api 'GET' "/orders/$($o1.id)" $bob
Check "another customer's order is 404 with no data" ($a7.status -eq 404 -and $a7.text -notmatch $o1.id) "status $($a7.status)"
$f7 = Api 'POST' '/internal/payment-callbacks' $null '{"providerEventId":"x","status":"FAILED"}' @{ 'X-OF-Timestamp' = [string][DateTimeOffset]::UtcNow.ToUnixTimeSeconds(); 'X-OF-Signature' = ('0' * 64) }
Check 'forged callback through the gateway is 404' ($f7.status -eq 404) "status $($f7.status)"
$js = "const b=JSON.stringify({providerEventId:'forged',attemptId:'00000000-0000-4000-8000-000000000000',orderId:process.env.OID,status:'FAILED'});fetch('http://order-orchestrator:8080/internal/payment-callbacks',{method:'POST',headers:{'content-type':'application/json','x-of-timestamp':String(Math.floor(Date.now()/1000)),'x-of-signature':'0'.repeat(64)},body:b}).then(r=>console.log(r.status))"
$ErrorActionPreference = 'Continue'
$d7 = (& docker compose exec -T -e OID=$($o1.id) api-identity node -e $js 2>&1) -join ''
$ErrorActionPreference = 'Stop'
Check 'forged callback sent to the Orchestrator directly is 401' ($d7.Trim() -eq '401') "status $d7"
Check 'the order did not change' ((StatusOf $alice $o1.id) -eq 'CONFIRMED') 'still CONFIRMED'

# ---- 8 -------------------------------------------------------------------------------------
Scene '8. Metrics and the DLQ' 'Metrics are on internal listeners, never the public port. A record that is not even JSON is put on orderflow.orders.v1: Inventory dead-letters it to orderflow.orders.v1.dlq unchanged, commits the offset, and the partition keeps moving.'
$leader = Metric 'http://order-orchestrator:9102/metrics' 'orchestrator_relay_leader'
$age = Metric 'http://order-orchestrator:9102/metrics' 'orchestrator_outbox_oldest_unpublished_age_seconds'
Check 'one Orchestrator relay leader, outbox drained' ($leader -eq 1 -and $age -lt 60) "relay_leader $leader, oldest unpublished age $age s"
$dlq0 = Metric 'http://inventory:9103/actuator/prometheus' 'inventory_dlq_forwards_total'
$key8 = [guid]::NewGuid().ToString()
$ErrorActionPreference = 'Continue'
"$key8|this is not json" | & docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:19092 --topic orderflow.orders.v1 --property parse.key=true --property 'key.separator=|' 2>&1 | Out-Null
$ErrorActionPreference = 'Stop'
$end = (Get-Date).AddSeconds(30)
do { Start-Sleep -Seconds 1; $dlq1 = Metric 'http://inventory:9103/actuator/prometheus' 'inventory_dlq_forwards_total' } while ($dlq1 -le $dlq0 -and (Get-Date) -lt $end)
Check 'Inventory counted one DLQ forward' ($dlq1 -eq $dlq0 + 1) "inventory_dlq_forwards_total $dlq0 -> $dlq1"
$ErrorActionPreference = 'Continue'
$dl = & docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic orderflow.orders.v1.dlq --from-beginning --property print.key=true --property print.headers=true --timeout-ms 15000 2>$null
$ErrorActionPreference = 'Stop'
$rec = @($dl | Where-Object { "$_" -match [regex]::Escape($key8) }) | Select-Object -First 1
if ($rec) { Write-Host "      $(("$rec" -replace '\s+', ' ').Substring(0, [Math]::Min(220, "$rec".Length)))" }
Check 'the record is on orderflow.orders.v1.dlq, unchanged, with x-dlq-reason NOT_JSON' ("$rec" -match 'x-dlq-reason:NOT_JSON' -and "$rec" -match 'this is not json') $(if ($rec) { 'found by key' } else { 'not found' })

# ---- summary -------------------------------------------------------------------------------
$failed = @($results | Where-Object { $_.result -eq 'FAIL' }).Count
Write-Host ''
Write-Host "DEMO: $(if ($failed) { 'FAIL' } else { 'PASS' }) ($($results.Count - $failed) checks passed, $failed failed)" -ForegroundColor $(if ($failed) { 'Red' } else { 'Green' })
if ($Out) { [System.IO.File]::WriteAllText((Join-Path $Root $Out), (@{ prefix = $prefix; ranAt = (Get-Date).ToUniversalTime().ToString('o'); checks = $results; failed = $failed } | ConvertTo-Json -Depth 5)) }
exit $(if ($failed) { 1 } else { 0 })
