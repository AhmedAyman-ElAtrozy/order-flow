<#
.SYNOPSIS
  Task 17 story end to end, now with REAL payments (Task 20), printing stock before
  and after each step:
    A. reserve -> payment FAILED -> OrderCancelled(PAYMENT_FAILED) -> release, exactly
       once even when OrderCancelled is redelivered (same bytes, and a new eventId);
    B. reserve -> payment CONFIRMED -> the real OrderConfirmed -> reservation COMMITTED;
       a cancel afterwards is 409 and stock stays; the same OrderConfirmed bytes
       redelivered change nothing.

.DESCRIPTION
  Start the services first (platform: .\scripts\dev.ps1 up):
    .\scripts\dev.ps1 run-inventory -Profile test   # 127.0.0.1:8081 (/test/stock, /test/reservations)
    .\scripts\dev.ps1 run-payment-adapter           # 127.0.0.1:8083
    .\scripts\dev.ps1 run-orchestrator              # 127.0.0.1:8080 (payment initiator on)
    .\scripts\dev.ps1 run-gateway                   # 127.0.0.1:3000
  Then:
    .\scripts\dev.ps1 demo-confirm-release

  The outcome is chosen by price (contracts/http.md, payment scenarios): a total
  ending in 90 is FAIL, anything ending 00-89 is SUCCESS.
  Since Task 20 nothing here fakes OrderConfirmed: it comes from the Orchestrator's
  outbox after the adapter confirmed the payment. Redeliveries re-publish the REAL
  bytes read from the topic (scripts/publish-order-event.ps1 -RawFile); the one
  hand-built event left is an OrderCancelled with a NEW eventId (story A, step 3),
  which shows Inventory's "release once" rule.
  The "confirm after release" and expiry -> release stories are covered by
  ConfirmReleaseFlowTest (Inventory) and the expiry worker tests (Orchestrator).
  Windows PowerShell 5.1 compatible, ASCII only.
#>
[CmdletBinding()]
param(
    [string]$GatewayUrl = 'http://127.0.0.1:3000',
    [string]$InventoryUrl = 'http://127.0.0.1:8081',
    [int]$TimeoutSeconds = 30
)

$ErrorActionPreference = 'Continue'
$script:Failures = 0
$Root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$Publish = Join-Path $PSScriptRoot 'publish-order-event.ps1'

function Read-DotEnv([string]$path) {
    $values = @{}
    if (-not (Test-Path $path)) { return $values }
    foreach ($line in Get-Content -LiteralPath $path) {
        if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$') { $values[$Matches[1]] = $Matches[2].Trim() }
    }
    return $values
}
$devEnv = Read-DotEnv (Join-Path $Root '.env.example')
$local = Read-DotEnv (Join-Path $Root '.env')
foreach ($k in $local.Keys) { $devEnv[$k] = $local[$k] }

function Invoke-Api([string]$Method, [string]$Url, [string]$Token, [hashtable]$Headers, [string]$Body) {
    $h = @{}
    if ($Token) { $h['Authorization'] = "Bearer $Token" }
    if ($Headers) { foreach ($k in $Headers.Keys) { $h[$k] = $Headers[$k] } }
    $params = @{ Uri = $Url; Method = $Method; Headers = $h; UseBasicParsing = $true; TimeoutSec = 10 }
    if ($Body) { $params['Body'] = $Body; $params['ContentType'] = 'application/json' }
    try {
        $r = Invoke-WebRequest @params
        return @{ Status = [int]$r.StatusCode; Body = $r.Content }
    } catch [System.Net.WebException] {
        $resp = $_.Exception.Response
        if (-not $resp) { return @{ Status = 0; Body = $_.Exception.Message } }
        $text = ''
        if ($_.ErrorDetails -and $_.ErrorDetails.Message) { $text = $_.ErrorDetails.Message }
        return @{ Status = [int]$resp.StatusCode; Body = $text }
    }
}

function Check([string]$name, [bool]$ok, [string]$detail) {
    if ($ok) { Write-Host "[PASS] $name" -ForegroundColor Green }
    else { Write-Host "[FAIL] $name :: $detail" -ForegroundColor Red; $script:Failures++ }
}

function Stock([string]$sku) {
    $r = Invoke-Api 'GET' "$InventoryUrl/test/stock/$sku" '' @{} ''
    if ($r.Status -ne 200) { return $null }
    return [int](($r.Body | ConvertFrom-Json).available)
}

function Reservation([string]$orderId) {
    $r = Invoke-Api 'GET' "$InventoryUrl/test/reservations/$orderId" '' @{} ''
    if ($r.Status -ne 200) { return 'none' }
    return ($r.Body | ConvertFrom-Json).status
}

function Show([string]$label, [string]$sku) { Write-Host ("    stock {0,-22} {1}" -f $label, (Stock $sku)) -ForegroundColor DarkGray }

# Wait-Until polls a scriptblock until it returns $true (or the timeout).
function Wait-Until([scriptblock]$cond) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        if (& $cond) { return $true }
        Start-Sleep -Milliseconds 300
    }
    return $false
}

function New-Order([string]$token, [string]$sku, [int]$qty, [int]$unitPrice) {
    $body = '{"items":[{"sku":"' + $sku + '","quantity":' + $qty + ',"unitPriceMinor":' + $unitPrice + '}],"currency":"EGP"}'
    $r = Invoke-Api 'POST' "$GatewayUrl/orders" $token @{ 'Idempotency-Key' = 'cr-' + [guid]::NewGuid().ToString('N') } $body
    if ($r.Status -ne 201) { return $null }
    return ($r.Body | ConvertFrom-Json).orderId
}

function OrderStatus([string]$token, [string]$id) {
    $r = Invoke-Api 'GET' "$GatewayUrl/orders/$id" $token @{} ''
    if ($r.Status -ne 200) { return '' }
    return ($r.Body | ConvertFrom-Json).status
}

# Raw-Event returns the exact bytes of the first event of $type for order $id on
# orderflow.orders.v1, or $null.
function Raw-Event([string]$id, [string]$type) {
    Push-Location $Root
    try {
        $out = & docker compose -f docker-compose.yml -f docker-compose.dev.yml exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh `
            --bootstrap-server kafka:19092 --topic orderflow.orders.v1 --from-beginning `
            --property print.key=true --property 'key.separator=|' --timeout-ms 8000 2>$null
        $line = $out | Where-Object { $_ -like "$id|*" -and $_ -like "*`"type`":`"$type`"*" } | Select-Object -First 1
    } finally { Pop-Location }
    if (-not $line) { return $null }
    return $line.Substring($line.IndexOf('|') + 1)
}

function Republish([string]$id, [string]$raw) {
    $file = Join-Path ([System.IO.Path]::GetTempPath()) ("orderflow-redeliver-$id.json")
    [System.IO.File]::WriteAllText($file, $raw, (New-Object System.Text.UTF8Encoding($false)))
    & $Publish -OrderId $id -RawFile $file | Out-Null
    Remove-Item $file -ErrorAction SilentlyContinue
}

function Triggers([string]$token, [string]$id) {
    $r = Invoke-Api 'GET' "$GatewayUrl/orders/$id/history" $token @{} ''
    try { return @(($r.Body | ConvertFrom-Json).entries | ForEach-Object { $_.trigger }) } catch { return @() }
}

# --- setup ------------------------------------------------------------------
$sku = 'SKU-CR-' + [guid]::NewGuid().ToString('N').Substring(0, 8).ToUpper()
$seed = Invoke-Api 'PUT' "$InventoryUrl/test/stock/$sku" '' @{} '{"available":10}'
Check "0. seed $sku = 10 (inventory test profile)" ($seed.Status -eq 200) "$($seed.Status) (run: .\scripts\dev.ps1 run-inventory -Profile test)"
if ($seed.Status -ne 200) { exit 1 }
$login = Invoke-Api 'POST' "$GatewayUrl/auth/login" '' @{} ((@{ username = 'alice'; password = $devEnv['IDENTITY_SEED_PASSWORD_ALICE'] }) | ConvertTo-Json -Compress)
$token = ''
try { $token = ($login.Body | ConvertFrom-Json).accessToken } catch {}
if (-not $token) { Check 'login' $false "$($login.Status)"; exit 1 }
Show 'initial' $sku

# --- story A: reserve, payment FAILED, release once ----------------------------------
Write-Host '==> A. reserve 3, payment FAILED (total 3 x 1030 = 3090: ends in 90), release exactly once' -ForegroundColor Cyan
$a = New-Order $token $sku 3 1030
Check '1. order A -> CANCELLED / PAYMENT_FAILED (real payment through the adapter)' (Wait-Until { (OrderStatus $token $a) -eq 'CANCELLED' }) "status=$(OrderStatus $token $a)"
Check '1b. history: InventoryReserved, PaymentInitiated, PaymentFailed' (Wait-Until { ((Triggers $token $a) -join ',') -like '*InventoryReserved,PaymentInitiated,PaymentFailed*' }) ((Triggers $token $a) -join ',')
Check '2. Inventory released: stock back to 10, reservation RELEASED' (Wait-Until { (Stock $sku) -eq 10 -and (Reservation $a) -eq 'RELEASED' }) "stock=$(Stock $sku) reservation=$(Reservation $a)"
Show 'after A' $sku
Check '2b. Orchestrator history ends with InventoryReleased (once)' (Wait-Until { (@(Triggers $token $a) | Where-Object { $_ -eq 'InventoryReleased' }).Count -eq 1 }) ((Triggers $token $a) -join ',')

# Redeliver the SAME OrderCancelled bytes, then one with a new eventId.
$rawCancel = Raw-Event $a 'OrderCancelled'
if ($rawCancel) { Republish $a $rawCancel }
& $Publish -Type OrderCancelled -OrderId $a -Reason CUSTOMER | Out-Null
Start-Sleep -Seconds 4
Check '3. OrderCancelled redelivered (same eventId + a new eventId) restores nothing more' ([bool]$rawCancel -and (Stock $sku) -eq 10) "found=$([bool]$rawCancel) stock=$(Stock $sku)"
Check '3b. still exactly one InventoryReleased in the order history' ((@(Triggers $token $a) | Where-Object { $_ -eq 'InventoryReleased' }).Count -eq 1) ((Triggers $token $a) -join ',')
Show 'after redeliveries' $sku

# --- story B: reserve, payment CONFIRMED (commit), cancel after commit ---------------
Write-Host '==> B. reserve 4, payment CONFIRMED (total 4 x 1000 = 4000), commit, cancel after commit' -ForegroundColor Cyan
$b = New-Order $token $sku 4 1000
Check '4. order B -> CONFIRMED (real payment, real OrderConfirmed)' (Wait-Until { (OrderStatus $token $b) -eq 'CONFIRMED' }) "status=$(OrderStatus $token $b)"
Check '4b. Inventory committed: reservation COMMITTED, stock 6' (Wait-Until { (Reservation $b) -eq 'COMMITTED' -and (Stock $sku) -eq 6 }) "reservation=$(Reservation $b) stock=$(Stock $sku)"
Show 'after confirm B' $sku
$cb = Invoke-Api 'POST' "$GatewayUrl/orders/$b/cancel" $token @{} ''
Start-Sleep -Seconds 2
Check '5. cancel after CONFIRMED: 409, stock stays 6, reservation stays COMMITTED' ($cb.Status -eq 409 -and (Stock $sku) -eq 6 -and (Reservation $b) -eq 'COMMITTED') "cancel=$($cb.Status) stock=$(Stock $sku) reservation=$(Reservation $b)"
$rawConfirm = Raw-Event $b 'OrderConfirmed'
if ($rawConfirm) { Republish $b $rawConfirm }
Start-Sleep -Seconds 4
Check '6. the real OrderConfirmed redelivered (same bytes): nothing changes' ([bool]$rawConfirm -and (Stock $sku) -eq 6 -and (Reservation $b) -eq 'COMMITTED') "found=$([bool]$rawConfirm) stock=$(Stock $sku) reservation=$(Reservation $b)"
Show 'final' $sku

Write-Host ''
if ($script:Failures -eq 0) { Write-Host 'RESULT: PASS' -ForegroundColor Green; exit 0 }
Write-Host "RESULT: FAIL ($script:Failures failed)" -ForegroundColor Red
exit 1
