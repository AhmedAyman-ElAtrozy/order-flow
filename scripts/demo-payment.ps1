<#
.SYNOPSIS
  Task 20 payment demo through the gateway (real login, real services):
    1. happy path: order -> STOCK_RESERVED -> PAYMENT_PENDING -> CONFIRMED,
       Inventory COMMITTED, stock down by the quantity;
    2. fail path:  order -> ... -> CANCELLED (PAYMENT_FAILED), Inventory RELEASED,
       stock back where it was.
  Prints PASS/FAIL per step and the stock after each order.

.DESCRIPTION
  Start the services first (platform: .\scripts\dev.ps1 up):
    .\scripts\dev.ps1 run-inventory -Profile test   # 127.0.0.1:8081 (/test/stock, /test/reservations)
    .\scripts\dev.ps1 run-payment-adapter           # 127.0.0.1:8083
    .\scripts\dev.ps1 run-orchestrator              # 127.0.0.1:8080 (payment initiator on)
    .\scripts\dev.ps1 run-gateway                   # 127.0.0.1:3000
  Then:
    .\scripts\dev.ps1 demo-payment

  The adapter picks the outcome by the total's last two digits (contracts/http.md,
  payment scenarios): 2 x 1250 = 2500 is SUCCESS, 2 x 1045 = 2090 is FAIL.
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

function Wait-Until([scriptblock]$cond) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        if (& $cond) { return $true }
        Start-Sleep -Milliseconds 300
    }
    return $false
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

function Get-Order([string]$token, [string]$id) {
    $r = Invoke-Api 'GET' "$GatewayUrl/orders/$id" $token @{} ''
    if ($r.Status -ne 200) { return $null }
    return ($r.Body | ConvertFrom-Json)
}

function Triggers([string]$token, [string]$id) {
    $r = Invoke-Api 'GET' "$GatewayUrl/orders/$id/history" $token @{} ''
    try { return (@(($r.Body | ConvertFrom-Json).entries | ForEach-Object { $_.trigger }) -join ',') } catch { return '' }
}

function New-Order([string]$token, [string]$sku, [int]$qty, [int]$unitPrice) {
    $body = '{"items":[{"sku":"' + $sku + '","quantity":' + $qty + ',"unitPriceMinor":' + $unitPrice + '}],"currency":"EGP"}'
    $r = Invoke-Api 'POST' "$GatewayUrl/orders" $token @{ 'Idempotency-Key' = 'pay-' + [guid]::NewGuid().ToString('N') } $body
    if ($r.Status -ne 201) { return $null }
    return ($r.Body | ConvertFrom-Json).orderId
}

# --- setup ------------------------------------------------------------------
$sku = 'SKU-PAY-' + [guid]::NewGuid().ToString('N').Substring(0, 8).ToUpper()
$seed = Invoke-Api 'PUT' "$InventoryUrl/test/stock/$sku" '' @{} '{"available":10}'
Check "0. seed $sku = 10 (inventory test profile)" ($seed.Status -eq 200) "$($seed.Status) (run: .\scripts\dev.ps1 run-inventory -Profile test)"
if ($seed.Status -ne 200) { exit 1 }
$login = Invoke-Api 'POST' "$GatewayUrl/auth/login" '' @{} ((@{ username = 'alice'; password = $devEnv['IDENTITY_SEED_PASSWORD_ALICE'] }) | ConvertTo-Json -Compress)
$token = ''
try { $token = ($login.Body | ConvertFrom-Json).accessToken } catch {}
if (-not $token) { Check '0b. login alice' $false "$($login.Status)"; exit 1 }
Write-Host "    stock $sku = $(Stock $sku)" -ForegroundColor DarkGray

# --- 1. happy path ------------------------------------------------------------
Write-Host '==> 1. happy path: 2 x 1250 = 2500 (SUCCESS)' -ForegroundColor Cyan
$ok = New-Order $token $sku 2 1250
Check '1a. POST /orders -> 201' ([bool]$ok) 'no order id'
Check '1b. order CONFIRMED' (Wait-Until { (Get-Order $token $ok).status -eq 'CONFIRMED' }) "status=$((Get-Order $token $ok).status)"
$h = Triggers $token $ok
Check '1c. history OrderCreated, InventoryReserved, PaymentInitiated, PaymentConfirmed' ($h -eq 'OrderCreated,InventoryReserved,PaymentInitiated,PaymentConfirmed') $h
Check '1d. Inventory COMMITTED, stock 10 - 2 = 8' (Wait-Until { (Reservation $ok) -eq 'COMMITTED' -and (Stock $sku) -eq 8 }) "reservation=$(Reservation $ok) stock=$(Stock $sku)"
Write-Host "    stock $sku = $(Stock $sku)" -ForegroundColor DarkGray

# --- 2. fail path -------------------------------------------------------------
Write-Host '==> 2. fail path: 2 x 1045 = 2090 (FAIL)' -ForegroundColor Cyan
$bad = New-Order $token $sku 2 1045
Check '2a. POST /orders -> 201' ([bool]$bad) 'no order id'
Check '2b. order CANCELLED with statusReason PAYMENT_FAILED' (Wait-Until { $o = Get-Order $token $bad; $o.status -eq 'CANCELLED' -and $o.statusReason -eq 'PAYMENT_FAILED' }) "order=$((Get-Order $token $bad) | ConvertTo-Json -Compress)"
Check '2c. Inventory RELEASED, stock back to 8' (Wait-Until { (Reservation $bad) -eq 'RELEASED' -and (Stock $sku) -eq 8 }) "reservation=$(Reservation $bad) stock=$(Stock $sku)"
Check '2d. history ends PaymentFailed, InventoryReleased' (Wait-Until { (Triggers $token $bad) -eq 'OrderCreated,InventoryReserved,PaymentInitiated,PaymentFailed,InventoryReleased' }) (Triggers $token $bad)
Write-Host "    stock $sku = $(Stock $sku)" -ForegroundColor DarkGray

Write-Host ''
if ($script:Failures -eq 0) { Write-Host 'RESULT: PASS' -ForegroundColor Green; exit 0 }
Write-Host "RESULT: FAIL ($script:Failures failed)" -ForegroundColor Red
exit 1
