<#
.SYNOPSIS
  First real end-to-end through Kafka: gateway -> Orchestrator (outbox, relay)
  -> orderflow.orders.v1 -> Inventory (consumer, reserve, outbox, relay) ->
  orderflow.inventory.v1 -> Orchestrator (consumer, saga) -> order state.

.DESCRIPTION
  Start the services first, each in its own terminal (platform: .\scripts\dev.ps1 up):
    .\scripts\dev.ps1 run-inventory -Profile test   # 127.0.0.1:8081, with the /test/stock seed endpoint
    .\scripts\dev.ps1 run-orchestrator              # 127.0.0.1:8080, relay + inventory consumer
    .\scripts\dev.ps1 run-gateway                   # 127.0.0.1:3000
  Then:
    .\scripts\dev.ps1 demo-saga     (or .\scripts\demo-saga-inventory.ps1)

  Steps (PASS/FAIL each, exit 1 on any FAIL):
    1. services reachable; seed a fresh SKU with 5 units (test-profile endpoint)
    2. alice logs in through the gateway
    3. order 2 units      -> STOCK_RESERVED within a few seconds; stock 5 -> 3
    4. order 10 units     -> REJECTED_OUT_OF_STOCK, statusReason OUT_OF_STOCK; stock stays 3
    5. order unknown SKU  -> REJECTED_OUT_OF_STOCK, statusReason UNKNOWN_SKU
    6. history of order 3 -> OrderCreated, then InventoryReserved
  Windows PowerShell 5.1 compatible, ASCII only.
#>
[CmdletBinding()]
param(
    [string]$GatewayUrl = 'http://127.0.0.1:3000',
    [string]$InventoryUrl = 'http://127.0.0.1:8081',
    [int]$TimeoutSeconds = 30
)

$ErrorActionPreference = 'Stop'
$script:Failures = 0
$Root = Resolve-Path (Join-Path $PSScriptRoot '..')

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
        return @{ Status = [int]$r.StatusCode; Headers = $r.Headers; Body = $r.Content }
    } catch [System.Net.WebException] {
        $resp = $_.Exception.Response
        if (-not $resp) { return @{ Status = 0; Headers = @{}; Body = $_.Exception.Message } }
        $text = ''
        if ($_.ErrorDetails -and $_.ErrorDetails.Message) { $text = $_.ErrorDetails.Message }
        return @{ Status = [int]$resp.StatusCode; Headers = @{}; Body = $text }
    }
}

function Check([string]$name, [bool]$ok, [string]$detail) {
    if ($ok) { Write-Host "[PASS] $name" -ForegroundColor Green }
    else { Write-Host "[FAIL] $name :: $detail" -ForegroundColor Red; $script:Failures++ }
}

function Get-Stock([string]$sku) {
    $r = Invoke-Api 'GET' "$InventoryUrl/test/stock/$sku" '' @{} ''
    if ($r.Status -ne 200) { return $null }
    return [int](($r.Body | ConvertFrom-Json).available)
}

function New-Order([string]$token, [string]$sku, [int]$qty) {
    $body = '{"items":[{"sku":"' + $sku + '","quantity":' + $qty + ',"unitPriceMinor":1000}],"currency":"EGP"}'
    $r = Invoke-Api 'POST' "$GatewayUrl/orders" $token @{ 'Idempotency-Key' = 'saga-' + [guid]::NewGuid().ToString('N') } $body
    if ($r.Status -ne 201) { return $null }
    return ($r.Body | ConvertFrom-Json).orderId
}

# Polls GET /orders/{id} until the status leaves PENDING (or the timeout).
function Wait-Settled([string]$token, [string]$orderId) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    $start = Get-Date
    while ((Get-Date) -lt $deadline) {
        $r = Invoke-Api 'GET' "$GatewayUrl/orders/$orderId" $token @{} ''
        if ($r.Status -eq 200) {
            $o = $r.Body | ConvertFrom-Json
            if ($o.status -ne 'PENDING') {
                $o | Add-Member -NotePropertyName elapsed -NotePropertyValue ([math]::Round(((Get-Date) - $start).TotalSeconds, 1))
                return $o
            }
        }
        Start-Sleep -Milliseconds 300
    }
    return $null
}

Write-Host "==> gateway $GatewayUrl, inventory $InventoryUrl" -ForegroundColor Cyan

# 1. Seed a fresh SKU (a new one each run, so the demo is repeatable).
$sku = 'SKU-DEMO-' + [guid]::NewGuid().ToString('N').Substring(0, 8).ToUpper()
$seed = Invoke-Api 'PUT' "$InventoryUrl/test/stock/$sku" '' @{} '{"available":5}'
Check "1. seed $sku = 5 units (inventory test profile)" ($seed.Status -eq 200) "$($seed.Status) $($seed.Body) (run: .\scripts\dev.ps1 run-inventory -Profile test)"
if ($seed.Status -ne 200) { exit 1 }

# 2. Login through the gateway.
$login = Invoke-Api 'POST' "$GatewayUrl/auth/login" '' @{} ((@{ username = 'alice'; password = $devEnv['IDENTITY_SEED_PASSWORD_ALICE'] }) | ConvertTo-Json -Compress)
$token = ''
try { $token = ($login.Body | ConvertFrom-Json).accessToken } catch {}
Check '2. alice logs in through the gateway' ([bool]$token) "$($login.Status) $($login.Body)"
if (-not $token) { exit 1 }

# 3. Enough stock -> STOCK_RESERVED.
$o1 = New-Order $token $sku 2
$s1 = if ($o1) { Wait-Settled $token $o1 } else { $null }
$ok = $s1 -and $s1.status -eq 'STOCK_RESERVED'
Check "3. order 2 x $sku -> STOCK_RESERVED" $ok "order=$o1 status=$($s1.status)"
if ($s1) { Write-Host "    order $o1 settled in $($s1.elapsed) s" }
$stockAfter1 = Get-Stock $sku
Check '3b. stock 5 -> 3' ($stockAfter1 -eq 3) "stock=$stockAfter1"

# 4. Not enough stock -> REJECTED_OUT_OF_STOCK (OUT_OF_STOCK), stock unchanged.
$o2 = New-Order $token $sku 10
$s2 = if ($o2) { Wait-Settled $token $o2 } else { $null }
$ok = $s2 -and $s2.status -eq 'REJECTED_OUT_OF_STOCK' -and $s2.statusReason -eq 'OUT_OF_STOCK'
Check "4. order 10 x $sku -> REJECTED_OUT_OF_STOCK (OUT_OF_STOCK)" $ok "order=$o2 status=$($s2.status) reason=$($s2.statusReason)"
if ($s2) { Write-Host "    order $o2 settled in $($s2.elapsed) s" }
$stockAfter2 = Get-Stock $sku
Check '4b. stock stays 3 (no partial decrement)' ($stockAfter2 -eq 3) "stock=$stockAfter2"

# 5. Unknown SKU -> REJECTED_OUT_OF_STOCK (UNKNOWN_SKU).
$ghost = 'SKU-NOPE-' + [guid]::NewGuid().ToString('N').Substring(0, 8).ToUpper()
$o3 = New-Order $token $ghost 1
$s3 = if ($o3) { Wait-Settled $token $o3 } else { $null }
$ok = $s3 -and $s3.status -eq 'REJECTED_OUT_OF_STOCK' -and $s3.statusReason -eq 'UNKNOWN_SKU'
Check "5. order 1 x $ghost -> REJECTED_OUT_OF_STOCK (UNKNOWN_SKU)" $ok "order=$o3 status=$($s3.status) reason=$($s3.statusReason)"

# 6. History of the reserved order.
$h = Invoke-Api 'GET' "$GatewayUrl/orders/$o1/history" $token @{} ''
$triggers = @()
try { $triggers = @(($h.Body | ConvertFrom-Json).entries | ForEach-Object { $_.trigger }) } catch {}
Check '6. history: OrderCreated, InventoryReserved' (($triggers -join ',') -eq 'OrderCreated,InventoryReserved') ($triggers -join ',')
Write-Host "    $($h.Body)"

Write-Host ''
if ($script:Failures -eq 0) { Write-Host 'RESULT: PASS' -ForegroundColor Green; exit 0 }
Write-Host "RESULT: FAIL ($script:Failures failed)" -ForegroundColor Red
exit 1
