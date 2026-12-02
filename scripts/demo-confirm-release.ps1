<#
.SYNOPSIS
  Task 17 story end to end, printing stock before and after each step:
  reserve -> customer cancel -> release (once, even when redelivered);
  reserve -> confirm (commit) -> cancel after commit is a no-op;
  reserve -> cancel -> confirm after release is a no-op.

.DESCRIPTION
  Start the services first (platform: .\scripts\dev.ps1 up):
    .\scripts\dev.ps1 run-inventory -Profile test   # 127.0.0.1:8081 (/test/stock, /test/reservations)
    .\scripts\dev.ps1 run-orchestrator              # 127.0.0.1:8080
    .\scripts\dev.ps1 run-gateway                   # 127.0.0.1:3000
  Then:
    .\scripts\dev.ps1 demo-confirm-release

  OrderConfirmed has no real producer before payments (Week 4): steps 4 and 6
  publish a contract-validated OrderConfirmed with scripts/publish-order-event.ps1.
  The Orchestrator's order then stays STOCK_RESERVED (no payment happened) while
  Inventory commits: a simulation, by design (ADR-034).
  The expiry -> release story is covered by ConfirmReleaseFlowTest (Inventory)
  and the expiry worker tests (Orchestrator).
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

function New-Order([string]$token, [string]$sku, [int]$qty) {
    $body = '{"items":[{"sku":"' + $sku + '","quantity":' + $qty + ',"unitPriceMinor":1000}],"currency":"EGP"}'
    $r = Invoke-Api 'POST' "$GatewayUrl/orders" $token @{ 'Idempotency-Key' = 'cr-' + [guid]::NewGuid().ToString('N') } $body
    if ($r.Status -ne 201) { return $null }
    return ($r.Body | ConvertFrom-Json).orderId
}

function OrderStatus([string]$token, [string]$id) {
    $r = Invoke-Api 'GET' "$GatewayUrl/orders/$id" $token @{} ''
    if ($r.Status -ne 200) { return '' }
    return ($r.Body | ConvertFrom-Json).status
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

# --- story A: reserve, cancel, release once ----------------------------------------
Write-Host '==> A. reserve 3, customer cancel, release exactly once' -ForegroundColor Cyan
$a = New-Order $token $sku 3
Check '1. order A -> STOCK_RESERVED' (Wait-Until { (OrderStatus $token $a) -eq 'STOCK_RESERVED' }) "status=$(OrderStatus $token $a)"
Show 'after reserve A' $sku
$c = Invoke-Api 'POST' "$GatewayUrl/orders/$a/cancel" $token @{} ''
Check '2. customer cancel via gateway -> 200 CANCELLED' ($c.Status -eq 200 -and ($c.Body | ConvertFrom-Json).status -eq 'CANCELLED') "$($c.Status) $($c.Body)"
Check '2b. Inventory released: stock back to 10, reservation RELEASED' (Wait-Until { (Stock $sku) -eq 10 -and (Reservation $a) -eq 'RELEASED' }) "stock=$(Stock $sku) reservation=$(Reservation $a)"
Show 'after cancel A' $sku
Check '2c. Orchestrator history ends with InventoryReleased (once)' (Wait-Until { (@(Triggers $token $a) | Where-Object { $_ -eq 'InventoryReleased' }).Count -eq 1 }) ((Triggers $token $a) -join ',')

# Redeliver the SAME OrderCancelled bytes, then a new eventId.
$raw = $null
Push-Location $Root
try {
    $out = & docker compose -f docker-compose.yml -f docker-compose.dev.yml exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh `
        --bootstrap-server kafka:19092 --topic orderflow.orders.v1 --from-beginning `
        --property print.key=true --property 'key.separator=|' --timeout-ms 8000 2>$null
    $raw = $out | Where-Object { $_ -like "$a|*" -and $_ -like '*"type":"OrderCancelled"*' } | Select-Object -First 1
} finally { Pop-Location }
if ($raw) {
    $file = Join-Path ([System.IO.Path]::GetTempPath()) ("orderflow-cancel-$a.json")
    [System.IO.File]::WriteAllText($file, $raw.Substring($raw.IndexOf('|') + 1), (New-Object System.Text.UTF8Encoding($false)))
    & $Publish -OrderId $a -RawFile $file | Out-Null
    Remove-Item $file -ErrorAction SilentlyContinue
}
& $Publish -Type OrderCancelled -OrderId $a -Reason CUSTOMER | Out-Null
Start-Sleep -Seconds 4
Check '3. OrderCancelled redelivered (same eventId + a new eventId) restores nothing more' ([bool]$raw -and (Stock $sku) -eq 10) "found=$([bool]$raw) stock=$(Stock $sku)"
Check '3b. still exactly one InventoryReleased in the order history' ((@(Triggers $token $a) | Where-Object { $_ -eq 'InventoryReleased' }).Count -eq 1) ((Triggers $token $a) -join ',')
Show 'after redeliveries' $sku

# --- story B: reserve, confirm (commit), cancel after commit is a no-op -----------
Write-Host '==> B. reserve 4, confirm (commit), cancel after commit' -ForegroundColor Cyan
$b = New-Order $token $sku 4
Check '4. order B -> STOCK_RESERVED' (Wait-Until { (OrderStatus $token $b) -eq 'STOCK_RESERVED' }) "status=$(OrderStatus $token $b)"
Show 'after reserve B' $sku
& $Publish -Type OrderConfirmed -OrderId $b | Out-Null
Check '4b. OrderConfirmed (validated, simulated payment) -> reservation COMMITTED' (Wait-Until { (Reservation $b) -eq 'COMMITTED' }) "reservation=$(Reservation $b)"
Show 'after confirm B' $sku
$cb = Invoke-Api 'POST' "$GatewayUrl/orders/$b/cancel" $token @{} ''
Start-Sleep -Seconds 4
Check '5. cancel after commit: stock stays 6, reservation stays COMMITTED' ((Stock $sku) -eq 6 -and (Reservation $b) -eq 'COMMITTED') "cancel=$($cb.Status) stock=$(Stock $sku) reservation=$(Reservation $b)"
Show 'after cancel B' $sku

# --- story C: reserve, cancel (release), confirm after release is a no-op ----------
Write-Host '==> C. reserve 2, cancel (release), confirm after release' -ForegroundColor Cyan
$cOrder = New-Order $token $sku 2
Check '6. order C -> STOCK_RESERVED' (Wait-Until { (OrderStatus $token $cOrder) -eq 'STOCK_RESERVED' }) "status=$(OrderStatus $token $cOrder)"
Show 'after reserve C' $sku
Invoke-Api 'POST' "$GatewayUrl/orders/$cOrder/cancel" $token @{} '' | Out-Null
Check '6b. released' (Wait-Until { (Reservation $cOrder) -eq 'RELEASED' -and (Stock $sku) -eq 6 }) "reservation=$(Reservation $cOrder) stock=$(Stock $sku)"
Show 'after cancel C' $sku
& $Publish -Type OrderConfirmed -OrderId $cOrder | Out-Null
Start-Sleep -Seconds 4
Check '7. confirm after release: reservation stays RELEASED, stock stays 6' ((Reservation $cOrder) -eq 'RELEASED' -and (Stock $sku) -eq 6) "reservation=$(Reservation $cOrder) stock=$(Stock $sku)"
Show 'final' $sku

Write-Host ''
if ($script:Failures -eq 0) { Write-Host 'RESULT: PASS' -ForegroundColor Green; exit 0 }
Write-Host "RESULT: FAIL ($script:Failures failed)" -ForegroundColor Red
exit 1
