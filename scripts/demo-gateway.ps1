<#
.SYNOPSIS
  Demo of the public gateway (api-identity) in front of the Order Orchestrator.

.DESCRIPTION
  Start both first, each in its own terminal:
    .\scripts\dev.ps1 run-orchestrator     # 127.0.0.1:8080
    .\scripts\dev.ps1 run-gateway          # 127.0.0.1:3000
  Then:
    .\scripts\demo-gateway.ps1                          # default http://127.0.0.1:3000
    .\scripts\demo-gateway.ps1 -BaseUrl http://127.0.0.1:3000

  Steps (PASS/FAIL each, exit 1 on any FAIL):
    1. request with no token                 -> 401 UNAUTHENTICATED
    2. customer A (alice) logs in            -> 200, Bearer token
    3. alice creates an order                -> 201, Location, X-Correlation-Id
    4. alice replays the same Idempotency-Key -> 201 and the IDENTICAL body
    5. alice reads her order                 -> 200, status PENDING
    6. customer B (bob) logs in, reads A's   -> 404 NOT_FOUND (never 403)
  Passwords are the synthetic seed passwords from .env (falling back to
  .env.example). The admin routes are not called: the Orchestrator does not
  implement them yet. Windows PowerShell 5.1 compatible, ASCII only.
#>
[CmdletBinding()]
param([string]$BaseUrl = 'http://127.0.0.1:3000')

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

# Invoke-Api returns status, headers and raw body for 2xx AND error responses
# (Invoke-WebRequest throws on 4xx/5xx in PS 5.1).
function Invoke-Api([string]$Method, [string]$Path, [string]$Token, [hashtable]$Headers, [string]$Body) {
    $h = @{}
    if ($Token) { $h['Authorization'] = "Bearer $Token" }
    if ($Headers) { foreach ($k in $Headers.Keys) { $h[$k] = $Headers[$k] } }
    $params = @{ Uri = "$BaseUrl$Path"; Method = $Method; Headers = $h; UseBasicParsing = $true }
    if ($Body) { $params['Body'] = $Body; $params['ContentType'] = 'application/json' }
    try {
        $r = Invoke-WebRequest @params
        return @{ Status = [int]$r.StatusCode; Headers = $r.Headers; Body = $r.Content }
    } catch [System.Net.WebException] {
        $resp = $_.Exception.Response
        if (-not $resp) { throw "cannot reach $BaseUrl (is .\scripts\dev.ps1 run-gateway running?)" }
        $text = ''
        if ($_.ErrorDetails -and $_.ErrorDetails.Message) {
            $text = $_.ErrorDetails.Message
        } else {
            $stream = $resp.GetResponseStream()
            if ($stream.CanSeek) { $stream.Position = 0 }
            $reader = New-Object System.IO.StreamReader($stream)
            $text = $reader.ReadToEnd()
            $reader.Close()
        }
        $hdrs = @{}
        foreach ($k in $resp.Headers.AllKeys) { $hdrs[$k] = $resp.Headers[$k] }
        return @{ Status = [int]$resp.StatusCode; Headers = $hdrs; Body = $text }
    }
}

function Check([string]$name, [bool]$ok, [string]$detail) {
    if ($ok) {
        Write-Host "[PASS] $name" -ForegroundColor Green
    } else {
        Write-Host "[FAIL] $name :: $detail" -ForegroundColor Red
        $script:Failures++
    }
}

function Error-Code($r) {
    try { return ($r.Body | ConvertFrom-Json).error } catch { return '' }
}

function Login([string]$user) {
    $pw = $devEnv["IDENTITY_SEED_PASSWORD_$($user.ToUpper())"]
    $body = (@{ username = $user; password = $pw } | ConvertTo-Json -Compress)
    return Invoke-Api 'POST' '/auth/login' '' @{} $body
}

$uuidRe = '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
$key = 'demo-' + [guid]::NewGuid().ToString('N')
$body = '{"items":[{"sku":"SKU-KEYBOARD-01","quantity":2,"unitPriceMinor":125000},{"sku":"SKU-MOUSE-02","quantity":1,"unitPriceMinor":45000}],"currency":"EGP"}'

Write-Host "==> Gateway at $BaseUrl" -ForegroundColor Cyan

$r = Invoke-Api 'GET' "/orders/$([guid]::NewGuid())" ''
Check '1. no token -> 401' ($r.Status -eq 401 -and (Error-Code $r) -eq 'UNAUTHENTICATED') "$($r.Status) $($r.Body)"

$r = Login 'alice'
$alice = ''
try { $alice = ($r.Body | ConvertFrom-Json).accessToken } catch {}
$type = ''
try { $type = ($r.Body | ConvertFrom-Json).tokenType } catch {}
Check '2. alice logs in -> 200 Bearer token' ($r.Status -eq 200 -and $alice -and $type -eq 'Bearer') "$($r.Status) $($r.Body)"

$created = Invoke-Api 'POST' '/orders' $alice @{ 'Idempotency-Key' = $key } $body
$cid = $created.Headers['X-Correlation-Id']
$ok = $created.Status -eq 201 -and $created.Headers['Location'] -and ($cid -match $uuidRe)
Check '3. create -> 201 (Location, X-Correlation-Id)' $ok "$($created.Status) $($created.Body)"
Write-Host "    X-Correlation-Id: $cid"
Write-Host "    $($created.Body)"
$orderId = ''
try { $orderId = ($created.Body | ConvertFrom-Json).orderId } catch {}

$replay = Invoke-Api 'POST' '/orders' $alice @{ 'Idempotency-Key' = $key } $body
Check '4. replay same key -> 201, identical body' ($replay.Status -eq 201 -and $replay.Body -eq $created.Body) "$($replay.Status) $($replay.Body)"

$r = Invoke-Api 'GET' "/orders/$orderId" $alice
$status = ''
try { $status = ($r.Body | ConvertFrom-Json).status } catch {}
Check '5. alice reads her order -> 200 PENDING' ($r.Status -eq 200 -and $status -eq 'PENDING') "$($r.Status) $($r.Body)"

$r = Login 'bob'
$bob = ''
try { $bob = ($r.Body | ConvertFrom-Json).accessToken } catch {}
$r = Invoke-Api 'GET' "/orders/$orderId" $bob
Check "6. bob reads alice's order -> 404" ($bob -and $r.Status -eq 404 -and (Error-Code $r) -eq 'NOT_FOUND') "$($r.Status) $($r.Body)"
Write-Host "    $($r.Body)"

Write-Host ''
if ($script:Failures -eq 0) {
    Write-Host "RESULT: PASS (order $orderId)" -ForegroundColor Green
    exit 0
}
Write-Host "RESULT: FAIL ($script:Failures failed)" -ForegroundColor Red
exit 1
