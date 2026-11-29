<#
.SYNOPSIS
  Demo of the Order Orchestrator API against a running instance.

.DESCRIPTION
  Start the Orchestrator first, in another terminal:
    .\scripts\dev.ps1 run-orchestrator
  Then:
    .\scripts\demo-orders.ps1                       # default http://127.0.0.1:8080
    .\scripts\demo-orders.ps1 -BaseUrl http://127.0.0.1:8080

  Steps (PASS/FAIL each, exit 1 on any FAIL):
    1. no token                         -> 401 UNAUTHENTICATED
    2. no Idempotency-Key               -> 400 IDEMPOTENCY_KEY_MISSING
    3. alice creates an order           -> 201, Location, X-Correlation-Id echoed
    4. alice replays the same request   -> 201 and the identical body
    5. same key, different body         -> 409 IDEMPOTENCY_KEY_REUSED
    6. alice reads her order            -> 200
    7. bob reads alice's order          -> 404 NOT_FOUND
    8. alice reads the history          -> 200, first trigger OrderCreated
  Tokens come from scripts/dev-token.mjs (keys/private.pem, synthetic users).
  Windows PowerShell 5.1 compatible, ASCII only.
#>
[CmdletBinding()]
param([string]$BaseUrl = 'http://127.0.0.1:8080')

$ErrorActionPreference = 'Stop'
$script:Failures = 0
$tokenScript = Join-Path $PSScriptRoot 'dev-token.mjs'

function New-Token([string]$user) {
    $t = & node $tokenScript --user $user
    if ($LASTEXITCODE -ne 0 -or -not $t) { throw "dev-token.mjs failed for $user" }
    return $t.Trim()
}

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
        if (-not $resp) { throw "cannot reach $BaseUrl (is .\scripts\dev.ps1 run-orchestrator running?)" }
        # PS 5.1 has already read the error stream; the body is in ErrorDetails.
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

Write-Host "==> Orchestrator at $BaseUrl" -ForegroundColor Cyan
$health = Invoke-Api 'GET' '/readyz'
Check 'readyz' ($health.Status -eq 200) "$($health.Status) $($health.Body)"

$alice = New-Token 'alice'
$bob = New-Token 'bob'
$key = 'demo-' + [guid]::NewGuid().ToString('N')
$correlation = [guid]::NewGuid().ToString()
$body = '{"items":[{"sku":"SKU-KEYBOARD-01","quantity":2,"unitPriceMinor":125000},{"sku":"SKU-MOUSE-02","quantity":1,"unitPriceMinor":45000}],"currency":"EGP"}'
$otherBody = $body.Replace('"quantity":2', '"quantity":5')

$r = Invoke-Api 'POST' '/orders' '' @{ 'Idempotency-Key' = $key } $body
Check '1. no token -> 401' ($r.Status -eq 401 -and (Error-Code $r) -eq 'UNAUTHENTICATED') "$($r.Status) $($r.Body)"

$r = Invoke-Api 'POST' '/orders' $alice @{} $body
Check '2. no Idempotency-Key -> 400' ($r.Status -eq 400 -and (Error-Code $r) -eq 'IDEMPOTENCY_KEY_MISSING') "$($r.Status) $($r.Body)"

$created = Invoke-Api 'POST' '/orders' $alice @{ 'Idempotency-Key' = $key; 'X-Correlation-Id' = $correlation } $body
$ok = $created.Status -eq 201 -and $created.Headers['X-Correlation-Id'] -eq $correlation -and $created.Headers['Location']
Check '3. create -> 201 (Location, correlation echoed)' $ok "$($created.Status) $($created.Body)"
Write-Host "    $($created.Body)"
$orderId = ($created.Body | ConvertFrom-Json).orderId

$replay = Invoke-Api 'POST' '/orders' $alice @{ 'Idempotency-Key' = $key } $body
Check '4. replay -> 201, identical body' ($replay.Status -eq 201 -and $replay.Body -eq $created.Body) "$($replay.Status) $($replay.Body)"

$r = Invoke-Api 'POST' '/orders' $alice @{ 'Idempotency-Key' = $key } $otherBody
Check '5. same key, different body -> 409' ($r.Status -eq 409 -and (Error-Code $r) -eq 'IDEMPOTENCY_KEY_REUSED') "$($r.Status) $($r.Body)"

$r = Invoke-Api 'GET' "/orders/$orderId" $alice
Check '6. alice reads her order -> 200' ($r.Status -eq 200) "$($r.Status) $($r.Body)"

$r = Invoke-Api 'GET' "/orders/$orderId" $bob
Check "7. bob reads alice's order -> 404" ($r.Status -eq 404 -and (Error-Code $r) -eq 'NOT_FOUND') "$($r.Status) $($r.Body)"
Write-Host "    $($r.Body)"

$r = Invoke-Api 'GET' "/orders/$orderId/history" $alice
$first = ''
try { $first = ($r.Body | ConvertFrom-Json).entries[0].trigger } catch {}
Check '8. history -> 200, first trigger OrderCreated' ($r.Status -eq 200 -and $first -eq 'OrderCreated') "$($r.Status) $($r.Body)"

Write-Host ''
if ($script:Failures -eq 0) {
    Write-Host "RESULT: PASS (order $orderId)" -ForegroundColor Green
    exit 0
}
Write-Host "RESULT: FAIL ($script:Failures failed)" -ForegroundColor Red
exit 1
