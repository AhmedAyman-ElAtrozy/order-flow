<#
.SYNOPSIS
  Week 2 vertical slice, one command: platform -> orchestrator -> gateway ->
  login -> create order -> read it back PENDING -> OrderCreated on Kafka.

.DESCRIPTION
    .\scripts\demo-vertical-slice.ps1                       # everything, incl. inventory tests
    .\scripts\demo-vertical-slice.ps1 -SkipInventoryTests   # faster: skip the Java test suite
    .\scripts\demo-vertical-slice.ps1 -KeepPlatform         # leave containers running afterwards

  What it does (PASS/FAIL each, exit 1 on any FAIL):
    1. platform up (dev.ps1 up: Kafka, Postgres, Redis, topics)
    2. builds and starts the order-orchestrator on 127.0.0.1:8080 (relay on)
    3. builds, migrates/seeds and starts the gateway on 127.0.0.1:3000
    4. logs in as customer alice THROUGH THE GATEWAY
    5. creates an order (201), reads it back (200, status PENDING)
    6. reads OrderCreated from orderflow.orders.v1: key = orderId, envelope
       fields, correlationId = the gateway's X-Correlation-Id, and the
       envelope validates against contracts/ (validate-contracts.mjs)
    7. inventory, standalone: .\scripts\dev.ps1 test-inventory (its Kafka
       consumer is Task 13, so it is not wired to the topic yet)
  Cleanup (always, in finally): stops the orchestrator and gateway processes
  THIS script started, checks their ports are free again, and stops the
  containers if this script started them (data is kept; -KeepPlatform skips).
  It refuses to start if 8080 or 3000 is already in use: it never kills a
  process it did not start.

  Windows PowerShell 5.1 compatible, ASCII only.
#>
[CmdletBinding()]
param(
    [switch]$SkipInventoryTests,
    [switch]$KeepPlatform
)

$ErrorActionPreference = 'Continue'   # native stderr (docker, go, npm) must not throw in PS 5.1
$Root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$DevPs1 = Join-Path $PSScriptRoot 'dev.ps1'
$OrchDir = Join-Path $Root 'services\order-orchestrator'
$GwDir = Join-Path $Root 'services\api-identity'
$OrchUrl = 'http://127.0.0.1:8080'
$GwUrl = 'http://127.0.0.1:3000'
$ComposeFiles = @('-f', 'docker-compose.yml', '-f', 'docker-compose.dev.yml')
$Work = Join-Path ([System.IO.Path]::GetTempPath()) ('orderflow-slice-' + [guid]::NewGuid().ToString('N').Substring(0, 8))
New-Item -ItemType Directory -Force -Path $Work | Out-Null

$script:Failures = 0
$script:Started = @()        # [System.Diagnostics.Process] objects this script started
$script:PlatformWasUp = $false
$script:PlatformStarted = $false

function Step([string]$msg) { Write-Host "==> $msg" -ForegroundColor Cyan }
function Check([string]$name, [bool]$ok, [string]$detail) {
    if ($ok) { Write-Host "[PASS] $name" -ForegroundColor Green }
    else { Write-Host "[FAIL] $name :: $detail" -ForegroundColor Red; $script:Failures++ }
}
function Fail-Now([string]$name, [string]$detail) {
    Check $name $false $detail
    throw "stop: $name"
}

# .env.example values overridden by .env (same rule as dev.ps1 Read-DevEnv).
function Read-DotEnv([string]$path) {
    $values = @{}
    if (-not (Test-Path $path)) { return $values }
    foreach ($line in Get-Content -LiteralPath $path) {
        if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$') { $values[$Matches[1]] = $Matches[2].Trim() }
    }
    return $values
}
$DevEnv = Read-DotEnv (Join-Path $Root '.env.example')
$localEnv = Read-DotEnv (Join-Path $Root '.env')
foreach ($k in $localEnv.Keys) { $DevEnv[$k] = $localEnv[$k] }

function Test-PortInUse([int]$port) {
    $c = Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue
    return [bool]$c
}

# Start-Tracked starts a process with extra env vars (for that process only:
# the values are restored in this session right after the start) and remembers
# it for cleanup. stdout/stderr go to files in $Work.
function Start-Tracked([string]$name, [string]$file, [string[]]$argList, [string]$dir, [hashtable]$envVars) {
    $saved = @{}
    foreach ($k in $envVars.Keys) {
        $saved[$k] = [Environment]::GetEnvironmentVariable($k, 'Process')
        [Environment]::SetEnvironmentVariable($k, $envVars[$k], 'Process')
    }
    try {
        $params = @{
            FilePath               = $file
            WorkingDirectory       = $dir
            RedirectStandardOutput = (Join-Path $Work "$name.out.log")
            RedirectStandardError  = (Join-Path $Work "$name.err.log")
            NoNewWindow            = $true
            PassThru               = $true
        }
        if ($argList) { $params['ArgumentList'] = $argList }
        $p = Start-Process @params
        # PS 5.1 quirk: without touching Handle while the process runs, ExitCode
        # is empty after it exits.
        $null = $p.Handle
    }
    finally {
        foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k], 'Process') }
    }
    $script:Started += $p
    Write-Host "    started $name (pid $($p.Id)), logs in $Work"
    return $p
}

# Wait-Http polls until the URL answers with any HTTP status (or the process dies).
function Wait-Http([string]$url, [System.Diagnostics.Process]$proc, [int]$seconds) {
    $deadline = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $deadline) {
        if ($proc.HasExited) { return "process exited with code $($proc.ExitCode)" }
        try {
            Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 2 -ErrorAction Stop | Out-Null
            return ''
        } catch [System.Net.WebException] {
            if ($_.Exception.Response) { return '' }   # an HTTP error status still means "listening"
        } catch { }
        Start-Sleep -Milliseconds 500
    }
    return "no answer within $seconds s"
}

function Show-LogTail([string]$name) {
    foreach ($f in @("$name.out.log", "$name.err.log")) {
        $path = Join-Path $Work $f
        if (Test-Path $path) { Get-Content $path -Tail 15 | ForEach-Object { Write-Host "    | $_" } }
    }
}

# Invoke-Api returns status, headers and raw body for 2xx AND error responses.
function Invoke-Api([string]$Method, [string]$Url, [string]$Token, [hashtable]$Headers, [string]$Body) {
    $h = @{}
    if ($Token) { $h['Authorization'] = "Bearer $Token" }
    if ($Headers) { foreach ($k in $Headers.Keys) { $h[$k] = $Headers[$k] } }
    $params = @{ Uri = $Url; Method = $Method; Headers = $h; UseBasicParsing = $true }
    if ($Body) { $params['Body'] = $Body; $params['ContentType'] = 'application/json' }
    try {
        $r = Invoke-WebRequest @params
        return @{ Status = [int]$r.StatusCode; Headers = $r.Headers; Body = $r.Content }
    } catch [System.Net.WebException] {
        $resp = $_.Exception.Response
        if (-not $resp) { return @{ Status = 0; Headers = @{}; Body = $_.Exception.Message } }
        $text = ''
        if ($_.ErrorDetails -and $_.ErrorDetails.Message) { $text = $_.ErrorDetails.Message }
        $hdrs = @{}
        foreach ($k in $resp.Headers.AllKeys) { $hdrs[$k] = $resp.Headers[$k] }
        return @{ Status = [int]$resp.StatusCode; Headers = $hdrs; Body = $text }
    }
}

$orderId = ''
Push-Location $Root
try {
    # --- 1. Platform ------------------------------------------------------
    Step '1. Platform (Kafka, Postgres, Redis)'
    $running = & docker compose @ComposeFiles ps --status running --quiet 2>$null
    $script:PlatformWasUp = (@($running | Where-Object { $_ }).Count -ge 3)
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $DevPs1 up
    if ($LASTEXITCODE -ne 0) { Fail-Now '1. platform up' 'dev.ps1 up failed (is Docker running?)' }
    if (-not $script:PlatformWasUp) { $script:PlatformStarted = $true }
    Check '1. platform up' $true ''

    foreach ($port in @(8080, 3000)) {
        if (Test-PortInUse $port) { Fail-Now "port $port free" "something already listens on $port; stop it first (this demo never kills processes it did not start)" }
    }

    # --- 2. Orchestrator ----------------------------------------------------
    Step '2. order-orchestrator (build, then run with the outbox relay on)'
    $orchExe = Join-Path $Work 'orchestrator.exe'
    Push-Location $OrchDir
    try { & go build -o $orchExe ./cmd/orchestrator } finally { Pop-Location }
    if ($LASTEXITCODE -ne 0) { Fail-Now '2. orchestrator build' 'go build failed' }
    $orch = Start-Tracked 'orchestrator' $orchExe @() $OrchDir @{
        'ORDERS_DB_PASSWORD'     = $DevEnv['ORDERS_DB_PASSWORD']
        'ORDERS_DB_PORT'         = $DevEnv['POSTGRES_HOST_PORT']
        'ORCHESTRATOR_HTTP_ADDR' = '127.0.0.1:8080'
        'JWT_PUBLIC_KEY_PATH'    = (Join-Path $Root 'keys\public.pem')
        'RELAY_ENABLED'          = 'true'
        # The Week 2 slice ends at OrderCreated; payments (Task 20) are not part of it.
        'PAYMENT_INITIATOR_ENABLED' = 'false'
        'PAYMENT_CALLBACK_SECRET'   = $DevEnv['PAYMENT_CALLBACK_SECRET']
    }
    $err = Wait-Http "$OrchUrl/readyz" $orch 60
    if ($err) { Show-LogTail 'orchestrator'; Fail-Now '2. orchestrator ready' $err }
    Check '2. orchestrator ready (GET /readyz)' $true ''

    # --- 3. Gateway ---------------------------------------------------------
    Step '3. api-identity gateway (build, migrate + seed, run)'
    Push-Location $GwDir
    try {
        if (-not (Test-Path (Join-Path $GwDir 'node_modules\.package-lock.json'))) {
            & npm ci --no-audit --no-fund --loglevel=error
            if ($LASTEXITCODE -ne 0) { Fail-Now '3. gateway deps' 'npm ci failed' }
        }
        & npm run --silent build
        if ($LASTEXITCODE -ne 0) { Fail-Now '3. gateway build' 'tsc failed' }
    } finally { Pop-Location }
    $gwEnv = @{
        'IDENTITY_DB_PASSWORD'  = $DevEnv['IDENTITY_DB_PASSWORD']
        'IDENTITY_DB_PORT'      = $DevEnv['POSTGRES_HOST_PORT']
        'JWT_PRIVATE_KEY_PATH'  = (Join-Path $Root 'keys\private.pem')
        'REDIS_PASSWORD'        = $DevEnv['REDIS_PASSWORD']
        'GATEWAY_HTTP_HOST'     = '127.0.0.1'
        'GATEWAY_HTTP_PORT'     = '3000'
        'ORCHESTRATOR_BASE_URL' = $OrchUrl
    }
    foreach ($n in @('ALICE', 'BOB', 'SAM', 'OLGA')) { $gwEnv["IDENTITY_SEED_PASSWORD_$n"] = $DevEnv["IDENTITY_SEED_PASSWORD_$n"] }
    $seed = Start-Tracked 'gateway-seed' 'node' @('dist/users/seed.cli.js') $GwDir $gwEnv
    $seed.WaitForExit()
    if ($seed.ExitCode -ne 0) { Show-LogTail 'gateway-seed'; Fail-Now '3. gateway migrate + seed' "exit $($seed.ExitCode)" }
    $gw = Start-Tracked 'gateway' 'node' @('dist/main.js') $GwDir $gwEnv
    $err = Wait-Http "$GwUrl/orders/00000000-0000-4000-8000-000000000000" $gw 60
    if ($err) { Show-LogTail 'gateway'; Fail-Now '3. gateway ready' $err }
    Check '3. gateway ready' $true ''

    # --- 4. Login through the gateway ----------------------------------------
    Step '4. Login as customer alice through the gateway'
    $loginBody = (@{ username = 'alice'; password = $DevEnv['IDENTITY_SEED_PASSWORD_ALICE'] } | ConvertTo-Json -Compress)
    $r = Invoke-Api 'POST' "$GwUrl/auth/login" '' @{} $loginBody
    $token = ''
    try { $token = ($r.Body | ConvertFrom-Json).accessToken } catch {}
    Check '4. POST /auth/login -> 200 + Bearer token' ($r.Status -eq 200 -and $token) "$($r.Status) $($r.Body)"
    if (-not $token) { throw 'stop: no token' }

    # --- 5. Create the order, read it back ------------------------------------
    Step '5. Create an order and read it back'
    $body = '{"items":[{"sku":"SKU-KEYBOARD-01","quantity":2,"unitPriceMinor":125000},{"sku":"SKU-MOUSE-02","quantity":1,"unitPriceMinor":45000}],"currency":"EGP"}'
    $created = Invoke-Api 'POST' "$GwUrl/orders" $token @{ 'Idempotency-Key' = 'slice-' + [guid]::NewGuid().ToString('N') } $body
    $correlationId = $created.Headers['X-Correlation-Id']
    try { $orderId = ($created.Body | ConvertFrom-Json).orderId } catch {}
    Check '5a. POST /orders -> 201' ($created.Status -eq 201 -and $orderId) "$($created.Status) $($created.Body)"
    Write-Host "    orderId=$orderId  X-Correlation-Id=$correlationId"
    $read = Invoke-Api 'GET' "$GwUrl/orders/$orderId" $token
    $status = ''
    try { $status = ($read.Body | ConvertFrom-Json).status } catch {}
    Check '5b. GET /orders/{id} -> 200, status PENDING' ($read.Status -eq 200 -and $status -eq 'PENDING') "$($read.Status) $($read.Body)"
    Write-Host "    $($read.Body)"

    # --- 6. OrderCreated on Kafka ---------------------------------------------
    Step '6. OrderCreated on orderflow.orders.v1'
    $line = $null
    for ($attempt = 1; $attempt -le 4 -and -not $line; $attempt++) {
        $out = & docker compose @ComposeFiles exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh `
            --bootstrap-server kafka:19092 --topic orderflow.orders.v1 --from-beginning `
            --property print.key=true --property 'key.separator=|' --timeout-ms 8000 2>$null
        $line = $out | Where-Object { $_ -like "$orderId|*" } | Select-Object -First 1
    }
    Check '6a. event found on orderflow.orders.v1' ([bool]$line) 'not found (relay not running?)'
    if ($line) {
        $sep = $line.IndexOf('|')
        $key = $line.Substring(0, $sep)
        $value = $line.Substring($sep + 1)
        Write-Host "    key:   $key"
        Write-Host "    value: $value"
        Check '6b. Kafka key = orderId' ($key -eq $orderId) "key=$key"
        $ev = $value | ConvertFrom-Json
        $ok = $ev.type -eq 'OrderCreated' -and $ev.version -eq 1 -and $ev.producer -eq 'order-orchestrator' -and $ev.orderId -eq $orderId
        Check '6c. envelope: OrderCreated v1 from order-orchestrator for this order' $ok $value
        $ok = $ev.correlationId -eq $correlationId -and $ev.causationId -eq $correlationId
        Check '6d. correlationId = causationId = the gateway X-Correlation-Id' $ok "corr=$($ev.correlationId) cause=$($ev.causationId) gateway=$correlationId"
        $tmp = Join-Path $Work 'order-created.json'
        [System.IO.File]::WriteAllText($tmp, $value, (New-Object System.Text.UTF8Encoding($false)))
        $v = & node (Join-Path $PSScriptRoot 'validate-contracts.mjs') --event $tmp
        $vExit = $LASTEXITCODE
        $v | ForEach-Object { Write-Host "    $_" }
        Check '6e. envelope validates against contracts/ (validate-contracts.mjs --event)' ($vExit -eq 0) 'schema validation failed'
    }

    # The same correlationId reached the orchestrator's log line for this order.
    $orchLog = Join-Path $Work 'orchestrator.out.log'
    $hit = Select-String -Path $orchLog -Pattern $correlationId -SimpleMatch -ErrorAction SilentlyContinue | Select-Object -First 1
    Check '6f. orchestrator log line carries the same correlationId' ([bool]$hit) 'not found in orchestrator log'

    # --- 7. Inventory, standalone through its tests ----------------------------
    if ($SkipInventoryTests) {
        Write-Host '==> 7. inventory tests skipped (-SkipInventoryTests)' -ForegroundColor Yellow
    } else {
        Step '7. Inventory standalone: .\scripts\dev.ps1 test-inventory (reservation, handlers, outbox envelopes)'
        $invLog = Join-Path $Work 'inventory-tests.log'
        & powershell.exe -NoProfile -ExecutionPolicy Bypass -File $DevPs1 test-inventory *> $invLog
        $invExit = $LASTEXITCODE
        Select-String -Path $invLog -Pattern 'Tests run: \d+, Failures: \d+, Errors: \d+, Skipped: \d+$', 'BUILD (SUCCESS|FAILURE)' |
            ForEach-Object { Write-Host "    $($_.Line.Trim())" }
        Check '7. inventory test suite passes' ($invExit -eq 0) "see $invLog"
    }
}
catch {
    if ("$_" -notlike 'stop:*') { Check 'unexpected error' $false "$_" }
}
finally {
    # --- Cleanup: only what this script started --------------------------------
    Step 'Cleanup'
    foreach ($p in $script:Started) {
        if (-not $p.HasExited) {
            Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
            $p.WaitForExit(10000) | Out-Null
        }
    }
    Start-Sleep -Milliseconds 500
    $free = -not (Test-PortInUse 8080) -and -not (Test-PortInUse 3000)
    $alive = @($script:Started | Where-Object { -not $_.HasExited }).Count
    Check 'cleanup: started processes stopped, ports 8080 and 3000 free' ($free -and $alive -eq 0) "alive=$alive"
    if ($script:PlatformStarted -and -not $KeepPlatform) {
        Write-Host '    stopping the containers this demo started (data volumes kept)'
        & docker compose @ComposeFiles stop 2>$null | Out-Null
    } else {
        Write-Host '    platform left running (it was already up, or -KeepPlatform)'
    }
    Pop-Location
}

Write-Host ''
Write-Host "Logs: $Work"
if ($script:Failures -eq 0) {
    Write-Host "RESULT: PASS (order $orderId)" -ForegroundColor Green
    exit 0
}
Write-Host "RESULT: FAIL ($script:Failures failed)" -ForegroundColor Red
exit 1
