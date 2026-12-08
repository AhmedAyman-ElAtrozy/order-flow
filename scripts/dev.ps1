<#
.SYNOPSIS
  OrderFlow dev entry point (replaces a Makefile on Windows).

.EXAMPLE
  .\scripts\dev.ps1 init            # .env with random dev secrets + dev JWT keys (existing values kept; Task 32)
  .\scripts\dev.ps1 up             # start platform (dev ports on 127.0.0.1), wait healthy, create topics
  .\scripts\dev.ps1 verify          # run platform checks (PASS/FAIL)
  .\scripts\dev.ps1 logs kafka      # follow logs (all services if omitted)
  .\scripts\dev.ps1 down            # stop, KEEP data
  .\scripts\dev.ps1 reset           # stop, DELETE volumes (asks first; -Force skips), start again
  .\scripts\dev.ps1 contracts       # validate contracts/samples against contracts/schemas
  .\scripts\dev.ps1 test            # orchestrator: gofmt check, go vet, go test
  .\scripts\dev.ps1 run-orchestrator  # run the orchestrator on 127.0.0.1:8080 (payments go to run-payment-adapter on 8083)
  .\scripts\dev.ps1 test-gateway    # api-identity: eslint, tsc strict, jest (against the dev Postgres)
  .\scripts\dev.ps1 test-gateway -Interop   # also prove the running orchestrator accepts gateway tokens
  .\scripts\dev.ps1 run-gateway     # build, migrate + seed, run the gateway on 127.0.0.1:3000 (then: .\scripts\demo-gateway.ps1)
  .\scripts\dev.ps1 test-inventory  # inventory: ./mvnw verify on JDK 21 (against the dev Postgres)
  .\scripts\dev.ps1 run-inventory   # run inventory on 127.0.0.1:8081 (JDK 21): orders consumer + outbox relay
  .\scripts\dev.ps1 run-inventory -Profile test   # same, plus the test-only /test/stock seed endpoint (demos)
  .\scripts\dev.ps1 demo-saga       # end-to-end saga demo against the running services (see the script header)
  .\scripts\dev.ps1 demo-confirm-release   # cancel/release and confirm/commit stories, stock printed per step
  .\scripts\dev.ps1 test-payment-adapter   # payment-adapter: eslint, node --test (against the dev Postgres)
  .\scripts\dev.ps1 run-payment-adapter    # run the payment adapter on 127.0.0.1:8083 (test API off)
  .\scripts\dev.ps1 run-payment-adapter -TestApi   # same, with PUT /admin/scenarios/{orderId} (demos, e2e)
  .\scripts\dev.ps1 demo-payment           # payment happy and fail paths through the gateway (all four services running)
  .\scripts\dev.ps1 e2e                    # E1-E11 across the four services; starts and stops them itself (Task 24)
  .\scripts\dev.ps1 demo-e2e               # the Week 4 story in five scenarios (E1, E3, E5, E7, E8)
  .\scripts\dev.ps1 security               # Task 25: attacks A-F against the real services, then secret/log/dependency scans (G)
  .\scripts\dev.ps1 faults F1              # Task 26: one fault scenario (F1-F7) across the four services, with invariants
  .\scripts\dev.ps1 observability          # Task 27: metrics exist and move, trace one order, log hygiene, promtool

  If script execution is blocked:
  powershell -ExecutionPolicy Bypass -File .\scripts\dev.ps1 up
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('init', 'up', 'down', 'logs', 'reset', 'verify', 'contracts', 'test', 'run-orchestrator', 'test-gateway', 'run-gateway', 'test-inventory', 'run-inventory', 'demo-saga', 'demo-confirm-release', 'test-payment-adapter', 'run-payment-adapter', 'demo-payment', 'e2e', 'demo-e2e', 'security', 'faults', 'observability')]
    [string]$Command,

    [Parameter(Position = 1)]
    [string]$Service,

    [switch]$Force,

    [switch]$Interop,

    # run-payment-adapter only: enable the test API (scenario overrides per order).
    [switch]$TestApi,

    # run-inventory only: Spring profile(s), e.g. "test" for the /test/stock seed endpoint.
    [Alias('Profile')]
    [string]$SpringProfile
)

$ErrorActionPreference = 'Continue'   # native stderr must not throw in PS 5.1
$Root = Resolve-Path (Join-Path $PSScriptRoot '..')
# The dev override publishes Kafka/Postgres/Redis on 127.0.0.1 only. A plain
# "docker compose up" (base file alone) publishes nothing (rule 17).
$ComposeFiles = @('-f', 'docker-compose.yml', '-f', 'docker-compose.dev.yml')

function Step([string]$msg) { Write-Host "==> $msg" -ForegroundColor Cyan }

function Ensure-Env {
    # Task 32: .env.example holds names only; init-env.mjs writes a complete .env with random dev
    # secrets (existing values are kept, only missing names are added) and the dev key pair.
    # Out-Host: init-env's status lines go to the console. Left on the pipeline they became part of
    # the return value of every caller, and Read-DevEnv returned @(<line>, <hashtable>) (D-79).
    & node (Join-Path $PSScriptRoot 'init-env.mjs') | Out-Host
    if ($LASTEXITCODE -ne 0) { Write-Host 'init-env.mjs failed' -ForegroundColor Red; exit 1 }
}

function Ensure-Keys {
    if (Get-Command node -ErrorAction SilentlyContinue) {
        & node (Join-Path $PSScriptRoot 'gen-keys.mjs')
    } else {
        Write-Host '    node not found: skipping key generation (run: node scripts/gen-keys.mjs)' -ForegroundColor Yellow
    }
}

function Invoke-Up {
    Step 'Checking .env'
    Ensure-Env
    Step 'Ensuring dev RS256 keys in ./keys'
    Ensure-Keys
    Step 'Starting kafka, postgres, redis (waiting for healthchecks)'
    # Only the platform: the four services run on the host in dev (docker-compose.yml also defines
    # them as images, Task 32; `docker compose up -d --wait` without names starts the whole stack).
    & docker compose @ComposeFiles up -d --quiet-pull --wait --wait-timeout 180 postgres kafka redis
    if ($LASTEXITCODE -ne 0) {
        Write-Host 'compose up failed or a service is unhealthy. See: .\scripts\dev.ps1 logs' -ForegroundColor Red
        exit 1
    }
    Step 'Creating Kafka topics (idempotent)'
    & (Join-Path $PSScriptRoot 'create-topics.ps1')
    if ($LASTEXITCODE -ne 0) { exit 1 }
    & docker compose @ComposeFiles ps
    Step 'Platform is up. Next: .\scripts\dev.ps1 verify'
}

# Ensure-ValidatorDeps installs exactly what scripts/package-lock.json pins
# (ajv, ajv-formats). Used by 'contracts' and by 'test' (the Go tests run the
# same validator on events the Orchestrator really produced).
function Ensure-ValidatorDeps {
    if (-not (Get-Command node -ErrorAction SilentlyContinue)) {
        Write-Host 'node not found: install Node.js 20 or newer' -ForegroundColor Red
        exit 1
    }
    $scriptsDir = Join-Path $Root 'scripts'
    if (-not (Test-Path (Join-Path (Join-Path $scriptsDir 'node_modules') 'ajv'))) {
        Step 'Installing pinned validator dependencies (npm ci in scripts/)'
        Push-Location $scriptsDir
        try { & npm ci --no-audit --no-fund --loglevel=error } finally { Pop-Location }
        if ($LASTEXITCODE -ne 0) { Write-Host 'npm ci failed' -ForegroundColor Red; exit 1 }
    }
}

function Invoke-Contracts {
    Ensure-ValidatorDeps
    Step 'Validating contracts/samples against contracts/schemas'
    & node (Join-Path (Join-Path $Root 'scripts') 'validate-contracts.mjs')
    exit $LASTEXITCODE
}

function Invoke-Test {
    if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
        Write-Host 'go not found: install Go 1.26 or newer' -ForegroundColor Red
        exit 1
    }
    $orchestrator = Join-Path $Root 'services\order-orchestrator'
    Ensure-ValidatorDeps
    # The payment worker tests run the REAL payment adapter (node) as a child process.
    Ensure-PaymentDeps

    # Integration tests connect to the dev Postgres as orders_svc and to Kafka
    # on 127.0.0.1:9092. A missing DB or broker fails the run instead of
    # skipping the tests. PAYMENTS_DB_* are for the adapter child process.
    $dev = Read-DevEnv
    $saved = Set-OrchestratorEnv @{
        'ORDERFLOW_INTEGRATION' = 'require'
        'PAYMENTS_DB_PASSWORD'  = $dev['PAYMENTS_DB_PASSWORD']
        'PAYMENTS_DB_PORT'      = $dev['POSTGRES_HOST_PORT']
    }

    Push-Location $orchestrator
    try {
        Step 'gofmt check (services/order-orchestrator)'
        $unformatted = & gofmt -l .
        if ($LASTEXITCODE -ne 0) { Write-Host 'gofmt failed' -ForegroundColor Red; exit 1 }
        if ($unformatted) {
            Write-Host 'Not gofmt-formatted (run: gofmt -w .):' -ForegroundColor Red
            $unformatted | ForEach-Object { Write-Host "  $_" }
            exit 1
        }
        Write-Host '    OK'
        Step 'go vet ./...'
        & go vet ./...
        if ($LASTEXITCODE -ne 0) { exit 1 }
        Write-Host '    OK'
        Step 'go test ./... (no cache, integration tests against the dev Postgres and Kafka)'
        & go test -count=1 ./...
        exit $LASTEXITCODE
    }
    finally {
        Pop-Location
        Restore-Env $saved
    }
}

function Invoke-RunOrchestrator {
    if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
        Write-Host 'go not found: install Go 1.26 or newer' -ForegroundColor Red
        exit 1
    }
    Ensure-Keys
    # Loopback only: the dev instance must not be reachable from the LAN.
    $saved = Set-OrchestratorEnv @{
        'ORCHESTRATOR_HTTP_ADDR' = '127.0.0.1:8080'
        'JWT_PUBLIC_KEY_PATH'    = (Join-Path $Root 'keys\public.pem')
        # the adapter started by run-payment-adapter, and the callback route on this instance
        'PAYMENT_ADAPTER_URL'    = 'http://127.0.0.1:8083'
        'PAYMENT_CALLBACK_URL'   = 'http://127.0.0.1:8080/internal/payment-callbacks'
    }
    Push-Location (Join-Path $Root 'services\order-orchestrator')
    try {
        Step 'Running order-orchestrator on http://127.0.0.1:8080 (Ctrl+C stops it gracefully)'
        & go run ./cmd/orchestrator
        exit $LASTEXITCODE
    }
    finally {
        Pop-Location
        Restore-Env $saved
    }
}

# --- api-identity (gateway) ---------------------------------------------

$GatewayDir = Join-Path $Root 'services\api-identity'

function Assert-Node20 {
    if (-not (Get-Command node -ErrorAction SilentlyContinue)) {
        Write-Host 'node not found: install Node.js 20 or newer' -ForegroundColor Red
        exit 1
    }
    # PS 5.1 mangles quotes inside native arguments, so split in PowerShell.
    $major = [int](((& node -p 'process.versions.node') -split '\.')[0])
    if ($major -lt 20) { Write-Host "Node $major found: Node.js 20 or newer is required" -ForegroundColor Red; exit 1 }
}

# Ensure-GatewayDeps runs npm ci when node_modules is missing or older than
# the lockfile, so the installed tree is exactly what package-lock.json pins.
function Ensure-GatewayDeps {
    Assert-Node20
    $marker = Join-Path $GatewayDir 'node_modules\.package-lock.json'
    $lock = Join-Path $GatewayDir 'package-lock.json'
    if ((-not (Test-Path $marker)) -or ((Get-Item $lock).LastWriteTime -gt (Get-Item $marker).LastWriteTime)) {
        Step 'Installing pinned gateway dependencies (npm ci in services/api-identity)'
        Push-Location $GatewayDir
        try { & npm ci --no-audit --no-fund --loglevel=error } finally { Pop-Location }
        if ($LASTEXITCODE -ne 0) { Write-Host 'npm ci failed' -ForegroundColor Red; exit 1 }
    }
}

# Set-GatewayEnv sets, for this process only, what api-identity needs from
# .env: the identity_svc password, the Postgres host port, the key path and
# the seed passwords (falling back to .env.example for keys an older .env
# lacks). Returns the previous values for Restore-Env.
function Set-GatewayEnv([hashtable]$extra) {
    $dotenv = Read-DevEnv
    $values = @{
        'IDENTITY_DB_PASSWORD' = $dotenv['IDENTITY_DB_PASSWORD']
        'IDENTITY_DB_PORT'     = $dotenv['POSTGRES_HOST_PORT']
        'JWT_PRIVATE_KEY_PATH' = (Join-Path $Root 'keys\private.pem')
        'REDIS_PASSWORD'       = $dotenv['REDIS_PASSWORD']
    }
    foreach ($name in @('ALICE', 'BOB', 'SAM', 'OLGA')) {
        $k = "IDENTITY_SEED_PASSWORD_$name"
        $values[$k] = $dotenv[$k]
    }
    if ($extra) { foreach ($k in $extra.Keys) { $values[$k] = $extra[$k] } }
    $saved = @{}
    foreach ($k in $values.Keys) {
        $saved[$k] = [Environment]::GetEnvironmentVariable($k, 'Process')
        if ($values[$k]) { [Environment]::SetEnvironmentVariable($k, $values[$k], 'Process') }
    }
    return $saved
}

function Invoke-TestGateway {
    Ensure-Keys
    Ensure-GatewayDeps
    $extra = @{}
    if ($Interop) {
        # Requires .\scripts\dev.ps1 run-orchestrator in another terminal.
        $extra['ORCHESTRATOR_BASE_URL'] = 'http://127.0.0.1:8080'
        $extra['GATEWAY_INTEROP'] = 'require'
    }
    $saved = Set-GatewayEnv $extra
    Push-Location $GatewayDir
    try {
        Step 'eslint (services/api-identity)'
        & npm run --silent lint
        if ($LASTEXITCODE -ne 0) { exit 1 }
        Write-Host '    OK'
        Step 'tsc --noEmit (strict)'
        & npm run --silent typecheck
        if ($LASTEXITCODE -ne 0) { exit 1 }
        Write-Host '    OK'
        Step 'jest (integration tests against the dev Postgres as identity_svc)'
        & npx jest --runInBand
        exit $LASTEXITCODE
    }
    finally {
        Pop-Location
        Restore-Env $saved
    }
}

function Invoke-RunGateway {
    Ensure-Keys
    Ensure-GatewayDeps
    # Loopback only (the dev instance must not be reachable from the LAN),
    # talking to the orchestrator started by run-orchestrator.
    $saved = Set-GatewayEnv @{
        'GATEWAY_HTTP_HOST'     = '127.0.0.1'
        'GATEWAY_HTTP_PORT'     = '3000'
        'ORCHESTRATOR_BASE_URL' = 'http://127.0.0.1:8080'
    }
    Push-Location $GatewayDir
    try {
        Step 'Building api-identity (tsc)'
        & npm run --silent build
        if ($LASTEXITCODE -ne 0) { exit 1 }
        Step 'Migrating schema identity and seeding the synthetic users (as identity_svc)'
        & node dist/users/seed.cli.js
        if ($LASTEXITCODE -ne 0) { exit 1 }
        Step 'Running api-identity on http://127.0.0.1:3000 -> orchestrator http://127.0.0.1:8080 (Ctrl+C stops it)'
        & node dist/main.js
        exit $LASTEXITCODE
    }
    finally {
        Pop-Location
        Restore-Env $saved
    }
}

# --- inventory (Java 21 / Spring Boot) -------------------------------------

$InventoryDir = Join-Path $Root 'services\inventory'

# Find-Jdk21 returns a JDK 21 home: $env:INVENTORY_JAVA_HOME if set, else the
# newest jdk-21* under Eclipse Adoptium or Java in Program Files. The global
# JAVA_HOME is never changed; callers set it for their own process only.
function Find-Jdk21 {
    $candidates = @()
    if ($env:INVENTORY_JAVA_HOME) { $candidates += $env:INVENTORY_JAVA_HOME }
    foreach ($base in @('C:\Program Files\Eclipse Adoptium', 'C:\Program Files\Java')) {
        if (Test-Path $base) {
            $candidates += Get-ChildItem -Path $base -Directory -Filter 'jdk-21*' |
                Sort-Object Name -Descending | ForEach-Object { $_.FullName }
        }
    }
    foreach ($c in $candidates) {
        if (Test-Path (Join-Path $c 'bin\java.exe')) { return $c }
    }
    Write-Host 'JDK 21 not found under C:\Program Files\Eclipse Adoptium or C:\Program Files\Java.' -ForegroundColor Red
    Write-Host 'Install it (winget install EclipseAdoptium.Temurin.21.JDK) or set INVENTORY_JAVA_HOME.' -ForegroundColor Red
    exit 1
}

# Set-InventoryEnv: JAVA_HOME and PATH point at JDK 21 for this process only,
# plus the inventory_svc password and Postgres host port from .env.
function Set-InventoryEnv([hashtable]$extra) {
    $jdk = Find-Jdk21
    $dotenv = Read-DevEnv
    $values = @{
        'JAVA_HOME'             = $jdk
        'PATH'                  = (Join-Path $jdk 'bin') + ';' + $env:PATH
        'INVENTORY_DB_PASSWORD' = $dotenv['INVENTORY_DB_PASSWORD']
        'INVENTORY_DB_PORT'     = $dotenv['POSTGRES_HOST_PORT']
    }
    if ($extra) { foreach ($k in $extra.Keys) { $values[$k] = $extra[$k] } }
    $saved = @{}
    foreach ($k in $values.Keys) {
        $saved[$k] = [Environment]::GetEnvironmentVariable($k, 'Process')
        if ($values[$k]) { [Environment]::SetEnvironmentVariable($k, $values[$k], 'Process') }
    }
    Write-Host "    JAVA_HOME (this run only) = $jdk"
    return $saved
}

function Invoke-TestInventory {
    # The handler tests validate produced envelopes with scripts/validate-contracts.mjs.
    Ensure-ValidatorDeps
    $saved = Set-InventoryEnv @{}
    Push-Location $InventoryDir
    try {
        Step 'mvnw verify (services/inventory, JDK 21, integration tests against the dev Postgres as inventory_svc)'
        & .\mvnw.cmd -B -ntp verify
        exit $LASTEXITCODE
    }
    finally {
        Pop-Location
        Restore-Env $saved
    }
}

function Invoke-RunInventory {
    # Loopback only: the dev instance must not be reachable from the LAN.
    $vars = @{ 'INVENTORY_HTTP_ADDRESS' = '127.0.0.1'; 'INVENTORY_HTTP_PORT' = '8081' }
    if ($SpringProfile) { $vars['SPRING_PROFILES_ACTIVE'] = $SpringProfile }
    $saved = Set-InventoryEnv $vars
    Push-Location $InventoryDir
    try {
        Step "Running inventory on http://127.0.0.1:8081 (profile: $(if ($SpringProfile) { $SpringProfile } else { 'default' }); Ctrl+C stops it)"
        & .\mvnw.cmd -B -ntp spring-boot:run
        exit $LASTEXITCODE
    }
    finally {
        Pop-Location
        Restore-Env $saved
    }
}

# --- payment-adapter (Node.js) ---------------------------------------------

$PaymentDir = Join-Path $Root 'services\payment-adapter'

function Ensure-PaymentDeps {
    Assert-Node20
    $marker = Join-Path $PaymentDir 'node_modules\.package-lock.json'
    $lock = Join-Path $PaymentDir 'package-lock.json'
    if ((-not (Test-Path $marker)) -or ((Get-Item $lock).LastWriteTime -gt (Get-Item $marker).LastWriteTime)) {
        Step 'Installing pinned payment-adapter dependencies (npm ci in services/payment-adapter)'
        Push-Location $PaymentDir
        try { & npm ci --no-audit --no-fund --loglevel=error } finally { Pop-Location }
        if ($LASTEXITCODE -ne 0) { Write-Host 'npm ci failed' -ForegroundColor Red; exit 1 }
    }
}

# Set-PaymentEnv: the payments_svc password, the Postgres host port and the service
# token from .env (falling back to .env.example), for this process only.
function Set-PaymentEnv([hashtable]$extra) {
    $dotenv = Read-DevEnv
    $values = @{
        'PAYMENTS_DB_PASSWORD'  = $dotenv['PAYMENTS_DB_PASSWORD']
        'PAYMENTS_DB_PORT'      = $dotenv['POSTGRES_HOST_PORT']
        'PAYMENT_SERVICE_TOKEN' = $dotenv['PAYMENT_SERVICE_TOKEN']
        'PAYMENT_CALLBACK_SECRET' = $dotenv['PAYMENT_CALLBACK_SECRET']
    }
    if ($extra) { foreach ($k in $extra.Keys) { $values[$k] = $extra[$k] } }
    $saved = @{}
    foreach ($k in $values.Keys) {
        $saved[$k] = [Environment]::GetEnvironmentVariable($k, 'Process')
        if ($values[$k]) { [Environment]::SetEnvironmentVariable($k, $values[$k], 'Process') }
    }
    return $saved
}

function Invoke-TestPaymentAdapter {
    Ensure-PaymentDeps
    $saved = Set-PaymentEnv @{}
    Push-Location $PaymentDir
    try {
        Step 'eslint (services/payment-adapter)'
        & npm run --silent lint
        if ($LASTEXITCODE -ne 0) { exit 1 }
        Write-Host '    OK'
        Step 'node --test (integration tests against the dev Postgres as payments_svc, real HTTP)'
        & node --test --test-concurrency=1 'test/*.test.js'
        exit $LASTEXITCODE
    }
    finally {
        Pop-Location
        Restore-Env $saved
    }
}

function Invoke-RunPaymentAdapter {
    Ensure-PaymentDeps
    # Loopback only; 8083 because the Orchestrator holds 8080 on the host.
    $vars = @{ 'PAYMENT_HTTP_HOST' = '127.0.0.1'; 'PAYMENT_HTTP_PORT' = '8083'; 'PAYMENT_CALLBACK_ALLOWED_ORIGINS' = 'http://127.0.0.1:8080' }
    if ($TestApi) { $vars['PAYMENT_ENABLE_TEST_API'] = 'true' }
    $saved = Set-PaymentEnv $vars
    Push-Location $PaymentDir
    try {
        Step "Running payment-adapter on http://127.0.0.1:8083 (test API: $(if ($TestApi) { 'on' } else { 'off' }); Ctrl+C stops it)"
        & node src/main.js
        exit $LASTEXITCODE
    }
    finally {
        Pop-Location
        Restore-Env $saved
    }
}

# Read-DevEnv returns .env.example values overridden by .env values, so a
# key added to .env.example after .env was created still has its dev default.
function Read-DevEnv {
    Ensure-Env
    $values = Read-DotEnv (Join-Path $Root '.env.example')
    $local = Read-DotEnv (Join-Path $Root '.env')
    foreach ($k in $local.Keys) { $values[$k] = $local[$k] }
    return $values
}

# Set-OrchestratorEnv sets, for this process only, the env vars the
# Orchestrator needs from .env (the DB password and host port) plus $extra.
# It returns the previous values for Restore-Env, so a dot-sourced run does
# not leave the password in the caller's session.
function Set-OrchestratorEnv([hashtable]$extra) {
    Ensure-Env
    # .env, with .env.example as the fallback for keys an older .env lacks
    # (PAYMENT_SERVICE_TOKEN arrived in Task 19).
    $dotenv = Read-DevEnv
    $values = @{
        'ORDERS_DB_PASSWORD'    = $dotenv['ORDERS_DB_PASSWORD']
        'ORDERS_DB_PORT'        = $dotenv['POSTGRES_HOST_PORT']
        'PAYMENT_SERVICE_TOKEN' = $dotenv['PAYMENT_SERVICE_TOKEN']
        'PAYMENT_CALLBACK_SECRET' = $dotenv['PAYMENT_CALLBACK_SECRET']
    }
    foreach ($k in $extra.Keys) { $values[$k] = $extra[$k] }
    $saved = @{}
    foreach ($k in $values.Keys) {
        $saved[$k] = [Environment]::GetEnvironmentVariable($k, 'Process')
        if ($values[$k]) { [Environment]::SetEnvironmentVariable($k, $values[$k], 'Process') }
    }
    return $saved
}

function Restore-Env([hashtable]$saved) {
    foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k], 'Process') }
}

# Read-DotEnv parses KEY=VALUE lines (no quotes, no expansion) into a hashtable.
function Read-DotEnv([string]$path) {
    $values = @{}
    foreach ($line in Get-Content -LiteralPath $path) {
        if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$') {
            $values[$Matches[1]] = $Matches[2].Trim()
        }
    }
    return $values
}

Push-Location $Root
try {
    switch ($Command) {
        'init' { Ensure-Env }
        'up' { Invoke-Up }
        'down' {
            Step 'Stopping (data volumes kept)'
            & docker compose @ComposeFiles down
            exit $LASTEXITCODE
        }
        'logs' {
            $svcArgs = @()
            if ($Service) { $svcArgs = @($Service) }
            & docker compose @ComposeFiles logs -f --tail 200 @svcArgs
        }
        'reset' {
            if (-not $Force) {
                $answer = Read-Host 'This DELETES all local Postgres, Kafka and Redis data. Type "reset" to continue'
                if ($answer -ne 'reset') { Write-Host 'Aborted.'; exit 1 }
            }
            Step 'Removing containers and volumes'
            & docker compose @ComposeFiles down -v
            if ($LASTEXITCODE -ne 0) { exit 1 }
            Invoke-Up
        }
        'verify' {
            & (Join-Path $PSScriptRoot 'verify-platform.ps1')
            exit $LASTEXITCODE
        }
        'contracts' { Invoke-Contracts }
        'test' { Invoke-Test }
        'run-orchestrator' { Invoke-RunOrchestrator }
        'test-gateway' { Invoke-TestGateway }
        'run-gateway' { Invoke-RunGateway }
        'test-inventory' { Invoke-TestInventory }
        'run-inventory' { Invoke-RunInventory }
        'demo-saga' {
            & (Join-Path $PSScriptRoot 'demo-saga-inventory.ps1')
            exit $LASTEXITCODE
        }
        'e2e' {
            & (Join-Path $PSScriptRoot 'e2e.ps1')
            exit $LASTEXITCODE
        }
        'demo-e2e' {
            & (Join-Path $PSScriptRoot 'demo-e2e.ps1')
            exit $LASTEXITCODE
        }
        'observability' {
            & (Join-Path $PSScriptRoot 'observability.ps1')
            exit $LASTEXITCODE
        }
        'faults' {
            if (-not $Service) { Write-Host 'usage: .\scripts\dev.ps1 faults F1   (F1-F7)' -ForegroundColor Red; exit 2 }
            & (Join-Path $PSScriptRoot 'faults.ps1') -Scenario $Service
            exit $LASTEXITCODE
        }
        'security' {
            & (Join-Path $PSScriptRoot 'security.ps1')
            exit $LASTEXITCODE
        }
        'demo-payment' {
            & (Join-Path $PSScriptRoot 'demo-payment.ps1')
            exit $LASTEXITCODE
        }
        'test-payment-adapter' { Invoke-TestPaymentAdapter }
        'run-payment-adapter' { Invoke-RunPaymentAdapter }
        'demo-confirm-release' {
            & (Join-Path $PSScriptRoot 'demo-confirm-release.ps1')
            exit $LASTEXITCODE
        }
    }
}
finally {
    Pop-Location
}
