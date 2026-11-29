<#
.SYNOPSIS
  OrderFlow dev entry point (replaces a Makefile on Windows).

.EXAMPLE
  .\scripts\dev.ps1 up              # start platform (dev ports on 127.0.0.1), wait healthy, create topics
  .\scripts\dev.ps1 verify          # run platform checks (PASS/FAIL)
  .\scripts\dev.ps1 logs kafka      # follow logs (all services if omitted)
  .\scripts\dev.ps1 down            # stop, KEEP data
  .\scripts\dev.ps1 reset           # stop, DELETE volumes (asks first; -Force skips), start again
  .\scripts\dev.ps1 contracts       # validate contracts/samples against contracts/schemas
  .\scripts\dev.ps1 test            # orchestrator: gofmt check, go vet, go test
  .\scripts\dev.ps1 run-orchestrator  # run the orchestrator on 127.0.0.1:8080 (then: .\scripts\demo-orders.ps1)

  If script execution is blocked:
  powershell -ExecutionPolicy Bypass -File .\scripts\dev.ps1 up
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('up', 'down', 'logs', 'reset', 'verify', 'contracts', 'test', 'run-orchestrator')]
    [string]$Command,

    [Parameter(Position = 1)]
    [string]$Service,

    [switch]$Force
)

$ErrorActionPreference = 'Continue'   # native stderr must not throw in PS 5.1
$Root = Resolve-Path (Join-Path $PSScriptRoot '..')
# The dev override publishes Kafka/Postgres/Redis on 127.0.0.1 only. A plain
# "docker compose up" (base file alone) publishes nothing (rule 17).
$ComposeFiles = @('-f', 'docker-compose.yml', '-f', 'docker-compose.dev.yml')

function Step([string]$msg) { Write-Host "==> $msg" -ForegroundColor Cyan }

function Ensure-Env {
    if (-not (Test-Path (Join-Path $Root '.env'))) {
        Copy-Item (Join-Path $Root '.env.example') (Join-Path $Root '.env')
        Write-Host '    created .env from .env.example (dev defaults)' -ForegroundColor Yellow
    }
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
    & docker compose @ComposeFiles up -d --quiet-pull --wait --wait-timeout 180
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

    # Integration tests connect to the dev Postgres as orders_svc and to Kafka
    # on 127.0.0.1:9092. A missing DB or broker fails the run instead of
    # skipping the tests.
    $saved = Set-OrchestratorEnv @{ 'ORDERFLOW_INTEGRATION' = 'require' }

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

# Set-OrchestratorEnv sets, for this process only, the env vars the
# Orchestrator needs from .env (the DB password and host port) plus $extra.
# It returns the previous values for Restore-Env, so a dot-sourced run does
# not leave the password in the caller's session.
function Set-OrchestratorEnv([hashtable]$extra) {
    Ensure-Env
    $dotenv = Read-DotEnv (Join-Path $Root '.env')
    $values = @{
        'ORDERS_DB_PASSWORD' = $dotenv['ORDERS_DB_PASSWORD']
        'ORDERS_DB_PORT'     = $dotenv['POSTGRES_HOST_PORT']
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
    }
}
finally {
    Pop-Location
}
