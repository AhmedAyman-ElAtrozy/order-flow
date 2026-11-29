<#
.SYNOPSIS
  Outbox demo: create an order through the API, then read its OrderCreated
  event back from Kafka with the console consumer and validate it.

.DESCRIPTION
  Needs the platform (.\scripts\dev.ps1 up) and a running Orchestrator with
  the relay enabled, in another terminal:
    .\scripts\dev.ps1 run-orchestrator
  Then:
    .\scripts\demo-outbox.ps1

  Steps (PASS/FAIL each, exit 1 on any FAIL):
    1. POST /orders as alice                      -> 201, orderId
    2. kafka-console-consumer finds the event     -> key = orderId
    3. envelope: type OrderCreated, version 1, producer order-orchestrator,
       causationId = correlationId (HTTP-caused)
    4. scripts/validate-contracts.mjs --event     -> PASS against contracts/
  Windows PowerShell 5.1 compatible, ASCII only.
#>
[CmdletBinding()]
param([string]$BaseUrl = 'http://127.0.0.1:8080')

$ErrorActionPreference = 'Continue'   # native stderr (docker, node) must not throw in PS 5.1
$Root = Resolve-Path (Join-Path $PSScriptRoot '..')
$script:Failures = 0

function Check([string]$name, [bool]$ok, [string]$detail) {
    if ($ok) { Write-Host "[PASS] $name" -ForegroundColor Green }
    else { Write-Host "[FAIL] $name :: $detail" -ForegroundColor Red; $script:Failures++ }
}

$token = (& node (Join-Path $PSScriptRoot 'dev-token.mjs') --user alice)
if ($LASTEXITCODE -ne 0 -or -not $token) { Write-Host 'dev-token.mjs failed' -ForegroundColor Red; exit 1 }
$token = $token.Trim()

# 1. Create the order.
$correlation = [guid]::NewGuid().ToString()
$body = '{"items":[{"sku":"SKU-KEYBOARD-01","quantity":1,"unitPriceMinor":125000}],"currency":"EGP"}'
$headers = @{
    'Authorization'    = "Bearer $token"
    'Idempotency-Key'  = 'outbox-demo-' + [guid]::NewGuid().ToString('N')
    'X-Correlation-Id' = $correlation
}
try {
    $resp = Invoke-WebRequest -Uri "$BaseUrl/orders" -Method POST -Headers $headers -Body $body `
        -ContentType 'application/json' -UseBasicParsing -ErrorAction Stop
    $orderId = ($resp.Content | ConvertFrom-Json).orderId
    Check '1. POST /orders -> 201' ([int]$resp.StatusCode -eq 201 -and $orderId) "$($resp.StatusCode)"
} catch {
    Write-Host "[FAIL] 1. POST /orders :: $($_.Exception.Message) (is .\scripts\dev.ps1 run-orchestrator running?)" -ForegroundColor Red
    exit 1
}
Write-Host "    orderId=$orderId correlationId=$correlation"

# 2. Read it back from Kafka. The relay polls every 250ms; allow a few tries.
Push-Location $Root
$line = $null
try {
    for ($attempt = 1; $attempt -le 4 -and -not $line; $attempt++) {
        Write-Host "==> kafka-console-consumer (attempt $attempt)" -ForegroundColor Cyan
        $out = & docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh `
            --bootstrap-server kafka:19092 --topic orderflow.orders.v1 --from-beginning `
            --property print.key=true --property 'key.separator=|' --timeout-ms 8000 2>$null
        $line = $out | Where-Object { $_ -like "$orderId|*" } | Select-Object -First 1
    }
}
finally { Pop-Location }
Check '2. event on orderflow.orders.v1 with key = orderId' ([bool]$line) 'not found (is the relay enabled?)'
if (-not $line) { exit 1 }

$sep = $line.IndexOf('|')
$key = $line.Substring(0, $sep)
$value = $line.Substring($sep + 1)
Write-Host "    key:   $key"
Write-Host "    value: $value"

# 3. Envelope fields.
$env = $value | ConvertFrom-Json
$ok = $key -eq $orderId -and $env.orderId -eq $orderId -and $env.type -eq 'OrderCreated' -and $env.version -eq 1 `
    -and $env.producer -eq 'order-orchestrator' -and $env.correlationId -eq $correlation -and $env.causationId -eq $correlation
Check '3. envelope fields (type, version, producer, correlation = causation)' $ok $value

# 4. Contract validation with the same validator as dev.ps1 contracts.
$tmp = Join-Path ([System.IO.Path]::GetTempPath()) ("orderflow-event-" + $orderId + ".json")
[System.IO.File]::WriteAllText($tmp, $value, (New-Object System.Text.UTF8Encoding($false)))
$v = & node (Join-Path $PSScriptRoot 'validate-contracts.mjs') --event $tmp
$vExit = $LASTEXITCODE
Remove-Item $tmp -ErrorAction SilentlyContinue
$v | ForEach-Object { Write-Host "    $_" }
Check '4. validate-contracts.mjs --event' ($vExit -eq 0) 'schema validation failed'

Write-Host ''
if ($script:Failures -eq 0) { Write-Host 'RESULT: PASS' -ForegroundColor Green; exit 0 }
Write-Host "RESULT: FAIL ($script:Failures failed)" -ForegroundColor Red
exit 1
