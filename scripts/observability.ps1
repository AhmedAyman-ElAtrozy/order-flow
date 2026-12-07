<#
.SYNOPSIS
  Task 27: live observability test across the four services.
    - every listed metric exists on its INTERNAL listener and moves when its event happens
      (orders, a DLQ, duplicate/forged/stale callbacks, a stuck UNKNOWN, an exhausted reconcile
      budget, a stopped relay, Kafka down, Redis down, a DEAD and an undelivered callback);
    - no label value is an id and the series count stays bounded;
    - /metrics is not reachable through the public gateway port;
    - one order traced across all four services' logs, key steps in time order
      (scripts\trace-order.ps1);
    - log hygiene: no secret, token, signature or injected line in any log of the run;
    - promtool check metrics on every scrape (prom/prometheus image) when memory allows.

.DESCRIPTION
    .\scripts\dev.ps1 observability        # or: .\scripts\observability.ps1 [-SkipBuild] [-NoPromtool]

  Starts and stops the services itself (PID files). Settings that make slow events fast
  (all are documented env vars): reconciler checks after 2 s with a budget of 2 per hour, an
  attempt is "stuck" after 3 s UNKNOWN, PENDING orders expire after 6 s, the adapter's
  callback alert after 3 tries, the gateway's login bucket 5 deep.
  Raw output: docs\observability\raw\ (summary.json, the final scrapes, log scan, promtool).
  Windows PowerShell 5.1, ASCII only. Never pipe this script; redirect it to a file.
#>
[CmdletBinding()]
param([switch]$SkipBuild, [switch]$NoPromtool, [int]$MinFreeMB = 2500)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib\services.ps1')
$Out = Join-Path $script:RunDir 'obs'
$Raw = Join-Path $script:Root 'docs\observability\raw'
if (Test-Path $Out) { Remove-Item -Recurse -Force $Out }
New-Item -ItemType Directory -Force -Path $Out, $Raw | Out-Null
$failed = 0

function FreeMB { [int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1024) }
function Phase([string]$p) {
    Write-Host "==> observability phase $p" -ForegroundColor Cyan
    & node (Join-Path $PSScriptRoot 'observability\obs.mjs') --phase $p --out $Out
    if ($LASTEXITCODE -ne 0) { $script:failed++; Write-Host "    phase ${p}: exit $LASTEXITCODE" -ForegroundColor Red }
}
function Compose([string[]]$a) {
    $ErrorActionPreference = 'Continue'
    Push-Location $script:Root
    try { & docker compose @script:ComposeFiles @a 2>$null | Out-Null } finally { Pop-Location }
}

# PAYMENT_PENDING_CHECK_AFTER (10s) is longer than PAYMENT_DELAYED_OUTCOME_MS (6s): the delayed
# callbacks of the traffic phase must arrive first (applied); the PENDING check is exercised
# in the dead-callback phase, where the callback is refused.
$OrchEnv = @{
    'PAYMENT_INITIATOR_ENABLED' = 'true'; 'PAYMENT_UNKNOWN_CHECK_AFTER' = '2s'; 'PAYMENT_RECONCILE_MAX_PER_HOUR' = '2'
    'PAYMENT_RECONCILE_MAX_BACKOFF' = '4s'; 'METRICS_STUCK_UNKNOWN_AFTER' = '3s'; 'PAYMENT_PENDING_CHECK_AFTER' = '10s'
    'ORDER_EXPIRY_AFTER' = '6s'; 'ORDER_EXPIRY_INTERVAL' = '1s'
}
$PayEnv = @{ 'PAYMENT_CALLBACK_RETRY_BASE_MS' = '200'; 'PAYMENT_CALLBACK_MAX_BACKOFF_MS' = '1000'; 'PAYMENT_CALLBACK_ALERT_AFTER_TRIES' = '3'; 'PAYMENT_DELAYED_OUTCOME_MS' = '6000' }
$GwEnv = @{ 'RATE_LIMIT_LOGIN_CAPACITY' = '5'; 'RATE_LIMIT_LOGIN_REFILL_PER_SEC' = '0.2'; 'RATE_LIMIT_KEY_PREFIX' = ('rl-obs-' + [guid]::NewGuid().ToString('N').Substring(0, 8)) }
# promtool check metrics reads stdin. Windows PowerShell 5.1 re-encodes text piped to a native
# program and appends a line ending, which promtool rejected as "invalid metric name" one line
# past the end of every scrape (Task 27 follow-up). So the file is mounted read-only and
# redirected INSIDE the container: promtool sees the exact bytes that were scraped.
function Invoke-PromtoolMetrics([string]$file) {
    $ErrorActionPreference = 'Continue'
    $full = (Resolve-Path $file).Path
    $env:MSYS_NO_PATHCONV = '1'
    $res = & docker run --rm -v "${full}:/m.txt:ro" --entrypoint sh prom/prometheus:v3.5.0 -c 'promtool check metrics < /m.txt' 2>&1
    return [pscustomobject]@{ ExitCode = $LASTEXITCODE; Output = (($res | ForEach-Object { "$_" }) -join "`n").Trim() }
}

function With([hashtable]$a, [hashtable]$b) { $c = @{}; foreach ($k in $a.Keys) { $c[$k] = $a[$k] }; foreach ($k in $b.Keys) { $c[$k] = $b[$k] }; return $c }

$free = FreeMB
if ($free -lt $MinFreeMB) { Write-Host "STOP: free memory $free MB is under the $MinFreeMB MB floor" -ForegroundColor Red; exit 3 }
Write-Host "==> observability: free memory $free MB" -ForegroundColor Cyan
$all = @('gateway', 'orchestrator', 'inventory', 'payment')
foreach ($n in $all) { Kill-Svc $n }
if (-not $SkipBuild) { Build-Services }
$script:LogArchiveDir = Join-Path $script:LogDir ('obs-' + (Get-Date).ToString('yyyyMMdd-HHmmss'))
$traceId = $null
try {
    Start-Svc 'inventory' | Out-Null
    Start-Svc 'payment' $PayEnv | Out-Null
    Start-Svc 'orchestrator' $OrchEnv | Out-Null
    Start-Svc 'gateway' $GwEnv | Out-Null
    Wait-ConsumersAssigned @('inventory-orders', 'orchestrator-inventory') | Out-Null
    Phase 'traffic'
    # trace NOW, before any restart replaces a log file
    $traceId = (Get-Content (Join-Path $Out 'state.json') -Raw | ConvertFrom-Json).trace.id
    & (Join-Path $PSScriptRoot 'trace-order.ps1') $traceId -Json | Set-Content -Encoding ascii (Join-Path $Out 'trace.jsonl')
    & (Join-Path $PSScriptRoot 'trace-order.ps1') $traceId | Out-Null

    Kill-Svc 'inventory'
    Phase 'inventory-down'
    Start-Svc 'inventory' @{ 'INVENTORY_RELAY_ENABLED' = 'false' } | Out-Null
    Wait-ConsumersAssigned @('inventory-orders') | Out-Null
    Phase 'relay-stopped'

    Compose @('stop', 'kafka')
    Kill-Svc 'inventory'
    # a short send timeout so Inventory's relay fails (and counts it) within the outage
    Start-Svc 'inventory' @{ 'INVENTORY_RELAY_SEND_TIMEOUT_MS' = '10000' } | Out-Null
    Phase 'kafka-down'
    Compose @('start', 'kafka')
    Wait-ConsumersAssigned @('inventory-orders', 'orchestrator-inventory') | Out-Null

    Kill-Svc 'payment'
    Phase 'adapter-down'
    Start-Svc 'payment' $PayEnv | Out-Null
    Phase 'adapter-back'

    Compose @('stop', 'redis')
    Phase 'redis-down'
    Compose @('start', 'redis')

    Kill-Svc 'orchestrator'
    Start-Svc 'orchestrator' (With $OrchEnv @{ 'PAYMENT_CALLBACK_SECRET' = 'obs-wrong-callback-secret-0123456789-abcdef' }) | Out-Null
    Wait-ConsumersAssigned @('orchestrator-inventory') | Out-Null
    Phase 'dead-callback'
    Kill-Svc 'orchestrator'
    Start-Svc 'orchestrator' (With $OrchEnv @{ 'PAYMENT_SERVICE_TOKEN' = 'obs-wrong-service-token-0123456789' }) | Out-Null
    Wait-ConsumersAssigned @('orchestrator-inventory') | Out-Null
    Phase 'rejected'
    Kill-Svc 'orchestrator'
    Start-Svc 'orchestrator' $OrchEnv | Out-Null
    Wait-ConsumersAssigned @('orchestrator-inventory') | Out-Null
    Phase 'undelivered'
    Kill-Svc 'orchestrator'        # the callback falls due while nobody listens
    # the callback falls due ~6 s after the order and the dispatcher polls; 20 s down leaves room for
    # PAYMENT_CALLBACK_ALERT_AFTER_TRIES (3) refused tries
    Start-Sleep -Seconds 20
    Start-Svc 'orchestrator' $OrchEnv | Out-Null
    Wait-ConsumersAssigned @('orchestrator-inventory') | Out-Null
    Phase 'final'
    Phase 'trace'
} finally {
    Compose @('start', 'kafka', 'redis')
    foreach ($n in $all) { Save-SvcLogs $n; Kill-Svc $n }
}

# log hygiene over every log of the run (current files + the copies made at each restart)
$current = Join-Path $Out 'logs-final'
New-Item -ItemType Directory -Force -Path $current | Out-Null
foreach ($n in $all) { foreach ($s in @('log', 'err.log')) { $f = Svc-Log $n $s; if (Test-Path $f) { Copy-Item $f (Join-Path $current "$n.$s") -Force } } }
& node (Join-Path $PSScriptRoot 'security\scan-logs.mjs') --dir $current --dir $script:LogArchiveDir --out (Join-Path $Raw 'scan-logs.json')
if ($LASTEXITCODE -ne 0) { $failed++ }

# promtool check metrics on the final scrapes
$promtool = [ordered]@{}
# Guard for the feeding path itself: a known-good exposition must pass with exit 0 and no output.
$fixture = Join-Path $Out 'promtool-fixture.txt'
[System.IO.File]::WriteAllText($fixture, "# HELP fixture_requests_total Requests.`n# TYPE fixture_requests_total counter`nfixture_requests_total{route=""/x""} 3`n")
if (-not $NoPromtool -and (FreeMB) -ge $MinFreeMB) {
    $fx = Invoke-PromtoolMetrics $fixture
    $promtool['fixture'] = [ordered]@{ exitCode = $fx.ExitCode; output = $fx.Output }
    if ($fx.ExitCode -ne 0 -or $fx.Output) { Write-Host "promtool feeding path broken on a known-good fixture: exit $($fx.ExitCode) $($fx.Output)" -ForegroundColor Red; $failed++ }
}
foreach ($svc in @('gateway', 'orchestrator', 'inventory', 'adapter')) {
    $f = Join-Path $Out "scrape-s6-$svc.txt"
    if (-not (Test-Path $f)) { $promtool[$svc] = 'no scrape'; continue }
    Copy-Item $f (Join-Path $Raw "scrape-final-$svc.txt") -Force
    if ($NoPromtool) { $promtool[$svc] = 'not run: -NoPromtool'; continue }
    $freeNow = FreeMB
    if ($freeNow -lt $MinFreeMB) { $promtool[$svc] = "not run: free memory $freeNow MB"; continue }
    $r = Invoke-PromtoolMetrics $f
    $code = $r.ExitCode
    # promtool exit codes: 0 = clean, 1 = the text does not parse, 3 = it parses but has lint
    # findings ("<metric> <problem>" per line). A parse error fails. A lint finding fails if it is
    # on one of OUR metrics; findings on metrics the client libraries define (prom-client's
    # nodejs_* defaults, Micrometer's jvm/process/system/tomcat meters) are listed, not hidden.
    $findings = @($r.Output -split "`n" | Where-Object { $_ -match '^\S+\s' } | ForEach-Object { $_.Trim() })
    $library = '^((gateway|payment_adapter)_nodejs_|process_|jvm_|system_|tomcat_)'
    $ours = @($findings | Where-Object { ($_ -split '\s')[0] -notmatch $library })
    $verdict = switch ($code) {
        0 { 'clean' }
        3 { if ($ours.Count -eq 0) { 'parses; lint findings on library metrics only' } else { 'FAIL: lint findings on our metrics' } }
        default { 'FAIL: does not parse' }
    }
    $promtool[$svc] = [ordered]@{ exitCode = $code; verdict = $verdict; libraryFindings = @($findings | Where-Object { ($_ -split '\s')[0] -match $library }); ourFindings = $ours; output = $r.Output }
    Write-Host ("promtool check metrics {0}: exit {1}, {2}" -f $svc, $code, $verdict)
    if ($verdict -like 'FAIL*') { $failed++ }
}
[System.IO.File]::WriteAllText((Join-Path $Raw 'promtool.json'), ($promtool | ConvertTo-Json -Depth 4))
Copy-Item (Join-Path $Out 'summary.json') (Join-Path $Raw 'summary.json') -Force -ErrorAction SilentlyContinue

& node (Join-Path $PSScriptRoot 'observability\report.mjs')
if ($LASTEXITCODE -ne 0) { $failed++ }
if ($failed -gt 0) { Write-Host "OBSERVABILITY: FAIL ($failed)" -ForegroundColor Red; exit 1 }
Write-Host 'OBSERVABILITY: PASS' -ForegroundColor Green
exit 0
