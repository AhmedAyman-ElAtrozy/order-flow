<#
  Shared helpers for Task 18 (dot-source it):  . (Join-Path $PSScriptRoot 'lib\services.ps1')

  Every service is started as ONE process whose PID IS the server (built
  artifacts: inventory jar, orchestrator exe, gateway dist/), with its PID in
  .run\<name>.pid and its output in .run\logs\<name>.log (Task 27, Svc-Log). Kills target exactly that
  PID, after checking the process name, so a recycled PID is never killed.
  Nothing here ever kills "all java" or "all node" (ADR-035).
  Windows PowerShell 5.1 compatible, ASCII only.
#>

$script:Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$script:RunDir = Join-Path $script:Root '.run'
$script:ComposeFiles = @('-f', 'docker-compose.yml', '-f', 'docker-compose.dev.yml')
$script:LogDir = Join-Path $script:RunDir 'logs'
New-Item -ItemType Directory -Force -Path $script:RunDir, $script:LogDir | Out-Null

# Svc-Log: where a service's stdout goes (Task 27): .run\logs\<name>.log. scripts\trace-order.ps1
# merges these files; scenario archives (.run\logs\<scenario>-run<N>\) are subfolders.
function Svc-Log([string]$name, [string]$suffix = 'log') { Join-Path $script:LogDir "$name.$suffix" }

function Read-DotEnvFile([string]$path) {
    $values = @{}
    if (-not (Test-Path $path)) { return $values }
    foreach ($line in Get-Content -LiteralPath $path) {
        if ($line -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$') { $values[$Matches[1]] = $Matches[2].Trim() }
    }
    return $values
}

function Get-DevEnv {
    $v = Read-DotEnvFile (Join-Path $script:Root '.env.example')
    $l = Read-DotEnvFile (Join-Path $script:Root '.env')
    foreach ($k in $l.Keys) { $v[$k] = $l[$k] }
    return $v
}

function Find-Jdk21 {
    foreach ($base in @('C:\Program Files\Eclipse Adoptium', 'C:\Program Files\Java')) {
        if (Test-Path $base) {
            $d = Get-ChildItem -Path $base -Directory -Filter 'jdk-21*' | Sort-Object Name -Descending | Select-Object -First 1
            if ($d -and (Test-Path (Join-Path $d.FullName 'bin\java.exe'))) { return $d.FullName }
        }
    }
    throw 'JDK 21 not found'
}

$script:Services = @{
    # Task 27: the actuator (health, metrics) is on Inventory's management port, 9103.
    'inventory'    = @{ Process = 'java'; Ready = 'http://127.0.0.1:9103/actuator/health' }
    'orchestrator' = @{ Process = 'orchestrator'; Ready = 'http://127.0.0.1:8080/readyz' }
    'gateway'      = @{ Process = 'node'; Ready = 'http://127.0.0.1:3000/orders/00000000-0000-4000-8000-000000000000' }
    # Task 20: the payment adapter. Any HTTP answer (401 without a token) means it is up.
    'payment'      = @{ Process = 'node'; Ready = 'http://127.0.0.1:8083/payments/00000000-0000-4000-8000-000000000000' }
    # Task 26 (F6): second instances on other ports, same database and consumer groups.
    'orchestrator2' = @{ Process = 'orchestrator'; Ready = 'http://127.0.0.1:8090/readyz' }
    'inventory2'    = @{ Process = 'java'; Ready = 'http://127.0.0.1:9113/actuator/health' }
}

function Pid-File([string]$name) { Join-Path $script:RunDir "$name.pid" }

# Get-SvcProcess returns the live process recorded in the PID file, or $null.
# The process name must match: a stale PID that Windows gave to another
# program is ignored, never killed.
function Get-SvcProcess([string]$name) {
    $f = Pid-File $name
    if (-not (Test-Path $f)) { return $null }
    $procId = [int](Get-Content $f -TotalCount 1)
    $p = Get-Process -Id $procId -ErrorAction SilentlyContinue
    if ($p -and $p.ProcessName -eq $script:Services[$name].Process) { return $p }
    return $null
}

function Build-Services {
    $jdk = Find-Jdk21
    Write-Host '==> build inventory jar (JDK 21)' -ForegroundColor Cyan
    $saved = $env:JAVA_HOME; $savedPath = $env:PATH
    $env:JAVA_HOME = $jdk; $env:PATH = (Join-Path $jdk 'bin') + ';' + $env:PATH
    Push-Location (Join-Path $script:Root 'services\inventory')
    try { & .\mvnw.cmd -B -ntp -q -DskipTests package } finally { Pop-Location; $env:JAVA_HOME = $saved; $env:PATH = $savedPath }
    if ($LASTEXITCODE -ne 0) { throw 'inventory build failed' }
    Write-Host '==> build orchestrator (-tags testhooks: the crash hook is compiled in, OFF unless its env var is set)' -ForegroundColor Cyan
    Push-Location (Join-Path $script:Root 'services\order-orchestrator')
    try { & go build -tags testhooks -o (Join-Path $script:RunDir 'orchestrator.exe') ./cmd/orchestrator } finally { Pop-Location }
    if ($LASTEXITCODE -ne 0) { throw 'orchestrator build failed' }
    Write-Host '==> payment adapter dependencies (npm ci; plain JavaScript, no build step)' -ForegroundColor Cyan
    Push-Location (Join-Path $script:Root 'services\payment-adapter')
    try {
        if (-not (Test-Path 'node_modules\.package-lock.json')) { & npm ci --no-audit --no-fund --loglevel=error }
    } finally { Pop-Location }
    if ($LASTEXITCODE -ne 0) { throw 'payment adapter npm ci failed' }
    Write-Host '==> build gateway' -ForegroundColor Cyan
    Push-Location (Join-Path $script:Root 'services\api-identity')
    try { & npm run --silent build } finally { Pop-Location }
    if ($LASTEXITCODE -ne 0) { throw 'gateway build failed' }
}

# Start-Svc starts one service with its env (+ $extraEnv, + Java -D $props)
# and waits until it answers. Env vars are set for the child only.
function Start-Svc([string]$name, [hashtable]$extraEnv = @{}, [string[]]$props = @(), [int]$readySeconds = 120, [switch]$NoWait) {
    # Refuse only after checking the PID file against a live process with the right name,
    # and say which PID it was. A stale PID file is removed, never acted on.
    $pf = Pid-File $name
    if (Test-Path $pf) {
        $live = Get-SvcProcess $name
        if ($live) { throw "$name is already running: $pf holds pid $($live.Id), a live $($live.ProcessName) process; refusing to start a second copy" }
        Write-Host "    $name PID file held pid $((Get-Content $pf -TotalCount 1)), not a live $($script:Services[$name].Process) process: stale, removed"
        Remove-Item $pf -ErrorAction SilentlyContinue
    }
    $dev = Get-DevEnv
    $envVars = @{}
    # orchestrator2 / inventory2 (Task 26, F6) are the same programs with the same env,
    # on another HTTP port (set after the switch).
    switch ($name -replace '2$', '') {
        'inventory' {
            $jdk = Find-Jdk21
            $file = Join-Path $jdk 'bin\java.exe'
            $jar = Get-ChildItem (Join-Path $script:Root 'services\inventory\target') -Filter 'inventory-*.jar' | Where-Object { $_.Name -notlike '*.original' } | Select-Object -First 1
            $args2 = @($props | ForEach-Object { "-D$_" }) + @('-jar', $jar.FullName)
            $dir = Join-Path $script:Root 'services\inventory'
            $envVars = @{
                'INVENTORY_DB_PASSWORD' = $dev['INVENTORY_DB_PASSWORD']; 'INVENTORY_DB_PORT' = $dev['POSTGRES_HOST_PORT']
                'INVENTORY_HTTP_ADDRESS' = '127.0.0.1'; 'INVENTORY_HTTP_PORT' = '8081'; 'SPRING_PROFILES_ACTIVE' = 'test'
            }
        }
        'orchestrator' {
            $file = Join-Path $script:RunDir 'orchestrator.exe'
            $args2 = @()
            $dir = Join-Path $script:Root 'services\order-orchestrator'
            $envVars = @{
                'ORDERS_DB_PASSWORD' = $dev['ORDERS_DB_PASSWORD']; 'ORDERS_DB_PORT' = $dev['POSTGRES_HOST_PORT']
                'ORCHESTRATOR_HTTP_ADDR' = '127.0.0.1:8080'; 'JWT_PUBLIC_KEY_PATH' = (Join-Path $script:Root 'keys\public.pem')
                # The Week 3 restart/replay scenarios (S1-S8) run without the payment adapter and
                # their invariants expect STOCK_RESERVED orders to stay put. Payments join the
                # process harness in Task 24 (scripts/e2e.ps1).
                # A caller that runs the adapter too (scripts/demo-*.ps1, Task 24) passes
                # PAYMENT_INITIATOR_ENABLED=true; the adapter is then 'payment' below.
                'PAYMENT_INITIATOR_ENABLED' = 'false'
                'PAYMENT_SERVICE_TOKEN' = $dev['PAYMENT_SERVICE_TOKEN']
                'PAYMENT_CALLBACK_SECRET' = $dev['PAYMENT_CALLBACK_SECRET']
                'PAYMENT_ADAPTER_URL' = 'http://127.0.0.1:8083'
                'PAYMENT_CALLBACK_URL' = 'http://127.0.0.1:8080/internal/payment-callbacks'
            }
        }
        'gateway' {
            $file = 'node'
            $args2 = @('dist/main.js')
            $dir = Join-Path $script:Root 'services\api-identity'
            $envVars = @{
                'IDENTITY_DB_PASSWORD' = $dev['IDENTITY_DB_PASSWORD']; 'IDENTITY_DB_PORT' = $dev['POSTGRES_HOST_PORT']
                'JWT_PRIVATE_KEY_PATH' = (Join-Path $script:Root 'keys\private.pem'); 'REDIS_PASSWORD' = $dev['REDIS_PASSWORD']
                'GATEWAY_HTTP_HOST' = '127.0.0.1'; 'GATEWAY_HTTP_PORT' = '3000'; 'ORCHESTRATOR_BASE_URL' = 'http://127.0.0.1:8080'
                # Scenario bursts (50 orders in seconds) must not hit the per-user rate limit.
                'RATE_LIMIT_USER_CAPACITY' = '100000'; 'RATE_LIMIT_USER_REFILL_PER_SEC' = '100000'
                'RATE_LIMIT_LOGIN_CAPACITY' = '100000'; 'RATE_LIMIT_LOGIN_REFILL_PER_SEC' = '100000'
            }
            foreach ($n in @('ALICE', 'BOB', 'SAM', 'OLGA')) { $envVars["IDENTITY_SEED_PASSWORD_$n"] = $dev["IDENTITY_SEED_PASSWORD_$n"] }
        }
        'payment' {
            $file = 'node'
            $args2 = @('src/main.js')
            $dir = Join-Path $script:Root 'services\payment-adapter'
            $envVars = @{
                'PAYMENTS_DB_PASSWORD' = $dev['PAYMENTS_DB_PASSWORD']; 'PAYMENTS_DB_PORT' = $dev['POSTGRES_HOST_PORT']
                'PAYMENT_SERVICE_TOKEN' = $dev['PAYMENT_SERVICE_TOKEN']
                'PAYMENT_CALLBACK_SECRET' = $dev['PAYMENT_CALLBACK_SECRET']
                'PAYMENT_HTTP_HOST' = '127.0.0.1'; 'PAYMENT_HTTP_PORT' = '8083'
                # the host-run Orchestrator's callback route (Task 25: callbackUrl origins are allowlisted)
                'PAYMENT_CALLBACK_ALLOWED_ORIGINS' = 'http://127.0.0.1:8080'
            }
        }
        default { throw "unknown service $name" }
    }
    if ($name -eq 'orchestrator2') { $envVars['ORCHESTRATOR_HTTP_ADDR'] = '127.0.0.1:8090'; $envVars['METRICS_PORT'] = '9112' }
    if ($name -eq 'inventory2') { $envVars['INVENTORY_HTTP_PORT'] = '8091'; $envVars['INVENTORY_METRICS_PORT'] = '9113' }
    foreach ($k in $extraEnv.Keys) { $envVars[$k] = $extraEnv[$k] }

    $saved = @{}
    foreach ($k in $envVars.Keys) {
        $saved[$k] = [Environment]::GetEnvironmentVariable($k, 'Process')
        [Environment]::SetEnvironmentVariable($k, $envVars[$k], 'Process')
    }
    try {
        if ($name -eq 'gateway') {
            # Users table + synthetic users, as identity_svc (idempotent).
            $seed = Start-Process -FilePath 'node' -ArgumentList 'dist/users/seed.cli.js' -WorkingDirectory $dir -NoNewWindow -PassThru -Wait
        }
        $log = Svc-Log $name
        # Keep the previous process's logs: when $script:LogArchiveDir is set (scenarios set
        # it to .run\logs\<scenario>-run<N>), copy them there before the restart overwrites them.
        if ($script:LogArchiveDir) { Save-SvcLogs $name }
        $params = @{ FilePath = $file; WorkingDirectory = $dir; NoNewWindow = $true; PassThru = $true
                     RedirectStandardOutput = $log; RedirectStandardError = (Svc-Log $name 'err.log') }
        if ($args2.Count -gt 0) { $params['ArgumentList'] = $args2 }
        $p = Start-Process @params
        $null = $p.Handle
    } finally {
        foreach ($k in $saved.Keys) { [Environment]::SetEnvironmentVariable($k, $saved[$k], 'Process') }
    }
    Set-Content -Path (Pid-File $name) -Value $p.Id -Encoding ascii
    Write-Host "    started $name pid $($p.Id)"
    if ($NoWait) { return $p }
    $deadline = (Get-Date).AddSeconds($readySeconds)
    while ((Get-Date) -lt $deadline) {
        if ($p.HasExited) { throw "$name exited during startup (code $($p.ExitCode)); see .run\logs\$name.log" }
        try { Invoke-WebRequest -Uri $script:Services[$name].Ready -UseBasicParsing -TimeoutSec 2 -ErrorAction Stop | Out-Null; return $p }
        catch [System.Net.WebException] { if ($_.Exception.Response -and ($name -eq 'gateway' -or $name -eq 'payment')) { return $p } }
        catch { }
        Start-Sleep -Milliseconds 500
    }
    throw "$name not ready within $readySeconds s"
}

# Save-SvcLogs copies .run\<name>.log and .err.log into $script:LogArchiveDir with a
# timestamp, so every process of a scenario run keeps its own log.
function Save-SvcLogs([string]$name) {
    if (-not $script:LogArchiveDir) { return }
    New-Item -ItemType Directory -Force -Path $script:LogArchiveDir | Out-Null
    $stamp = (Get-Date).ToString('HHmmss-fff')
    foreach ($suffix in @('log', 'err.log')) {
        $src = Svc-Log $name $suffix
        if ((Test-Path $src) -and (Get-Item $src).Length -gt 0) {
            Copy-Item $src (Join-Path $script:LogArchiveDir "$name-$stamp.$suffix") -ErrorAction SilentlyContinue
        }
    }
}

# Kill-Svc: TerminateProcess on exactly the recorded PID (the Windows kill -9).
function Kill-Svc([string]$name) {
    $p = Get-SvcProcess $name
    if (-not $p) { Remove-Item (Pid-File $name) -ErrorAction SilentlyContinue; Write-Host "    $name not running"; return }
    Stop-Process -Id $p.Id -Force
    $p.WaitForExit(15000) | Out-Null
    Remove-Item (Pid-File $name) -ErrorAction SilentlyContinue
    Write-Host "    killed $name pid $($p.Id)"
}

# Wait-SvcExit: for test hooks that halt the process by themselves.
function Wait-SvcExit([string]$name, [int]$seconds = 120) {
    $f = Pid-File $name
    $procId = [int](Get-Content $f -TotalCount 1)
    $deadline = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $deadline) {
        $p = Get-Process -Id $procId -ErrorAction SilentlyContinue
        if (-not $p -or $p.ProcessName -ne $script:Services[$name].Process) {
            Remove-Item $f -ErrorAction SilentlyContinue
            return $true
        }
        Start-Sleep -Milliseconds 300
    }
    return $false
}

# ---- data access for checks (dev only) -----------------------------------------------
# Admin SQL through the postgres container: the invariant checks read BOTH
# service schemas, which no service may do. A dev/test tool, never a service.
function Invoke-AdminSql([string]$sql) {
    # Native stderr must not become a terminating error (PS 5.1 + ErrorActionPreference Stop); the exit code decides.
    $ErrorActionPreference = 'Continue'
    $dev = Get-DevEnv
    Push-Location $script:Root
    try {
        $out = $sql | & docker compose @script:ComposeFiles exec -T -e "PGPASSWORD=$($dev['POSTGRES_ADMIN_PASSWORD'])" postgres `
            psql -h 127.0.0.1 -U $dev['POSTGRES_ADMIN_USER'] -d orderflow -At -F '|' -v ON_ERROR_STOP=1 -f - 2>&1
        if ($LASTEXITCODE -ne 0) { throw "psql failed: $out" }
        # The leading comma keeps a ONE-row result an array: without it PowerShell
        # unwraps it into a string, and [0] then returns its first character.
        return , @($out | Where-Object { $_ -ne '' })
    } finally { Pop-Location }
}

function Invoke-Kafka([string[]]$kafkaArgs) {
    # The console tools log their normal --timeout-ms exit at ERROR on stderr; never fatal here.
    $ErrorActionPreference = 'Continue'
    Push-Location $script:Root
    try {
        $env:MSYS_NO_PATHCONV = '1'
        return @(& docker compose @script:ComposeFiles exec -T kafka @kafkaArgs 2>$null)
    } finally { Pop-Location }
}

# Total lag of a consumer group over its topic (0 = caught up). -1 if unknown.
function Get-GroupLag([string]$group) {
    $out = Invoke-Kafka @('/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server', 'kafka:19092', '--describe', '--group', $group)
    $lag = 0; $rows = 0
    foreach ($l in $out) {
        $f = ($l -split '\s+') | Where-Object { $_ -ne '' }
        if ($f.Count -ge 6 -and $f[0] -eq $group) {
            $rows++
            if ($f[5] -match '^\d+$') { $lag += [int64]$f[5] }
            elseif ($f[4] -eq '0') { }   # empty partition, nothing committed: nothing to consume
            else { return -1 }           # records exist but no committed offset yet
        }
    }
    if ($rows -eq 0) { return -1 }
    return $lag
}

# Count-AssignedPartitions parses `kafka-consumer-groups --describe` output (pure, so it
# is unit-tested): rows of $group whose CONSUMER-ID column is a live member, not "-".
# Columns: GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG CONSUMER-ID HOST CLIENT-ID
function Count-AssignedPartitions([string[]]$lines, [string]$group) {
    $n = 0
    foreach ($l in $lines) {
        $f = @(($l -split '\s+') | Where-Object { $_ -ne '' })
        if ($f.Count -ge 7 -and $f[0] -eq $group -and $f[2] -match '^\d+$' -and $f[6] -ne '-') { $n++ }
    }
    return $n
}

# Wait-ConsumersAssigned: a consumer killed with kill -9 stays a group member until its
# session times out (up to 45 s), and the group does not hand its partitions to the new
# process before that. A fault injected in that window reaches no consumer (Gate #2,
# S8 run 1 on 2026-12-05). Wait until every partition of each group has a live owner.
function Wait-ConsumersAssigned([string[]]$groups, [int]$partitions = 3, [int]$seconds = 120) {
    $deadline = (Get-Date).AddSeconds($seconds)
    while ((Get-Date) -lt $deadline) {
        $missing = @()
        foreach ($g in $groups) {
            $out = Invoke-Kafka @('/opt/kafka/bin/kafka-consumer-groups.sh', '--bootstrap-server', 'kafka:19092', '--describe', '--group', $g)
            $n = Count-AssignedPartitions $out $g
            if ($n -lt $partitions) { $missing += "$g=$n/$partitions" }
        }
        if ($missing.Count -eq 0) { return $true }
        Start-Sleep -Seconds 2
    }
    throw "consumer groups not assigned within $seconds s: $($missing -join ', ')"
}

function Invoke-Http([string]$Method, [string]$Url, [string]$Token, [hashtable]$Headers, [string]$Body) {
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
