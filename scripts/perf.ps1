<#
.SYNOPSIS
  Task 29 / 30: run the k6 load levels, one step at a time, and keep every raw number.

.DESCRIPTION
  For each level (req/s), in order, with nothing else of ours running:
    1. check free memory (the common 2.5 GB floor); below it the level is "not run: memory";
    2. restart all four services (fresh processes, fresh rate-limit buckets), wait for the consumers;
    3. seed this level's own SKUs (SKU-PERF-<label>-L<rate>-<id>-1..5, 1,000,000 each) by admin SQL;
    4. snapshot BEFORE (scripts\perf-env.ps1: free memory, Docker VM memory, CPU, versions);
    5. k6 run perf\k6\orderflow.js (30 s warm-up + 120 s steady), with scripts\perf\sampler.ps1
       sampling memory, CPU and the outbox backlog every 2 s; if free memory drops under the floor
       the sampler stops k6 and the level is "not run: memory (X MB free)", never a pass;
    6. wait for idle, then END-TO-END completion from the database (creation -> first final state)
       and the invariants I1-I9 for this level's orders;
    7. snapshot AFTER, stop the services.
  Raw output: docs\perf\raw\<Label>\ (env.json, run-config.json, L<rate>-k6.json,
  L<rate>-samples.jsonl, L<rate>-queues.jsonl, L<rate>.json). The report is generated from those
  files (scripts\perf\report.mjs, scripts\perf\capacity-report.mjs).

  Gateway rate limits (Task 38): the process harness (scripts\lib\services.ps1) starts the gateway
  with the per-user and login limits at 100000 (for the scenario bursts). Before Task 38 perf.ps1
  inherited that, so the Task 29/30 runs had the limiter effectively off. perf.ps1 now starts the
  gateway with the documented defaults (services/api-identity/src/common/config.ts): per user
  burst 30, 5/s; login burst -LoginCapacity (default 10), 0.2/s. -Users spreads the load over that
  many synthetic customers so each one stays under its own limit. Every value used is written to
  run-config.json and to each level's JSON.

.EXAMPLE
  .\scripts\perf.ps1 -Label baseline
  .\scripts\perf.ps1 -Label after -Levels 25 -SkipBuild
  .\scripts\perf.ps1 -Label capacity-burst-run1 -Burst 1000 -Users 200 -LoginCapacity 250

  -Burst <n> (Task 38) runs perf\k6\burst.js instead of the levels: n orders as fast as the gateway
  accepts them (n / Users creates per user, reads at the same odds), same setup, limits, SKUs,
  idle wait and invariants as a level. Its files are B<n>.json, B<n>-k6.json, B<n>-samples.jsonl,
  B<n>-queues.jsonl. The samplers keep running after k6 ends, until every order of the burst is
  final (a keeper process holds them), so the backlog peak after the last accepted order is seen.
#>
param(
    [int[]]$Levels = @(5, 10, 25),
    [string]$Label = 'baseline',
    [switch]$SkipBuild,
    # the memory floor (the usual 2.5 GB, as every other script); Task 38 may lower it for its runs only.
    # Whatever it is, it is recorded, and a run whose free memory fell under the usual floor is marked.
    [int]$MinFreeMB = 2500,
    # synthetic customers loadtest-01..N (seeded, logged in once in k6 setup)
    [int]$Users = 25,
    # login burst per client IP; k6 setup logs in all -Users from one IP (default 10, as config.ts)
    [int]$LoginCapacity = 10,
    # after the load: how long to wait for every order of the level to be final
    [int]$IdleTimeoutSec = 300,
    # Task 38: a burst of this many orders instead of the levels (0 = levels)
    [int]$Burst = 0,
    # Task 38: Docker's data disk (docker_data.vhdx) is on C:. Under this much free space on C: a
    # level or burst is not started ("not run: disk (X GB free)") and the climb stops.
    [double]$MinDiskFreeGB = 2
)
$ErrorActionPreference = 'Stop'
$UsualFloorMB = 2500   # the common floor of scenarios.ps1, regression.ps1, faults.ps1 (not changed here)
. (Join-Path $PSScriptRoot 'lib\services.ps1')
. (Join-Path $PSScriptRoot 'lib\invariants.ps1')
. (Join-Path $PSScriptRoot 'lib\native-step.ps1')

$root = Split-Path $PSScriptRoot -Parent
$raw = Join-Path $root "docs\perf\raw\$Label"
New-Item -ItemType Directory -Force -Path $raw | Out-Null
$k6 = 'C:\Program Files\k6\k6.exe'
$all = @('gateway', 'orchestrator', 'inventory', 'payment')
function FreeMB { [int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1024) }
function Snapshot([string]$file) {
    & (Join-Path $PSScriptRoot 'perf-env.ps1') -Out $file | Out-Null
    return (Get-Content $file -Raw | ConvertFrom-Json)
}
$vhdx = Join-Path $env:LOCALAPPDATA 'Docker\wsl\disk\docker_data.vhdx'
function DiskInfo {
    return [ordered]@{
        cFreeGB = [Math]::Round((Get-PSDrive C).Free / 1GB, 2)
        dockerVhdxGB = $(if (Test-Path $vhdx) { [Math]::Round((Get-Item $vhdx).Length / 1GB, 2) } else { $null })
        at = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
    }
}
function Sql1([string]$q) { $r = Invoke-AdminSql $q; if ($r.Count -gt 0) { return $r[0] } else { return $null } }

$dev = Get-DevEnv
$password = $(if ($env:LOADTEST_PASSWORD) { $env:LOADTEST_PASSWORD } else { $dev['LOADTEST_PASSWORD'] })
if (-not $password) { throw 'LOADTEST_PASSWORD missing (.env or .env.example)' }

foreach ($n in $all) { Kill-Svc $n }
if (-not $SkipBuild) { Build-Services }
$code = Invoke-NativeStep 'seed users' 'node' @((Join-Path $PSScriptRoot 'seed-loadtest-users.mjs'), '--count', "$Users")
if ($code -ne 0) { throw 'seeding the load-test users failed' }
# env.json describes the machine when the label's first level started (a later call that adds a
# level to the same label keeps it; each level also has its own before/after snapshot)
if (-not (Test-Path (Join-Path $raw 'env.json'))) { Snapshot (Join-Path $raw 'env.json') | Out-Null }
# The gateway config of this run: the documented defaults for the per-user limit, the login burst
# from -LoginCapacity (Task 38). Recorded, never typed into the report by hand.
$gatewayEnv = [ordered]@{
    RATE_LIMIT_ENABLED = 'true'
    RATE_LIMIT_USER_CAPACITY = '30'; RATE_LIMIT_USER_REFILL_PER_SEC = '5'
    RATE_LIMIT_LOGIN_CAPACITY = "$LoginCapacity"; RATE_LIMIT_LOGIN_REFILL_PER_SEC = '0.2'
}
$runConfig = [ordered]@{
    users = $Users; loginCapacity = $LoginCapacity; idleTimeoutSec = $IdleTimeoutSec; minFreeMB = $MinFreeMB; usualFloorMB = $UsualFloorMB
    gatewayEnv = $gatewayEnv
    orchestratorEnv = [ordered]@{ PAYMENT_INITIATOR_ENABLED = 'true' }
    changedFromDefaults = @(@("RATE_LIMIT_LOGIN_CAPACITY=$LoginCapacity (default 10)" | Where-Object { $LoginCapacity -ne 10 }) + @("memory floor -MinFreeMB $MinFreeMB (usual $UsualFloorMB)" | Where-Object { $MinFreeMB -ne $UsualFloorMB }))
    note = 'Per-user limit at its documented default (burst 30, 5/s). Only the login burst may differ from its default, so that k6 setup can log in every user from one IP within its 300 s setupTimeout.'
}
$rc = Join-Path $raw 'run-config.json'
if (Test-Path $rc) {
    $old = Get-Content $rc -Raw | ConvertFrom-Json
    if ($old.users -ne $Users -or $old.loginCapacity -ne $LoginCapacity -or $old.minFreeMB -ne $MinFreeMB) { throw "run-config.json of $Label has users=$($old.users) loginCapacity=$($old.loginCapacity) minFreeMB=$($old.minFreeMB); use another -Label" }
} else { [System.IO.File]::WriteAllText($rc, ($runConfig | ConvertTo-Json -Depth 4)) }

if ($Burst -gt 0) { $Levels = @($Burst) }
foreach ($rate in $Levels) {
    $tag = $(if ($Burst -gt 0) { "B$Burst" } else { 'L{0:D2}' -f $rate })
    $levelFile = Join-Path $raw "$tag.json"
    $result = [ordered]@{ label = $Label; rate = $(if ($Burst -gt 0) { $null } else { $rate }); burst = $(if ($Burst -gt 0) { $Burst } else { $null }); minFreeMB = $MinFreeMB; usualFloorMB = $UsualFloorMB; freeMBAtStart = $null; users = $Users; gatewayEnv = $gatewayEnv }
    $result.minDiskFreeGB = $MinDiskFreeGB
    $result.diskAtStart = DiskInfo
    if ($result.diskAtStart.cFreeGB -lt $MinDiskFreeGB) {
        # never started, never a pass; the climb stops here (the driver stops on this status too)
        $result.status = "not run: disk ($($result.diskAtStart.cFreeGB) GB free)"
        [System.IO.File]::WriteAllText($levelFile, ($result | ConvertTo-Json -Depth 6))
        Write-Host "==> $tag $($result.status); the climb stops" -ForegroundColor Yellow
        break
    }
    $free = FreeMB
    $result.freeMBAtStart = $free
    if ($free -lt $MinFreeMB) {
        $result.status = "not run: memory ($free MB free)"
        [System.IO.File]::WriteAllText($levelFile, ($result | ConvertTo-Json -Depth 6))
        Write-Host "==> $tag $($result.status)" -ForegroundColor Yellow
        continue
    }
    Write-Host "==> $tag ($free MB free)" -ForegroundColor Cyan
    try {
        foreach ($n in $all) { Kill-Svc $n }
        Start-Svc 'inventory' | Out-Null
        Start-Svc 'payment' | Out-Null
        # the harness default is PAYMENT_INITIATOR_ENABLED=false (services.ps1); a perf run pays
        Start-Svc 'orchestrator' @{ 'PAYMENT_INITIATOR_ENABLED' = 'true' } | Out-Null
        $gw = @{ 'RATE_LIMIT_KEY_PREFIX' = ('rl-perf-' + [guid]::NewGuid().ToString('N').Substring(0, 8)) }
        foreach ($k in $gatewayEnv.Keys) { $gw[$k] = $gatewayEnv[$k] }
        Start-Svc 'gateway' $gw | Out-Null
        Wait-ConsumersAssigned @('inventory-orders', 'orchestrator-inventory') | Out-Null

        # Drain: no order left over from earlier runs may still be in flight, or its work (payment,
        # events) would run inside this level's measured window. Wait until none is PENDING,
        # STOCK_RESERVED or PAYMENT_PENDING (PAYMENT_UNKNOWN is left to reconciliation) and record it.
        $inFlight = "SELECT count(*) FROM orders.orders WHERE status IN ('PENDING','STOCK_RESERVED','PAYMENT_PENDING');"
        $pre = [int](Sql1 $inFlight)
        $drainStart = Get-Date
        while ([int](Sql1 $inFlight) -gt 0 -and ((Get-Date) - $drainStart).TotalSeconds -lt 600) { Start-Sleep -Seconds 3 }
        $left = [int](Sql1 $inFlight)
        $result.preDrain = [ordered]@{ inFlightAtStart = $pre; inFlightAfter = $left; seconds = [int]((Get-Date) - $drainStart).TotalSeconds }
        if ($left -gt 0) { throw "drain: $left orders from earlier runs still in flight after 600 s" }

        $prefix = "SKU-PERF-$($Label.ToUpper())-$tag-" + [guid]::NewGuid().ToString('N').Substring(0, 4).ToUpper() + '-'
        $initial = [ordered]@{}
        foreach ($s in 1..5) { $initial["$prefix$s"] = 1000000 }
        $values = ($initial.Keys | ForEach-Object { "('$_', $($initial[$_]), now())" }) -join ','
        Invoke-AdminSql "INSERT INTO inventory.stock (sku, available, updated_at) VALUES $values ON CONFLICT (sku) DO UPDATE SET available = EXCLUDED.available;" | Out-Null
        $json = '{' + (($initial.Keys | ForEach-Object { '"' + $_ + '":' + $initial[$_] }) -join ',') + '}'
        [System.IO.File]::WriteAllText((Join-Path $script:RunDir ("initial-" + $prefix.TrimEnd('-') + ".json")), $json)
        $result.skuPrefix = $prefix

        $result.before = Snapshot (Join-Path $script:RunDir "perf-$tag-before.json")
        $summary = Join-Path $raw "$tag-k6.json"
        $samples = Join-Path $raw "$tag-samples.jsonl"
        Remove-Item $summary, $samples -ErrorAction SilentlyContinue
        $queues = Join-Path $raw "$tag-queues.jsonl"
        Remove-Item $queues -ErrorAction SilentlyContinue
        $env:RATE = "$rate"; $env:SKU_PREFIX = $prefix; $env:LOADTEST_PASSWORD = $password; $env:USERS = "$Users"
        $k6Script = 'orderflow.js'
        if ($Burst -gt 0) {
            $env:BURST = "$Burst"; $k6Script = 'burst.js'
            # the keeper: the samplers watch ITS pid, and it lives until the flag file is removed
            # (after the idle wait), so they also sample the drain after k6 has finished
            $flag = Join-Path $script:RunDir "perf-$tag-keeper.flag"
            Set-Content -Path $flag -Value 'x'
            $keeper = Start-Process -FilePath 'powershell.exe' -ArgumentList @('-NoProfile', '-Command', "while (Test-Path '$flag') { Start-Sleep -Milliseconds 500 }") -NoNewWindow -PassThru
        }
        $log = Join-Path $script:LogDir "k6-$Label-$tag.log"
        $started = (Get-Date).ToUniversalTime()
        $p = Start-Process -FilePath $k6 -ArgumentList @('run', '--quiet', '--no-color', '--summary-export', "`"$summary`"", "`"$(Join-Path $root "perf\k6\$k6Script")`"") `
            -RedirectStandardOutput $log -RedirectStandardError "$log.err" -NoNewWindow -PassThru
        # Windows PowerShell 5.1: ExitCode stays empty unless the handle is read while the process runs.
        $null = $p.Handle
        $watchPid = $(if ($Burst -gt 0) { $keeper.Id } else { $p.Id })
        $s = Start-Process -FilePath 'powershell.exe' -ArgumentList @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', "`"$(Join-Path $PSScriptRoot 'perf\sampler.ps1')`"",
            '-Out', "`"$samples`"", '-K6Pid', "$watchPid", '-MinFreeMB', "$MinFreeMB") -NoNewWindow -PassThru
        # Task 38: queues every 10 s (consumer lag, orders waiting per stage), a separate process so
        # its docker exec calls never delay the 2 s sampler
        $q = Start-Process -FilePath 'powershell.exe' -ArgumentList @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', "`"$(Join-Path $PSScriptRoot 'perf\queue-sampler.ps1')`"",
            '-Out', "`"$queues`"", '-K6Pid', "$watchPid") -NoNewWindow -PassThru
        if ($Burst -gt 0) {
            # the memory watchdog stops the keeper: then stop k6 too
            while (-not $p.HasExited) {
                if ($keeper.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue }
                Start-Sleep -Milliseconds 500
            }
            $p.WaitForExit()
        } else { $p.WaitForExit(); $s.WaitForExit(); $q.WaitForExit() }
        # k6 exports setup() data (the users' access tokens) into the summary: remove it at once,
        # before the file can be committed (Task 29 finding)
        if (Test-Path $summary) {
            # Invoke-NativeStep: Task 38 L5 run 1 crashed here (0xE9, console title). Scrubbing twice is harmless.
            $code = Invoke-NativeStep 'scrub-summary' 'node' @((Join-Path $PSScriptRoot 'perf\scrub-summary.mjs'), $summary)
            if ($code -ne 0) { throw "scrub-summary failed for $summary" }
        }
        $result.k6ExitCode = $p.ExitCode
        $result.window = [ordered]@{ startedAt = $started.ToString('yyyy-MM-ddTHH:mm:ssZ'); endedAt = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ') }
        $abort = Get-Content $samples -ErrorAction SilentlyContinue | Where-Object { $_ -match '"abort"' } | Select-Object -First 1
        if ($abort) {
            $a = $abort | ConvertFrom-Json
            $result.status = "not run: memory ($($a.freeMB) MB free)"
        } else {
            # wait for idle: every order of the level final, both outboxes drained
            $scope = "SELECT DISTINCT order_id FROM orders.order_items WHERE sku LIKE '$prefix%'"
            $deadline = (Get-Date).AddSeconds($IdleTimeoutSec)
            do {
                $open = [int](Sql1 "SELECT count(*) FROM orders.orders WHERE id IN ($scope) AND status NOT IN ('CONFIRMED','CANCELLED','REJECTED_OUT_OF_STOCK');")
                $unpub = [int](Sql1 "SELECT (SELECT count(*) FROM orders.outbox WHERE published_at IS NULL) + (SELECT count(*) FROM inventory.outbox WHERE published_at IS NULL);")
                if ($open -eq 0 -and $unpub -eq 0) { break }
                Start-Sleep -Seconds 2
            } while ((Get-Date) -lt $deadline)
            $result.idle = [ordered]@{ openOrders = $open; unpublishedRows = $unpub; idleWithin300s = ($open -eq 0 -and $unpub -eq 0); idleTimeoutSec = $IdleTimeoutSec }
            if ($Burst -gt 0) { Remove-Item $flag -ErrorAction SilentlyContinue; $s.WaitForExit(); $q.WaitForExit() }

            # END-TO-END completion: orders.created_at -> the first history row in a final state
            $e2e = Sql1 @"
WITH lv AS (
  SELECT o.id, o.status, o.created_at,
         (SELECT min(h.at) FROM orders.order_history h WHERE h.order_id = o.id AND h.to_status IN ('CONFIRMED','CANCELLED','REJECTED_OUT_OF_STOCK')) AS done
    FROM orders.orders o WHERE o.id IN ($scope))
SELECT count(*), count(done),
       round((percentile_cont(0.50) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM done - created_at) * 1000))::numeric, 1),
       round((percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM done - created_at) * 1000))::numeric, 1),
       round((percentile_cont(0.99) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM done - created_at) * 1000))::numeric, 1),
       round(max(EXTRACT(EPOCH FROM done - created_at) * 1000)::numeric, 1)
  FROM lv;
"@
            $f = $e2e -split '\|'
            $result.endToEnd = [ordered]@{ orders = [int]$f[0]; final = [int]$f[1]; p50ms = [double]$f[2]; p95ms = [double]$f[3]; p99ms = [double]$f[4]; maxms = [double]$f[5] }
            $dist = [ordered]@{}
            foreach ($row in (Invoke-AdminSql "SELECT status || coalesce('/' || status_reason, ''), count(*) FROM orders.orders WHERE id IN ($scope) GROUP BY 1 ORDER BY 1;")) {
                $kv = $row -split '\|'; $dist[$kv[0]] = [int]$kv[1]
            }
            $result.finalStates = $dist

            # Task 38, throughput from the database: t0 = the level's first order (k6 warm-up start);
            # the measured window is t0+30 s .. t0+150 s, as in k6. Orders created in it, orders that
            # reached their FIRST final state in it, and how long the backlog took to clear after the
            # last order was created.
            if ($Burst -gt 0) {
            # Task 38 burst, from the database: the first order created, the last order created
            # (accepted), the last order to reach its FIRST final state.
            $b = (Sql1 @"
WITH lv AS (
  SELECT o.id, o.created_at,
         (SELECT min(h.at) FROM orders.order_history h WHERE h.order_id = o.id AND h.to_status IN ('CONFIRMED','CANCELLED','REJECTED_OUT_OF_STOCK')) AS done
    FROM orders.orders o WHERE o.id IN ($scope))
SELECT to_char(min(created_at) AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'), count(*), count(done),
       round(EXTRACT(EPOCH FROM max(created_at) - min(created_at))::numeric, 2),
       round(EXTRACT(EPOCH FROM max(done) - min(created_at))::numeric, 2)
  FROM lv;
"@) -split '\|'
            $result.burstDb = [ordered]@{ firstCreatedAt = $b[0]; orders = [int]$b[1]; final = [int]$b[2]; firstToLastCreatedS = [double]$b[3]; firstCreatedToAllFinalS = [double]$b[4] }
            } else {
            $cap = (Sql1 @"
WITH lv AS (
  SELECT o.id, o.created_at,
         (SELECT min(h.at) FROM orders.order_history h WHERE h.order_id = o.id AND h.to_status IN ('CONFIRMED','CANCELLED','REJECTED_OUT_OF_STOCK')) AS done
    FROM orders.orders o WHERE o.id IN ($scope)),
w AS (SELECT min(created_at) AS t0 FROM lv)
SELECT to_char(w.t0 AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),
       count(*) FILTER (WHERE lv.created_at >= w.t0 + interval '30 s' AND lv.created_at < w.t0 + interval '150 s'),
       count(*) FILTER (WHERE lv.done >= w.t0 + interval '30 s' AND lv.done < w.t0 + interval '150 s'),
       round(EXTRACT(EPOCH FROM max(lv.created_at) - w.t0)::numeric, 1),
       round(EXTRACT(EPOCH FROM max(lv.done) - max(lv.created_at))::numeric, 1)
  FROM lv, w GROUP BY w.t0;
"@) -split '\|'
            $result.capacity = [ordered]@{
                windowStart = $cap[0]; windowSeconds = 120
                createdInWindow = [int]$cap[1]; finalInWindow = [int]$cap[2]
                lastCreatedAfterS = [double]$cap[3]; drainAfterLastCreatedS = [double]$cap[4]
            }
            }

            $inv = Test-Invariants $prefix $initial -Quiet
            $result.invariants = [ordered]@{}
            foreach ($k in $inv.Keys) { $result.invariants[($k -split ' ')[0]] = [ordered]@{ ok = $inv[$k].ok; numbers = $inv[$k].numbers } }
            $failed = @($inv.Keys | Where-Object { -not $inv[$_].ok })
            $idleOk = $result.idle.idleWithin300s
            $result.status = $(if ($p.ExitCode -eq 0 -and $failed.Count -eq 0 -and $idleOk) { 'ran' } else { "ran with problems: k6 exit $($p.ExitCode), idle within 300 s: $idleOk, invariants failing: $($failed -join ',')" })
        }
        $result.after = Snapshot (Join-Path $script:RunDir "perf-$tag-after.json")
    } catch {
        # A harness crash must never look like a run: the level file says "no result" and why.
        $result.status = "no result: harness error ($($_.FullyQualifiedErrorId)): " + ("$($_.Exception.Message)" -replace '\s+', ' ')
        Write-Host "==> $tag $($result.status)" -ForegroundColor Red
    } finally {
        foreach ($n in $all) { Save-SvcLogs $n; Kill-Svc $n }
        Remove-Item Env:RATE, Env:SKU_PREFIX, Env:LOADTEST_PASSWORD, Env:USERS, Env:BURST -ErrorAction SilentlyContinue
        if ($flag) { Remove-Item $flag -ErrorAction SilentlyContinue }
        if ($q -and -not $q.HasExited) { Stop-Process -Id $q.Id -Force -ErrorAction SilentlyContinue }
        # after a harness error: nothing of this level may keep running (k6, keeper, sampler)
        foreach ($proc in @($p, $keeper, $s)) { if ($proc -and -not $proc.HasExited) { Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue } }
        $result.diskAtEnd = DiskInfo
        [System.IO.File]::WriteAllText($levelFile, ($result | ConvertTo-Json -Depth 6))
    }
    Write-Host "==> $tag $($result.status)" -ForegroundColor Cyan
}
exit (Invoke-NativeStep 'summarize' 'node' @((Join-Path $PSScriptRoot 'perf\summarize.mjs'), $raw))
