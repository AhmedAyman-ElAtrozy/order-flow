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
  Raw output: docs\perf\raw\<Label>\ (env.json, L<rate>-k6.json, L<rate>-samples.jsonl,
  L<rate>.json). The report is generated from those files (scripts\perf\report.mjs).

.EXAMPLE
  .\scripts\perf.ps1 -Label baseline
  .\scripts\perf.ps1 -Label after -Levels 25 -SkipBuild
#>
param(
    [int[]]$Levels = @(5, 10, 25),
    [string]$Label = 'baseline',
    [switch]$SkipBuild,
    [int]$MinFreeMB = 2500
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib\services.ps1')
. (Join-Path $PSScriptRoot 'lib\invariants.ps1')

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
function Sql1([string]$q) { $r = Invoke-AdminSql $q; if ($r.Count -gt 0) { return $r[0] } else { return $null } }

$dev = Get-DevEnv
$password = $(if ($env:LOADTEST_PASSWORD) { $env:LOADTEST_PASSWORD } else { $dev['LOADTEST_PASSWORD'] })
if (-not $password) { throw 'LOADTEST_PASSWORD missing (.env or .env.example)' }

foreach ($n in $all) { Kill-Svc $n }
if (-not $SkipBuild) { Build-Services }
& node (Join-Path $PSScriptRoot 'seed-loadtest-users.mjs')
if ($LASTEXITCODE -ne 0) { throw 'seeding the load-test users failed' }
Snapshot (Join-Path $raw 'env.json') | Out-Null

foreach ($rate in $Levels) {
    $tag = 'L{0:D2}' -f $rate
    $levelFile = Join-Path $raw "$tag.json"
    $result = [ordered]@{ label = $Label; rate = $rate; minFreeMB = $MinFreeMB }
    $free = FreeMB
    if ($free -lt $MinFreeMB) {
        $result.status = "not run: memory ($free MB free)"
        [System.IO.File]::WriteAllText($levelFile, ($result | ConvertTo-Json -Depth 6))
        Write-Host "==> $tag $($result.status)" -ForegroundColor Yellow
        continue
    }
    Write-Host "==> level $rate req/s ($free MB free)" -ForegroundColor Cyan
    try {
        foreach ($n in $all) { Kill-Svc $n }
        Start-Svc 'inventory' | Out-Null
        Start-Svc 'payment' | Out-Null
        # the harness default is PAYMENT_INITIATOR_ENABLED=false (services.ps1); a perf run pays
        Start-Svc 'orchestrator' @{ 'PAYMENT_INITIATOR_ENABLED' = 'true' } | Out-Null
        Start-Svc 'gateway' @{ 'RATE_LIMIT_KEY_PREFIX' = ('rl-perf-' + [guid]::NewGuid().ToString('N').Substring(0, 8)) } | Out-Null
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
        $env:RATE = "$rate"; $env:SKU_PREFIX = $prefix; $env:LOADTEST_PASSWORD = $password; $env:USERS = '25'
        $log = Join-Path $script:LogDir "k6-$Label-$tag.log"
        $started = (Get-Date).ToUniversalTime()
        $p = Start-Process -FilePath $k6 -ArgumentList @('run', '--quiet', '--no-color', '--summary-export', "`"$summary`"", "`"$(Join-Path $root 'perf\k6\orderflow.js')`"") `
            -RedirectStandardOutput $log -RedirectStandardError "$log.err" -NoNewWindow -PassThru
        # Windows PowerShell 5.1: ExitCode stays empty unless the handle is read while the process runs.
        $null = $p.Handle
        $s = Start-Process -FilePath 'powershell.exe' -ArgumentList @('-NoProfile', '-ExecutionPolicy', 'Bypass', '-File', "`"$(Join-Path $PSScriptRoot 'perf\sampler.ps1')`"",
            '-Out', "`"$samples`"", '-K6Pid', "$($p.Id)", '-MinFreeMB', "$MinFreeMB") -NoNewWindow -PassThru
        $p.WaitForExit(); $s.WaitForExit()
        # k6 exports setup() data (the users' access tokens) into the summary: remove it at once,
        # before the file can be committed (Task 29 finding)
        if (Test-Path $summary) {
            & node (Join-Path $PSScriptRoot 'perf\scrub-summary.mjs') $summary
            if ($LASTEXITCODE -ne 0) { throw "scrub-summary failed for $summary" }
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
            $deadline = (Get-Date).AddSeconds(300)
            do {
                $open = [int](Sql1 "SELECT count(*) FROM orders.orders WHERE id IN ($scope) AND status NOT IN ('CONFIRMED','CANCELLED','REJECTED_OUT_OF_STOCK');")
                $unpub = [int](Sql1 "SELECT (SELECT count(*) FROM orders.outbox WHERE published_at IS NULL) + (SELECT count(*) FROM inventory.outbox WHERE published_at IS NULL);")
                if ($open -eq 0 -and $unpub -eq 0) { break }
                Start-Sleep -Seconds 2
            } while ((Get-Date) -lt $deadline)
            $result.idle = [ordered]@{ openOrders = $open; unpublishedRows = $unpub; idleWithin300s = ($open -eq 0 -and $unpub -eq 0) }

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

            $inv = Test-Invariants $prefix $initial -Quiet
            $result.invariants = [ordered]@{}
            foreach ($k in $inv.Keys) { $result.invariants[($k -split ' ')[0]] = [ordered]@{ ok = $inv[$k].ok; numbers = $inv[$k].numbers } }
            $failed = @($inv.Keys | Where-Object { -not $inv[$_].ok })
            $idleOk = $result.idle.idleWithin300s
            $result.status = $(if ($p.ExitCode -eq 0 -and $failed.Count -eq 0 -and $idleOk) { 'ran' } else { "ran with problems: k6 exit $($p.ExitCode), idle within 300 s: $idleOk, invariants failing: $($failed -join ',')" })
        }
        $result.after = Snapshot (Join-Path $script:RunDir "perf-$tag-after.json")
    } finally {
        foreach ($n in $all) { Save-SvcLogs $n; Kill-Svc $n }
        Remove-Item Env:RATE, Env:SKU_PREFIX, Env:LOADTEST_PASSWORD, Env:USERS -ErrorAction SilentlyContinue
        [System.IO.File]::WriteAllText($levelFile, ($result | ConvertTo-Json -Depth 6))
    }
    Write-Host "==> $tag $($result.status)" -ForegroundColor Cyan
}
& node (Join-Path $PSScriptRoot 'perf\summarize.mjs') $raw
exit $LASTEXITCODE
