<#
.SYNOPSIS
  Task 31: full regression. Runs every suite ONCE, one at a time, and saves raw output.

.DESCRIPTION
  Every step writes its console output to docs\release\raw\<step>.txt and a summary to
  docs\release\raw\steps\<step>.json: status (PASS, FAIL, or "not run: <reason>"), exit code,
  start time, duration, and free memory before and after. scripts\release\regression-report.mjs
  generates docs\release\regression-report.md from those files only.

  Heavy steps (the ones that start the four services) are refused below -MinFreeMB (the 2.5 GB
  floor): they are marked "not run: memory (X MB free)" and retried once at the end. The scenario
  scripts also keep their own floor.

  After each step that seeds a run (e2e, scenarios, faults) the invariants self-test
  (check-invariants.ps1 -SelfTest) runs for every prefix that step created. Its output is saved as
  docs\release\raw\invariants\<step>-<prefix>.txt.

  Outputs that other scripts write into committed folders are moved under docs\release\raw\ and
  the committed originals are restored, so the Week 5 evidence stays as it was:
    - security.ps1 writes docs\security\raw\ and results.md;
    - faults.ps1 writes docs\faults\raw\F<n>-run<N>.json.

.EXAMPLE
  .\scripts\regression.ps1                              # everything
  .\scripts\regression.ps1 -Only go-test,gateway -Tag run2   # repeat fast suites (flaky check)
#>
[CmdletBinding()]
param(
    [string[]]$Only = @(),
    [string]$Tag = '',
    [int]$MinFreeMB = 2500,
    [int]$FaultRun = 31
)
$ErrorActionPreference = 'Stop'
$Root = Split-Path $PSScriptRoot -Parent
. (Join-Path $PSScriptRoot 'lib\services.ps1')
$Raw = Join-Path $Root 'docs\release\raw'
$StepsDir = Join-Path $Raw 'steps'
$InvDir = Join-Path $Raw 'invariants'
foreach ($d in @($Raw, $StepsDir, $InvDir)) { New-Item -ItemType Directory -Force $d | Out-Null }
$Ps = 'powershell.exe -NoProfile -ExecutionPolicy Bypass -File'
$Orch = Join-Path $Root 'services\order-orchestrator'

function FreeMB { [math]::Round((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1024) }

# Env for the Go integration tests, as dev.ps1 test sets it (.env, falling back to .env.example).
function Set-GoTestEnv {
    $d = Get-DevEnv
    $v = @{
        ORDERFLOW_INTEGRATION   = 'require'
        ORDERS_DB_PASSWORD      = $d['ORDERS_DB_PASSWORD']; ORDERS_DB_PORT = $d['POSTGRES_HOST_PORT']
        PAYMENT_SERVICE_TOKEN   = $d['PAYMENT_SERVICE_TOKEN']; PAYMENT_CALLBACK_SECRET = $d['PAYMENT_CALLBACK_SECRET']
        PAYMENTS_DB_PASSWORD    = $d['PAYMENTS_DB_PASSWORD']; PAYMENTS_DB_PORT = $d['POSTGRES_HOST_PORT']
    }
    foreach ($k in $v.Keys) { if ($v[$k]) { [Environment]::SetEnvironmentVariable($k, $v[$k], 'Process') } }
}

function Run-Cmd([string]$cwd, [string]$cmd, [string]$out) {
    # The output goes to a FILE, not a pipe: a script may leave services running (scenarios.ps1
    # does), and a child that inherited a pipe would keep this call waiting forever (Task 31).
    # chcp 65001: UTF-8, so the test reporters' symbols (node's spec reporter, jest) stay readable.
    # Not `& cmd`: PowerShell reads a native command's output through a pipe of its own, which
    # the services a script leaves running also inherit. A Process started without redirection
    # is waited for by itself only (WaitForExit), whatever it leaves behind.
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = 'cmd.exe'
    $psi.Arguments = "/d /c chcp 65001 >nul & $cmd > `"$out`" 2>&1 < NUL"
    $psi.WorkingDirectory = $cwd
    $psi.UseShellExecute = $false
    $psi.CreateNoWindow = $true
    $p = [System.Diagnostics.Process]::Start($psi)
    $p.WaitForExit()
    return $p.ExitCode
}

function New-Prefixes([datetime]$since) {
    @(Get-ChildItem (Join-Path $Root '.run') -Filter 'initial-*.json' -ErrorAction SilentlyContinue |
        Where-Object { $_.LastWriteTime -ge $since } |
        ForEach-Object { ($_.BaseName -replace '^initial-', '') + '-' })
}

function Invoke-SelfTests([string]$step, [datetime]$since) {
    $results = @()
    foreach ($p in (New-Prefixes $since)) {
        $file = Join-Path $InvDir ("$step-" + $p.TrimEnd('-') + '.txt')
        $code = Run-Cmd $Root "$Ps scripts\check-invariants.ps1 -Prefix $p -SelfTest" $file
        $results += [ordered]@{ prefix = $p; exitCode = $code; status = $(if ($code -eq 0) { 'PASS' } else { 'FAIL' }); raw = "invariants/" + (Split-Path $file -Leaf) }
    }
    return , $results
}

# Moves files a script wrote into a committed folder to docs\release\raw\<dest>, then restores
# the committed originals (git checkout) and removes new untracked files there.
function Move-Out([string]$srcRel, [string]$destRel, [string]$filter = '*') {
    $src = Join-Path $Root $srcRel
    $dest = Join-Path $Raw $destRel
    New-Item -ItemType Directory -Force $dest | Out-Null
    $changed = @(git -C $Root status --porcelain -- $srcRel | ForEach-Object { ($_.Substring(3)).Trim('"') })
    foreach ($rel in $changed) {
        $full = Join-Path $Root $rel
        if (Test-Path $full -PathType Container) {
            Get-ChildItem $full -Recurse -File | ForEach-Object { Copy-Item $_.FullName (Join-Path $dest $_.Name) -Force }
        } elseif (Test-Path $full) { Copy-Item $full (Join-Path $dest (Split-Path $full -Leaf)) -Force }
    }
    $ErrorActionPreference = 'Continue'
    git -C $Root checkout -- $srcRel 2>$null | Out-Null
    git -C $Root clean -fdq -- $srcRel 2>$null | Out-Null
    $ErrorActionPreference = 'Stop'
    return $changed.Count
}

$steps = [System.Collections.Generic.List[object]]::new()
function Add-Step([string]$name, [bool]$heavy, [scriptblock]$body) { $steps.Add([pscustomobject]@{ name = $name; heavy = $heavy; body = $body }) }

Add-Step 'go-gofmt' $false { param($out)
    $code = Run-Cmd $Orch 'gofmt -l .' $out
    if ($code -eq 0 -and @(Get-Content $out | Where-Object { $_.Trim() }).Count -gt 0) { $code = 1 }
    $code }
Add-Step 'go-vet' $false { param($out) Run-Cmd $Orch 'go vet ./...' $out }
Add-Step 'go-test' $false { param($out) Set-GoTestEnv; Run-Cmd $Orch 'go test ./... -count=1 -shuffle=on' $out }
Add-Step 'gateway' $false { param($out) Run-Cmd $Root "$Ps scripts\dev.ps1 test-gateway" $out }
Add-Step 'adapter' $false { param($out) Run-Cmd $Root "$Ps scripts\dev.ps1 test-payment-adapter" $out }
Add-Step 'inventory' $false { param($out) Run-Cmd $Root "$Ps scripts\dev.ps1 test-inventory" $out }
Add-Step 'contracts' $false { param($out) Run-Cmd $Root "$Ps scripts\dev.ps1 contracts" $out }
Add-Step 'verify' $false { param($out) Run-Cmd $Root "$Ps scripts\dev.ps1 verify" $out }
Add-Step 'go-race' $true { param($out) Run-Cmd $Root "$Ps scripts\release\go-race.ps1" $out }
Add-Step 'e2e' $true { param($out)
    $code = Run-Cmd $Root "$Ps scripts\e2e.ps1" $out
    Copy-Item (Join-Path $Root '.run\e2e-results.md') (Join-Path $Raw 'e2e-results.md') -Force -ErrorAction SilentlyContinue
    $code }
Add-Step 'security' $true { param($out)
    $code = Run-Cmd $Root "$Ps scripts\security.ps1 -SkipBuild" $out
    $script:moved = (Move-Out 'docs\security' 'security')
    $code }
foreach ($f in 'F1', 'F2', 'F3', 'F4', 'F5', 'F6', 'F7') {
    $fx = $f
    Add-Step "fault-$fx" $true ([scriptblock]::Create(@"
param(`$out)
`$code = Run-Cmd `$Root "`$Ps scripts\faults.ps1 -Scenario $fx -Run $FaultRun -SkipBuild -MinFreeMB $MinFreeMB -SecondInventoryMinFreeMB $MinFreeMB" `$out
`$null = Move-Out 'docs\faults' 'faults'
`$code
"@))
}
Add-Step 'scenarios-build' $false { param($out) Run-Cmd $Root "$Ps scripts\kill-restart.ps1 build" $out }
foreach ($s in 'S1', 'S2', 'S3', 'S3b', 'S4', 'S5', 'S6', 'S7', 'S8') {
    Add-Step "scenario-$s" $true ([scriptblock]::Create(@"
param(`$out)
`$code = Run-Cmd `$Root "`$Ps scripts\scenarios.ps1 -Scenario $s -Runs 1 -Out scenario-results-$s.md" `$out
Copy-Item (Join-Path `$Root '.run\scenario-results-$s.md') (Join-Path `$Raw 'scenario-results-$s.md') -Force -ErrorAction SilentlyContinue
`$code
"@))
}

function Invoke-Step($s, [string]$suffix) {
    $name = $s.name + $suffix
    $out = Join-Path $Raw "$name.txt"
    $free = FreeMB
    $res = [ordered]@{ name = $name; step = $s.name; heavy = $s.heavy; startedAt = (Get-Date).ToUniversalTime().ToString('o'); freeMBBefore = $free; minFreeMB = $MinFreeMB; raw = "$name.txt" }
    if ($s.heavy -and $free -lt $MinFreeMB) {
        $res.status = "not run: memory ($free MB free)"
        Write-Host "==> $name $($res.status)" -ForegroundColor Yellow
    } else {
        Write-Host "==> $name ($free MB free)" -ForegroundColor Cyan
        $since = Get-Date
        $sw = [Diagnostics.Stopwatch]::StartNew()
        try { $code = & $s.body $out } catch { $code = 99; Add-Content $out "regression.ps1: step threw: $($_.Exception.Message)" }
        $sw.Stop()
        $code = @($code)[-1]
        $res.exitCode = $code
        $res.durationS = [math]::Round($sw.Elapsed.TotalSeconds, 1)
        $res.status = $(if ($code -eq 0) { 'PASS' } else { 'FAIL' })
        # The scenario scripts keep their own 2.5 GB floor: a refusal there is "not run: memory",
        # never a scenario FAIL (and never a PASS). Gate #4 finding.
        $stop = Select-String -Path $out -Pattern '^STOP: free memory (\d+) MB is under' -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($code -ne 0 -and $stop) { $res.status = "not run: memory ($($stop.Matches[0].Groups[1].Value) MB free)" }
        # Every heavy step ends with no service left running (PID files only), so the next step
        # starts clean and a leftover process can never hold this run open.
        if ($s.heavy) { foreach ($n in 'orchestrator', 'orchestrator2', 'inventory', 'inventory2', 'payment', 'gateway') { try { Kill-Svc $n | Out-Null } catch {} } }
        $res.freeMBAfter = FreeMB
        if ($s.name -eq 'e2e' -or $s.name -like 'scenario-S*' -or $s.name -like 'fault-*') { $res.selfTests = Invoke-SelfTests $name $since }
        Write-Host "    $($res.status) in $($res.durationS) s" -ForegroundColor $(if ($res.status -eq 'PASS') { 'Green' } else { 'Red' })
    }
    [System.IO.File]::WriteAllText((Join-Path $StepsDir "$name.json"), ($res | ConvertTo-Json -Depth 6))
    return $res
}

$Only = @($Only | ForEach-Object { "$_" -split ',' } | ForEach-Object { $_.Trim() } | Where-Object { $_ })  # -File passes "a,b" as one string
$selected = @($steps | Where-Object { $Only.Count -eq 0 -or $Only -contains $_.name })
$suffix = $(if ($Tag) { "-$Tag" } else { '' })
$retry = @()
foreach ($s in $selected) {
    $r = Invoke-Step $s $suffix
    if ("$($r.status)" -like 'not run: memory*') { $retry += $s }
}
foreach ($s in $retry) {
    Write-Host "==> retry once (it was not run for memory): $($s.name)" -ForegroundColor Yellow
    $null = Invoke-Step $s $suffix
}
foreach ($n in 'orchestrator', 'inventory', 'payment', 'gateway') { try { Kill-Svc $n } catch {} }
Write-Host 'regression: done (summaries in docs\release\raw\steps\)'
