<#
.SYNOPSIS
  Tests that a perf harness crash cannot look like a run (Task 38 finding).

.DESCRIPTION
    powershell.exe -NoProfile -File scripts\perf\test-harness-guards.ps1
  Task 38 L5 run 1 died at perf.ps1's scrub-summary call with the PowerShell console-title error
  (0xE9, SetConsoleWindowTitle). Its level file had no status, and the driver printed
  "status: undefined". This checks:
    1-4  Invoke-NativeStep (scripts\lib\native-step.ps1): a console-title error is retried and the
         step then succeeds; a persistent one is rethrown; any other error is rethrown at once; a
         native exit code is returned.
    5    status-of.mjs: a level file without a status is "no result", never "undefined".
    6    capacity.mjs check on the real crashed file (attempt 2, L5 run 1) says "no result" and
         never prints "undefined".
    7    perf.ps1 turns a harness error into a "no result: harness error" status.
  Exit 1 if any check fails.
#>
$ErrorActionPreference = 'Stop'
$root = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
. (Join-Path $root 'scripts\lib\native-step.ps1')
$bad = 0
function Check([string]$name, [bool]$ok, [string]$detail = '') {
    if ($ok) { Write-Host "  [PASS] $name" -ForegroundColor Green }
    else { Write-Host "  [FAIL] $name $detail" -ForegroundColor Red; $script:bad++ }
}
function New-TitleError {
    $ex = New-Object System.Management.Automation.Host.HostException('The Win32 internal error "No process is on the other end of the pipe" 0xE9 occurred while setting the console window title.')
    return New-Object System.Management.Automation.ErrorRecord($ex, 'SetConsoleWindowTitle', 'ResourceUnavailable', $null)
}

# 1) one console-title error, then success: retried, output echoed, exit code returned
$script:calls = 0
function Fake-TitleOnce { $script:calls++; if ($script:calls -eq 1) { throw (New-TitleError) }; 'scrub ok'; $global:LASTEXITCODE = 0 }
$code = Invoke-NativeStep 'test step' 'Fake-TitleOnce' @() 6>$null
Check '1 a console-title error is retried and the step then succeeds' ($code -eq 0 -and $script:calls -eq 2) "calls=$($script:calls) code=$code"

# 2) the error every time: rethrown after -Tries
$script:calls = 0
function Fake-TitleAlways { $script:calls++; throw (New-TitleError) }
$thrown = $null
try { Invoke-NativeStep 'test step' 'Fake-TitleAlways' @() -Tries 3 6>$null | Out-Null } catch { $thrown = $_ }
Check '2 a persistent console-title error is rethrown (no silent pass)' ($thrown -and (Test-ConsoleTitleError $thrown) -and $script:calls -eq 3) "calls=$($script:calls)"

# 3) any other error: rethrown at once, never retried
$script:calls = 0
function Fake-OtherError { $script:calls++; throw 'disk full' }
$thrown = $null
try { Invoke-NativeStep 'test step' 'Fake-OtherError' @() 6>$null | Out-Null } catch { $thrown = $_ }
Check '3 another error is rethrown at once' ($thrown -and "$thrown" -match 'disk full' -and $script:calls -eq 1) "calls=$($script:calls)"

# 4) a real native command: its exit code comes back
$code = Invoke-NativeStep 'cmd exit 3' 'cmd.exe' @('/c', 'exit 3') 6>$null
Check '4 a native exit code is returned' ($code -eq 3) "code=$code"

# 5) status-of.mjs (one node process: node starts slowly on this machine)
$tmp = Join-Path $env:TEMP ('perf-guard-' + [guid]::NewGuid().ToString('N').Substring(0, 8))
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
    [System.IO.File]::WriteAllText((Join-Path $tmp 'nostatus.json'), '{"label":"x","rate":5}')
    [System.IO.File]::WriteAllText((Join-Path $tmp 'ran.json'), '{"label":"x","rate":5,"status":"ran"}')
    [System.IO.File]::WriteAllText((Join-Path $tmp 'broken.json'), '{"label":')
    $js = "import('file:///' + process.argv[1].replace(/\\/g, '/')).then(({ statusOfFile }) => { for (const f of ['nostatus', 'ran', 'broken', 'missing']) console.log(f + '=' + statusOfFile(process.argv[2] + '/' + f + '.json')); })"
    $lines = @(& node -e $js (Join-Path $root 'scripts\perf\status-of.mjs') $tmp)
    $m = @{}; foreach ($l in $lines) { $k, $val = $l -split '=', 2; $m[$k] = $val }
    Check '5a no status -> "no result"' ("$($m['nostatus'])" -like 'no result:*') $m['nostatus']
    Check '5b status ran -> "ran"' ($m['ran'] -eq 'ran') $m['ran']
    Check '5c not JSON -> "no result"' ("$($m['broken'])" -like 'no result:*') $m['broken']
    Check '5d no file -> "no result: no level file"' ($m['missing'] -eq 'no result: no level file') $m['missing']
    Check '5e "undefined" is never printed' (-not ($lines -match 'undefined')) ($lines -join ' | ')
} finally { Remove-Item -Recurse -Force $tmp }

# 6) capacity.mjs on the real crashed level file (Task 38 attempt 2, L5 run 1)
$a2 = 'capacity-attempt2-floor1000'
if (Test-Path (Join-Path $root "docs\perf\raw\$a2\capacity-2026-12-14-run1\L05.json")) {
    $out = @(& node (Join-Path $root 'scripts\perf\capacity.mjs') check 5 "$a2/capacity-2026-12-14-run1" "$a2/capacity-2026-12-14-run2")
    Check '6a capacity.mjs reports the crashed run as "no result"' (@($out -match 'capacity-2026-12-14-run1: no result').Count -eq 1) ($out -join ' | ')
    Check '6b capacity.mjs never prints "undefined"' (-not ($out -match 'undefined')) ($out -join ' | ')
} else { Check '6 the archived crashed level file exists' $false "docs\perf\raw\$a2\capacity-2026-12-14-run1\L05.json" }

# 7) perf.ps1: a harness error inside a level becomes a "no result" status in the level file
$perf = Get-Content (Join-Path $root 'scripts\perf.ps1') -Raw
Check '7a perf.ps1 catches a level error as "no result: harness error"' ($perf -match '\}\s*catch\s*\{[^}]*\$result\.status\s*=\s*"no result: harness error')
Check '7b perf.ps1 runs scrub-summary through Invoke-NativeStep' ($perf -match "Invoke-NativeStep 'scrub-summary'")
Check '7c no bare "& node" call is left in perf.ps1' (-not ($perf -match '(?m)^\s*& node '))

# 8) disk guard (Task 38 rerun): under -MinDiskFreeGB on C: a level is "not run: disk" and the climb stops
Check '8a perf.ps1 refuses a level under the disk floor and stops the climb' ($perf -match '"not run: disk \(\$\(\$result\.diskAtStart\.cFreeGB\) GB free\)"[\s\S]{0,300}?\bbreak\b')
Check '8b perf.ps1 records C: free space and the Docker disk size before and after' ($perf -match '\$result\.diskAtStart = DiskInfo' -and $perf -match '\$result\.diskAtEnd = DiskInfo')
$drv = Get-Content (Join-Path $root 'scripts\perf\capacity-driver.sh') -Raw
Check '8c the driver stops on "not run: disk"' ($drv -match '"not run: disk"\*\) echo "STOP:')

if ($bad -eq 0) { Write-Host 'HARNESS GUARDS: PASS' -ForegroundColor Green; exit 0 }
Write-Host "HARNESS GUARDS: FAIL ($bad)" -ForegroundColor Red
exit 1
