<#
.SYNOPSIS
  Checks the scenario runner's guards against a real gateway process (cheapest service).

.DESCRIPTION
    .\scripts\test-scenario-runner.ps1

  1. Start-Svc refuses a second copy, naming the PID it found in the PID file.
  2. A stale PID file (PID of a live process with another name) is removed, never killed,
     and the service starts.
  3. Wait-HookExit on a service whose hook never fires: the service is killed by its PID
     file and the run aborts with "HOOKTIMEOUT: hook did not fire within N s".
  The gateway is stopped by its PID file at the end. Needs the compose stack (Postgres,
  Redis) and a built gateway (kill-restart.ps1 build).
#>
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib\services.ps1')

# Wait-HookExit lives in scenarios.ps1 (which runs its matrix when loaded): take only that function.
$ast = [System.Management.Automation.Language.Parser]::ParseFile((Join-Path $PSScriptRoot 'scenarios.ps1'), [ref]$null, [ref]$null)
$fn = $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -eq 'Wait-HookExit' }, $true) | Select-Object -First 1
if (-not $fn) { throw 'Wait-HookExit not found in scenarios.ps1' }
Invoke-Expression $fn.Extent.Text

$fail = 0
function Check([string]$what, [bool]$ok, [string]$detail) {
    $c = if ($ok) { 'Green' } else { 'Red' }
    Write-Host ("{0} {1}: {2}" -f $(if ($ok) { 'PASS' } else { 'FAIL' }), $what, $detail) -ForegroundColor $c
    if (-not $ok) { $script:fail++ }
}

if (Get-SvcProcess 'gateway') { throw 'gateway already running; stop it first (kill-restart.ps1 kill gateway)' }
try {
    # 2. stale PID file: this PowerShell's own PID (alive, but not a node process)
    Set-Content -Path (Pid-File 'gateway') -Value $PID -Encoding ascii
    $p = Start-Svc 'gateway'
    Check 'stale PID file ignored, service started' ($p.Id -ne $PID -and (Get-Process -Id $PID -ErrorAction SilentlyContinue)) "own pid $PID untouched, gateway pid $($p.Id)"

    # 1. second copy refused, PID named
    $msg = ''
    try { Start-Svc 'gateway' | Out-Null } catch { $msg = "$_" }
    Check 'second copy refused with PID' ($msg -like "*holds pid $($p.Id)*refusing*") $msg

    # 3. hook never fires (the gateway has none): killed by PID file, HOOKTIMEOUT thrown
    $msg = ''
    try { Wait-HookExit 'gateway' 3 | Out-Null } catch { $msg = "$_" }
    $gone = -not (Get-Process -Id $p.Id -ErrorAction SilentlyContinue)
    Check 'hook timeout kills by PID and fails the run' ($msg -eq 'HOOKTIMEOUT: hook did not fire within 3 s (gateway)' -and $gone -and -not (Test-Path (Pid-File 'gateway'))) "$msg; process gone=$gone"
} finally {
    Kill-Svc 'gateway'
}
if ($fail -eq 0) { Write-Host 'RUNNER GUARDS: PASS' -ForegroundColor Green; exit 0 }
Write-Host "RUNNER GUARDS: FAIL ($fail)" -ForegroundColor Red
exit 1
