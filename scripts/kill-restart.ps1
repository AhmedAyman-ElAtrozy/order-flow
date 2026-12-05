<#
.SYNOPSIS
  Start, kill and restart OrderFlow services by their PID file (Task 18).

.DESCRIPTION
    .\scripts\kill-restart.ps1 build                       # inventory jar, orchestrator exe (-tags testhooks), gateway dist
    .\scripts\kill-restart.ps1 start inventory             # PID -> .run\inventory.pid, log -> .run\inventory.log
    .\scripts\kill-restart.ps1 start inventory -Props inventory.test.fail-after-commit=true,inventory.test.fail-after-commit-mode=halt
    .\scripts\kill-restart.ps1 start orchestrator -Env ORCHESTRATOR_TEST_HALT_AFTER_DB_COMMIT=1
    .\scripts\kill-restart.ps1 kill orchestrator           # TerminateProcess on that PID only (kill -9)
    .\scripts\kill-restart.ps1 restart inventory           # kill, then start (no hooks)
    .\scripts\kill-restart.ps1 status
    .\scripts\kill-restart.ps1 start payment -Env PAYMENT_ENABLE_TEST_API=true
    .\scripts\kill-restart.ps1 start orchestrator -Env PAYMENT_INITIATOR_ENABLED=true
    .\scripts\kill-restart.ps1 kill all

  Services: inventory (java -jar, test profile, port 8081), orchestrator
  (.run\orchestrator.exe, 8080), gateway (node dist/main.js, 3000), payment
  (node services/payment-adapter/src/main.js, 8083; Task 20).
  A kill only ever targets the PID in .run\<name>.pid, after checking that the
  process name still matches. It never kills processes by name.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('build', 'start', 'kill', 'restart', 'status')]
    [string]$Action,
    [Parameter(Position = 1)]
    [ValidateSet('inventory', 'orchestrator', 'gateway', 'payment', 'all')]
    [string]$Service = 'all',
    [string[]]$Env = @(),
    [string[]]$Props = @()
)

$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib\services.ps1')

$names = if ($Service -eq 'all') { @('inventory', 'orchestrator', 'gateway', 'payment') } else { @($Service) }
$extra = @{}
foreach ($e in $Env) { $i = $e.IndexOf('='); if ($i -gt 0) { $extra[$e.Substring(0, $i)] = $e.Substring($i + 1) } }

switch ($Action) {
    'build' { Build-Services }
    'start' { foreach ($n in $names) { Start-Svc $n $extra $Props | Out-Null } }
    'kill' { foreach ($n in ($names | Sort-Object -Descending)) { Kill-Svc $n } }
    'restart' { foreach ($n in $names) { Kill-Svc $n; Start-Svc $n $extra $Props | Out-Null } }
    'status' {
        foreach ($n in @('inventory', 'orchestrator', 'gateway', 'payment')) {
            $p = Get-SvcProcess $n
            if ($p) { Write-Host ("{0,-13} running pid {1}" -f $n, $p.Id) } else { Write-Host ("{0,-13} stopped" -f $n) }
        }
    }
}
