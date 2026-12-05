<#
.SYNOPSIS
  Week 4 demo: the payment story across all four services in a few minutes. Runs the
  end-to-end suite's most telling scenarios through the public gateway and prints what
  each one proved:

    E1  happy path: reserved, paid, CONFIRMED, Inventory COMMITTED, one charge
    E3  payment declined: CANCELLED (PAYMENT_FAILED), stock released exactly once
    E5  customer cancels while the payment is pending, the payment then succeeds: the
        cancel is NOT executed (money moved), the order is CONFIRMED and listed as
        CANCEL_AFTER_CHARGE in /admin/exceptions, stock committed
    E7  the adapter answers too late (timeout): PAYMENT_UNKNOWN, then the reconciler's
        GET finds the charge and confirms; one charge
    E8  a duplicate callback (200, no effect), a forged one and a stale one (401)

.DESCRIPTION
    .\scripts\dev.ps1 demo-e2e     # or: .\scripts\demo-e2e.ps1 [-SkipBuild]

  It starts and stops the services itself (scripts\e2e.ps1 does the work), then
  checks the invariants I1-I8 for the orders it created. The full suite is
  .\scripts\dev.ps1 e2e.
#>
[CmdletBinding()]
param([switch]$SkipBuild)

$e2e = Join-Path $PSScriptRoot 'e2e.ps1'
if ($SkipBuild) { & $e2e -SkipBuild -Scenarios E1, E3, E5, E7, E8 } else { & $e2e -Scenarios E1, E3, E5, E7, E8 }
exit $LASTEXITCODE
