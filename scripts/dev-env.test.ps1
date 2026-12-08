# Regression test for D-79: dev.ps1's env helpers must return ONE hashtable.
#
# Ensure-Env runs `node init-env.mjs`, which prints a status line. In PowerShell every uncaptured
# output of a function becomes part of its return value, so that line made Read-DevEnv return
# @(<string>, <hashtable>). $dotenv['INVENTORY_DB_PASSWORD'] on that array is empty, so
# `dev.ps1 test-inventory` (and every other Set-*Env caller) ran without the DB password.
#
# The test loads only the helper functions from dev.ps1 (through the parser, so dev.ps1's own
# command switch never runs) and checks what they return. It lives next to dev.ps1 so the
# functions find init-env.mjs the same way. Run: pwsh scripts/dev-env.test.ps1 (CI: docs job).
$ErrorActionPreference = 'Stop'
$devPs1 = Join-Path $PSScriptRoot 'dev.ps1'
$Root = Split-Path -Parent $PSScriptRoot

$ast = [System.Management.Automation.Language.Parser]::ParseFile($devPs1, [ref]$null, [ref]$null)
foreach ($name in 'Ensure-Env', 'Read-DotEnv', 'Read-DevEnv') {
    $fn = $ast.Find({ param($n) $n -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $n.Name -eq $name }, $true)
    if (-not $fn) { throw "dev.ps1 has no function $name" }
    # A script block built from text has no $PSScriptRoot: put dev.ps1's folder in literally.
    . ([scriptblock]::Create($fn.Extent.Text.Replace('$PSScriptRoot', "'$PSScriptRoot'")))
}

$failed = 0
function Check([string]$what, [bool]$ok, [string]$detail) {
    if ($ok) { Write-Host "[PASS] $what" } else { Write-Host "[FAIL] $what ($detail)"; $script:failed++ }
}

$out = @(Ensure-Env)
Check 'Ensure-Env returns nothing (its node output goes to the host, not the pipeline)' ($out.Count -eq 0) "returned $($out.Count) object(s)"

$dotenv = Read-DevEnv
Check 'Read-DevEnv returns one hashtable' ($dotenv -is [hashtable]) "returned $(if ($null -eq $dotenv) { 'null' } else { $dotenv.GetType().Name })"
$pw = if ($dotenv -is [hashtable]) { $dotenv['INVENTORY_DB_PASSWORD'] } else { $null }
Check 'Read-DevEnv gives INVENTORY_DB_PASSWORD from .env (not empty)' (-not [string]::IsNullOrEmpty($pw)) 'empty'
$port = if ($dotenv -is [hashtable]) { $dotenv['POSTGRES_HOST_PORT'] } else { $null }
Check 'Read-DevEnv gives POSTGRES_HOST_PORT' (-not [string]::IsNullOrEmpty($port)) 'empty'

if ($failed) { Write-Host "dev-env.test: $failed check(s) FAILED"; exit 1 }
Write-Host 'dev-env.test: all checks PASS'
