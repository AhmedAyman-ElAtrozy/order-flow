<#
.SYNOPSIS
  Task 25 (G): dependency vulnerability checks, raw output kept in -OutDir.
    gateway, adapter   npm audit --omit=dev --json        (npm registry advisory database)
    orchestrator       govulncheck -json ./...             (Go vulnerability database; reachability-aware)
    inventory          ./mvnw -q dependency:tree           (versions ONLY: no Maven vulnerability
                                                            scanner is run, see docs/security-checklist.md)
  Exit 1 if npm audit reports a high/critical advisory or govulncheck reports a vulnerability
  that is reachable from our code (a "finding" in its output).
  Windows PowerShell 5.1, ASCII only.
#>
[CmdletBinding()]
param([Parameter(Mandatory = $true)][string]$OutDir)

$ErrorActionPreference = 'Continue'
$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$bad = 0

foreach ($svc in @('api-identity', 'payment-adapter')) {
    Push-Location (Join-Path $Root "services\$svc")
    try {
        $json = & npm audit --omit=dev --json 2>$null
        $text = ($json -join "`n")
        [System.IO.File]::WriteAllText((Join-Path $OutDir "npm-audit-$svc.json"), $text)
        $v = ($text | ConvertFrom-Json).metadata.vulnerabilities
        Write-Host ("    npm audit {0}: info {1}, low {2}, moderate {3}, high {4}, critical {5}" -f $svc, $v.info, $v.low, $v.moderate, $v.high, $v.critical)
        if ([int]$v.high + [int]$v.critical -gt 0) { $bad++ }
    } finally { Pop-Location }
}

$gv = Join-Path (& go env GOPATH) 'bin\govulncheck.exe'
if (-not (Test-Path $gv)) {
    Write-Host '    govulncheck not installed: go install golang.org/x/vuln/cmd/govulncheck@latest' -ForegroundColor Red
    $bad++
} else {
    Push-Location (Join-Path $Root 'services\order-orchestrator')
    try {
        $out = & $gv -json ./... 2>&1
        $text = ($out -join "`n")
        # keep the file free of local absolute paths (the module root and the Go cache)
        foreach ($pair in @(@($Root, '<repo>'), @((& go env GOMODCACHE), '<gomodcache>'), @((& go env GOROOT), '<goroot>'))) {
            $escaped = $pair[0].Replace('\', '\\')
            $text = $text.Replace($escaped, $pair[1]).Replace($pair[0], $pair[1])
        }
        [System.IO.File]::WriteAllText((Join-Path $OutDir 'govulncheck-orchestrator.json'), $text)
        $findings = @($out | Select-String -Pattern '"finding"').Count
        $osvs = @($out | Select-String -Pattern '"osv"').Count
        Write-Host "    govulncheck orchestrator: $osvs advisories in the module graph, $findings finding records (reachable or imported)"
        & $gv ./... 2>&1 | Tee-Object -Variable txt | Out-Null
        $tt = ($txt -join "`n").Replace($Root, '<repo>')
        [System.IO.File]::WriteAllText((Join-Path $OutDir 'govulncheck-orchestrator.txt'), $tt)
        if ($LASTEXITCODE -eq 3) { $bad++ }   # 3 = vulnerabilities found that affect the code
    } finally { Pop-Location }
}

. (Join-Path $Root 'scripts\lib\services.ps1')
$jdk = Find-Jdk21
$saved = $env:JAVA_HOME; $savedPath = $env:PATH
$env:JAVA_HOME = $jdk; $env:PATH = (Join-Path $jdk 'bin') + ';' + $env:PATH
Push-Location (Join-Path $Root 'services\inventory')
try {
    $tree = Join-Path $OutDir 'maven-dependency-tree-inventory.txt'
    & .\mvnw.cmd -B -ntp -q dependency:tree "-DoutputFile=$tree" 2>&1 | Out-Null
    if (Test-Path $tree) {
        $n = @(Get-Content $tree | Where-Object { $_ -match ':(compile|runtime)' }).Count
        Write-Host "    maven dependency:tree inventory: $n compile/runtime artifacts listed (no vulnerability scanner run)"
    } else { Write-Host '    maven dependency:tree failed' -ForegroundColor Red; $bad++ }
} finally { Pop-Location; $env:JAVA_HOME = $saved; $env:PATH = $savedPath }

exit $(if ($bad -gt 0) { 1 } else { 0 })
