<#
.SYNOPSIS
  Task 33: run every command block of docs/runbook.md marked with <!-- runbook-test --> in order,
  against the running stack, and report PASS/FAIL per block.

.DESCRIPTION
    docker compose up -d --wait
    node scripts/smoke.mjs                  # gives the admin tests a CONFIRMED order
    .\scripts\runbook-test.ps1 [-Doc docs\runbook.md] [-Out docs\release\raw\runbook-test] [-TimeoutSec 300]

  A marked block is the first fenced ```powershell block after the marker line.
  - Each block runs in its own powershell.exe from the repository root, with
    $ErrorActionPreference = 'Stop', so a failing cmdlet or an explicit `throw` fails it, and the
    exit code is the block's.
  - The blocks only read, or clean up after themselves (the runbook says how).
  - Output: <Out>\runbook-test.json and one <Out>\block-<n>.txt per block.
  - Exit 1 if any block fails.
#>
[CmdletBinding()]
param(
    [string]$Doc = 'docs\runbook.md',
    [string]$Out = 'docs\release\raw\runbook-test',
    [int]$TimeoutSec = 300
)
$ErrorActionPreference = 'Stop'
$Root = Split-Path $PSScriptRoot -Parent
$docPath = Join-Path $Root $Doc
$outDir = Join-Path $Root $Out
New-Item -ItemType Directory -Force $outDir | Out-Null

# Extract the marked blocks with the heading they sit under.
$lines = [System.IO.File]::ReadAllLines($docPath)
$blocks = New-Object System.Collections.ArrayList
$heading = ''
for ($i = 0; $i -lt $lines.Count; $i++) {
    if ($lines[$i] -match '^#{2,3} (.+)$') { $heading = $Matches[1] }
    if ($lines[$i].Trim() -ne '<!-- runbook-test -->') { continue }
    $j = $i + 1
    while ($j -lt $lines.Count -and $lines[$j].Trim() -eq '') { $j++ }
    if ($j -ge $lines.Count -or $lines[$j] -notmatch '^```powershell\s*$') { throw "marker at line $($i + 1) is not followed by a powershell block" }
    $body = New-Object System.Collections.ArrayList
    $k = $j + 1
    while ($k -lt $lines.Count -and $lines[$k] -notmatch '^```\s*$') { [void]$body.Add($lines[$k]); $k++ }
    [void]$blocks.Add([pscustomobject]@{ n = $blocks.Count + 1; line = $j + 1; heading = $heading; code = ($body -join "`r`n") })
    $i = $k
}
Write-Host "runbook-test: $($blocks.Count) marked blocks in $Doc"

$results = @()
foreach ($b in $blocks) {
    $script = Join-Path ([System.IO.Path]::GetTempPath()) ("runbook-block-$($b.n)-" + [guid]::NewGuid().ToString('N').Substring(0, 6) + '.ps1')
    [System.IO.File]::WriteAllText($script, "`$ErrorActionPreference = 'Stop'`r`nSet-Location '$Root'`r`n$($b.code)`r`n", [System.Text.Encoding]::UTF8)
    $log = Join-Path $outDir ("block-{0:D2}.txt" -f $b.n)
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = 'cmd.exe'
    $psi.Arguments = "/d /c powershell.exe -NoProfile -ExecutionPolicy Bypass -File `"$script`" > `"$log`" 2>&1 < NUL"
    $psi.WorkingDirectory = $Root
    $psi.UseShellExecute = $false
    $psi.CreateNoWindow = $true
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $p = [System.Diagnostics.Process]::Start($psi)
    $done = $p.WaitForExit($TimeoutSec * 1000)
    $sw.Stop()
    if (-not $done) { try { $p.Kill() } catch {} }
    $code = if ($done) { $p.ExitCode } else { -1 }
    Remove-Item $script -ErrorAction SilentlyContinue
    $status = if (-not $done) { "FAIL (timeout ${TimeoutSec} s)" } elseif ($code -eq 0) { 'PASS' } else { "FAIL (exit $code)" }
    $results += [ordered]@{ block = $b.n; docLine = $b.line; section = $b.heading; status = $status; seconds = [math]::Round($sw.Elapsed.TotalSeconds, 1); output = ('raw: ' + (Split-Path $log -Leaf)) }
    $color = if ($status -eq 'PASS') { 'Green' } else { 'Red' }
    Write-Host ("{0,2} {1,-6} line {2,4}  {3}" -f $b.n, ($status -split ' ')[0], $b.line, $b.heading) -ForegroundColor $color
    if ($status -ne 'PASS') { Get-Content $log -Tail 8 | ForEach-Object { Write-Host "      $_" } }
}
$failed = @($results | Where-Object { $_.status -ne 'PASS' }).Count
[System.IO.File]::WriteAllText((Join-Path $outDir 'runbook-test.json'), (@{ doc = $Doc; ranAt = (Get-Date).ToUniversalTime().ToString('o'); blocks = $results; failed = $failed } | ConvertTo-Json -Depth 5))
Write-Host "runbook-test: $($results.Count - $failed) PASS, $failed FAIL"
exit $(if ($failed) { 1 } else { 0 })
