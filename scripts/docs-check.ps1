<#
.SYNOPSIS
  Task 34: check the README and the curated ADRs. Runs on Windows PowerShell 5.1 and on pwsh
  (Linux CI).

.DESCRIPTION
    .\scripts\docs-check.ps1            (CI: pwsh scripts/docs-check.ps1)

  D1  every relative link in README.md and docs/adr/*.md resolves to an existing file or folder,
      and a #fragment to an existing heading of that Markdown file.
  D2  the README's first screen says that the client is fictional and that payments are simulated.
  D3  every evidence reference exists:
      - a backticked path (with a slash) in README.md and docs/adr/*.md;
      - a backticked Go test name (TestXxx) as `func TestXxx(` in a Go test file;
      - a backticked Java test name (a long lowerCamel name) in a Java test file.
  D4  every mermaid block of the README is, byte for byte, one of the docs/diagrams/*.mmd sources.
  D5  every number in the README's evidence and performance tables appears in a raw file
      (scripts/release/check-numbers.mjs on the marked sections).
  Exit 1 on any failure.
#>
[CmdletBinding()]
param()
$ErrorActionPreference = 'Stop'
$Root = Split-Path $PSScriptRoot -Parent
$fails = 0
function Result([string]$id, [string]$title, [bool]$ok, [string]$detail) {
    if (-not $ok) { $script:fails++ }
    Write-Host ("{0} {1} {2}: {3}" -f $(if ($ok) { 'PASS' } else { 'FAIL' }), $id, $title, $detail)
}
function Read-Text([string]$p) { [System.IO.File]::ReadAllText($p).Replace("`r`n", "`n") }
function Slug([string]$h) {
    $s = $h.Trim().ToLowerInvariant() -replace '[^\p{L}\p{Nd}\s_-]', '' -replace '\s', '-'
    return $s
}
function Headings([string]$file) {
    @((Read-Text $file) -split "`n" | Where-Object { $_ -match '^#{1,6} ' } | ForEach-Object { Slug ($_ -replace '^#{1,6} ', '') })
}

$readme = Join-Path $Root 'README.md'
$adrDir = Join-Path (Join-Path $Root 'docs') 'adr'
$docs = @($readme) + @(Get-ChildItem $adrDir -Filter '*.md' | ForEach-Object { $_.FullName })
# Task 36: the release documents too (links and evidence references).
$relDir = Join-Path (Join-Path $Root 'docs') 'release'
$docs += @('RELEASE_NOTES.md', 'LIMITATIONS.md', 'scorecard.md', 'clean-checkout.md' | ForEach-Object { Join-Path $relDir $_ } | Where-Object { Test-Path $_ })

# D1 relative links
$bad = @(); $count = 0
foreach ($d in $docs) {
    $text = Read-Text $d
    $text = [regex]::Replace($text, '(?s)```.*?```', '')   # links inside code blocks are not links
    foreach ($m in [regex]::Matches($text, '\]\(([^)\s]+)\)')) {
        $target = $m.Groups[1].Value
        if ($target -match '^(https?:|mailto:)') { continue }
        $count++
        $path, $frag = $target -split '#', 2
        $base = Split-Path $d -Parent
        $full = if ($path) { [System.IO.Path]::GetFullPath((Join-Path $base $path)) } else { $d }
        if (-not (Test-Path $full)) { $bad += "$(Split-Path $d -Leaf): $target (missing)"; continue }
        if ($frag -and $full -like '*.md' -and -not ((Headings $full) -contains $frag)) { $bad += "$(Split-Path $d -Leaf): $target (no such heading)" }
    }
}
Result 'D1' 'relative links resolve' ($bad.Count -eq 0) $(if ($bad.Count) { $bad -join '; ' } else { "$count links in $($docs.Count) files" })

# D2 the first screen
$first = ((Read-Text $readme) -split "`n" | Select-Object -First 12) -join "`n"
$okFict = $first -match '(?i)the client is fictional'
$okSim = $first -match '(?i)payments are simulated'
Result 'D2' 'README first screen: fictional client, simulated payments' ($okFict -and $okSim) "fictional=$okFict simulated=$okSim"

# D3 evidence references
$goTests = @(Get-ChildItem (Join-Path $Root 'services') -Recurse -Filter '*_test.go' | ForEach-Object { $_.FullName })
$javaTests = @(Get-ChildItem (Join-Path $Root 'services/inventory/src/test') -Recurse -Filter '*.java' | ForEach-Object { $_.FullName })
$missing = @(); $checked = 0
foreach ($d in $docs) {
    foreach ($m in [regex]::Matches((Read-Text $d), '`([^`\s]+)`')) {
        $tok = $m.Groups[1].Value
        if ($tok -cmatch '^Test[A-Z][A-Za-z0-9_]+$') {
            $checked++
            if (-not (Select-String -Path $goTests -SimpleMatch "func $tok(" -Quiet)) { $missing += "$tok (Go test)" }
        } elseif ($tok -cmatch '^[a-z][a-z0-9]+[A-Z][A-Za-z0-9]{15,}$') {
            $checked++
            if (-not (Select-String -Path $javaTests -SimpleMatch "void $tok(" -Quiet)) { $missing += "$tok (Java test)" }
        } elseif ($tok -match '/' -and $tok -notmatch '^(https?:|/)' -and $tok -notmatch '[<>{}*$=]' -and $tok -notmatch '(^|/)(node_modules|dist|target|backups|.run)(/|$)' -and $tok -match '^(docs|scripts|services|contracts|ops|db|perf|\.github)/') {
            $checked++
            if (-not (Test-Path (Join-Path $Root $tok))) { $missing += "$tok (path)" }
        }
    }
}
Result 'D3' 'evidence paths and test names exist' ($missing.Count -eq 0) $(if ($missing.Count) { $missing -join '; ' } else { "$checked references" })

# D4 README diagrams = the sources
$sources = @(Get-ChildItem (Join-Path (Join-Path $Root 'docs') 'diagrams') -Filter '*.mmd' | ForEach-Object { (Read-Text $_.FullName).Trim() })
$blocks = @([regex]::Matches((Read-Text $readme), '(?s)```mermaid\n(.*?)```') | ForEach-Object { $_.Groups[1].Value.Trim() })
$unmatched = @($blocks | Where-Object { $sources -notcontains $_ })
Result 'D4' 'README mermaid blocks match docs/diagrams' ($blocks.Count -gt 0 -and $unmatched.Count -eq 0) "$($blocks.Count) blocks, $($sources.Count) sources, $($unmatched.Count) unmatched"

# D5 numbers in the evidence and performance tables
$tmp = Join-Path ([System.IO.Path]::GetTempPath()) ('docs-check-' + [guid]::NewGuid().ToString('N').Substring(0, 8) + '.md')
$text = Read-Text $readme
$sections = foreach ($n in 'evidence', 'perf') {
    $m = [regex]::Match($text, "(?s)<!-- ${n}:start -->(.*?)<!-- ${n}:end -->")
    if (-not $m.Success) { Result 'D5' "section $n" $false 'markers missing'; continue }
    $m.Groups[1].Value
}
[System.IO.File]::WriteAllText($tmp, ($sections -join "`n`n"))
$raw = @('docs/release/raw', 'docs/perf/raw') | ForEach-Object { Join-Path $Root $_ }
$out = & node (Join-Path $Root 'scripts/release/check-numbers.mjs') $tmp @raw 2>&1
$code = $LASTEXITCODE
Remove-Item $tmp -ErrorAction SilentlyContinue
Result 'D5' 'README evidence numbers are in raw files' ($code -eq 0) ((@($out) | Select-Object -Last 1) -replace [regex]::Escape($tmp), 'README sections')

# D6 docs/demo.md (Task 35): every link and path exists, and every backticked function name
# `name()` is defined in a service source file (Go func, Java/TypeScript/JavaScript method).
$demo = Join-Path (Join-Path $Root 'docs') 'demo.md'
if (Test-Path $demo) {
    $dt = Read-Text $demo
    $probs = @(); $n = 0
    foreach ($m in [regex]::Matches(([regex]::Replace($dt, '(?s)```.*?```', '')), '\]\(([^)\s]+)\)')) {
        $target = $m.Groups[1].Value
        if ($target -match '^(https?:|mailto:)') { continue }
        $n++
        $path, $frag = $target -split '#', 2
        $full = [System.IO.Path]::GetFullPath((Join-Path (Split-Path $demo -Parent) $path))
        if (-not (Test-Path $full)) { $probs += "$target (missing)" }
        elseif ($frag -and $full -like '*.md' -and -not ((Headings $full) -contains $frag)) { $probs += "$target (no such heading)" }
    }
    $src = @(Get-ChildItem (Join-Path $Root 'services') -Recurse -File -Include '*.go', '*.java', '*.ts', '*.js' |
        Where-Object { $_.FullName -notmatch '[\\/](node_modules|dist|target|test)[\\/]' -and $_.Name -notmatch '(_test\.go|\.spec\.ts|\.test\.js)$' } | ForEach-Object { $_.FullName })
    foreach ($m in [regex]::Matches($dt, '`([A-Za-z_][A-Za-z0-9_]*)\(\)`')) {
        $fn = $m.Groups[1].Value
        $n++
        $pat = "(func\s+(\([^)]*\)\s*)?$fn\(|(public|private|protected|static|final|void|boolean|int|long|String|Optional<[^>]+>|List<[^>]+>|[A-Z][A-Za-z0-9]*)\s+$fn\s*\(|function\s+$fn\s*\(|\b$fn\s*\([^)]*\)\s*\{)"
        if (-not (Select-String -Path $src -Pattern $pat -Quiet)) { $probs += "$fn() (no definition)" }
    }
    foreach ($m in [regex]::Matches($dt, '`((docs|scripts|services|ops)/[^`\s]+)`')) {
        $n++
        if (-not (Test-Path (Join-Path $Root $m.Groups[1].Value))) { $probs += "$($m.Groups[1].Value) (path)" }
    }
    Result 'D6' 'demo.md paths, links and function names exist' ($probs.Count -eq 0) $(if ($probs.Count) { $probs -join '; ' } else { "$n references" })
}

Write-Host "docs-check: $(if ($fails) { "FAIL ($fails)" } else { 'PASS' })"
exit $(if ($fails) { 1 } else { 0 })
