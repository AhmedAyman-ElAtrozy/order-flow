<#
.SYNOPSIS
  Task 33: backup and restore drill. Back up the four schemas, WIPE them, restore from the backup
  files, then prove nothing changed: row counts and checksums per table, and the invariants of
  existing runs before and after.

.DESCRIPTION
    .\scripts\release\restore-drill.ps1 -Prefixes SKU-E2E-BFB4-,SKU-F6R31-85E1-

  - Run it with NO OrderFlow service running: a writer during the drill would make the
    before/after comparison meaningless. The script refuses if a service container or a
    PID-file process is up.
  - The backup is `pg_dump -Fc -n <schema>` inside the Postgres container, copied to the host
    (backups\drill-<stamp>\, git-ignored). The restore uses the HOST copies, copied back in, so it
    proves the files on disk are enough.
  - Raw output: docs\release\raw\restore-drill\ (drill.log, counts-before.txt, counts-after.txt,
    invariants-*.txt).
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)][string[]]$Prefixes,
    [string]$Out = 'docs\release\raw\restore-drill'
)
$ErrorActionPreference = 'Stop'
$Root = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
. (Join-Path $Root 'scripts\lib\services.ps1')
$Prefixes = @($Prefixes | ForEach-Object { "$_" -split ',' } | ForEach-Object { $_.Trim() } | Where-Object { $_ })
$outDir = Join-Path $Root $Out
New-Item -ItemType Directory -Force $outDir | Out-Null
$log = Join-Path $outDir 'drill.log'
[System.IO.File]::WriteAllText($log, '')
function Note([string]$m) { $line = "$((Get-Date).ToUniversalTime().ToString('HH:mm:ss')) $m"; Add-Content -Path $log -Value $line; Write-Host $line }
$dev = Get-DevEnv
$admin = $dev['POSTGRES_ADMIN_USER']
$schemas = 'identity', 'orders', 'inventory', 'payments'
Push-Location $Root

function Pg([string[]]$a) {
    $ErrorActionPreference = 'Continue'
    $o = & docker compose exec -T postgres @a 2>&1
    $c = $LASTEXITCODE
    $ErrorActionPreference = 'Stop'
    return [pscustomobject]@{ code = $c; out = @($o | ForEach-Object { "$_" }) }
}
function Snapshot([string]$file) {
    $tables = (Pg @('psql', '-U', $admin, '-d', 'orderflow', '-Atc', "SELECT table_schema || '.' || table_name FROM information_schema.tables WHERE table_schema IN ('identity','orders','inventory','payments') AND table_type = 'BASE TABLE' ORDER BY 1;")).out | Where-Object { $_ }
    $sql = ($tables | ForEach-Object { "SELECT '$_' AS t, count(*) AS n, md5(coalesce(string_agg(md5(x::text), '' ORDER BY md5(x::text)), '')) AS h FROM $_ x" }) -join ' UNION ALL '
    $r = Pg @('psql', '-U', $admin, '-d', 'orderflow', '-Atc', "$sql ORDER BY 1;")
    if ($r.code -ne 0) { throw "snapshot failed: $($r.out -join ' ')" }
    [System.IO.File]::WriteAllLines($file, [string[]]$r.out)
    return $r.out
}
function Invariants([string]$tag) {
    $all = $true
    foreach ($p in $Prefixes) {
        $f = Join-Path $outDir ("invariants-$tag-" + $p.TrimEnd('-') + '.txt')
        $ErrorActionPreference = 'Continue'
        # through cmd, so the file is the console's bytes (UTF-8 under chcp 65001), not UTF-16
        & cmd /d /c "chcp 65001 >nul & powershell.exe -NoProfile -ExecutionPolicy Bypass -File `"$(Join-Path $Root 'scripts\check-invariants.ps1')`" -Prefix $p > `"$f`" 2>&1 < NUL"
        $c = $LASTEXITCODE
        $ErrorActionPreference = 'Stop'
        Note "invariants $tag $p -> $(if ($c -eq 0) { 'PASS' } else { "FAIL (exit $c)" })"
        if ($c -ne 0) { $all = $false }
    }
    return $all
}

try {
    $running = @(& docker compose ps --services --status running 2>$null | Where-Object { $_ -in 'api-identity', 'order-orchestrator', 'inventory', 'payment-adapter' })
    $pids = @(foreach ($n in 'orchestrator', 'inventory', 'payment', 'gateway') { if (Get-SvcProcess $n) { $n } })
    if ($running.Count -or $pids.Count) { throw "stop the services first: containers [$($running -join ',')], host processes [$($pids -join ',')]" }
    Note "drill start; schemas $($schemas -join ', '); prefixes $($Prefixes -join ', ')"

    $okBefore = Invariants 'before'
    $before = Snapshot (Join-Path $outDir 'counts-before.txt')
    Note "snapshot before: $($before.Count) tables"

    $stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
    $bdir = Join-Path $Root "backups\drill-$stamp"
    New-Item -ItemType Directory -Force $bdir | Out-Null
    foreach ($s in $schemas) {
        $r = Pg @('pg_dump', '-U', $admin, '-d', 'orderflow', '-n', $s, '-Fc', '-f', "/tmp/$s.dump")
        if ($r.code -ne 0) { throw "pg_dump $s failed: $($r.out -join ' ')" }
        $ErrorActionPreference = 'Continue'; & docker compose cp "postgres:/tmp/$s.dump" (Join-Path $bdir "$s.dump") 2>$null | Out-Null; $ErrorActionPreference = 'Stop'
        if ($LASTEXITCODE -ne 0) { throw "copy $s failed" }
        $len = (Get-Item (Join-Path $bdir "$s.dump")).Length
        if ($len -le 0) { throw "$s.dump is empty" }
        Note "backup $s -> backups\drill-$stamp\$s.dump ($len bytes)"
    }

    $r = Pg @('psql', '-U', $admin, '-d', 'orderflow', '-v', 'ON_ERROR_STOP=1', '-c', "DROP SCHEMA identity, orders, inventory, payments CASCADE;")
    if ($r.code -ne 0) { throw "wipe failed: $($r.out -join ' ')" }
    $left = (Pg @('psql', '-U', $admin, '-d', 'orderflow', '-Atc', "SELECT count(*) FROM information_schema.schemata WHERE schema_name IN ('identity','orders','inventory','payments');")).out[0]
    Note "wiped: schemas left = $left"
    if ("$left".Trim() -ne '0') { throw 'wipe did not remove the schemas' }

    foreach ($s in $schemas) {
        $ErrorActionPreference = 'Continue'; & docker compose cp (Join-Path $bdir "$s.dump") "postgres:/tmp/restore-$s.dump" 2>$null | Out-Null; $ErrorActionPreference = 'Stop'
        if ($LASTEXITCODE -ne 0) { throw "copy back $s failed" }
        $r = Pg @('pg_restore', '-U', $admin, '-d', 'orderflow', '--exit-on-error', "/tmp/restore-$s.dump")
        if ($r.code -ne 0) { throw "pg_restore $s failed: $($r.out -join ' ')" }
        Note "restored $s from the host copy"
    }

    $after = Snapshot (Join-Path $outDir 'counts-after.txt')
    $same = (($before -join "`n") -eq ($after -join "`n"))
    Note "snapshot after: $($after.Count) tables; identical row counts and checksums: $same"
    $okAfter = Invariants 'after'
    $result = if ($same -and $okBefore -and $okAfter) { 'PASS' } else { 'FAIL' }
    Note "RESULT: $result (invariants before $okBefore, after $okAfter; tables identical $same)"
    if ($result -ne 'PASS') { exit 1 }
} finally { Pop-Location }
