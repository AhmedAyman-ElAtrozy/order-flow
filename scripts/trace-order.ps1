<#
.SYNOPSIS
  Task 27: follow ONE order (or one flow) across the four services' logs.

.DESCRIPTION
    .\scripts\trace-order.ps1 <orderId or correlationId>
    .\scripts\trace-order.ps1 <id> -LogDir .run\logs\F1-run1   # an archived run
    .\scripts\trace-order.ps1 <id> -Compose                     # the Docker stack (docker compose logs)

  Reads the JSON log lines of .run\logs\*.log (gateway, orchestrator, inventory, payment;
  every service writes timestamp, level, service, message, correlationId and orderId).
  For an orderId it also follows every correlationId seen on that order's lines (the
  create request, a later cancel request), so the gateway's request line, which carries
  the correlationId, is included. Lines are merged and sorted by timestamp and printed as
  time, service, level, message, plus a few useful fields.

  -Json prints the merged lines as JSON (one per line) for tests.
  Windows PowerShell 5.1, ASCII only.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true, Position = 0)][string]$Id,
    [string]$LogDir,
    [switch]$Json,
    # Task 33: read the four containers' logs (docker compose logs) instead of .run\logs
    [switch]$Compose
)

$ErrorActionPreference = 'Stop'
$Root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
if ($Compose) {
    # Each container's JSON log lines into its own file, then the same merge as for host runs.
    $LogDir = Join-Path ([System.IO.Path]::GetTempPath()) ('orderflow-trace-' + [guid]::NewGuid().ToString('N').Substring(0, 8))
    New-Item -ItemType Directory -Force $LogDir | Out-Null
    Push-Location $Root
    try {
        foreach ($svc in 'api-identity', 'order-orchestrator', 'inventory', 'payment-adapter') {
            $ErrorActionPreference = 'Continue'
            $lines = & docker compose logs --no-color --no-log-prefix $svc 2>$null
            $ErrorActionPreference = 'Stop'
            [System.IO.File]::WriteAllLines((Join-Path $LogDir "$svc.log"), [string[]]@($lines | ForEach-Object { "$_" }))
        }
    } finally { Pop-Location }
}
if (-not $LogDir) { $LogDir = Join-Path $Root '.run\logs' }
$id = $Id.Trim().ToLower()
if ($id -notmatch '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$') { Write-Host 'usage: trace-order.ps1 <uuid>' -ForegroundColor Red; exit 2 }
$files = @(Get-ChildItem -Path $LogDir -Filter '*.log' -File | Where-Object { $_.Name -notlike '*.err.log' })
if ($files.Count -eq 0) { Write-Host "no logs in $LogDir" -ForegroundColor Red; exit 2 }

function Read-Matching([string[]]$needles) {
    $out = New-Object System.Collections.ArrayList
    foreach ($f in $files) {
        foreach ($m in (Select-String -Path $f.FullName -Pattern $needles -SimpleMatch)) {
            try { $o = $m.Line | ConvertFrom-Json } catch { continue }
            [void]$out.Add([pscustomobject]@{ file = $f.BaseName; obj = $o; key = "$($f.Name):$($m.LineNumber)" })
        }
    }
    return , $out
}

# pass 1: the id itself; pass 2: every correlationId that appeared with it
$first = Read-Matching @($id)
$corr = @($first | ForEach-Object { $_.obj.correlationId } | Where-Object { $_ -and $_ -ne $id } | Sort-Object -Unique)
$all = @{}
foreach ($l in $first) { $all[$l.key] = $l }
if ($corr.Count -gt 0) { foreach ($l in (Read-Matching $corr)) { $all[$l.key] = $l } }

$rows = foreach ($l in $all.Values) {
    $o = $l.obj
    $svc = if ($o.service) { "$($o.service)" } else { $l.file }
    $extra = @()
    foreach ($k in @('event', 'method', 'path', 'status', 'from', 'to', 'outcome', 'answer', 'reason', 'logger_name')) {
        $v = $o.$k
        if ($null -ne $v -and "$v" -ne '') { $extra += "$k=$v" }
    }
    [pscustomobject]@{
        timestamp = "$($o.timestamp)"; service = $svc; level = "$($o.level)".ToLower(); message = "$($o.message)"
        correlationId = "$($o.correlationId)"; orderId = "$($o.orderId)"; extra = ($extra -join ' ')
    }
}
# sort by the instant, not the text: a timestamp written with an offset (+02:00) must still sort
# among the UTC ones (Task 27 finding); a line whose timestamp does not parse sorts first
$instant = {
    $t = [DateTimeOffset]::MinValue
    if ([DateTimeOffset]::TryParse($_.timestamp, [Globalization.CultureInfo]::InvariantCulture, [Globalization.DateTimeStyles]::AssumeUniversal, [ref]$t)) { $t.UtcTicks } else { 0 }
}
$rows = @($rows | Sort-Object -Property $instant)
if ($Json) { foreach ($r in $rows) { $r | ConvertTo-Json -Compress }; exit 0 }
Write-Host "trace $id : $($rows.Count) lines from $(@($rows | ForEach-Object { $_.service } | Sort-Object -Unique) -join ', ')" -ForegroundColor Cyan
foreach ($r in $rows) {
    Write-Host ("{0}  {1,-18} {2,-5} {3}  {4}" -f $r.timestamp, $r.service, $r.level, $r.message, $r.extra)
}
