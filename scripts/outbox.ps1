<#
.SYNOPSIS
  Outbox quarantine: list the quarantined rows, release one (Task 28, ADR-046).

.DESCRIPTION
  A relay quarantines an outbox row after its send failed RELAY_QUARANTINE_AFTER (Orchestrator) or
  INVENTORY_RELAY_POISON_THRESHOLD (Inventory) times while the broker was reachable. Later rows of
  the same order (msg_key) are held back until the row is released.

  Before releasing: read the relay's ERROR line for the seq ("outbox row QUARANTINED") and fix the
  cause (a record the broker refuses, a topic that does not exist, ...). Released, the row is first
  in seq order for its key again; if it still fails it is quarantined again after the threshold.

  Never mark a row published by hand: that loses the event.

.EXAMPLE
  .\scripts\outbox.ps1 list-quarantined
  .\scripts\outbox.ps1 release 1234 -Service orchestrator
#>
param(
    [Parameter(Mandatory = $true, Position = 0)][ValidateSet('list-quarantined', 'release')][string]$Command,
    [Parameter(Position = 1)][long]$Seq = -1,
    [ValidateSet('orchestrator', 'inventory', 'all')][string]$Service = 'all'
)
$ErrorActionPreference = 'Stop'
. (Join-Path $PSScriptRoot 'lib\services.ps1')

$schemas = [ordered]@{ orchestrator = 'orders'; inventory = 'inventory' }

if ($Command -eq 'list-quarantined') {
    foreach ($svc in $schemas.Keys) {
        if ($Service -ne 'all' -and $Service -ne $svc) { continue }
        $s = $schemas[$svc]
        $rows = Invoke-AdminSql @"
SELECT q.seq, q.event_id, q.msg_key, q.event_type, q.failure_count, to_char(q.quarantined_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
       (SELECT count(*) FROM $s.outbox h WHERE h.msg_key = q.msg_key AND h.seq > q.seq AND h.published_at IS NULL)
  FROM $s.outbox q
 WHERE q.quarantined_at IS NOT NULL AND q.published_at IS NULL
 ORDER BY q.seq;
"@
        Write-Host "== $svc ($s.outbox): $($rows.Count) quarantined" -ForegroundColor Cyan
        foreach ($r in $rows) {
            $f = $r -split '\|'
            Write-Host ("  seq={0} eventId={1} orderId={2} type={3} failures={4} quarantinedAt={5} heldBehindIt={6}" -f $f[0], $f[1], $f[2], $f[3], $f[4], $f[5], $f[6])
        }
    }
    exit 0
}

# release
if ($Seq -lt 0) { throw 'release needs a seq: .\scripts\outbox.ps1 release <seq> -Service orchestrator|inventory' }
if ($Service -eq 'all') { throw 'release needs -Service orchestrator or -Service inventory (seq numbers are per outbox)' }
$s = $schemas[$Service]
$rows = Invoke-AdminSql @"
UPDATE $s.outbox SET quarantined_at = NULL, failure_count = 0
 WHERE seq = $Seq AND quarantined_at IS NOT NULL AND published_at IS NULL
RETURNING seq, event_id, msg_key;
"@
# psql also prints the command tag (UPDATE n): keep the data rows only
$rows = @($rows | Where-Object { $_ -match '^\d+\|' })
if ($rows.Count -ne 1) {
    Write-Host "release: no quarantined, unpublished row with seq $Seq in $s.outbox (nothing changed)" -ForegroundColor Yellow
    exit 2
}
$f = $rows[0] -split '\|'
Write-Host "released $Service seq=$($f[0]) eventId=$($f[1]) orderId=$($f[2]): the relay sends it next for its order, then the held rows" -ForegroundColor Green
