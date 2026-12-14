<#
  Task 38: the queues of ONE k6 step, every -IntervalSec while the k6 process runs (started by
  scripts\perf.ps1 next to scripts\perf\sampler.ps1, in its own process because each sample is two
  docker exec calls of about a second).

  One JSON line per sample:
    t (UTC);
    lag: consumer-group lag (records not yet consumed) of inventory-orders (orderflow.orders.v1)
         and orchestrator-inventory (orderflow.inventory.v1); -1 = unknown;
    waiting: orders per non-final state (PENDING = waiting for Inventory's answer, STOCK_RESERVED =
         waiting for the payment initiator, PAYMENT_PENDING = waiting for the adapter's callback,
         PAYMENT_UNKNOWN); perf.ps1 drains earlier orders first, so these are the level's orders.
  The sampler itself costs CPU (docker exec, psql, the Kafka admin tool): perf reports say so.
#>
param(
    [Parameter(Mandatory = $true)][string]$Out,
    [Parameter(Mandatory = $true)][int]$K6Pid,
    [int]$IntervalSec = 10
)
$ErrorActionPreference = 'Continue'
. (Join-Path (Split-Path $PSScriptRoot -Parent) 'lib\services.ps1')

$w = [System.IO.StreamWriter]::new($Out, $true)
try {
    while (Get-Process -Id $K6Pid -ErrorAction SilentlyContinue) {
        $started = Get-Date
        $line = [ordered]@{ t = $started.ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ') }
        $line.lag = [ordered]@{ inventoryOrders = (Get-GroupLag 'inventory-orders'); orchestratorInventory = (Get-GroupLag 'orchestrator-inventory') }
        $waiting = [ordered]@{ PENDING = 0; STOCK_RESERVED = 0; PAYMENT_PENDING = 0; PAYMENT_UNKNOWN = 0 }
        try {
            foreach ($r in (Invoke-AdminSql "SELECT status, count(*) FROM orders.orders WHERE status IN ('PENDING','STOCK_RESERVED','PAYMENT_PENDING','PAYMENT_UNKNOWN') GROUP BY status;")) {
                $kv = $r -split '\|'; $waiting[$kv[0]] = [int]$kv[1]
            }
        } catch { $waiting = $null }
        $line.waiting = $waiting
        $line.sampleSeconds = [math]::Round(((Get-Date) - $started).TotalSeconds, 1)
        $w.WriteLine(($line | ConvertTo-Json -Compress -Depth 4)); $w.Flush()
        $rest = $IntervalSec - ((Get-Date) - $started).TotalSeconds
        if ($rest -gt 0) { Start-Sleep -Milliseconds ([int]($rest * 1000)) }
    }
} finally { $w.Close() }
exit 0
