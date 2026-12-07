<#
  Task 29: sampler and memory watchdog for ONE k6 step (started by scripts\perf.ps1).

  Every -IntervalSec while the k6 process runs, one JSON line:
    t (UTC), freeMB, dockerVmMB (vmmemWSL working set), cpuPercent (Win32_Processor load),
    orchestrator/inventory outbox backlog (unpublished rows) and oldest unpublished age (s),
    from the services' internal /metrics (Task 27).
  If free memory drops under -MinFreeMB the step is aborted: an {"abort":"memory"} line is
  written, k6 is stopped, and the step is reported as "not run: memory (X MB free)".
#>
param(
    [Parameter(Mandatory = $true)][string]$Out,
    [Parameter(Mandatory = $true)][int]$K6Pid,
    [int]$MinFreeMB = 2500,
    [int]$IntervalSec = 2
)
$ErrorActionPreference = 'Continue'

function Metric([string]$text, [string]$name) {
    $m = [regex]::Match($text, "(?m)^$([regex]::Escape($name))(\{[^}]*\})?\s+([0-9.eE+-]+|NaN)\s*$")
    if (-not $m.Success -or $m.Groups[2].Value -eq 'NaN') { return $null }
    return [double]$m.Groups[2].Value
}
function Scrape([string]$url) {
    try { return (Invoke-WebRequest -UseBasicParsing -TimeoutSec 2 $url).Content } catch { return '' }
}

$w = [System.IO.StreamWriter]::new($Out, $true)
try {
    while (Get-Process -Id $K6Pid -ErrorAction SilentlyContinue) {
        $free = [int]((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory / 1KB)
        $vm = [int]((Get-Process -Name vmmemWSL, vmmem -ErrorAction SilentlyContinue | Measure-Object WorkingSet64 -Sum).Sum / 1MB)
        $cpu = [int](Get-CimInstance Win32_Processor | Measure-Object LoadPercentage -Average).Average
        $o = Scrape 'http://127.0.0.1:9102/metrics'
        $i = Scrape 'http://127.0.0.1:9103/actuator/prometheus'
        $line = [ordered]@{
            t = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ss.fffZ'); freeMB = $free; dockerVmMB = $vm; cpuPercent = $cpu
            orchOutboxUnpublished = (Metric $o 'orchestrator_outbox_unpublished')
            orchOutboxOldestAgeSec = (Metric $o 'orchestrator_outbox_oldest_unpublished_age_seconds')
            invOutboxUnpublished = (Metric $i 'inventory_outbox_unpublished')
            invOutboxOldestAgeSec = (Metric $i 'inventory_outbox_oldest_unpublished_age_seconds')
        }
        $w.WriteLine(($line | ConvertTo-Json -Compress)); $w.Flush()
        if ($free -lt $MinFreeMB) {
            $w.WriteLine((@{ abort = 'memory'; freeMB = $free; minFreeMB = $MinFreeMB; t = $line.t } | ConvertTo-Json -Compress)); $w.Flush()
            Stop-Process -Id $K6Pid -Force -ErrorAction SilentlyContinue
            exit 4
        }
        Start-Sleep -Seconds $IntervalSec
    }
} finally { $w.Close() }
exit 0
