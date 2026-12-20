<#
  Task 29: sampler and memory watchdog for ONE k6 step (started by scripts\perf.ps1).

  Every -IntervalSec while the k6 process runs, one JSON line:
    t (UTC), freeMB, dockerVmMB (vmmemWSL working set), cpuPercent (Win32_Processor load),
    orchestrator/inventory outbox backlog (unpublished rows) and oldest unpublished age (s),
    from the services' internal /metrics (Task 27).
  Task 38 adds: Orchestrator payment attempts not final yet (INITIATING / PENDING / UNKNOWN, the
  payment worker's queue), Orchestrator DB pool connections acquired, and CPU per process in % of
  ONE logical core (TotalProcessorTime delta / wall time; 100 = one core busy), for the four
  services (PID files in .run\), k6 and the Docker VM (vmmemWSL).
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
function MetricBy([string]$text, [string]$name, [string]$label) {
    # one value per label value, e.g. orchestrator_payment_attempts_open{status="PENDING"} 3
    $h = [ordered]@{}
    foreach ($m in [regex]::Matches($text, "(?m)^$([regex]::Escape($name))\{[^}]*$label=`"([^`"]+)`"[^}]*\}\s+([0-9.eE+-]+)\s*$")) { $h[$m.Groups[1].Value] = [double]$m.Groups[2].Value }
    return $h
}
$runDir = Join-Path (Split-Path (Split-Path $PSScriptRoot -Parent) -Parent) '.run'
function Pids {
    $h = [ordered]@{}
    foreach ($n in 'gateway', 'orchestrator', 'inventory', 'payment') {
        $f = Join-Path $runDir "$n.pid"
        if (Test-Path $f) { $h[$n] = [int](Get-Content $f -TotalCount 1) }
    }
    $h['k6'] = $K6Pid
    return $h
}
$prevCpu = @{}; $prevAt = $null
function CpuPerProcess {
    # % of one logical core since the previous sample
    $now = Get-Date
    $cur = @{}
    foreach ($kv in (Pids).GetEnumerator()) {
        $pr = Get-Process -Id $kv.Value -ErrorAction SilentlyContinue
        if ($pr) { $cur[$kv.Key] = $pr.TotalProcessorTime.TotalMilliseconds }
    }
    $vm = Get-Process -Name vmmemWSL, vmmem -ErrorAction SilentlyContinue
    if ($vm) { $sum = 0.0; foreach ($v in @($vm)) { $sum += $v.TotalProcessorTime.TotalMilliseconds }; $cur['dockerVm'] = $sum }
    $out = [ordered]@{}
    if ($script:prevAt) {
        $wall = ($now - $script:prevAt).TotalMilliseconds
        foreach ($k in 'gateway', 'orchestrator', 'inventory', 'payment', 'k6', 'dockerVm') {
            if ($cur.ContainsKey($k) -and $script:prevCpu.ContainsKey($k) -and $wall -gt 0) { $out[$k] = [math]::Round(100 * ($cur[$k] - $script:prevCpu[$k]) / $wall, 1) }
        }
    }
    $script:prevCpu = $cur; $script:prevAt = $now
    return $out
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
            paymentAttemptsOpen = (MetricBy $o 'orchestrator_payment_attempts_open' 'status')
            orchDbPool = (MetricBy $o 'orchestrator_db_pool_connections' 'state')
            cpuCorePct = (CpuPerProcess)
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
