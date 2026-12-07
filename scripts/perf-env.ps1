<#
.SYNOPSIS
  Task 29: record the hardware and the conditions of a perf run as JSON (raw output, never typed by hand).

.DESCRIPTION
  CPU model, physical/logical cores, total and free RAM, OS, the Docker VM's memory limit and its
  current working set (vmmemWSL), CPU load, tool versions (JDK, Go, Node, k6, Postgres, Kafka),
  the git commit, where each part runs, and a note that the load generator shares the machine.

.EXAMPLE
  .\scripts\perf-env.ps1 -Out docs\perf\raw\env-2026-12-07.json
#>
param([string]$Out = '')
$ErrorActionPreference = 'Continue'
$root = Split-Path $PSScriptRoot -Parent
. (Join-Path $PSScriptRoot 'lib\services.ps1')

function First([object]$x) { if ($null -eq $x) { return $null }; return "$(@($x)[0])".Trim() }
function Ver([scriptblock]$b) { try { return First (& $b 2>&1 | Where-Object { "$_" -ne '' }) } catch { return "unknown: $($_.Exception.Message)" } }

$cpu = Get-CimInstance Win32_Processor | Select-Object -First 1
$os = Get-CimInstance Win32_OperatingSystem
$cs = Get-CimInstance Win32_ComputerSystem
$vm = Get-Process -Name vmmemWSL, vmmem -ErrorAction SilentlyContinue | Measure-Object WorkingSet64 -Sum
$dockerMem = Ver { docker info --format '{{.MemTotal}}' }
$dockerCpus = Ver { docker info --format '{{.NCPU}}' }
$jdk = try { $j = Find-Jdk21; First (& (Join-Path $j 'bin\java.exe') -version 2>&1) } catch { 'unknown' }
Push-Location $root
$pg = Ver { docker compose -f docker-compose.yml -f docker-compose.dev.yml exec -T postgres postgres --version }
$kafkaImage = Ver { docker compose -f docker-compose.yml -f docker-compose.dev.yml ps kafka --format '{{.Image}}' }
$redisImage = Ver { docker compose -f docker-compose.yml -f docker-compose.dev.yml ps redis --format '{{.Image}}' }
$sha = Ver { git rev-parse HEAD }
# Gate #3: record WHICH files were uncommitted, not only how many, so a reader can tell from the
# raw file whether local changes could have affected the measured (working-tree) build.
$porcelain = @(git status --porcelain 2>$null | ForEach-Object { "$_" })
$dirty = $porcelain.Count
Pop-Location

$envInfo = [ordered]@{
    recordedAt          = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
    cpuModel            = "$($cpu.Name)".Trim()
    physicalCores       = [int]$cpu.NumberOfCores
    logicalCores        = [int]$cpu.NumberOfLogicalProcessors
    cpuLoadPercent      = [int]$cpu.LoadPercentage
    totalRamMB          = [int]($cs.TotalPhysicalMemory / 1MB)
    freeRamMB           = [int]($os.FreePhysicalMemory / 1KB)
    os                  = "$($os.Caption) $($os.Version)"
    dockerVmMemTotalMB  = $(if ($dockerMem -match '^\d+$') { [int]([long]$dockerMem / 1MB) } else { $dockerMem })
    dockerVmCpus        = $dockerCpus
    dockerVmWorkingSetMB = [int]($vm.Sum / 1MB)
    versions            = [ordered]@{
        jdk = $jdk; go = (Ver { Push-Location (Join-Path $root 'services\order-orchestrator'); try { go env GOVERSION } finally { Pop-Location } }); node = (Ver { node --version }); k6 = (Ver { & 'C:\Program Files\k6\k6.exe' version })
        postgres = $pg; kafkaImage = $kafkaImage; redisImage = $redisImage
    }
    gitCommit           = $sha
    uncommittedFiles    = $dirty
    gitStatusPorcelain  = $porcelain
    placement           = [ordered]@{
        host   = 'api-identity (Node), order-orchestrator (Go binary), inventory (Java 21 jar), payment-adapter (Node), k6 load generator'
        docker = 'postgres, kafka (1 broker), redis, in the Docker Desktop WSL2 VM'
    }
    note = 'Everything shares ONE laptop: the four services, the three containers and the load generator compete for the same CPU and memory. Numbers describe this machine in this state, not a capacity of the system.'
}
$json = $envInfo | ConvertTo-Json -Depth 4
if ($Out) { New-Item -ItemType Directory -Force -Path (Split-Path $Out) | Out-Null; [System.IO.File]::WriteAllText($Out, $json) ; Write-Host "env -> $Out" }
else { $json }
