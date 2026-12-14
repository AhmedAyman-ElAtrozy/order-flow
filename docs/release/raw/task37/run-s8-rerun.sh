#!/usr/bin/env bash
# Task 37, D-80: S8 once more through the regression runner after the Send-Raw fix, same rules as
# run-scenarios.sh (page cache dropped; below 2500 MB wait 60 s once; regression.ps1 refuses below
# its floor and retries once). -Tag rerun1 keeps the failed run's console and step record.
cd /d/dev/order-flow
free_mb() { powershell.exe -NoProfile -Command "[math]::Round((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)" | tr -d '\r'; }
drop() { docker run --rm --privileged redis:7.4.5-alpine sh -c "sync; echo 3 > /proc/sys/vm/drop_caches" >/dev/null 2>&1; }
echo "commit $(git rev-parse --short HEAD) $(date -u +%FT%TZ); orchestrator.exe $(go version .run/orchestrator.exe | awk '{print $2}')"
drop; sleep 15; f=$(free_mb)
if [ "$f" -lt 2500 ]; then echo "S8: $f MB free, waiting 60 s once"; sleep 60; drop; sleep 10; f=$(free_mb); fi
echo "S8 rerun1: starting with $f MB free ($(date -u +%T))"
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/regression.ps1 -Only scenario-S8 -Tag rerun1 < /dev/null 2>&1
ls .run/*.pid 2>/dev/null && echo "WARNING: pid files left"
echo "S8 rerun1: finished ($(date -u +%T)), $(free_mb) MB free"
