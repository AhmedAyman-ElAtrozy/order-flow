#!/usr/bin/env bash
# Task 37: S1-S8 (plus S3b) one at a time on main (v1.0.1 code), same rules as Gate #4
# (raw/gate4/run-scenarios.sh): drop the WSL page cache before each scenario; below 2500 MB wait
# 60 s once; regression.ps1 refuses a heavy step below its 2.5 GB floor ("not run: memory") and
# retries it once at the end; scenarios.ps1 keeps its own floor. After each scenario
# regression.ps1 runs check-invariants.ps1 -SelfTest for every prefix the run created.
cd /d/dev/order-flow
LIST="${*:-S1 S2 S3 S3b S4 S5 S6 S7 S8}"
free_mb() { powershell.exe -NoProfile -Command "[math]::Round((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)" | tr -d '\r'; }
drop() { docker run --rm --privileged redis:7.4.5-alpine sh -c "sync; echo 3 > /proc/sys/vm/drop_caches" >/dev/null 2>&1; }
echo "commit $(git rev-parse --short HEAD) $(date -u +%FT%TZ)"
for s in $LIST; do
  drop; sleep 15; f=$(free_mb)
  if [ "$f" -lt 2500 ]; then echo "$s: $f MB free, waiting 60 s once"; sleep 60; drop; sleep 10; f=$(free_mb); fi
  echo "$s: starting with $f MB free ($(date -u +%T))"
  powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/regression.ps1 -Only "scenario-$s" < /dev/null 2>&1
  ls .run/*.pid 2>/dev/null && echo "WARNING: pid files left"
  echo "$s: finished ($(date -u +%T)), $(free_mb) MB free"
done
echo "ALL DONE $(date -u +%T)"
