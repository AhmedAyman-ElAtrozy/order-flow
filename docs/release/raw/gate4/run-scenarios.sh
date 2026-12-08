#!/usr/bin/env bash
# Gate #4 finding 1: S2-S8 one at a time. Memory check before each; below 2500 MB wait 60 s once
# and retry once; regression.ps1 itself refuses below the floor ("not run: memory").
cd /d/dev/order-flow
free_mb() { powershell.exe -NoProfile -Command "[math]::Round((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)" | tr -d '\r'; }
for s in S2 S3 S3b S4 S5 S6 S7 S8; do
  docker run --rm --privileged redis:7.4.5-alpine sh -c "sync; echo 3 > /proc/sys/vm/drop_caches" >/dev/null 2>&1; sleep 15; f=$(free_mb)
  if [ "$f" -lt 2500 ]; then echo "$s: $f MB free, waiting 60 s once"; sleep 60; docker run --rm --privileged redis:7.4.5-alpine sh -c "sync; echo 3 > /proc/sys/vm/drop_caches" >/dev/null 2>&1; sleep 10; f=$(free_mb); fi
  echo "$s: starting with $f MB free ($(date -u +%T))"
  powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/regression.ps1 -Only "scenario-$s" < /dev/null 2>&1 | grep -E "==>|PASS in|FAIL in|not run"
  ls .run/*.pid 2>/dev/null && echo "WARNING: pid files left"
done
echo "ALL DONE $(date -u +%T)"
