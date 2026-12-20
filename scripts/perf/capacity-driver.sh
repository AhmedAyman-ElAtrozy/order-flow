#!/usr/bin/env bash
# Task 38: climb the load levels until the first saturated one (scripts/perf/capacity.mjs check).
# Levels: 5 (the S-latency reference), then 50, 100, 200, 400 req/s. Each level runs twice
# (labels <base>-run1, <base>-run2); the first saturated level (the knee) runs a third time
# (<base>-run3), then the climb stops.
# Memory, the same rules as the restart scenarios: drop the WSL page cache before each run; below
# the floor wait 60 s once; perf.ps1 keeps its own floor (and the sampler stops k6 under it),
# so a refused level is written as "not run: memory (X MB free)" and is retried once.
#
#   bash scripts/perf/capacity-driver.sh <base-label> [users] [login-capacity]
#   MIN_FREE_MB=1000 bash scripts/perf/capacity-driver.sh ...   (Task 38: the floor, default 2500,
#   passed to perf.ps1 -MinFreeMB; perf.ps1 records it next to the usual 2500)
set -u
cd "$(dirname "$0")/../.."
BASE="${1:?base label, e.g. capacity-2026-12-14}"
USERS="${2:-200}"
LOGINCAP="${3:-250}"
LEVELS="${LEVELS:-5 50 100 200 400}"
MINFREE="${MIN_FREE_MB:-2500}"
# The 2026-12-19 rerun: RUNS_PER_LEVEL=1 and KNEE_P95_MS=2000 (knee = non-2xx > 1% or e2e p95 >
# 2000 ms, read by capacity.mjs); one run per level, the climb stops at the first knee level.
RUNS_PER_LEVEL="${RUNS_PER_LEVEL:-2}"
export KNEE_P95_MS="${KNEE_P95_MS:-}"
# Task 38 rerun: STOP_ON_MEMORY=1 ends the driver when a level or burst is still "not run: memory"
# after its one retry (the owner wants to decide then). A "not run: disk" status always ends it:
# perf.ps1 refuses to start under -MinDiskFreeGB (default 2) free on C:, where Docker's disk lives.
STOP_ON_MEMORY="${STOP_ON_MEMORY:-0}"
stop_if_refused() { # $1 what, $2 status
  case "$2" in
    "not run: disk"*) echo "STOP: $1 $2; the climb and the bursts stop here ($(date -u +%T))"; exit 4 ;;
    "not run: memory"*) [ "$STOP_ON_MEMORY" = 1 ] && { echo "STOP: $1 $2 after its retry; the owner decides ($(date -u +%T))"; exit 5; } ;;
  esac
  return 0
}
free_mb() { powershell.exe -NoProfile -Command "[math]::Round((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)" | tr -d '\r'; }
drop() { docker run --rm --privileged redis:7.4.5-alpine sh -c "sync; echo 3 > /proc/sys/vm/drop_caches" >/dev/null 2>&1; }
labels() { for n in 1 2 3; do echo -n "$BASE-run$n "; done; }
build="" # the first perf.ps1 call builds the services, later calls reuse them
run_level() { # $1 rate, $2 run number
  local rate=$1 n=$2 tries=0 tag
  tag=$(printf 'L%02d' "$rate")
  while :; do
    drop; sleep 15; f=$(free_mb)
    if [ "$f" -lt "$MINFREE" ]; then echo "L$rate run$n: $f MB free, waiting 60 s once"; sleep 60; drop; sleep 10; f=$(free_mb); fi
    echo "L$rate run$n: starting with $f MB free ($(date -u +%T))"
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/perf.ps1 -Label "$BASE-run$n" -Levels "$rate" -Users "$USERS" -LoginCapacity "$LOGINCAP" -IdleTimeoutSec 900 -MinFreeMB "$MINFREE" $build < /dev/null 2>&1
    build="-SkipBuild"
    st=$(node scripts/perf/status-of.mjs "docs/perf/raw/$BASE-run$n/$tag.json")
    echo "L$rate run$n: status: $st ($(date -u +%T)), $(free_mb) MB free"
    tries=$((tries + 1))
    case "$st" in "not run: memory"*) [ $tries -lt 2 ] && { echo "L$rate run$n: retry once (not run for memory)"; continue; } ;; esac
    stop_if_refused "L$rate run$n" "$st"
    break
  done
}
echo "capacity climb $BASE: users $USERS, login capacity $LOGINCAP, memory floor $MINFREE MB (usual 2500), levels $LEVELS, commit $(git rev-parse --short HEAD) $(date -u +%FT%TZ)"
[ -n "${KNEE_P95_MS:-}" ] && echo "knee rule: non-2xx > 1% or e2e p95 > $KNEE_P95_MS ms; $RUNS_PER_LEVEL run(s) per level"
for rate in $LEVELS; do
  run_level "$rate" 1
  [ "$RUNS_PER_LEVEL" -ge 2 ] && run_level "$rate" 2
  node scripts/perf/capacity.mjs check "$rate" $(labels); code=$?
  if [ $code -eq 10 ] && [ "$RUNS_PER_LEVEL" -lt 2 ]; then
    echo "STOP: knee at $rate req/s"; break
  fi
  if [ $code -eq 10 ]; then
    echo "L$rate is the first saturated level: third run"
    run_level "$rate" 3
    node scripts/perf/capacity.mjs check "$rate" $(labels)
    echo "STOP: knee at $rate req/s"; break
  fi
  [ $code -eq 3 ] && echo "L$rate: not run (both tries); next level"
done

# The burst (Task 38): BURST orders as fast as the gateway accepts them, BURST_RUNS times, each in
# its own label <base>-burst-run<n>, same memory rules (one retry when refused for memory).
BURST="${BURST:-1000}"
BURST_RUNS="${BURST_RUNS:-3}"
for n in $(seq 1 "$BURST_RUNS"); do
  tries=0
  while :; do
    drop; sleep 15; f=$(free_mb)
    if [ "$f" -lt "$MINFREE" ]; then echo "B$BURST run$n: $f MB free, waiting 60 s once"; sleep 60; drop; sleep 10; f=$(free_mb); fi
    echo "B$BURST run$n: starting with $f MB free ($(date -u +%T))"
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/perf.ps1 -Label "$BASE-burst-run$n" -Burst "$BURST" -Users "$USERS" -LoginCapacity "$LOGINCAP" -IdleTimeoutSec 900 -MinFreeMB "$MINFREE" $build < /dev/null 2>&1
    build="-SkipBuild"
    st=$(node scripts/perf/status-of.mjs "docs/perf/raw/$BASE-burst-run$n/B$BURST.json")
    echo "B$BURST run$n: status: $st ($(date -u +%T)), $(free_mb) MB free"
    tries=$((tries + 1))
    case "$st" in "not run: memory"*) [ $tries -lt 2 ] && { echo "B$BURST run$n: retry once (not run for memory)"; continue; } ;; esac
    stop_if_refused "B$BURST run$n" "$st"
    break
  done
done
echo "ALL DONE $(date -u +%T)"
