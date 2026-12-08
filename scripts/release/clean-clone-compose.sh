#!/usr/bin/env bash
# Task 32 criterion (a): from a CLEAN clone in an empty temp folder (no local state), build and
# start the whole stack with docker compose, run the smoke test and the compose check, record
# timing and free memory per step, then remove everything (down -v).
#
#   bash scripts/release/clean-clone-compose.sh <git url> <branch> <log dir>
#
# The stack runs under its own compose project name (COMPOSE_PROJECT_NAME=ofclean), so its volumes
# never mix with a dev stack's. Free memory is read with PowerShell on Windows, /proc/meminfo elsewhere.
set -u
URL="$1"; BRANCH="$2"; LOGDIR="$3"
mkdir -p "$LOGDIR"
LOG="$LOGDIR/clean-clone.log"
: > "$LOG"
free_mb() {
  if command -v powershell.exe >/dev/null 2>&1; then
    powershell.exe -NoProfile -Command "[math]::Round((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)" | tr -d '\r'
  else awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; fi
}
step() { # step <name> <command...>
  local name="$1"; shift
  local before; before=$(free_mb)
  local t0; t0=$(date +%s)
  echo "==> $name (free ${before} MB)" | tee -a "$LOG"
  "$@" >> "$LOG" 2>&1
  local rc=$?
  local t1; t1=$(date +%s)
  echo "    $name: exit $rc, $((t1 - t0)) s, free before ${before} MB, after $(free_mb) MB" | tee -a "$LOG"
  return $rc
}
WORK="$(mktemp -d)"
echo "clean clone dir: $WORK (outside the repository); branch $BRANCH; started $(date -u +%FT%TZ)" | tee -a "$LOG"
export COMPOSE_PROJECT_NAME=ofclean
fail=0
step "git clone" git clone --quiet --branch "$BRANCH" "$URL" "$WORK/order-flow" || fail=1
cd "$WORK/order-flow" || exit 1
echo "commit $(git rev-parse HEAD)" | tee -a "$LOG"
[ $fail -eq 0 ] && { step "init (node scripts/init-env.mjs)" node scripts/init-env.mjs || fail=1; }
[ $fail -eq 0 ] && { step "build (docker compose build)" docker compose build || fail=1; }
[ $fail -eq 0 ] && { step "up (docker compose up -d --wait)" docker compose up -d --wait --wait-timeout 300 || fail=1; }
[ $fail -eq 0 ] && { step "smoke (node scripts/smoke.mjs)" node scripts/smoke.mjs --out "$LOGDIR/smoke.json" || fail=1; }
[ $fail -eq 0 ] && { step "compose check (node scripts/compose-check.mjs)" node scripts/compose-check.mjs --out "$LOGDIR/compose-check.json" || fail=1; }
docker stats --no-stream --format '{{.Name}} {{.MemUsage}} {{.CPUPerc}}' > "$LOGDIR/docker-stats.txt" 2>&1
docker compose ps -a --format '{{.Service}} {{.State}} {{.Status}}' > "$LOGDIR/compose-ps.txt" 2>&1
if [ $fail -ne 0 ]; then docker compose logs --no-color --tail 200 > "$LOGDIR/compose-logs-on-failure.txt" 2>&1; fi
step "down (docker compose down -v)" docker compose down -v
cd / && rm -rf "$WORK"
echo "RESULT: $([ $fail -eq 0 ] && echo PASS || echo FAIL); finished $(date -u +%FT%TZ)" | tee -a "$LOG"
exit $fail
