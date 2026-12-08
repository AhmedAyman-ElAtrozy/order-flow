#!/usr/bin/env bash
# Task 35: clean-checkout test. In an EMPTY temp folder outside the repository, run ONLY the
# commands the README documents (section "Run it (Docker)"), in order, and record each step's
# time and free memory. Any step that needs something the README does not say is a doc gap.
#
#   bash scripts/release/clean-checkout.sh <git url> <branch> <log dir>
#
# Harness-only isolation (not a README step): COMPOSE_PROJECT_NAME=ofcheckout gives the run its
# own volumes, the way a machine that never ran OrderFlow has none. The dev stack must be down
# (the network name orderflow-net and port 3000 are shared).
set -u
URL="$1"; BRANCH="$2"; LOGDIR="$3"
mkdir -p "$LOGDIR"
LOG="$LOGDIR/clean-checkout.log"
: > "$LOG"
free_mb() {
  if command -v powershell.exe >/dev/null 2>&1; then
    powershell.exe -NoProfile -Command "[math]::Round((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)" | tr -d '\r'
  else awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo; fi
}
step() { # step <README command as written> <command...>
  local name="$1"; shift
  local before; before=$(free_mb)
  local t0; t0=$(date +%s)
  echo "==> $name   (free ${before} MB)" | tee -a "$LOG"
  "$@" >> "$LOG" 2>&1
  local rc=$?
  local t1; t1=$(date +%s)
  echo "    -> exit $rc, $((t1 - t0)) s, free after $(free_mb) MB" | tee -a "$LOG"
  return $rc
}
WORK="$(mktemp -d)"
echo "clean checkout in $WORK (empty, outside the repository); branch $BRANCH; started $(date -u +%FT%TZ)" | tee -a "$LOG"
export COMPOSE_PROJECT_NAME=ofcheckout
fail=0
cd "$WORK" || exit 1
step "git clone https://github.com/AhmedAyman-ElAtrozy/order-flow.git" git clone --quiet --branch "$BRANCH" "$URL" order-flow || fail=1
cd order-flow || exit 1
echo "commit $(git rev-parse HEAD)" | tee -a "$LOG"
[ $fail -eq 0 ] && { step "node scripts/init-env.mjs" node scripts/init-env.mjs || fail=1; }
[ $fail -eq 0 ] && { step "docker compose up -d --wait --wait-timeout 300" docker compose up -d --wait --wait-timeout 300 || fail=1; }
[ $fail -eq 0 ] && { step "node scripts/smoke.mjs" node scripts/smoke.mjs --out "$LOGDIR/smoke.json" || fail=1; }
[ $fail -eq 0 ] && { step ".\\scripts\\demo-interview.ps1 -NoPause" powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/demo-interview.ps1 -NoPause -Out demo-results.json || fail=1; cp demo-results.json "$LOGDIR/demo-results.json" 2>/dev/null; }
docker compose ps -a --format '{{.Service}} {{.State}} {{.Status}}' > "$LOGDIR/compose-ps.txt" 2>&1
if [ $fail -ne 0 ]; then docker compose logs --no-color --tail 150 > "$LOGDIR/compose-logs-on-failure.txt" 2>&1; fi
step "docker compose down" docker compose down
docker compose down -v >/dev/null 2>&1   # harness cleanup: remove the run's volumes
cd / && rm -rf "$WORK"
echo "RESULT: $([ $fail -eq 0 ] && echo PASS || echo FAIL); finished $(date -u +%FT%TZ)" | tee -a "$LOG"
exit $fail
