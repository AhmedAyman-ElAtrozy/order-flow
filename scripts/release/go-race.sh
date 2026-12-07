#!/usr/bin/env bash
# Task 31: runs INSIDE the golang:1.26 container (scripts/release/go-race.ps1 starts it).
# The repository is mounted read-only at /src. Prints the race detector's results and exits
# non-zero if any package failed, if a DATA RACE was reported, or if no package result was
# printed at all (a run that tested nothing must never pass).
set -u
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq >/dev/null 2>&1 && apt-get install -y -qq nodejs >/dev/null 2>&1
echo "node: $(node --version 2>&1)"
go version
cd /src/services/order-orchestrator
go test -race -count=1 ./... 2>&1 | tee /tmp/race.txt
ok=$(grep -c '^ok' /tmp/race.txt || true)
fail=$(grep -c '^FAIL' /tmp/race.txt || true)
races=$(grep -c 'WARNING: DATA RACE' /tmp/race.txt || true)
echo "race summary: packages ok=${ok} FAIL lines=${fail} DATA RACE reports=${races}"
if [ "${ok}" -eq 0 ] || [ "${fail}" -ne 0 ] || [ "${races}" -ne 0 ]; then exit 1; fi
exit 0
