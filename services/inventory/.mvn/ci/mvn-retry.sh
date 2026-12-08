#!/bin/sh
# Runs one Maven command that downloads dependencies, and retries it ONLY when a download failed
# (ADR-054). Used by the Inventory image build and the CI integration job, never by the tests:
# a compile or test failure is never retried, it fails at once.
#
#   sh .mvn/ci/mvn-retry.sh <maven command> [args...]     e.g.  sh .mvn/ci/mvn-retry.sh mvn -B dependency:go-offline
#
# - At most 5 tries; waits of 5, 15, 30 and 60 s between them (110 s of waiting at most).
# - Tries 1 and 3 go to Maven Central; tries 2, 4 and 5 go to Google's mirror of Maven Central
#   (mirror-settings.xml next to this script; MVNW_REPOURL for the wrapper's own Maven download).
# - Every try runs with --strict-checksums: a download whose checksum does not match fails,
#   from either source. The wrapper also checks distributionSha256Sum on its own download.
set -u

here=$(cd "$(dirname "$0")" && pwd)
mirror_url=https://maven-central.storage-download.googleapis.com/maven2
max=5
log=$(mktemp)
rcfile=$(mktemp)
trap 'rm -f "$log" "$rcfile"' EXIT

# A failed download, as Maven, the resolver and the wrapper print it. Nothing else is retried.
download_failure='Could not transfer|Could not resolve|could not be resolved|Failed to fetch|Failed to download|Connection reset|Connection refused|timed out|UnknownHostException|Unknown host|status code: 5[0-9][0-9]|status code: 429|Status code: 5[0-9][0-9]|Status code: 429'

try=1
for wait_after in 5 15 30 60 0; do
  case $try in
    1|3)
      echo "mvn-retry: try $try of $max, Maven Central"
      { "$@" --strict-checksums; echo $? > "$rcfile"; } 2>&1 | tee "$log"
      ;;
    *)
      echo "mvn-retry: try $try of $max, Google mirror of Maven Central ($mirror_url)"
      { MVNW_REPOURL=$mirror_url "$@" --strict-checksums -s "$here/mirror-settings.xml"; echo $? > "$rcfile"; } 2>&1 | tee "$log"
      ;;
  esac
  rc=$(cat "$rcfile")
  if [ "$rc" = 0 ]; then
    exit 0
  fi
  if ! grep -Eq "$download_failure" "$log"; then
    echo "mvn-retry: try $try failed (exit $rc) and it was not a download failure: not retried"
    exit "$rc"
  fi
  if [ "$try" -ge "$max" ]; then
    echo "mvn-retry: download failed on all $max tries (Maven Central and its mirror)"
    exit "$rc"
  fi
  echo "mvn-retry: try $try failed with a download error (exit $rc); next try in $wait_after s"
  sleep "$wait_after"
  try=$((try + 1))
done
