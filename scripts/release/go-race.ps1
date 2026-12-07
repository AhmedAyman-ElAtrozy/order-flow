<#
.SYNOPSIS
  Task 31: the Orchestrator's Go tests under the race detector, in a Linux container.

.DESCRIPTION
  `go test -race` needs cgo, and this Windows machine has no C compiler. So, as in Week 3, the
  suite runs in the local `golang:1.26` image (Debian 13), on the compose network `orderflow-net`.
  - The repository is mounted read-only.
  - The database is reached at postgres:5432 and Kafka at kafka:19092.
  - `nodejs` is installed from Debian, because the contract validation and the payment-adapter
    child process both need node.
  - The secrets are passed by NAME only (`-e NAME`), so their values never appear on a command line.
  Exit code: the container's exit code. 0 means every package passed; the output also counts
  `DATA RACE` reports.
#>
$ErrorActionPreference = 'Stop'
$Root = Split-Path (Split-Path $PSScriptRoot -Parent) -Parent
. (Join-Path $Root 'scripts\lib\services.ps1')
$d = Get-DevEnv
foreach ($k in 'ORDERS_DB_PASSWORD', 'PAYMENTS_DB_PASSWORD', 'PAYMENT_SERVICE_TOKEN', 'PAYMENT_CALLBACK_SECRET') {
    [Environment]::SetEnvironmentVariable($k, $d[$k], 'Process')
}
# The container script is a file (go-race.sh), never an inline string: Windows PowerShell 5.1
# mangles double quotes inside native arguments, and a mangled script once "passed" having
# tested nothing. go-race.sh fails when no package result is printed.
$ErrorActionPreference = 'Continue'
& docker run --rm --network orderflow-net -v "${Root}:/src:ro" -w /src/services/order-orchestrator `
    -e ORDERFLOW_INTEGRATION=require -e ORDERS_DB_HOST=postgres -e ORDERS_DB_PORT=5432 `
    -e PAYMENTS_DB_HOST=postgres -e PAYMENTS_DB_PORT=5432 -e KAFKA_BROKERS=kafka:19092 `
    -e ORDERS_DB_PASSWORD -e PAYMENTS_DB_PASSWORD -e PAYMENT_SERVICE_TOKEN -e PAYMENT_CALLBACK_SECRET `
    -e GOFLAGS=-buildvcs=false golang:1.26 bash /src/scripts/release/go-race.sh
exit $LASTEXITCODE
