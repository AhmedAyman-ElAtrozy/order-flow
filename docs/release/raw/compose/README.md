# Task 32 clean-clone compose run (raw)

Written by `scripts/release/clean-clone-compose.sh` on 2026-12-08:
- **Clone:** a fresh `git clone` of `chore/task-32-ci-hardening` (commit `189e3d5`) into an empty temp folder outside the repository.
- **Isolation:** compose project `ofclean`, its own volumes.
- **Commands:** only the documented ones (`node scripts/init-env.mjs`, `docker compose build`, `docker compose up -d --wait`, `node scripts/smoke.mjs`, `node scripts/compose-check.mjs`, `docker compose down -v`).

| File | What |
|---|---|
| `clean-clone.log` | every step's output, its exit code, its duration, and free memory before and after |
| `smoke.json` | the 9 smoke checks through the gateway |
| `compose-check.json` | the compose hardening checks, including the secret scan of the cloned history |
| `docker-stats.txt` | `docker stats --no-stream` with the whole stack up and healthy |
| `compose-ps.txt` | service states (kafka-init `Exited (0)`, the rest healthy) |

**Memory during the run** (`clean-clone.log`): 4005 MB free before the build, 2076 MB before `up`, and 1145 MB before the smoke. The `up` step **started below the 2.5 GB floor**: this script does not enforce the floor. It ran and passed.

**Measured container memory**, one snapshot with the stack healthy (`docker-stats.txt`):

| Container | Used / limit |
|---|---|
| api-identity | 109.4 MiB / 256 MiB |
| order-orchestrator | 9.305 MiB / 256 MiB |
| inventory | 286.6 MiB / 768 MiB |
| payment-adapter | 26.52 MiB / 192 MiB |
| kafka | 388.1 MiB / 1 GiB |
| postgres | 99.68 MiB / 512 MiB |
| redis | 5.926 MiB / 128 MiB |

This is idle after one smoke run, not under load.
