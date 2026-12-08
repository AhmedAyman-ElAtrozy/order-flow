# Memory the stack needs (Task 32)

## Configured limits (`docker-compose.yml`, `deploy.resources.limits.memory`)

| Service | Limit, MiB | Notes |
|---|---|---|
| postgres | 512 | one database, four schemas |
| kafka | 1024 | KRaft single broker; JVM heap `-Xms256m -Xmx512m` |
| kafka-init | 384 | one-shot at start: creates the four topics, then exits (heap `-Xmx128m`) |
| redis | 128 | rate limit and 2 s cache only; no persistence |
| order-orchestrator | 256 | static Go binary |
| inventory | 768 | JVM sized from the limit (`-XX:MaxRAMPercentage=70`) |
| payment-adapter | 192 | Node.js |
| api-identity | 256 | Node.js (NestJS) |
| **Total, long-running** | **3136** | |
| **Total at start** (kafka-init still running) | **3520** | |

These are **ceilings**, not measurements: a container that reaches its limit is killed (and restarted by `restart: unless-stopped`).

## Measured

There is one `docker stats` snapshot of the healthy stack, taken after the Task 32 clean-clone run: idle after one smoke run, not under load.
- The values, with the free memory before and after each step, are quoted in [`docs/release/raw/compose/README.md`](../release/raw/compose/README.md).
- Raw files: `docker-stats.txt` and `clean-clone.log`.

## The machine budget

- **The Docker VM needs room for the whole stack, plus the image builds.** The first `docker compose up` builds four images: Maven and Go compile inside Docker. This laptop's Docker Desktop VM has a 7866 MB limit (`docs/perf/raw/baseline/env.json`).
- **On a 16 GB machine,** close other large applications before the first build.
- **The test suites and scripts that run the services on the host** (`dev.ps1 up` + host processes) do not need these images; they need only Postgres, Kafka and Redis.
- **A GitHub-hosted runner (2 vCPU, about 7 GB) runs the image build and the smoke test** in the `stack-smoke` job.
