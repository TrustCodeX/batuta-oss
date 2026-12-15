# Worker transport pilot

From the repository root with Go, Git and Docker on ARM64, prepare the two binaries and runner. The output directory must be writable and shared with Docker. Do not reuse an output directory containing measurements you want to keep.

```bash
out=$(mktemp -d)
git archive 3022126 engine | tar -x -C "$out"
export GOARCH=arm64 GOOS=linux CGO_ENABLED=0
go -C "$out/engine" build -trimpath -ldflags="-s -w" -o "$out/baseline-bin" .
go -C engine build -trimpath -ldflags="-s -w" -o "$out/candidate" .
docker build --platform linux/arm64 -t batuta-17-runner -f tests/transports/Runner.Dockerfile tests/transports
TRIALS=1 bash tests/transports/run.sh "$out" jetstream http baseline celery
```

The default is three trials with history retained within each mode. The script runs modes sequentially in an internal Docker network, with fresh databases and synthetic local-only credentials. No host ports are published. The Python generator aborts on unhandled connection errors or duplicate completions. A completed trial does not rule out transparent client reconnects.

## Pilot · one trial per configuration

The baseline is v0.28.5 (3022126). The candidate engine matches 0702f92. The diagnostic slow-reminder sample used the candidate with a 15 s first cooldown. The final JetStream run used a 500 ms first cooldown and 15 s thereafter. HTTP does not start the notification loop. The raw samples in pilot include unsuccessful empty polls but exclude warmup. Compare the files by filename, since both HTTP variants use the same generator.

Each run warmed up with 20 jobs and then measured 25 seconds idle and 300 submissions at 150/s. Each task slept for 5 ms and persisted a small result. Two Batuta replicas had 1 vCPU each. 100 Python slots were split evenly between them. JetStream slots shared a connection and used durable pull, one hint per claim. HTTP slots used 10 s long polling. Celery used 10 processes of 10 threads each, late ACK, persistent quorum queue and PostgreSQL results. The runner had 4 vCPUs. PostgreSQL 17 and each broker had 2 vCPUs each. Celery persists task results while Batuta also persists workflow state and history.

| Mode | Idle SQL calls | Burst SQL calls | Submit to handler p50 / p95 / p99 (ms) | Drain (s) |
|---|---:|---:|---:|---:|
| Baseline HTTP | 11951 | 18935 | 858 / 3099 / 3247 | 6.147 |
| Candidate HTTP | 11949 | 19141 | 818 / 2846 / 2991 | 5.912 |
| JetStream | 601 | 7011 | 37 / 566 / 669 | 3.203 |
| Celery + RabbitMQ | 0 | 4200 | 1.2 / 2.5 / 3.9 | 2.051 |

Dispatch starts immediately before submission and ends at receipt of the claim or entry into the Celery handler. It includes producer backlog. For JetStream the internal ready-to-receipt p95 was 42.5 ms. PostgreSQL calls are deltas from pg_stat_statements for the application role, including scheduler work. Cumulative SQL time includes waits and is not CPU usage.

These are smoke measurements, not sustained throughput or a release guarantee. The first JetStream pass took 18.637 s to drain with a 16.546 s p99. The follow-up completed faster but one trial cannot isolate causality. Repeat with resource sampling, connection telemetry, reversed run order and injected failures before using the results to size infrastructure.
