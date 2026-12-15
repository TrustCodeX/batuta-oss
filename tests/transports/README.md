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

## JetStream · three consecutive bursts with retained history

Build the candidate as above. Run `TRIALS=3 bash tests/transports/run.sh "$out" jetstream` for each revision in a fresh output directory. Use fa3b3f4 as the **before** engine. Keep the database, broker and consumers alive across all three bursts within a series. No changes to the generator, hint cooldown or CPU limits. Each burst follows 25 seconds idle and adds 300 single-step workflows at 150/s. The admin token records one audit entry per start. Results for clients with different audit behavior can differ.

The previous active snapshot included all audit records. A revision change could load them again while holding the revision lock, and state comparison serialized them even on a completion without a new audit entry. The scheduler now excludes historical audit records, reads them separately for the audit endpoint and trims old entries transactionally on append. The active query separates live runs, terminal children of live parents and other scheduling data for partial indexes. Starts without idempotency keys and worker settlements omit worker presence from the query and JSON diff. Worker credentials stay in scope. Reads and fallback polls restore presence even when the revision number is unchanged. The lease protocol and broker payload are unchanged.

[Raw samples](consecutive/) include the intermediate experiments in order: audit-only, active-indexes, audit-index, presence-copy (an abandoned in-memory optimization), then the final query projection. These are local runs on a shared Docker host. Intermediate runs varied substantially and some overlapped other test setup. Do not attribute individual timing differences to a specific index. Revision lock time is cumulative SQL statement time across both replicas, including waits. Empty claims count HTTP 204 polls. The generator detects duplicate completions and unhandled errors, not transparent reconnects.

| Engine | Burst | Dispatch p95 (ms) | Ready to receive p95 (ms) | Empty polls | SQL calls | Revision lock SQL (ms) | Drain (s) |
|---|---:|---:|---:|---:|---:|---:|---:|
| before | 1 | 913.577 | 48.37 | 1 | 7027 | 3078.56 | 3.709 |
| before | 2 | 6777.465 | 2503.837 | 128 | 7206 | 10739.61 | 10.683 |
| before | 3 | 8240.654 | 3306.573 | 139 | 7324 | 12414.31 | 12.352 |
| after | 1 | 11.816 | 10.86 | 1 | 7271 | 54.17 | 3.041 |
| after | 2 | 4.638 | 3.618 | 0 | 7152 | 57.65 | 2.049 |
| after | 3 | 4.936 | 3.878 | 0 | 7155 | 75.33 | 2.05 |
