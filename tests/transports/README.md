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

## Sustained JetStream with fault injection

The current generator uses 100,000 historical runs and keyed retries. See [the new measurements](#jetstream-with-100000-historical-runs). To reproduce the original 20,000-run experiment below, use commit 09f3aec for the harness and engine.

Use the candidate build and runner above. The host also needs Python 3. Run sequentially with a separate output directory per test. The harness creates disposable containers on a dedicated internal Docker network. Only use the run.sh entry point. The fault controller kills and restarts the named containers created by that run.

```bash
for limit in 64 8; do
  trial=$(mktemp -d)
  cp "$out/candidate" "$trial/candidate"
  INFLIGHT="$limit" bash tests/transports/run.sh "$trial" sustained
  echo "$trial"
done
```

### Method

- Engine e8f191f, two replicas, PostgreSQL 17 with pg_stat_statements, NATS 2.11 JetStream, same Docker CPU/memory limits as the pilot. The two replicas share one database. The broker restarts in the same container with its storage intact.
- One warmup, then SQL fixtures from that completed workflow for 20,000 historical rows and 5,000 total audit entries. The fixture changes run and task IDs and workflow input keys. It models storage volume only. Run ANALYZE before measuring.
- 100 Python pull slots on a shared NATS connection. One WORKER task, 5 ms simulated work, 15 s response timeout, two retries allowed. Each logical ID is counted on receipt and again after the simulated effect. No real downstream service. No HTTP polling fallback for broker failure.
- 18,000 distinct starts scheduled at 150/s for 120 s. Bound client admission from start through completion. Allow up to another 120 s for backlog, cancel remaining producer requests, then allow 5 s for workers before a database snapshot. The timed-out requests can still commit. A bounded test can leave scheduled requests unsent.
- SIGKILL broker at 30 s, replica A at 55 s, B at 80 s. Start each again five seconds later. Check the six events in faults.jsonl. Workers and starts alternate between Docker DNS addresses, without a health-aware proxy. One retry on the other address for connection-establishment failures. Ambiguous starts are not retried. Worker calls can retry once on transport or server errors. Starts use no idempotency key, matching the original pilot.
- Postgres reconciliation compares input keys, acknowledged run IDs, run and final task status, final attempt IDs and the remaining queue. Duplicate worker effects are counted by logical ID. No claim about exactly-once external side effects. Fetch timeouts include normal idle waits.
- In sustained.jsonl, dispatch measures actual submission through first claim receipt. Scheduled includes client backlog. Ready starts at task readyAt. Percentiles only cover tasks received. Cohorts for these three metrics use scheduled time, while HTTP and SQL use wall-clock windows. A late submission may land in a different window. Use total for the complete distribution. HTTP includes retry attempts and transport errors. API latencies cover successful responses. SQL calls include scheduler work and locks. CPU comes from docker stats sampled roughly every two seconds with 100% equal to one core. Memory is container usage. CPU and rates below cover seconds 0–120 only.
- The 64-slot capture predates extra fields for actual-send cohorts and the guard against double release after a lost start acknowledgment. A committed start without an acknowledgment may transiently free an extra slot in that capture. The 8-slot run uses the guard. Both use the same engine binary.

### Results and interpretation

Rebuild the table with `python3 tests/transports/summarize_sustained.py`. [Raw 64-slot capture](sustained/64/) and [raw 8-slot capture](sustained/8/) include the output, injection times, resource samples and diagnostic plans. The slot counts here describe the producer admission limit. Both runs use 100 consumers.

| Measure | 64 in flight | 8 in flight |
|---|---:|---:|
| Completion acknowledgments at 120 s | 7329 | 7866 |
| Client HTTP attempts/s (first 120 s) | 195.2 | 207.4 |
| Successful HTTP responses/s (first 120 s) | 185.4 | 196.9 |
| SQL calls/s (first 120 s) | 1479.9 | 1572.5 |
| Engine CPU cores, mean (first 120 s) | 0.207 | 0.146 |
| PostgreSQL CPU cores, mean (first 120 s) | 0.816 | 0.829 |
| Time including drain (s) | 245.036 | 245.196 |
| Dispatch p95 (ms) | 1172.466 | 238.382 |
| Scheduled to receipt p95 (s) | 148.98 | 145.879 |
| Ready to receipt p95 (ms) | 479.531 | 229.732 |
| start HTTP p95 (ms) | 769.887 | 41.557 |
| poll HTTP p95 (ms) | 28.155 | 15.652 |
| complete HTTP p95 (ms) | 762.857 | 39.579 |
| Never submitted | 6053 | 5830 |
| Submitted logical IDs | 11947 | 12170 |
| Submitted without a persisted run | 81 | 1 |
| Acknowledged starts | 11839 | 12168 |
| Persisted without acknowledgment | 27 | 1 |
| Persisted runs | 11866 | 12169 |
| Completed IDs | 11866 | 12169 |
| Acknowledged but unfinished or missing | 0 | 0 |
| Duplicate runs | 0 | 0 |
| Extra deliveries | 0 | 0 |
| Extra simulated effects | 0 | 0 |
| Extra task attempts | 0 | 0 |
| Queued at snapshot | 0 | 0 |

Both clients reconnected once after the broker crash. All persisted tasks completed. Some starts failed before persistence and others committed without a response. The latter include potential cancellations at the producer deadline (start_None). Check run identity before retrying an ambiguous request. Neither configuration sustained the offered rate. Reducing admission lowered observed dispatch latency but left a large producer backlog. One trial per configuration does not isolate causality.

During the runs, a separate read-only EXPLAIN ANALYZE on the active execution query found sequential scans for 39 and 4 active runs. In each same-snapshot comparison, discouraging sequential scans locally changed execution time from 11.298 to 2.260 ms and 9.335 to 0.267 ms respectively. These are diagnostic samples, not a benchmark of an engine change. The settings were rolled back immediately. Investigate planner estimates and revision lock hold time before release.

## JetStream with 100000 historical runs

Use the candidate engine and harness from 1286bc9 and the loop under [fault injection](#sustained-jetstream-with-fault-injection). Rebuild the table with `python3 tests/transports/summarize_sustained.py --history 100000`. [64 in flight](sustained-100k/64/) and [8 in flight](sustained-100k/8/) contain the six Docker fault events, container resource samples and client/SQL measurements.

The generator still schedules 18,000 single-step workflows at 150/s for two minutes, with 100 pull consumers. SIGKILL and restart the broker, A, then B at 30, 55 and 80 seconds, each with five seconds offline. CPU limits and the five-second observation tail are unchanged. Each database starts with 100,000 synthetic completed runs plus warmup and a full 5,000-entry audit log. Seeding occurs after schema installation. This does not measure initial upgrade time.

Each logical start now uses a stable Idempotency-Key and identical input across up to four HTTP attempts on alternating replicas after transport failures or 5xx responses. Completion retries keep the same lease and result. An ambiguous poll can strand a lease until expiry. Worker effects are simulated. Successful recovery requires client behavior as well as engine support. The original test used unkeyed starts, so differences cannot be ascribed solely to engine changes.

The active projection is maintained by triggers. Independent WORKER-only runs take a shared revision lock and lock their own run for settlement. A short revision update still serializes commits. The old revision_locks metric counts only SELECT FOR UPDATE, excluding KEY SHARE and UPDATE. A zero there does not imply zero contention. Other workflow types and admission-controlled starts retain the scheduler path. A reminder is eligible after 25 ms and subsequent reminders after 15 s. A failed publication releases only the affected reservation.

| Measure | 64 in flight | 8 in flight |
|---|---:|---:|
| Start acknowledgments at 120 s | 18000 | 18000 |
| Last completion acknowledgment (s) | 120.029 | 120.131 |
| Empty claims | 2641 | 39 |
| Before faults, dispatch p95 (ms) | 4.3 | 4.678 |
| Transport or HTTP errors in first 120 s | 2184 | 2380 |
| Completion acknowledgments at 120 s | 17999 | 17998 |
| Client HTTP attempts/s (first 120 s) | 490.2 | 470.1 |
| Successful HTTP responses/s (first 120 s) | 472.0 | 450.3 |
| SQL calls/s (first 120 s) | 4167.0 | 4078.9 |
| Engine CPU cores, mean (first 120 s) | 0.2 | 0.19 |
| PostgreSQL CPU cores, mean (first 120 s) | 0.557 | 0.417 |
| Time including drain (s) | 125.234 | 125.241 |
| Dispatch p95 (ms) | 187.066 | 22.714 |
| Scheduled to receipt p95 (s) | 4.34 | 2.726 |
| Ready to receipt p95 (ms) | 171.627 | 22.186 |
| start HTTP p95 (ms) | 30.991 | 3.705 |
| poll HTTP p95 (ms) | 276.091 | 3.281 |
| complete HTTP p95 (ms) | 29.202 | 2.918 |
| Never submitted | 0 | 0 |
| Submitted logical IDs | 18000 | 18000 |
| Submitted without a persisted run | 0 | 0 |
| Acknowledged starts | 18000 | 18000 |
| Persisted without acknowledgment | 0 | 0 |
| Persisted runs | 18000 | 18000 |
| Completed IDs | 18000 | 18000 |
| Acknowledged but unfinished or missing | 0 | 0 |
| Duplicate runs | 0 | 0 |
| Extra deliveries | 0 | 0 |
| Extra simulated effects | 0 | 0 |
| Extra task attempts | 0 | 0 |
| Queued at snapshot | 0 | 0 |

Both runs accepted the offered load and cleared the backlog after the broker returned. Neither maintained 150 completions every second. The last acknowledgments arrived 29 and 131 ms past the two-minute window. The extra five seconds in the drain measurement include observation time. Each client disconnected and reconnected once. Transient request failures were recovered in this test.

With 8 outstanding workflows, the producer kept more work locally during the outage. Even including that wait, p95 was lower in this pair of samples. Early reminders can produce redundant polls, especially with 64 outstanding workflows. Compare empty claims as well as latency before tuning. One sample per limit and simulated effects cannot establish exactly-once delivery in external systems.

The [64-slot query plan](sustained-100k/64/plans.txt) scanned four rows in the active projection and took 1.701 ms overall. This is one diagnostic snapshot. Monitor dead tuples and vacuum behavior on longer runs.

### JetStream recovery with 500 and 1,000 workers

Prepare the ARM64 candidate and runner as above, then run `bash tests/transports/p8.sh "$out"`
from the repository root with Docker, Python 3, OpenSSL and several GiB of free space.
The script seeds one million synthetic completed runs on PostgreSQL 17, keeps
history across sizes and removes its isolated containers on exit. Logs stay under
the output directory.

Each worker uses its own NATS connection and pull subscription. They share an
event loop and HTTP pool in one external container. The test verifies that all
pulls are waiting on one durable consumer (limit 2,048) before starting work.
It measures recovery at a target of 150 starts/s, not saturation or 1,000 processes.

1. Submit 1,200 tasks and drain the queue.
2. Kill the standalone broker, accept 300 starts and wait three seconds after
   submission. Restart the broker with storage intact. Measure the last reconnect,
   first completion and last completion from the restart request.
3. Run 300 more tasks. Kill engine A while one additional lease is held, then
   complete that task via B and run 300 tasks with only B available.
4. Restart A, check both readiness endpoints and run 1,200 more tasks.
5. Check all 3,301 inputs and returned IDs against completed PostgreSQL rows,
   reject duplicate claims and verify an empty task queue.

Starts use idempotency keys. The HTTP client alternates endpoints on transient
failures. This exercises client failover, not a load balancer, database failover,
loss of JetStream storage or exactly-once external effects. Latency includes
the time from the initial start request through the completion response.

The runner staggers NATS reconnect intervals from 400 to 800 ms. For HTTP it
makes up to nine attempts with randomized exponential delays capped at one
second. Retry counters in the result are grouped by phase, operation, engine
(0 for A, 1 for B) and exception class or HTTP status. The retry policy is
local to the benchmark. An interrupted run without the final database check
is inconclusive even when every client reconnected.

### Reproduce the original 1,000-client policy

Run `P8_REPLAY=1 bash tests/transports/p8.sh "$out"` for three rounds of the
original Python worker policy with error instrumentation. Each round uses
1,000 independent clients, a common 400 ms broker retry, and six alternating
HTTP attempts with linear 20 ms increments. Connection errors, response codes,
and the phase are recorded even on failure. The six attempts allow only 300 ms
of scheduled sleeps before the last request, excluding time in requests.
A successful replay cannot establish what caused an earlier failure.
Engine logs and a final database count are saved even on early termination.

### Three-replica JetStream with the Go SDK

Prepare the candidate and runner above. Run from the repository root with an
absolute Docker-shared output path, a Python 3 host and ARM64 Docker.

```bash
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go -C examples/jetstream build -o "$out/p9workers" ./p9workers
bash tests/transports/p8.sh "$out" p9
P9_BURST=1 bash tests/transports/p8.sh "$out" p9
```

The default experiment runs ten-second windows targeting 300, 500 and 1,000
starts per second in sequence. It uses 1,024 producer connections. The separate
burst uses a fresh database and 4,096 producer connections for four seconds
at 1,000 starts per second. The Go binary runs 1,000 SDK workers with individual
NATS connections and a shared HTTP pool in an external container. Only its
queue-scoped credential is passed to the Go process.

The host kills the current stream leader three seconds into each window
(one second for the burst). It restarts the same container after observing a
different stream leader and a live consumer leader, with at least five seconds
offline. The consumer and stream both have three replicas. Their leaders may
differ. The controller verifies that followers are current before proceeding.
All broker processes run on one Docker host. This excludes host failure,
quorum loss and loss of broker storage.

- `scheduled_per_sec` counts client submissions. `wire_in_window` counts unique
  start requests at the HTTP header-send hook, and `accepted_in_window` counts
  successful responses within the window. Neither measures completions.
- `election_ms` includes Docker command time, polling and consumer availability.
  `sync_ms` runs from Docker start returning until both replica groups are current.
- `p95_ms` is PostgreSQL run creation to final update, excluding producer wait.
  `elapsed_s` includes the failure, client retries, drain and reconciliation.
- The run fails on missing or unexpected IDs, duplicate handler calls, pending
  work, or disconnected clients failing to rejoin. Starts reuse their idempotency
  keys. The synthetic handler sleeps for 5 ms without external effects.

### Sustained granular writes

Use the same ARM64 engine and Go workers as the three-replica test. Build the
candidate from this checkout. Run `bash tests/transports/p8.sh "$out" p10`.
Both engines enable `BATUTA_GRANULAR_RUNS=true`. The generator runs paired
900-second windows in ascending order at 300, 500 and 1,000 scheduled starts/s.
The second window at each rate kills the current stream leader halfway through.
For a short smoke test set `P10_SECONDS=30`. The full experiment takes over
90 minutes including seeding, draining and checking the database.

The producer allows up to 4,096 starts awaiting claims or HTTP responses.
It skips scheduled arrivals when that bound is reached and reports them as
`not_submitted`. Those arrivals never become Batuta runs. Compare
`wire_in_window`, `accepted_in_window`, `completed_in_window` and final
`completed` separately. The last includes drain time. The database check
matches every submitted identifier and returned run ID, compares handler
counts and checks queue depth. The same database retains history across
windows. No data or traffic goes to a production broker.

### Isolated sustained trials

Run `bash tests/transports/p8.sh "$out" p11` to recreate the internal network,
database, million historical runs, engines, broker and workers for every
scenario. The wrapper continues after a failed trial and exits nonzero if
any failed. Each trial stores the summary in its own p9.log and independent
database counts by status in final.txt. The generator still reports skipped
arrivals as a capacity failure, even if every submitted run completes.

An outstanding slot belongs to one input ID. A claim, exhausted start retries
or 120 seconds without a claim releases the slot. Late claims cannot release
another ID. Slot expiry (`expired_slots`) is independent of task timeouts.
HTTP jobs are bounded separately. Compare `submitted`, `accepted_total`,
`db_distinct`, `db_total`, `handler_calls` and `completed` after drainage.
Use `completed_in_window` divided by the window for sustained throughput.

### Audit batches and PostgreSQL 17 commit latency

Run `bash tests/transports/p8.sh "$out" p12` with the same binaries as p11.
This adds the 200/s reference pair, enables batched audit retention, and
measures WAL and I/O time with PostgreSQL durability settings unchanged.
`postgres.stats` contains three-second samples in the column order of p12.sql.
Use differences of cumulative counters over the load window. The last columns
are instantaneous observations. A wait count is a sampled session, not a
duration. Checkpoint write time includes pacing. The two .commit files contain
Prometheus commit histograms captured after drainage. Sum corresponding buckets
before calculating quantile bounds. Only successful commits are included.

### Worker batches

Run `bash tests/transports/p8.sh "$out" p13` to enable worker batching
and add 250 starts/s to the P12 matrix. With one fresh database per
scenario, allow at least 150 minutes plus seeding and drainage. Compare
successful settlement commits with handler calls, and check each database
outcome independently. Queue commits can include empty polls. A run that
skips scheduled arrivals fails the load criterion even if all sent IDs
reconcile. Discard interrupted measurements with gaps in postgres.stats.

### Independent starts and endurance

Build the engine and Go SDK worker pool as above. Use a dedicated ARM64 Docker
host and a fresh output directory. Allow one hour plus seeding and drainage.

```bash
bash tests/transports/p8.sh "$out" p14
bash tests/transports/p8.sh "$out" p15
```

P14 runs 500 starts/s for 900 seconds twice, first without failure, then
with stream leader loss halfway through. P15 runs 250/s for 1,800 seconds
with the same fault. Each trial seeds a fresh PostgreSQL with a million
terminal runs. Both modes enable granular runs, audit, worker and start
batches. Report unsent arrivals even when every accepted ID reconciles.
A nonzero exit can indicate a missed load target. Inspect p9.log and final.txt.

To check archived version deletion separately, set BATUTA_TEST_DATABASE_URL
to an isolated PostgreSQL test database, then run
`BATUTA_TEST_MILLION_HISTORY=true go -C engine test -timeout 10m -count=1 -v -run '^TestPostgresDeleteDefinitionSkipsHistory$'`.
The test creates and drops a temporary schema.
