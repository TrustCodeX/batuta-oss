# Worker transports · implementation plan

Resume here after each change. Check off only verified outcomes, append commands and gaps below, and review the next item before changing scope. Baseline v0.28.5. This is a roadmap, not a release announcement.

## Contract

HTTP remains the default. Opt in per queue and domain without modifying workflows. PostgreSQL owns readiness, priority, pauses, rate limits, identity, retries and leases. A message is a wake-up hint, never a credential or a grant. One hint invites one authenticated nonblocking claim on that queue. The scheduler chooses the best eligible task, which can differ from the one that caused the hint. Acknowledge stale hints and successful reservations, retry transient errors. Heartbeat, logs and completion continue through the existing API. Consumers must tolerate redelivery and make external effects idempotent.

## Live configuration

- [x] Admin route editor, read-only JetStream lookup, shared overrides, conflict detection and audit. [Setup and tests](worker-notifications.md).
- [x] Two PostgreSQL replicas apply the selection without restarting and preserve outstanding leases. The browser smoke test covers mobile, desktop, reload and rollback.
- [ ] Include the editor and broker permissions in the bilingual portal when the feature ships.

## Milestones in order

- [x] 1. PostgreSQL outbox and transport boundary. Reuse the transactionally maintained ready projection as the pending set. Track delivery separately, bound retries, recover after crash, coordinate replicas. Verify rollback, delays, cancellation and disabled mode.
- [x] 2. JetStream publisher. Explicit queue/domain allowlist, dedicated subjects and stream, no payload or secrets. Validate isolation, broker outage, reconnect and duplicate notices. Keep HTTP available.
- [x] 3. Go SDK consumer and runnable example. Durable pull, explicit ACK, cancellation and backpressure. Validate a real workflow, cross-replica renewal, logs, completion, stale notices and lease expiry.
- [ ] 4. Operations. Add metrics for age, delivery, retries and claims, queue view, least-privilege setup, bilingual integration docs and changelog. Test rolling upgrades and rollback to HTTP.
- [ ] 5. Compare v0.28.5 HTTP, new HTTP, JetStream and Celery/RabbitMQ with identical workers, idle interval and bursts. Repeat with two engines and broker/engine failures. Save harness, hardware, samples, p50/p95/p99, throughput, API/DB CPU, memory, connections, disconnects, duplicate effects and recovery. Review before release.
- [ ] 6. RabbitMQ adapter after JetStream validation. Reuse contract tests, verify publisher confirms and competing consumers.
- [ ] 7. Assess Kafka demand and partition/rebalance semantics before implementing. Track SDK parity separately.

## Progress

Initial scope is ordinary WORKER tasks. AGENT and other specialized clients keep their existing authorization paths. No production configuration or release is implied by this plan.

### 2026-12-15 · experimental branch

- [x] PostgreSQL projection plus cascading reminder rows. Tests cover rollback, delayed and paused work, AGENT exclusion from notices, deletion, concurrent reservations, default-off and incomplete configuration.
- [x] JetStream integration with a disposable broker and PostgreSQL 17. The engine accepted work while the broker was paused at startup. After resuming it, the Go worker logged “Stock checked” and completed the workflow on the next reminder. Initial synchronous connect delayed HTTP startup, so the connection now starts independently.
- [x] Go SDK wait hook, immediate HTTP claim, explicit ACK/NAK, stale hints and lost ACK handling. [Local reproduction](../examples/jetstream/README.md).
- [x] Milestone 3. Automate the manual outage scenario, test a worker disconnect during execution, verify lease expiry and heartbeat across replicas with a live broker. Review queue isolation for credentials that can claim AGENT tasks. Notified polls exclude AGENT on both storage backends. Dedicated queues remain recommended.
- [ ] Before benchmarking, measure dispatcher idle SQL cost and burst latency. Original starting values are 100 ms between scans per replica, batches of 32 notices per route and a 15 s reminder while still queued. Compare event-driven wakeups plus periodic reconciliation. These are implementation defaults, not performance guarantees.

### Milestones 3 and 4

- Run `python3 tests/jetstream-recovery.py` with Docker and Go. This isolates two engines, a paused broker, Go SDK consumer, abandoned lease, stale claim, cross-replica heartbeat/log/completion and HTTP rollback.
- [Operations, staged changelog and integration guide in EN and PT](worker-notifications.md). The console and Prometheus expose replica-local counters. Keep the public release portal on its published version until release.
- Post-commit queue watches trigger local scans. Remote commits and timers reconcile every second. Each route reserves up to 32 hints at once. The first reminder is eligible after 25 ms, subsequent ones after 15 s. The first run exposed a tail near the original 15 s cooldown.

- [x] Mixed versions using `BATUTA_TEST_PREVIOUS_ENGINE` pointing at a locally built 3022126 engine. A workflow written by the old replica completed through the new SDK. The previous HTTP worker path claimed a new run and settled through the new engine.
- [x] [Pilot, reproducible harness and raw measurements](../tests/transports/README.md). 100 slots, 25 s idle, 300 submissions, one trial per mode.
- [ ] Resume with repeated runs, broker and engine interruption during bursts, explicit reconnect counters, container CPU, memory and connection samples. Check for throughput collapse from revision locking. Keep RabbitMQ and Kafka adapters separate until the JetStream results have been reviewed.
- [x] Reproduced dispatch degradation across consecutive JetStream bursts with retained history. Separated historical audit and worker presence from the execution path. See [measurements and intermediate runs](../tests/transports/README.md#jetstream--three-consecutive-bursts-with-retained-history).
- [ ] Before rollout, measure index creation on a production-sized copy, including the startup transaction timeout and write blocking. Repeat under sustained load with audit retention at capacity.
- [x] [Sustained JetStream, full audit retention, broker crash and sequential replica crashes](../tests/transports/README.md#sustained-jetstream-with-fault-injection). All persisted tasks completed without duplicate simulated effects. Both admission limits failed to keep up with 150 starts/s. Requests without acknowledgment require reconciliation.
- [x] Profile the active scan, narrow the revision lock and repeat the fault schedule with keyed retries. See [100,000 historical runs](../tests/transports/README.md#jetstream-with-100000-historical-runs).
- [ ] Measure upgrade time on an existing database and test longer outages, lease expiry and real downstream idempotency before release.
