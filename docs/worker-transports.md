# Worker transports · implementation plan

Resume here after each change. Check off only verified outcomes, append commands and gaps below, and review the next item before changing scope. Baseline v0.28.5. This is a roadmap, not a release announcement.

## Contract

HTTP remains the default. Opt in per queue and domain without modifying workflows. PostgreSQL owns readiness, priority, pauses, rate limits, identity, retries and leases. A message is a wake-up hint, never a credential or a grant. One hint invites one authenticated nonblocking claim on that queue. The scheduler chooses the best eligible task, which can differ from the one that caused the hint. Acknowledge stale hints and successful reservations, retry transient errors. Heartbeat, logs and completion continue through the existing API. Consumers must tolerate redelivery and make external effects idempotent.

## Milestones in order

- [ ] 1. PostgreSQL outbox and transport boundary. Reuse the transactionally maintained ready projection as the pending set. Track delivery separately, bound retries, recover after crash, coordinate replicas. Verify rollback, delays, cancellation and disabled mode.
- [ ] 2. JetStream publisher. Explicit queue/domain allowlist, dedicated subjects and stream, no payload or secrets. Validate isolation, broker outage, reconnect and duplicate notices. Keep HTTP available.
- [ ] 3. Go SDK consumer and runnable example. Durable pull, explicit ACK, cancellation and backpressure. Validate a real workflow, cross-replica renewal, logs, completion, stale notices and lease expiry.
- [ ] 4. Operations. Add metrics for age, delivery, retries and claims, queue view, least-privilege setup, bilingual integration docs and changelog. Test rolling upgrades and rollback to HTTP.
- [ ] 5. Compare v0.28.5 HTTP, new HTTP, JetStream and Celery/RabbitMQ with identical workers, idle interval and bursts. Repeat with two engines and broker/engine failures. Save harness, hardware, samples, p50/p95/p99, throughput, API/DB CPU, memory, connections, disconnects, duplicate effects and recovery. Review before release.
- [ ] 6. RabbitMQ adapter after JetStream validation. Reuse contract tests, verify publisher confirms and competing consumers.
- [ ] 7. Assess Kafka demand and partition/rebalance semantics before implementing. Track SDK parity separately.

## Progress

Initial scope is ordinary WORKER tasks. AGENT and other specialized clients keep their existing authorization paths. No production configuration or release is implied by this plan.
