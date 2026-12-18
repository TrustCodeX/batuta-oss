# JetStream worker · experimental

Build the engine and SDK from this branch. Released v0.28.5 images do not include this example. HTTP remains available. Use a dedicated WORKER queue named stock, with no domain or AGENT tasks. The demo simulates a stock check, logs one line and returns a constant result.

## Local test

Use an empty disposable PostgreSQL database and a disposable JetStream server. Run these commands from the repository root, with Go matching engine/go.mod. The setup command creates a stream and consumer once. It needs provisioning rights only for this step.

```sh
export BATUTA_TEST_NATS_URL=nats://127.0.0.1:4222
go -C examples/jetstream run ./setup
export BATUTA_WORKER_NATS_URL="$BATUTA_TEST_NATS_URL"
export BATUTA_WORKER_NATS_STREAM=BATUTA_WORK
export BATUTA_WORKER_NATS_QUEUES=stock
export BATUTA_ADMIN_TOKEN="$(openssl rand -hex 32)"
export BATUTA_WORKER_TOKEN="$(openssl rand -hex 32)"
export BATUTA_URL=http://127.0.0.1:8080
: "${BATUTA_DATABASE_URL:?Set a disposable PostgreSQL connection URL}"
go -C engine run . &
```

Once the API is listening, run in the same shell.

```sh
curl -fsS -X PUT -H "Authorization: Bearer $BATUTA_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{"steps":[{"id":"check","type":"WORKER","queue":"stock","timeoutSeconds":60}]}' \
  "$BATUTA_URL/api/workflows/stock-demo/1"
curl -fsS -X POST -H "Authorization: Bearer $BATUTA_ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{}' "$BATUTA_URL/api/workflows/stock-demo/1/start"
env -u BATUTA_ADMIN_TOKEN -u BATUTA_DATABASE_URL NATS_URL="$BATUTA_TEST_NATS_URL" go -C examples/jetstream run .
```

Check the run in the console or GET /api/runs/{id} using the admin token. Expect COMPLETED, available=true and the log “Stock checked”. Stop the worker with Ctrl+C, then stop the background engine.

## Boundaries

- The engine accepts up to 32 comma-separated routes like stock,orders@west. Subjects are batuta.work.stock and batuta.work.orders.west. Use exact filters, separate NATS accounts per environment, TLS, a dedicated scoped worker credential and separate publisher and consumer credentials (BATUTA_WORKER_NATS_CREDS and NATS_CREDS file paths). Restrict publishing to configured subjects and consumption to the assigned durable, including required reply and ACK permissions. Never grant provisioning rights to runtime clients.
- Use a bounded stream with short retention. The demo uses one minute. A pending row may produce repeated hints, including stale ones. A hint carries only ready. It cannot authorize work. The worker calls the API once per hint with waitMs=0, ACKs on a claim or empty result and requests delayed redelivery on error. Logs, heartbeats and completion use HTTP. Make handlers idempotent.
- To roll back, start ordinary HTTP workers, then remove all BATUTA_WORKER_NATS_* settings and restart each engine. Do not drop queue tables. Existing event integrations use separate settings.

### Reconnecting workers

The example uses `nats.CustomReconnectDelay(batuta.ReconnectDelay)` with unlimited
reconnects. Configure multiple addresses in `NATS_URL` for failover. The Go SDK
randomizes each poll retry independently, starting at 250–500 ms and doubling
up to 2.5–5 seconds. A successful poll resets the interval. Cancellation stops
the wait. The SDK keeps the three-attempt limit on terminal updates using
the same lease and output. Handlers must still tolerate redelivery.
