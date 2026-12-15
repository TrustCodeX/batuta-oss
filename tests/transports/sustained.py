"""Sustained JetStream test. Run through run.sh sustained in a disposable network."""

import asyncio
import json
import os
import time
from collections import Counter, defaultdict
from datetime import datetime

import aiohttp
import nats
import psycopg2
from nats.js.api import ConsumerConfig, RetentionPolicy

from bench import ADMIN, ENGINE, WORKER, SLOTS, RATE, difference, quantiles, stats

DURATION = 120
N = DURATION * RATE
PATH = "/api/workflows/sustained/1"
phases = [(0, "steady"), (30, "broker"), (55, "replica-a"), (80, "replica-b"), (105, "tail")]
events = Counter()
requests = []
claims = defaultdict(list)
effects = Counter()
accepted = {}
done = set()
last_completion = 0
LIMIT = int(os.environ.get("INFLIGHT", "64"))
assert LIMIT > 0
capacity = asyncio.Semaphore(LIMIT)
outstanding = set()
sent = {}
origin = 0


def emit(**data):
    print(json.dumps(data), flush=True)


def elapsed():
    return time.monotonic() - origin


def db():
    return psycopg2.connect(
        host="batuta-celery-pg", dbname="batuta", user="postgres", password="benchmark-local-only"
    )


def seed():
    # Copy a real completed run, replacing identifiers. No live tasks in this fixture.
    with db() as conn, conn.cursor() as c:
        c.execute("""INSERT INTO batuta_record(bucket,record_key,payload,run_created_at)
        SELECT 'runs','old-'||i,
        jsonb_set(jsonb_set(jsonb_set(payload,'{id}',to_jsonb('old-'||i)),
            '{input,id}',to_jsonb('old-'||i)), '{tasks,processar,0,id}',to_jsonb('old-task-'||i)),
            run_created_at
        FROM batuta_record CROSS JOIN generate_series(1,100000) i
        WHERE bucket='runs' AND payload->>'status'='COMPLETED'""")
        assert c.rowcount == 100000
        c.execute("""INSERT INTO batuta_record(bucket,record_key,payload)
          SELECT 'audit','old-'||i,jsonb_build_object('id','old-'||i,'at','2025-01-01T00:00:00Z',
            'action','run.start','runId','old-'||i)
          FROM generate_series(1,5000-(SELECT count(*)::int FROM batuta_record WHERE bucket='audit')) i""")
        c.execute("UPDATE batuta_revision SET revision=revision+1")
        c.execute("ANALYZE batuta_record")
        c.execute("SELECT bucket,count(*) FROM batuta_record GROUP BY bucket")
        emit(seed=dict(c.fetchall()))


async def post(client, replica, kind, path, body):
    headers = {"Authorization": "Bearer " + (ADMIN if kind == "start" else WORKER)}
    if kind == "start":
        headers["Idempotency-Key"] = "sustained-" + body["input"]["id"]
    for attempt in range(4):
        base = ENGINE[replica ^ (attempt % 2)]
        start = time.monotonic()
        status = None
        retry = False
        try:
            async with client.post(base + path, json=body, headers=headers) as r:
                status = r.status
                result = await r.json() if status in (200, 201) else None
                if status in (200, 201, 204):
                    return status, result
                retry = status >= 500
        except (aiohttp.ClientError, asyncio.TimeoutError) as ex:
            status = type(ex).__name__
            retry = True
        finally:
            requests.append((start - origin, kind, status, (time.monotonic() - start) * 1000))
        if not retry:
            break
        if attempt:
            await asyncio.sleep(0.05 * attempt)
    return None, None


def release(key):
    # A lost HTTP start response may still have committed and reached a worker.
    if key in outstanding:
        outstanding.remove(key)
        capacity.release()


async def worker(client, js, slot):
    global last_completion
    sub = await js.pull_subscribe_bind(consumer="bench", stream="WORK")
    while True:
        try:
            (hint,) = await sub.fetch(1, timeout=2)
        except (nats.errors.Error, asyncio.TimeoutError) as exc:
            events[type(exc).__name__] += 1
            await asyncio.sleep(0.01)
            continue
        status, claim = await post(
            client,
            slot % 2,
            "poll",
            "/api/worker/poll/bench",
            {"workerId": f"worker-{slot}", "notified": True},
        )
        received = elapsed()
        wall = time.time()
        try:
            if status:
                await hint.ack()
            else:
                await hint.nak()
        except nats.errors.Error:
            events["ack_error"] += 1
        if not claim:
            continue
        task = claim["task"]
        key = int(task["input"]["id"])
        ready = datetime.fromisoformat(task["readyAt"].replace("Z", "+00:00")).timestamp()
        claims[key].append((received, (wall - ready) * 1000, task["id"]))
        await asyncio.sleep(0.005)
        effects[key] += 1
        status, _ = await post(
            client,
            slot % 2,
            "complete",
            "/api/worker/tasks/" + task["id"] + "/complete",
            {"lease": task["lease"], "output": {"result": "ok"}},
        )
        if status and key not in done:
            last_completion = elapsed()
            done.add(key)
            release(key)


async def submit(client, key):
    await asyncio.sleep(max(0, key / RATE - elapsed()))
    await capacity.acquire()
    outstanding.add(key)
    sent[key] = elapsed()
    status, run = await post(client, key % 2, "start", PATH + "/start", {"input": {"id": str(key)}})
    if status:
        accepted[key] = run["id"]
    else:
        release(key)


def percentile(values):
    return quantiles(values) if values else None


def report(name, lo, hi, before, after):
    keys = [k for k in sent if lo <= k / RATE < hi and claims.get(k)]
    http = [r for r in requests if lo <= r[0] < hi]
    actual = [k for k in sent if lo <= sent[k] < hi and claims.get(k)]
    emit(
        sent_dispatch=percentile([(claims[k][0][0] - sent[k]) * 1000 for k in actual]),
        sent_received=len(actual),
        phase=name,
        seconds=round(hi - lo, 3),
        received=len(keys),
        dispatch=percentile([(claims[k][0][0] - sent[k]) * 1000 for k in keys]),
        scheduled=percentile([(claims[k][0][0] - k / RATE) * 1000 for k in keys]),
        ready=percentile([claims[k][0][1] for k in keys]),
        http=Counter(f"{kind}_{code}" for _, kind, code, _ in http),
        api_ms={
            kind: percentile([ms for _, op, code, ms in http if op == kind and code in (200, 201, 204)])
            for kind in ("start", "poll", "complete")
        },
        sql=difference(before, after),
    )


def reconcile():
    with db() as conn, conn.cursor() as c:
        c.execute("""SELECT payload#>>'{input,id}',record_key,payload->>'status',
          jsonb_array_length(payload#>'{tasks,processar}'),
          payload#>>'{tasks,processar,-1,status}',payload#>>'{tasks,processar,-1,id}'
          FROM batuta_record WHERE bucket='runs' AND record_key NOT LIKE 'old-%'
          AND payload#>>'{input,id}' <> '-1'""")
        rows = c.fetchall()
        c.execute("SELECT count(*) FROM batuta_worker_queue")
        queued = c.fetchone()[0]
        c.execute("SELECT count(*) FROM batuta_record WHERE bucket='audit'")
        audit = c.fetchone()[0]
    ids = Counter(int(r[0]) for r in rows)
    completed = {int(k) for k, _, state, _, task, _ in rows if state == task == "COMPLETED"}
    expected = set(range(N))
    emit(
        reconciliation=dict(
            last_completion_seconds=round(last_completion, 3),
            never_submitted=N - len(sent),
            submitted_not_persisted=len(sent.keys() - ids.keys()),
            persisted_unfinished=len(ids.keys() - completed),
            planned=N,
            submitted=len(sent),
            acknowledged=len(accepted),
            persisted=len(rows),
            completed=len(completed),
            absent=len(expected - ids.keys()),
            unacknowledged=len(ids.keys() - accepted.keys()),
            missing_accepted=len(accepted.keys() - completed),
            missing_effects=len(expected - effects.keys()),
            duplicate_runs=sum(ids.values()) - len(ids),
            extra_effects=sum(v - 1 for k, v in effects.items() if k >= 0),
            extra_deliveries=sum(len(v) - 1 for k, v in claims.items() if k >= 0),
            extra_attempts=sum(n - 1 for _, _, _, n, _, _ in rows),
            queued=queued,
            audit=audit,
            mismatched_runs=sum(accepted.get(int(k), rid) != rid for k, rid, *_ in rows),
            unmatched_final_tasks=sum(
                tid not in [x[2] for x in claims[int(k)]] for k, _, _, _, _, tid in rows
            ),
            states=Counter(r[2] for r in rows),
        ),
        events=events,
    )


async def main():
    global origin

    async def disconnected():
        events["disconnected"] += 1

    async def reconnected():
        events["reconnected"] += 1

    async def error(ex):
        events["connection_" + type(ex).__name__] += 1

    nc = await nats.connect(
        "nats://broker:4222",
        disconnected_cb=disconnected,
        reconnected_cb=reconnected,
        error_cb=error,
        reconnect_time_wait=0.25,
        max_reconnect_attempts=-1,
    )
    js = nc.jetstream()
    await js.add_stream(
        name="WORK", subjects=["batuta.work.bench"], retention=RetentionPolicy.WORK_QUEUE, max_age=60
    )
    await js.add_consumer(
        "WORK", config=ConsumerConfig(durable_name="bench", filter_subject="batuta.work.bench")
    )
    async with aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=512, ttl_dns_cache=1),
        timeout=aiohttp.ClientTimeout(total=15, connect=1),
    ) as client:
        step = dict(
            id="processar",
            type="WORKER",
            queue="bench",
            responseTimeoutSeconds=15,
            retries=2,
            input={"id": "${workflow.input.id}"},
        )
        async with client.put(
            ENGINE[0] + PATH, headers={"Authorization": "Bearer " + ADMIN}, json={"steps": [step]}
        ) as response:
            assert response.status == 201, await response.text()
        workers = [asyncio.create_task(worker(client, js, i)) for i in range(SLOTS)]
        try:
            await post(client, 0, "start", PATH + "/start", {"input": {"id": "-1"}})
            async with asyncio.timeout(20):
                while -1 not in done:
                    await asyncio.sleep(0.05)
            await asyncio.to_thread(seed)
            await asyncio.sleep(3)
            requests.clear()
            snapshots = [await asyncio.to_thread(stats)]
            origin = time.monotonic()
            emit(begin=time.time(), inflight=LIMIT)

            async def produce():
                tasks = []
                for k in range(N):
                    await asyncio.sleep(max(0, k / RATE - elapsed()))
                    tasks.append(asyncio.create_task(submit(client, k)))
                await asyncio.gather(*tasks)

            producer = asyncio.create_task(produce())
            for sec in range(1, DURATION + 1):
                await asyncio.sleep(max(0, sec - elapsed()))
                if sec in [x[0] for x in phases] or sec == DURATION:
                    snapshots.append(await asyncio.to_thread(stats))
                if sec % 5 == 0:
                    emit(
                        t=sec,
                        sent=len(sent),
                        accepted=len(accepted),
                        done=len(done) - 1,
                        active_workers=sum(not w.done() for w in workers),
                        events=events,
                    )
            while elapsed() < DURATION + 120 and (not producer.done() or accepted.keys() - done):
                await asyncio.sleep(0.2)
            if not producer.done():
                producer.cancel()
                await asyncio.gather(producer, return_exceptions=True)
            else:
                producer.result()
            await asyncio.sleep(5)
            end = elapsed()
            final = await asyncio.to_thread(stats)
            for i, (lo, name) in enumerate(phases):
                hi = phases[i + 1][0] if i + 1 < len(phases) else DURATION
                report(name, lo, hi, snapshots[i], snapshots[i + 1])
            report("load", 0, DURATION, snapshots[0], snapshots[-1])
            report("total", 0, end, snapshots[0], final)
            reconcile()
            for w in workers:
                if w.done():
                    w.result()
        finally:
            for w in workers:
                w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            await nc.close()


asyncio.run(main())
