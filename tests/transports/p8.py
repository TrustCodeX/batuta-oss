"""Independent JetStream workers, one client and one pull subscription per worker."""

import asyncio
import collections
import json
import os
import random
import sys
import time
import uuid

import aiohttp
import nats
import psycopg2
from nats.js.api import ConsumerConfig, RetentionPolicy

n = int(sys.argv[1])
assert 1 <= n <= 1000
flow = "p8-" + uuid.uuid4().hex[:12]
urls = ["http://a:8080/api/", "http://b:8080/api/"]
now = time.monotonic
admin = os.environ["BATUTA_ADMIN_TOKEN"]
events = collections.Counter()
disc = set()
reconn = {}
done = {}
claims = collections.Counter()
workers = set()
lease = False
runs = {}
sent = {}
started = {}
phase = {}
stage = "setup"
errors = collections.Counter()
jitter = random.Random(36)
replay = os.getenv("P8_REPLAY") == "1"


def log(**kw):
    print(json.dumps(kw), flush=True)


async def signal(cmd):
    print("@" + cmd, flush=True)
    reply = await asyncio.to_thread(input)
    if reply != "ok":
        raise RuntimeError(reply)


async def post(i, path, data, token, key=None):
    headers = {"Authorization": "Bearer " + token}
    if key:
        headers["Idempotency-Key"] = key
    # Back off on sustained transport failures, keeping the same body and
    # idempotency key. Record retries even if a later attempt succeeds.
    attempts = 6 if replay else 9
    for k in range(attempts):
        target = (i + k) % 2
        op = path.split("/")[-1]
        try:
            async with client.post(
                urls[target] + path, json=data, headers=headers
            ) as r:
                if r.status == 204:
                    return None
                if r.status in (200, 201):
                    return await r.json()
                if r.status < 500:
                    raise RuntimeError((path, r.status, (await r.text())[:130]))
                events[str(r.status)] += 1
                reason = "http_" + str(r.status)
        except (aiohttp.ClientError, TimeoutError) as exc:
            reason = type(exc).__name__
            events["retry_" + op] += 1
        errors[f"{stage}/{op}/{target}/{reason}"] += 1
        if k in (5, 8):
            log(stage=stage, operation=op, engine=target, attempt=k + 1, reason=reason)
        if k + 1 < attempts:
            delay = (
                0.02 * (k + 1)
                if replay
                else jitter.uniform(0.5, 1) * min(1.0, 0.025 * 2**k)
            )
            await asyncio.sleep(delay)
    raise RuntimeError((stage, path, reason))


async def worker(i):
    # Independent reconnect callbacks distinguish a functioning broker from
    # the point at which every waiting client has rejoined.
    async def lost():
        disc.add(i)

    async def back():
        reconn[i] = now()

    async def err(e):
        events[type(e).__name__] += 1

    async with sem:
        nc = await nats.connect(
            "nats://broker:4222",
            name=f"p8-{i}",
            max_reconnect_attempts=-1,
            reconnect_time_wait=0.4 if replay else 0.4 + (i % 17) * 0.025,
            disconnected_cb=lost,
            reconnected_cb=back,
            error_cb=err,
        )
        conns.append(nc)
        sub = await nc.jetstream().pull_subscribe_bind(consumer="bench", stream="WORK")
    while True:
        if not nc.is_connected:
            await asyncio.sleep(0.1)
            continue
        try:
            (msg,) = await sub.fetch(1, timeout=4)
        except (TimeoutError, nats.errors.TimeoutError):
            continue
        except nats.errors.Error as e:
            events[type(e).__name__] += 1
            await asyncio.sleep(0.1)
            continue
        assert msg.data == b"ready"
        events["notice"] += 1
        if msg.metadata.num_delivered > 1:
            events["redelivery"] += 1
        c = await post(
            0 if lease else i,
            "worker/poll/bench",
            {"workerId": f"p8-{i}", "notified": True},
            token,
        )
        try:
            await msg.ack()
        except nats.errors.Error:
            events["ack_error"] += 1
        if not c:
            events["empty"] += 1
            continue
        task = c["task"]
        x = task["input"]["id"]
        claims[x] += 1
        workers.add(i)
        started[x] = now()
        if x == flow + "-lease":
            await signal("kill-a")
        await asyncio.sleep(0.005)
        await post(
            0 if x.endswith("-lease") else i,
            "worker/tasks/" + task["id"] + "/complete",
            {"lease": task["lease"], "output": {"ok": True}},
            token,
        )
        done[x] = now()


async def start(x, i):
    sent[x] = now()
    r = await post(i, "workflows/" + flow + "/1/start", {"input": {"id": x}}, admin, x)
    runs[x] = r["id"]


async def burst(label, count=300):
    global stage
    stage = label
    t = now()
    jobs = []
    for i in range(count):
        x = flow + "-" + label + str(i)
        phase[x] = label
        await asyncio.sleep(max(0, t + i / 150 - now()))
        jobs.append(asyncio.create_task(start(x, i)))
    await asyncio.gather(*jobs)
    log(phase=label, accepted=len(runs), completed=len(done))


async def waitfor(pred, limit=45):
    until = now() + limit
    while not pred():
        for w in tasks:
            if w.done():
                w.result()
        if now() > until:
            raise TimeoutError((len(runs), len(done), events))
        await asyncio.sleep(0.05)


async def drained():
    await waitfor(lambda: len(done) == len(runs))


def pct(v, p):
    return round(sorted(v)[int((len(v) - 1) * p)] * 1000, 1)


async def main():
    global client, token, sem, conns, tasks, lease
    sem = asyncio.Semaphore(25)
    conns = []
    async with aiohttp.ClientSession(
        timeout=aiohttp.ClientTimeout(total=5),
        connector=aiohttp.TCPConnector(limit=128, ttl_dns_cache=1),
    ) as client:
        async with client.put(
            urls[0] + "workflows/" + flow + "/1",
            headers={"Authorization": "Bearer " + admin},
            json={
                "steps": [
                    {
                        "id": "processar",
                        "type": "WORKER",
                        "queue": "bench",
                        "input": {"id": "${workflow.input.id}"},
                    }
                ]
            },
        ) as r:
            assert r.status == 201, (r.status, await r.text())
        token = (
            await post(
                0,
                "worker-credentials",
                {"name": flow, "grants": [{"queue": "bench"}]},
                admin,
            )
        )["token"]
        ctrl = await nats.connect("nats://broker:4222")
        js = ctrl.jetstream()
        await js.add_stream(
            name="WORK",
            subjects=["batuta.work.bench"],
            retention=RetentionPolicy.WORK_QUEUE,
            max_age=60,
        )
        await js.add_consumer(
            "WORK",
            config=ConsumerConfig(
                durable_name="bench",
                filter_subject="batuta.work.bench",
                max_waiting=2048,
                max_ack_pending=2048,
                ack_wait=5,
            ),
        )
        tasks = [asyncio.create_task(worker(i)) for i in range(n)]
        await waitfor(lambda: len(conns) == n)
        for _ in range(100):
            info = await js.consumer_info("WORK", "bench")
            if info.num_waiting == n:
                break
            await asyncio.sleep(0.05)
        log(flow=flow, waiting=info.num_waiting, connections=len(conns))
        assert info.num_waiting == n
        await ctrl.close()
        await burst("baseline", 1200)
        await drained()
        await signal("kill-js")
        outage = now()
        await burst("broker")
        await asyncio.sleep(3)
        assert len(disc) == n and not any(phase[x] == "broker" for x in done)
        log(outage_ms=round(1000 * (now() - outage)), disconnects=len(disc))
        restart = now()
        reconn.clear()
        await signal("start-js")
        await waitfor(lambda: len(reconn) == n)
        await drained()
        log(
            first_ms=round(
                1000 * (min(done[x] for x in done if phase[x] == "broker") - restart)
            ),
            reconnected=len(reconn),
            last_ms=round(1000 * (max(reconn.values()) - restart)),
            drain_ms=round(1000 * (max(done.values()) - restart)),
        )
        await burst("recovery")
        await drained()
        # Pin the next claim to A. The host kills A after the lease arrives.
        # Completion must use the original lease on B via the HTTP retry.
        global stage
        stage = "lease"
        lease = True
        await start(flow + "-lease", 0)
        await drained()
        lease = False
        log(
            cross_replica_ms=round(
                1000 * (done[flow + "-lease"] - sent[flow + "-lease"])
            )
        )
        assert any(k.startswith("lease/complete/0/") for k in errors)
        await burst("single")
        await drained()
        await signal("start-a")
        for url in urls:
            for _ in range(40):
                try:
                    async with client.get(url.removesuffix("api/") + "readyz") as r:
                        if r.status == 200:
                            break
                except (aiohttp.ClientError, TimeoutError):
                    pass
                await asyncio.sleep(0.25)
            else:
                raise TimeoutError(url)
        await burst("restored", 1200)
        await drained()
        for w in tasks:
            if w.done():
                w.result()
            w.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*(nc.close() for nc in conns))
        with (
            psycopg2.connect(os.environ["BATUTA_DATABASE_URL"]) as db,
            db.cursor() as cur,
        ):
            cur.execute(
                "select record_key,payload#>>'{input,id}',payload->>'status' from batuta_record where bucket='runs' and run_created_at>now()-interval '1 day' and payload#>>'{definition,name}'=%s",
                (flow,),
            )
            rows = cur.fetchall()
            cur.execute("select count(*) from batuta_worker_queue")
            pending = cur.fetchone()[0]
        log(
            retries=errors,
            receipts=len(runs),
            completed=len(done),
            db=len(rows),
            pending=pending,
            duplicate_claims=sum(claims.values()) - len(claims),
            active_workers=len(workers),
            events=events,
        )
        assert (
            len(rows) == len(runs) == len(done)
            and set(rows) == {(v, k, "COMPLETED") for k, v in runs.items()}
            and pending == 0
            and all(x == 1 for x in claims.values())
        )
        for label in sorted(set(phase.values())):
            keys = [x for x in phase if phase[x] == label]
            log(
                label=label,
                p95_claim_ms=pct([started[x] - sent[x] for x in keys], 0.95),
                p95_ms=pct([done[x] - sent[x] for x in keys], 0.95),
                max_ms=pct([done[x] - sent[x] for x in keys], 1),
            )


try:
    asyncio.run(main())
finally:
    if len(done) != 3301:
        log(
            incomplete=flow,
            receipts=len(runs),
            completions=len(done),
            events=events,
            retries=errors,
        )
