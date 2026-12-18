"""Open-loop starts and stream leader loss against the Go SDK worker pool."""

import asyncio
import collections
import json
import os
import re
import time
import uuid

import aiohttp
import nats
import psycopg2
from nats.js.api import ConsumerConfig, RetentionPolicy

# A shorter independent burst permits every scheduled start to own a socket.
burst = os.getenv("P9_BURST") == "1"
sustained = os.getenv("P10_SUSTAINED") == "1"
window = (
    int(os.environ.get("P10_SECONDS") or 900) if sustained else (4 if burst else 10)
)
max_pending = 4096
scenario = os.getenv("P11_SCENARIO")
outstanding = {}


now = time.monotonic
hosts = ["js1", "js2", "js3"]
urls = ["http://a:8080/api/", "http://b:8080/api/"]
flow = "p9-" + uuid.uuid4().hex[:10]
headers = {"Authorization": "Bearer " + os.environ["BATUTA_ADMIN_TOKEN"]}
wire = {}


async def on_headers_sent(session, ctx, params):
    key = params.headers.get("Idempotency-Key")
    if key:
        wire.setdefault(key, now())


claims = collections.Counter()
active = set()
errors = collections.Counter()
offline = set()
online = {}


def log(**fields):
    print(json.dumps(fields), flush=True)


async def command(action, name):
    assert name in hosts
    print("@" + action + "-" + name, flush=True)
    reply = await asyncio.to_thread(input)
    if reply != "ok":
        raise RuntimeError(reply)


async def observe(p):
    async for raw in p.stdout:
        event, value, *rest = raw.decode().split()
        if event == "claim":
            claims[value] += 1
            outstanding.pop(value, None)
            active.add(rest[0])
        elif event == "offline":
            offline.add(value)
        elif event == "online":
            online[value] = now()
        else:
            errors[
                re.sub(r"/tasks/[^/]+/", "/tasks/{id}/", " ".join([value, *rest]))
            ] += 1


async def inspect_cluster(js, old=None):
    deadline = now() + 60
    while now() < deadline:
        try:
            stream = await js.stream_info("WORK")
            consumer = await js.consumer_info("WORK", "bench")
            groups = [stream.cluster, consumer.cluster]
            if all(
                g and g.leader in hosts and len(g.replicas or []) == 2 for g in groups
            ):
                if old and all(g.leader != old for g in groups):
                    return groups[0].leader, groups[1].leader
                if not old and all(
                    r.current and not r.offline for g in groups for r in g.replicas
                ):
                    return groups[0].leader, groups[1].leader
        except (nats.errors.Error, nats.js.errors.Error, TimeoutError):
            pass
        await asyncio.sleep(0.1)
    raise TimeoutError("cluster did not converge")


async def connect(names):
    return await nats.connect(
        ["nats://" + h + ":4222" for h in names], dont_randomize=True
    )


def snapshot(prefix, since, cutoff):
    with psycopg2.connect(os.environ["BATUTA_DATABASE_URL"]) as db, db.cursor() as cur:
        cur.execute(
            """SELECT record_key,payload#>>'{input,id}',payload->>'status',
        extract(epoch from ((payload->>'updatedAt')::timestamptz-run_created_at))*1000,
        (payload->>'updatedAt')::timestamptz<=to_timestamp(%s)
        FROM batuta_record WHERE bucket='runs' AND run_created_at>to_timestamp(%s)
        AND payload#>>'{input,id}' LIKE %s""",
            (cutoff, since - 2, prefix + "%"),
        )
        rows = cur.fetchall()
        cur.execute("select count(*) from batuta_worker_queue")
        return rows, cur.fetchone()[0]


async def trial(client, js, rate, proc, failure=True):
    prefix = flow + "-" + str(rate) + ("-loss-" if failure else "-steady-")
    outstanding.clear()
    claims.clear()
    count = rate * window
    receipts = {}
    retries = collections.Counter()
    sent = []
    accepted = []
    previous = errors.copy()
    wire.clear()
    active.clear()
    offline.clear()
    online.clear()
    old, consumer = await inspect_cluster(js)
    watcher = await connect([h for h in hosts if h != old])
    watch = watcher.jetstream(timeout=0.5)
    stats = {"failure": failure}

    async def fail():
        if not failure:
            await watcher.close()
            return
        when = window / 2 if sustained else (1 if burst else 3)
        await asyncio.sleep(max(0, t + when - now()))
        current, _ = await inspect_cluster(js)
        if current != old:
            raise RuntimeError("leader changed before injection")
        start = now()
        stats["fault_at_s"] = round(start - t, 3)
        await command("kill", old)
        try:
            leader, newconsumer = await inspect_cluster(watch, old)
            stats.update(
                leader=old,
                new_leader=leader,
                consumer=consumer,
                new_consumer=newconsumer,
                election_ms=round(1000 * (now() - start)),
            )
            await asyncio.sleep(max(0, start + 5 - now()))
            stats.update(
                down_ms=round(1000 * (now() - start)),
                disconnected=len(offline),
                reconnected_before_restart=len(offline.intersection(online)),
            )
        finally:
            await command("start", old)
        restart = now()
        await inspect_cluster(watch)
        stats["sync_ms"] = round(1000 * (now() - restart))
        await watcher.close()

    async def submit(i):
        key = prefix + str(i)
        sent.append(now())
        for k in range(6):
            try:
                async with client.post(
                    urls[(i + k) % 2] + "workflows/" + flow + "/1/start",
                    headers={**headers, "Idempotency-Key": key},
                    json={"input": {"id": key}},
                ) as r:
                    if r.status in (200, 201):
                        receipts[key] = (await r.json())["id"]
                        accepted.append(now())
                        return
                    if r.status < 500 and r.status != 429:
                        raise RuntimeError(r.status)
                    retries[str(r.status)] += 1
            except (aiohttp.ClientError, TimeoutError) as e:
                retries[type(e).__name__] += 1
            await asyncio.sleep(0.05 * 2**k)
        retries["exhausted"] += 1
        outstanding.pop(key, None)

    since = time.time()
    t = now()
    fault = asyncio.create_task(fail())
    jobs = set()
    submitted = 0
    released = 0
    next_log = 30
    log(begin=since, rate=rate, failure=failure, seconds=window)
    for i in range(count):
        delay = t + i / rate - now()
        if delay > 0:
            await asyncio.sleep(delay)
        if sustained and now() >= t + window:
            break
        if sustained and now() - t >= next_log:
            log(
                elapsed=round(now() - t, 1),
                target=i,
                submitted=submitted,
                accepted=len(receipts),
                claims=len(claims),
                errors=errors - previous,
            )
            if proc.returncode is not None:
                raise RuntimeError("SDK exited")
            next_log += 30
        if len(jobs) >= 512 and i % 64 == 0:
            finished = {j for j in jobs if j.done()}
            for job in finished:
                job.result()
            jobs -= finished
        # Expiration only releases generator capacity. Late results remain
        # in the SQL, receipt and duplicate checks.
        while outstanding:
            oldest = next(iter(outstanding))
            if outstanding[oldest] > now():
                break
            del outstanding[oldest]
            released += 1
        if sustained and (len(outstanding) >= max_pending or len(jobs) >= max_pending):
            continue
        if sustained:
            outstanding[prefix + str(i)] = now() + 120
        submitted += 1
        jobs.add(asyncio.create_task(submit(i)))
    if sustained:
        await asyncio.sleep(max(0, t + window - now()))
    await asyncio.gather(*jobs)
    await fault
    log(rate=rate, accepted=len(receipts), **stats)
    deadline = now() + 180
    if sustained:
        while outstanding and now() < deadline:
            await asyncio.sleep(0.5)
        await asyncio.sleep(1)
    while True:
        if proc.returncode is not None:
            raise RuntimeError("SDK process exited")
        rows, pending = await asyncio.to_thread(snapshot, prefix, since, since + window)
        if (
            not pending
            and len(rows) >= len(receipts)
            and all(
                r[2] in ("COMPLETED", "TIMED_OUT", "FAILED", "CANCELED", "SKIPPED")
                for r in rows
            )
        ):
            break
        if now() > deadline:
            break
        await asyncio.sleep(0.5)
    await asyncio.sleep(0.1)
    durations = sorted(float(d) for _, _, s, d, _ in rows if s == "COMPLETED")
    found = {(i, k) for i, k, s, _, _ in rows if s == "COMPLETED"}
    expected = {(v, k) for k, v in receipts.items()}
    handler_calls = sum(v for k, v in claims.items() if k.startswith(prefix))
    stats.update(
        window_s=window,
        requested=rate,
        scheduled=count,
        submitted=submitted,
        not_submitted=count - submitted,
        expired_slots=released,
        db_distinct=len({r[1] for r in rows}),
        db_total=len(rows),
        without_record=submitted - len({r[1] for r in rows}),
        completed_in_window=sum(r[2] == "COMPLETED" and r[4] for r in rows),
        wire_in_window=sum(x <= t + window for x in wire.values()),
        scheduled_per_sec=round(submitted / (sent[-1] - t), 1) if sent else 0,
        submitted_per_sec=round(submitted / window, 1),
        accepted_in_window=sum(x <= t + window for x in accepted),
        accepted_total=len(receipts),
        accepted_s=round(max(accepted, default=t) - t, 2),
        start_retries=retries,
        worker_errors=errors - previous,
        workers_used=len(active),
        completed=len(durations),
        outcomes=collections.Counter(r[2] for r in rows),
        pending=pending,
        missing=len(expected - found),
        unexpected=len(found - expected),
        handler_calls=handler_calls,
        distinct_claims=sum(k.startswith(prefix) for k in claims),
        p95_ms=round(durations[int(0.95 * (len(durations) - 1))], 1)
        if durations
        else None,
        elapsed_s=round(now() - t, 2),
        reconnected=len(offline.intersection(online)),
    )
    log(**stats)
    return (
        len(found)
        == len(rows)
        == len(expected)
        == submitted
        == handler_calls
        == stats["distinct_claims"]
        and found == expected
        and not pending
        and offline == set(online)
        and len(wire) == submitted
        and (not sustained or stats["wire_in_window"] == count)
        and (not failure or len(offline) > 0)
    )


async def main():
    ctrl = await connect(hosts)
    js = ctrl.jetstream()
    await js.add_stream(
        name="WORK",
        subjects=["batuta.work.bench"],
        retention=RetentionPolicy.WORK_QUEUE,
        max_age=60,
        num_replicas=3,
    )
    await js.add_consumer(
        "WORK",
        config=ConsumerConfig(
            durable_name="bench",
            filter_subject="batuta.work.bench",
            max_waiting=4096,
            max_ack_pending=4096,
            ack_wait=10,
            num_replicas=3,
        ),
    )
    await inspect_cluster(js)
    trace = aiohttp.TraceConfig()
    trace.on_request_headers_sent.append(on_headers_sent)
    async with aiohttp.ClientSession(
        trace_configs=[trace],
        timeout=aiohttp.ClientTimeout(total=15),
        connector=aiohttp.TCPConnector(limit=4096 if burst else 1024),
    ) as client:
        async with client.put(
            urls[0] + "workflows/" + flow + "/1",
            headers=headers,
            json={
                "steps": [
                    {
                        "id": "work",
                        "type": "WORKER",
                        "queue": "bench",
                        "input": {"id": "${workflow.input.id}"},
                    }
                ]
            },
        ) as r:
            assert r.status == 201, r.status
        async with client.post(
            urls[0] + "worker-credentials",
            headers=headers,
            json={"name": flow, "grants": [{"queue": "bench"}]},
        ) as r:
            token = (await r.json())["token"]
        proc = await asyncio.create_subprocess_exec(
            "/p9workers", env={"P9_TOKEN": token}, stdout=asyncio.subprocess.PIPE
        )
        reader = asyncio.create_task(observe(proc))
        try:
            for _ in range(240):
                if proc.returncode is not None:
                    raise RuntimeError("worker startup")
                info = await js.consumer_info("WORK", "bench")
                if info.num_waiting == 1000:
                    break
                await asyncio.sleep(0.1)
            log(flow=flow, waiting=info.num_waiting)
            assert info.num_waiting == 1000
            results = []
            rates = (300, 500, 1000)
            if sustained and scenario in ("200-0", "200-1"):
                rates = (200,)
            if sustained and scenario in ("250-0", "250-1"):
                rates = (250,)
            for rate in (1000,) if burst and not sustained else rates:
                for failure in (False, True) if sustained else (True,):
                    if scenario and scenario != f"{rate}-{int(failure)}":
                        continue
                    results.append(await trial(client, js, rate, proc, failure))
            if not results or not all(results):
                raise RuntimeError(results)
        finally:
            if proc.returncode is None:
                proc.terminate()
            await proc.wait()
            await reader
            await ctrl.close()


asyncio.run(main())
