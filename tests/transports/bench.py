import asyncio
import collections
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

import nats
from nats.js.api import ConsumerConfig, RetentionPolicy
import aiohttp
import psycopg2

from bench_celery import app

MODE = sys.argv[1]
TRIALS = int(os.environ.get("TRIALS",3))
NOTIFY = MODE == "jetstream"
if NOTIFY:
    MODE = "batuta"
SLOTS = 100
DURATION = 25
JOBS = 300
RATE = 150
WAIT_MS = 10_000
ENGINE = ('http://batuta-bench-a:8080', 'http://batuta-bench-b:8080')
ADMIN = 'benchmark-admin-token-32-characters'
WORKER = 'benchmark-worker-token-32-characters'
SQL = """
SELECT COALESCE(sum(calls),0), COALESCE(sum(total_exec_time),0),
       COALESCE(sum(wal_bytes),0),
       COALESCE(sum(calls) FILTER (WHERE query LIKE 'SELECT revision, CASE%%'),0),
       COALESCE(sum(calls) FILTER (WHERE query LIKE 'SELECT revision FROM batuta_revision%%FOR UPDATE'),0),
       COALESCE(sum(total_exec_time) FILTER (WHERE query LIKE 'SELECT revision FROM batuta_revision%%FOR UPDATE'),0)
FROM pg_stat_statements
WHERE dbid = (SELECT oid FROM pg_database WHERE datname = %s)
  AND userid = (SELECT oid FROM pg_roles WHERE rolname = %s)
"""
FIELDS = ('calls', 'exec_ms', 'wal_bytes', 'revision_reads', 'revision_locks', 'revision_lock_sql_ms')
WORKFLOW = 'comparison-' + uuid.uuid4().hex[:12]
queued = {}
outcomes = {}
api_counts = collections.Counter()
inflight = 0

def stats():
    with psycopg2.connect(host='batuta-celery-pg', dbname='postgres', user='postgres',
                          password='benchmark-local-only') as conn, conn.cursor() as cur:
        cur.execute(SQL, (MODE, MODE))
        return tuple(map(float, cur.fetchone()))

def difference(before, after):
    return {name: round(end - start, 2) for name, start, end in zip(FIELDS, before, after)}

async def api(client, base, path, body, token=ADMIN, kind=None):
    if kind:
        api_counts[kind + '_sent'] += 1
    async with client.post(base + path, json=body, headers={'Authorization': 'Bearer ' + token}) as response:
        if kind:
            api_counts[kind + '_http_' + str(response.status)] += 1
        if response.status not in (200, 201, 204):
            raise RuntimeError(f'{path}: {response.status} {(await response.text())[:300]}')
        received = time.time_ns()
        return (None if response.status == 204 else await response.json()), received

async def batuta_worker(client, slot, js):
    global inflight
    base = ENGINE[slot % 2]
    subscription = await js.pull_subscribe_bind(consumer="bench", stream="WORK") if js else None
    while True:
        hint = None
        if subscription:
            try:
                hint, = await subscription.fetch(1, timeout=10)
            except nats.errors.TimeoutError:
                continue
        inflight += 1
        try:
            claim, started = await api(client, base, '/api/worker/poll/bench',
                                       {'workerId': f'worker-{slot}', 'waitMs': WAIT_MS} if not hint else {'workerId':f'worker-{slot}', 'notified':True}, WORKER, 'poll')
        finally:
            inflight -= 1
        if hint:
            await hint.ack()
        if not claim:
            continue
        task = claim['task']
        identifier = task['input']['id']
        ready = datetime.fromisoformat(task['readyAt'].replace('Z', '+00:00')).timestamp() * 1e9
        await asyncio.sleep(.005)
        await api(client, base, f"/api/worker/tasks/{task['id']}/complete",
                  {'lease': task['lease'], 'output': {'result': 'ok'}}, WORKER, 'complete')
        if identifier in outcomes:
            raise RuntimeError('duplicate completion in Batuta')
        outcomes[identifier] = (started, time.time_ns(), ready)

def start_celery():
    processes = []
    for i in range(10):
        stream = open(f'/tmp/celery-{i}.log', 'w')
        process = subprocess.Popen([
            sys.executable, '-m', 'celery', '-A', 'bench_celery:app', 'worker',
            '--hostname', f'bench-{i}@%h', '--pool', 'threads', '--concurrency', '10',
            '--loglevel', 'WARNING', '--without-gossip', '--without-mingle',
        ], stdout=stream, stderr=subprocess.STDOUT)
        stream.close()
        processes.append(process)
    return processes

results_offset = 0
def read_celery_results():
    global results_offset
    results = Path('/tmp/results.jsonl')
    if not results.exists():
        return
    with results.open() as file:
        file.seek(results_offset)
        for line in file:
            identifier, received, done = json.loads(line)
            if identifier in outcomes:
                raise RuntimeError('duplicate completion in Celery')
            outcomes[identifier] = (received, done, None)
        results_offset = file.tell()

def send_celery(identifier):
    with app.producer_or_acquire() as producer:
        app.send_task('benchmark.process', args=(identifier,), task_id=identifier, producer=producer)

async def complete_until(identifiers, workers):
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        if MODE == 'celery':
            read_celery_results()
            if any(process.poll() is not None for process in workers):
                raise RuntimeError('celery worker exited')
        else:
            for worker in workers:
                if worker.done():
                    await worker
        if all(identifier in outcomes for identifier in identifiers):
            return
        await asyncio.sleep(.05)
    raise RuntimeError(f'timed out: {sum(identifier in outcomes for identifier in identifiers)}/{len(identifiers)} done')

def quantiles(values):
    values = sorted(values)
    return {f'p{percent}': round(values[math.ceil(len(values) * percent / 100) - 1], 3)
            for percent in (50, 95, 99)}

async def main():
    app.conf.broker_pool_limit = 20
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=512),
                                     timeout=aiohttp.ClientTimeout(total=35)) as client:
        if MODE == 'batuta':
            async with client.put(ENGINE[0] + '/api/workflows/' + WORKFLOW + '/1',
                                  headers={'Authorization': 'Bearer ' + ADMIN},
                                  json={'steps': [{'id': 'processar', 'type': 'WORKER', 'queue': 'bench',
                                                   'input': {'id': '${workflow.input.id}'}}]}) as response:
                if response.status != 201:
                    raise RuntimeError(await response.text())
            js = None
            if NOTIFY:
                nc = await nats.connect("nats://broker:4222")
                js = nc.jetstream()
                await js.add_stream(name="WORK", subjects=["batuta.work.bench"], retention=RetentionPolicy.WORK_QUEUE, max_age=60)
                await js.add_consumer("WORK", config=ConsumerConfig(durable_name="bench",filter_subject="batuta.work.bench"))
            workers = [asyncio.create_task(batuta_worker(client, slot, js)) for slot in range(SLOTS)]
        else:
            workers = start_celery()
            for attempt in range(180):
                ready = Path('/tmp/ready.jsonl')
                if ready.exists() and len(ready.read_text().splitlines()) == 10:
                    break
                if any(process.poll() is not None for process in workers):
                    raise RuntimeError('startup failed: ' + Path('/tmp/celery-0.log').read_text()[-2500:])
                await asyncio.sleep(.25)
            else:
                raise RuntimeError('celery workers did not become ready')

        pool = ThreadPoolExecutor(20)
        try:
            loop = asyncio.get_running_loop()
            async def submit(identifier, index):
                if MODE == 'celery':
                    await loop.run_in_executor(pool, send_celery, identifier)
                else:
                    await api(client, ENGINE[index % 2], '/api/workflows/' + WORKFLOW + '/1/start',
                              {'input': {'id': identifier}}, kind='start')

            warm = [f'warm-{i}' for i in range(20)]
            for i, identifier in enumerate(warm):
                await submit(identifier, i)
            await complete_until(warm, workers)
            await asyncio.sleep(12)
            for trial in range(1, TRIALS + 1):
                api_before = api_counts.copy()
                before = await asyncio.to_thread(stats)
                begin = time.monotonic()
                await asyncio.sleep(DURATION)
                after = await asyncio.to_thread(stats)
                idle_s = time.monotonic() - begin
                idle_http = dict(api_counts - api_before)
                print(json.dumps({'system': sys.argv[1], 'trial': trial, 'phase': 'idle', 'seconds': round(idle_s, 3),
                                  'http': idle_http, 'http_pending_at_end': inflight,
                                  'sql': difference(before, after)}), flush=True)
                api_before = api_counts.copy()
                before = await asyncio.to_thread(stats)
                release = asyncio.get_running_loop().time() + 0.1
                identifiers = [f'{trial}-{i}' for i in range(JOBS)]

                async def schedule(identifier, index):
                    await asyncio.sleep(max(0, release + index / RATE - loop.time()))
                    queued[identifier] = time.time_ns()
                    await submit(identifier, index)

                await asyncio.gather(*(schedule(identifier, index) for index, identifier in enumerate(identifiers)))
                await complete_until(identifiers, workers)
                seconds = time.monotonic() - release
                after = await asyncio.to_thread(stats)
                dispatch = [(outcomes[i][0] - queued[i]) / 1e6 for i in identifiers]
                internal = [(outcomes[i][0] - outcomes[i][2]) / 1e6 for i in identifiers] if MODE == 'batuta' else []
                print(json.dumps({'system': sys.argv[1], 'trial': trial, 'phase': 'burst',
                                  'seconds': round(seconds, 3), 'jobs': JOBS,
                                  'dispatch_ms': quantiles(dispatch),
                                  'ready_to_receive_ms': quantiles(internal) if internal else None,
                                  'http': dict(api_counts - api_before), 'sql': difference(before, after),
                                  'samples_ms': dispatch}), flush=True)
        finally:
            pool.shutdown()
            if MODE == 'batuta':
                for worker in workers:
                    worker.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
                if NOTIFY:
                    await nc.close()
            else:
                for process in workers:
                    process.terminate()
                for process in workers:
                    process.wait(timeout=12)

if __name__ == "__main__":
    asyncio.run(main())
