import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";

const endpoint = new URL(process.env.BATUTA_URL || "http://127.0.0.1:14956");
assert(["127.0.0.1", "localhost", "[::1]"].includes(endpoint.hostname), "use a disposable loopback instance");
const admin = process.env.BATUTA_ADMIN_TOKEN;
const worker = process.env.BATUTA_WORKER_TOKEN;
assert(admin && worker);
const queues = 60;
const waitMs = 5_000;
const seed = Number(process.env.BATUTA_BENCH_HISTORY || 330);
const burst = Number(process.env.BATUTA_BENCH_BURST || 12);
const name = "fleet-bench-" + Date.now();
const prefix = "/api/workflows/" + name;
const controller = new AbortController();
const delays = [];

async function request(path, method = "GET", json, token = admin, signal) {
  return fetch(endpoint.origin + path, {
    method, signal, headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
    body: json === undefined ? undefined : JSON.stringify(json),
  });
}

async function json(path, method, body, status = 200) {
  const response = await request(path, method, body);
  const content = await response.json();
  assert.equal(response.status, status, JSON.stringify(content));
  return content;
}

const queue = index => name + "-" + index;
await json(prefix + "/1", "PUT", { steps: [{ id: "prepare", type: "SET" }] }, 201);
for (let index = 0; index < seed; index++) {
  await json(prefix + "/1/start", "POST", { input: { index, data: "x".repeat(380) } }, 201);
}
const refs = ["image", "approval_fixture", "migrate_fixture", "bump", "sync", "observe", "smoke", "record"];
await json(prefix + "/2", "PUT", {
  steps: refs.map((id, index) => ({
    id, type: "WORKER", queue: queue(index), after: index ? [refs[index - 1]] : [],
  })),
}, 201);

const pollers = Array.from({ length: queues }, async (_, index) => {
  while (!controller.signal.aborted) {
    const response = await request("/api/worker/poll/" + queue(index), "POST", {
      workerId: "worker-" + index, waitMs,
    }, worker, controller.signal);
    if (response.status === 204) continue;
    assert.equal(response.status, 200, await response.clone().text());
    const { task } = await response.json();
    delays.push(Date.parse(task.startedAt) - Date.parse(task.readyAt));
    const done = await request("/api/worker/tasks/" + task.id + "/complete", "POST", {
      lease: task.lease, output: { completed: true },
    }, worker, controller.signal);
    assert.equal(done.status, 204);
  }
});
const unexpected = Promise.race(pollers);
const observed = async () => {
  for (let attempt = 0; attempt < 200; attempt++) {
    const workers = await json("/api/workers");
    if (workers.filter(worker => worker.queue.startsWith(name + "-")).length === queues) break;
    assert(attempt < 199, "worker queues were not ready");
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  const started = performance.now();
  const runs = await Promise.all(Array.from({ length: burst }, (_, index) =>
    json(prefix + "/2/start", "POST", { input: { index } }, 201)));
  for (let attempt = 0; attempt < 600; attempt++) {
    const statuses = await Promise.all(runs.map(run => json("/api/runs/" + run.id + "?view=compact")));
    if (statuses.every(run => run.status === "COMPLETED")) break;
    assert(attempt < 599, "burst did not close");
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  const sorted = delays.toSorted((a, b) => a - b);
  assert.equal(sorted.length, burst * refs.length);
  const p95Ms = sorted[Math.ceil(sorted.length * 0.95) - 1];
  console.log(JSON.stringify({ history: seed, queues, burst, tasks: sorted.length, elapsedMs: Math.round(performance.now() - started), p95Ms, maxMs: sorted.at(-1) }));
  assert(p95Ms < waitMs, "p95 exceeded the poll window: " + p95Ms);
};
try {
  await Promise.race([observed(), unexpected]);
} finally {
  controller.abort();
  await Promise.allSettled(pollers);
}
