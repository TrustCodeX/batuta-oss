import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
const endpoints = [
  { name: "before", url: process.env.BATUTA_BEFORE_URL || "http://127.0.0.1:14947" },
  { name: "after", url: process.env.BATUTA_AFTER_URL || "http://127.0.0.1:14948" },
];
for (const fixture of endpoints) {
  const url = new URL(fixture.url);
  assert(["127.0.0.1", "localhost", "[::1]"].includes(url.hostname), "use disposable loopback instances");
  fixture.url = url.origin;
}
assert.notEqual(endpoints[0].url, endpoints[1].url, "start two separate fixtures");
for (const name of ["BATUTA_ADMIN_TOKEN", "BATUTA_WORKER_TOKEN", "BATUTA_METRICS_TOKEN"]) {
  assert(process.env[name], "set " + name);
}
async function api(env, path, method="GET", body, token=process.env.BATUTA_ADMIN_TOKEN) {
  return fetch(env.url + path, { method, headers:{
    Authorization:"Bearer "+token, "Content-Type":"application/json",
  }, body: body === undefined ? undefined : JSON.stringify(body) });
}
const post = (env, path, body) => api(env, path, "POST", body);
async function cpu(env) {
  const response = await api(env, "/metrics", "GET", undefined, process.env.BATUTA_METRICS_TOKEN);
  assert.equal(response.status, 200);
  const raw = await response.text();
  const value = raw.match(/^process_cpu_seconds_total ([\d.eE+-]+)$/m);
  assert(value, "missing process CPU metric");
  return Number(value[1]);
}
async function metric(env, id) {
  const before = await cpu(env);
  const start = performance.now();
  await Promise.all(Array.from({length:40}, (_, i) =>
    api(env, "/api/worker/poll/idle-pilot", "POST", { workerId:"load-"+i, waitMs:7000 }, process.env.BATUTA_WORKER_TOKEN)
      .then(response => assert.equal(response.status, 204, "expected empty queue"))));
  console.log(JSON.stringify({ version:env.name, sample:id, elapsedMs:Math.round(performance.now()-start), cpuSeconds:Number((await cpu(env)-before).toFixed(3)) }));
}
for (const env of endpoints) {
  assert.equal((await api(env, "/api/workflows/stable-test/1","PUT",{ steps:[{id:"hold",type:"HUMAN"}] })).status,201);
  for (let i=0; i<60; i++) {
    const response = await post(env, "/api/workflows/stable-test/1/start", { input:{ value:i } });
    assert.equal(response.status,201);
    await response.arrayBuffer();
  }
  await Promise.all(Array.from({length:40}, (_, i) =>
    api(env, "/api/worker/poll/idle-pilot", "POST", {workerId:"load-"+i}, process.env.BATUTA_WORKER_TOKEN)
      .then(response => assert.equal(response.status,204))));
}
for (let sample=1;sample<=3;sample++) {
  for(const env of sample % 2 ? endpoints : [...endpoints].reverse()) {
    await metric(env,sample);
  }
}
for (const env of endpoints) {
  const samples = [];
  assert.equal((await api(env, "/api/workflows/wake-test/1","PUT",{ steps:[{id:"reserve",type:"WORKER",queue:"wake-pilot"}] })).status,201);
  for (let i=0;i<5;i++) {
    const workerID="wake-"+i;
    const pending=api(env, "/api/worker/poll/wake-pilot","POST",{workerId:workerID,waitMs:5000},process.env.BATUTA_WORKER_TOKEN);
    for (let attempt=0;attempt<80;attempt++) {
      const workers=await (await api(env,"/api/workers")).json();
      if (workers.some(worker=>worker.id===workerID)) break;
      await new Promise(resolve=>setTimeout(resolve,15));
      assert(attempt<79);
    }
    const at=performance.now();
    assert.equal((await post(env, "/api/workflows/wake-test/1/start",{})).status,201);
    const response=await pending;
    samples.push(performance.now()-at);
    assert.equal(response.status,200);
    const {task}=await response.json();
    assert.equal((await api(env,"/api/worker/tasks/"+task.id+"/complete","POST",{lease:task.lease},process.env.BATUTA_WORKER_TOKEN)).status,204);
  }
  console.log(JSON.stringify({version:env.name, publishToClaimMs:samples.map(value=>Math.round(value))}));
}
