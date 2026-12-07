import assert from "node:assert/strict";

const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const admin = process.env.BATUTA_ADMIN_TOKEN;
assert(admin, "set BATUTA_ADMIN_TOKEN");
const name = "conductor-smoke-" + Date.now();
const domain = "integration";
const definition = {
  name, version: 1, tasks: [{ name, taskReferenceName: "credit", type: "SIMPLE", inputParameters: { amount: 42 } }],
  outputParameters: { accepted: "${credit.output.accepted}" },
};
let credential;
let runID;
let scheduled = false;

async function request(method, path, expected, { body, token = admin, lease, raw = false } = {}) {
  const headers = { Authorization: "Bearer " + token, "User-Agent": "Batuta-Conductor-Smoke/1.0" };
  if (body !== undefined) headers["Content-Type"] = "application/json";
  if (lease) headers["X-Batuta-Lease"] = lease;
  const response = await fetch(base + path, {
    method, redirect: "error", headers, body: body === undefined ? undefined : JSON.stringify(body),
    signal: AbortSignal.timeout(15000),
  });
  assert((Array.isArray(expected) ? expected : [expected]).includes(response.status),
    method + " " + path + " HTTP " + response.status);
  const result = await response.text();
  if (!result) return null;
  return raw ? result : JSON.parse(result);
}

try {
  const preview = await request("POST", "/api/metadata/workflow?preview=true", 200, { body: definition });
  assert.equal(preview.name, name);
  await request("GET", "/api/metadata/workflow/" + name, 404);
  await request("POST", "/api/metadata/workflow", 201, { body: definition });
  const stored = await request("GET", "/api/metadata/workflow/" + name + "?version=1", 200);
  assert.equal(stored.tasks[0].type, "SIMPLE");

  credential = await request("POST", "/api/worker-credentials", 201, {
    body: { name, grants: [{ queue: name, domain }], expiresInDays: 1 },
  });
  runID = await request("POST", "/api/workflow", 200, { raw: true,
    body: { name, version: 1, correlationId: name, taskToDomain: { [name]: domain }, idempotencyKey: name } });
  assert.match(runID, /^[a-f0-9-]+$/);
  const claim = await request("GET", "/api/tasks/poll/" + name + "?" + new URLSearchParams({ workerid: name, domain }), 200,
    { token: credential.token });
  assert.equal(claim.workflowInstanceId, runID);
  assert.equal(claim.inputData.amount, 42);
  assert.equal(claim.domain, domain);
  const ack = await request("POST", "/api/tasks/" + claim.taskId + "/ack?workerid=" + name, 200, { token: credential.token });
  assert.equal(ack, true);
  await request("POST", "/api/tasks/" + claim.taskId + "/log", 204,
    { body: { log: "Reserva compatível registrada" }, token: credential.token, lease: claim.batutaLease });
  const updated = await request("POST", "/api/tasks", 200, { token: credential.token, lease: claim.batutaLease,
    body: { workflowInstanceId: runID, taskId: claim.taskId, workerId: name, outputData: { accepted: true }, status: "COMPLETED" } });
  assert.equal(updated, claim.taskId);
  const finished = await request("GET", "/api/workflow/" + runID + "?includeTasks=true", 200);
  assert.equal(finished.status, "COMPLETED");
  assert.equal(finished.tasks[0].outputData.accepted, true);
  const logs = await request("GET", "/api/tasks/" + claim.taskId + "/log", 200);
  assert(logs.some(line => line.log === "Reserva compatível registrada"));

  const simulated = await request("POST", "/api/workflow/test", 200, {
    body: { name, version: 1, taskRefToMockOutput: { credit: [{ status: "COMPLETED", output: { accepted: true } }] } },
  });
  assert.equal(simulated.dryRun, true);
  assert.equal(simulated.status, "COMPLETED");
  const schedule = await request("POST", "/api/scheduler/schedules", 200, {
    body: { name, paused: true, cronExpression: "5 11 * * *", zoneId: "UTC", startWorkflowRequest: { name, version: 1 } },
  });
  scheduled = true;
  assert.equal(schedule.paused, true);
  const listed = await request("GET", "/api/scheduler/schedules/search?scheduleName=" + name, 200);
  assert.equal(listed.totalHits, 1);
  assert.equal(listed.results[0].name, name);
  console.log("OK: importação, início, polling, ACK, logs, conclusão, simulação e agenda pela API compatível com Conductor");
} finally {
  if (process.env.BATUTA_SMOKE_ARCHIVE === "true") {
    const errors = [];
    for (const clean of [
      () => scheduled && request("DELETE", "/api/scheduler/schedules/" + name, 200),
      () => credential && request("POST", "/api/worker-credentials/" + credential.id + "/revoke", 204),
      () => runID && request("POST", "/api/runs/" + runID + "/cancel", [200, 409]),
      () => request("DELETE", "/api/metadata/workflow/" + name + "/1", [204, 404]),
    ]) {
      try { await clean(); } catch (error) { errors.push(error); }
    }
    if (errors.length) throw new AggregateError(errors, "failed to remove temporary fixtures");
  }
}
