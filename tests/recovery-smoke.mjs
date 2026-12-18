import { startCoverage, finishCoverage } from "./browser-coverage.mjs";
import assert from "node:assert/strict";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const admin = process.env.BATUTA_ADMIN_TOKEN;
assert(admin, "set BATUTA_ADMIN_TOKEN");
const browser = await chromium.launch({
  headless: true, ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}),
});
const name = "recovery-smoke-" + Date.now();
const child = name + "-child";
const definition = id => "/api/workflows/" + id + "/1";
const domain = "test";
const activeRuns = [];
let credential;
let paused = false;

async function request(method, path, body, expected, token = admin, idempotencyKey) {
  const headers = { Authorization: "Bearer " + token, "Content-Type": "application/json" };
  if (idempotencyKey) headers["Idempotency-Key"] = idempotencyKey;
  const response = await fetch(base + path, {
    method, redirect: "error", headers,
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  assert((Array.isArray(expected) ? expected : [expected]).includes(response.status), method + " " + path + " HTTP " + response.status);
  return response.status === 204 ? null : response.json();
}

try {
  await request("PUT", definition(child), { steps: [{ id: "reserve", type: "WORKER", queue: name }] }, 201);
  await request("PUT", definition(name), { steps: [{ id: "branch", type: "SUB_WORKFLOW", workflow: child, version: 1 }] }, 201);
  const run = await request("POST", definition(name) + "/start", { taskToDomain: { [name]: domain }, priority: 7 }, 201);
  activeRuns.push(run.id);
  credential = await request("POST", "/api/worker-credentials", { name, grants: [{ queue: name, domain }], expiresInDays: 1 }, 201);
  const page = await browser.newPage({ viewport: { width: 1320, height: 900 } });
  await startCoverage(page, import.meta.url);
  if (process.env.BATUTA_SMOKE_QUEUE_PAUSE === "true") {
    let visible = false;
    for (let attempt = 0; attempt < 25 && !visible; attempt++) {
      const pending = await request("GET", "/api/queues/" + name + "/tasks?domain=" + domain, undefined, 200);
      visible = pending.items.some(item => item.status === "QUEUED");
      if (!visible) await new Promise(resolve => setTimeout(resolve, 200));
    }
    assert(visible, "waited for the subworkflow to enqueue the first attempt");
    await page.goto(base + "/#/workers/" + encodeURIComponent(name + "@" + domain));
    await page.getByLabel("Token de acesso").fill(admin);
    await page.getByRole("button", { name: "Entrar", exact: true }).click();
    await page.getByRole("button", { name: "Pausar fila", exact: true }).click();
    const pause = page.getByRole("dialog", { name: "Pausar fila?", exact: true });
    await pause.getByLabel("Motivo (opcional)").fill("Pausa demonstrativa");
    paused = true;
    await pause.getByRole("button", { name: "Pausar fila", exact: true }).click();
    await page.getByRole("status").filter({ hasText: "Pausa demonstrativa" }).waitFor();
    await request("POST", "/api/worker/poll/" + name, { workerId: name, domain }, 204, credential.token);
    await page.getByRole("button", { name: "Retomar fila", exact: true }).click();
    const resume = page.getByRole("dialog", { name: "Retomar fila?", exact: true });
    await resume.getByRole("button", { name: "Retomar fila", exact: true }).click();
    await page.getByRole("button", { name: "Pausar fila", exact: true }).waitFor();
    paused = false;
  }
  const { runId: childID, task } = await request("POST", "/api/worker/poll/" + name, {
    workerId: name, domain, waitMs: 4000,
  }, 200, credential.token);
  activeRuns.push(childID);
  await request("POST", "/api/worker/tasks/" + task.id + "/fail",
    { lease: task.lease, message: "Erro demonstrativo da fila" }, 204, credential.token);

  await page.goto(base + "/#/runs/" + run.id);
  if (process.env.BATUTA_SMOKE_QUEUE_PAUSE !== "true") {
    await page.getByLabel("Token de acesso").fill(admin);
    await page.getByRole("button", { name: "Entrar", exact: true }).click();
  }
  await page.getByRole("button", { name: "Execuções relacionadas" }).click();
  const relations = page.getByRole("dialog", { name: "Execuções relacionadas" });
  await relations.getByRole("cell", { name: "branch · tentativa 1", exact: true }).waitFor();
  await relations.getByRole("link", { name: child + " · v1", exact: true }).click();
  await page.getByRole("heading", { name: child, exact: true }).waitFor();

  await page.getByRole("link", { name: "Workers", exact: true }).click();
  await page.getByRole("link", { name: "Falhas de tarefas" }).click();
  await page.getByLabel("Fila das falhas").fill(name);
  await page.getByLabel("Domínio das falhas").fill(domain);
  await page.getByRole("button", { name: "Buscar falhas" }).click();
  const failure = page.getByRole("row").filter({ hasText: "Erro demonstrativo da fila" });
  await failure.getByRole("link", { name: child + " · reserve", exact: true }).click();
  const inspector = page.getByRole("region", { name: "Detalhes da etapa" });
  await inspector.getByRole("heading", { name: "reserve", exact: true }).waitFor();
  await inspector.getByText("Erro demonstrativo da fila", { exact: false }).first().waitFor();
  await page.getByRole("button", { name: "Repetir tarefas" }).waitFor();

  const retryPath = "/api/runs/" + childID + "/retry";
  const idempotencyKey = process.env.BATUTA_SMOKE_REPLAY === "true" ? name : undefined;
  const retry = await request("POST", retryPath, undefined, 200, admin, idempotencyKey);
  activeRuns.push(retry.id);
  if (idempotencyKey) {
    const repeated = await request("POST", retryPath, undefined, 200, admin, idempotencyKey);
    if (repeated.id !== retry.id) activeRuns.push(repeated.id);
    assert.equal(repeated.id, retry.id);
  }
  assert.equal(retry.previousId, childID);
  assert.equal(retry.tasks.reserve[0].domain, domain);
  assert.equal(retry.priority, 7);
  console.log("OK: subworkflow, falha por domínio, detalhes da tentativa e reexecução no mesmo domínio" +
    (paused === false && process.env.BATUTA_SMOKE_QUEUE_PAUSE === "true" ? ", com pausa e retomada" : "") +
    (idempotencyKey ? " e replay idempotente" : ""));
} finally {
  try { await finishCoverage(); } finally { await browser.close(); }
  if (process.env.BATUTA_SMOKE_ARCHIVE === "true") {
    const cleanup = [];
    if (paused) cleanup.push(() => request("PUT", "/api/queues/" + name + "/pause?domain=" + domain, { paused: false }, 200));
    for (const id of [...activeRuns].reverse()) {
      cleanup.push(() => request("POST", "/api/runs/" + id + "/cancel", undefined, [200, 409]));
    }
    if (credential) cleanup.push(() => request("POST", "/api/worker-credentials/" + credential.id + "/revoke", undefined, 204));
    for (const id of [name, child]) cleanup.push(() => request("POST", definition(id) + "/archive", undefined, [204, 404]));
    const errors = [];
    for (const clean of cleanup) {
      try { await clean(); } catch (error) { errors.push(error); }
    }
    if (errors.length) throw new AggregateError(errors, "failed to remove temporary fixtures");
  }
}
