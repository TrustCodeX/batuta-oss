import { startCoverage, finishCoverage } from "./browser-coverage.mjs";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14924";
const admin = process.env.BATUTA_ADMIN_TOKEN;
const worker = process.env.BATUTA_WORKER_TOKEN;
assert(admin && worker, "set BATUTA_ADMIN_TOKEN and BATUTA_WORKER_TOKEN");

const browser = await chromium.launch({
  headless: true, ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}),
});
const page = await browser.newPage({ viewport: { width: 1366, height: 900 } });
await startCoverage(page, import.meta.url);
const errors = [];
page.on("pageerror", error => errors.push(error.message));
const name = "smoke-" + Date.now();

const pythonWorker = fileURLToPath(new URL("../examples/worker.py", import.meta.url));
let definition;
let scoped;
let runID;
let completed = false;
const authHeaders = { Authorization: "Bearer " + admin };
const credentialPath = base + "/api/worker-credentials";
const signalTest = process.env.BATUTA_SMOKE_SIGNAL === "true";

try {
  await page.goto(base);
  assert.equal(new URL(page.url()).origin, new URL(base).origin);
  const script = await page.locator("head script[type=module][src]").getAttribute("src");
  const stylesheet = await page.locator("link[rel=stylesheet]").getAttribute("href");
  assert.match(script, /^\/assets\/[a-f0-9]{20}\/app\.js$/);
  assert.equal(stylesheet, script.replace("/app.js", "/style.css"));
  await page.getByLabel("Token de acesso").fill(admin);
  await page.getByRole("button", { name: "Entrar" }).click();
  await page.getByRole("heading", { name: "Workflows", exact: true }).waitFor();
  await page.locator(".catalog-more summary").click();
  await page.getByRole("button", { name: "Usar exemplo" }).click();
  definition = JSON.parse(await page.getByLabel("Definição JSON").inputValue());
  definition.name = name;
  definition.steps[1].queue = name;
  if (signalTest) {
    definition.steps.at(-1).after = ["receber-pagamento"];
    definition.steps.splice(3, 0, { id: "receber-pagamento", type: "WAIT_SIGNAL", signal: "pagamento.confirmado", after: ["aprovar"] });
  }
  await page.getByLabel("Definição JSON").fill(JSON.stringify(definition, null, 2));
  await page.getByRole("button", { name: "Publicar versão" }).click();
  await page.getByRole("heading", { name, exact: true }).waitFor();
  await page.getByRole("button", { name: "Iniciar execução" }).click();
  await page.getByLabel("Entrada JSON").fill('{"pedido":"BX42"}');
  const startPath = "/api/workflows/" + encodeURIComponent(name) + "/1/start";
  const started = page.waitForResponse(response =>
    new URL(response.url()).pathname === startPath && response.request().method() === "POST" && response.ok());
  await page.getByRole("button", { name: "Iniciar", exact: true }).click();
  ({ id: runID } = await (await started).json());
  assert(runID, "start did not return an execution ID");
  await page.getByRole("heading", { name: "Tentativas e logs" }).waitFor();

  const liveRunURL = new URL(page.url());
  assert.equal(liveRunURL.hash.split("/").at(-1), runID);
  const graphRequest = await fetch(base + "/api/runs/" + runID + "/graph", {
    headers: { Authorization: "Bearer " + admin },
  });
  assert.equal(graphRequest.status, 200);
  const graph = await graphRequest.json();
  assert.equal(graph.nodes.find(node => node.ref === "reservar").status, "QUEUED");
  assert(graph.edges.some(edge => edge.from === "reservar" && edge.to === "aprovar" && edge.join === "all"));
  if (process.env.BATUTA_SMOKE_QUEUE_DETAILS === "true") {
    const work = await fetch(base + "/api/queues/" + encodeURIComponent(name) + "/tasks", { headers: authHeaders });
    assert.equal(work.status, 200);
    assert((await work.json()).items.some(task => task.runId === runID && task.ref === "reservar" && task.status === "QUEUED"));
  }
  const flow = page.locator("batuta-flow");
  await flow.getByRole("button", { name: "Aumentar zoom" }).click();
  await flow.getByRole("button", { name: "Redefinir zoom" }).filter({ hasText: "115%" }).waitFor();
  await page.waitForFunction(() => {
    const canvas = document.querySelector("batuta-flow canvas");
    return canvas?.width > 10 && canvas.getContext("2d")
      .getImageData(0, 0, canvas.width, canvas.height).data.some((value, index) => index % 4 === 3 && value > 0);
  });
  await flow.getByRole("button", { name: "Ir para etapa ativa" }).click();

  {
    const issued = await fetch(credentialPath, { method: "POST", redirect: "error",
      headers: { ...authHeaders, "Content-Type": "application/json" },
      body: JSON.stringify({ name, environment: "dev", grants: [{ queue: name }], expiresInDays: 1 }),
    });
    assert.equal(issued.status, 201);
    scoped = await issued.json();
    const denied = await fetch(base + "/api/worker/poll/outside-" + name, { method: "POST", redirect: "error",
      headers: { Authorization: "Bearer " + scoped.token, "Content-Type": "application/json" },
      body: JSON.stringify({ workerId: name }),
    });
    assert.equal(denied.status, 403);
    assert.match((await denied.json()).error, /sem acesso à fila/);
  }
  const workerLogs = page.locator("#run-worker-logs");
  await workerLogs.getByText("Logs dos workers · 0 registros", { exact: true }).click();
  await workerLogs.getByText("Nenhum log de worker nesta execução.", { exact: true }).waitFor();
  await promisify(execFile)(process.env.BATUTA_PYTHON || "python3", [pythonWorker, "--once"], {
    timeout: 25000,
    env: {
      ...process.env,
      BATUTA_URL: base,
      BATUTA_WORKER_TOKEN: scoped.token,
      BATUTA_QUEUE: name,
      BATUTA_WORKER_ID: "smoke-" + name,
    },
  });

  await page.getByRole("button", { name: "Atualização automática" }).waitFor();
  await workerLogs.getByText("Reserva demonstrativa processada", { exact: true }).waitFor();
  await workerLogs.getByText("smoke-" + name, { exact: true }).waitFor();
  assert.equal(await workerLogs.getByRole("link", { name: "reservar · Tentativa 1", exact: true }).getAttribute("href"),
    "#/runs/" + runID + "/" + graph.nodes.find(node => node.ref === "reservar").taskId);
  const approval = flow.getByRole("link", { name: /^aprovar\b/ });
  await approval.waitFor({ timeout: 10000 });
  await flow.getByRole("button", { name: "Redefinir zoom" }).filter({ hasText: "115%" }).waitFor();
  await flow.getByRole("button", { name: "Redefinir zoom" }).click();
  const reserve = flow.getByRole("link", { name: /^reservar\b/ });
  await reserve.scrollIntoViewIfNeeded();
  const pageTop = await page.evaluate(() => scrollY);
  await reserve.click();
  const inspector = page.getByRole("region", { name: "Detalhes da etapa" });
  await inspector.getByRole("heading", { name: "Entrada", exact: true }).waitFor();
  await inspector.getByText("Reserva demonstrativa processada", { exact: false }).waitFor();
  await inspector.locator("pre").filter({ hasText: '"reservado": true' }).waitFor();
  assert.equal(await page.evaluate(() => scrollY), pageTop);
  if (process.env.BATUTA_SMOKE_INBOX === "true") {
    await page.getByRole("link", { name: "Decisões", exact: true }).click();
    await page.getByLabel("Workflow da pendência").fill(name);
    await page.getByRole("button", { name: "Buscar pendências" }).click();
    const row = page.getByRole("row").filter({ hasText: name });
    await row.getByRole("button", { name: "Registrar decisão", exact: true }).click();
    await page.getByRole("button", { name: "Aprovar etapa", exact: true }).click();
    await row.waitFor({ state: "hidden" });
    await page.goto(liveRunURL.toString());
  } else {
    await approval.click();
    await page.getByRole("button", { name: "Registrar decisão" }).click();
    await page.getByRole("button", { name: "Aprovar etapa" }).click();
  }
  if (signalTest) {
    await page.getByRole("heading", { name: "Duração por tentativa" }).waitFor();
    await page.locator('batuta-flow [data-ref="receber-pagamento"][data-status="WAITING"]').waitFor();
    await page.getByRole("button", { name: "Enviar sinal" }).click();
    await page.getByLabel("Payload do sinal").fill('{"pedido":"BX42","pago":true}');
    await page.getByRole("dialog").getByRole("button", { name: "Enviar sinal", exact: true }).click();
    await page.getByRole("cell", { name: "Consumido", exact: true }).waitFor();
  }
  await page.locator(".heading").getByText("Concluída", { exact: true }).waitFor();
  await page.locator("pre:visible").filter({ hasText: '"status": "confirmado"' }).first().waitFor();
  completed = true;

  await page.getByRole("link", { name: "Workers" }).click();
  await page.getByRole("cell", { name: "smoke-" + name, exact: true }).first().waitFor();
  if (process.env.BATUTA_SMOKE_QUEUE_DETAILS === "true") {
    await page.getByRole("link", { name, exact: true }).click();
    await page.getByRole("heading", { name: "Tarefas da fila" }).waitFor();
    await page.getByRole("cell", { name: "smoke-" + name, exact: true }).waitFor();
  }
  await page.getByRole("link", { name: "Eventos" }).click();
  await page.getByRole("button", { name: "Publicar evento" }).click();
  await page.getByLabel("Evento", { exact: true }).fill(name);
  await page.getByRole("button", { name: "Publicar", exact: true }).click();
  await page.getByRole("button", { name, exact: true }).waitFor();
  if (process.env.BATUTA_SMOKE_TRACE_EVENT === "true") {
    await page.getByRole("textbox", { name: "Nome do evento", exact: true }).fill(name);
    await page.getByLabel("Origem do evento").selectOption("api");
    const searched = page.waitForResponse(response => {
      const url = new URL(response.url());
      return url.pathname === "/api/events/search" && url.searchParams.get("name") === name && response.ok();
    });
    await page.getByRole("button", { name: "Buscar eventos" }).click();
    await searched;
    const row = page.getByRole("row").filter({ has: page.getByRole("button", { name, exact: true }) });
    await row.getByRole("cell", { name: "API", exact: true }).waitFor();
    await row.getByRole("button", { name, exact: true }).click();
    const event = page.getByRole("dialog", { name, exact: true });
    await event.getByRole("heading", { name: "Payload" }).waitFor();
    await event.getByRole("heading", { name: /Execuções disparadas/ }).waitFor();
    await event.getByRole("button", { name: "Fechar", exact: true }).click();
  }
  await page.setViewportSize({ width: 390, height: 844 });
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  assert.deepEqual(errors, []);
  console.log("OK: console, grafo ao vivo, worker Python, decisão humana, evento e layout móvel" +
    (signalTest ? ", com sinal direcionado e duração por tentativa" : ""));
} finally {
  const cleanup = [];
  if (process.env.BATUTA_SMOKE_ARCHIVE === "true" && runID && !completed) {
    cleanup.push([base + "/api/runs/" + encodeURIComponent(runID) + "/cancel", [200, 409]]);
  }
  if (scoped) cleanup.push([credentialPath + "/" + encodeURIComponent(scoped.id) + "/revoke", [204]]);
  if (definition && process.env.BATUTA_SMOKE_ARCHIVE === "true") {
    cleanup.push([base + "/api/workflows/" + encodeURIComponent(name) + "/1/archive", [204, 404]]);
  }
  const errors = [];
  for (const [url, statuses] of cleanup) {
    try {
      const response = await fetch(url, { method: "POST", redirect: "error", headers: authHeaders });
      assert(statuses.includes(response.status), "cleanup returned HTTP " + response.status);
    } catch (error) { errors.push(error); }
  }
  try { await finishCoverage(); } finally { await browser.close(); }
  if (errors.length) throw new AggregateError(errors, "failed to remove temporary fixtures");
}
