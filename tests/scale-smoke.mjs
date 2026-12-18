import { startCoverage, finishCoverage } from "./browser-coverage.mjs";
import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { createRequire } from "node:module";

const { chromium } = createRequire(import.meta.url)(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const token = process.env.BATUTA_ADMIN_TOKEN;
assert(token);
const headers = { Authorization: "Bearer " + token, "Content-Type": "application/json" };
const browser = await chromium.launch({
  headless: true, ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}),
});
const page = await browser.newPage({ viewport: { width: 1440, height: 960 } });
await startCoverage(page, import.meta.url);
page.setDefaultTimeout(20000);
const errors = [];
page.on("pageerror", error => errors.push(error.message));
const detailRequests = [];
page.on("request", request => {
  if (/^\/api\/task-attempts\/[a-f0-9]+$/.test(new URL(request.url()).pathname)) detailRequests.push(request.url());
});
const ref = n => "etapa-" + String(n).padStart(4, "0");
async function api(path, method = "GET", body, want = 200) {
  const response = await fetch(base + path, { headers, method, body: body === undefined ? undefined : JSON.stringify(body) });
  const text = await response.text();
  assert.equal(response.status, want, text.slice(0, 3000));
  return { data: text ? JSON.parse(text) : null, bytes: Buffer.byteLength(text) };
}

try {
  await page.goto(base + "/#/runs");
  await page.getByLabel("Token de acesso").fill(token);
  await page.getByRole("button", { name: "Entrar", exact: true }).click();
  for (const [size, shape] of [[1200, "chain"], [2000, "parallel"]]) {
    const name = "scale-" + size + "-" + Date.now();
    const steps = Array.from({ length: size }, (_, i) => ({
      id: ref(i + 1), type: "SET", input: { item: i + 1, marker: "PAYLOAD_FIXTURE_" + "x".repeat(512) },
      ...(shape === "chain" && i > 0 ? { after: [ref(i)] } : {}),
    }));
    if (shape === "chain") steps.at(-1).type = "HUMAN";
    await api("/api/workflows/" + name + "/1", "PUT", { steps }, 201);
    const { data: run } = await api("/api/workflows/" + name + "/1/start", "POST", { input: {} }, 201);
    const endpoint = "/api/runs/" + run.id;
    const before = detailRequests.length;
    const started = performance.now();
    await page.goto(base + "/#/runs/" + run.id);
    const flow = page.locator("batuta-flow");
    await flow.locator("[data-ref]").first().waitFor();
    const openMs = performance.now() - started;
    if (shape === "parallel") await page.locator(".heading").getByText("Concluída", { exact: true }).waitFor();
    const initialNodes = await flow.locator("[data-ref]").count();
    assert(initialNodes > 0 && initialNodes <= 30, initialNodes);
    assert.equal(await flow.locator('[data-ref="' + ref(size) + '"]').count(), 0);
    assert.equal(detailRequests.length, before);

    const frames = await flow.locator(".flow-scroll").evaluate(async (viewport, shape) => {
      const next = () => new Promise(resolve => requestAnimationFrame(resolve));
      const property = shape === "chain" ? "scrollLeft" : "scrollTop";
      const initial = viewport[property];
      const frames = [];
      for (let i = 0; i < 36; i++) {
        const start = performance.now();
        viewport[property] += 92;
        await next();
        await next();
        frames.push((performance.now() - start) / 2);
      }
      viewport[property] = initial;
      frames.sort((a, b) => a - b);
      return frames[Math.ceil(frames.length * 0.95) - 1];
    }, shape);
    const finder = flow.getByRole("searchbox", { name: "Buscar nó no diagrama" });
    await finder.fill(ref(size));
    await finder.press("Enter");
    const target = flow.locator('[data-ref="' + ref(size) + '"]');
    await target.waitFor();
    assert.equal(detailRequests.length, before);
    await target.getByRole("link").click();
    const inspector = page.getByRole("region", { name: "Detalhes da etapa" });
    await inspector.locator("pre").filter({ hasText: '"item": ' + size }).first().waitFor();
    assert.equal(detailRequests.length, before + 1);
    assert((await flow.locator("[data-ref]").count()) <= 30);
    if (shape === "chain") {
      const identity = await flow.elementHandle();
      const taskID = (await api(endpoint + "?view=compact")).data.tasks[ref(size)][0].id;
      await api("/api/tasks/" + taskID + "/resolve", "POST", { output: { verified: true } });
      await inspector.locator("pre").filter({ hasText: '"verified": true' }).waitFor();
      assert(await identity.evaluate(element => element.isConnected));
    }
    const compact = await api(endpoint + "?view=compact");
    const full = await api(endpoint);
    assert.equal(compact.data.tasks[ref(size)][0].input, undefined);
    assert(compact.bytes < full.bytes / 2);
    const since = new URLSearchParams({ view: "compact", after: new Date(0).toISOString(), wait: 0 });
    const changes = await api(endpoint + "/changes?" + since);
    assert.equal(changes.data.definition, undefined);
    assert(changes.bytes < compact.bytes);
    const summary = await api(endpoint + "/tasks?" + new URLSearchParams({ view: "summary", q: ref(size), limit: 25 }));
    assert.equal(summary.data.total, 1);
    assert.equal(summary.data.items[0].input, undefined);

    // An execution must still open its exact definition if the catalog has no lookup.
    const unavailable = url => url.pathname === "/api/workflows/" + name + "/1";
    await page.route(unavailable, route => route.fulfill({ status: 404, json: { error: "registro não encontrado" } }));
    await page.getByRole("link", { name: "Definição v1", exact: true }).click();
    await page.getByText("Definição da execução · Versão 1", { exact: true }).waitFor();
    await page.getByRole("link", { name: "Voltar à execução" }).waitFor();
    assert((await page.locator("batuta-flow [data-ref]").count()) <= 30);
    await page.unroute(unavailable);

    if (shape === "chain") {
      await page.goto(base + "/#/workflows/edit/" + name + "/1");
      await flow.getByRole("searchbox", { name: "Buscar nó no diagrama" }).fill(ref(size));
      await flow.getByRole("searchbox", { name: "Buscar nó no diagrama" }).press("Enter");
      await target.getByRole("button", { name: "Editar etapa " + ref(size) }).click();
      await page.getByText("Dependências", { exact: true }).click();
      const group = page.getByRole("group", { name: "Executar após", exact: true });
      await group.getByRole("searchbox").fill(ref(500));
      await group.getByRole("checkbox", { name: ref(500), exact: true }).check();
      assert((await group.getByRole("checkbox").count()) <= 21);
      const handle = target.getByRole("button", { name: "Mover etapa " + ref(size) });
      await handle.scrollIntoViewIfNeeded();
      const box = await handle.boundingBox();
      assert(box);
      await page.mouse.move(box.x + box.width / 2, box.y + box.height / 2);
      await page.mouse.down();
      await page.mouse.move(box.x + box.width / 2 + 40, box.y + box.height / 2 + 40, { steps: 6 });
      await page.mouse.up();
      assert((await flow.locator("[data-ref]").count()) <= 30);
      await page.getByRole("button", { name: "Publicar versão", exact: true }).click();
      await page.getByRole("heading", { name, exact: true }).waitFor();
      const version = (await api("/api/workflows/" + name + "/2")).data;
      assert.deepEqual(version.steps.at(-1).after, [ref(size - 1), ref(500)]);
      assert(version.layout[ref(size)].x > 100000);
    }

    console.log(JSON.stringify({ size, shape, initialNodes, openMs: Math.round(openMs),
      panFrameEstimateP95Ms: +frames.toFixed(1), fullBytes: full.bytes, compactBytes: compact.bytes, changeBytes: changes.bytes }));
  }
  assert.deepEqual(errors, []);
  console.log("OK: execução, área visível e dados sob demanda com 1.200 e 2.000 nós");
} finally {
  try { await finishCoverage(); } finally { await browser.close(); }
}
