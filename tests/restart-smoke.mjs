import { startCoverage, finishCoverage } from "./browser-coverage.mjs";
import assert from "node:assert/strict";
import { createRequire } from "node:module";

const { chromium } = createRequire(import.meta.url)(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const token = process.env.BATUTA_ADMIN_TOKEN;
assert(token);
const name = "restart-smoke-" + Date.now();
const workflow = "/api/workflows/" + name;
const initial = { input: { order: "BX42", items: [1, 2] }, correlationId: "original", priority: 7, taskToDomain: { reserve: "south" } };
const steps = [{ id: "reserve", type: "WORKER", queue: "reserve", input: { order: "${workflow.input.order}" } }];
async function request(path, method = "GET", body) {
  const response = await fetch(base + path, {
    method, headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  assert(response.ok, method + " " + path + " HTTP " + response.status);
  return response.status === 204 ? null : response.json();
}

const browser = await chromium.launch({
  headless: true, ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}),
});
const page = await browser.newPage({ viewport: { width: 1366, height: 900 } });
await startCoverage(page, import.meta.url);
const errors = [];
page.on("pageerror", err => errors.push(err.message));
const pending = new Set();
const dialog = page.getByRole("dialog");
const button = (name, root = page) => root.getByRole("button", { name, exact: true });
const runPath = id => "/api/runs/" + id;
async function open(action, safe) {
  await button(action).click();
  await dialog.waitFor();
  assert(await button(safe, dialog).evaluate(el => el === document.activeElement));
  assert.equal(await button("Fechar", dialog).count(), 0);
  assert((await dialog.boundingBox()).width <= 440);
  assert(await dialog.evaluate(el => el.scrollWidth <= el.clientWidth));
  assert((await dialog.innerText()).includes(name));
}
async function restart(previous, label) {
  const response = page.waitForResponse(r => r.url() === base + runPath(previous) + "/restart" && r.ok());
  await button(label, dialog).click();
  const result = await response;
  assert(result.request().headers()["idempotency-key"]);
  const run = await result.json();
  pending.add(run.id);
  assert.notEqual(run.id, previous);
  assert.equal(run.previousId, previous);
  assert.equal(run.definition.version, 1);
  await page.waitForURL(base + "/#/runs/" + run.id);
  await page.getByRole("link", { name: "Execução anterior" }).waitFor();
  assert.equal((await request(runPath(previous))).status, "CANCELED");
  pending.delete(previous);
  return run;
}
try {
  await request(workflow + "/1", "PUT", { steps, inputSchema: { schema: { type: "object", required: ["order"] } } });
  const first = await request(workflow + "/1/start", "POST", initial);
  pending.add(first.id);
  await request(workflow + "/2", "PUT", { steps, restartable: false });
  await page.goto(base + "/#/runs/" + first.id);
  await page.getByLabel("Token de acesso").fill(token);
  await button("Entrar").click();
  await open("Cancelar", "Manter execução");
  assert((await dialog.innerText()).includes(first.id));
  assert(await button("Cancelar execução", dialog).evaluate(el => el.classList.contains("destructive")));
  await page.keyboard.press("Enter");
  await dialog.waitFor({ state: "hidden" });
  assert.equal((await request(runPath(first.id))).status, "RUNNING");
  await open("Reiniciar", "Manter execução");
  assert(await dialog.getByLabel("Usar os mesmos parâmetros").isChecked());
  await dialog.getByLabel("Editar parâmetros").check();
  await dialog.getByLabel("Entrada JSON").fill("not JSON");
  await dialog.getByLabel("Usar os mesmos parâmetros").check();
  const second = await restart(first.id, "Cancelar e reiniciar");
  for (const [key, value] of Object.entries(initial)) assert.deepEqual(second[key], value);
  assert.notEqual(second.tasks.reserve[0].id, first.tasks.reserve[0].id);

  await page.setViewportSize({ width: 360, height: 740 });
  await open("Reiniciar", "Manter execução");
  await dialog.getByLabel("Editar parâmetros").check();
  const input = dialog.getByLabel("Entrada JSON");
  assert.deepEqual(JSON.parse(await input.inputValue()), initial.input);
  await input.fill("[1]");
  await button("Cancelar e reiniciar", dialog).click();
  await dialog.getByRole("alert").filter({ hasText: "objeto" }).waitFor();
  await input.fill("{}");
  await button("Cancelar e reiniciar", dialog).click();
  await dialog.getByRole("alert").filter({ hasText: "schema" }).waitFor();
  assert.equal((await request(runPath(second.id))).status, "RUNNING");
  await input.fill('{"order":"BX43"}');
  await dialog.getByLabel("ID de correlação").fill("changed");
  await dialog.getByText("Opções de despacho").click();
  assert.equal(await dialog.getByLabel("Prioridade").inputValue(), "7");
  assert.deepEqual(JSON.parse(await dialog.getByLabel("Domínios por fila").inputValue()), initial.taskToDomain);
  await dialog.getByLabel("Prioridade").fill("3");
  await dialog.getByLabel("Domínios por fila").fill('{"reserve":"west"}');
  assert(await dialog.evaluate(el => el.scrollWidth <= el.clientWidth));
  const third = await restart(second.id, "Cancelar e reiniciar");
  assert.deepEqual(third.input, { order: "BX43" });
  assert.equal(third.correlationId, "changed");
  assert.equal(third.priority, 3);
  assert.equal(third.tasks.reserve[0].domain, "west");
  assert.equal(third.tasks.reserve[0].input.order, "BX43");
  assert.deepEqual((await request(runPath(second.id))).input, initial.input);

  await open("Cancelar", "Manter execução");
  await button("Cancelar execução", dialog).click();
  await page.locator(".heading .CANCELED").waitFor();
  await open("Reiniciar", "Voltar");
  await dialog.getByLabel("Editar parâmetros").check();
  await input.fill('{"order":"BX44"}');
  const fourth = await restart(third.id, "Reiniciar execução");
  assert.equal(fourth.input.order, "BX44");
  assert.equal(fourth.correlationId, "changed");
  await open("Reiniciar", "Manter execução");
  await request(runPath(fourth.id) + "/cancel", "POST");
  pending.delete(fourth.id);
  await button("Cancelar e reiniciar", dialog).click();
  await dialog.getByRole("alert").filter({ hasText: "já foi encerrada" }).waitFor();
  await page.keyboard.press("Escape");
  const blocked = await request(workflow + "/2/start", "POST", initial);
  pending.add(blocked.id);
  await page.goto(base + "/#/runs/" + blocked.id);
  await page.locator(".heading code").filter({ hasText: blocked.id }).waitFor();
  assert.equal(await button("Reiniciar").count(), 0);
  assert.deepEqual(errors, []);
  console.log("OK: confirmação segura, reinício com parâmetros originais ou editados, validação e versão fixa");
} finally {
  try { await finishCoverage(); } finally { await browser.close(); }
  for (const id of pending) await request(runPath(id) + "/cancel", "POST");
}
