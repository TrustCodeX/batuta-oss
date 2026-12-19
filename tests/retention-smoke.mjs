import { startCoverage, finishCoverage } from "./browser-coverage.mjs";
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { readFile } from "node:fs/promises";
import { gunzipSync } from "node:zlib";
import { setTimeout as delay } from "node:timers/promises";

const { chromium } = createRequire(import.meta.url)(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const token = process.env.BATUTA_ADMIN_TOKEN;
assert(token);
const name = "retention-smoke-" + Date.now();
const path = "/api/workflows/" + name + "/1";
async function request(path, method = "GET", body) {
  return fetch(base + path, {
    method, headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
}

const workflow = await request(path, "PUT", { steps: [{ id: "prepare", type: "SET" }] });
assert.equal(workflow.status, 201);
const ids = [];
for (const value of ["one", "two"]) {
  const run = await request(path + "/start", "POST", { input: { value } });
  assert.equal(run.status, 201);
  ids.push((await run.json()).id);
}
const activePath = "/api/workflows/" + name + "-active/1";
const childName = "cleanup-child-" + Date.now();
const linkedPath = "/api/workflows/" + name + "-linked/1";
assert.equal((await request(activePath, "PUT", { steps: [{ id: "await", type: "WAIT_SIGNAL", signal: name }] })).status, 201);
assert.equal((await request("/api/workflows/" + childName + "/1", "PUT", { steps: [{ id: "work", type: "NOOP" }] })).status, 201);
assert.equal((await request(linkedPath, "PUT", { steps: [{ id: "call", type: "SUB_WORKFLOW", workflow: childName }] })).status, 201);
const active = await (await request(activePath + "/start", "POST", {})).json();
let linked = await (await request(linkedPath + "/start", "POST", {})).json();
assert.equal(active.status, "RUNNING");
for (let attempt = 0; linked.status === "RUNNING" && attempt < 40; attempt++) {
  await delay(250);
  linked = await (await request("/api/runs/" + linked.id)).json();
}
assert.equal(linked.status, "COMPLETED");
const browser = await chromium.launch({
  ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}),
});
try {
  const page = await browser.newPage();
  await startCoverage(page, import.meta.url);
  await page.goto(base + "/#/runs");
  await page.getByLabel("Token de acesso").fill(token);
  await page.getByRole("button", { name: "Entrar", exact: true }).click();
  await page.getByRole("searchbox").fill(name);
  await page.getByRole("button", { name: "Filtrar", exact: true }).click();
  const select = id => page.getByRole("checkbox", { name: "Selecionar execução " + id.slice(0, 10), exact: true });
  const selectAll = page.getByRole("checkbox", { name: "Selecionar elegíveis desta página" });
  await page.getByText("4 resultado(s)", { exact: true }).waitFor();
  const linkedRow = page.getByRole("row").filter({ has: select(linked.id) });
  await linkedRow.getByText("Tem execuções relacionadas", { exact: true }).waitFor();
  assert.equal(await select(linked.id).isEnabled(), false);
  assert.equal(await select(active.id).isEnabled(), false);
  await page.getByRole("button", { name: "Ações em lote", exact: true }).click();
  await page.getByRole("checkbox", { name: "Selecionar esta página", exact: true }).waitFor();
  assert.equal(await select(active.id).isEnabled(), true);
  await select(active.id).check();
  await page.getByRole("button", { name: "Executar ação em lote" }).click();
  const bulk = page.getByRole("dialog", { name: "Aplicar ação em lote?" });
  await bulk.getByRole("combobox").selectOption("cancel");
  assert((await bulk.innerText()).includes(active.id));
  assert(await bulk.getByRole("button", { name: "Cancelar execuções" }).evaluate(el => el.classList.contains("destructive")));
  await bulk.getByRole("combobox").selectOption("pause");
  assert(await bulk.getByRole("button", { name: "Pausar execuções" }).evaluate(el => el.classList.contains("primary")));
  await page.keyboard.press("Escape");
  assert.equal((await (await request("/api/runs/" + active.id)).json()).status, "RUNNING");
  await page.getByRole("button", { name: "Voltar à seleção para exclusão" }).click();
  await selectAll.check();
  for (const id of ids) assert.equal(await select(id).isChecked(), true);
  assert.equal(await select(linked.id).isChecked(), false);
  assert.equal(await select(active.id).isChecked(), false);
  await select(ids[0]).uncheck();
  assert.equal(await selectAll.evaluate(checkbox => checkbox.indeterminate), true);
  await selectAll.check();
  await page.getByRole("button", { name: "Excluir selecionadas", exact: true }).click();
  const modal = page.getByRole("dialog", { name: "Excluir execuções" });
  await modal.getByText("Ver execuções selecionadas").click();
  for (const id of ids) assert((await modal.innerText()).includes(id));
  assert(!(await modal.innerText()).includes(active.id));
  await modal.getByLabel("Baixar exportação").check();
  const saved = page.waitForEvent("download");
  await modal.getByRole("button", { name: "Excluir execuções", exact: true }).click();
  const file = await saved;
  const archive = JSON.parse(gunzipSync(await readFile(await file.path())));
  assert.deepEqual(archive.runs.map(run => run.id).sort(), ids.sort());
  for (const id of ids) assert.equal((await request("/api/runs/" + id)).status, 404);
  for (const id of [active.id, linked.id]) assert.equal((await request("/api/runs/" + id)).status, 200);
  assert.equal((await request(path + "/archive", "POST")).status, 204);
  await page.goto(base + "/#/workflows/" + name + "/1");
  await page.getByText("Mais ações", { exact: true }).click();
  await page.getByRole("button", { name: "Excluir versão", exact: true }).click();
  await page.getByRole("dialog", { name: "Excluir versão" })
    .getByRole("button", { name: "Excluir versão", exact: true }).click();
  await page.waitForURL("**/#/workflows");
  assert.equal((await request(path)).status, 404);
  console.log("Remoção no console, exportação gzip e reserva de versão verificadas.");
} finally {
  try { await finishCoverage(); } finally { await browser.close(); }
}
