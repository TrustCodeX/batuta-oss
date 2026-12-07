import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { readFile } from "node:fs/promises";
import { gunzipSync } from "node:zlib";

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
const browser = await chromium.launch({
  ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}),
});
try {
  const page = await browser.newPage();
  await page.goto(base + "/#/runs");
  await page.getByLabel("Token de acesso").fill(token);
  await page.getByRole("button", { name: "Entrar", exact: true }).click();
  await page.getByRole("searchbox").fill(name);
  await page.getByRole("button", { name: "Filtrar", exact: true }).click();
  for (const id of ids) await page.getByLabel("Selecionar execução " + id.slice(0, 10)).check();
  await page.getByRole("button", { name: "Excluir selecionadas", exact: true }).click();
  const modal = page.getByRole("dialog", { name: "Excluir execuções" });
  await modal.getByLabel("Baixar exportação").check();
  const saved = page.waitForEvent("download");
  await modal.getByRole("button", { name: "Excluir execuções", exact: true }).click();
  const file = await saved;
  const archive = JSON.parse(gunzipSync(await readFile(await file.path())));
  assert.deepEqual(archive.runs.map(run => run.id).sort(), ids.sort());
  for (const id of ids) assert.equal((await request("/api/runs/" + id)).status, 404);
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
  await browser.close();
}
