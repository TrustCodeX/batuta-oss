import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { startCoverage, finishCoverage } from "./browser-coverage.mjs";

const { chromium } = createRequire(import.meta.url)(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const token = process.env.BATUTA_ADMIN_TOKEN;
assert(token && ["localhost", "127.0.0.1"].includes(new URL(base).hostname));
const project = "catalog-" + Date.now();
const title = "Vendas " + project;
const headers = { Authorization: "Bearer " + token, "Content-Type": "application/json" };
async function put(path, data, status) {
  const response = await fetch(base + "/api/" + path, { method: "PUT", headers, body: JSON.stringify(data) });
  assert.equal(response.status, status, await response.text());
}
await put("projects/" + project, { name: title }, 200);
for (let i = 0; i < 26; i++) {
  const name = project + "-" + String(i).padStart(2, "0");
  await put("workflows/" + name + "/1?project=" + project, {
    environment: "dev", steps: [{ id: "start", type: "NOOP" }],
  }, 201);
}

const browser = await chromium.launch({ channel: process.env.PLAYWRIGHT_CHANNEL || undefined });
const page = await browser.newPage({ viewport: { width: 1440, height: 900 } });
page.setDefaultTimeout(10000);
const errors = [];
const paths = [];
page.on("pageerror", e => errors.push(e.message));
page.on("request", r => paths.push(new URL(r.url()).pathname));
const button = name => page.getByRole("button", { name, exact: true });
const link = name => page.getByRole("link", { name, exact: true });
try {
  await startCoverage(page, import.meta.url);
  await page.goto(base + "/#/workflows");
  await page.getByLabel("Token de acesso").fill(token);
  await button("Entrar").click();
  await page.getByLabel("Buscar projeto").fill(project);
  await page.locator("[data-project]").filter({ hasText: title }).click();
  await button("Dev").click();
  await page.getByLabel("Filtrar workflows").fill(project);
  await link(project + "-00").waitFor();
  assert.equal(await page.locator("#definitions tbody tr").count(), 25);
  await button("Próxima página").click();
  await link(project + "-25").waitFor();
  const selected = page.url();
  assert(selected.includes("page=2") && selected.includes("project=" + project));
  await link(project + "-25").click();
  await page.locator(".workflow-meta").waitFor();
  await page.goBack();
  await link(project + "-25").waitFor();
  assert.equal(page.url(), selected);
  assert.equal(await page.getByLabel("Filtrar workflows").inputValue(), project);
  assert.equal(await button("Dev").getAttribute("aria-pressed"), "true");
  await page.reload();
  await link(project + "-25").waitFor();
  await button("Página anterior").click();
  await link(project + "-00").waitFor();
  await button("Produção").click();
  await page.getByText("Nenhuma versão em produção nesta seleção").waitFor();
  await link("+ Novo workflow").click();
  assert.equal(await page.getByLabel("Projeto", { exact: true }).inputValue(), project);
  await link("Voltar").click();
  await page.getByText("Nenhuma versão em produção nesta seleção").waitFor();
  assert(!paths.some(path => ["/api/workflows", "/api/projects", "/api/overview", "/api/runs"].includes(path)));
  await link("Visão geral").click();
  await page.getByRole("heading", { name: "Execuções recentes" }).waitFor();
  assert(paths.includes("/api/overview"));
  assert.deepEqual(errors, []);
  console.log("OK: catálogo paginado, retorno, projeto e visão geral");
} finally {
  await finishCoverage();
  await browser.close();
}
