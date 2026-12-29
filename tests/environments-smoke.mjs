import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { startCoverage, finishCoverage } from "./browser-coverage.mjs";

const { chromium } = createRequire(import.meta.url)(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const token = process.env.BATUTA_ADMIN_TOKEN;
assert(token);
assert(["localhost", "127.0.0.1"].includes(new URL(base).hostname), "Use a disposable local engine. Promotions are protected.");
const name = "promotion-" + Date.now();
const browser = await chromium.launch({ headless: true, channel: process.env.PLAYWRIGHT_CHANNEL || undefined });
const page = await browser.newPage({ viewport: { width: 1320, height: 850 } });
const errors = [];
page.on("pageerror", err => errors.push(err.message));
page.setDefaultTimeout(8000);
const button = name => page.getByRole("button", { name, exact: true });
const field = name => page.getByLabel(name, { exact: true });
async function promote(version, restore = false) {
  await button(restore ? "Restaurar em produção" : "Promover para produção").click();
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Digite o nome do workflow para confirmar").fill(name);
  await button("Confirmar promoção").click();
  assert(await dialog.isVisible());
  await dialog.getByRole("checkbox").check();
  assert(await dialog.evaluate(el => el.scrollWidth <= el.clientWidth + 1));
  await button("Confirmar promoção").click();
  await page.waitForURL("**/#/workflows/" + name + "/" + version);
  await page.locator(".workflow-meta").getByText("Produção · atual").waitFor();
  assert.equal(await page.locator('[data-action="archive"],[data-action="delete-definition"]').count(), 0);
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
}

try {
  await startCoverage(page, import.meta.url);
  await page.goto(base);
  await field("Token de acesso").fill(token);
  await button("Entrar").click();
  await page.locator(".catalog-more summary").click();
  await button("Publicar JSON").click();
  assert.equal(await field("Ambiente").inputValue(), "dev");
  await field("Ambiente").selectOption("sandbox");
  await page.getByLabel("Definição JSON").fill(JSON.stringify({
    name, version: 1, steps: [{ id: "test", type: "NOOP" }], output: { stage: "${workflow.environment}" },
  }));
  await button("Publicar versão").click();
  await page.locator(".workflow-meta").getByText("Sandbox").waitFor();
  await promote(2);
  await page.locator(".workflow-more summary").click();
  await page.getByRole("link", { name: "Editar no construtor" }).click();
  assert.equal(await field("Ambiente").inputValue(), "dev");
  await button("Publicar versão").click();
  await page.locator(".workflow-meta").getByText("Desenvolvimento").waitFor();
  await page.setViewportSize({ width: 360, height: 810 });
  await promote(4);
  await page.getByRole("link", { name: "v2", exact: true }).click();
  await promote(5, true);
  await page.goto(base + "/#/workflows");
  await field("Filtrar workflows").fill(name);
  await button("Produção").click();
  const row = page.locator("#definitions tbody tr").filter({ hasText: name });
  await row.getByRole("link", { name: "Produção v5 · " + name }).waitFor();
  assert.equal(await page.locator("#definitions tbody tr").count(), 1);
  await row.getByRole("link", { name: "Dev v3 · " + name }).waitFor();
  await row.getByRole("link", { name: "Sandbox v1 · " + name }).waitFor();
  await button("Sandbox").click();
  await row.getByRole("link", { name, exact: true }).click();
  await page.waitForURL("**/#/workflows/" + name + "/1");
  await page.getByRole("link", { name: "← Voltar à lista" }).click();
  await row.waitFor();
  assert.equal(await field("Filtrar workflows").inputValue(), name);
  assert.equal(await button("Sandbox").getAttribute("aria-pressed"), "true");
  assert.deepEqual(errors, []);
  console.log("OK: sandbox, promoção, nova versão em dev, restauração e filtros");
} finally {
  await finishCoverage();
  await browser.close();
}
