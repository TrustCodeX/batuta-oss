import assert from "node:assert/strict";
import { createRequire } from "node:module";

const { chromium } = createRequire(import.meta.url)(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const admin = process.env.BATUTA_ADMIN_TOKEN;
assert(admin);
const name = "extensions-" + Date.now();
async function api(method, path, body, token = admin) {
  const res = await fetch(base + "/api/" + path, {
    method, headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  assert(res.ok, path + " HTTP " + res.status);
  return res.status === 204 ? null : res.json();
}

const browser = await chromium.launch({
  headless: true, ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}),
});
let credential;
try {
  const page = await browser.newPage({ viewport: { width: 1280, height: 880 } });
  page.setDefaultTimeout(10000);
  const errors = [];
  page.on("pageerror", err => errors.push(err.message));
  credential = await api("POST", "worker-credentials", { name, grants: [{ queue: name }] });
  const exchange = payload => api("POST", "worker/extension", payload, credential.token);
  await exchange({ op: "register", manifest: {
    name: "Chat", id: "chat", version: "1.0.0",
    actions: [
      { id: "approve", label: "Solicitar aprovação", queue: name, type: "HUMAN", fields: [{ key: "text", label: "Solicitação", required: true }] },
      { id: "send", label: "Enviar mensagem", queue: name, type: "WORKER", fields: [{ key: "text", label: "Mensagem", required: true }] },
    ],
  } });
  const button = label => page.getByRole("button", { name: label, exact: true });
  await page.goto(base);
  await page.getByLabel("Token de acesso").fill(admin);
  await button("Entrar").click();
  await page.getByRole("heading", { name: "Workflows", exact: true }).waitFor();
  await page.goto(base + "/#/settings/extensions");
  await page.getByRole("row").filter({ hasText: name }).getByText("Conectada").waitFor();
  await page.goto(base + "/#/workflows/new");
  await page.getByLabel("Nome do workflow", { exact: true }).fill(name);
  const select = page.locator('#builder-step select[name="type"]');
  await select.selectOption(credential.id + "/send");
  await page.getByLabel("Mensagem *", { exact: true }).fill("Olá");
  await select.selectOption(credential.id + "/approve");
  await page.getByLabel("Solicitação *", { exact: true }).fill("Liberar deploy?");
  await page.getByLabel("ID do workspace").fill("T1");
  await page.getByLabel("IDs dos aprovadores").fill("U1, U2");
  await page.getByLabel("Política de aprovação").selectOption("majority");
  await button("Atualizar grafo").click();
  assert.equal(await page.getByLabel("Solicitação *", { exact: true }).inputValue(), "Liberar deploy?");
  for (const width of [1280, 390]) {
    await page.setViewportSize({ width, height: 880 });
    if (width === 390) await page.locator("[data-builder-pane=step]").click();
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  }
  const published = page.waitForResponse(r => r.request().method() === "PUT" && r.url().includes("/workflows/" + name));
  await button("Publicar versão").click();
  const saved = await (await published).json();
  assert.equal(saved.steps[0].extension.policy, "majority");
  assert.deepEqual(saved.steps[0].extension.approvers, ["U1", "U2"]);
  const run = await api("POST", "workflows/" + name + "/1/start", {});
  for (const recipient of ["U1", "U2"]) {
    const claim = await exchange({ op: "claim" });
    assert.equal(claim.input.text, "Liberar deploy?");
    const result = await exchange({ op: "vote", decision: "approved", workspace: "T1", recipient, task: claim.task, receipt: claim.receipt });
    assert.equal(result.outcome, recipient === "U1" ? "pending" : "approved");
  }
  assert.equal((await api("GET", "runs/" + run.id)).status, "COMPLETED");
  assert.deepEqual(errors, []);
} finally {
  await browser.close();
  if (credential) await api("POST", "worker-credentials/" + credential.id + "/revoke");
}
