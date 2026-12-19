import { startCoverage, finishCoverage } from "./browser-coverage.mjs";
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
let credential, second;
try {
  const page = await browser.newPage({ viewport: { width: 1280, height: 880 } });
  await startCoverage(page, import.meta.url);
  page.setDefaultTimeout(10000);
  const errors = [];
  page.on("pageerror", err => errors.push(err.message));
  credential = await api("POST", "worker-credentials", { name, environment: "dev", grants: [{ queue: name }] });
  const exchange = payload => api("POST", "worker/extension", payload, credential.token);
  await exchange({ op: "register", manifest: {
    name: "Chat", id: "chat", version: "1.0.0",
    actions: [
      { id: "approve", label: "Solicitar aprovação", queue: name, type: "HUMAN", fields: [{ key: "text", label: "Solicitação", required: true }] },
      { id: "send", label: "Enviar mensagem", queue: name, type: "WORKER", fields: [{ key: "text", label: "Mensagem", required: true }] },
    ],
  } });
  second = await api("POST", "worker-credentials", { name: name + "-second", environment: "dev", grants: [{ queue: name }] });
  const other = payload => api("POST", "worker/extension", payload, second.token);
  await other({ op: "register", manifest: {
    name: "Other", id: "other", version: "2.0.0",
    actions: [{ id: "review", label: "Decidir", queue: name, type: "HUMAN", fields: [
      { key: "text", label: "Texto" }, { key: "reason", label: "Motivo", required: true },
    ] }],
  } });
  const button = label => page.getByRole("button", { name: label, exact: true });
  await page.goto(base);
  await page.getByLabel("Token de acesso").fill(admin);
  await button("Entrar").click();
  await page.getByRole("heading", { name: "Workflows", exact: true }).waitFor();
  await page.goto(base + "/#/settings/extensions");
  await page.getByRole("row").filter({ has: page.getByText(name, { exact: true }) }).getByText("Conectada").waitFor();
  await page.goto(base + "/#/workflows/new");
  await page.getByLabel("Nome do workflow", { exact: true }).fill(name);
  await button("Trocar tipo").click();
  const picker = page.locator(".node-picker");
  await picker.getByRole("combobox").fill("chat mensagem");
  await picker.getByRole("option", { name: /Chat · Enviar mensagem/ }).click();
  await page.getByLabel("Mensagem *", { exact: true }).fill("Olá");
  await button("Trocar tipo").click();
  await button("Integrações").click();
  await picker.getByRole("option", { name: /Chat · Solicitar aprovação/ }).click();
  await page.getByLabel("Solicitação *", { exact: true }).fill("Liberar deploy?");
  await page.getByLabel("ID do workspace").fill("T1");
  await page.getByLabel("IDs dos aprovadores").fill("U1, U2");
  await page.getByLabel("Política de aprovação").selectOption("majority");
  await button("Aplicar alterações").click();
  assert.equal(await page.getByLabel("Solicitação *", { exact: true }).inputValue(), "Liberar deploy?");
  await button("Adicionar canal").click();
  await button("Remover canal").click();
  await button("Adicionar canal").click();
  await page.getByLabel("Canal adicional").selectOption(second.id + "/review");
  await page.getByLabel("Motivo *", { exact: true }).fill("Testar");
  await page.getByLabel("ID do workspace").last().fill("T1");
  await page.getByLabel("IDs dos aprovadores").last().fill("U1");
  await button("Aplicar alterações").click();
  assert.equal(await page.getByLabel("Motivo *", { exact: true }).inputValue(), "Testar");
  for (const width of [1280, 390]) {
    await page.setViewportSize({ width, height: 880 });
    if (width === 390) await page.locator("[data-builder-pane=step]").click();
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  }
  const published = page.waitForResponse(r => r.request().method() === "PUT" && r.url().includes("/workflows/" + name));
  await button("Publicar versão").click();
  const saved = await (await published).json();
  assert.equal(saved.steps[0].extension.policy, "majority");
  const groups = saved.steps[0].extension.channels;
  assert.deepEqual(groups.map(ch => ch.approvers), [["U1", "U2"], ["U1"]]);
  assert.equal(groups[1].credential, second.id);
  const run = await api("POST", "workflows/" + name + "/1/start", {});
  for (const [i, send] of [exchange, other].entries()) {
    const recipient = "U1";
    const claim = await send({ op: "claim" });
    assert.equal(claim.participants, 3);
    assert.equal(claim.input.text, "Liberar deploy?");
    const result = await send({ op: "vote", decision: "approved", workspace: "T1", recipient, task: claim.task, receipt: claim.receipt });
    assert.equal(result.outcome, i === 0 ? "pending" : "approved");
    if (i === 0) {
      await page.setViewportSize({ width: 1280, height: 880 });
      await page.goto(base + "/#/runs/" + run.id + "/" + claim.task);
      await page.getByText("chat/T1/U1 · Aprovou", { exact: true }).waitFor();
      await page.getByText("other/T1/U1 · Aguardando voto", { exact: true }).waitFor();
    }
  }
  assert.equal((await api("GET", "runs/" + run.id)).status, "COMPLETED");
  assert.deepEqual(errors, []);
} finally {
  try { await finishCoverage(); } finally { await browser.close(); }
  if (second) await api("POST", "worker-credentials/" + second.id + "/revoke");
  if (credential) await api("POST", "worker-credentials/" + credential.id + "/revoke");
}
