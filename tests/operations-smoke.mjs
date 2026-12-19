import { startCoverage, finishCoverage } from "./browser-coverage.mjs";
import assert from "node:assert/strict";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const token = process.env.BATUTA_ADMIN_TOKEN;
assert(token);
const browser = await chromium.launch({
  headless: true, ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}),
});
const page = await browser.newPage({ viewport: { width: 1440, height: 960 } });
await startCoverage(page, import.meta.url);
const failures = [];
page.on("pageerror", error => failures.push(error.message));
const name = "config-smoke-" + Date.now();
const hook = name + "-hook";

try {
  await page.goto(base);
  await page.getByLabel("Token de acesso").fill(token);
  await page.getByRole("button", { name: "Entrar" }).click();
  await page.getByRole("link", { name: "+ Novo workflow" }).click();
  await page.getByRole("heading", { name: "Criar workflow" }).waitFor();
  await page.getByLabel("Nome do workflow").fill(name);
  await page.getByLabel("ID da etapa").fill("preparar");
  await page.getByRole("button", { name: "+ Adicionar" }).click();
  await page.getByRole("option", { name: /Enviar tarefa para uma fila/ }).click();
  await page.getByLabel("ID da etapa").fill("reservar");
  await page.getByLabel("Fila", { exact: true }).fill(name);
  await page.getByText("Dependências", { exact: true }).click();
  await page.getByRole("group", { name: "Executar após", exact: true }).getByLabel("preparar", { exact: true }).check();
  await page.getByRole("button", { name: "Aplicar alterações" }).click();
  await page.getByText("Após preparar", { exact: true }).waitFor();
  await page.getByRole("button", { name: "Validar", exact: true }).click();
  await page.getByText("Definição válida.", { exact: true }).waitFor();
  await page.getByRole("button", { name: "Publicar versão" }).click();
  await page.getByRole("heading", { name, exact: true }).waitFor();
  await page.getByText("Mais ações", { exact: true }).click();
  await page.getByRole("link", { name: "Editar no construtor" }).click();
  await page.getByLabel("Descrição", { exact: true }).fill("Revisão operacional");
  assert.equal(await page.getByLabel("Versão", { exact: true }).inputValue(), "2");
  await page.getByRole("button", { name: "Publicar versão" }).click();
  await page.getByText("Mais ações", { exact: true }).click();
  await page.getByRole("button", { name: "Comparar versões" }).click();
  await page.getByRole("button", { name: "Comparar", exact: true }).click();
  const comparison = page.getByRole("dialog", { name: "Diferenças entre versões" });
  await comparison.waitFor();
  await comparison.getByText("description", { exact: true }).click();
  await comparison.getByText("Revisão operacional", { exact: false }).waitFor();
  await comparison.getByRole("button", { name: "Fechar", exact: true }).click();
  await page.getByText("Mais ações", { exact: true }).click();
  await page.getByRole("button", { name: "Simular", exact: true }).click();
  await page.getByLabel("Resultados simulados por ID de etapa").fill('{"reservar":[{"output":{"ok":true}}]}');
  await page.getByRole("button", { name: "Executar simulação" }).click();
  await page.getByRole("heading", { name: "Resultado da simulação · Concluída" }).waitFor();
  await page.getByRole("button", { name: "Fechar", exact: true }).click();

  await page.getByRole("link", { name: "Configuração" }).click();
  await page.getByRole("button", { name: "+ Novo agendamento" }).click();
  if (process.env.BATUTA_SMOKE_SCHEDULE_PREVIEW === "true") {
    await page.getByRole("button", { name: "Prévia dos disparos", exact: true }).click();
    const preview = page.getByRole("status").filter({ hasText: "Próximos disparos em America/Sao_Paulo" });
    await preview.waitFor();
    assert.equal(await preview.getByRole("listitem").count(), 5);
    await page.getByText("Janela e regras adicionais", { exact: true }).click();
    await page.getByLabel("Início da janela (RFC 3339)").fill("2099-01-01T09:00:00-03:00");
    await page.getByLabel("Fim da janela (RFC 3339)").fill("2099-01-01T08:00:00-03:00");
    await page.getByRole("button", { name: "Prévia dos disparos", exact: true }).click();
    await page.getByRole("status").filter({ hasText: "janela do agendamento é inválida" }).waitFor();
    await page.getByLabel("Início da janela (RFC 3339)").fill("");
    await page.getByLabel("Fim da janela (RFC 3339)").fill("");
  }
  await page.getByLabel("Nome", { exact: true }).fill(name);
  await page.getByLabel("Workflow", { exact: true }).fill(name);
  await page.getByLabel("Versão (0 usa produção").fill("2");
  await page.getByRole("button", { name: "Salvar agendamento" }).click();
  const scheduleRow = page.getByRole("row").filter({ hasText: name });
  await scheduleRow.getByRole("button", { name: "Executar", exact: true }).click();
  await page.getByRole("button", { name: "Iniciar execução", exact: true }).click();
  await page.getByRole("heading", { name: "Tentativas e logs" }).waitFor();

  await page.getByRole("link", { name: "Eventos" }).click();
  await page.getByRole("button", { name: "+ Novo webhook" }).click();
  const webhook = page.getByRole("dialog", { name: "Novo webhook" });
  await webhook.getByLabel("Nome do webhook").fill(hook);
  await webhook.getByLabel("Nome do evento").fill(name);
  await webhook.getByRole("button", { name: "Salvar webhook" }).click();
  const credentials = page.getByRole("dialog", { name: "Credencial do webhook" });
  await credentials.waitFor();
  const url = await credentials.getByLabel("URL do webhook").inputValue();
  const secret = credentials.getByLabel("Token do webhook");
  const hookToken = await secret.inputValue();
  assert.equal(await secret.getAttribute("type"), "password");
  assert.match(await credentials.locator("pre").innerText(), /Authorization: Bearer \$BATUTA_WEBHOOK_TOKEN/);
  assert(!((await credentials.locator("pre").innerText()).includes(hookToken)));
  await credentials.getByRole("button", { name: "Mostrar token", exact: true }).click();
  assert.equal(await secret.getAttribute("type"), "text");
  const headers = { Authorization: "Bearer " + hookToken, "Content-Type": "application/json", "Idempotency-Key": name };
  const first = await fetch(url, { method: "POST", headers, body: '{"status":"ok"}' });
  assert.equal(first.status, 202);
  const duplicate = await fetch(url, { method: "POST", headers, body: '{"status":"ok"}' });
  assert.equal(duplicate.status, 200);
  assert.deepEqual(await first.json(), await duplicate.json());
  await page.getByRole("button", { name: "Fechar", exact: true }).click();
  await page.getByRole("row").filter({ hasText: hook }).getByRole("button", { name: "Como chamar", exact: true }).click();
  const help = page.getByRole("dialog", { name: "Como chamar o webhook" });
  await help.waitFor();
  assert.equal(await help.getByLabel("URL do webhook").inputValue(), url);
  assert.equal(await help.getByLabel("Token do webhook").count(), 0);
  assert.match(await help.locator("pre").innerText(), /X-Correlation-ID: pedido-B42/);
  await help.getByRole("heading", { name: "Como ligar ao workflow" }).waitFor();
  await help.getByRole("button", { name: "Fechar", exact: true }).click();

  await page.getByRole("link", { name: "Configuração" }).click();
  await page.getByRole("link", { name: "Credenciais de workers" }).click();
  await page.getByRole("button", { name: "+ Nova credencial" }).click();
  await page.getByLabel("Nome da credencial").fill(name);
  await page.getByLabel("Fila", { exact: true }).fill(name);
  await page.getByRole("button", { name: "Gerar token" }).click();
  const issuedWorker = page.getByRole("dialog", { name: "Token de worker" });
  assert.match(await issuedWorker.getByLabel("Token de worker").inputValue(), /^btw_/);
  await issuedWorker.getByRole("button", { name: "Fechar" }).click();
  const credentialRow = page.getByRole("row").filter({ hasText: name });
  await credentialRow.getByRole("button", { name: "Revogar" }).click();
  await page.getByRole("button", { name: "Revogar credencial" }).click();
  await credentialRow.getByRole("cell", { name: "Revogada" }).waitFor();

  await page.getByRole("link", { name: "Auditoria", exact: true }).click();
  await page.getByRole("searchbox", { name: "Buscar na auditoria" }).fill(name);
  await page.getByRole("button", { name: "Buscar", exact: true }).click();
  await page.getByRole("row").filter({ hasText: name })
    .getByRole("cell", { name: "worker-credential.revoke", exact: true }).waitFor();

  await page.getByRole("link", { name: "API", exact: true }).click();
  await page.getByRole("searchbox", { name: "Buscar rota" }).fill("/api/runs/{id}/graph");
  await page.getByRole("cell", { name: "/api/runs/{id}/graph", exact: true }).waitFor();
  if (process.env.BATUTA_SMOKE_API_COMPAT === "true") {
    await page.getByLabel("Grupo de rotas").selectOption("conductor");
    await page.getByRole("searchbox", { name: "Buscar rota" }).fill("/api/tasks/poll/{queue}");
    await page.getByRole("cell", { name: "/api/tasks/poll/{queue}", exact: true }).waitFor();
    await page.getByLabel("Grupo de rotas").selectOption("native");
    assert.equal(await page.getByRole("cell", { name: "/api/tasks/poll/{queue}", exact: true }).count(), 0);
  }

  await page.getByRole("link", { name: "Schemas" }).click();
  await page.getByRole("button", { name: "+ Novo schema" }).click();
  await page.getByLabel("Documento e versão").fill(JSON.stringify({
    name, version: 1, type: "JSON", schema: { type: "object", required: ["id"] },
  }));
  await page.getByRole("button", { name: "Publicar", exact: true }).click();
  await page.getByRole("cell", { name, exact: true }).waitFor();
  const payload = JSON.stringify({ text: "x".repeat(2 << 20) });
  const auth = { Authorization: "Bearer " + token, "Content-Type": "application/json" };
  const upload = await fetch(base + "/api/payloads", { method: "POST", headers: auth, body: payload });
  assert.equal(upload.status, 201);
  const reference = await upload.json();
  const download = await fetch(base + "/api/payloads/" + reference.$payload, { headers: auth });
  assert.equal(download.status, 200);
  assert.equal(await download.text(), payload);
  const limited = name + "-limit";
  const workflow = "/api/workflows/" + limited + "/1";
  async function concurrencyRequest(path, method, body, status) {
    const response = await fetch(base + path, { method, headers: auth, body: JSON.stringify(body) });
    const value = await response.text();
    assert.equal(response.status, status, value);
    return value ? JSON.parse(value) : null;
  }
  await concurrencyRequest(workflow, "PUT", { steps: [{ id: "hold", type: "HUMAN" }] }, 201);
  await page.goto(base + "/#/workflows/" + limited + "/1");
  await page.getByRole("button", { name: "Alterar limite", exact: true }).click();
  await page.getByRole("spinbutton", { name: "Máximo de execuções simultâneas (0 para ilimitado)" }).fill("1");
  await page.getByRole("button", { name: "Salvar limite", exact: true }).click();
  await page.getByRole("dialog", { name: "Concorrência de execuções" }).waitFor({ state: "hidden" });
  assert.equal((await concurrencyRequest("/api/workflows/" + limited + "/concurrency", "GET", undefined, 200)).limit, 1);
  const originalRun = await concurrencyRequest(workflow + "/start", "POST", {}, 201);
  const waitingRun = await concurrencyRequest(workflow + "/start", "POST", {}, 201);
  assert.equal(waitingRun.status, "QUEUED");
  await page.goto(base + "/#/runs/" + waitingRun.id);
  await page.getByText("Aguardando uma vaga no limite de execuções simultâneas.").waitFor();
  await concurrencyRequest("/api/runs/" + originalRun.id + "/cancel", "POST", undefined, 200);
  await page.locator(".heading").getByText("Em execução", { exact: true }).waitFor();
  await concurrencyRequest("/api/runs/" + waitingRun.id + "/cancel", "POST", undefined, 200);
  await page.setViewportSize({ width: 390, height: 844 });
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  assert.deepEqual(failures, []);
  console.log("OK: editor visual, agendamento, webhook, credenciais, auditoria, API, schemas e fila de concorrência");
} finally {
  try { await finishCoverage(); } finally { await browser.close(); }
}
