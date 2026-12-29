import assert from "node:assert/strict";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const { chromium } = require(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = "http://127.0.0.1:14939";
const provider = "http://127.0.0.1:14893";
const config = await (await fetch(base + "/api/auth/config")).json();
assert(config.oidcEnabled && config.oidcReady, "start the disposable OIDC Compose project first");
assert.equal(config.oidcProviderName, "Example Identity");
const browser = await chromium.launch({
  headless: true, ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}),
});

async function signIn(name, destination = "") {
  const context = await browser.newContext();
  const page = await context.newPage();
  await page.goto(base + destination);
  await page.getByRole("link", { name: "Entrar com Example Identity" }).click();
  await page.waitForURL(provider + "/realms/batuta-test/protocol/openid-connect/auth?**");
  const auth = new URL(page.url());
  assert.equal(auth.searchParams.get("code_challenge_method"), "S256");
  assert.equal(auth.searchParams.get("redirect_uri"), base + "/api/auth/callback");
  await page.locator("#username").fill(name);
  await page.locator("#password").fill("batuta-oidc-fixture-2026");
  await page.locator("#kc-login").click();
  return { context, page };
}

try {
  const admin = await signIn("operador");
  await admin.page.getByRole("heading", { name: "Workflows", exact: true }).waitFor();
  const session = await admin.page.request.get(base + "/api/session");
  assert.equal((await session.json()).role, "admin");
  await admin.page.locator(".catalog-more summary").click();
  await admin.page.getByRole("button", { name: "Usar exemplo" }).click();
  const noOrigin = await admin.page.request.post(base + "/api/workflows/oidc-cross-origin/1/start",
    { headers: { Origin: "https://cross-origin.example.test" }, data: {} });
  assert.equal(noOrigin.status(), 403);
  await admin.page.getByRole("button", { name: "Publicar versão" }).click();
  await admin.page.getByRole("heading", { name: "processar-pedido", exact: true }).waitFor();
  const defineHuman = await admin.page.request.put(base + "/api/workflows/oidc-human/1", {
    headers: { Origin: base }, data: { steps: [{ id: "decidir", type: "HUMAN" }] },
  });
  assert.equal(defineHuman.status(), 201);
  const startedHuman = await admin.page.request.post(base + "/api/workflows/oidc-human/1/start", {
    headers: { Origin: base }, data: {},
  });
  assert.equal(startedHuman.status(), 201);
  const human = await startedHuman.json();
  await admin.page.getByRole("link", { name: "Decisões", exact: true }).click();
  const adminPending = admin.page.getByRole("row").filter({ hasText: "oidc-human" });
  await adminPending.getByRole("button", { name: "Registrar decisão" }).waitFor();
  await admin.page.getByRole("button", { name: "Sair", exact: true }).click();
  await admin.page.getByRole("link", { name: "Entrar com Example Identity" }).waitFor();
  assert.equal((await admin.page.request.get(base + "/api/session")).status(), 401);
  await admin.context.close();

  const link = "/#/runs/" + human.id;
  const viewer = await signIn("consulta", link);
  await viewer.page.waitForURL(base + link);
  await viewer.page.locator('batuta-flow [data-ref="decidir"][data-status="WAITING"]').waitFor();
  await viewer.page.getByRole("link", { name: "Workflows", exact: true }).click();
  await viewer.page.getByRole("heading", { name: "Workflows", exact: true }).waitFor();
  assert.equal((await (await viewer.page.request.get(base + "/api/session")).json()).role, "viewer");
  assert.equal(await viewer.page.getByRole("link", { name: "+ Novo workflow" }).count(), 0);
  await viewer.page.getByRole("link", { name: "processar-pedido", exact: true }).click();
  await viewer.page.locator("batuta-flow").getByText("reservar", { exact: true }).waitFor();
  assert.equal(await viewer.page.getByRole("button", { name: "Iniciar execução" }).count(), 0);
  const blocked = await viewer.page.request.post(base + "/api/workflows/processar-pedido/1/start", { headers: { Origin: base }, data: {} });
  assert.equal(blocked.status(), 403);
  await viewer.page.getByRole("link", { name: "Decisões", exact: true }).click();
  const viewerPending = viewer.page.getByRole("row").filter({ hasText: "oidc-human" });
  await viewerPending.waitFor();
  assert.equal(await viewerPending.getByRole("button", { name: "Registrar decisão" }).count(), 0);
  const blockedDecision = await viewer.page.request.post(base + "/api/tasks/" + human.tasks.decidir[0].id + "/resolve", {
    headers: { Origin: base }, data: { output: { approved: true } },
  });
  assert.equal(blockedDecision.status(), 403);
  await viewer.context.close();

  const denied = await signIn("sem-acesso");
  await denied.page.getByRole("alert").filter({ hasText: "ainda não tem acesso" }).waitFor();
  await denied.context.close();
  console.log("OK: Keycloak 26.5.1, login administrativo, usuário de consulta, acesso negado e revogação");
} finally {
  await browser.close();
}
