import { startCoverage, finishCoverage } from "./browser-coverage.mjs";
import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";
import { createRequire } from "node:module";

const { chromium } = createRequire(import.meta.url)(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const token = process.env.BATUTA_ADMIN_TOKEN;
assert(token);
const name = "responsive-" + Date.now() + "-workflow-with-a-long-name-for-narrow-screens";
const project = "responsive-" + Date.now();
const definition = "/api/workflows/" + name + "/1";
const browser = await chromium.launch({
  channel: process.env.PLAYWRIGHT_CHANNEL || "chromium",
});
const page = await browser.newPage({ hasTouch: true, viewport: { width: 360, height: 800 } });
await startCoverage(page, import.meta.url);
page.setDefaultTimeout(10000);
const errors = [];
page.on("pageerror", error => errors.push(error.message));

async function write(path, method, body, status = 200) {
  const response = await fetch(base + path, {
    method, headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  const value = await response.text();
  assert.equal(response.status, status, value);
  return JSON.parse(value);
}

const button = name => page.getByRole("button", { name, exact: true });
const visible = selector => page.locator(selector).isVisible();
const bounds = selector => page.locator(selector).boundingBox();

async function checkWidth(label) {
  const size = await page.evaluate(() => [document.documentElement.scrollWidth, innerWidth]);
  assert(size[0] <= size[1], label + " overflows " + size.join(" > "));
}

async function open(route) {
  await page.goto(base + "/#/" + route);
  await page.locator("#content[aria-busy=false]").waitFor();
  await page.locator("#content h1").waitFor();
}

try {
  await write("/api/projects/" + project, "PUT", { name: "Projeto responsivo" });
  await write(definition + "?project=" + project, "PUT", {
    steps: [
      { id: "prepare", type: "SET" },
      { id: "review", type: "HUMAN", after: ["prepare"] },
      { id: "worker", type: "WORKER", queue: project },
    ],
  }, 201);
  const run = await write(definition + "/start", "POST", {}, 201);
  await write("/api/webhooks/" + project, "PUT", { event: project, enabled: true });

  await page.goto(base);
  await checkWidth("login");
  await page.getByLabel("Token de acesso").fill(token);
  await button("Entrar").click();
  await page.locator("#content[aria-busy=false]").waitFor();
  const menu = page.locator(".menu-toggle");
  await menu.click();
  await page.getByRole("link", { name: "Projetos", exact: true }).waitFor();
  await page.keyboard.press("Escape");
  assert.equal(await menu.getAttribute("aria-expanded"), "false");
  assert(await menu.evaluate(element => document.activeElement === element));
  await menu.click();
  await page.getByRole("link", { name: "Projetos", exact: true }).click();
  await page.getByRole("heading", { name: "Projetos", exact: true }).waitFor();
  assert.equal(await menu.getAttribute("aria-expanded"), "false");

  const routes = [
    "overview", "projects", "projects/" + project, "workflows", "workflows/new",
    "workflows/" + name + "/1", "workflows/edit/" + name + "/1",
    "runs", "runs/" + run.id, "runs/" + run.id + "/definition", "decisions",
    "workers", "workers/" + project, "workers/-failures", "workers/-failures/" + project, "events",
    "settings", ...["schedules", "tasks", "schemas", "credentials", "audit", "api"].map(id => "settings/" + id),
  ];
  for (const width of [280, 360, 430, 720, 900, 1440]) {
    await page.setViewportSize({ width, height: 820 });
    for (const route of routes) {
      await open(route);
      await checkWidth(route);
    }
    await open("workflows?q=" + name);
    const cell = page.getByRole("row").filter({ hasText: name }).first();
    await cell.getByRole("link", { name: "Sem classificação v1 · " + name }).waitFor();
    assert(await cell.evaluate(el => el.scrollWidth <= el.clientWidth + 1));
    assert.equal(await menu.isVisible(), width <= 920);
  }

  const shortName = "w-" + Date.now();
  await write("/api/workflows/" + shortName + "/1", "PUT", { steps: [{ id: "prepare", type: "NOOP" }] }, 201);
  for (const width of [280, 360, 720, 1440]) {
    await page.setViewportSize({ width, height: 820 });
    const positions = [];
    for (const workflow of [shortName, name]) {
      await open("workflows/" + workflow + "/1");
      const actions = page.getByRole("group", { name: "Ações do workflow" });
      const start = actions.getByRole("button", { name: "Iniciar execução" });
      const history = actions.getByRole("link", { name: "Ver execuções" });
      const more = actions.getByText("Mais ações", { exact: true });
      const exportJSON = actions.getByRole("button", { name: "Exportar JSON" });
      const bar = await actions.boundingBox();
      positions.push(await Promise.all([start, history, more].map(async control => {
        const box = await control.boundingBox();
        return [box.x - bar.x, box.y - bar.y];
      })));
      assert(!await exportJSON.isVisible());
      await more.press("Enter");
      await exportJSON.waitFor();
      await checkWidth("workflow actions open");
      await exportJSON.press("Escape");
      assert(!await exportJSON.isVisible());
      assert(await more.evaluate(element => document.activeElement === element));
    }
    assert.deepEqual(positions[0], positions[1], "workflow names must not rearrange the action controls");
  }

  await page.setViewportSize({ width: 360, height: 780 });
  await open("workflows/new");
  const workflowName = page.getByLabel("Nome do workflow");
  await button("Diagrama").click();
  await button("Validar").click();
  assert(await workflowName.isVisible());
  assert(!await workflowName.evaluate(element => element.validity.valid));
  await workflowName.fill("draft-on-phone");
  await button("Diagrama").click();
  assert(await visible(".builder-canvas"));
  assert(!await workflowName.isVisible());
  await page.getByRole("button", { name: /^Editar etapa / }).first().click();
  assert(await visible("#builder-step"));
  await page.getByLabel("ID da etapa").fill("prepared");
  await button("Workflow").click();
  assert.equal(await workflowName.inputValue(), "draft-on-phone");
  await button("Etapa").click();
  assert.equal(await page.getByLabel("ID da etapa").inputValue(), "prepared");

  await button("Trocar tipo").click();
  const picker = page.getByRole("dialog", { name: "Trocar tipo de etapa" });
  assert(await picker.evaluate(el => el.scrollWidth <= el.clientWidth && el.getBoundingClientRect().right <= innerWidth));
  await picker.getByRole("button", { name: "Esperas" }).click();
  await picker.getByRole("option", { name: /Aguardar um tempo/ }).click();
  assert.equal(await page.getByLabel("ID da etapa").inputValue(), "prepared");
  assert(await page.getByLabel("Duração", { exact: true }).isVisible());
  assert(await page.locator("#builder-step").evaluate(el => el.scrollWidth <= el.clientWidth));

  await open("events");
  await button("+ Novo webhook").click();
  const webhook = page.getByRole("dialog", { name: "Novo webhook" });
  await webhook.getByLabel("Nome do webhook").fill("responsive-webhook");
  const modalBox = await webhook.boundingBox();
  assert(modalBox.x >= 0 && modalBox.x + modalBox.width <= 360);
  await webhook.getByRole("button", { name: "Fechar", exact: true }).click();

  await open("runs/" + run.id);
  await page.locator('[data-inspect-node=review]').click();
  await page.locator(".run-inspector:not([hidden])").waitFor();
  assert.equal(await page.locator(".run-inspector").evaluate(node => getComputedStyle(node).position), "absolute");
  await checkWidth("run inspector");
  if (process.env.BATUTA_RESPONSIVE_SCREENSHOTS) {
    await page.screenshot({ path: process.env.BATUTA_RESPONSIVE_SCREENSHOTS + "/mobile.png" });
  }

  for (const width of [720, 1440]) {
    await page.setViewportSize({ width, height: 820 });
    await open("workflows/edit/" + name + "/1");
    assert(await visible(".builder-canvas"));
    assert(await visible("#builder-inspector"));
    assert(!await visible(".builder-views"));
  }

  await page.setViewportSize({ width: 820, height: 780 });
  const cdp = await page.context().newCDPSession(page);
  const setHinge = (orientation, offset) => cdp.send("Emulation.setDeviceMetricsOverride", {
    width: 820, height: 780, screenWidth: 820, screenHeight: 780, deviceScaleFactor: 1, mobile: true,
    displayFeature: { orientation, offset, maskLength: 32 }, devicePosture: { type: "folded" },
  });
  await setHinge("vertical", 394);
  await open("runs/" + run.id);
  assert(await page.evaluate(() => matchMedia("(horizontal-viewport-segments: 2)").matches));
  const sidebar = await bounds(".sidebar");
  assert(sidebar.x + sidebar.width <= 394);
  assert((await bounds(".shell main")).x >= 426);
  await button("Expandir diagrama").click();
  assert((await bounds(".flow-expanded-dialog")).x >= 426);
  await page.locator('[data-inspect-node=review]').click();
  await page.locator(".run-inspector:not([hidden])").waitFor();
  const inspector = await bounds(".run-inspector");
  assert(inspector.x + inspector.width <= 394);
  assert((await bounds(".flow-frame")).x >= 426);
  if (process.env.BATUTA_RESPONSIVE_SCREENSHOTS) {
    const screenshot = await cdp.send("Page.captureScreenshot", { format: "png" });
    await writeFile(process.env.BATUTA_RESPONSIVE_SCREENSHOTS + "/fold.png", Buffer.from(screenshot.data, "base64"));
  }
  await setHinge("horizontal", 360);
  await page.reload();
  await open("runs/" + run.id);
  assert(await page.evaluate(() => matchMedia("(vertical-viewport-segments: 2)").matches));
  assert((await bounds(".shell")).height <= 360);
  await button("Expandir diagrama").click();
  const dialog = await bounds(".flow-expanded-dialog");
  assert(dialog.y + dialog.height <= 360);
  assert.deepEqual(errors, []);
  console.log("Responsive smoke passed on " + routes.length + " routes across six widths and both hinge orientations");
} finally {
  try { await finishCoverage(); } finally { await browser.close(); }
}
