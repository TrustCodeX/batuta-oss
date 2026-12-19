import { startCoverage, finishCoverage } from "./browser-coverage.mjs";
import assert from "node:assert/strict";
import { createRequire } from "node:module";

const { chromium } = createRequire(import.meta.url)(process.env.PLAYWRIGHT_MODULE || "playwright");
const base = process.env.BATUTA_URL || "http://127.0.0.1:14925";
const token = process.env.BATUTA_ADMIN_TOKEN;
assert(token);
const name = "visual-smoke-" + Date.now();
const browser = await chromium.launch({
  headless: true, ...(process.env.PLAYWRIGHT_CHANNEL ? { channel: process.env.PLAYWRIGHT_CHANNEL } : {}),
});
const page = await browser.newPage({ viewport: { width: 1440, height: 960 } });
await startCoverage(page, import.meta.url);
page.setDefaultTimeout(12000);
const errors = [];
page.on("pageerror", error => errors.push(error.message));

async function api(path, method = "GET", body, status = 200) {
  const response = await fetch(base + path, {
    method, headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const value = await response.text();
  assert.equal(response.status, status, value);
  return value ? JSON.parse(value) : null;
}

const workflow = "/api/workflows/" + name + "/1";
const flow = page.locator("batuta-flow");
const node = id => flow.getByRole("button", { name: "Editar etapa " + id, exact: true });
const field = name => page.getByLabel(name, { exact: true });
const button = name => page.getByRole("button", { name, exact: true });
const fields = name => page.getByRole("group", { name, exact: true });
const step = page.locator("#builder-step");
const viewport = flow.locator(".flow-scroll");

const picker = page.locator(".node-picker");
const search = picker.getByRole("combobox");
async function choose(label) {
  await picker.getByRole("option").filter({ hasText: label }).click();
  await picker.waitFor({ state: "hidden" });
}

// dragTo sends an extra dragover before releasing. Move straight into the field
// and release on the first event there, as happens with a fast mouse gesture.
async function dropOnEntry(source, target) {
  await target.scrollIntoViewIfNeeded();
  const center = async locator => {
    const box = await locator.boundingBox();
    return { x: box.x + box.width / 2, y: box.y + box.height / 2 };
  };
  const from = await center(source);
  const to = await center(target);
  const session = await page.context().newCDPSession(page);
  const mouse = (type, point, buttons) => session.send("Input.dispatchMouseEvent", {
    type, ...point, button: "left", buttons, clickCount: type === "mouseMoved" ? 0 : 1,
  });
  try {
    await mouse("mouseMoved", from, 0);
    await mouse("mousePressed", from, 1);
    await mouse("mouseMoved", { ...from, x: from.x + 15 }, 1);
    await mouse("mouseMoved", to, 1);
    await mouse("mouseReleased", to, 0);
  } finally {
    await session.detach();
  }
}

async function panBackground() {
  const position = () => viewport.evaluate(element => [element.scrollLeft, element.scrollTop]);
  const before = await position();
  const graph = flow.locator(".graph");
  const layout = () => graph.locator("[data-ref]").evaluateAll(nodes => nodes.map(node => node.getAttribute("style")));
  const layoutBefore = await layout();
  const point = await viewport.evaluate(element => {
    const rect = element.getBoundingClientRect();
    for (let y = element.clientHeight - 100; y > 10; y -= 32) {
      for (let x = element.clientWidth - 100; x > 10; x -= 32) {
        const target = document.elementFromPoint(rect.left + x, rect.top + y);
        if (element.contains(target) && !target.closest("[data-ref]")) return [rect.left + x, rect.top + y];
      }
    }
    throw new Error("Sem fundo livre para arrastar");
  });
  await page.mouse.move(...point);
  await page.mouse.down();
  await page.mouse.move(point[0] + 60, point[1] + 40, { steps: 6 });
  await page.mouse.up();
  assert.deepEqual(await position(), [before[0] - 60, before[1] - 40]);
  assert.deepEqual(await layout(), layoutBefore);
}

try {
  await page.goto(base + "/#/projects");
  await field("Token de acesso").fill(token);
  await button("Entrar").click();
  await button("+ Novo projeto").click();
  await field("ID do projeto").fill(name);
  await field("Nome do projeto").fill("Operações " + name);
  await button("Salvar projeto").click();
  await page.getByRole("link", { name: "Operações " + name, exact: true }).click();
  await page.getByRole("link", { name: "+ Novo workflow" }).click();
  assert.equal(await field("Projeto").inputValue(), name);
  await field("Nome do workflow").fill(name);
  await viewport.scrollIntoViewIfNeeded();
  await panBackground();
  await flow.getByRole("button", { name: "Redefinir zoom" }).click();
  await button("Expandir diagrama").click();
  await panBackground();
  await button("Fechar modo expandido").click();
  await flow.getByRole("button", { name: "Redefinir zoom" }).click();
  await page.getByText("Entradas do workflow", { exact: true }).click();
  await button("+ Entrada").click();
  await field("Nome do parâmetro").fill("choice");
  await field("Obrigatório").check();

  await flow.getByRole("button", { name: "Adicionar após iniciar", exact: true }).click();
  await choose("Escolher um caminho");
  await field("ID da etapa").fill("decidir");
  await button("+ Caso").click();
  await field("Valor do caso").fill("aprovado");
  await button("Aplicar alterações").click();
  const outputs = flow.getByRole("list", { name: "Saídas de decidir" });
  await outputs.getByRole("button", { name: "Adicionar etapa no ramo aprovado de decidir" }).click();
  await choose("Definir dados");
  await field("ID da etapa").fill("saida-aprovada");
  const input = fields("Entrada da etapa");
  await input.getByRole("button", { name: "+ Parâmetro", exact: true }).click();
  await input.getByLabel("Chave", { exact: true }).fill("resultado");
  await input.getByLabel("Valor", { exact: true }).fill("sim");
  await input.getByRole("button", { name: "+ Parâmetro", exact: true }).click();
  const nested = input.locator(":scope > [data-parameter-rows] > [data-parameter]").last();
  await nested.getByLabel("Chave", { exact: true }).fill("detalhe");
  await nested.getByLabel("Tipo do valor").selectOption("object");
  await nested.getByRole("button", { name: "+ Parâmetro", exact: true }).click();
  const detail = nested.locator("[data-parameter]").last();
  await detail.getByLabel("Chave", { exact: true }).fill("codigo");
  await detail.getByLabel("Tipo do valor").selectOption("number");
  const numberValue = detail.getByLabel("Valor", { exact: true });
  await numberValue.fill("");
  const inputSection = step.locator('[data-node-section="input"]');
  await inputSection.locator("summary").press("Space");
  assert.equal(await inputSection.getAttribute("open"), null);
  await button("Aplicar alterações").click();
  await page.getByText("Confira os campos da etapa atual.", { exact: true }).waitFor();
  assert.notEqual(await inputSection.getAttribute("open"), null);
  assert.equal(await numberValue.evaluate(input => input === document.activeElement), true);
  await numberValue.fill("7");
  const advanced = step.locator('[data-node-section="advanced"]');
  await advanced.locator("summary").click();
  await button("Aplicar alterações").click();
  assert.notEqual(await advanced.getAttribute("open"), null);
  await node("decidir").click();
  await button("+ Caso").click();
  await field("Valor do caso").last().fill("sem-etapa");
  await button("Aplicar alterações").click();
  await outputs.getByRole("button", { name: "Adicionar etapa no ramo Padrão de decidir" }).click();
  await choose("Definir dados");
  await field("ID da etapa").fill("saida-padrao");
  await node("decidir").click();
  await flow.getByRole("button", { name: "Inserir entre iniciar e decidir", exact: true }).click();
  await choose("Pedir aprovação");
  await field("ID da etapa").fill("revisar");
  await node("decidir").click();
  assert.equal(await step.getByLabel("revisar", { exact: true }).isChecked(), true);
  assert.deepEqual(await outputs.locator("[data-flow-port]").evaluateAll(ports => ports.map(port => port.dataset.flowPort)), ["0", "1", "-1"]);
  const edges = JSON.parse(await flow.getAttribute("data-edges")).filter(edge => edge.from === "decidir");
  assert.deepEqual(edges.map(({ to, port }) => [to, port]), [["saida-aprovada", 0], ["saida-padrao", -1]]);
  await outputs.getByRole("button", { name: "Adicionar etapa no ramo sem-etapa de decidir" }).waitFor();
  await flow.locator('[data-ref="saida-aprovada"]').scrollIntoViewIfNeeded();
  await flow.getByRole("button", { name: "Inserir entre decidir e saida-aprovada", exact: true }).click();
  await choose("Definir dados");
  await field("ID da etapa").fill("verificar-aprovacao");
  await button("Aplicar alterações").click();

  await page.getByText("Configuração do workflow", { exact: true }).click();
  await page.getByText("Saída e variáveis", { exact: true }).click();
  const output = fields("Saída da execução");
  await output.getByRole("button", { name: "+ Parâmetro", exact: true }).click();
  await output.getByLabel("Chave", { exact: true }).fill("caso");
  await output.getByLabel("Tipo do valor").selectOption("reference");
  await output.getByLabel("Caminho da referência").fill("decidir.output.selectedCase");
  const grip = flow.getByRole("button", { name: "Mover etapa iniciar", exact: true });
  const embedded = await viewport.boundingBox();
  await button("Expandir diagrama").click();
  const expanded = page.getByRole("dialog", { name: "Diagrama do workflow" });
  await expanded.waitFor();
  const larger = await viewport.boundingBox();
  assert(larger.width > embedded.width && larger.height > embedded.height);
  await grip.scrollIntoViewIfNeeded();
  const gripBox = await grip.boundingBox();
  assert(gripBox);
  const dragX = gripBox.x + gripBox.width / 2;
  const dragY = gripBox.y + gripBox.height / 2;
  await page.mouse.move(dragX, dragY);
  await page.mouse.down();
  await page.mouse.move(dragX + 38, dragY + 64, { steps: 8 });
  await page.mouse.up();
  await flow.locator(".graph[data-manual]").waitFor();
  const nodePosition = async (root, ref) => root.locator('[data-ref="' + ref + '"]').evaluate(element => ({
    x: parseInt(element.style.getPropertyValue("--node-x"), 10),
    y: parseInt(element.style.getPropertyValue("--node-y"), 10),
  }));
  const dragged = await nodePosition(flow, "iniciar");
  assert(dragged.x >= 72 && dragged.y >= 70, JSON.stringify(dragged));
  await grip.press("Shift+ArrowDown");
  const savedPosition = await nodePosition(flow, "iniciar");
  assert.deepEqual(savedPosition, { x: dragged.x, y: dragged.y + 40 });
  await page.keyboard.press("Escape");
  await expanded.waitFor({ state: "hidden" });
  assert.deepEqual(await nodePosition(flow, "iniciar"), savedPosition);
  await button("Expandir diagrama").click();
  await node("iniciar").click();
  await expanded.waitFor({ state: "hidden" });
  assert.equal(await field("ID da etapa").inputValue(), "iniciar");
  await button("Validar").click();
  await page.getByText("Definição válida.", { exact: true }).waitFor();
  await button("Publicar versão").click();
  await page.getByRole("heading", { name, exact: true }).waitFor();

  const definition = await api(workflow);
  assert.deepEqual(definition.layout.iniciar, savedPosition);
  assert.deepEqual(await nodePosition(flow, "iniciar"), savedPosition);
  assert.equal(await flow.getByRole("button", { name: "Mover etapa iniciar" }).count(), 0);
  assert.equal(definition.inputSchema.schema.properties.choice.type, "string");
  assert.deepEqual(definition.inputSchema.schema.required, ["choice"]);
  assert.deepEqual(definition.steps.find(s => s.id === "decidir").after, ["revisar"]);
  assert.deepEqual(definition.steps.find(s => s.id === "revisar").after, ["iniciar"]);
  assert.deepEqual(definition.steps.find(s => s.id === "saida-aprovada").input, { resultado: "sim", detalhe: { codigo: 7 } });
  assert.deepEqual(definition.steps.find(s => s.id === "saida-aprovada").require, [{ path: "decidir.output.branch", equals: 0 }]);
  assert.deepEqual(definition.steps.find(s => s.id === "saida-aprovada").after, ["verificar-aprovacao"]);
  assert.deepEqual(definition.steps.find(s => s.id === "verificar-aprovacao").require, [{ path: "decidir.output.branch", equals: 0 }]);
  assert.deepEqual(definition.steps.find(s => s.id === "saida-padrao").require, [{ path: "decidir.output.branch", equals: -1 }]);
  assert.deepEqual(definition.output, { caso: "${decidir.output.selectedCase}" });
  assert.deepEqual((await api("/api/projects")).find(p => p.id === name).workflows, [name]);
  await page.getByRole("link", { name: "Operações " + name, exact: true }).click();
  await page.getByRole("link", { name, exact: true }).waitFor();

  for (const choice of ["aprovado", "reprovado"]) {
    const run = await api(workflow + "/start", "POST", { input: { choice } }, 201);
    await page.goto(base + "/#/runs/" + run.id);
    await flow.locator('[data-ref="revisar"][data-status="WAITING"]').waitFor();
    assert.equal(await flow.locator("[data-edit-node], [data-insert-join], [data-move-node]").count(), 0);
    assert.deepEqual(await nodePosition(flow, "iniciar"), savedPosition);
    const inspector = page.getByRole("region", { name: "Detalhes da etapa" });
    const pending = flow.getByRole("button", { name: "Ver etapa decidir", exact: true });
    await pending.scrollIntoViewIfNeeded();
    const pageTop = await page.evaluate(() => scrollY);
    await pending.click();
    await inspector.getByRole("heading", { name: "decidir", exact: true }).waitFor();
    assert.equal(await page.evaluate(() => scrollY), pageTop);
    assert.equal(await pending.getAttribute("aria-expanded"), "true");
    await inspector.getByText("A etapa ainda não iniciou.", { exact: false }).waitFor();
    await inspector.getByRole("button", { name: "Fechar detalhes" }).click();
    await button("Expandir diagrama").click();
    await expanded.waitFor();
    await flow.getByRole("button", { name: "Redefinir zoom" }).click();
    await panBackground();
    const waiting = await api("/api/runs/" + run.id);
    await flow.getByRole("link", { name: /^revisar\b/ }).click();
    await inspector.getByRole("heading", { name: "Entrada", exact: true }).waitFor();
    assert.equal(await expanded.isVisible(), true);
    await api("/api/tasks/" + waiting.tasks.revisar[0].id + "/resolve", "POST", { output: { conferido: true } });
    const winner = choice === "aprovado" ? "saida-aprovada" : "saida-padrao";
    const ignored = winner === "saida-padrao" ? "saida-aprovada" : "saida-padrao";
    await flow.locator('[data-ref="' + winner + '"][data-status="COMPLETED"]').waitFor();
    await flow.locator('[data-ref="' + ignored + '"][data-status="SKIPPED"]').waitFor();
    assert.equal(await expanded.isVisible(), true);
    await inspector.locator("pre").filter({ hasText: '"conferido": true' }).waitFor();
    await button("Fechar modo expandido").click();
    await expanded.waitFor({ state: "hidden" });
    const selected = choice === "aprovado" ? "0" : "-1";
    await outputs.locator('[data-flow-port="' + selected + '"][data-branch-state="selected"]').waitFor();
    assert.equal(await outputs.getByRole("button").count(), 0);
    assert.equal(await outputs.locator('[data-branch-state="unselected"]').count(), 2);
    const completed = await api("/api/runs/" + run.id);
    assert.equal(completed.output.caso, choice);
    await page.goto(base + "/#/runs/" + run.id + "/" + waiting.tasks.revisar[0].id);
    await inspector.locator("pre").filter({ hasText: '"conferido": true' }).waitFor();
  }

  await page.goto(base + "/#/workflows/edit/" + name + "/1");
  await flow.locator(".graph[data-manual]").waitFor();
  await button("Organizar automaticamente").click();
  assert.equal(await flow.locator(".graph[data-manual]").count(), 0);
  const invalidLayout = { ...definition, layout: { ausente: { x: 8, y: 8 } } };
  await api("/api/workflows/validate", "POST", invalidLayout, 400);

  const child = name + "-child";
  const operators = name + "-operators";
  await api("/api/workflows/" + child + "/1", "PUT", { steps: [{ id: "entregar", type: "NOOP" }] }, 201);
  await api("/api/workflows/" + operators + "/1", "PUT", {
    steps: [
      { id: "paralelo", type: "FORK_JOIN_DYNAMIC", fanout: {}, input: { forkTaskWorkflow: child, forkTaskInputs: [{}, {}] } },
      { id: "repetir", type: "DO_WHILE", input: { items: [1] }, loop: { body: [
        { id: "passo-a", type: "NOOP" }, { id: "passo-b", type: "NOOP", after: ["passo-a"] },
      ] } },
      { id: "juntar", type: "JOIN", after: ["paralelo", "repetir"] },
      { id: "manual", type: "HUMAN", after: ["juntar"] },
      { id: "alternativa", type: "EXCLUSIVE_JOIN", afterAny: ["juntar", "manual"] },
      { id: "filha", type: "SUB_WORKFLOW", workflow: child, after: ["alternativa"] },
      { id: "aguardar", type: "WAIT", seconds: 2, after: ["filha"] },
      { id: "encerrar", type: "TERMINATE", after: ["manual", "aguardar"] },
    ],
  }, 201);
  await page.goto(base + "/#/workflows/" + operators + "/1");
  const typed = id => flow.locator('[data-ref="' + id + '"]');
  const inputs = (label, ref) => flow.getByRole("list", { name: label + " de " + ref, exact: true });
  await inputs("Todas as entradas", "juntar").waitFor();
  assert.deepEqual(await inputs("Todas as entradas", "juntar").getByRole("listitem").allTextContents(), ["paralelo", "repetir"]);
  assert.deepEqual(await inputs("Entradas alternativas", "alternativa").getByRole("listitem").allTextContents(), ["juntar", "manual"]);
  await typed("paralelo").getByText("Ramos definidos na execução").waitFor();
  await typed("repetir").getByText(/Corpo do loop/).click();
  await typed("repetir").getByText("NOOP · Após passo-a").waitFor();
  await typed("aguardar").getByText(/WAIT · 2 s/).waitFor();
  await typed("manual").getByText(/Aprovação manual/).waitFor();
  await typed("encerrar").getByText(/Encerra a execução/).waitFor();
  const operatorRun = await api("/api/workflows/" + operators + "/1/start", "POST", { input: {} }, 201);
  await page.goto(base + "/#/runs/" + operatorRun.id);
  await typed("paralelo").getByText("2 ramos gerados", { exact: true }).click();
  assert.equal(await typed("paralelo").getByRole("link", { name: "branch-0", exact: true }).count(), 1);
  await typed("repetir").getByText(/Iteração 1/).waitFor();
  const childRun = typed("filha").getByRole("link", { name: "Abrir execução filha", exact: true });
  await childRun.waitFor();
  const waiting = await api("/api/runs/" + operatorRun.id);
  await api("/api/tasks/" + waiting.tasks.manual[0].id + "/resolve", "POST", { output: {} });
  await flow.locator('[data-ref="encerrar"][data-status="COMPLETED"]').waitFor();
  assert.equal(await typed("paralelo").locator("details[open]").count(), 1);

  await api("/api/workflows/" + name + "/project", "PUT", { project: name + "-missing" }, 404);
  await api("/api/workflows/" + name + "/project", "PUT", { project: "" }, 204);
  assert.deepEqual((await api("/api/projects")).find(p => p.id === name).workflows, []);

  await api("/api/webhooks/" + name + "-checkout", "PUT", { event: "pagamento.confirmado", enabled: true });
  await api("/api/webhooks/" + name + "-segundo", "PUT", { event: "pagamento.confirmado", enabled: true });
  await api("/api/webhooks/" + name + "-cancelado", "PUT", { event: "pagamento.cancelado", enabled: false });
  await page.goto(base + "/#/workflows/new");
  await field("Nome do workflow").fill(name + "-event");
  await button("Escolher primeira etapa").click();
  await search.fill("webhook");
  await choose("Aguardar evento");
  const event = page.getByRole("combobox", { name: "Evento aguardado" });
  await event.click();
  const suggestion = page.getByRole("option", { name: /pagamento.confirmado/ });
  await suggestion.waitFor();
  assert.equal(await suggestion.count(), 1);
  assert.equal(await page.getByRole("option", { name: /pagamento.cancelado/ }).count(), 0);
  await event.fill("checkout");
  await event.press("ArrowDown");
  await event.press("Enter");
  assert.equal(await event.inputValue(), "pagamento.confirmado");
  await event.fill("evento.de.outro.sistema");
  await button("Aplicar alterações").click();
  assert.equal(await event.inputValue(), "evento.de.outro.sistema");
  await event.fill("confirmado");
  await suggestion.click();
  assert.equal(await event.inputValue(), "pagamento.confirmado");
  await button("Publicar versão").click();
  await page.getByRole("heading", { name: name + "-event", exact: true }).waitFor();
  assert.equal((await api("/api/workflows/" + name + "-event/1")).steps[0].event, "pagamento.confirmado");

// Canceling the choice must leave the expanded diagram, draft and focus intact.
  await page.goto(base + "/#/workflows/new");
  await field("Nome do workflow").fill(name + "-catalogo");
  await button("Expandir diagrama").click();
  const afterStart = button("Adicionar após iniciar");
  await afterStart.click();
  await search.waitFor();
  assert(await search.evaluate(el => document.activeElement === el));
  assert.equal(await picker.locator('[role=option]:not([data-node-key*="/"])').count(), 27);
  await search.fill("aprovacao");
  await picker.getByRole("option", { name: /Pedir aprovação/ }).waitFor();
  await search.press("Escape");
  assert(await expanded.isVisible());
  assert(await afterStart.evaluate(el => document.activeElement === el));
  assert.equal(await flow.locator("[data-ref]").count(), 1);
  await button("Fechar modo expandido").click();
  await afterStart.click();
  await button("Esperas").click();
  await search.fill("sem-resultado");
  assert.equal(await picker.getByRole("option").count(), 0);
  await button("Limpar filtros").click();
  await search.fill("WAIT");
  await search.press("ArrowDown");
  assert.equal(await picker.locator('[aria-selected="true"]').getAttribute("data-node-key"), "WAIT_SIGNAL");
  await search.press("ArrowUp");
  await search.press("Enter");
  assert.equal(await field("Duração").inputValue(), "30");
  await field("Duração").fill("2");
  await step.getByRole("combobox", { name: "Unidade de tempo" }).selectOption({ label: "Minutos" });
  await button("Adicionar após aguardar-um-tempo").click();
  await search.fill("http");
  await search.press("Enter");
  await button("Trocar tipo").click();
  await choose("Aguardar um tempo");
  assert.equal(await field("ID da etapa").inputValue(), "aguardar-um-tempo-2");
  await field("ID da etapa").fill("enviar");
  await button("Trocar tipo").click();
  await choose("Chamar uma API");
  assert.equal(await field("ID da etapa").inputValue(), "enviar");
  await step.getByRole("combobox", { name: "Método" }).selectOption("POST");
  await field("URL da requisição").fill("https://example.org/orders");
  await button("Aplicar alterações").click();
  await button("Trocar tipo").click();
  await search.fill("JSON_JQ_TRANSFORM");
  await picker.getByRole("option", { name: /Transformar JSON/ }).waitFor();
  await button("Fechar seletor").click();
  assert.equal(await field("URL da requisição").inputValue(), "https://example.org/orders");
  await button("Publicar versão").click();
  await page.getByRole("heading", { name: name + "-catalogo", exact: true }).waitFor();
  const catalogSteps = (await api("/api/workflows/" + name + "-catalogo/1")).steps;
  assert.deepEqual(catalogSteps.map(step => step.type), ["SET", "WAIT", "HTTP"]);
  assert.equal(catalogSteps[1].seconds, 120);
  assert.deepEqual(catalogSteps[2].after, [catalogSteps[1].id]);
  assert.deepEqual(catalogSteps[2].input, { http_request: { method: "POST", uri: "https://example.org/orders" } });

  // Editing a URL must not overwrite nested request data or unrelated inputs.
  const httpName = name + "-http";
  const httpPath = "/api/workflows/" + httpName;
  const request = { method: "POST", uri: "https://example.org/orders",
    headers: { "X-Origin": "store" }, body: { order: "${workflow.input.order}", items: [1, 2] } };
  await api(httpPath + "/1", "PUT", { steps: [
    { id: "salvar", type: "HTTP", input: { http_request: request, extra: "preservar" } },
  ] }, 201);
  await page.goto(base + "/#/workflows/edit/" + httpName + "/1");
  const uri = "https://example.org/sales";
  await field("URL da requisição").fill(uri);
  await button("Publicar versão").click();
  await page.waitForURL("**/#/workflows/" + httpName + "/2");
  assert.deepEqual((await api(httpPath + "/2")).steps[0].input, { http_request: { ...request, uri }, extra: "preservar" });

// Map a typed input through two steps, rename its source, then run the saved workflow.
  const mapName = name + "-dados";
  await page.goto(base + "/#/workflows/new");
  await field("Nome do workflow").fill(mapName);
  await page.getByText("Entradas do workflow", { exact: true }).click();
  await button("+ Entrada").click();
  await field("Nome do parâmetro").fill("total");
  await page.locator("[data-input-type]").selectOption("number");
  const mapDialog = page.getByRole("dialog", { name: "Mapear dados" });
  const mapInput = step.locator('[data-parameters="input"]');
  const openMap = async collection => {
    await collection.locator(":scope > [data-map-data]").click();
    await mapDialog.waitFor();
    assert(await mapDialog.evaluate(el => el.scrollWidth <= el.clientWidth));
  };
  const selectField = async (heading, key) => {
    const group = mapDialog.locator("details").filter({ has: page.getByText(heading, { exact: true }) });
    if (await group.getAttribute("open") === null) await group.locator("summary").click();
    await group.getByText(key, { exact: true }).click();
  };
  await openMap(mapInput);
  await selectField("Entradas do workflow", "total");
  await button("Adicionar após iniciar").click();
  await choose("Definir dados");
  await field("ID da etapa").fill("resumo");
  await openMap(mapInput);
  assert.equal(await mapDialog.getByText("Saída de resumo").count(), 0);
  await mapDialog.getByLabel("Buscar dados").fill("iniciar total");
  await selectField("Saída de iniciar", "total");
  const link = mapInput.getByText("iniciar › Saída › total", { exact: true });
  assert.ok(await link.isVisible());
  assert.ok(await mapInput.getByLabel("Caminho da referência").isHidden());
  await link.click();
  assert.equal(await mapInput.getByLabel("Caminho da referência").inputValue(), "iniciar.output.total");
  await link.click();
  await mapInput.getByLabel("Chave", { exact: true }).fill("valor");
  await mapInput.getByRole("button", { name: "Vincular dado" }).click();
  await mapDialog.getByRole("button", { name: "Voltar" }).click();
  await node("iniciar").click();
  await field("ID da etapa").fill("origem");
  await button("Aplicar alterações").click();
  await page.getByText("Configuração do workflow", { exact: true }).click();
  await page.getByText("Saída e variáveis", { exact: true }).click();
  await openMap(fields("Saída da execução"));
  await selectField("Saída de resumo", "valor");
  await button("Publicar versão").click();
  await page.waitForURL("**/#/workflows/" + mapName + "/1");
  const mapped = await api("/api/workflows/" + mapName + "/1");
  assert.equal(mapped.steps[1].input.valor, "${origem.output.total}");
  const mappedRun = await api("/api/workflows/" + mapName + "/1/start", "POST", { input: { total: 42 } }, 201);
  assert.equal(mappedRun.status, "COMPLETED");
  assert.equal(mappedRun.output.valor, 42);

  // Execute only the selected node, then drag live fields into a downstream node.
  const singleName = name + "-single";
  await page.goto(base + "/#/workflows/new");
  await field("Nome do workflow").fill(singleName);
  await button("Testar etapa").click();
  const available = page.getByRole("region", { name: "Dados disponíveis" });
  const results = page.getByRole("region", { name: "Resultado do teste" });
  const inputGroup = step.locator('[data-parameters="input"]');
  const testJSON = available.getByRole("textbox", { name: "Entrada de teste (JSON)" });
  await available.getByText("Editar JSON", { exact: true }).click();
  await testJSON.fill('{"pedido":{"itens":[{"valor":42,"ativo":false}]}}');
  await button("Aplicar dados").click();
  await button("Mapear pedido de Entradas do workflow").click();
  const executeNode = async () => {
    await button("Executar etapa").click();
    await results.getByText("Concluída", { exact: true }).waitFor();
  };
  await executeNode();
  assert.match(await results.innerText(), /42/);
  await button("+ Próxima etapa").click();
  await choose("Definir dados");
  await field("ID da etapa").fill("resumo");
  const sourceField = key => available.getByRole("button", { name: "Mapear pedido.itens[0]." + key + " de iniciar", exact: true });
  await sourceField("valor").dragTo(inputGroup);
  const keys = inputGroup.getByLabel("Chave", { exact: true });
  await keys.fill("total");
  await inputGroup.getByRole("button", { name: "+ Parâmetro" }).click();
  await keys.last().fill("ativo");
  const targetValue = inputGroup.getByLabel("Valor", { exact: true });
  await dropOnEntry(sourceField("ativo"), targetValue);
  assert.equal(await keys.count(), 2);
  assert.equal(await inputGroup.locator("[data-value-type]").last().inputValue(), "reference");
  await executeNode();
  const readResult = async () => JSON.parse(await results.locator("pre").last().textContent());
  assert.deepEqual(await readResult(), { total: 42, ativo: false });
  await button("Abrir iniciar").click();
  await available.getByText("Editar JSON", { exact: true }).click();
  await testJSON.fill('{"pedido":{"itens":[{"valor":0,"ativo":true}]}}');
  await executeNode();
  await button("Abrir resumo").click();
  await results.getByText("Sem resultado", { exact: true }).waitFor();
  for (const width of [280, 360]) {
    await page.setViewportSize({ width, height: 780 });
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
    assert((await button("Trocar tipo").boundingBox()).height < 60);
  }
  await executeNode();
  assert.deepEqual(await readResult(), { total: 0, ativo: true });
  await page.setViewportSize({ width: 1440, height: 960 });
  await button("Voltar ao diagrama").click();
  await button("Publicar versão").click();
  await page.waitForURL("**/#/workflows/" + singleName + "/1");
  const single = await api("/api/workflows/" + singleName + "/1");
  assert.equal(single.steps.length, 2);
  assert.deepEqual(single.steps[1].input, { total: "${iniciar.output.pedido.itens[0].valor}", ativo: "${iniciar.output.pedido.itens[0].ativo}" });
  assert(!JSON.stringify(single).includes('"valor":42'));

  const replayed = await api("/api/workflows/" + singleName + "/1/start", "POST", {
    input: { pedido: { itens: [{ valor: 37, ativo: true }] } },
  }, 201);
  assert.equal(replayed.status, "COMPLETED");
  assert.deepEqual(replayed.tasks.resumo[0].input, { total: 37, ativo: true });

  // A human task should only exist after explicit confirmation.
  await page.goto(base + "/#/workflows/new");
  await button("Escolher primeira etapa").click();
  await choose("Pedir aprovação");
  await field("ID da etapa").fill("revisar");
  await button("Testar etapa").click();
  await available.getByText("+ Novo campo").click();
  await available.getByLabel("Nome do campo").fill("limite");
  await available.getByLabel("Tipo do campo").selectOption("number");
  await button("Adicionar campo").click();
  await available.getByLabel("limite", { exact: true }).fill("85");
  await button("Aplicar dados").click();
  await button("Mapear limite de Entradas do workflow").click();
  await button("Executar etapa").click();
  const dispatch = results.getByRole("button", { name: "Executar ação real" });
  const confirmation = page.getByRole("dialog", { name: "Executar esta ação de verdade?" });
  await dispatch.click();
  await confirmation.waitFor();
  assert.equal(await confirmation.locator(":focus").innerText(), "Voltar");
  await confirmation.getByRole("button", { name: "Voltar" }).click();
  await results.getByText("Usar saída de exemplo").click();
  await results.getByRole("textbox", { name: "Saída de exemplo (JSON)" }).fill('{"conferido":false}');
  await button("Usar exemplo").click();
  await results.getByText("Exemplo", { exact: true }).waitFor();
  assert.deepEqual(await readResult(), { conferido: false });
  assert.equal(await results.getByRole("link").count(), 0);
  await button("Executar etapa").click();
  await dispatch.click();
  await confirmation.getByRole("button", { name: "Executar ação real" }).click();
  const testRunLink = results.getByRole("link", { name: /Abrir execução de teste/ });
  const testRun = await api("/api" + (await testRunLink.getAttribute("href")).slice(1));
  assert.deepEqual(Object.keys(testRun.tasks), ["revisar"]);
  assert.equal(testRun.tasks.revisar[0].input.limite, 85);
  await api("/api/tasks/" + testRun.tasks.revisar[0].id + "/resolve", "POST", { output: { conferido: true } });
  await results.getByText("Concluída", { exact: true }).waitFor();
  assert.equal((await readResult()).conferido, true);
  await button("+ Próxima etapa").click();
  await choose("Definir dados");
  await button("Mapear conferido de revisar").click();
  await executeNode();
  assert.deepEqual(await readResult(), { conferido: true });

  const loopName = name + "-loop";
  const loopPath = "/api/workflows/" + loopName;
  const originalBody = [
    { id: "preparar", type: "NOOP" },
    { id: "avaliacao", type: "AGENT", queue: "avaliar", after: ["preparar"], retries: 2 },
    { id: "revisao", type: "HUMAN", after: ["avaliacao"], input: { voto: "${avaliacao.decision.outcome}" } },
    { id: "interno", type: "DO_WHILE", after: ["revisao"], loop: { condition: "false", body: [{ id: "preparar", type: "NOOP" }] } },
    ...Array.from({ length: 35 }, (_, i) => ({ id: "passo-" + i, type: "NOOP" })),
  ];
  await api(loopPath + "/1", "PUT", { steps: [
    { id: "avaliacao", type: "NOOP" },
    { id: "ciclo", type: "DO_WHILE", after: ["avaliacao"], input: { items: [1, 2] },
      loop: { maxIterations: 7, body: originalBody } },
    { id: "final", type: "NOOP", after: ["ciclo"], input: { externo: "${avaliacao.output}" } },
  ] }, 201);
  await page.goto(base + "/#/workflows/edit/" + loopName + "/1");
  await flow.getByText("Corpo do loop · 39 etapas", { exact: true }).click();
  await flow.getByRole("button", { name: "Editar avaliacao no loop ciclo", exact: true }).click();
  assert.equal(await field("ID da etapa").inputValue(), "avaliacao");
  await step.getByRole("heading", { name: "Consultar agente de IA" }).waitFor();
  await field("ID da etapa").fill("avaliar");
  await field("Fila do agente").fill("nova-fila");
  await node("interno").click();
  await button("Editar corpo do loop").click();
  await page.getByText("Corpo do loop · ciclo / interno", { exact: true }).waitFor();
  await field("ID da etapa").fill("preparar-interno");
  await button("Voltar ao fluxo anterior").click();
  assert.equal(await field("ID da etapa").inputValue(), "interno");
  await button("Voltar ao fluxo anterior").click();
  assert.equal(await field("Limite de iterações").inputValue(), "7");
  await field("Limite de iterações").fill("12");
  await field("Condição para repetir").fill("true");
  await button("Editar corpo do loop").click();
  await button("+ Adicionar").click();
  await choose("Definir dados");
  await field("ID da etapa").fill("nova-etapa");
  await button("Validar").click();
  await page.getByText("Definição válida.", { exact: true }).waitFor();
  await button("Publicar versão").click();
  await page.waitForURL("**/#/workflows/" + loopName + "/2");
  const original = await api(loopPath + "/1");
  const updated = await api(loopPath + "/2");
  const [outside, loop, final] = updated.steps;
  const [initial, agent, human, nestedLoop] = loop.loop.body;
  assert.equal(original.steps[1].loop.body[1].queue, "avaliar");
  assert.equal(outside.id, "avaliacao");
  assert.deepEqual(final.input, { externo: "${avaliacao.output}" });
  assert.deepEqual(loop.input, { items: [1, 2] });
  assert.equal(loop.loop.maxIterations, 12);
  assert.equal(loop.loop.condition, "true");
  assert.equal(loop.loop.body.length, 40);
  assert.equal(initial.id, "preparar");
  assert.deepEqual([agent.id, agent.queue, agent.retries, agent.after], ["avaliar", "nova-fila", 2, ["preparar"]]);
  assert.deepEqual([human.after, human.input], [["avaliar"], { voto: "${avaliar.decision.outcome}" }]);
  assert.equal(nestedLoop.loop.condition, "false");
  assert.equal(nestedLoop.loop.body[0].id, "preparar-interno");
  assert.equal(loop.loop.body.at(-1).id, "nova-etapa");

  const large = "/api/workflows/" + name + "-large/1";
  await api(large, "PUT", { steps: Array.from({ length: 200 }, (_, index) => ({
    id: "etapa-" + String(index + 1).padStart(4, "0"), type: "SET", input: { item: index + 1 },
  })) }, 201);
  const largeRun = await api(large + "/start", "POST", { input: {} }, 201);
  await page.goto(base + "/#/runs/" + largeRun.id);
  await button("Próxima").click();
  await page.getByText("26–50 de 200", { exact: true }).waitFor();
  assert.equal(await page.locator("[data-timing-id]").count(), 25);
  const lookup = page.getByRole("searchbox", { name: "Buscar etapa ou tentativa" });
  await lookup.fill("etapa-0200");
  await page.getByRole("link", { name: "Abrir tentativa 1 de etapa-0200" }).click();
  const inspector = page.getByRole("region", { name: "Detalhes da etapa" });
  await inspector.getByRole("heading", { name: "etapa-0200" }).waitFor();
  await inspector.locator("pre").filter({ hasText: '"item": 200' }).first().waitFor();
  assert.equal(await page.locator("[data-timing-id]").count(), 1);
  assert.equal(await page.locator("[data-run-history] li").count(), 0);
  await page.setViewportSize({ width: 390, height: 844 });
  assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  assert((await inspector.boundingBox()).width < 390);
  await inspector.getByRole("button", { name: "Fechar detalhes" }).click();
  await inspector.waitFor({ state: "hidden" });

  assert.deepEqual(errors, []);
  console.log("OK: editor, painel de tentativa ao vivo, paginação de 200 etapas e layout móvel");
} finally {
  try { await finishCoverage(); } finally { await browser.close(); }
}
