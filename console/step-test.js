// Test data is scoped to a single builder instance, never to the saved definition.
const endpoint = "/api/workflows/test-step";
const terminal = new Set(["COMPLETED", "FAILED", "CANCELED", "TIMED_OUT", "SKIPPED"]);
const pretty = value => JSON.stringify(value, null, 2);
const parents = step => [...(step.after || []), ...(step.afterAny || [])];

function ancestors(steps, step) {
  const byID = new Map(steps.map(item => [item.id, item]));
  const seen = new Set([step.id]);
  const result = [];
  const queue = parents(step);
  for (const id of queue) {
    if (seen.has(id) || !byID.has(id)) continue;
    seen.add(id);
    result.push(id);
    queue.push(...parents(byID.get(id)));
  }
  return result;
}

function readObject(text) {
  let value;
  try { value = JSON.parse(text); } catch { /* Report a single, actionable error. */ }
  if (!value || Array.isArray(value) || typeof value !== "object") {
    throw new Error('Informe um objeto JSON, como {"total":42}.');
  }
  return value;
}

function defaultValue(field) {
  return field.default ?? ({ number: 0, integer: 0, boolean: false, object: {}, array: [], string: "", null: null })[field.type];
}

export function stepTester(workspace, editor, ui, hooks) {
  const { api, escape, confirmation, replayHeaders, announce } = ui;
  const { context, schema, parameters, applyMapping, clearError, fail, storeStep, renderStructure, showPane } = hooks;
  const grid = workspace.querySelector(".builder-grid");
  const bar = document.createElement("div");
  bar.className = "test-bar";
  bar.innerHTML = '<button class="button" type="button" data-return>Voltar ao diagrama</button>' +
    '<strong></strong><button class="button primary" type="button" data-execute>Executar etapa</button>';
  grid.before(bar);
  const left = document.createElement("section");
  const right = document.createElement("section");
  left.className = "panel test-panel test-sources";
  right.className = "panel test-panel test-results";
  left.setAttribute("aria-label", "Dados disponíveis");
  right.setAttribute("aria-label", "Resultado do teste");
  grid.prepend(left);
  grid.append(right);
  const active = () => workspace.classList.contains("testing");
  const run = bar.querySelector("[data-execute]");
  let cache = new WeakMap();
  const samples = steps => {
    if (!cache.has(steps)) cache.set(steps, new Map());
    return cache.get(steps);
  };
  let input = {}, loop = { iteration: 1, loopIndex: 0, loopItem: {} };
  let pending, poll, dragging, highlighted;
  let choices = [];
  const raw = data => '<details class="test-json"><summary>Ver JSON</summary><pre>' + escape(pretty(data)) + '</pre></details>';

  // Do not put values into DataTransfer, HTML attributes or the clipboard.
  function tree(value, path, origin, draggable) {
    let remaining = 150;
    function rows(object, prefix, level) {
      let html = "";
      for (const [key, item] of Object.entries(object)) {
        if (--remaining < 0) break;
        const array = Array.isArray(object);
        const valid = prefix && key && key.trim() === key && !/[.{}\[\]\r\n]/.test(key);
        const ref = valid ? prefix + (array ? "[" + key + "]" : "." + key) : "";
        const group = item !== null && typeof item === "object";
        const label = array ? "[" + key + "]" : key;
        const kind = Array.isArray(item) ? "Lista" : group ? "Objeto" :
          item === null ? "Nulo" : ({ string: "Texto", number: "Número", boolean: "Booleano" })[typeof item];
        const display = group ? kind + " · " + Object.keys(item).length : JSON.stringify(item);
        const content = group ? "Mapear" : '<strong>' + escape(label) + '</strong><small>' + kind + '</small>' +
          '<span>' + escape(display) + '</span>';
        const link = draggable && ref;
        const index = link ? choices.push({ ref, key: array ? "item" : key }) - 1 : -1;
        const field = link ? '<button type="button" draggable="true" class="test-field' + (group ? ' test-group' : '') + '" data-choice-index="' + index +
          '" aria-label="Mapear ' + escape(ref.slice(path.length).replace(/^\./, "")) + ' de ' + escape(origin) +
          '" title="Arraste para um parâmetro ou clique para adicionar">' + content + '</button>' :
          '<div class="test-field">' + content + '</div>';
        if (group && Object.keys(item).length && level < 12) {
          html += '<details class="test-branch"' + (level < 3 && key !== "headers" && (!array || key === "0") ? ' open' : '') +
            '><summary>' + escape(label) + ' <small>' + display + '</small>' + (link ? field : "") +
            '</summary>' + rows(item, ref, level + 1) + '</details>';
        } else if (group) {
          html += '<div class="test-branch">' + escape(label) + ' <small>' + display + '</small>' + (link ? field : "") + '</div>';
        } else html += field;
      }
      return html;
    }
    const html = rows(value || {}, path, 0);
    return (html || '<p class="dim">Nenhum campo.</p>') +
      (remaining < 0 ? '<small>Veja os demais campos em JSON.</small>' : '') + raw(value);
  }

  function dataEditor() {
    const fields = Object.entries(schema()?.properties || {});
    const known = new Set(fields.map(([key]) => key));
    for (const [key, value] of Object.entries(input)) {
      if (!known.has(key)) fields.push([key, { type: typeof value }]);
    }
    for (const [key, field] of fields) {
      if (!Object.hasOwn(input, key)) input = { ...input, [key]: defaultValue(field) };
    }
    const controls = fields.map(([key, field]) => {
      if (!["string", "number", "integer", "boolean"].includes(field.type)) return "";
      const attr = ' data-sample="' + escape(key) + '" data-type="' + field.type + '"';
      return '<label>' + escape(key) + (field.type === "boolean" ?
        '<select' + attr + '><option value="false">Falso</option><option value="true"' + (input[key] ? ' selected' : '') + '>Verdadeiro</option></select>' :
        '<input' + attr + (field.type === "string" ? '' : ' type="number" required step="' + (field.type === "integer" ? "1" : "any") + '"') +
          ' value="' + escape(String(input[key] ?? "")) + '">') + '</label>';
    }).join("");
    return '<details class="test-inputs"' + (parents(context().step).length ? '' : ' open') +
      '><summary>Entradas do workflow</summary><div class="stack">' + controls +
      '<details class="test-new"><summary>+ Novo campo</summary><div class="stack">' +
      '<label>Nome do campo<input data-new-name placeholder="Ex. quantidade"></label>' +
      '<label>Tipo do campo<select data-new-type><option value="string">Texto</option><option value="number">Número</option>' +
      '<option value="boolean">Booleano</option></select></label>' +
      '<button class="button" type="button" data-new-field>Adicionar campo</button></div></details>' +
      '<details><summary>Editar JSON</summary>' +
      '<label>Entrada de teste (JSON)<textarea data-test-json rows="4">' + escape(pretty(input)) + '</textarea></label></details>' +
      (context().nested ? '<label>Repetição (JSON)<textarea data-loop rows="4">' + escape(pretty(loop)) + '</textarea></label>' : '') +
      '<button type="button" class="button" data-apply-input>Aplicar dados</button></div><div data-input-tree></div></details>';
  }

  function readInputs() {
    const invalid = left.querySelector("[data-sample]:invalid");
    if (invalid) {
      left.querySelector(".test-inputs").open = true;
      invalid.reportValidity();
      throw new Error("Confira o valor numérico da entrada de teste.");
    }
    const value = readObject(left.querySelector("[data-test-json]").value);
    const iteration = left.querySelector("[data-loop]");
    const updatedLoop = iteration ? readObject(iteration.value) : loop;
    if (pretty(value) !== pretty(input) || pretty(updatedLoop) !== pretty(loop)) {
      input = value;
      loop = updatedLoop;
      cache = new WeakMap();
    }
  }

  function drawLeft() {
    const { step, steps } = context();
    choices = [];
    const selection = new FormData(editor.querySelector("form"));
    const previous = ancestors(steps, { id: step.id, after: selection.getAll("after"), afterAny: selection.getAll("afterAny") });
    left.innerHTML = '<header><h2>Dados disponíveis</h2><small>Arraste um campo para a etapa ou clique para adicionar.</small></header>' +
      previous.map((id, i) => {
        const result = samples(steps).get(id);
        if (!result || result.status !== "COMPLETED") {
          return '<button type="button" class="test-jump" data-edit-node="' + escape(id) + '">Testar ' + escape(id) + '</button>';
        }
        const base = ["workflow", "tasks", "loop", "event"].includes(id) ? "tasks." + id : id;
        return '<details class="test-source"' + (i < 3 ? ' open' : '') + '><summary>Saída de ' + escape(id) +
          (result.example ? ' · exemplo' : '') + '</summary>' + tree(result.output, base + ".output", id, true) +
          '<button type="button" class="test-jump" data-edit-node="' + escape(id) + '">Abrir ' + escape(id) + '</button></details>';
      }).join("") + dataEditor();
    if (Object.keys(input).length) {
      left.querySelector("[data-input-tree]").innerHTML = tree(input, "workflow.input", "Entradas do workflow", true);
    }
  }

  function drawResult() {
    const { step, steps } = context();
    const data = samples(steps).get(step.id);
    const waiting = data?.runId && !terminal.has(data.status);
    run.disabled = !!waiting || !!pending;
    const next = steps.filter(item => parents(item).includes(step.id));
    const links = next.map(item => '<button type="button" data-edit-node="' + escape(item.id) +
      '" class="button">Abrir ' + escape(item.id) + '</button>').join("") +
      '<button type="button" class="button" data-insert-join="all" data-insert-from="' + escape(step.id) + '">+ Próxima etapa</button>';
    const scopedCredential = data?.body?.step.credentialRef;
    const status = data?.example ? "Exemplo" : waiting ? "Em andamento" : ({
      COMPLETED: step.type === "WAIT" ? "Tempo simulado" : "Concluída", FAILED: "Falhou", SKIPPED: "Ignorada",
      CONFIRM: scopedCredential ? "Aguardando exemplo" : "Aguardando confirmação", CANCELED: "Cancelada", TIMED_OUT: "Tempo esgotado",
    })[data?.status];
    const caption = pending ? "Executando…" : status || "Sem resultado";
    const tone = data?.error ? "error" : data?.status === "COMPLETED" ? "success" : "neutral";
    let content = '<header><h2>Resultado do teste</h2><span class="test-status ' + tone + '" role="status">' + caption + '</span></header>';
    if (data) {
      if (data.runId) content += '<a target="_blank" rel="noopener" href="#/runs/' + encodeURIComponent(data.runId) + '">Abrir execução de teste ↗</a>';
      content += '<h3>Entrada resolvida</h3>' + tree(data.input, "", "", false);
      if (data.error) content += '<p role="alert" class="form-error">' + escape(data.error) + '</p>';
      if (data.status === "CONFIRM") {
        content += scopedCredential ?
          '<p>A credencial HTTP é exclusiva do workflow original. Use uma saída de exemplo neste teste isolado.</p>' :
          '<p>Confira a entrada. A ação real pode alterar dados ou acionar outros serviços.</p>' +
          '<button type="button" class="button primary" data-dispatch>Executar ação real</button>';
        content += '<details' + (scopedCredential ? ' open' : '') + '><summary>Usar saída de exemplo</summary><label>Saída de exemplo (JSON)<textarea rows="5" data-example>{}</textarea></label>' +
          '<button type="button" class="button" data-use-example>Usar exemplo</button></details>';
      } else if (data.status === "COMPLETED" || Object.keys(data.output || {}).length) {
        content += '<h3>Saída da etapa</h3>' + tree(data.output, "", "", false);
      } else if (waiting) {
        content += '<small>O teste real continua no motor mesmo se você sair desta tela.</small>' +
          '<button class="button" type="button" data-check>Atualizar resultado</button>';
      }
    } else if (!pending) {
      content += '<p class="dim">Execute esta etapa para conferir os valores de entrada e saída. As outras etapas do diagrama ficam paradas.</p>';
    }
    right.innerHTML = content + '<footer><h3>Próxima etapa</h3><small>Abra a próxima etapa para arrastar os campos da saída.</small><div class="row">' + links + '</div></footer>';
  }

  function refresh() {
    clearTimeout(poll);
    if (!active()) return;
    const { step, steps } = context();
    bar.querySelector("strong").textContent = "Teste · " + step.id;
    drawLeft();
    drawResult();
    editor.querySelector('[data-node-section="input"]').open = true;
    const data = samples(steps).get(step.id);
    if (data?.runId && !terminal.has(data.status)) watch(data, steps, step.id);
  }

  function invalidate(steps, id) {
    const saved = samples(steps);
    if (!saved.size) return;
    const children = new Map();
    for (const item of steps) {
      for (const parent of parents(item)) {
        if (!children.has(parent)) children.set(parent, []);
        children.get(parent).push(item.id);
      }
    }
    const dirty = new Set([id]);
    for (const ref of dirty) {
      saved.delete(ref);
      for (const child of children.get(ref) || []) dirty.add(child);
    }
    if (active() && context().steps === steps) drawResult();
  }

  function watch(data, steps, id) {
    clearTimeout(poll);
    poll = setTimeout(async () => {
      const current = () => workspace.isConnected && active() && context().steps === steps &&
        context().step.id === id && samples(steps).get(id) === data;
      if (!current()) return;
      try {
        const result = await api("/api/runs/" + encodeURIComponent(data.runId));
        if (!current()) return;
        if (!terminal.has(result.status)) return watch(data, steps, id);
        const task = result.tasks[id]?.at(-1);
        Object.assign(data, { status: result.status, outcome: task?.decision?.outcome, output: task?.output || {}, error: task?.error || result.reasonForIncompletion });
        drawResult();
      } catch (error) { if (current()) fail(error); }
    }, 900);
  }

  async function execute(example) {
    clearError();
    readInputs();
    storeStep();
    const { step, steps, nested } = context();
    const saved = samples(steps);
    const ids = new Set(ancestors(steps, step));
    const sources = [...saved].flatMap(([id, data]) =>
      ids.has(id) && ["COMPLETED", "SKIPPED"].includes(data.status) ?
        [{ id, type: data.type, status: data.status, outcome: data.outcome, input: data.input, output: data.output }] : []);
    const body = { ...parameters(), step, input, sources, example, loop: nested ? loop : undefined };
    invalidate(steps, step.id);
    pending = true;
    bar.querySelector("[data-return]").disabled = true;
    refresh();
    grid.inert = true;
    try {
      const data = await api(endpoint, "POST", body);
      saved.set(step.id, { ...data, type: step.type, body: data.status === "CONFIRM" ? body : undefined });
    } finally {
      pending = false;
      bar.querySelector("[data-return]").disabled = false;
      grid.inert = false;
      refresh();
      if (active() && saved.has(step.id)) {
        right.scrollTop = 0;
        if (getComputedStyle(right).position === "static") right.scrollIntoView({ block: "start" });
      }
    }
  }

  function dispatch() {
    const { step, steps } = context();
    const data = samples(steps).get(step.id);
    if (!data?.body) return;
    const headers = data.headers ||= replayHeaders();
    const request = data.input?.http_request;
    const detail = request ? [request.method, request.uri].filter(Boolean).join(" ") :
      data.queue || step.workflow || step.event || step.type;
    confirmation({
      title: "Executar esta ação de verdade?", target: step.id, detail, danger: true,
      description: "O motor registrará uma execução de teste. A ação pode enviar mensagens, alterar dados ou iniciar fluxos associados. Sair do editor não interrompe o teste.",
      confirm: "Executar ação real", dismiss: "Voltar",
    }, async () => {
      const { runId, input } = await api(endpoint, "POST", { ...data.body, dispatch: true }, { headers });
      Object.assign(data, { runId, input, body: undefined, status: "RUNNING" });
    }, refresh);
  }

  function map(index, link) {
    const field = choices[index];
    if (!field) return;
    const input = editor.querySelector('[data-node-section="input"]');
    input.open = true;
    applyMapping(link || input.querySelector('[data-parameters="input"] > .map-add'), field.ref, field.key);
    announce("Campo vinculado. O valor será lido a cada execução.");
  }

  function dropTarget(element) {
    const row = element.closest(".mapping-field, .param-value, [data-parameter], [data-collection]");
    const link = row?.querySelector(":scope > .map-link, :scope > .param-value > .map-link");
    if (link && link.getClientRects().length) return link;
    const list = element.closest("[data-collection]");
    return list?.closest('[data-parameters="input"], [data-parameters="http-options"]') ?
      list.querySelector(":scope > .map-add") : null;
  }

  function highlight(link) {
    highlighted?.classList.remove("test-drop");
    highlighted = link?.closest(".mapping-field, .param-value, [data-collection]");
    highlighted?.classList.add("test-drop");
  }
  left.addEventListener("dragstart", event => {
    const field = event.target.closest("[data-choice-index]");
    if (!field) return;
    dragging = field.dataset.choiceIndex;
    event.dataTransfer.effectAllowed = "copy";
    event.dataTransfer.setData("application/x-batuta-field", dragging);
    workspace.classList.add("mapping-drag");
  });
  left.addEventListener("dragend", () => {
    dragging = undefined;
    highlight(null);
    workspace.classList.remove("mapping-drag");
  });
  // A quick release can follow dragenter without a dragover on the final element.
  function acceptField(event) {
    if (dragging === undefined) return;
    const link = dropTarget(event.target);
    highlight(link);
    if (link) {
      event.preventDefault();
      event.dataTransfer.dropEffect = "copy";
    }
  }
  editor.addEventListener("dragenter", acceptField);
  editor.addEventListener("dragover", acceptField);
  editor.addEventListener("dragleave", event => {
    if (!editor.contains(event.relatedTarget)) highlight(null);
  });
  editor.addEventListener("drop", event => {
    if (dragging === undefined) return;
    event.preventDefault();
    const link = dropTarget(event.target);
    if (link) map(dragging, link);
  });

  function open() {
    schema();
    workspace.classList.add("testing");
    refresh();
    bar.scrollIntoView({ block: "nearest" });
    run.focus({ preventScroll: true });
  }

  function close() {
    clearTimeout(poll);
    workspace.classList.remove("testing");
    left.replaceChildren();
    right.replaceChildren();
    choices = [];
    renderStructure(true);
  }

  editor.addEventListener("input", ({ target }) => {
    if (!target.matches("[data-dependency-search]")) invalidate(context().steps, context().step.id);
  });
  workspace.addEventListener("change", ({ target }) => {
    if (!active() || !target.matches('[name="after"], [name="afterAny"], [data-dependency-choice], [data-branch-select]')) return;
    try {
      readInputs();
      drawLeft();
    } catch (error) { fail(error); }
  });
  editor.addEventListener("click", event => {
    if (event.target.closest("[data-parameter-add], [data-parameter-remove], [data-remove-condition], [data-add-condition]")) {
      invalidate(context().steps, context().step.id);
    }
  });
  workspace.querySelector("#builder-meta").addEventListener("input", () => { cache = new WeakMap(); });

  left.addEventListener("input", event => {
    const control = event.target;
    if (control.closest(".test-new")) return;
    if (control.hasAttribute("data-test-json")) {
      for (const field of left.querySelectorAll("[data-sample]")) field.closest("label").remove();
    }
    if (control.hasAttribute("data-sample")) {
      const { sample: name, type } = control.dataset;
      const value = type === "boolean" ? control.value === "true" :
        type === "string" ? control.value : control.valueAsNumber;
      const area = left.querySelector("[data-test-json]");
      try { area.value = pretty({ ...readObject(area.value), [name]: value }); }
      catch (error) { fail(error); }
    }
    // Discard stale links as soon as the example changes.
    cache = new WeakMap();
    left.querySelectorAll(".test-source, [data-input-tree]").forEach(item => item.hidden = true);
    drawResult();
  });

  workspace.addEventListener("click", event => {
    if (!active()) return;
    const control = event.target.closest("button");
    if (!control) return;
    try {
      if (control.hasAttribute("data-return")) {
        try { readInputs(); } catch { /* Leaving discards invalid example data. */ }
        storeStep();
        clearError();
        close();
        showPane("diagram");
        const trigger = editor.querySelector('[data-action="test-step"]');
        if (trigger.getClientRects().length) trigger.focus();
        else workspace.querySelector('[data-builder-pane="diagram"]').focus();
      } else if (control.hasAttribute("data-new-field")) {
        readInputs();
        const key = left.querySelector("[data-new-name]").value.trim();
        if (!key || /[.{}\[\]]/.test(key) || Object.hasOwn(input, key)) {
          throw new Error("Use um nome único sem pontos, chaves ou colchetes.");
        }
        const type = left.querySelector("[data-new-type]").value;
        input = { ...input, [key]: defaultValue({ type }) };
        cache = new WeakMap();
        clearError();
        refresh();
        left.querySelector(".test-inputs").open = true;
        [...left.querySelectorAll("[data-sample]")].find(el => el.dataset.sample === key)?.focus();
      } else if (control.hasAttribute("data-execute")) execute().catch(fail);
      else if (control.hasAttribute("data-apply-input")) {
        readInputs();
        clearError();
        refresh();
      } else if (control.hasAttribute("data-choice-index")) map(control.dataset.choiceIndex);
      else if (control.hasAttribute("data-dispatch")) dispatch();
      else if (control.hasAttribute("data-check")) refresh();
      else if (control.hasAttribute("data-use-example")) execute(readObject(right.querySelector("[data-example]").value)).catch(fail);
      else if (control.matches("[data-edit-node], [data-insert-join], [data-action], [data-edit-loop]")) readInputs();
    } catch (error) {
      event.stopPropagation();
      fail(error);
    }
  });

  return { open, close, active, refresh, invalidate, samples };
}
