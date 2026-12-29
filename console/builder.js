import { stepTester } from "./step-test.js";
import { switchCaseIndex } from "./flow.js";
import { mappingSources, chooseData } from "./mapping.js";
import { appendMappedField, referenceField, bindParameterFields, parameterFields, readCollection, readValue, valueFields } from "./fields.js";
import { chooseNode, nodeCatalog, nodeIcon, nodeID } from "./nodes.js";

const defaults = {
  WORKER: { queue: "processar" },
  AGENT: { queue: "avaliar-com-ia", timeoutSeconds: 120 },
  DYNAMIC: { input: { taskName: "${workflow.input.fila}" } },
  SWITCH: { input: { choice: "${workflow.input.choice}" }, selector: { evaluator: "value-param", expression: "choice", cases: [] } },
  DO_WHILE: { input: { items: "${workflow.input.items}" }, loop: { body: [{ id: "processar", type: "NOOP" }], maxIterations: 100 } },
  FORK_JOIN_DYNAMIC: { input: { forkTaskType: "SIMPLE", forkTaskName: "processar", forkTaskInputs: [] }, fanout: {} },
  EXCLUSIVE_JOIN: { afterAny: [] },
  WAIT: { seconds: 30 },
  SUB_WORKFLOW: { workflow: "outro-workflow" },
  START_WORKFLOW: { workflow: "outro-workflow" },
  INLINE: { input: { expression: "$.value", value: "${workflow.input.value}" } },
  JSON_JQ_TRANSFORM: { input: { queryExpression: ".", value: "${workflow.input.value}" } },
  JSON_LOGIC: { input: { rule: { ">=": [{ var: "total" }, 100] }, data: { total: "${workflow.input.total}" } } },
  WAIT_SIGNAL: { signal: "confirmacao.recebida" },
  EVENT: { event: "sinal" },
  PUBLISH_EVENT: { event: "sinal" },
  KAFKA_PUBLISH: { input: { kafka_request: { topic: "batuta.events", value: {} } } },
  NATS_PUBLISH: { input: { subject: "batuta.events.out", payload: {} } },
  HTTP: { input: { http_request: { method: "GET", uri: "https://servico.interno/health" } } },
};

const commonFields = [
  ["startDelaySeconds", "Atraso inicial em segundos", 0, 31536000],
  ["priority", "Prioridade", -99, 99],
  ["retryDelaySeconds", "Intervalo entre tentativas", 0, 31536000],
  ["retryScale", "Multiplicador de retentativa", 0, 1000],
  ["maxRetryDelaySeconds", "Intervalo máximo de retentativa", 0, 31536000],
  ["pollTimeoutSeconds", "Prazo para coleta da fila", 0, 31536000],
  ["responseTimeoutSeconds", "Prazo de resposta do worker", 0, 86400],
  ["totalTimeoutSeconds", "Prazo total da etapa", 0, 31536000],
];

const mainFields = [
  ["retries", "Retentativas", 0, 25],
  ["timeoutSeconds", "Tempo limite em segundos", 0, 31536000],
];

const workflowSettings = new Set(["inputSchema", "outputSchema", "enforceSchema", "restartable", "failureWorkflow", "timeoutSeconds"]);
const schemaTypes = [
  ["string", "Texto"], ["number", "Número"], ["integer", "Inteiro"], ["boolean", "Booleano"],
  ["object", "Objeto"], ["array", "Lista"], ["null", "Nulo"],
];

function editableInputSchema(spec) {
  if (!spec) return true;
  const schema = spec.schema;
  return Boolean(schema && !spec.name && !spec.externalRef && schema.type === "object" &&
    Object.keys(schema).every(key => ["$schema", "type", "title", "description", "properties", "required", "additionalProperties"].includes(key)) &&
    Object.values(schema.properties || {}).every(prop => prop && schemaTypes.some(([type]) => type === prop.type)));
}

const typeFields = {
  WORKER: [["queue", "Fila", "required"], ["domain", "Domínio"]],
  AGENT: [["queue", "Fila do agente", "required"], ["domain", "Domínio"]],
  WAIT: [["seconds", "Duração em segundos", 'type="number" min="0" max="31536000"']],
  SUB_WORKFLOW: [["workflow", "Workflow chamado"], ["version", "Versão (0 usa a atual do ambiente)", 'type="number" min="0"']],
  START_WORKFLOW: [["workflow", "Workflow iniciado"], ["version", "Versão (0 usa a atual do ambiente)", 'type="number" min="0"']],
  WAIT_SIGNAL: [["signal", "Nome do sinal", "required"]],
  EVENT: [["event", "Evento aguardado", "required"]],
  PUBLISH_EVENT: [["event", "Evento a publicar"]],
};

function bindWebhookEvents(picker, loadEvents, escape) {
  const input = picker.querySelector("input");
  const results = picker.querySelector("[data-webhook-results]");
  const list = picker.querySelector("[role=listbox]");
  const status = picker.querySelector("[role=status]");
  let events;
  let message = "Carregando webhooks…";
  let filter = "";
  let matches = [];
  let active = -1;

  function highlight(index) {
    list.children[active]?.setAttribute("aria-selected", "false");
    active = index;
    const option = list.children[active];
    if (!option) {
      input.removeAttribute("aria-activedescendant");
      return;
    }
    option.setAttribute("aria-selected", "true");
    input.setAttribute("aria-activedescendant", option.id);
    option.scrollIntoView({ block: "nearest" });
  }

  function render() {
    const query = filter.trim().toLowerCase();
    matches = (events || []).filter(({ event, names }) => [event, ...names].some(value => value.toLowerCase().includes(query)));
    highlight(-1);
    list.innerHTML = matches.map(({ event, names }, index) =>
      '<li id="builder-webhook-option-' + index + '" role="option" aria-selected="false"><strong>' + escape(event) +
      '</strong><small>' + escape(names.join(", ")) + '</small></li>').join("");
    status.textContent = matches.length ? "" : message || "Nenhum webhook corresponde à busca.";
    results.hidden = false;
    input.setAttribute("aria-expanded", "true");
  }

  function close() {
    highlight(-1);
    results.hidden = true;
    input.setAttribute("aria-expanded", "false");
  }

  function select(index) {
    input.value = matches[index].event;
    close();
  }

  input.addEventListener("focus", () => { filter = ""; render(); });
  input.addEventListener("click", () => { if (results.hidden) { filter = ""; render(); } });
  input.addEventListener("input", () => { filter = input.value; render(); });
  input.addEventListener("blur", close);
  input.addEventListener("keydown", event => {
    if (event.isComposing) return;
    if (event.key === "ArrowDown" || event.key === "ArrowUp") {
      event.preventDefault();
      if (results.hidden) { filter = ""; render(); }
      if (matches.length) {
        const index = event.key === "ArrowDown" ? Math.min(active + 1, matches.length - 1) :
          active <= 0 ? matches.length - 1 : active - 1;
        highlight(index);
      }
    } else if (event.key === "Enter" && active >= 0) {
      event.preventDefault();
      select(active);
    } else if (event.key === "Escape" && !results.hidden) {
      event.preventDefault();
      close();
    }
  });
  list.addEventListener("mousedown", event => {
    if (event.target.closest("[role=option]")) event.preventDefault();
  });
  list.addEventListener("click", event => {
    const option = event.target.closest("[role=option]");
    if (option) select([...list.children].indexOf(option));
  });
  loadEvents().then(items => {
    events = items;
    message = items.length ? "" : "Nenhum webhook ativo. Você pode digitar o nome do evento.";
  }).catch(() => {
    message = "Não foi possível carregar os webhooks. Você pode digitar o nome do evento.";
  }).finally(() => {
    if (!results.hidden && picker.isConnected) render();
  });
}

function conditionRef(path, ref) {
  return path === ref || path.startsWith(ref + ".") || path.startsWith("tasks." + ref + ".");
}

function replaceReferences(value, before, after) {
  const replacePath = path => path.replace(/^(tasks\.)?([^.[\]]+)(?=\.|$)/, (match, prefix = "", key) =>
    key === before ? prefix + after : match);
  if (typeof value === "string") return value.replace(/\$\{([^}]+)\}/g, (_, path) => "${" + replacePath(path) + "}");
  if (Array.isArray(value)) return value.map(item => replaceReferences(item, before, after));
  if (!value || typeof value !== "object") return value;
  return Object.fromEntries(Object.entries(value).map(([key, item]) => [
    key, key === "path" && typeof item === "string" ? replacePath(item) : replaceReferences(item, before, after),
  ]));
}

export function showBuilder(root, source, ui, nextVersion, projects = [], workflowProject = "") {
  const { escape, button, head, panel, graph, inputField, api, announce, link } = ui;
  const actions = new Map();
  for (const { credential, manifest, name, online, environment } of ui.extensions || []) {
    for (const action of manifest.actions) {
      const binding = { credential, id: manifest.id, version: manifest.version, action: action.id };
      const title = manifest.name + " · " + action.label + " (" + name + " · " + environment + ", v" + manifest.version + ")" + (online ? "" : " · offline");
      actions.set(credential + "/" + action.id, { ...action, binding, title, provider: manifest.name, installation: name, online });
    }
  }
  const catalog = nodeCatalog(actions);
  const channels = binding => binding.channels || [binding];
  const channelKey = ch => ch.credential + "/" + ch.action;
  const kind = step => step.extension ? channelKey(channels(step.extension)[0]) : step.type;
  const nodeFor = step => catalog.get(kind(step)) || {
    name: step.extension ? channels(step.extension)[0].id : step.type, group: "integration", icon: "box",
    description: "Instalação indisponível. Escolha outra ação para continuar.",
  };
  const humanActions = [...actions].filter(([, action]) => action.type === "HUMAN");
  function channelRow(ch, primary = false) {
    const key = ch ? channelKey(ch) : "";
    const choices = humanActions.map(([value, action]) => [value, action.title]);
    if (key && !actions.has(key)) choices.push([key, ch.id + " · indisponível"]);
    return '<div data-channel class="stack">' + (primary ? "" :
      '<label>Canal adicional<select name="extChannel">' + options([["", "Selecione a instalação"], ...choices], key) +
      '</select></label>') +
      inputField("extWorkspace", "ID do workspace", ch?.workspace) +
      inputField("extApprovers", "IDs dos aprovadores", ch?.approvers?.join(", ")) +
      (primary ? "" : '<button type="button" class="button" data-remove-channel>Remover canal</button>') + '</div>';
  }
  function extensionFields(keys) {
    const fields = new Map();
    for (const key of keys) for (const field of actions.get(key)?.fields || []) {
      if (!fields.has(field.key) || field.required) fields.set(field.key, field);
    }
    return [...fields.values()];
  }
  const mappable = field => '<div class="mapping-field">' + field +
    '<button type="button" class="map-link" data-map-data>Vincular dado</button></div>';
  const fieldMarkup = (field, value) => mappable(inputField("ext-" + field.key, escape(field.label) + (field.required ? " *" : ""), value ?? ""));
  const draft = source ? structuredClone(source) : {
    name: "", version: 1, description: "", steps: [{ id: "iniciar", type: "SET" }], output: {},
  };
  if (source) draft.version = nextVersion || source.version + 1;
  delete draft.archived;
  delete draft.promotedFrom;
  const scopes = [];
  let steps = draft.steps;
  let index = 0;
  let renderedStep;
  // Only IDs suggested in this draft can follow a change of action.
  const suggestedIDs = new WeakSet();

  const options = (values, current) => values.map(([value, label]) => '<option value="' + escape(value) + '"' +
    (value === current ? " selected" : "") + ">" + escape(label) + '</option>').join("");
  const numbers = (fields, item) => fields.map(([key, label, min, max]) =>
    inputField(key, label, item[key], 'type="number" min="' + min + '" max="' + max + '"')).join("");
  const schemaSpec = draft.inputSchema;
  const visualInputs = editableInputSchema(schemaSpec);
  const originalInputs = Object.entries(schemaSpec?.schema?.properties || {});
  const requiredInputs = new Set(schemaSpec?.schema?.required || []);
  const workflowFields = Object.fromEntries(Object.entries(draft).filter(([key]) =>
    workflowSettings.has(key) && (key !== "inputSchema" || !visualInputs)));
  const inputRow = (key, field, required, original = "") => '<div class="builder-case" data-workflow-input data-original="' + escape(original) + '">' +
    inputField("", "Nome do parâmetro", key, "data-input-key required") + '<div class="split">' +
    '<label>Tipo do parâmetro<select data-input-type>' + options(schemaTypes, field.type) + '</select></label>' +
    '<label class="check"><input type="checkbox" data-input-required' + (required ? " checked" : "") + '> Obrigatório</label></div>' +
    inputField("", "Descrição do parâmetro", field.description, "data-input-description") +
    '<button class="button" type="button" data-remove-workflow-input>Remover entrada</button></div>';
  const inputsEditor = visualInputs ? '<details><summary>Entradas do workflow</summary><div class="builder-details stack">' +
    '<div data-workflow-inputs>' + originalInputs.map(([key, field], i) => inputRow(key, field, requiredInputs.has(key), i)).join("") +
    '</div><button class="button" type="button" data-add-workflow-input>+ Entrada</button></div></details>' : "";

  root.innerHTML = head(source ? "Editar workflow" : "Criar workflow",
    "Clique em uma etapa para editar ou use o + no diagrama para escolher a próxima ação.",
    '<a class="button" href="' + escape(ui.catalogReturn) + '">Voltar</a>' + button("Validar", "validate") + button("Publicar versão", "publish", "primary")) +
    '<div id="builder-error" class="form-error" role="alert" hidden></div>' +
    '<div class="builder-layout" data-builder-view="' + (source ? "diagram" : "workflow") + '">' +
    '<div class="builder-views" role="group" aria-label="Áreas do editor">' +
    [["diagram", "Diagrama", "builder-canvas"], ["step", "Etapa", "builder-step"], ["workflow", "Workflow", "builder-workflow"]]
      .map(([view, label, pane]) => '<button type="button" class="button" data-builder-pane="' + view +
        '" aria-pressed="' + (view === (source ? "diagram" : "workflow")) + '" aria-controls="' + pane + '">' + label + '</button>').join("") +
    '</div><div id="builder-scope" class="row builder-scope" hidden></div><div class="builder-grid"><div class="builder-canvas" id="builder-canvas"><div id="builder-graph"></div>' +
    '<section class="panel"><header class="panel-head"><h2>Etapas</h2>' + button("+ Adicionar", "add", "primary") +
    '</header><div class="panel-body"><input type="search" data-builder-search aria-label="Buscar etapa no editor" placeholder="Buscar etapa ou ação" hidden>' +
    '<div id="builder-list"></div></div></section></div>' +
    '<div id="builder-inspector"><details class="panel builder-workflow" id="builder-workflow" open><summary>Configuração do workflow</summary><form id="builder-meta" class="panel-body stack">' +
    inputField("name", "Nome do workflow", draft.name, 'pattern="[A-Za-z0-9][A-Za-z0-9_-]{0,79}" required' + (source ? " readonly" : "")) +
    '<div class="split">' + inputField("version", "Versão", draft.version, 'type="number" min="1" required') +
    '<label>Projeto<select name="project" aria-label="Projeto">' + options([["", "Sem projeto"], ...projects.map(p => [p.id, p.name])], workflowProject) +
    '</select></label></div>' + ui.environmentField(draft.environment) + inputField("description", "Descrição", draft.description || "") + inputsEditor +
    '<details><summary>Saída e variáveis</summary><div class="builder-details stack">' +
    parameterFields("output", "Saída da execução", draft.output || {}, escape) +
    parameterFields("variables", "Variáveis iniciais", draft.variables || {}, escape) +
    '</div></details><details><summary>Políticas e schemas</summary><div class="builder-details">' +
    parameterFields("workflow-settings", "Configuração adicional", workflowFields, escape) +
    '</div></details></form></details><div id="builder-step"></div></div></div></div><datalist id="builder-paths"></datalist>';

  const meta = root.querySelector("#builder-meta");
  if (source && !ui.isAdmin()) meta.elements.project.disabled = true;
  const error = root.querySelector("#builder-error");
  const list = root.querySelector("#builder-list");
  const listSearch = root.querySelector("[data-builder-search]");
  const scopeRoot = root.querySelector("#builder-scope");
  const graphRoot = root.querySelector("#builder-graph");
  const stepRoot = root.querySelector("#builder-step");
  const workspace = root.querySelector(".builder-layout");
  const viewControls = root.querySelector(".builder-views");
  function showPane(view) {
    workspace.dataset.builderView = view;
    if (view === "workflow") meta.closest("details").open = true;
    for (const control of viewControls.querySelectorAll("[data-builder-pane]")) {
      control.setAttribute("aria-pressed", String(control.dataset.builderPane === view));
    }
  }

  viewControls.addEventListener("click", event => {
    const control = event.target.closest("[data-builder-pane]");
    if (control) showPane(control.dataset.builderPane);
  });
  let dependencySelection;
  let webhookEvents;
  function loadWebhookEvents() {
    return webhookEvents ||= api("/api/webhooks").then(hooks => {
      const events = new Map();
      for (const { event, name, enabled } of hooks) {
        if (!enabled) continue;
        if (!events.has(event)) events.set(event, []);
        events.get(event).push(name);
      }
      return [...events].sort(([a], [b]) => a.localeCompare(b)).map(([event, names]) => ({ event, names }));
    }).catch(error => {
      webhookEvents = null;
      throw error;
    });
  }
  graphRoot.addEventListener("flow-layout-change", event => {
    if (!scopes.length) draft.layout = event.detail;
  });

  function fail(reason) {
    error.hidden = false;
    error.textContent = reason.message;
  }

  function clearError() {
    error.hidden = true;
    error.textContent = "";
  }

  function conditionFields(condition) {
    return '<div class="builder-condition" data-condition>' +
      mappable(inputField("", "Caminho da condição", condition.path, 'data-condition-path list="builder-paths" required')) +
      valueFields(condition.equals, escape) + '<button class="button" type="button" data-remove-condition>Remover condição</button></div>';
  }

  function storeStep(changingType) {
    const editor = stepRoot.querySelector("form");
    if (!editor) return;
    const current = steps[index];
    if (!editor.checkValidity()) {
      showPane("step");
      for (const details of editor.querySelectorAll("details")) {
        if (details.querySelector(":invalid")) details.open = true;
      }
      editor.reportValidity();
      throw new Error("Confira os campos da etapa atual.");
    }
    const data = new FormData(editor);
    const suggested = suggestedIDs.has(current) && data.get("id").trim() === current.id;
    const id = suggested && changingType ? nextID(changingType) : data.get("id").trim();
    if (steps.some((step, i) => step.id === id && i !== index)) throw new Error("Já existe uma etapa com esse ID.");
    const renamedFields = scopes.length || id === current.id ? [] : ["output", "variables"].map(key => {
      const field = meta.querySelector('[data-parameters="' + key + '"]');
      return [key, field, replaceReferences(readCollection(field), current.id, id)];
    });
    const extra = readCollection(editor.querySelector('[data-parameters="options"]'));
    if (Object.keys(extra).some(key => protectedFields(current).has(key))) throw new Error("Use o campo específico para editar essa opção da etapa.");
    const next = {
      ...extra,
      id, type: current.type, after: data.getAll("after"), afterAny: data.getAll("afterAny"),
      input: readCollection(editor.querySelector('[data-parameters="input"]')),
    };
    if (data.has("httpUri")) {
      const rest = readCollection(editor.querySelector('[data-parameters="http-options"]'));
      if ("method" in rest || "uri" in rest || "http_request" in next.input) {
        throw new Error("Use os campos Método e URL da requisição para editar a chamada HTTP.");
      }
      next.input.http_request = { ...rest, method: data.get("httpMethod"), uri: data.get("httpUri") };
    }
    if (current.extension && changingType) {
      for (const field of extensionFields([kind(current), ...data.getAll("extChannel")])) {
        next.input[field.key] = data.get("ext-" + field.key);
      }
    }
    if (current.extension && !changingType) {
      const action = actions.get(kind(current));
      if (!action) throw new Error("A extensão está indisponível. Selecione outra instalação.");
      next.extension = { ...action.binding };
      for (const field of extensionFields([kind(current), ...data.getAll("extChannel")])) {
        const value = data.get("ext-" + field.key);
        if (field.required && !value.trim()) throw new Error("Preencha o campo " + field.label + ".");
        next.input[field.key] = value;
      }
      if (current.type === "WORKER") next.queue = action.queue;
      else {
        const keys = [kind(current), ...data.getAll("extChannel")];
        const workspaces = data.getAll("extWorkspace");
        const users = data.getAll("extApprovers");
        const groups = keys.map((key, i) => {
          const channel = actions.get(key);
          if (channel?.type !== "HUMAN") throw new Error("Selecione uma ação de aprovação para cada canal.");
          const workspace = workspaces[i].trim();
          const approvers = users[i].split(/[,\s]+/).filter(Boolean);
          if (!workspace || !approvers.length) throw new Error("Informe o workspace e os aprovadores de cada canal.");
          return { ...channel.binding, workspace, approvers };
        });
        const voters = groups.flatMap(ch => ch.approvers.map(id => [ch.id, ch.workspace, id].join("/")));
        if (new Set(voters).size !== voters.length) throw new Error("Aprovador repetido na mesma extensão e workspace.");
        if (voters.length > 50) throw new Error("Use até 50 aprovadores no total.");
        next.extension = groups.length === 1 ? groups[0] : { channels: groups };
        next.extension.policy = data.get("extPolicy");
      }
    }
    for (const [key, , attributes] of current.extension ? [] : typeFields[current.type] || []) {
      const value = data.get(key);
      if (value !== "") next[key] = attributes?.includes('type="number"') ? Number(value) : value.trim();
    }
    if (data.has("timeUnit")) next.seconds *= Number(data.get("timeUnit"));
    for (const [key] of [...mainFields, ...commonFields]) {
      if (data.get(key) !== "") next[key] = Number(data.get(key));
    }
    for (const key of ["optional", "asyncComplete", "mergeOutputs"]) {
      if (data.has(key)) next[key] = true;
    }
    const requirements = section => [...editor.querySelectorAll('[data-conditions="' + section + '"] [data-condition]')].map(row => ({
      path: row.querySelector("[data-condition-path]").value.trim(),
      equals: readValue(row.querySelector(":scope > .param-value")),
    }));
    const [when] = requirements("when");
    const require = requirements("require");
    if (when && !when.path || require.some(condition => !condition.path)) throw new Error("Informe o caminho de cada condição.");
    if (when) next.when = when;
    if (require.length) next.require = require;
    if (current.type === "SWITCH") {
      const cases = data.getAll("case");
      if (new Set(cases).size !== cases.length) throw new Error("Use valores diferentes em cada caso da decisão.");
      next.selector = { evaluator: data.get("evaluator"), expression: data.get("expression"), cases };
    }
    if (current.type === "DECISION_JOIN") {
      const agent = data.get("decision-agent");
      const human = data.get("decision-human");
      const policy = data.get("decision-policy");
      next.decisionJoin = { agent, human, policy };
      next.after = [...new Set([...next.after, ...[agent, human].filter(Boolean)])];
    }
    if (current.type === "DO_WHILE") {
      const { condition, maxIterations, ...loop } = current.loop;
      const expression = data.get("loop-condition");
      const limit = data.get("loop-limit");
      next.loop = loop;
      if (expression.trim()) next.loop.condition = expression;
      if (limit !== "") next.loop.maxIterations = Number(limit);
    }
    if (JSON.stringify(next) !== JSON.stringify(current)) tester.invalidate(steps, current.id);
    steps[index] = next;
    renderedStep.id = id;
    if (current.id !== next.id) {
      const layout = scopes.length ? null : draft.layout;
      if (layout && Object.hasOwn(layout, current.id)) {
        layout[next.id] = layout[current.id];
        delete layout[current.id];
      }
      for (const step of steps) {
        if (step.after) step.after = step.after.map(dep => dep === current.id ? next.id : dep);
        if (step.afterAny) step.afterAny = step.afterAny.map(dep => dep === current.id ? next.id : dep);
        if (step.decisionJoin) {
          for (const source of ["agent", "human"]) {
            if (step.decisionJoin[source] === current.id) step.decisionJoin[source] = next.id;
          }
        }
      }
      steps.splice(0, steps.length, ...steps.map(step => {
        const { loop, ...fields } = step;
        const rewritten = replaceReferences(fields, current.id, next.id);
        if (loop) rewritten.loop = loop;
        return rewritten;
      }));
      for (const [key, fields, contents] of renamedFields) {
        draft[key] = contents;
        fields.outerHTML = parameterFields(key, key === "output" ? "Saída da execução" : "Variáveis iniciais", contents, escape);
      }
    }
    if (suggested) suggestedIDs.add(steps[index]);
  }

  function protectedFields(step) {
    return new Set([
      "extension", "id", "type", "after", "afterAny", "input", "when", "require", "optional", "asyncComplete", "mergeOutputs",
      ...(step.type === "SWITCH" ? ["selector"] : []),
      ...(step.type === "DECISION_JOIN" ? ["decisionJoin"] : []),
      ...(step.type === "DO_WHILE" ? ["loop"] : []),
      ...[...mainFields, ...commonFields, ...(typeFields[step.type] || [])].map(([key]) => key),
    ]);
  }

  function readInputSchema() {
    const rows = [...meta.querySelectorAll("[data-workflow-input]")];
    if (!rows.length && !schemaSpec) return null;
    const names = new Set();
    const required = [];
    const properties = rows.map(row => {
      const name = row.querySelector("[data-input-key]").value.trim();
      if (!name || names.has(name)) throw new Error("Informe nomes únicos para as entradas do workflow.");
      names.add(name);
      if (row.querySelector("[data-input-required]").checked) required.push(name);
      const type = row.querySelector("[data-input-type]").value;
      const original = row.dataset.original === "" ? {} : originalInputs[Number(row.dataset.original)][1];
      const field = { ...(original.type === type ? original : {}), type };
      const description = row.querySelector("[data-input-description]").value;
      if (description) field.description = description;
      else delete field.description;
      return [name, field];
    });
    const schema = { ...schemaSpec?.schema, type: "object", properties: Object.fromEntries(properties) };
    if (required.length) schema.required = required;
    else delete schema.required;
    return { ...schemaSpec, schema };
  }

  function renderStepList() {
    listSearch.hidden = steps.length <= 6;
    const query = listSearch.hidden ? "" : listSearch.value.trim().toLowerCase();
    const filtered = steps.filter(step => [step.id, nodeFor(step).name, kind(step)].some(value => value.toLowerCase().includes(query)));
    const shown = listSearch.hidden ? filtered : filtered.slice(0, 25);
    list.innerHTML = shown.map(step =>
      '<button type="button" class="builder-item' + (step === steps[index] ? ' selected' : '') + '" data-edit-node="' + escape(step.id) +
      '"' + (step === steps[index] ? ' aria-current="true"' : '') + '>' + nodeIcon(nodeFor(step)) +
      '<span><strong>' + escape(step.id) + '</strong><small>' + escape(nodeFor(step).name) + '</small></span></button>',
    ).join("") + (filtered.length > shown.length ? '<small>' + shown.length + ' de ' + filtered.length + ' etapas. Refine a busca.</small>' :
      filtered.length ? "" : '<small>Nenhuma etapa encontrada.</small>');
  }
  listSearch.addEventListener("input", renderStepList);

  function renderStructure(keepView) {
    const flow = graphRoot.querySelector("batuta-flow");
    const position = keepView ? flow?.position() : null;
    const open = new Set(keepView ? [...graphRoot.querySelectorAll(".flow-node-body[open]")].map(detail => detail.id) : []);
    scopeRoot.hidden = !scopes.length;
    scopeRoot.innerHTML = scopes.length ? button("Voltar ao fluxo anterior", "leave-loop") +
      '<strong>Corpo do loop · ' + escape(scopes.map(scope => scope.steps[scope.index].id).join(" / ")) + '</strong>' : "";
    const nested = scopes.length > 0;
    graphRoot.innerHTML = panel("Fluxo", graph({ steps, layout: nested ? null : draft.layout }, null,
      { selected: steps[index].id, movable: !nested, nodeName: step => nodeFor(step).name }),
      !source && !nested && steps.length === 1 && steps[0].type === "SET" ?
        button("Escolher primeira etapa", "change-type") : "");
    for (const detail of graphRoot.querySelectorAll(".flow-node-body")) if (open.has(detail.id)) detail.open = true;
    graphRoot.querySelector("batuta-flow")?.restore(position);
    renderStepList();
    const paths = ["workflow.input", "workflow.variables", ...steps.flatMap(step => [
      step.id + ".output", step.id + ".status",
      ...(step.selector ? [step.id + ".output.branch", step.id + ".output.selectedCase"] : []),
    ])];
    root.querySelector("#builder-paths").innerHTML = paths.map(path => '<option value="' + escape(path) + '"></option>').join("");
  }

  function renderEditor() {
    const step = steps[index];
    const openSections = renderedStep?.steps === steps && renderedStep.id === step.id ?
      new Set([...stepRoot.querySelectorAll("details[open][data-node-section]")].map(section => section.dataset.nodeSection)) : null;
    renderedStep = { steps, id: step.id };
    const section = (key, title, body, initiallyOpen = false) =>
      '<details class="node-editor-section" data-node-section="' + key + '"' +
      ((openSections ? openSections.has(key) : initiallyOpen) ? ' open' : '') +
      '><summary>' + title + '</summary><div class="node-editor-section-body">' + body + '</div></details>';
    const protectedKeys = protectedFields(step);
    const extra = Object.fromEntries(Object.entries(step).filter(([key]) => !protectedKeys.has(key)));
    const others = steps.filter(({ id }) => id !== step.id);
    const large = steps.length > 100;
    dependencySelection = large ? { after: new Set(step.after), afterAny: new Set(step.afterAny) } : null;
    const dependencies = (key, title) => large ?
      '<fieldset class="dep-fields" data-dependency-list="' + key + '"><legend>' + title + '</legend>' +
      '<input type="search" aria-label="Buscar em ' + title + '" placeholder="Buscar pelo ID" data-dependency-search>' +
      '<div data-dependency-choices></div><div data-dependency-values></div></fieldset>' :
      '<fieldset class="dep-fields"><legend>' + title + '</legend>' +
      '<div class="node-editor-dependency-options">' + others.map(other => '<label class="check"><input type="checkbox" name="' + key + '" value="' + escape(other.id) + '"' +
        (key === "afterAny" ? ' aria-label="Alternativa ' + escape(other.id) + '"' : "") +
        (step[key]?.includes(other.id) ? " checked" : "") + '> ' + escape(other.id) + '</label>').join("") + '</div></fieldset>';
    const conditions = (key, title, values) => '<div class="node-editor-condition-group"><h3>' + title + '</h3><div class="stack" data-conditions="' + key + '">' +
      values.map(conditionFields).join("") + '</div><button class="button" type="button" data-add-condition="' + key + '"' +
      (key === "when" && values.length ? " hidden" : "") + '>+ Condição</button></div>';
    const selector = step.selector;
    const caseRow = (value, i) => '<div class="builder-case"><label>Valor do caso<input name="case" value="' +
      escape(value) + '"></label><div class="row"><button class="button" type="button" data-add-branch="' + i +
      '">+ Etapa</button><button class="button node-editor-subtle" type="button" data-remove-case="' + i + '">Remover caso</button></div></div>';
    const switchEditor = step.type === "SWITCH" ? '<fieldset class="node-editor-fields"><legend>Ramificações da decisão</legend>' +
      '<label>Avaliar<select name="evaluator">' + options([["value-param", "Parâmetro de entrada"], ["javascript", "Expressão JavaScript"]], selector?.evaluator) +
      '</select></label>' + inputField("expression", "Parâmetro ou expressão", selector?.expression, "required") +
      '<div data-cases>' + (selector?.cases || []).map(caseRow).join("") + '</div><div class="row">' +
      button("+ Caso", "case") + '<button class="button" type="button" data-add-branch="-1">+ Etapa no ramo padrão</button></div></fieldset>' : "";
    const eventPicker = '<div class="webhook-picker" data-webhook-picker>' + inputField("event", "Evento aguardado", step.event,
      'required role="combobox" autocomplete="off" spellcheck="false" aria-autocomplete="list" aria-expanded="false" aria-controls="builder-webhook-events" placeholder="Busque por evento ou webhook"') +
      '<div data-webhook-results hidden><ul id="builder-webhook-events" role="listbox" aria-label="Eventos dos webhooks"></ul>' +
      '<small role="status"></small></div></div>';
    const decisionJoin = step.decisionJoin || {};
    const decisionSource = (kind, label) => '<label>' + label + '<select name="decision-' + kind + '">' +
      options([["", "Selecione uma etapa"], ...others.filter(other => other.type === kind.toUpperCase()).map(other => [other.id, other.id])],
        decisionJoin[kind] || "") + '</select></label>';
    const decisionEditor = step.type === "DECISION_JOIN" ? '<fieldset class="node-editor-fields"><legend>Decisão conjunta</legend><div class="node-editor-pair">' +
      decisionSource("agent", "Etapa do agente") + decisionSource("human", "Etapa humana") + '</div>' +
      '<label>Política<select name="decision-policy">' +
      options([["", "Selecione uma política"], ["require_agreement", "Exigir concordância"], ["human_overrides", "Humano prevalece"],
        ["agent_overrides", "Agente prevalece"]], decisionJoin.policy || "") + '</select></label></fieldset>' : "";
    const loopEditor = step.type === "DO_WHILE" ? '<fieldset class="node-editor-fields"><legend>Loop</legend>' +
      '<label>Condição para repetir<textarea name="loop-condition" rows="3">' + escape(step.loop.condition || "") + '</textarea></label>' +
      inputField("loop-limit", "Limite de iterações", step.loop.maxIterations || "", 'type="number" min="1" max="1000" placeholder="100"') +
      button("Editar corpo do loop", "enter-loop") + '</fieldset>' : "";
    const selected = actions.get(kind(step));
    const node = nodeFor(step);
    const otherInputs = { ...step.input };
    const extensionMarkup = extensionFields(step.extension ? channels(step.extension).map(channelKey) : []).map(field => {
      delete otherInputs[field.key];
      return fieldMarkup(field, step.input?.[field.key]);
    }).join("");
    const approval = selected?.type === "HUMAN" ?
      '<div data-channels class="stack">' + channels(step.extension).map((ch, i) => channelRow(ch, i === 0)).join("") +
      '</div><button type="button" class="button" data-add-channel>Adicionar canal</button>' +
      '<small>Separe os IDs por vírgula. Todos os canais compartilham a entrada, o prazo e a votação. Use uma conta por pessoa, até 50 no total.</small>' +
      '<label>Política de aprovação<select name="extPolicy">' + options([["all", "Todos"], ["any", "Qualquer um"], ["majority", "Maioria absoluta"]], step.extension.policy || "all") +
      '</select></label><small>A maioria exige mais da metade de todos os aprovadores. Informe o prazo em segundos.</small>' : "";
    const fields = typeFields[step.type] || [];
    let simpleFields = "";
    let httpOptions = "";
    if (step.type === "WAIT" && otherInputs.until === undefined && otherInputs.duration === undefined) {
      const seconds = step.seconds || 0;
      const units = [[1, "Segundos"], [60, "Minutos"], [3600, "Horas"], [86400, "Dias"]];
      const unit = seconds ? units.findLast(([size]) => seconds % size === 0)[0] : 1;
      simpleFields = '<div class="node-editor-pair">' +
        inputField("seconds", "Duração", seconds / unit, 'type="number" min="0" max="' + 31536000 / unit + '" required') +
        '<label>Unidade de tempo<select name="timeUnit">' + options(units, unit) + '</select></label></div>';
    }
    // Keep custom request shapes and dynamic methods in the typed editor.
    const request = otherInputs.http_request;
    const methods = ["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"];
    if (step.type === "HTTP" && typeof request?.uri === "string" && methods.includes(request.method)) {
      const { method, uri, ...rest } = request;
      delete otherInputs.http_request;
      simpleFields = '<div class="node-http"><label>Método<select name="httpMethod">' +
        options(methods.map(method => [method, method]), method) + '</select></label>' +
        mappable(inputField("httpUri", "URL da requisição", uri, 'spellcheck="false" placeholder="https://…"')) + '</div>';
      httpOptions = parameterFields("http-options", "Outros campos da requisição", rest, escape);
    }
    const settings = step.extension ? '<fieldset class="node-editor-fields stack"><legend>' + escape(selected?.title || "Extensão indisponível") +
      '</legend><div data-extension-fields class="stack">' + extensionMarkup + '</div>' + approval + '<a href="#/settings/settings" target="_blank" rel="noopener">Configurar variáveis e secrets ↗</a></fieldset>' : simpleFields || (step.type === "EVENT" ? eventPicker : fields.length ? '<div class="node-editor-pair">' +
      fields.map(([key, label, attributes]) => inputField(key, label, step[key], attributes)).join("") + '</div>' : "");
    const checks = (key, title) => '<label class="check"><input type="checkbox" name="' + key + '"' +
      (step[key] ? " checked" : "") + '> ' + title + '</label>';
    const branches = others.flatMap(other => other.selector ?
      [...(other.selector.cases || []).map((label, i) => [other.id + ":" + i, other.id + " · " + label]),
        [other.id + ":-1", other.id + " · Padrão"]] : []);
    const branchSelect = branches.length ? '<label>Ramo de outra decisão<select data-branch-select>' +
      options([["", "Selecione uma decisão"], ...branches], "") + '</select></label>' : "";
    const inputLabel = httpOptions ? "Corpo, cabeçalhos e outras entradas" : step.extension ? "Outras entradas" : "Entrada da etapa";
    stepRoot.innerHTML = '<section class="panel node-editor" aria-labelledby="node-editor-title">' +
      '<header class="node-editor-head">' + nodeIcon(node) + '<div><h2 id="node-editor-title" title="' + escape(kind(step)) + '">' +
      escape(node.name) + '</h2><small>' + escape(node.description) + (node.offline ? " · Offline" : "") + '</small></div>' +
      '<div class="node-tools">' + button("Testar etapa", "test-step", "primary") + button("Trocar tipo", "change-type") + '</div></header>' +
      '<form class="node-editor-form"><div class="node-editor-body">' +
      inputField("id", "ID da etapa", step.id, 'pattern="[A-Za-z0-9][A-Za-z0-9_-]{0,79}" required title="Use letras sem acento, números, hífen ou sublinhado."') +
      settings + decisionEditor + loopEditor + switchEditor + '</div><div class="node-editor-sections">' +
      section("input", inputLabel, httpOptions + parameterFields("input", inputLabel, otherInputs, escape),
        step.type === "SET" || step.type === "SET_VARIABLE" || !!Object.keys(otherInputs).length) +
      section("dependencies", "Dependências", others.length ? dependencies("after", "Executar após") +
        dependencies("afterAny", "Executar após qualquer uma") : '<small>Adicione outra etapa para criar dependências.</small>',
        step.type === "JOIN" || step.type === "EXCLUSIVE_JOIN") +
      section("conditions", "Condições e ramificações", conditions("when", "Executar quando", step.when ? [step.when] : []) +
        conditions("require", "Exigir também", step.require || []) + branchSelect, !!(step.when || step.require?.length)) +
      section("execution", "Execução e retentativas", '<div class="node-editor-pair">' + numbers(mainFields, step) + '</div>' +
        checks("optional", "Etapa opcional"), !!(step.retries || step.timeoutSeconds || step.optional)) +
      section("advanced", "Configuração avançada", '<div class="node-editor-pair">' + numbers(commonFields, step) + '</div>' +
        '<div class="node-editor-pair">' + checks("asyncComplete", "Conclusão assíncrona") + checks("mergeOutputs", "Combinar saídas") + '</div>' +
        parameterFields("options", "Campos específicos do tipo", extra, escape)) +
      '</div><footer class="node-editor-actions">' + button("Remover etapa", "remove", "danger node-editor-subtle") +
      button("Aplicar alterações", "graph", "primary") + '</footer></form></section>';
    const list = stepRoot.querySelector("[data-channels]");
    if (list) {
      const fieldBox = stepRoot.querySelector("[data-extension-fields]");
      const values = new Map(Object.entries(step.input || {}));
      const refreshFields = () => {
        for (const input of fieldBox.querySelectorAll("input")) values.set(input.name.slice(4), input.value);
        const keys = [kind(step), ...new FormData(stepRoot.querySelector("form")).getAll("extChannel")];
        fieldBox.innerHTML = extensionFields(keys).map(field => fieldMarkup(field, values.get(field.key))).join("");
      };
      stepRoot.querySelector("[data-add-channel]").onclick = () => {
        list.insertAdjacentHTML("beforeend", channelRow());
        list.lastElementChild.querySelector("select").focus();
      };
      list.onchange = event => { if (event.target.name === "extChannel") refreshFields(); };
      list.onclick = event => {
        if (event.target.matches("[data-remove-channel]")) {
          event.target.closest("[data-channel]").remove();
          refreshFields();
        }
      };
    }
    const picker = stepRoot.querySelector("[data-webhook-picker]");
    if (picker) bindWebhookEvents(picker, loadWebhookEvents, escape);
    for (const group of stepRoot.querySelectorAll("[data-dependency-list]")) {
      renderDependencyChoices(group);
      updateDependencyValues(group);
    }
    stepRoot.querySelector("form").addEventListener("submit", event => event.preventDefault());
  }

  function renderDependencyChoices(group) {
    const selected = dependencySelection[group.dataset.dependencyList];
    const query = group.querySelector("[data-dependency-search]").value.trim().toLowerCase();
    const matches = steps.filter((step, i) => i !== index && step.id.toLowerCase().includes(query));
    const ids = new Set([...selected, ...matches.slice(0, 20).map(step => step.id)]);
    group.querySelector("[data-dependency-choices]").innerHTML = [...ids].map(id =>
      '<label class="check"><input type="checkbox" value="' + escape(id) + '" data-dependency-choice' +
      (selected.has(id) ? " checked" : "") + '> ' + escape(id) + '</label>').join("") +
      (matches.length > 20 ? '<small>Refine a busca para ver outras etapas.</small>' : "");
  }

  function updateDependencyValues(group) {
    const key = group.dataset.dependencyList;
    group.querySelector("[data-dependency-values]").innerHTML = [...dependencySelection[key]].map(id =>
      '<input type="hidden" name="' + key + '" value="' + escape(id) + '">').join("");
  }

  function render(keepView = true) {
    renderStructure(keepView);
    renderEditor();
    tester.refresh();
  }

  function focusStep() {
    showPane("step");
    meta.closest("details").open = false;
    if (getComputedStyle(viewControls).display !== "none") {
      const heading = stepRoot.querySelector("h2");
      heading.tabIndex = -1;
      heading.focus();
    } else {
      stepRoot.querySelector('[name="id"]').focus();
    }
  }

  function newStep(key, timeout) {
    const action = actions.get(key);
    const type = action?.type || key;
    const config = structuredClone(defaults[type] || {});
    if (action) {
      config.extension = { ...action.binding };
      if (type === "WORKER") config.queue = action.queue;
      else config.timeoutSeconds = timeout || 1800;
    }
    return { ...config, type };
  }

  function nextID(key) {
    const base = nodeID(catalog.get(key).name);
    const used = new Set(steps.map(step => step.id));
    let id = base;
    for (let count = 2; used.has(id); count++) id = base + "-" + count;
    return id;
  }

  function addStep(key, { from, to, join, branch } = {}) {
    const id = nextID(key);
    const added = { id, ...newStep(key) };
    suggestedIDs.add(added);
    const target = steps.find(step => step.id === to);
    if (from) added[added.type === "EXCLUSIVE_JOIN" ? "afterAny" : "after"] = [from];
    if (join === "any") added.require = [{ path: from + ".status", equals: "COMPLETED" }];
    const available = new Set();
    function parents(ref) {
      if (!ref || available.has(ref)) return;
      available.add(ref);
      const node = steps.find(step => step.id === ref);
      for (const parent of [...(node?.after || []), ...(node?.afterAny || [])]) parents(parent);
    }
    parents(from);
    const sourceStep = steps.find(step => step.id === from);
    const scope = [...(sourceStep?.require || []), ...(sourceStep?.when ? [sourceStep.when] : []),
      ...(target?.require || []), ...(target?.when ? [target.when] : [])];
    for (const condition of scope) {
      if (![...available].some(ref => switchCaseIndex(condition, ref) !== null)) continue;
      if (!added.require?.some(item => item.path === condition.path && item.equals === condition.equals)) {
        (added.require ||= []).push(structuredClone(condition));
      }
    }
    if (branch !== undefined) (added.require ||= []).push({ path: from + ".output.branch", equals: branch });
    if (target) {
      tester.invalidate(steps, target.id);
      const key = join === "any" ? "afterAny" : "after";
      target[key] = from ? target[key].map(dep => dep === from ? id : dep) : [id];
    }
    index = steps.push(added) - 1;
    render();
    focusStep();
  }

  function addCondition(group, condition) {
    const container = stepRoot.querySelector('[data-conditions="' + group + '"]');
    container.insertAdjacentHTML("beforeend", conditionFields(condition));
    if (group === "when") stepRoot.querySelector('[data-add-condition="when"]').hidden = true;
    container.lastElementChild.querySelector("input").focus();
  }

function mapData(control) {
    const output = control.closest('[data-parameters="output"]');
    // The workflow output can include the step currently being edited.
    let available = output ? draft.steps : steps;
    if (output && !scopes.length && ["SET", "NOOP", "SET_VARIABLE"].includes(steps[index].type)) {
      const input = readCollection(stepRoot.querySelector('[data-parameters="input"]'));
      available = steps.map((step, i) => i === index ? { ...step, input } : step);
    }
    const selection = new FormData(stepRoot.querySelector("form"));
    const parents = output ? draft.steps.map(step => step.id) :
      [...selection.getAll("after"), ...selection.getAll("afterAny")];
    const inputs = visualInputs ? Object.fromEntries([...meta.querySelectorAll("[data-workflow-input]")].map(row => [
      row.querySelector("[data-input-key]").value.trim(), row.dataset.original === "" ? {} : originalInputs[Number(row.dataset.original)][1],
    ])) : schemaSpec?.schema?.properties;
    const variables = [...meta.querySelectorAll('[data-parameters="variables"] > [data-parameter-rows] > [data-parameter] > label > input')].map(input => input.value);
    const sources = mappingSources({
      steps: available, samples: tester.samples(output ? draft.steps : steps), parents, inputs, variables, loop: !output && scopes.length,
      exclude: output ? undefined : steps[index].id,
    });
    const target = control.matches(".map-link") ? control.closest(".param-value") : null;
    const field = control.closest(".mapping-field")?.querySelector("input");
    const label = field?.closest("label").textContent || target?.closest("[data-parameter]")?.querySelector("[data-parameter-key]")?.value;
    const destination = output ? "Saída do workflow" : steps[index].id;
    chooseData(root, sources, destination + (label ? " › " + label : ""), escape, (path, key) => {
      applyMapping(control, path, key);
    });
  }

  function applyMapping(control, path, key) {
    const target = control.matches(".map-link") ? control.closest(".param-value") : null;
    const field = control.closest(".mapping-field")?.querySelector("input");
    const expression = "${" + path + "}";
    if (field) {
      field.value = field.hasAttribute("data-condition-path") ? path : expression;
      field.focus();
    } else if (target) {
      target.querySelector(":scope > label > select").value = "reference";
      target.querySelector(":scope > [data-value-body]").innerHTML = referenceField(path, escape);
      control.focus();
    } else {
      appendMappedField(control.closest("[data-collection]"), key, expression, escape);
    }
    if (stepRoot.contains(control)) tester.invalidate(steps, steps[index].id);
  }

  const tester = stepTester(workspace, stepRoot, ui, {
    context: () => ({ steps, step: steps[index], nested: !!scopes.length }),
    schema: () => visualInputs ? readInputSchema()?.schema : schemaSpec?.schema,
    parameters: () => ({
      environment: meta.elements.environment.value, name: meta.elements.name.value.trim(), version: Number(meta.elements.version.value),
      variables: readCollection(meta.querySelector('[data-parameters="variables"]')),
    }),
    applyMapping, fail, clearError, storeStep, renderStructure, showPane,
  });

  bindParameterFields(root, escape);
  stepRoot.addEventListener("input", ({ target }) => {
    if (target.matches("[data-dependency-search]")) renderDependencyChoices(target.closest("[data-dependency-list]"));
  });
  stepRoot.addEventListener("change", ({ target }) => {
    try {
      if (target.name === "timeUnit") {
        target.form.elements.seconds.max = 31536000 / Number(target.value);
      }
      if (target.matches("[data-dependency-choice]")) {
        const group = target.closest("[data-dependency-list]");
        const selected = dependencySelection[group.dataset.dependencyList];
        if (target.checked) selected.add(target.value);
        else selected.delete(target.value);
        updateDependencyValues(group);
        return;
      }
      if (target.matches("[data-branch-select]") && target.value) {
        const [from, branch] = target.value.split(":");
        if (dependencySelection) {
          dependencySelection.after.add(from);
          const group = stepRoot.querySelector('[data-dependency-list="after"]');
          renderDependencyChoices(group);
          updateDependencyValues(group);
        } else {
          const input = [...stepRoot.querySelectorAll('[name="after"]')].find(item => item.value === from);
          input.checked = true;
        }
        addCondition("require", { path: from + ".output.branch", equals: Number(branch) });
        target.value = "";
      }
    } catch (reason) { fail(reason); }
  });

  function changeType(key) {
    if (stepRoot.querySelector('[name="extChannel"]')) {
      throw new Error("Remova os canais adicionais antes de trocar o tipo da etapa.");
    }
    const current = steps[index];
    if (current.type === "SWITCH" && caseUsers(current.id).length) {
      throw new Error("Remova as referências aos casos antes de alterar o tipo da decisão.");
    }
    storeStep(key);
    tester.invalidate(steps, steps[index].id);
    const suggested = suggestedIDs.has(steps[index]);
    const { selector, loop, fanout, decisionJoin, extension, ...retained } = steps[index];
    const config = newStep(key, retained.timeoutSeconds);
    if (config.extension) {
      delete retained.domain;
      delete retained.asyncComplete;
      delete retained.optional;
    }
    const newKeys = new Set((typeFields[config.type] || []).map(([key]) => key));
    for (const [field] of typeFields[current.type] || []) if (!newKeys.has(field)) delete retained[field];
    // Keep user inputs, but don't carry untouched example fields to a different action.
    const input = { ...retained.input };
    if (suggested) {
      for (const [field, value] of Object.entries(defaults[current.type]?.input || {})) {
        if (JSON.stringify(input[field]) === JSON.stringify(value)) delete input[field];
      }
    }
    renderedStep = null;
    steps[index] = { ...retained, ...config, input: { ...config.input, ...input } };
    if (suggested) suggestedIDs.add(steps[index]);
    render();
    focusStep();
  }

  function pickerContext({ from, to, branch }) {
    if (branch !== undefined) {
      const label = branch < 0 ? "Padrão" : steps.find(step => step.id === from)?.selector?.cases?.[branch];
      return "Ramo “" + label + "” de " + from;
    }
    if (from && to) return "Entre “" + from + "” e “" + to + "”";
    if (from) return "Depois de “" + from + "”";
    if (to) return "Antes de “" + to + "”";
    return "Etapa independente. Use o + do diagrama para conectar etapas.";
  }

  function caseUsers(id) {
    return steps.flatMap(step => [step.when, ...(step.require || [])].filter(item => item && switchCaseIndex(item, id) !== null));
  }

  root.addEventListener("click", async ({ target }) => {
    const control = target.closest("button");
    if (!control) return;
    if (control.matches("[data-add-workflow-input]")) {
      const rows = meta.querySelector("[data-workflow-inputs]");
      rows.insertAdjacentHTML("beforeend", inputRow("", { type: "string" }, false));
      rows.lastElementChild.querySelector("[data-input-key]").focus();
      return;
    }
    if (control.matches("[data-remove-workflow-input]")) {
      control.closest("[data-workflow-input]").remove();
      meta.querySelector("[data-add-workflow-input]").focus();
      return;
    }
    if (control.hasAttribute("data-map-data")) {
      clearError();
      try { mapData(control); } catch (reason) { fail(reason); }
      return;
    }
    const action = control.dataset.action;
    const { editNode, insertFrom, insertTo, insertJoin, insertBranch, addCondition: condition, addBranch, removeCase } = control.dataset;
    const { editLoop, loopStep } = control.dataset;
    if (!action && editNode === undefined && editLoop === undefined && insertJoin === undefined && condition === undefined &&
      addBranch === undefined && removeCase === undefined && !control.matches("[data-remove-condition]")) return;
    try {
      clearError();
      if (control.matches("[data-remove-condition]")) {
        const row = control.closest("[data-condition]");
        const container = row.parentElement;
        row.remove();
        const add = container.nextElementSibling;
        if (container.dataset.conditions === "when") add.hidden = false;
        add.focus();
        return;
      }
      if (condition !== undefined) {
        addCondition(condition, { path: "", equals: "" });
        return;
      }
      if (action === "test-step") {
        showPane("step");
        tester.open();
        return;
      }
      const changing = action === "change-type";
      const inserting = action === "add" || insertJoin !== undefined || addBranch !== undefined;
      let key;
      if (changing || inserting) {
        const active = steps[index];
        const caption = changing ? "Etapa “" + active.id + "” · " + nodeFor(active).name : pickerContext({
          from: addBranch === undefined ? insertFrom : active.id, to: insertTo, branch: insertBranch ?? addBranch,
        });
        key = await chooseNode(root, catalog, escape, caption, changing ? kind(active) : null);
        if (!key || !root.isConnected) return;
        if (changing) {
          if (key !== kind(active)) changeType(key);
          else focusStep();
          return;
        }
      }
      if (editNode !== undefined || editLoop !== undefined || insertJoin !== undefined) {
        control.closest("batuta-flow")?.setExpanded(false);
      }
      const before = steps[index].id;
      if (action !== "remove") storeStep();
      const resolveEditedID = id => id === before ? steps[index].id : id;
      if (action === "enter-loop" || editLoop !== undefined) {
        const parentIndex = editLoop === undefined ? index : steps.findIndex(step => step.id === resolveEditedID(editLoop));
        const body = steps[parentIndex]?.loop?.body;
        if (!body?.length) return;
        scopes.push({ steps, index: parentIndex });
        steps = body;
        index = Math.max(0, steps.findIndex(step => step.id === loopStep));
        listSearch.value = "";
        render(false);
        focusStep();
        return;
      }
      if (action === "leave-loop") {
        ({ steps, index } = scopes.pop());
        listSearch.value = "";
        render(false);
        focusStep();
        return;
      }
      if (editNode !== undefined) {
        const selected = steps.findIndex(step => step.id === resolveEditedID(editNode));
        if (selected >= 0) index = selected;
        render();
        focusStep();
        return;
      }
      if (insertJoin !== undefined) return addStep(key, {
        from: resolveEditedID(insertFrom), to: resolveEditedID(insertTo), join: insertJoin,
        branch: insertBranch === undefined ? undefined : Number(insertBranch),
      });
      if (addBranch !== undefined) return addStep(key, { from: steps[index].id, branch: Number(addBranch) });
      if (removeCase !== undefined) {
        const at = Number(removeCase);
        const step = steps[index];
        const uses = caseUsers(step.id);
        if (uses.some(item => switchCaseIndex(item, step.id) === at)) throw new Error("Desassocie as etapas deste caso antes de removê-lo.");
        tester.invalidate(steps, step.id);
        step.selector.cases.splice(at, 1);
        for (const item of uses) if (switchCaseIndex(item, step.id) > at) item.equals--;
        render();
        return;
      }
      if (action === "case") {
        const cases = steps[index].selector.cases;
        let suffix = cases.length + 1;
        while (cases.includes("caso-" + suffix)) suffix++;
        tester.invalidate(steps, steps[index].id);
        cases.push("caso-" + suffix);
        render();
        const field = stepRoot.querySelector("[data-cases]").lastElementChild.querySelector("input");
        field.focus();
        field.select();
      }
      if (action === "add") return addStep(key);
      if (action === "graph") {
        render();
        stepRoot.querySelector('[data-action="graph"]').focus({ preventScroll: true });
        announce("Alterações aplicadas ao diagrama.");
      }
      if (action === "remove") {
        if (steps.length === 1) throw new Error(scopes.length ? "O loop precisa de pelo menos uma etapa." : "O workflow precisa de pelo menos uma etapa.");
        const { id } = steps[index];
        if (steps.some(step => step.id !== id &&
          [step.when, ...(step.require || [])].some(item => item && conditionRef(item.path, id)))) {
          throw new Error("Remova as condições que referenciam esta etapa antes de excluí-la.");
        }
        tester.invalidate(steps, id);
        steps.splice(index, 1);
        const layout = scopes.length ? null : draft.layout;
        if (layout) delete layout[id];
        for (const step of steps) {
          if (step.after) step.after = step.after.filter(dep => dep !== id);
          if (step.afterAny) step.afterAny = step.afterAny.filter(dep => dep !== id);
        }
        index = Math.min(index, steps.length - 1);
        render();
        focusStep();
      }
      if (action === "publish" || action === "validate") {
        if (tester.active()) tester.close();
        if (!meta.checkValidity()) {
          showPane("workflow");
          meta.reportValidity();
          return;
        }
        const data = new FormData(meta);
        draft.name = data.get("name").trim();
        draft.environment = data.get("environment");
        draft.version = Number(data.get("version"));
        draft.description = data.get("description");
        for (const key of ["output", "variables"]) draft[key] = readCollection(meta.querySelector('[data-parameters="' + key + '"]'));
        const chosenSettings = readCollection(meta.querySelector('[data-parameters="workflow-settings"]'));
        for (const key of workflowSettings) delete draft[key];
        for (const [key, value] of Object.entries(chosenSettings)) {
          if (!workflowSettings.has(key)) {
            throw new Error("Configuração de workflow desconhecida: " + key + ".");
          }
          draft[key] = value;
        }
        if (visualInputs) {
          const schema = readInputSchema();
          if (schema) draft.inputSchema = schema;
        }
        control.disabled = true;
        if (action === "validate") {
          const validation = await api("/api/workflows/validate", "POST", draft);
          if (!validation.canPublish) throw new Error("A definição é válida. Escolha um número de versão disponível para publicar.");
          announce(validation.warnings.length ? validation.warnings.join(" · ") : "Definição válida.");
          return;
        }
        const project = data.get("project") ?? workflowProject;
        const assign = source ? project !== workflowProject : Boolean(project);
        const assignment = assign ? "?project=" + encodeURIComponent(project) : "";
        const saved = await api("/api/workflows/" + encodeURIComponent(draft.name) + "/" + draft.version + assignment, "PUT", draft);
        announce("Versão publicada.");
        location.hash = link(saved);
      }
    } catch (reason) {
      fail(reason);
    } finally {
      control.disabled = false;
    }
  });

  meta.addEventListener("submit", event => event.preventDefault());
  render();
}
