import { switchCaseIndex, virtualCardWidth } from "./flow.js";
import { showBuilder } from "./builder.js";
import { management } from "./management.js";
const app = document.querySelector("#app");
const dialog = document.querySelector("#dialog");
const notice = document.querySelector("#notice");
const statuses = {
  RUNNING: "Em execução", COMPLETED: "Concluída", FAILED: "Falhou",
  TIMED_OUT: "Tempo esgotado", PAUSED: "Pausada", CANCELED: "Cancelada",
  WAITING: "Aguardando", QUEUED: "Na fila", SKIPPED: "Ignorada", PENDING: "Pendente",
  ACTIVE: "Ativa", ARCHIVED: "Arquivada", DELETING: "Excluindo",
};
const sections = {
  projects: ["Projetos", "▤"], workflows: ["Workflows", "◇"], runs: ["Execuções", "≋"], decisions: ["Decisões", "☑"],
  workers: ["Workers", "▥"], events: ["Eventos", "↯"], settings: ["Configuração", "⚙"],
};
const demo = {
  name: "processar-pedido", version: 1,
  description: "Valida o pedido, reserva o estoque e aguarda a aprovação.",
  steps: [
    { id: "validar", type: "SET", input: { pedido: "${workflow.input.pedido}" } },
    { id: "reservar", type: "WORKER", queue: "estoque", after: ["validar"], retries: 2, retryDelaySeconds: 5, timeoutSeconds: 120, input: { pedido: "${validar.output.pedido}" } },
    { id: "aprovar", type: "HUMAN", after: ["reservar"] },
    { id: "confirmar", type: "SET", after: ["aprovar"], input: { status: "confirmado" } },
  ],
  output: { status: "${confirmar.output.status}" },
};
let token = sessionStorage.getItem("batuta-token") || "";
let session = null;
let oidcEnabled = false;
let localEnabled = false;
let oidcReady = false;
let oidcProviderName = "OIDC";
let loginError = "";
let cleanup;
let routeSequence = 0;
let toastTimer;

function escape(value) {
  return String(value ?? "").replace(/[&<>"']/g, char => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  })[char]);
}
const segment = value => encodeURIComponent(value);
const json = value => JSON.stringify(value ?? {}, null, 2);
const pre = value => '<pre>' + escape(json(value)) + '</pre>';
const date = value => value ? new Intl.DateTimeFormat("pt-BR", {
  dateStyle: "short", timeStyle: "medium",
}).format(new Date(value)) : "—";
const badge = status => '<span class="pill ' + escape(status) + '">' + escape(statuses[status] || status) + '</span>';
const workflowPath = (d, suffix = "") => "/api/workflows/" + segment(d.name) + "/" + Number(d.version) + suffix;
const runLink = (id, taskID) => "#/runs/" + segment(id) + (taskID ? "/" + segment(taskID) : "");
const workflowRunsLink = name => "#/runs?" + new URLSearchParams({ workflow: name });
const definitionLink = d => "#/workflows/" + segment(d.name) + "/" + Number(d.version);
const projectLink = id => "#/projects/" + segment(id);
const builderLink = d => d ? "#/workflows/edit/" + segment(d.name) + "/" + Number(d.version) : "#/workflows/new";
const editorUI = extensions => ({ extensions, environmentField, isAdmin, confirmation, replayHeaders, escape, button, head, panel, graph, jsonField, inputField, api, announce, link: definitionLink });
const writeButton = (label, action, type) => isAdmin() ? button(label, action, type) : "";
const button = (label, action, type = "") => '<button class="button ' + type + '" data-action="' + action + '" type="button">' + label + '</button>';
const empty = (title, description = "") => '<div class="empty"><strong>' + title + '</strong>' + (description ? '<p>' + description + '</p>' : "") + '</div>';

const isAdmin = () => session?.role === "admin";
const canDevelop = () => isAdmin() || session?.role === "developer";
const environmentNames = { dev: "Desenvolvimento", sandbox: "Sandbox", production: "Produção", "": "Sem classificação" };
function environmentBadge(env, current = false) {
  return '<span class="pill env-' + escape(env || "legacy") + '">' +
    escape(environmentNames[env || ""]) + (current ? " · atual" : "") + '</span>';
}
function environmentField(value = "dev", includeProduction = false) {
  return '<label>Ambiente<select name="environment" aria-label="Ambiente" required>' +
    (includeProduction ? ["dev", "sandbox", "production"] : ["dev", "sandbox"]).map(key =>
      '<option value="' + key + '"' + (key === value ? " selected" : "") + '>' + environmentNames[key] + '</option>').join("") +
    '</select></label>';
}
const authHeaders = () => token ? { Authorization: "Bearer " + token } : {};
const replayHeaders = () => ({ "Idempotency-Key": crypto.randomUUID?.() ||
  Array.from(crypto.getRandomValues(new Uint8Array(16)), value => value.toString(16).padStart(2, "0")).join("") });

async function api(path, method = "GET", data, options = {}) {
  const headers = { ...authHeaders(), ...options.headers };
  if (data !== undefined) headers["Content-Type"] = "application/json";
  const response = await fetch(path, { ...options, method, headers, body: data === undefined ? undefined : JSON.stringify(data) });
  if (response.status === 204) return null;
  const result = await response.json().catch(() => null);
  if (!response.ok) {
    if (response.status === 401 && session && path !== "/api/session") clearSession();
    throw Object.assign(new Error(result?.error || "Falha ao consultar o motor (HTTP " + response.status + ")."), { status: response.status });
  }
  return result;
}

async function downloadDeletionExport(name) {
  const res = await fetch("/api/exports/deletions/" + segment(name), { headers: authHeaders() });
  if (!res.ok) throw new Error("A remoção foi concluída, mas o download da exportação falhou.");
  const url = URL.createObjectURL(await res.blob());
  const link = document.createElement("a");
  link.href = url;
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function confirmDeletion(options, path, method, input, after) {
  let archive;
  confirmation({
    ...options, danger: true,
    fields: (options.fields || "") + '<label class="check"><input type="checkbox" name="download"> Baixar exportação</label>',
  }, async data => {
    const result = await api(path, method, input);
    archive = data.has("download") ? result.archive : null;
  }, async () => {
    try {
      if (archive) await downloadDeletionExport(archive);
      announce("Exportação criada e remoção concluída.");
    } catch (error) {
      announce(error.message);
    }
    await after();
  });
}

function announce(message) {
  notice.textContent = message;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => notice.textContent = "", 3500);
}

function clearSession() {
  token = "";
  session = null;
  requestedDownloads.clear();
  sessionStorage.removeItem("batuta-token");
  if (dialog.open) dialog.close();
  route();
}

async function signOut(event) {
  const button = event.currentTarget;
  button.disabled = true;
  try {
    if (oidcEnabled || localEnabled) await api("/api/auth/logout", "POST");
    clearSession();
  } catch (error) {
    announce(error.message);
  } finally {
    button.disabled = false;
  }
}

function login() {
  const destination = location.hash.startsWith("#/") ? "?continue=" + encodeURIComponent(location.hash) : "";
  app.innerHTML = '<div class="login-wrap"><section class="login"><div class="brand"><span class="mark" aria-hidden="true"></span>Batuta</div>' +
    '<h1>Acessar o console</h1>' +
    (oidcReady ? '<a class="button primary identity-login" href="/api/auth/login' + escape(destination) + '">Entrar com ' + escape(oidcProviderName) + '</a>' :
      oidcEnabled ? '<p class="dim">O provedor OIDC está iniciando ou temporariamente indisponível.</p>' : "") +
    (loginError ? '<p class="form-error" role="alert">' + escape(loginError) + '</p>' : "") +
    (localEnabled ? '<form class="stack" data-local-login><label>Usuário<input name="username" autocomplete="username" required></label>' +
      '<label>Senha<input name="password" type="password" autocomplete="current-password" required></label>' +
      '<p class="form-error" role="alert" hidden></p><button class="button primary">Entrar</button></form>' : "") +
    (localEnabled ? '<details><summary>Acesso com token administrativo</summary>' : "") +
    '<form class="stack" data-token-login>' + (localEnabled ? "" : '<p class="dim">Acesso com token administrativo</p>') +
    '<label>Token de acesso<input name="token" type="password" autocomplete="current-password" required></label>' +
    '<p class="form-error" role="alert" hidden></p><button class="button' + (oidcReady || localEnabled ? "" : " primary") +
    '">' + (localEnabled ? "Usar token" : "Entrar") + '</button></form>' +
    (localEnabled ? "</details>" : "") + '</section></div>';
  for (const form of app.querySelectorAll("form")) {
    form.addEventListener("submit", async event => {
      event.preventDefault();
      const local = form.hasAttribute("data-local-login");
      token = local ? "" : form.elements.token.value.trim();
      const submit = form.querySelector("button");
      submit.disabled = true;
      try {
        if (local) {
          session = await api("/api/auth/local/login", "POST", {
            username: form.elements.username.value,
            password: form.elements.password.value,
          });
          sessionStorage.removeItem("batuta-token");
        } else {
          session = await api("/api/session");
          sessionStorage.setItem("batuta-token", token);
        }
        loginError = "";
        route();
      } catch (error) {
        token = "";
        const message = form.querySelector(".form-error");
        message.hidden = false;
        message.textContent = error.message;
      } finally {
        submit.disabled = false;
      }
    });
  }
}

async function boot() {
  const current = new URL(location.href);
  const code = current.searchParams.get("login_error");
  if (code) {
    loginError = code === "forbidden" ? "Sua conta OIDC ainda não tem acesso ao Batuta." :
      "Não foi possível concluir o login. Tente novamente.";
    current.searchParams.delete("login_error");
    window.history.replaceState(null, "", current);
  }
  const [config, user] = await Promise.all([
    api("/api/auth/config", "GET", undefined, { cache: "no-store" }).catch(() => null),
    api("/api/session", "GET", undefined, { cache: "no-store" }).catch(() => null),
  ]);
  localEnabled = config?.localEnabled === true;
  oidcEnabled = config?.oidcEnabled === true;
  oidcReady = oidcEnabled && config?.oidcReady !== false;
  oidcProviderName = typeof config?.oidcProviderName === "string" && config.oidcProviderName.trim() ? config.oidcProviderName : "OIDC";
  session = user;
  if (!session && token) {
    token = "";
    sessionStorage.removeItem("batuta-token");
    if (oidcEnabled || localEnabled) session = await api("/api/session").catch(() => null);
  }
  window.addEventListener("hashchange", route);
  route();
}

function frame(section) {
  const nav = Object.entries(sections).map(([key, [label, icon]]) =>
    '<a href="#/' + key + '"' + (section === key ? ' aria-current="page"' : "") +
    '><span class="nav-icon" aria-hidden="true">' + icon + '</span>' + label + '</a>').join("");
  app.innerHTML = '<div class="shell"><aside class="sidebar"><div class="sidebar-header">' +
    '<a class="brand" href="#/workflows"><span class="mark" aria-hidden="true"></span>Batuta</a>' +
    '<button type="button" class="menu-toggle" aria-expanded="false" aria-controls="sidebar-links">Menu</button></div>' +
    '<div class="sidebar-links" id="sidebar-links"><nav aria-label="Navegação principal">' + nav + '</nav><div class="session-label"><strong>' +
    escape((session.name || session.email) || (isAdmin() ? "Administração" : "Consulta")) + '</strong>' +
    ((session.name || session.email) ? '<small>' + (isAdmin() ? "Administração" : canDevelop() ? "Desenvolvimento" : "Somente leitura") + '</small>' : "") +
    '</div><button type="button" class="sign-out">Sair</button></div></aside>' +
    '<main><div class="topbar"><span>Console / ' + sections[section][0] + '</span><span class="connection" id="connection">Verificando motor</span></div>' +
    '<div class="content" id="content" aria-busy="true"><p class="dim">Carregando…</p></div></main></div>';
  app.querySelector(".sign-out").addEventListener("click", signOut);
  const sidebar = app.querySelector(".sidebar");
  const toggle = sidebar.querySelector(".menu-toggle");
  function setMenu(open) {
    sidebar.toggleAttribute("data-menu-open", open);
    toggle.setAttribute("aria-expanded", String(open));
  }
  toggle.addEventListener("click", () => {
    const open = !sidebar.hasAttribute("data-menu-open");
    setMenu(open);
    if (open) toggle.focus();
  });
  sidebar.addEventListener("click", event => {
    if (sidebar.hasAttribute("data-menu-open") && event.target.closest("a")) setMenu(false);
  });
  sidebar.addEventListener("keydown", event => {
    if (event.key === "Escape" && sidebar.hasAttribute("data-menu-open")) {
      setMenu(false);
      toggle.focus();
    }
  });
  return app.querySelector("#content");
}

function head(title, subtitle, actions = "") {
  return '<header class="heading"><div><h1>' + escape(title) + '</h1><p>' + subtitle +
    '</p></div>' + (actions ? '<div class="heading-actions row">' + actions + '</div>' : "") + '</header>';
}

function panel(title, body, actions = "") {
  return '<section class="panel"><header class="panel-head"><h2>' + title + '</h2>' + actions + '</header>' + body + '</section>';
}

function table(headings, rows, fallback) {
  if (!rows.length) return fallback;
  return '<div class="scroll"><table role="table"><thead role="rowgroup"><tr role="row">' +
    headings.map(title => '<th role="columnheader" scope="col">' + title + '</th>').join("") +
    '</tr></thead><tbody role="rowgroup">' + rows.map(row => '<tr role="row">' + row.map((cell, index) => {
      const title = headings[index];
      const stacked = !title || title === "Ações";
      return '<td role="cell"' + (stacked ? ' class="table-cell-stacked"' : "") + '>' +
        (title ? '<span class="table-cell-label" aria-hidden="true">' + title + '</span>' : "") +
        '<div class="table-cell-value">' + cell + '</div></td>';
    }).join("") + '</tr>').join("") +
    '</tbody></table></div>';
}

function action(root, name, fn) {
  root.querySelector('[data-action="' + name + '"]')?.addEventListener("click", async () => {
    try { await fn(); } catch (error) { announce(error.message); }
  });
}

function modal(title, fields, label, submit, after) {
  dialog.innerHTML = '<header class="panel-head"><h2 id="modal-title">' + title + '</h2><button class="button" type="button" data-close>Fechar</button></header>' +
    '<form class="stack">' + fields + '<p class="form-error" role="alert" hidden></p><div class="row"><button type="submit" class="button primary">' + label + '</button></div></form>';
  return showForm(submit, after);
}

function confirmation({ title, target, detail, description, fields = "", confirm, dismiss = "Voltar", danger = false }, submit, after) {
  dialog.innerHTML = '<form class="confirmation stack"><h2 id="modal-title">' + escape(title) + '</h2>' +
    '<div id="confirmation-target" class="confirmation-target"><strong>' + escape(target) + '</strong>' +
    (detail ? '<code>' + escape(detail) + '</code>' : "") + '</div>' +
    '<p id="confirmation-description" aria-live="polite">' + escape(description) + '</p>' + fields +
    '<p class="form-error" role="alert" hidden></p><footer class="row">' +
    '<button type="button" class="button" data-close autofocus>' + escape(dismiss) + '</button>' +
    '<button type="submit" class="button ' + (danger ? "destructive" : "primary") + '">' + escape(confirm) + '</button></footer></form>';
  dialog.setAttribute("aria-describedby", "confirmation-target confirmation-description");
  dialog.addEventListener("close", () => {
    if (!dialog.open) dialog.replaceChildren();
    if (!dialog.open || !dialog.querySelector(".confirmation")) dialog.removeAttribute("aria-describedby");
  }, { once: true });
  return showForm(submit, after);
}

function showForm(submit, after) {
  const form = dialog.querySelector("form");
  const close = dialog.querySelector("[data-close]");
  close.addEventListener("click", () => dialog.close());
  const button = form.querySelector('button[type="submit"]');
  if (form.classList.contains("confirmation")) {
    form.addEventListener("keydown", event => {
      if (event.key === "Enter" && event.target.matches("input")) event.preventDefault();
    });
  }
  form.addEventListener("submit", async event => {
    event.preventDefault();
    if (button.disabled) return;
    const message = form.querySelector(".form-error");
    close.disabled = button.disabled = true;
    const pending = event => event.preventDefault();
    dialog.addEventListener("cancel", pending);
    message.hidden = true;
    try {
      await submit(new FormData(form));
    } catch (error) {
      message.hidden = false;
      message.textContent = error.message;
      message.scrollIntoView({ block: "nearest" });
      return;
    } finally {
      dialog.removeEventListener("cancel", pending);
      close.disabled = button.disabled = false;
    }
    dialog.close();
    try { await after?.(); } catch (error) { announce(error.message); }
  });
  dialog.showModal();
  dialog.scrollTop = 0;
  return form;
}

function inputField(name, title, value = "", attributes = "") {
  return '<label>' + title + '<input name="' + name + '" value="' + escape(value) + '" ' + attributes + '></label>';
}

function jsonField(name, title, value, rows = 8) {
  return '<label>' + title + '<textarea rows="' + rows + '" name="' + name + '" required spellcheck="false">' + escape(json(value)) + '</textarea></label>';
}

function parseJSON(data, field) {
  let value;
  try { value = JSON.parse(data.get(field)); } catch { throw new Error("Confira a sintaxe do JSON."); }
  if (!value || Array.isArray(value) || typeof value !== "object") throw new Error("O JSON precisa ser um objeto.");
  return value;
}

function startFields(run = {}) {
  return inputField("correlation", "ID de correlação (opcional)", run.correlationId, 'maxlength="200"') +
    jsonField("input", "Entrada JSON", run.input, run.id ? 5 : 8) + '<details><summary>Opções de despacho</summary><div class="stack builder-details">' +
    inputField("priority", "Prioridade", run.priority ?? 0, 'type="number" min="-99" max="99"') +
    jsonField("domains", "Domínios por fila", run.taskToDomain, 3) + '</div></details>';
}

function startParameters(data) {
  return {
    input: parseJSON(data, "input"), correlationId: data.get("correlation"),
    priority: Number(data.get("priority")), taskToDomain: parseJSON(data, "domains"),
  };
}

function importDefinition() {
  let result;
  modal("Importar definição do Conductor", environmentField() + jsonField("definition", "JSON do Conductor", { name: "workflow", version: 1, tasks: [
    { name: "fila", taskReferenceName: "etapa", type: "SIMPLE" },
  ] }, 14), "Publicar importação", async data => {
    result = await api("/api/meta/import", "POST", { ...parseJSON(data, "definition"), environment: data.get("environment") });
  }, () => {
    announce("Definição importada.");
    location.hash = definitionLink(result);
  });
}

function editDefinition(existing, nextVersion) {
  const initial = existing || { name: "", version: 1, steps: [{ id: "iniciar", type: "SET" }] };
  const { archived, environment, promotedFrom, ...definition } = initial;
  if (existing && initial !== demo) definition.version = nextVersion || definition.version + 1;
  let result;
  modal("Publicar workflow", environmentField(environment) + jsonField("definition", "Definição JSON", definition, 17), "Publicar versão", async data => {
    const body = { ...parseJSON(data, "definition"), environment: data.get("environment") };
    if (!body.name || !Number.isInteger(body.version)) throw new Error("Informe o nome e uma versão inteira.");
    result = await api(workflowPath(body), "PUT", body);
  }, () => {
    announce("Versão publicada.");
    location.hash = definitionLink(result);
  });
}

const requestedDownloads = new Set();
const deletionPath = "/api/workflow-deletions";
const versionKey = d => d.name + "/" + d.version;
const versionLabel = d => d.name + " · v" + d.version;
async function deletionJobs() {
  if (!isAdmin()) return [];
  return (await api(deletionPath, "GET", undefined, { cache: "no-store" })).items;
}

function queueDeletions(defs, after) {
  const single = defs.length === 1;
  let jobs;
  confirmation({
    title: single ? "Excluir versão arquivada?" : "Excluir versões arquivadas?",
    target: single ? versionLabel(defs[0]) : defs.length + " versões selecionadas",
    description: "O motor vai exportar cada versão antes de excluí-la em segundo plano. Os números continuarão reservados e as execuções manterão suas definições.",
    fields: single ? '<label class="check"><input type="checkbox" name="download"> Baixar exportação ao concluir</label>' :
      '<ul class="deletion-targets">' + defs.map(d => '<li>' + escape(versionLabel(d)) + '</li>').join("") + '</ul>',
    dismiss: single ? "Manter versão" : "Manter versões",
    confirm: single ? "Excluir versão" : "Excluir " + defs.length + " versões", danger: true,
  }, async data => {
    const result = await api(deletionPath, "POST", { items: defs.map(({ name, version }) => ({ name, version })) });
    jobs = result.items;
    if (data.has("download")) requestedDownloads.add(jobs[0].id);
  }, async () => {
    announce("Exclusão em andamento. Você pode sair desta página.");
    await after(jobs);
  });
}

function definitionTable(defs, fallback = empty("Nenhum workflow encontrado"), selection) {
  return table(["Nome", "Versão", "Ambiente", "Etapas", "Status"], defs.map(d => {
    const job = selection?.jobs.get(versionKey(d));
    const pending = job?.status === "DELETING";
    const check = selection && d.environment !== "production" && d.archived && !pending ?
      '<input type="checkbox" class="definition-check" data-select-version="' + escape(versionKey(d)) +
      '" aria-label="Selecionar ' + escape(versionLabel(d)) + '"' + (selection.keys.has(versionKey(d)) ? " checked" : "") + '>' : "";
    return [check + '<a href="' + definitionLink(d) + '">' + escape(d.name) + '</a>' +
      (d.description ? '<br><small>' + escape(d.description) + '</small>' : ""),
      "v" + d.version, environmentBadge(d.environment, d.current), d.steps.length, badge(pending ? "DELETING" : d.archived ? "ARCHIVED" : "ACTIVE") +
      (job?.error ? '<br><small class="form-error">' + escape(job.error) + '</small>' : "")];
  }), fallback);
}

const workflowProject = (projects, name) => projects.find(project => project.workflows.includes(name));
const projectOptions = (projects, selected = "") => '<option value="">Sem projeto</option>' +
  projects.map(project => '<option value="' + escape(project.id) + '"' + (project.id === selected ? " selected" : "") + '>' +
    escape(project.name) + '</option>').join("");

function editProject(value, after = route) {
  modal(value ? "Editar projeto" : "Novo projeto",
    inputField("id", "ID do projeto", value?.id, 'pattern="[A-Za-z0-9][A-Za-z0-9_-]{0,79}" required' + (value ? " readonly" : "")) +
    inputField("name", "Nome do projeto", value?.name, 'maxlength="160" required') +
    inputField("description", "Descrição do projeto", value?.description, 'maxlength="2000"'),
    "Salvar projeto", data => api("/api/projects/" + segment(data.get("id")), "PUT", {
      name: data.get("name"), description: data.get("description"),
    }), after);
}

async function projectsView(root, id) {
  const [projects, definitions] = await Promise.all([api("/api/projects"), api("/api/workflows")]);
  if (!root.isConnected) return;
  if (id) {
    const project = projects.find(item => item.id === id);
    if (!project) throw new Error("Projeto não encontrado.");
    root.innerHTML = head(project.name, escape(project.description || project.id),
      '<a class="button" href="#/projects">Todos os projetos</a>' +
      (isAdmin() ? button("Editar projeto", "edit") + '<a class="button primary" href="#/workflows/new/project/' +
      segment(id) + '">+ Novo workflow</a>' : "")) +
      panel("Workflows deste projeto", definitionTable(definitions.filter(d => project.workflows.includes(d.name)),
        empty("Nenhum workflow associado")));
    action(root, "edit", () => editProject(project));
    return;
  }
  root.innerHTML = head("Projetos", "Agrupe workflows por projeto.", writeButton("+ Novo projeto", "new-project", "primary")) +
    panel("Projetos cadastrados", table(["Projeto", "ID", "Descrição", "Workflows"], projects.map(project => [
      '<a href="' + projectLink(project.id) + '">' + escape(project.name) + '</a>', escape(project.id),
      escape(project.description), project.workflows.length,
    ]), empty("Nenhum projeto cadastrado")));
  action(root, "new-project", () => editProject(null));
}

async function workflows(root) {
  const [defs, overview, recent, projects, initialJobs] = await Promise.all([
    api("/api/workflows"), api("/api/overview"), api("/api/runs?limit=5&includeInternal=false"), api("/api/projects"), deletionJobs(),
  ]);
  const lastDay = Object.entries(overview.last24h).filter(([, count]) => count > 0);
  const maxRun = Math.max(1, ...lastDay.map(([, count]) => count));
  const totalRuns = Object.values(overview.runs).reduce((sum, count) => sum + count, 0);
  root.innerHTML = head("Workflows", "Publique definições e acompanhe as execuções dos seus serviços.",
    (canDevelop() ? button("Importar JSON", "import") + button("Usar exemplo", "example") + button("Publicar JSON", "create") + '<a class="button primary" href="' + builderLink() + '">+ Novo workflow</a>' : "")) +
    '<div class="stats">' + [
      ["Workflows ativos", overview.activeDefinitions], ["Em execução", overview.runs.RUNNING || 0],
      ["Execuções registradas", totalRuns], ["Workers no último minuto", overview.activeWorkers],
    ].map(([label, count]) => '<div class="stat"><small>' + label + '</small><strong>' + count + '</strong></div>').join("") + '</div>' +
    panel("Execuções nas últimas 24 horas", lastDay.length ?
      '<div class="panel-body status-bars">' + lastDay.sort(([a], [b]) => a.localeCompare(b)).map(([status, count]) =>
        '<div><span>' + escape(statuses[status] || status) + '</span><meter min="0" max="' + maxRun + '" value="' + count +
        '" aria-label="' + escape(statuses[status] || status) + '"></meter><strong>' + count + '</strong></div>').join("") + '</div>' :
      empty("Nenhuma execução iniciada nas últimas 24 horas")) +
    panel("Definições", (isAdmin() ? '<div class="deletion-bar row" hidden><label class="check"><input type="checkbox" id="all-archived"> Selecionar arquivadas visíveis</label>' +
      '<span id="selected-count" aria-live="polite"></span><button class="button danger" type="button" data-action="remove-versions" disabled>Excluir selecionadas</button></div>' +
      '<div id="deletion-progress" role="status"></div><details class="deletion-files" hidden><summary>Exportações recentes</summary><div></div></details>' : "") + '<div id="definitions"></div>', '<div class="filters"><select id="environment-filter" aria-label="Filtrar por ambiente"><option value="all">Todos os ambientes</option>' +
      Object.entries(environmentNames).map(([key, label]) => '<option value="' + key + '">' + label + '</option>').join("") +
      '</select><input type="search" id="search" aria-label="Filtrar workflows" placeholder="Filtrar por nome"></div>') +
    panel("Execuções recentes", runTable(recent.items, "Nenhuma execução registrada"), '<a class="text-link" href="#/runs">Ver execuções</a>');
  const search = root.querySelector("#search");
  const filter = root.querySelector("#environment-filter");
  const production = new Set();
  for (const d of defs) {
    if (d.environment === "production" && !production.has(d.name)) {
      d.current = true;
      production.add(d.name);
    }
  }
  const selected = new Set();
  const jobs = new Map();
  const all = root.querySelector("#all-archived");
  let visible = [];
  function refreshSelection() {
    if (!all) return;
    const count = selected.size;
    all.closest(".deletion-bar").hidden = !visible.length;
    all.checked = count > 0 && count === Math.min(100, visible.length);
    all.indeterminate = count > 0 && count < Math.min(100, visible.length);
    root.querySelector("#selected-count").textContent = count + " de " + visible.length + " selecionadas" + (visible.length > 100 ? " · até 100 por vez" : "");
    root.querySelector('[data-action="remove-versions"]').disabled = !count;
    for (const box of root.querySelectorAll("[data-select-version]")) {
      box.checked = selected.has(box.dataset.selectVersion);
      box.disabled = !box.checked && count >= 100;
    }
  }
  function renderDefinitions(query = search.value) {
    const selection = all ? { keys: selected, jobs } : null;
    const data = defs.filter(d => (filter.value === "all" || (d.environment || "") === filter.value) && jobs.get(versionKey(d))?.status !== "COMPLETED" && (d.name + " " + (d.description || "")).toLowerCase().includes(query.toLowerCase()));
    visible = data.filter(d => d.environment !== "production" && d.archived && jobs.get(versionKey(d))?.status !== "DELETING");
    const eligible = new Set(visible.map(versionKey));
    for (const key of selected) if (!eligible.has(key)) selected.delete(key);
    const grouped = new Map([["", []], ...projects.map(project => [project.id, []])]);
    const byWorkflow = new Map(projects.flatMap(project => project.workflows.map(name => [name, project.id])));
    for (const d of data) grouped.get(byWorkflow.get(d.name) || "").push(d);
    const groups = [...projects.map(project => [project.id,
      '<a class="text-link" href="' + projectLink(project.id) + '">' + escape(project.name) + '</a>']), ["", "Sem projeto"]];
    root.querySelector("#definitions").innerHTML = !data.length ? empty("Nenhum workflow encontrado",
      defs.length ? "Experimente outro filtro." : "Publique sua primeira definição ou carregue o exemplo.") :
      !projects.length ? definitionTable(data, undefined, selection) : groups.filter(([id]) => grouped.get(id).length).map(([id, title]) =>
        '<section class="definition-group"><h3>' + title + '</h3>' + definitionTable(grouped.get(id), undefined, selection) + '</section>').join("");
    refreshSelection();
  }
  let poll, generation = 0;
  function updateJobs(items) {
    if (!root.isConnected) return;
    clearTimeout(poll);
    const current = ++generation;
    const previous = [...jobs.values()].filter(j => j.status === "DELETING");
    for (const job of items) jobs.set(versionKey(job), job);
    const pending = [...jobs.values()].filter(j => j.status === "DELETING");
    if (all) {
      const progress = root.querySelector("#deletion-progress");
      const finished = previous.filter(j => jobs.get(versionKey(j)).status === "COMPLETED");
      const failed = previous.filter(j => jobs.get(versionKey(j)).status === "FAILED");
      progress.textContent = pending.length ? "Excluindo " + pending.length + (pending.length === 1 ? " versão…" : " versões…") :
        failed.length ? "Falhas na exclusão de versões arquivadas · " + failed.length + ". Confira os detalhes na lista." :
        finished.length ? "Exclusão concluída. As exportações estão disponíveis abaixo." : "";
      const files = [...jobs.values()].filter(j => j.status === "COMPLETED").sort((a, b) => b.updatedAt.localeCompare(a.updatedAt)).slice(0, 200);
      const details = root.querySelector(".deletion-files");
      details.hidden = !files.length;
      details.querySelector("div").innerHTML = files.map(j => '<button type="button" class="button" data-download-version="' +
        escape(j.archive) + '">Baixar ' + escape(versionLabel(j)) + '</button>').join("");
      for (const j of items) if (j.status !== "DELETING" && requestedDownloads.delete(j.id) && j.archive) {
        downloadDeletionExport(j.archive).catch(error => announce(error.message));
      }
      if (pending.length) {
        const check = async () => {
          if (!root.isConnected || generation !== current) return;
          try {
            const next = await deletionJobs();
            if (generation === current && pending.some(job => !next.some(j => j.id === job.id))) {
              // A newer operation or receipt eviction may hide the final status.
              if (root.isConnected) await route();
            } else if (generation === current) updateJobs(next);
          } catch {
            progress.textContent = "Sem atualização do motor. Tentando novamente…";
            if (root.isConnected && generation === current) poll = setTimeout(check, 4000);
          }
        };
        poll = setTimeout(check, 1200);
      }
    }
    renderDefinitions();
  }
  updateJobs(initialJobs);
  filter.addEventListener("change", () => renderDefinitions());
  search.addEventListener("input", () => renderDefinitions());
  all?.addEventListener("change", () => {
    selected.clear();
    if (all.checked) for (const d of visible.slice(0, 100)) selected.add(versionKey(d));
    refreshSelection();
  });
  root.querySelector("#definitions").addEventListener("change", e => {
    const key = e.target.dataset.selectVersion;
    if (key) {
      if (e.target.checked) selected.add(key); else selected.delete(key);
      refreshSelection();
    }
  });
  root.querySelector(".deletion-files")?.addEventListener("click", e => {
    if (e.target.dataset.downloadVersion) downloadDeletionExport(e.target.dataset.downloadVersion).catch(error => announce(error.message));
  });
  action(root, "remove-versions", () => queueDeletions(visible.filter(d => selected.has(versionKey(d))), updateJobs));
  action(root, "create", () => editDefinition());
  action(root, "import", importDefinition);
  action(root, "example", () => editDefinition(demo));
}

const flowNodeKinds = {
  SWITCH: "decision", DECISION_JOIN: "decision", HUMAN: "human",
  WAIT: "wait", WAIT_SIGNAL: "wait", EVENT: "wait", YIELD: "wait",
  FORK_JOIN_DYNAMIC: "parallel", JOIN: "join", EXCLUSIVE_JOIN: "join",
  DO_WHILE: "loop", SUB_WORKFLOW: "workflow", START_WORKFLOW: "workflow",
  WORKER: "worker", AGENT: "worker", DYNAMIC: "worker", TERMINATE: "terminal",
};

const flowPortLabel = (selector, port) =>
  port === "continue" ? "Continuação" : port === -1 ? "Padrão" : selector.cases[port] || "Texto vazio";

function flowNodeDetail(step, task, editing) {
  if (editing && !step.extension) {
    if (step.type === "HUMAN") return "";
    if (step.type === "AGENT") return step.queue || "";
    if (step.type === "WAIT_SIGNAL") return step.signal || "";
    if (step.type === "TERMINATE" && !step.input?.status) return "";
  }
  if (step.extension?.channels) return "Aprovação · " + step.extension.channels.map(ch => ch.id).join(" + ");
  if (step.extension) return step.extension.id + " · " + step.extension.action + " · v" + step.extension.version;
  switch (step.type) {
    case "HUMAN": return "Aprovação manual";
    case "DECISION_JOIN": return {require_agreement: "Exige concordância", human_overrides: "Decisão humana prevalece",
      agent_overrides: "Decisão do agente prevalece"}[step.decisionJoin?.policy] || "Política de decisão conjunta";
    case "AGENT": return step.queue ? "Agente de IA · " + step.queue : "Agente de IA";
    case "WORKER": return step.queue || "";
    case "WAIT_SIGNAL": return step.signal ? "Sinal " + step.signal : "";
    case "EVENT":
    case "PUBLISH_EVENT": return step.event || "";
    case "WAIT":
      if (step.input?.until !== undefined) return "Até " + step.input.until;
      if (step.input?.duration !== undefined) return "Duração " + step.input.duration;
      return Number.isFinite(step.seconds) ? step.seconds + " s" : "";
    case "SUB_WORKFLOW":
    case "START_WORKFLOW": return step.workflow || step.input?.name || "";
    case "TERMINATE": {
      const status = task?.input?.status ?? step.input?.status;
      return status === "FAILED" ? "Encerra como falha" : status === undefined || status === "COMPLETED" ?
        "Encerra a execução" : "";
    }
    default: return "";
  }
}

function joinInputs(step) {
  const groups = [[step.after || [], "all", "Todas as entradas"], [step.afterAny || [], "any", "Entradas alternativas"]];
  return groups.filter(([refs]) => refs.length).map(([refs, join, label]) =>
    '<div class="flow-input-group"><div class="flow-block-label">' + label + '</div>' +
    '<ul class="flow-inputs" aria-label="' + label + ' de ' + escape(step.id) + '">' + refs.map(ref =>
      '<li class="flow-input" data-flow-input="' + join + ':' + escape(ref) + '">' +
      '<span class="flow-input-terminal" aria-hidden="true"></span>' + escape(ref) + '</li>').join("") + '</ul></div>').join("");
}

function flowNodeBody(step, task, editor) {
  const details = '<details class="flow-node-body" id="flow-body-' + escape(step.id) + '">';
  if (step.type === "DO_WHILE" && step.loop?.body?.length) {
    const body = step.loop.body;
    const iteration = task?.iteration ? ' · Iteração ' + task.iteration : '';
    return details + '<summary>Corpo do loop · ' + body.length + (body.length === 1 ? ' etapa' : ' etapas') +
      iteration + '</summary><ul>' + body.map(item => {
        const info = '<strong>' + escape(item.id) + '</strong><small>' + escape(item.type) +
          (item.after?.length ? ' · Após ' + escape(item.after.join(", ")) : "") +
          (item.afterAny?.length ? ' · Após qualquer ' + escape(item.afterAny.join(", ")) : "") + '</small>';
        return '<li>' + (editor ? '<button type="button" class="flow-loop-step" data-edit-loop="' + escape(step.id) +
          '" data-loop-step="' + escape(item.id) + '" aria-label="Editar ' + escape(item.id) + ' no loop ' + escape(step.id) + '">' +
          info + '</button>' : info) + '</li>';
      }).join("") + '</ul></details>';
  }
  if (step.type === "FORK_JOIN_DYNAMIC") {
    if (!task?.children?.length) return '<div class="flow-node-note">Ramos definidos na execução</div>';
    const count = task.children.length;
    return details + '<summary>' + count + (count === 1 ? " ramo gerado" : " ramos gerados") +
      '</summary><ul>' + task.children.map((id, i) => '<li><a href="' + runLink(id) + '">' +
      escape(task.branches?.[i] || "Ramo " + (i + 1)) + '</a></li>').join("") + '</ul></details>';
  }
  return step.type === "SUB_WORKFLOW" || step.type === "START_WORKFLOW" ? (task?.child ?
    '<div class="flow-node-note"><a href="' + runLink(task.child) + '">Abrir execução filha</a></div>' :
    step.type === "START_WORKFLOW" ? '<div class="flow-node-note">Inicia em paralelo</div>' :
      '<div class="flow-node-note">Aguarda a execução filha</div>') : "";
}

function switchOutputs(step, edges, latest, editor) {
  const ports = (step.selector.cases || []).map((_, index) => index);
  ports.push(-1);
  if (edges.some(edge => edge.port === "continue")) ports.push("continue");
  const selected = latest?.status === "COMPLETED" && Number.isInteger(latest.output?.branch) ? latest.output.branch : null;
  return '<ul class="flow-ports" aria-label="Saídas de ' + escape(step.id) + '">' + ports.map(port => {
    const label = flowPortLabel(step.selector, port);
    const connected = edges.some(edge => edge.port === port);
    const state = selected === port ? "selected" : selected !== null && port !== "continue" ? "unselected" : "";
    const title = connected ? "" : '<span class="flow-port-empty">Sem etapa</span>';
    const add = editor && !connected && port !== "continue" ?
      '<button type="button" class="flow-port-add" data-insert-from="' + escape(step.id) +
      '" data-insert-join="branch" data-insert-branch="' + port +
      '" aria-label="Adicionar etapa no ramo ' + escape(label) + ' de ' + escape(step.id) + '">+</button>' : "";
    return '<li class="flow-port" data-flow-port="' + port + '" data-branch-state="' + state + '">' +
      '<span class="flow-port-label">' + escape(label) + '</span>' +
      (state === "selected" ? '<span class="sr-only">Selecionado</span>' : "") + (add || title) +
      '<span class="flow-port-terminal" aria-hidden="true"></span></li>';
  }).join("") + '</ul>';
}

function graph(d, tasks = null, editor = null, runID = null, existing = null) {
  const virtual = d.steps.length > 100;
  const steps = new Map(d.steps.map(step => [step.id, step]));
  const levels = new Map(d.steps.map(step => [step.id, 0]));
  const degrees = new Map(), successors = new Map();
  const ready = [];
  for (const step of d.steps) {
    const deps = [...(step.after || []), ...(step.afterAny || [])];
    degrees.set(step.id, deps.length);
    if (!deps.length) ready.push(step.id);
    for (const dep of deps) {
      if (!steps.has(dep)) return empty("Confira as dependências", "Dependência desconhecida: " + escape(dep));
      if (!successors.has(dep)) successors.set(dep, []);
      successors.get(dep).push(step.id);
    }
  }
  for (let i = 0; i < ready.length; i++) {
    const ref = ready[i];
    for (const successor of successors.get(ref) || []) {
      levels.set(successor, Math.max(levels.get(successor), levels.get(ref) + 1));
      const remaining = degrees.get(successor) - 1;
      degrees.set(successor, remaining);
      if (!remaining) ready.push(successor);
    }
  }
  if (ready.length !== steps.size) return empty("Confira as dependências", "O grafo tem uma dependência circular.");
  const columns = [];
  for (const step of d.steps) (columns[levels.get(step.id)] ||= []).push(step);
  function edge(from, step, join) {
    const source = steps.get(from);
    const selector = source?.type === "SWITCH" && source.selector;
    if (!selector) return { from, to: step.id, join };
    const cases = new Set([step.when, ...(step.require || [])].map(condition => switchCaseIndex(condition, from))
      .filter(index => index !== null));
    const [index] = cases;
    const port = cases.size === 1 && index >= -1 && index < (selector.cases || []).length ? index : "continue";
    return { from, to: step.id, join, port };
  }
  const edges = d.steps.flatMap(step => [
    ...(step.after || []).map(from => edge(from, step, "all")),
    ...(step.afterAny || []).map(from => edge(from, step, "any")),
  ]);
  const outgoing = new Map();
  const incoming = new Map();
  for (const item of edges) {
    if (!outgoing.has(item.from)) outgoing.set(item.from, []);
    if (!incoming.has(item.to)) incoming.set(item.to, []);
    outgoing.get(item.from).push(item);
    incoming.get(item.to).push(item);
  }
  // Follow the visual order of upstream nodes and the defined order of SWITCH ports.
  const ranks = new Map();
  for (const column of columns) {
    const preferred = new Map(column.map((step, index) => {
      const links = incoming.get(step.id) || [];
      const ranksForLinks = links.map(({ from, port }) => {
        const cases = steps.get(from)?.selector?.cases?.length || 0;
        const order = port === "continue" ? cases + 1 : port === -1 ? cases : port || 0;
        return ranks.get(from) + order / (cases + 2);
      });
      const rank = ranksForLinks.length ? ranksForLinks.reduce((sum, item) => sum + item, 0) / ranksForLinks.length : index;
      return [step.id, rank];
    }));
    column.sort((a, b) => preferred.get(a.id) - preferred.get(b.id));
    column.forEach((step, i) => ranks.set(step.id, i));
  }
  const inserts = editor ? [
    ...d.steps.filter(step => !incoming.has(step.id)).map(step => ({ to: step.id, join: "start" })),
    ...edges,
    ...d.steps.filter(step => !outgoing.has(step.id) && !(step.type === "SWITCH" && step.selector))
      .map(step => ({ from: step.id, join: "end" })),
  ] : [];
  const insertName = ({ from, to }) => from && to ? "Inserir entre " + from + " e " + to :
    to ? "Inserir antes de " + to : "Adicionar após " + from;
  const branchNames = step => [step.when, ...(step.require || [])].flatMap(condition => {
    const match = condition?.path?.match(/^(?:tasks\.)?([\w-]+)\.output\.branch$/);
    const selector = match && steps.get(match[1])?.selector;
    const index = match ? switchCaseIndex(condition, match[1]) : null;
    if (!selector || index === null || index < -1 || index >= (selector.cases || []).length) return [];
    return [match[1] + ": " + flowPortLabel(selector, index)];
  });
  const latestTasks = d.steps.map(step => tasks?.[step.id]?.at(-1));
  const active = latestTasks.some(task => ["RUNNING", "WAITING", "QUEUED"].includes(task?.status));
  const settled = latestTasks.filter(task => ["COMPLETED", "SKIPPED", "CANCELED"].includes(task?.status)).length;
  const alternative = edges.some(edge => edge.join === "any");
  const progress = tasks ? '<div class="flow-progress"><meter min="0" max="' + (d.steps.length || 1) +
    '" value="' + settled + '" aria-label="Etapas concluídas, ignoradas ou canceladas"></meter><span>' +
    settled + ' de ' + d.steps.length + ' encerradas</span></div>' : "";
  function cardHTML(step) {
    const attempts = tasks?.[step.id] || [];
    const latest = attempts.at(-1);
    const status = latest?.status || (tasks ? "PENDING" : "");
    const detail = flowNodeDetail(step, latest, editor);
    const join = step.type === "JOIN" || step.type === "EXCLUSIVE_JOIN";
    const label = editor?.nodeName?.(step) || step.type;
    const info = '<strong>' + escape(step.id) + '</strong><small>' + escape(label + (detail && detail !== label ? " · " + detail : "")) + '</small>' +
      (!join && step.after?.length ? '<small class="flow-dependencies">Após ' + escape(step.after.join(", ")) + '</small>' : "") +
      (!join && step.afterAny?.length ? '<small class="flow-dependencies">Após qualquer ' + escape(step.afterAny.join(", ")) + '</small>' : "") +
      (virtual ? branchNames(step).slice(0, 2) : branchNames(step)).map(name => '<small class="flow-branch">' + escape(name) + '</small>').join("") +
      (status ? '<span>' + badge(status) + (latest?.attempt > 1 ? '<small> · tentativa ' + latest.attempt + '</small>' : "") + '</span>' : "");
    const selected = editor?.selected === step.id;
    const data = ' class="node" data-ref="' + escape(step.id) + '" data-status="' + escape(status) +
      '" data-node-kind="' + (flowNodeKinds[step.type] || "action") + '"' + (selected ? ' data-selected="true"' : "");
    const attrs = ' class="flow-node-main"';
    const main = editor ? '<button type="button"' + attrs + ' data-edit-node="' + escape(step.id) +
      '" aria-pressed="' + selected + '" aria-label="Editar etapa ' + escape(step.id) + '">' + info + '</button>' :
      latest ? '<a' + attrs + ' href="' + runLink(runID, latest.id) + '" data-inspect-node="' + escape(step.id) +
        '" aria-controls="run-inspector" aria-expanded="' + selected + '">' + info + '</a>' :
      tasks ? '<button type="button"' + attrs + ' data-inspect-node="' + escape(step.id) +
        '" aria-label="Ver etapa ' + escape(step.id) + '" aria-controls="run-inspector" aria-expanded="' + selected + '">' + info + '</button>' : '<div' + attrs + '>' + info + '</div>';
    const move = editor && editor.movable !== false ? '<button type="button" class="flow-move" data-move-node="' + escape(step.id) +
      '" aria-label="Mover etapa ' + escape(step.id) + '" title="Arraste ou use as setas"><span aria-hidden="true"></span></button>' : "";
    return '<div' + data + '>' + main + move +
      (step.type === "SWITCH" && step.selector ? switchOutputs(step, outgoing.get(step.id) || [], latest, editor) : "") +
      (join ? joinInputs(step) : flowNodeBody(step, latest, editor)) + '</div>';
  }
  const insertHTML = edge =>
      '<button type="button" class="flow-insert" data-insert-from="' + escape(edge.from) + '" data-insert-to="' + escape(edge.to) +
      '" data-insert-join="' + edge.join + '" data-insert-port="' + escape(edge.port) + '" aria-label="' + escape(insertName(edge)) + '" title="' + escape(insertName(edge)) +
      '" hidden>+</button>';
  if (existing?.virtual) {
    const changed = [];
    for (const step of d.steps) {
      const latest = tasks?.[step.id]?.at(-1);
      const key = JSON.stringify(latest || null);
      const card = existing.virtual.get(step.id);
      if (card.key !== key) changed.push({ ref: step.id, status: latest?.status, branch: latest?.output?.branch, key, html: cardHTML(step) });
    }
    existing.updateVirtualCards(changed);
    const meter = existing.querySelector(".flow-progress meter");
    meter.value = settled;
    meter.nextElementSibling.textContent = settled + " de " + d.steps.length + " encerradas";
    existing.querySelector('[data-flow="active"]').hidden = !active;
    return "";
  }
  const virtualCards = virtual ? columns.flatMap((column, col) => {
    let y = 24;
    return column.map(step => {
      const links = outgoing.get(step.id) || [];
      const portRows = step.selector ? (step.selector.cases?.length || 0) + 1 + Number(links.some(edge => edge.port === "continue")) : 0;
      const inputRows = ["JOIN", "EXCLUSIVE_JOIN"].includes(step.type) ? (step.after?.length || 0) + (step.afterAny?.length || 0) : 0;
      const height = 158 + Math.min(300, portRows * 36 + inputRows * 27) +
        (["DO_WHILE", "FORK_JOIN_DYNAMIC"].includes(step.type) ? 112 : 0);
      const latest = tasks?.[step.id]?.at(-1);
      const card = { ref: step.id, x: 40 + col * (virtualCardWidth + 56), y, height,
        status: latest?.status, branch: latest?.output?.branch, key: JSON.stringify(latest || null), html: cardHTML(step) };
      y += height + 18;
      return card;
    });
  }) : null;
  const cards = virtual ? "" : columns.map(column => '<div class="graph-column">' + column.map(cardHTML).join("") + '</div>').join("");
  const virtualData = virtual ? ' data-virtual-cards="' + escape(JSON.stringify(virtualCards)) +
    '" data-virtual-inserts="' + escape(JSON.stringify(inserts.map(edge => ({ ...edge, html: insertHTML(edge) })))) + '"' : "";
  return '<batuta-flow data-edges="' + escape(JSON.stringify(edges)) + '" data-layout="' + escape(JSON.stringify(d.layout || {})) + '"' + virtualData + '>' +
    '<div class="flow-surface"><div class="flow-toolbar"><div class="row">' + progress +
    '<small>Arraste o fundo para navegar.' + (editor ? ' Mova os nós pela alça.' : '') + '</small>' +
    (editor ? '<span class="sr-only" data-layout-status aria-live="polite"></span>' : "") +
    (tasks ? '<button type="button" class="button" data-flow="active"' + (active ? "" : " hidden") + '>Ir para etapa ativa</button>' : "") +
    (virtual ? '<div class="row flow-find"><input type="search" data-find-ref aria-label="Buscar nó no diagrama" placeholder="Buscar nó">' +
      '<button type="button" class="button" data-find-flow>Localizar nó</button></div>' : "") +
    '</div><div class="flow-zoom" role="group" aria-label="Controles do diagrama">' +
    '<button type="button" class="button" data-flow="minus" aria-label="Diminuir zoom">−</button>' +
    '<button type="button" class="button" data-flow="reset" aria-label="Redefinir zoom">100%</button>' +
    '<button type="button" class="button" data-flow="plus" aria-label="Aumentar zoom">+</button>' +
    '<button type="button" class="button" data-flow="fit" aria-label="Ajustar grafo à tela">Ajustar</button>' +
    (editor ? '<button type="button" class="button" data-flow="arrange" disabled>Organizar automaticamente</button>' : "") +
    '<button type="button" class="button" data-flow="expand" aria-pressed="false">Expandir diagrama</button>' +
    '</div></div>' +
    '<div class="flow-workspace"><div class="flow-frame"><div class="flow-scroll" tabindex="0" role="region" aria-label="Dependências entre etapas">' +
    '<div class="flow-plane"><div class="graph">' + cards + '</div></div></div><canvas class="flow-canvas" aria-hidden="true"></canvas>' +
    (editor ? '<div class="flow-insert-layer">' + (virtual ? "" : inserts.map(insertHTML).join("")) + '</div>' : "") + '</div>' +
    (tasks ? '<section class="run-inspector" id="run-inspector" aria-label="Detalhes da etapa" hidden></section>' : "") + '</div>' +
    (alternative ? '<p class="flow-legend"><span aria-hidden="true"></span>Uma dependência basta para continuar</p>' : "") +
    '</div><dialog class="flow-expanded-dialog" aria-label="Diagrama do workflow"></dialog></batuta-flow>';
}

async function workflow(root, name, version) {
  const concurrencyPath = "/api/workflows/" + segment(name) + "/concurrency";
  const [d, versionList, projects, concurrency, jobs] = await Promise.all([
    api(workflowPath({ name, version })),
    api("/api/workflows/" + segment(name) + "/versions").catch(() => null), api("/api/projects"),
    api(concurrencyPath).catch(() => null), deletionJobs(),
  ]);
  if (!root.isConnected) return;
  const versions = versionList?.items || [];
  const project = workflowProject(projects, name);
  const admin = isAdmin();
  const deleting = v => jobs.some(j => j.name === name && j.version === Number(v) && j.status === "DELETING");
  const pending = deleting(d.version);
  const production = versionList?.productionVersion || 0;
  const protectedVersion = d.environment === "production";
  const editable = admin || (canDevelop() && ["sandbox", "dev"].includes(d.environment));
  const canPromote = admin && !d.archived && versionList && production !== d.version;
  const confirmProduction = production ? '<label class="check"><input type="checkbox" required> Confirmo a alteração em produção (v' + production + ')</label>' : "";
  const secondaryActions = button("Exportar JSON", "export") +
    (versions.length > 1 ? button("Comparar versões", "compare") : "") + (canDevelop() ?
      '<a class="button" href="' + builderLink(d) + '">Editar no construtor</a>' +
      button("Nova versão JSON", "version") + writeButton("Alterar projeto", "change-project") + (editable ? button("Simular", "simulate") : "") +
      (editable && !pending && !protectedVersion && (!d.archived || admin) ? '<div class="workflow-danger-actions">' +
        (d.archived ? button("Excluir versão", "delete-definition", "danger") : button("Arquivar", "archive", "danger")) + '</div>' : "") : "");
  root.innerHTML = '<header class="workflow-header"><h1>' + escape(d.name) + '</h1><p class="workflow-meta">Versão ' +
    d.version + ' · ' + environmentBadge(d.environment, production === d.version) + ' · ' + badge(pending ? "DELETING" : d.archived ? "ARCHIVED" : "ACTIVE") +
    (project ? ' · <a class="text-link" href="' + projectLink(project.id) + '">' + escape(project.name) + '</a>' : ' · Sem projeto') +
    '</p>' + (d.description ? '<p class="workflow-description">' + escape(d.description) + '</p>' : "") +
    (protectedVersion ? '<p class="protection">Versão protegida contra alteração, arquivamento e exclusão.' +
      (d.promotedFrom ? ' Promovida da v' + d.promotedFrom + '.' : '') + '</p>' :
      (production ? '<p class="dim">Os disparos sem versão usam a <a class="text-link" href="' + definitionLink({ name, version: production }) +
        '">v' + production + ' em produção</a>.</p>' : '')) +
    '<div class="workflow-actions row" role="group" aria-label="Ações do workflow">' +
    (editable && !d.archived ? button("Iniciar execução", "start", "primary") : "") +
    (canPromote ? button(protectedVersion ? "Restaurar em produção" : "Promover para produção", "promote") : "") +
    '<a class="button" href="' + workflowRunsLink(d.name) + '">Ver execuções</a>' +
    '<details class="workflow-more"><summary class="button">Mais ações</summary>' +
    '<div class="workflow-more-actions">' + secondaryActions + '</div></details></div></header>' +
    (concurrency ? panel("Concorrência de execuções", '<div class="panel-body row"><span>Limite <strong>' +
      (concurrency.limit || "Ilimitado") + '</strong></span><span>Ativas <strong>' + concurrency.active +
      '</strong></span><span>Na fila <strong>' + concurrency.queued + '</strong></span></div>',
      writeButton("Alterar limite", "workflow-concurrency")) : "") +
    panel("Etapas", graph(d)) +
    (versions.length > 1 ? panel("Versões", table(["Versão", "Ambiente", "Etapas", "Status"], versions.map(item => [
      item.version === d.version ? '<strong>v' + item.version + '</strong>' :
        '<a href="' + definitionLink({ name, version: item.version }) + '">v' + item.version + '</a>',
      environmentBadge(item.environment, production === item.version), item.steps, badge(deleting(item.version) ? "DELETING" : item.archived ? "ARCHIVED" : "ACTIVE"),
    ]), empty("Nenhuma versão publicada"))) : "") +
    panel("Definição JSON", '<div class="panel-body">' + pre(d) + '</div>');
  const more = root.querySelector(".workflow-more");
  const summary = more.querySelector("summary");
  more.addEventListener("keydown", event => {
    if (event.key === "Escape" && more.open) {
      event.preventDefault();
      more.open = false;
      summary.focus();
    }
  });
  more.addEventListener("focusout", event => {
    if (!more.contains(event.relatedTarget)) more.open = false;
  });
  more.querySelector(".workflow-more-actions").addEventListener("click", event => {
    if (!event.target.closest("button, a")) return;
    if (more.contains(document.activeElement)) summary.focus();
    more.open = false;
  });
  action(root, "compare", () => compareVersions(d, versions));
  action(root, "promote", () => promoteWorkflow(d, production));
  action(root, "workflow-concurrency", async () => {
    const current = await api(concurrencyPath);
    modal("Concorrência de execuções",
      '<p>Cada ambiente tem o mesmo limite e conta suas vagas separadamente. Execuções pausadas ocupam uma vaga.</p>' +
      inputField("limit", "Máximo de execuções simultâneas (0 para ilimitado)", current.limit, 'type="number" min="0" max="10000" required') + confirmProduction,
      "Salvar limite", data => api(concurrencyPath, "PUT", { limit: Number(data.get("limit")), confirmProductionVersion: production }), route);
  });
  action(root, "version", () => editDefinition(d, versionList?.nextVersion));
  action(root, "change-project", () => modal("Alterar projeto",
    '<label>Projeto<select name="project">' + projectOptions(projects, project?.id) + '</select></label>' + confirmProduction,
    "Salvar associação", data => api("/api/workflows/" + segment(name) + "/project", "PUT", { project: data.get("project"), confirmProductionVersion: production }), route));
  action(root, "export", () => exportDefinition(d));
  action(root, "simulate", () => {
    let output;
    modal("Simular execução", jsonField("input", "Entrada JSON", {}, 5) +
      jsonField("mocks", "Resultados simulados por ID de etapa", {}, 8) +
      '<small>Exemplo <code>{"reservar":[{"status":"COMPLETED","output":{"reservado":true}}]}</code></small>',
      "Executar simulação", async data => {
        output = await api(workflowPath(d, "/test"), "POST", {
          input: parseJSON(data, "input"), taskRefToMockOutput: parseJSON(data, "mocks"),
        });
      }, () => displayJSON("Resultado da simulação · " + (statuses[output.run.status] || output.run.status), output));
  });
  const target = d.name + " · v" + d.version;
  action(root, "archive", () => confirmation({
    title: "Arquivar esta versão?", target, dismiss: "Manter ativa", confirm: "Arquivar versão", danger: true,
    description: "Esta versão ficará indisponível para novas execuções. As existentes manterão a definição publicada.",
  }, () => api(workflowPath(d, "/archive"), "POST"), route));
  action(root, "delete-definition", () => queueDeletions([d], () => { location.hash = "#/workflows"; }));
  if (pending) {
    const check = async () => {
      if (!root.isConnected) return;
      try {
        const item = (await deletionJobs()).find(j => j.name === name && j.version === d.version);
        if (!root.isConnected) return;
        if (!item || item.status === "COMPLETED") { location.hash = "#/workflows"; return; }
        if (item.status === "FAILED") { announce(item.error); await route(); return; }
      } catch { /* Keep the last confirmed state until the engine responds. */ }
      setTimeout(check, 1500);
    };
    setTimeout(check, 1500);
  }
  action(root, "start", () => {
    let result;
    modal("Iniciar execução", '<p>' + environmentBadge(d.environment) + ' · ' + escape(target) + '</p>' + startFields(), "Iniciar", async data => {
      result = await api(workflowPath(d, "/start"), "POST", startParameters(data));
    }, () => location.hash = runLink(result.id));
  });
}

async function promoteWorkflow(d, current) {
  const bindings = new Map();
  function collect(steps) {
    for (const step of steps) {
      if (step.extension) {
        for (const ch of step.extension.channels || [step.extension]) bindings.set(ch.credential, ch);
      }
      if (step.loop) collect(step.loop.body);
    }
  }
  const inPlace = !current && !d.environment;
  if (!inPlace) collect(d.steps);
  const extensions = bindings.size ? await api("/api/extensions") : [];
  const fields = [...bindings].map(([credential, ch]) => {
    const matches = extensions.filter(item => item.environment === "production" &&
      item.manifest.id === ch.id && item.manifest.version === ch.version);
    const source = extensions.find(item => item.credential === credential);
    return '<label>Instalação de produção para ' + escape(source?.name || ch.id) +
      '<select required name="binding-' + escape(credential) + '"><option value="">' +
      (matches.length ? "Selecione uma instalação" : "Instale a extensão em produção para continuar") + '</option>' +
      matches.map(item => '<option value="' + escape(item.credential) + '"' +
        (item.credential === credential ? " selected" : "") + '>' + escape(item.name) + '</option>').join("") + '</select></label>';
  }).join("");
  let result;
  confirmation({
    title: "Confirmar promoção para produção?",
    target: d.name + " · v" + d.version + " · " + environmentNames[d.environment || ""],
    detail: current ? "Produção atual · v" + current : "Primeira versão protegida",
    description: (inPlace ? "Esta versão ficará protegida. " : "O motor criará uma versão protegida e manterá a original. ") +
      "Novos disparos sem versão usarão as integrações de produção. Execuções em andamento e disparos com versão fixa não mudam.",
    fields: fields + inputField("confirmName", "Digite o nome do workflow para confirmar", "", 'required autocomplete="off"') +
      '<label class="check"><input type="checkbox" name="tested" required> Confirmo que testei esta versão e conferi as integrações de produção.</label>',
    confirm: "Confirmar promoção", dismiss: "Cancelar",
  }, async data => {
    result = await api(workflowPath(d, "/promote"), "POST", {
      tested: data.has("tested"), confirmName: data.get("confirmName"), expectedProductionVersion: current,
      extensionCredentials: Object.fromEntries([...bindings.keys()].map(id => [id, data.get("binding-" + id)])),
    });
  }, () => {
    announce("Versão " + result.version + " protegida em produção.");
    if (location.hash === definitionLink(result)) return route();
    location.hash = definitionLink(result);
  });
}

function exportDefinition(d) {
  const link = document.createElement("a");
  const url = URL.createObjectURL(new Blob([json(d) + "\n"], { type: "application/json" }));
  link.href = url;
  link.download = d.name + "-v" + d.version + ".json";
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

async function runDefinition(root, id) {
  const definition = await api("/api/runs/" + segment(id) + "?view=definition");
  if (!root.isConnected) return;
  root.innerHTML = head(definition.name, "Definição da execução · Versão " + definition.version,
    '<a class="button" href="' + runLink(id) + '">Voltar à execução</a>' + button("Exportar JSON", "export")) +
    panel("Etapas", graph(definition)) +
    '<details class="panel run-history"><summary>Definição JSON</summary><div class="panel-body"></div></details>';
  const details = root.querySelector("details");
  details.addEventListener("toggle", () => {
    const body = details.querySelector(".panel-body");
    if (details.open && !body.hasChildNodes()) body.innerHTML = pre(definition);
  });
  action(root, "export", () => exportDefinition(definition));
}

function compareVersions(d, versions) {
  const previous = versions.find(item => item.version < d.version) || versions.find(item => item.version !== d.version);
  function select(field, label, selected) {
    return '<label>' + label + '<select name="' + field + '">' + versions.map(item =>
      '<option value="' + item.version + '"' + (item.version === selected ? " selected" : "") + '>v' + item.version +
      (item.archived ? " · arquivada" : "") + '</option>').join("") + '</select></label>';
  }
  let diff;
  modal("Comparar versões", '<div class="split">' + select("from", "Versão base", previous.version) +
    select("to", "Versão comparada", d.version) + '</div>', "Comparar", async data => {
      const query = new URLSearchParams({ from: data.get("from"), to: data.get("to") });
      diff = await api("/api/workflows/" + segment(d.name) + "/diff?" + query);
    }, () => {
      const kinds = { added: "Adicionado", removed: "Removido", modified: "Alterado" };
      dialog.innerHTML = '<header class="panel-head"><h2 id="modal-title">Diferenças entre versões</h2>' +
        '<button type="button" class="button" data-close>Fechar</button></header><div class="panel-body stack">' +
        '<p>' + escape(diff.name) + ' · v' + diff.from + ' → v' + diff.to + '</p>' +
        (diff.changes.length ? diff.changes.map(change => '<details class="version-change"><summary>' +
          escape(kinds[change.kind] || change.kind) + ' · <code>' +
          escape([change.ref, change.field === "stepOrder" ? "ordem das etapas" : change.field].filter(Boolean).join(" / ")) +
          '</code></summary><div class="split"><div><h3>Versão base</h3>' +
          (Object.hasOwn(change, "before") ? pre(change.before) : '<p class="dim">Ausente</p>') + '</div><div><h3>Versão comparada</h3>' +
          (Object.hasOwn(change, "after") ? pre(change.after) : '<p class="dim">Ausente</p>') + '</div></div></details>').join("") :
          empty("As definições são iguais")) + '</div>';
      dialog.querySelector("[data-close]").addEventListener("click", () => dialog.close());
      dialog.showModal();
    });
}

const runDeletionReasons = {
  active: "Execução ativa", scheduled: "Protegida pelo agendamento", related: "Tem execuções relacionadas",
};

function runTable(items, message, selectionMode) {
  const headings = ["Workflow", "Execução", "Status", "Correlação", "Iniciada em"];
  if (selectionMode) headings.unshift("Selecionar");
  const checkbox = run => {
    const blocked = selectionMode === "delete" && run.deletionStatus !== "eligible";
    const reasonID = "run-selection-" + escape(run.id);
    return '<input type="checkbox" class="run-select" value="' + escape(run.id) +
      '" aria-label="Selecionar execução ' + escape(run.id.slice(0, 10)) + '"' +
      (blocked ? ' disabled aria-describedby="' + reasonID + '"><small class="dim run-selection-reason" id="' + reasonID + '">' +
        escape(runDeletionReasons[run.deletionStatus] || "Exclusão indisponível") + '</small>' : '>');
  };
  return table(headings, items.map(r => [
    ...(selectionMode ? [checkbox(r)] : []),
    escape(r.name) + ' <small>v' + r.version + '</small> ' + environmentBadge(r.environment),
    '<a class="mono" href="' + runLink(r.id) + '">' + escape(r.id.slice(0, 10)) + '</a>',
    badge(r.status), escape(r.correlationId || "—"), date(r.createdAt),
  ]), empty(message));
}

async function runs(root, workflowName) {
  root.innerHTML = head("Execuções", workflowName ? 'Workflow <strong>' + escape(workflowName) + '</strong> · Todas as versões' :
    "Busque por workflow, ID de execução ou correlação.",
    workflowName ? '<a class="button" href="#/runs">Todas as execuções</a>' : "") +
    panel("Histórico de execuções", '<div id="results" aria-live="polite"></div>',
      '<form class="filters"><input name="q" type="search" placeholder="Buscar" aria-label="Buscar execuções">' +
      '<input name="from" type="date" aria-label="Data inicial"><input name="to" type="date" aria-label="Data final">' +
      '<select name="status" aria-label="Status"><option value="">Todos os status</option>' +
      ["QUEUED", "RUNNING", "PAUSED", "COMPLETED", "FAILED", "TIMED_OUT", "CANCELED"].map(s => '<option value="' + s + '">' + statuses[s] + '</option>').join("") +
      '</select><button class="button">Filtrar</button></form>');
  const form = root.querySelector("form");
  let request = 0;
  let selectionMode = isAdmin() ? "delete" : "";
  async function refresh(offset = 0) {
    const current = ++request;
    const query = new URLSearchParams(new FormData(form));
    if (workflowName) query.set("workflow", workflowName);
    for (const field of ["from", "to"]) {
      const dateValue = query.get(field);
      if (!dateValue) { query.delete(field); continue; }
      const boundary = new Date(dateValue + "T00:00:00");
      if (field === "to") boundary.setDate(boundary.getDate() + 1);
      query.set(field, boundary.toISOString());
    }
    query.set("offset", offset);
    if (selectionMode === "delete") query.set("includeDeletionStatus", "true");
    const results = root.querySelector("#results");
    try {
      const found = await api("/api/runs?" + query);
      if (current !== request) return;
      const hasSelection = selectionMode && found.items.length > 0;
      const selectAll = '<label class="check"><input type="checkbox" data-select-page> ' +
        (selectionMode === "delete" ? "Selecionar elegíveis desta página" : "Selecionar esta página") + '</label>';
      results.innerHTML = (hasSelection ? '<div class="row run-selection-bar">' + selectAll +
        (selectionMode === "delete" ? button("Excluir selecionadas", "delete-runs", "danger") + button("Ações em lote", "selection-mode") :
          button("Executar ação em lote", "bulk") + button("Voltar à seleção para exclusão", "selection-mode")) + '</div>' : "") +
        runTable(found.items, "Nenhuma execução encontrada", selectionMode) +
        '<div class="row table-foot"><small>' + found.total + ' resultado(s)</small><div class="row">' +
        (offset ? button("Anterior", "prev") : "") + (offset + 50 < found.total ? button("Próxima", "next") : "") + '</div></div>';
      action(results, "prev", () => refresh(offset - 50));
      action(results, "next", () => refresh(offset + 50));
      action(results, "selection-mode", () => {
        selectionMode = selectionMode === "delete" ? "bulk" : "delete";
        return refresh(offset);
      });
      const checkboxes = [...results.querySelectorAll(".run-select:enabled")];
      const selectedIDs = () => checkboxes.filter(input => input.checked).map(input => input.value);
      if (hasSelection) {
        const all = results.querySelector("[data-select-page]");
        const submit = results.querySelector('[data-action="' + (selectionMode === "delete" ? "delete-runs" : "bulk") + '"]');
        function syncSelection() {
          const count = selectedIDs().length;
          all.checked = checkboxes.length > 0 && count === checkboxes.length;
          all.indeterminate = count > 0 && !all.checked;
          submit.disabled = count === 0;
        }
        all.disabled = checkboxes.length === 0;
        all.addEventListener("change", () => {
          for (const checkbox of checkboxes) checkbox.checked = all.checked;
          syncSelection();
        });
        for (const checkbox of checkboxes) checkbox.addEventListener("change", syncSelection);
        syncSelection();
      }
      action(results, "delete-runs", () => {
        const ids = selectedIDs();
        if (!ids.length) return;
        confirmDeletion({
          title: "Excluir execuções selecionadas?", ...selectionTarget(found.items, ids), confirm: "Excluir execuções",
          description: "As execuções e suas tentativas serão exportadas e removidas do histórico.",
        }, "/api/runs/delete", "POST", { ids }, () => refresh());
      });
      action(results, "bulk", () => {
        const ids = selectedIDs();
        if (!ids.length) return;
        confirmBulkAction(found.items, ids, () => refresh(offset));
      });
    } catch (error) {
      results.textContent = error.message;
    }
  }
  form.addEventListener("submit", event => { event.preventDefault(); refresh(); });
  await refresh();
}

function selectionTarget(items, ids) {
  const selected = items.filter(item => ids.includes(item.id));
  if (ids.length === 1) return { target: selected[0].name + " · v" + selected[0].version, detail: ids[0], fields: "" };
  const names = [...new Set(selected.map(item => item.name))];
  return {
    target: ids.length + " execuções selecionadas", detail: names.length === 1 ? names[0] : names.length + " workflows",
    fields: '<details><summary>Ver execuções selecionadas</summary><ul class="confirmation-selection">' +
      selected.map(item => '<li>' + escape(item.name) + " · v" + item.version + '<br><code>' + escape(item.id) + '</code></li>').join("") +
      '</ul></details>',
  };
}

function confirmBulkAction(items, ids, refresh) {
  const choices = {
    pause: ["Pausar execuções", "O avanço das execuções em andamento será suspenso."],
    resume: ["Retomar execuções", "As execuções pausadas voltarão a avançar."],
    retry: ["Repetir falhas", "Serão criadas novas execuções para as falhas e os prazos esgotados, reaproveitando resultados quando possível."],
    restart: ["Reiniciar execuções", "Somente as execuções encerradas serão reiniciadas do início com os mesmos parâmetros. Ações externas podem se repetir."],
    cancel: ["Cancelar execuções", "As execuções ativas serão encerradas. As ações já realizadas não serão desfeitas."],
  };
  let outcome;
  const selection = selectionTarget(items, ids);
  const form = confirmation({
    title: "Aplicar ação em lote?", ...selection,
    fields: selection.fields + '<label>Ação<select name="action">' + Object.entries(choices).map(([key, [label]]) =>
      '<option value="' + key + '">' + label + '</option>').join("") + '</select></label>',
    confirm: choices.pause[0], description: choices.pause[1],
  }, async data => {
    outcome = await api("/api/runs/bulk", "POST", { ids, action: data.get("action") });
  }, async () => { await refresh(); displayJSON("Resultado das ações", outcome); });
  form.elements.action.addEventListener("change", ({ target }) => {
    const [label, description] = choices[target.value];
    updateConfirmation(form, label, description, target.value === "cancel");
  });
}

function updateConfirmation(form, label, description, danger) {
  const button = form.querySelector('[type="submit"]');
  button.textContent = label;
  button.className = "button " + (danger ? "destructive" : "primary");
  form.querySelector("#confirmation-description").textContent = description;
}

function approvalPanel(task, run) {
  if (!task.approval) return "";
  const binding = run.definition.steps.find(step => step.id === task.ref)?.extension;
  if (!binding) return "";
  const votes = task.approval.votes || {};
  const voters = (binding.channels || [binding]).flatMap(ch => ch.approvers.map(id => {
    const actor = [ch.id, ch.workspace, id].join("/");
    const key = binding.channels ? actor : id;
    return { actor, vote: Object.hasOwn(votes, key) ? votes[key] : null };
  }));
  const required = binding.policy === "any" ? 1 : binding.policy === "all" ? voters.length : Math.floor(voters.length / 2) + 1;
  const approved = voters.filter(v => v.vote === "approved").length;
  const rejected = voters.filter(v => v.vote === "rejected").length;
  return '<h3>Votação</h3><p>Aprovações ' + approved + ' de ' + required + ' · Rejeições ' + rejected +
    '</p>' + voters.map(({ actor, vote }) => {
      const label = vote === "approved" ? "Aprovou" : vote === "rejected" ? "Rejeitou" :
        task.status === "WAITING" && run.status === "RUNNING" ? "Aguardando voto" : "Sem voto";
      return '<p>' + escape(actor) + ' · ' + label + '</p>';
    }).join("");
}

function taskDetail(t, run) {
  const resolve = !t.approval && ["HUMAN", "YIELD"].includes(t.type) && t.status === "WAITING" ? button("Registrar decisão", "resolve-task", "primary") : "";
  const terminal = ["COMPLETED", "FAILED", "TIMED_OUT", "CANCELED"].includes(run.status);
  const settled = ["COMPLETED", "FAILED", "TIMED_OUT", "CANCELED", "SKIPPED"].includes(t.status);
  const payloadLinks = [...findPayloads(t.input), ...findPayloads(t.output)].filter((id, index, all) => all.indexOf(id) === index);
  const actions = isAdmin() ? resolve + (terminal && run.definition.restartable !== false ? button("Reexecutar daqui", "rerun-task") : "") +
    (!terminal && !settled && t.type !== "DECISION_JOIN" ? button("Ignorar etapa", "skip-task", "danger") : "") : "";
  const decisionKind = { human: "Humano", agent: "Agente de IA", joint: "Conjunta" };
  const decisionOutcome = { approved: "Aprovado", rejected: "Negado", other: "Outro", conflict: "Conflito" };
  const decision = t.decision ? '<p><strong>Decisão</strong> ' +
    [decisionKind[t.decision.kind], decisionOutcome[t.decision.outcome], t.decision.actor].filter(Boolean).map(escape).join(" · ") + '</p>' : "";
  return '<div class="row"><small>Tentativa ' + t.attempt + '</small>' + badge(t.status) + '</div><p class="dim">' +
    [t.type, t.queue, t.worker, date(t.startedAt || t.readyAt)].filter(Boolean).map(escape).join(" · ") + '</p>' +
    decision + approvalPanel(t, run) + (t.error ? '<p class="form-error">' + escape(t.error) + '</p>' : "") +
    '<div><h3>Entrada</h3>' + pre(t.input) + '</div><div><h3>Saída</h3>' +
    (t.output == null ? '<p class="dim">' + (settled ? 'Sem saída registrada.' : 'Ainda sem saída.') + '</p>' : pre(t.output)) + '</div>' +
    (t.child ? '<a class="text-link" href="' + runLink(t.child) + '">Abrir subworkflow</a>' : "") +
    (t.children?.length ? '<div class="row">' + t.children.map((id, index) =>
      '<a class="button" href="' + runLink(id) + '">' + escape(t.branches?.[index] || "Iteração " + (index + 1)) + '</a>').join("") + '</div>' : "") +
    (payloadLinks.length ? '<div class="row">' + payloadLinks.map(id =>
      button("Baixar payload " + escape(id.slice(0, 8)), "payload-" + id)).join("") + '</div>' : "") +
    (t.logs?.length ? '<div><h3>Logs</h3>' + history(t.logs, true) + '</div>' : "") + (actions ? '<div class="row">' + actions + '</div>' : "");
}

function bindTaskActions(inspector, run, task, refresh) {
  const context = { target: run.definition.name + " · " + task.ref, detail: run.id };
  action(inspector, "rerun-task", () => {
    let rerun;
    const headers = replayHeaders();
    confirmation({
      title: "Reexecutar a partir desta etapa?", ...context, confirm: "Iniciar reexecução",
      description: "Uma nova execução usará a entrada abaixo nesta etapa e reaproveitará resultados anteriores quando possível.",
      fields: jsonField("input", "Entrada da etapa", task.input || {}, 5),
    }, async data => {
      rerun = await api("/api/runs/" + segment(run.id) + "/rerun", "POST", {
        reRunFromTaskId: task.id, taskInput: parseJSON(data, "input"),
      }, { headers });
    }, () => { location.hash = runLink(rerun.id); });
  });
  action(inspector, "skip-task", () => confirmation({
    title: "Ignorar esta etapa?", ...context, dismiss: "Manter etapa", confirm: "Ignorar etapa", danger: true,
    description: "A etapa será marcada como ignorada. O workflow poderá avançar com a saída substituta.",
    fields: jsonField("output", "Saída substituta", {}, 4),
  }, data => api("/api/runs/" + segment(run.id) + "/skip/" + segment(task.ref), "POST", { taskOutput: parseJSON(data, "output") }),
  () => refresh(true)));
  action(inspector, "resolve-task", () => humanDecision(task.id, context, () => refresh(true)));
  for (const link of inspector.querySelectorAll('[data-action^="payload-"]')) {
    action(inspector, link.dataset.action, async () => {
      const id = link.dataset.action.slice(8);
      const response = await fetch("/api/payloads/" + segment(id), { headers: authHeaders() });
      if (!response.ok) throw new Error("Payload indisponível.");
      const download = document.createElement("a");
      const url = URL.createObjectURL(await response.blob());
      download.href = url;
      download.download = id + ".json";
      download.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    });
  }
}

function findPayloads(value) {
  if (!value || typeof value !== "object") return [];
  const ref = value.$payload;
  return [/^[a-f0-9]{64}$/.test(ref) ? ref : null, ...Object.values(value).flatMap(findPayloads)].filter(Boolean);
}

function history(logs, multiline = false) {
  return '<ol class="history">' + logs.map(log => '<li><small>' + date(log.at) + '</small> ' +
    (multiline ? '<span class="worker-log-message">' + escape(log.message) + '</span>' : escape(log.message)) + '</li>').join("") + '</ol>';
}

async function run(root, id, selectedTask) {
  const endpoint = "/api/runs/" + segment(id);
  const attemptPath = taskID => "/api/task-attempts/" + segment(taskID);
  let snapshot = await api(endpoint + "?view=compact");
  if (!root.isConnected) return;
  const steps = new Map(snapshot.definition.steps.map(step => [step.id, step]));
  let live = true;
  let timer, pending, detailRequest, pageRequest, searchTimer;
  let disconnected = false;
  let selection = null;
  let detail;
  let pageTasks = new Map();
  let attemptQuery = "", attemptOffset = 0, historyOffset = 0, historyRequest = 0;
  const pageSize = 25;
  const workerLogPageSize = 50;
  let workerLogOffset = 0, workerLogRequest, workerLogKey;
  const terminal = value => ["COMPLETED", "FAILED", "TIMED_OUT", "CANCELED"].includes(value.status);

  if (selectedTask) {
    const linked = await api(attemptPath(selectedTask)).catch(error => {
      if (error.status !== 404) throw error;
      return null;
    });
    if (linked?.runId === id) {
      selection = { ref: linked.task.ref, taskID: linked.task.id };
      detail = { task: linked.task };
    }
  }

  function paintInspector(top = 0, focus = false) {
    const inspector = root.querySelector("#run-inspector");
    if (!inspector) return;
    root.querySelector("batuta-flow")?.selectNode(selection?.ref);
    const step = steps.get(selection?.ref);
    inspector.hidden = !step;
    if (!step) {
      detailRequest?.abort();
      detail = null;
      inspector.replaceChildren();
      return;
    }
    const latest = snapshot.tasks[step.id]?.at(-1);
    const taskID = selection.taskID || latest?.id;
    const optionsKey = (latest?.attempt || 0) > 1 ? step.id + ":" + latest.attempt : "";
    const key = taskID && (taskID === latest?.id && !["COMPLETED", "FAILED", "TIMED_OUT", "CANCELED", "SKIPPED"].includes(latest.status) ?
      taskID + ":" + snapshot.updatedAt : taskID);
    const cachedTask = taskID && detail?.task?.id === taskID ? detail.task : null;
    const options = detail?.optionsKey === optionsKey ? detail.options : null;
    const canReuse = (!taskID || detail?.key === key) && (!optionsKey || !!options);
    const render = (task, available, error = "", scroll = top) => {
      inspector.innerHTML = '<header class="run-inspector-head"><h3 tabindex="-1" data-inspector-title>' + escape(step.id) +
        '</h3>' + button("Fechar detalhes", "close-inspector") + '</header><div class="run-inspector-body stack">' +
        (available?.length > 1 ? '<label>Tentativa<select data-attempt-select>' +
          available.map(item => '<option value="' + escape(item.id) + '"' + (item.id === taskID ? ' selected' : '') +
            '>' + item.attempt + ' · ' + escape(statuses[item.status] || item.status) + '</option>').join("") + '</select></label>' : "") +
        (error ? '<p class="form-error" role="alert">' + escape(error) + '</p>' + button("Tentar novamente", "reload-attempt") :
          task ? taskDetail(task, snapshot) : taskID ? '<p role="status">Carregando tentativa…</p>' :
            '<p>A etapa ainda não iniciou. A entrada e a saída aparecem aqui quando houver uma tentativa.</p>' +
            '<details data-pending-step><summary>Definição da etapa</summary><div></div></details>') + '</div>';
      inspector.querySelector(".run-inspector-body").scrollTop = scroll;
      if (task && !error) bindTaskActions(inspector, snapshot, task, refresh);
      const definition = inspector.querySelector("[data-pending-step]");
      definition?.addEventListener("toggle", async () => {
        const body = definition.lastElementChild;
        if (!definition.open || body.hasChildNodes()) return;
        body.textContent = "Carregando definição…";
        try {
          const result = await api(endpoint + "?" + new URLSearchParams({ view: "definition", ref: step.id }));
          if (body.isConnected) body.innerHTML = pre(result);
        } catch (error) {
          body.textContent = error.message;
        }
      });
    };
    detailRequest?.abort();
    render(cachedTask, options);
    if (focus) inspector.querySelector("[data-inspector-title]").focus({ preventScroll: true });
    if (canReuse) return;
    const controller = detailRequest = new AbortController();
    const request = { signal: controller.signal };
    const taskPromise = cachedTask && (detail.key === key || (detail.key === undefined && key === taskID)) ?
      Promise.resolve(cachedTask) : api(attemptPath(taskID), "GET", undefined, request).then(result => result.task);
    const optionsPromise = !optionsKey || options ? Promise.resolve(options) :
      api(endpoint + "/tasks?" + new URLSearchParams({ view: "summary", ref: step.id, limit: "200" }), "GET", undefined, request)
        .then(result => result.items);
    Promise.all([taskPromise, optionsPromise]).then(([task, available]) => {
      if (controller.signal.aborted || !inspector.isConnected) return;
      detail = { key, optionsKey, task, options: available };
      const focused = inspector.contains(document.activeElement) ? document.activeElement : null;
      const actionName = focused?.dataset.action;
      const selector = actionName ? '[data-action="' + CSS.escape(actionName) + '"]' :
        focused?.matches("[data-attempt-select]") ? "[data-attempt-select]" : "[data-inspector-title]";
      render(task, available, "", inspector.querySelector(".run-inspector-body").scrollTop);
      if (focused) inspector.querySelector(selector)?.focus({ preventScroll: true });
    }).catch(error => {
      if (!controller.signal.aborted && inspector.isConnected) render(cachedTask, options, error.message);
    });
  }

  async function paintAttempts(focusAction) {
    pageRequest?.abort();
    const controller = pageRequest = new AbortController();
    const list = root.querySelector("[data-attempts-page]");
    const query = new URLSearchParams({ view: "summary", q: attemptQuery, limit: pageSize, offset: attemptOffset });
    try {
      const result = await api(endpoint + "/tasks?" + query, "GET", undefined, { signal: controller.signal });
      if (controller.signal.aborted || !list.isConnected) return;
      if (attemptOffset && attemptOffset >= result.total) {
        attemptOffset = Math.max(0, Math.ceil(result.total / pageSize) - 1) * pageSize;
        return paintAttempts(focusAction);
      }
      const tasks = result.items;
      pageTasks = new Map(tasks.map(task => [task.id, task]));
      list.innerHTML = (tasks.length ? durationTimeline(tasks, id) :
        empty(attemptQuery ? "Nenhuma tentativa corresponde à busca" : "Nenhuma etapa iniciada")) +
        '<div class="row table-foot"><small role="status">' + (tasks.length ? (attemptOffset + 1) + '–' +
          (attemptOffset + tasks.length) + ' de ' + result.total : '0 tentativas') + '</small><div class="row">' +
        (attemptOffset > 0 ? button("Anterior", "previous-attempts") : "") +
        (attemptOffset + pageSize < result.total ? button("Próxima", "next-attempts") : "") + '</div></div>';
      refreshDurations(root, snapshot, pageTasks);
      if (focusAction) (list.querySelector('[data-action="' + focusAction + '"]') || root.querySelector("[data-attempt-search]"))
        .focus({ preventScroll: true });
    } catch (error) {
      if (!controller.signal.aborted && list.isConnected) list.textContent = error.message;
    }
  }

  async function paintHistory() {
    const panel = root.querySelector("#run-history");
    if (!panel.open) return;
    const request = ++historyRequest;
    const body = panel.querySelector("[data-run-history]");
    try {
      const page = await api(endpoint + "/history?" + new URLSearchParams({ limit: 50, offset: historyOffset }));
      if (request !== historyRequest || !panel.isConnected || !panel.open) return;
      body.innerHTML = history(page.items) + '<div class="row table-foot">' +
        (historyOffset > 0 ? button("Anterior", "previous-history") : "") +
        (historyOffset + 50 < page.total ? button("Próxima", "next-history") : "") + '</div>';
    } catch (error) {
      if (request === historyRequest && panel.isConnected) body.textContent = error.message;
    }
  }

  async function paintWorkerLogs(focusAction) {
    const panel = root.querySelector("#run-worker-logs");
    if (!panel.open) {
      workerLogRequest?.abort();
      workerLogKey = undefined;
      return;
    }
    const key = workerLogOffset + ":" + (workerLogOffset ? "older" : snapshot.workerLogTotal ?? snapshot.updatedAt);
    if (workerLogKey === key) return;
    workerLogKey = key;
    workerLogRequest?.abort();
    const controller = workerLogRequest = new AbortController();
    const body = panel.querySelector("[data-worker-logs]");
    try {
      const query = new URLSearchParams({ limit: workerLogPageSize, offset: workerLogOffset });
      const page = await api(endpoint + "/worker-logs?" + query, "GET", undefined, { signal: controller.signal });
      if (controller.signal.aborted || !panel.isConnected || !panel.open) return;
      const top = body.scrollTop;
      body.innerHTML = (page.items.length ? '<ol class="history worker-logs">' + page.items.map(log =>
        '<li><div class="row"><small>' + date(log.at) + '</small><a class="text-link" href="' + runLink(id, log.taskId) + '">' +
        escape(log.ref) + ' · Tentativa ' + log.attempt + '</a>' + (log.worker ? '<small>' + escape(log.worker) + '</small>' : "") +
        '</div><p class="worker-log-message">' + escape(log.message) + '</p></li>').join("") + '</ol>' :
        '<p class="dim">Nenhum log de worker nesta execução.</p>') +
        (page.total > workerLogPageSize ? '<div class="row table-foot"><small>' + (workerLogOffset + 1) + '–' +
          (workerLogOffset + page.items.length) + ' de ' + page.total + '</small><div class="row">' +
          (workerLogOffset > 0 ? button("Mais recentes", "newer-worker-logs") : "") +
          (workerLogOffset + workerLogPageSize < page.total ? button("Mais antigos", "older-worker-logs") : "") + '</div></div>' : "");
      body.scrollTop = focusAction ? 0 : top;
      if (focusAction) (body.querySelector('[data-action="' + focusAction + '"]') || panel.querySelector("summary"))
        .focus({ preventScroll: true });
    } catch (error) {
      if (controller.signal.aborted || !body.isConnected) return;
      workerLogKey = undefined;
      body.innerHTML = '<p role="alert">' + escape(error.message) + '</p>' + button("Tentar novamente", "retry-worker-logs");
    }
  }

  function paint() {
    const active = root.contains(document.activeElement) ? document.activeElement : null;
    const flow = root.querySelector("batuta-flow");
    const graphPosition = flow?.position();
    const expanded = new Set([...root.querySelectorAll("batuta-flow details[open][id]")].map(item => item.id));
    const inspectorTop = root.querySelector(".run-inspector-body")?.scrollTop;
    renderRun(root, id, snapshot, refresh, () => {
      live = !live;
      paint();
      if (live) refresh();
      else {
        clearTimeout(timer);
        pending?.abort();
      }
    }, live, disconnected);
    const next = root.querySelector("batuta-flow");
    paintInspector(inspectorTop);
    if (next !== flow) next?.restore(graphPosition);
    for (const item of root.querySelectorAll("batuta-flow details[id]")) if (expanded.has(item.id)) item.open = true;
    for (const attribute of ["data-action", "data-flow", "data-task", "data-inspect-node"]) {
      const value = active?.getAttribute(attribute);
      if (value) root.querySelector('[' + attribute + '="' + CSS.escape(value) + '"]')?.focus({ preventScroll: true });
    }
    const focus = ["[data-inspector-title]", "[data-attempt-select]"].find(item => active?.matches(item));
    if (focus) root.querySelector(focus)?.focus({ preventScroll: true });
    if (!searchTimer) paintAttempts();
    paintHistory();
    paintWorkerLogs();
  }

  function closeInspector() {
    const ref = selection?.ref;
    selection = null;
    paintInspector();
    if (ref) root.querySelector('[data-inspect-node="' + CSS.escape(ref) + '"]')?.focus({ preventScroll: true });
  }

  root.addEventListener("click", event => {
    const control = event.target.closest("[data-inspect-node], [data-task], [data-action]");
    if (!control) return;
    const actionName = control.dataset.action;
    if (actionName === "close-inspector") return closeInspector();
    if (actionName === "reload-attempt") return paintInspector();
    if (actionName === "retry-worker-logs") return paintWorkerLogs();
    if (["newer-worker-logs", "older-worker-logs"].includes(actionName)) {
      control.parentElement.querySelectorAll("button").forEach(button => { button.disabled = true; });
      workerLogOffset += actionName === "older-worker-logs" ? workerLogPageSize : -workerLogPageSize;
      return paintWorkerLogs(actionName);
    }
    if (["previous-attempts", "next-attempts"].includes(actionName)) {
      attemptOffset += actionName === "next-attempts" ? pageSize : -pageSize;
      paintAttempts(actionName);
      return;
    }
    if (["previous-history", "next-history"].includes(actionName)) {
      historyOffset += actionName === "next-history" ? 50 : -50;
      paintHistory();
      return;
    }
    const attempt = pageTasks.get(control.dataset.task);
    if (!attempt && !control.dataset.inspectNode) return;
    if (event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    selection = attempt ? { ref: attempt.ref, taskID: attempt.id } : { ref: control.dataset.inspectNode };
    paintInspector(0, true);
    if (attempt) root.querySelector("[data-inspector-title]")?.scrollIntoView({ block: "nearest" });
  });
  root.addEventListener("input", ({ target }) => {
    if (!target.matches("[data-attempt-search]")) return;
    attemptQuery = target.value;
    attemptOffset = 0;
    clearTimeout(searchTimer);
    searchTimer = setTimeout(() => {
      searchTimer = null;
      paintAttempts();
    }, 150);
  });
  root.addEventListener("change", ({ target }) => {
    if (!target.matches("[data-attempt-select]")) return;
    selection.taskID = target.value;
    paintInspector(0, true);
  });
  root.addEventListener("keydown", event => {
    if (event.key === "Escape" && event.target.closest(".run-inspector")) {
      event.preventDefault();
      closeInspector();
    }
  });

  async function refresh(force = false) {
    clearTimeout(timer);
    if (!root.isConnected || (!force && (!live || terminal(snapshot)))) return;
    if (!force && (dialog.open || document.hidden)) {
      timer = setTimeout(refresh, 1000);
      return;
    }
    pending?.abort();
    const controller = new AbortController();
    pending = controller;
    try {
      const query = new URLSearchParams({ after: snapshot.updatedAt, wait: "10", view: "compact" });
      const next = await api(force ? endpoint + "?view=compact" : endpoint + "/changes?" + query, "GET", undefined, { signal: controller.signal });
      if (!root.isConnected || controller.signal.aborted) return;
      const recovered = disconnected;
      disconnected = false;
      if (next) snapshot = { ...snapshot, ...next };
      if (next || recovered) paint();
    } catch (error) {
      if (controller.signal.aborted) return;
      if (force) announce(error.message);
      if (!disconnected) {
        disconnected = true;
        paint();
      }
    } finally {
      if (pending === controller && root.isConnected && live && !terminal(snapshot)) {
        timer = setTimeout(refresh, disconnected ? 2500 : 50);
      }
    }
  }


  paint();
  root.querySelector("#run-history").addEventListener("toggle", paintHistory);
  root.querySelector("#run-worker-logs").addEventListener("toggle", () => paintWorkerLogs());
  refresh();
  const previousCleanup = cleanup;
  const clock = setInterval(() => {
    if (!terminal(snapshot) && !document.hidden) refreshDurations(root, snapshot, pageTasks);
  }, 1000);
  cleanup = () => {
    previousCleanup?.();
    clearTimeout(timer);
    clearTimeout(searchTimer);
    clearInterval(clock);
    pending?.abort();
    detailRequest?.abort();
    pageRequest?.abort();
    workerLogRequest?.abort();
  };
}

function runTarget(run) {
  const name = run.implicit ? run.definition.description : run.definition.name;
  return { target: name + " · v" + run.definition.version, detail: run.id };
}

function restartRun(run) {
  const active = ["RUNNING", "PAUSED", "QUEUED"].includes(run.status);
  const headers = replayHeaders();
  let result;
  const form = confirmation({
    title: active ? "Cancelar e reiniciar esta execução?" : "Reiniciar esta execução?",
    ...runTarget(run), danger: active, dismiss: active ? "Manter execução" : "Voltar",
    confirm: active ? "Cancelar e reiniciar" : "Reiniciar execução",
    description: (active ? "A execução atual será cancelada. " : "") +
      "A nova execução usará a mesma versão desde a primeira etapa. O histórico será preservado e ações externas poderão se repetir." +
      (run.parentId ? " A nova execução será independente da execução pai." : "") +
      (active && run.parentId ? " O cancelamento poderá causar falha na execução pai." : ""),
    fields: '<fieldset><legend>Parâmetros</legend>' +
      '<label class="check"><input type="radio" name="mode" value="same" checked> Usar os mesmos parâmetros</label>' +
      '<label class="check"><input type="radio" name="mode" value="edit"> Editar parâmetros</label></fieldset>' +
      '<fieldset class="stack restart-fields" disabled hidden></fieldset>',
  }, async data => {
    const body = data.get("mode") === "edit" ? startParameters(data) : active ? {} : undefined;
    if (active) body.cancelCurrent = true;
    result = await api("/api/runs/" + segment(run.id) + "/restart", "POST", body, { headers });
  }, () => { location.hash = runLink(result.id); });
  const fields = form.querySelector(".restart-fields");
  form.addEventListener("change", ({ target }) => {
    if (target.name !== "mode") return;
    fields.hidden = fields.disabled = target.value !== "edit";
    if (!fields.hidden && !fields.hasChildNodes()) fields.innerHTML = startFields(run);
    form.querySelector(".form-error").hidden = true;
  });
}

function confirmRunAction(run, name, refresh) {
  const options = {
    cancel: {
      title: "Cancelar esta execução?", dismiss: "Manter execução", confirm: "Cancelar execução", danger: true,
      description: "A execução será encerrada e as etapas pendentes serão canceladas. Ações já realizadas não serão desfeitas." +
        (run.parentId ? " O cancelamento poderá causar falha na execução pai." : ""),
    },
    pause: {
      title: "Pausar esta execução?", dismiss: "Manter em execução", confirm: "Pausar execução",
      description: "O workflow deixará de avançar até você retomá-lo. A execução continuará ocupando uma vaga.",
    },
    resume: {
      title: "Retomar esta execução?", dismiss: "Manter pausada", confirm: "Retomar execução",
      description: "O workflow voltará a avançar a partir das etapas pendentes.",
    },
    retry: {
      title: "Repetir tarefas com falha?", confirm: "Repetir tarefas",
      description: "Uma nova execução reaproveitará os resultados concluídos quando possível. As demais etapas serão processadas novamente.",
    },
  };
  let result;
  const headers = name === "retry" ? replayHeaders() : {};
  confirmation({ ...options[name], ...runTarget(run) }, async () => {
    result = await api("/api/runs/" + segment(run.id) + "/" + name, "POST", undefined, { headers });
  }, () => run.id === result.id ? refresh(true) : location.hash = runLink(result.id));
}

function renderRun(root, id, r, refresh, toggleLive, live, disconnected) {
  const allowed = {
    QUEUED: [["restart", "Reiniciar"], ["cancel", "Cancelar"]],
    RUNNING: [["pause", "Pausar"], ["restart", "Reiniciar"], ["cancel", "Cancelar"]],
    PAUSED: [["resume", "Retomar"], ["restart", "Reiniciar"], ["cancel", "Cancelar"]],
    FAILED: [["retry", "Repetir tarefas"], ["restart", "Reiniciar"]],
    TIMED_OUT: [["retry", "Repetir tarefas"], ["restart", "Reiniciar"]],
    COMPLETED: [["restart", "Reiniciar"]], CANCELED: [["restart", "Reiniciar"]],
  }[r.status] || [];
  const visibleActions = isAdmin() ? allowed.filter(([name]) => name !== "restart" || r.definition.restartable !== false) : [];
  if (!root.querySelector("[data-run-info]")) {
    root.innerHTML = '<div data-run-info></div>' +
      panel("Fluxo da execução", '<div data-run-graph></div>', '<small data-run-live></small>') +
      panel("Tentativas e logs", '<div class="panel-body stack"><h3>Duração por tentativa</h3>' +
        '<input type="search" data-attempt-search aria-label="Buscar etapa ou tentativa" placeholder="Buscar etapa ou tentativa">' +
        '<div data-attempts-page></div></div>') +
      '<details class="panel run-history" id="run-worker-logs"><summary></summary><div class="panel-body" data-worker-logs></div></details>' +
      '<div data-run-signals></div><div data-run-io></div>' +
      '<details class="panel run-history" id="run-history"><summary></summary><div class="panel-body" data-run-history></div></details>';
  }
  root.querySelector("[data-run-info]").innerHTML = head(r.implicit ? r.definition.description : r.definition.name, '<code>' + escape(r.id) + '</code> · ' + environmentBadge(r.definition.environment) + ' · ' + badge(r.status),
    button("Atualizar", "refresh") + button("Execuções relacionadas", "relations") +
    (["QUEUED", "RUNNING", "PAUSED"].includes(r.status) ?
      '<button class="button" data-action="live" aria-pressed="' + live + '">Atualização automática</button>' : "") +
    visibleActions.map(([name, label]) => button(label, name, name === "cancel" ? "danger" : "")).join("") +
    (isAdmin() && ["COMPLETED", "FAILED", "TIMED_OUT", "CANCELED"].includes(r.status) ?
      button("Excluir execução", "delete-run", "danger") : "")) +
    panel("Detalhes da execução", '<div class="panel-body row">' +
      '<a class="text-link" href="' + runLink(id, "definition") + '">Definição v' + r.definition.version + '</a>' +
      '<span>·</span><span>' + (r.status === "QUEUED" ? "Recebida em " : "Iniciada em ") + date(r.startedAt || r.createdAt) + '</span>' +
      (r.correlationId ? '<span>· Correlação <code>' + escape(r.correlationId) + '</code></span>' : "") +
      (r.parentId ? '<a href="' + runLink(r.parentId) + '">Execução pai</a>' : "") +
      (r.previousId ? '<a href="' + runLink(r.previousId) + '">Execução anterior</a>' : "") +
      (r.triggerEventId ? button("Ver evento de origem", "trigger-event") : "") + '</div>' +
      (r.status === "QUEUED" ? '<p class="panel-body">Aguardando uma vaga no limite de execuções simultâneas.</p>' : "") +
      (r.reasonForIncompletion ? '<p class="panel-body form-error">' + escape(r.reasonForIncompletion) + '</p>' : ""));
  const host = root.querySelector("[data-run-graph]");
  const flow = host.querySelector("batuta-flow");
  if (flow?.virtual) {
    graph(r.definition, r.tasks, null, id, flow);
  } else {
    host.innerHTML = graph(r.definition, r.tasks, null, id);
  }
  const liveLabel = root.querySelector("[data-run-live]");
  liveLabel.textContent = disconnected && live ? "Reconectando atualização ao vivo" :
    live && !["COMPLETED", "FAILED", "TIMED_OUT", "CANCELED"].includes(r.status) ? "Ao vivo" : "";
  liveLabel.hidden = !liveLabel.textContent;
  root.querySelector("[data-run-signals]").innerHTML = signalPanel(r);
  const io = root.querySelector("[data-run-io]");
  io.innerHTML = panel("Entrada e saída", '<div class="split panel-body"><div><h3>Entrada</h3>' + pre(r.input) +
    '</div><div><h3>Saída</h3>' + pre(r.output) + '</div></div>');
  root.querySelector("#run-history summary").textContent = "Linha do tempo · " + r.historyTotal + " registros";
  root.querySelector("#run-worker-logs summary").textContent = "Logs dos workers" +
    (r.workerLogTotal === undefined ? "" : " · " + r.workerLogTotal + (r.workerLogTotal === 1 ? " registro" : " registros"));
  action(root, "refresh", () => refresh(true));
  action(root, "live", toggleLive);
  action(root, "trigger-event", () => showEventDetails(r.triggerEventId));
  action(root, "relations", () => showRunRelations(id));
  action(root, "delete-run", () => confirmDeletion({
    title: "Excluir esta execução?", ...runTarget(r), dismiss: "Manter execução", confirm: "Excluir execução",
    description: "A execução e suas tentativas serão exportadas e removidas do histórico.",
  }, "/api/runs/" + segment(id), "DELETE", undefined, () => { location.hash = "#/runs"; }));
  bindSignalPanel(root, r, refresh);
  for (const [name] of visibleActions) {
    action(root, name, () => name === "restart" ? restartRun(r) : confirmRunAction(r, name, refresh));
  }
}

async function showRunRelations(id) {
  const related = await api("/api/runs/" + segment(id) + "/relations");
  const children = table(["Workflow", "Etapa de origem", "Status", "Iniciada em"], related.children.map(child => [
    '<a href="' + runLink(child.id) + '">' + escape(child.name) + ' · v' + child.version + '</a>',
    child.taskRef ? escape(child.taskRef) + ' · tentativa ' + child.attempt : "—",
    badge(child.status), date(child.createdAt),
  ]), empty("Nenhuma execução filha"));
  dialog.innerHTML = '<header class="panel-head"><h2 id="modal-title">Execuções relacionadas</h2>' +
    '<button type="button" class="button" data-close>Fechar</button></header><div class="panel-body stack">' +
    '<div><h3>Execuções pai</h3>' + runTable(related.ancestors, "Nenhuma execução pai") + '</div>' +
    '<div><h3>Execuções filhas · ' + related.childrenTotal + '</h3>' + children + '</div>' +
    (related.previous ? '<div><h3>Execução anterior</h3>' + runTable([related.previous], "") + '</div>' : "") +
    '<div><h3>Reexecuções · ' + related.reExecutionsTotal + '</h3>' + runTable(related.reExecutions, "Nenhuma reexecução") + '</div></div>';
  dialog.querySelector("[data-close]").addEventListener("click", () => dialog.close());
  dialog.querySelectorAll("a").forEach(link => link.addEventListener("click", () => dialog.close()));
  dialog.showModal();
}

function durationTimeline(tasks, runID) {
  return '<div class="run-timing"><p class="timing-total"><strong data-timing-total></strong>' +
    '<small><span class="timing-key queued"></span>Na fila <span class="timing-key active"></span>Em andamento ou aguardando</small></p>' +
    tasks.map(task => '<div class="timing-row" data-timing-id="' + escape(task.id) + '">' +
      '<a href="' + runLink(runID, task.id) + '" data-task="' + escape(task.id) + '" aria-label="Abrir tentativa ' + task.attempt + ' de ' + escape(task.ref) + '">' +
      escape(task.ref) + ' <small>· ' + task.attempt + '</small></a><div class="timing-track" aria-hidden="true">' +
      '<span class="timing-segment queued"></span><span class="timing-segment active" data-status="' + escape(task.status) + '"></span></div>' +
      '<small data-timing-label></small></div>').join("") + '</div>';
}

function elapsed(milliseconds) {
  if (milliseconds < 1000) return Math.round(milliseconds) + " ms";
  const seconds = Math.floor(milliseconds / 1000);
  const minutes = Math.floor(seconds / 60);
  const hours = Math.floor(minutes / 60);
  if (hours) return hours + " h " + (minutes % 60) + " min";
  if (minutes) return minutes + " min " + (seconds % 60) + " s";
  return seconds + " s";
}

function refreshDurations(root, run, tasks) {
  const total = root.querySelector("[data-timing-total]");
  if (!total) return;
  const origin = Date.parse(run.createdAt);
  const closed = ["COMPLETED", "FAILED", "TIMED_OUT", "CANCELED"].includes(run.status);
  const end = closed ? Date.parse(run.updatedAt) : Math.max(Date.now(), Date.parse(run.updatedAt));
  const span = Math.max(1, end - origin);
  total.textContent = elapsed(span) + (closed ? " no total" : " desde o início");
  const percent = ms => Math.min(100, Math.max(0, ms / span * 100)) + "%";
  for (const row of root.querySelectorAll("[data-timing-id]")) {
    const task = tasks.get(row.dataset.timingId);
    if (!task) continue;
    const created = Date.parse(task.createdAt);
    const ended = task.endedAt ? Date.parse(task.endedAt) : end;
    const started = task.startedAt ? Math.min(ended, Date.parse(task.startedAt)) : ended;
    const queue = Math.max(0, started - created);
    const processing = Math.max(0, ended - started);
    const segments = row.querySelectorAll(".timing-segment");
    segments[0].style.left = percent(created - origin);
    segments[0].style.width = percent(queue);
    segments[1].style.left = percent(started - origin);
    segments[1].style.width = percent(processing);
    row.title = "Na fila " + elapsed(queue) + " · em andamento ou aguardando " + elapsed(processing);
    row.querySelector("[data-timing-label]").textContent = elapsed(queue + processing);
  }
}

function signalPanel(run) {
  const signals = run.signals || [];
  const used = run.definition.steps.some(step => step.type === "WAIT_SIGNAL");
  if (!used && !signals.length) return "";
  const rows = signals.map(message => [
    button(escape(message.name), "signal-" + message.id),
    message.consumedAt ? "Consumido" : "Pendente",
    date(message.receivedAt),
    escape(message.taskRef || "—"),
  ]);
  const available = ["QUEUED", "RUNNING", "PAUSED"].includes(run.status);
  return panel("Sinais desta execução", table(["Sinal", "Status", "Recebido em", "Etapa"], rows,
    empty("Nenhum sinal recebido")), available ? writeButton("Enviar sinal", "send-signal", "primary") : "");
}

function bindSignalPanel(root, run, refresh) {
  for (const signal of run.signals || []) {
    action(root, "signal-" + signal.id, () => displayJSON(signal.name, signal.payload, "Recebido em " + date(signal.receivedAt)));
  }
  action(root, "send-signal", () => {
    const waiting = run.definition.steps.find(step => step.type === "WAIT_SIGNAL" && run.tasks[step.id]?.at(-1)?.status === "WAITING");
    const headers = replayHeaders();
    let result;
    confirmation({
      title: "Enviar sinal para esta execução?", ...runTarget(run), confirm: "Enviar sinal",
      description: "O sinal poderá liberar uma etapa que aguarda esse evento.",
      fields: inputField("name", "Nome do sinal", waiting?.signal || "", "required") + jsonField("payload", "Payload do sinal", {}, 5),
    }, async data => {
      result = await api("/api/runs/" + segment(run.id) + "/signals", "POST", {
        name: data.get("name").trim(), payload: parseJSON(data, "payload"),
      }, { headers });
    }, () => {
      announce(result.consumedAt ? "Sinal consumido." : "Sinal registrado.");
      return refresh(true);
    });
  });
}

function humanDecision(taskID, context, after) {
  const approve = "A aprovação será registrada e o workflow poderá avançar com a saída informada.";
  const form = confirmation({
    title: "Registrar decisão nesta etapa?", ...context, description: approve, confirm: "Aprovar etapa",
    fields: '<label>Decisão<select name="decision"><option value="approve">Aprovar</option><option value="reject">Rejeitar</option></select></label>' +
      jsonField("output", "Saída JSON", {}, 4),
  }, data => api("/api/tasks/" + segment(taskID) + "/resolve", "POST",
    { output: parseJSON(data, "output"), reject: data.get("decision") === "reject" }), after);
  form.elements.decision.addEventListener("change", ({ target }) => {
    const reject = target.value === "reject";
    updateConfirmation(form, reject ? "Rejeitar etapa" : "Aprovar etapa",
      reject ? "A rejeição será registrada e poderá causar a falha da execução." : approve, reject);
  });
}

async function decisions(root) {
  root.innerHTML = head("Decisões", "Acompanhe as etapas que aguardam uma decisão humana.") +
    panel("Pendências", '<form id="decisions-filter" class="filters">' +
      '<input name="workflow" placeholder="Workflow" aria-label="Workflow da pendência">' +
      '<select name="type" aria-label="Tipo da pendência"><option value="">Todos os tipos</option>' +
      '<option value="HUMAN">Aprovação humana</option><option value="YIELD">Retomada manual</option></select>' +
      '<button type="submit" class="button">Buscar pendências</button></form><div id="decisions-list" aria-live="polite"></div>');
  await mountPagedSearch(root, "decisions", "/api/human-tasks", (target, items, refresh) => {
    target.innerHTML = table(["Etapa", "Workflow", "Aguardando desde", "Prazo", "Prioridade", "Ações"], items.map((item, index) => [
      '<a href="' + runLink(item.runId, item.taskId) + '">' + escape(item.ref) + '</a>' +
        '<br><small>' + (item.type === "HUMAN" ? "Aprovação humana" : "Retomada manual") + '</small>',
      escape(item.workflow) + ' · v' + item.version,
      date(item.createdAt), date(item.deadline), item.priority,
      item.external ? "Pela extensão" : writeButton("Registrar decisão", "decision-" + index),
    ]), empty("Nenhuma etapa aguardando decisão"));
    items.forEach((item, index) => action(target, "decision-" + index, () => humanDecision(item.taskId,
      { target: item.workflow + " · " + item.ref, detail: item.runId }, refresh)));
  });
}

function transportPath(key) {
  const [queue, domain = ""] = key.split("@");
  return "/api/queues/" + segment(queue) + "/transport?" + new URLSearchParams({domain});
}

function chooseQueue() {
  const attrs = 'maxlength="80" pattern="[A-Za-z0-9][A-Za-z0-9_\\-]{0,79}"';
  let key, info;
  modal("Configurar fila", '<div class="split">' + inputField("queue", "Fila", "", "required " + attrs) +
    inputField("domain", "Domínio (opcional)", "", attrs) + '</div>' +
    '<small>Use o nome definido na etapa WORKER. Deixe o domínio vazio para usar o padrão.</small>',
    "Continuar", async data => {
      key = data.get("queue") + (data.get("domain") ? "@" + data.get("domain") : "");
      info = await api(transportPath(key));
    }, () => transportModal(key, info));
}

function transportModal(key, info) {
  const {current, subject, profiles = []} = info;
  const available = info.postgres && profiles?.length;
  const path = transportPath(key);
  const choice = (value, title, description, disabled = false) =>
    '<label class="transport-option"><input required type="radio" name="mode" value="' + value + '"' +
    (current.mode === value && !disabled ? " checked" : "") + (disabled ? " disabled" : "") +
    '><span><strong>' + title + '</strong><small>' + description + '</small></span></label>';
  const payload = data => ({
    mode: data.get("mode"), revision: current.revision || "",
    ...(data.get("mode") === "jetstream" ? {profile: data.get("profile"), stream: data.get("stream").trim()} : {}),
  });
  const form = modal("Transporte da fila",
    '<div class="transport-scope"><strong>' + escape(key) + '</strong> · ' +
      (info.override ? "Definido no console" : "Padrão da instalação") + '</div>' +
    '<div class="split">' +
      choice("http", "HTTP", "O worker consulta a API e aguarda uma tarefa.") +
      choice("jetstream", "NATS JetStream", "O aviso chega pelo NATS. A reserva continua pela API.", !available) +
    '</div>' +
    (!available ? '<p class="form-error">' + (info.postgres ?
      'Nenhum perfil NATS disponível. Monte o arquivo de perfis nas réplicas e reabra esta tela.' :
      'O transporte dinâmico requer PostgreSQL. Esta instalação usa HTTP.') + '</p>' : "") +
    '<fieldset class="transport-fields" hidden><div class="split"><label>Conexão NATS<select name="profile" required>' +
      (current.profile && !profiles?.includes(current.profile) ? '<option selected disabled value="">Perfil indisponível</option>' : "") +
      (profiles || []).map(name => '<option' + (name === current.profile ? " selected" : "") + '>' + escape(name) + '</option>').join("") +
      '</select></label>' + inputField("stream", "Stream existente", current.stream, 'required maxlength="96" placeholder="Detectar ao testar"') +
    '</div><div>Assunto <code>' + escape(subject) + '</code></div>' +
    '<small>Configure um consumidor pull durável para este assunto e um worker compatível. Deixe o stream vazio para detectá-lo no teste. Nenhuma mensagem será publicada.</small>' +
    '<div class="row">' + button("Testar conexão", "test-stream") + '<span role="status"></span></div></fieldset>' +
    (info.override ? '<label class="check"><input type="radio" name="mode" value="default"> Restaurar padrão da instalação (' +
      (info.default ? 'JetStream · ' + escape(info.default) : 'HTTP') + ')</label>' : "") +
    '<small>As réplicas aplicam a mudança sem reiniciar. Tarefas em andamento mantêm a reserva. Ao voltar para HTTP, mantenha workers de polling ativos.</small>',
    "Salvar transporte", data => api(path, "PUT", payload(data)), async () => {
      announce("Configuração salva. As réplicas buscam alterações a cada segundo.");
      const target = form.elements.mode.value === "default" ? "#/workers" : "#/workers/" + segment(key);
      if (location.hash === target) await route();
      else location.hash = target;
    });
  const fields = form.querySelector("fieldset");
  const result = fields.querySelector('[role="status"]');
  const test = fields.querySelector("button");
  let generation = 0;
  function update() {
    generation++;
    fields.hidden = fields.disabled = form.elements.mode.value !== "jetstream";
    result.textContent = "";
    form.querySelector('[type="submit"]').disabled = !info.postgres || !form.elements.mode.value;
  }
  update();
  form.addEventListener("input", update);
  action(form, "test-stream", async () => {
    if (!fields.querySelector("select").reportValidity()) return;
    const check = ++generation;
    test.disabled = true;
    result.textContent = "Consultando…";
    try {
      const {stream} = await api(path.replace("/transport?", "/transport/test?"), "POST", payload(new FormData(form)));
      if (check === generation) {
        form.elements.stream.value = stream;
        result.textContent = "Conexão e assunto confirmados.";
      }
    } catch (error) {
      if (check === generation) result.textContent = error.message;
    } finally { test.disabled = false; }
  });
}

async function workers(root) {
  const [workers, queues] = await Promise.all([api("/api/workers"), api("/api/queues")]);
  root.innerHTML = head("Workers", "Acompanhe filas e a última consulta de cada worker.", button("Atualizar", "refresh") +
    '<a class="button" href="#/workers/-failures">Falhas de tarefas</a>' +
    (isAdmin() ? '<a class="button" href="#/settings/credentials">Credenciais de workers</a>' : "")) +
    panel("Filas", table(["Fila", "Estado", "Transporte", "Aguardando", "Com atraso", "Em execução"], Object.entries(queues).sort().map(([name, stats]) =>
      ['<a href="#/workers/' + segment(name) + '">' + escape(name) + '</a>', stats.paused ? badge("PAUSED") : "Ativa",
        stats.jetstream ? "JetStream" : "HTTP", stats.queued, stats.delayed || 0, stats.running]), empty("Nenhuma fila registrada")), writeButton("Configurar fila", "configure-queue")) +
    panel("Workers registrados", table(["Worker", "Fila", "Domínio", "Última consulta"], workers.map(worker =>
      [escape(worker.id), escape(worker.queue), escape(worker.domain || "—"), date(worker.seenAt)]), empty("Nenhum worker fez polling ainda")));
  action(root, "configure-queue", chooseQueue);
  action(root, "refresh", route);
}

async function workerFailureView(root, key) {
  const [queue, domain = ""] = key ? key.split("@") : [];
  const scope = queue ? { queue, domain } : {};
  root.innerHTML = head("Falhas de tarefas",
    queue ? "Fila " + escape(queue) + (domain ? " · " + escape(domain) : " · domínio padrão") :
      "Tentativas de workers em execuções encerradas com erro.",
    '<a class="button" href="#/workers' + (key ? "/" + segment(key) : "") + '">Voltar para ' + (queue ? "a fila" : "workers") + '</a>') +
    panel("Tentativas encerradas", '<form id="failures-filter" class="filters">' +
      (queue ? "" : '<input name="queue" placeholder="Fila" aria-label="Fila das falhas">' +
        '<input name="domain" placeholder="Domínio" aria-label="Domínio das falhas">') +
      '<select name="status" aria-label="Status da falha"><option value="">Todos os status</option>' +
      '<option value="FAILED">Falhou</option><option value="TIMED_OUT">Tempo excedido</option></select>' +
      '<button type="submit" class="button">Buscar falhas</button></form><div id="failures-list" aria-live="polite"></div>');
  await mountPagedSearch(root, "failures", "/api/task-attempts/failures", (target, items) => {
    target.innerHTML = table(["Etapa", "Fila · domínio", "Estado", "Worker", "Encerrada em"], items.map(item => [
      '<a href="' + runLink(item.runId, item.taskId) + '">' + escape(item.workflow) + ' · ' + escape(item.ref) + '</a>' +
        '<br><small>Tentativa ' + item.attempt + '</small>',
      escape(item.queue) + (item.domain ? ' · ' + escape(item.domain) : ''),
      badge(item.status) + (item.error ? '<br><small class="form-error">' + escape(item.error) + '</small>' : ""),
      escape(item.worker || "—"), date(item.failedAt),
    ]), empty("Nenhuma falha encontrada"));
  }, scope);
}

function triggerModal(existing) {
  const value = existing || { name: "", event: "", workflow: "", version: 0, enabled: true };
  modal(existing ? "Editar gatilho" : "Novo gatilho",
    inputField("name", "Nome", value.name, existing ? "required readonly" : "required") +
    inputField("event", "Evento", value.event, "required") + inputField("workflow", "Workflow", value.workflow, "required") +
    inputField("version", "Versão (0 usa produção ou a última sem classificação)", value.version, 'type="number" min="0" required') +
    '<label class="check"><input type="checkbox" name="enabled"' + (value.enabled ? " checked" : "") + '> Habilitado</label>' +
    jsonField("when", "Condição opcional", value.when || {}, 4),
    "Salvar gatilho", data => api("/api/triggers/" + segment(data.get("name")), "PUT", {
      name: data.get("name"), event: data.get("event"), workflow: data.get("workflow"),
      version: Number(data.get("version")), enabled: data.has("enabled"),
      when: (() => { const value = parseJSON(data, "when"); return value.path ? value : undefined; })(),
    }), route);
}

async function queueDetails(root, key) {
  const [queue, domain = ""] = key.split("@");
  const endpoint = "/api/queues/" + segment(queue);
  const limit = 50;
  let offset = 0;
  let status = "";
  let request = 0;
  let pendingChecks = 0;

  async function refresh() {
    const sequence = ++request;
    const scope = new URLSearchParams({ domain });
    const options = new URLSearchParams({ domain, status, limit, offset });
    const [info, work, transport] = await Promise.all([api(endpoint + "?" + scope), api(endpoint + "/tasks?" + options),
      isAdmin() ? api(transportPath(key)) : null]);
    if (!root.isConnected || sequence !== request) return;
    if (!work.items.length && offset > 0) {
      offset = Math.max(0, offset - limit);
      return refresh();
    }
    root.innerHTML = head(info.queue, info.domain ? "Domínio " + escape(info.domain) : "Domínio padrão",
      '<a class="button" href="#/workers">Todas as filas</a>' +
      '<a class="button" href="#/workers/-failures/' + segment(key) + '">Falhas da fila</a>' +
      writeButton(info.pause ? "Retomar fila" : "Pausar fila", "pause-queue") + button("Atualizar", "refresh")) +
      (info.pause ? '<p class="panel panel-body" role="status">' + badge("PAUSED") + ' desde ' + date(info.pause.pausedAt) +
        (info.pause.reason ? ' · ' + escape(info.pause.reason) : "") + '</p>' : "") +
      '<div class="stats">' + [["Na fila", info.counts.queued], ["Em execução", info.counts.running],
        ["Com atraso", info.counts.delayed], ["Workers ativos", info.activeWorkers]].map(([label, count]) =>
        '<div class="stat"><small>' + label + '</small><strong>' + count + '</strong></div>').join("") + '</div>' +
      (transport ? panel("Transporte da fila", '<div class="panel-body transport-scope"><strong>' +
        (transport.current.mode === "jetstream" ? 'NATS JetStream</strong> · ' + escape(transport.current.profile) + ' / ' +
          escape(transport.current.stream) + ' · <code>' + escape(transport.subject) + '</code>' : 'HTTP</strong> · Polling') +
        (!transport.applied ? '<p>Esta réplica ainda não aplicou a configuração. Atualize para conferir o estado.</p>' : "") + '</div>',
        button("Configurar transporte", "configure-transport")) : "") +
      (info.jetstream ? panel("Avisos via NATS JetStream",
        '<p>Contadores desta réplica desde a ativação da fila. A reserva das tarefas continua pela API HTTP.</p>' +
        table(["Avisos confirmados", "Reagendados", "Falhas", "Tarefas reservadas", "Sem tarefa"],
          [[info.jetstream.published, info.jetstream.repeated, info.jetstream.errors, info.jetstream.claimed,
            info.jetstream.empty].map(value => escape(String(value)))])) : "") +
      panel("Tarefas da fila", table(["Etapa", "Execução", "Status", "Worker", "Pronta em"], work.items.map(task => [
        '<strong>' + escape(task.ref) + '</strong><br><small>Tentativa ' + task.attempt + '</small>',
        '<a href="' + runLink(task.runId) + '">' + escape(task.workflow) + '</a>',
        badge(task.status) + (task.runStatus === "PAUSED" ? ' ' + badge(task.runStatus) : ""),
        escape(task.worker || "—"),
        date(task.readyAt),
      ]), empty("Nenhuma tarefa ativa nesta fila")) +
      '<div class="row table-foot"><small>' + work.total + ' tarefa(s)</small><div class="row">' +
      (offset ? button("Anterior", "prev") : "") +
      (offset + limit < work.total ? button("Próxima", "next") : "") + '</div></div>',
      '<select aria-label="Status da tarefa">' + [["", "Todos os estados"], ["QUEUED", "Na fila"], ["RUNNING", "Em execução"]]
        .map(([value, label]) => '<option value="' + value + '"' + (value === status ? " selected" : "") + '>' + label + '</option>').join("") +
      '</select>') +
      panel("Workers da fila", table(["Worker", "Última consulta"], info.workers.map(worker =>
        [escape(worker.id), date(worker.seenAt)]), empty("Nenhum worker desta fila consultou o motor")),
        '<small>' + info.totalWorkers + ' registrado(s)</small>') +
      (info.policy?.concurrency || info.policy?.rateLimit ? panel("Limites da fila",
        '<div class="row panel-body">' + (info.policy.concurrency ? '<span>Até ' + info.policy.concurrency + ' tarefas simultâneas</span>' : "") +
        (info.policy.rateLimit ? '<span>Até ' + info.policy.rateLimit + ' despachos por ' + info.policy.rateWindowSeconds + ' s</span>' : "") + '</div>') : "");
    root.querySelector("select").addEventListener("change", event => {
      status = event.target.value;
      offset = 0;
      refresh().catch(error => announce(error.message));
    });
    if (transport && !transport.applied && pendingChecks++ < 3) {
      setTimeout(() => {
        if (root.isConnected && request === sequence) refresh().catch(error => announce(error.message));
      }, 1200);
    }
    action(root, "configure-transport", async () => transportModal(key, await api(transportPath(key))));
    action(root, "pause-queue", () => {
      const pause = !info.pause;
      const title = pause ? "Pausar fila" : "Retomar fila";
      confirmation({
        title: title + "?", target: info.queue, detail: "Domínio " + (info.domain || "padrão"), confirm: title,
        dismiss: pause ? "Manter ativa" : "Manter pausada",
        description: pause ? "Novas entregas ficarão suspensas neste domínio. Tarefas em andamento poderão terminar e os prazos continuarão contando." :
          "Os workers poderão receber as tarefas disponíveis deste domínio.",
        fields: pause ? inputField("reason", "Motivo (opcional)", "", 'maxlength="300"') : "",
      }, data => api(endpoint + "/pause?" + scope, "PUT", { paused: pause, reason: data.get("reason") || "" }), refresh);
    });
    action(root, "refresh", refresh);
    action(root, "prev", () => { offset -= limit; return refresh(); });
    action(root, "next", () => { offset += limit; return refresh(); });
  }

  await refresh();
}

async function events(root) {
  const [triggers, hooks, handlers] = await Promise.all([
    api("/api/triggers"), api("/api/webhooks"), api("/api/event"),
  ]);
  root.innerHTML = head("Eventos", "Publique sinais de execução e configure gatilhos de workflow.", writeButton("Publicar evento", "publish", "primary")) +
    panel("Gatilhos", table(["Nome", "Evento", "Workflow", "Estado", "Ações"], triggers.map((t, i) => [
      escape(t.name), escape(t.event), escape(t.workflow) + (t.version ? " · v" + t.version : " · produção ou última sem classificação"),
      t.enabled ? badge("ACTIVE") : "Desabilitado", writeButton("Editar", "edit-" + i) + " " + writeButton("Remover", "delete-" + i, "danger"),
    ]), empty("Nenhum gatilho configurado")), writeButton("+ Novo gatilho", "create")) +
    panel("Webhooks", table(["Nome", "Evento", "Estado", "Ações"], hooks.map((h, i) => [
      '<strong>' + escape(h.name) + '</strong><br><code>' + escape(h.path) + '</code>', escape(h.event) + ' ' + environmentBadge(h.environment || "production"),
      h.enabled ? badge("ACTIVE") : "Desabilitado",
      '<div class="row">' + button("Como chamar", "hook-help-" + i) + writeButton("Editar", "hook-edit-" + i) +
        writeButton("Rotacionar chave", "hook-rotate-" + i) +
        writeButton("Remover", "hook-remove-" + i, "danger") + '</div>',
    ]), empty("Nenhum webhook configurado")), writeButton("+ Novo webhook", "hook-new")) +
    panel("Handlers de evento", table(["Nome", "Evento", "Estado", "Ações"], handlers.map((h, i) => [
      '<strong>' + escape(h.name) + '</strong>', escape(h.event) + ' ' + environmentBadge(h.environment || "production"), h.active ? badge("ACTIVE") : "Desabilitado",
      '<div class="row">' + writeButton("Editar", "handler-edit-" + i) + writeButton("Remover", "handler-remove-" + i, "danger") + '</div>',
    ]), empty("Nenhum handler cadastrado")), writeButton("+ Novo handler", "handler-new")) +
    panel("Eventos publicados", '<form id="events-filter" class="filters">' +
      '<input name="name" placeholder="Nome do evento" aria-label="Nome do evento">' +
      '<input name="correlationId" placeholder="ID de correlação" aria-label="ID de correlação">' +
      '<select name="source" aria-label="Origem do evento"><option value="">Todas as origens</option>' +
      Object.entries(eventSources).map(([key, name]) => '<option value="' + key + '">' + name + '</option>').join("") +
      '</select><button type="submit" class="button">Buscar eventos</button></form><div id="events-list" aria-live="polite"></div>') +
    panel("Ações de eventos", '<form id="deliveries-filter" class="filters">' +
      '<input name="handler" placeholder="Nome do handler" aria-label="Nome do handler">' +
      '<select name="status" aria-label="Status da ação"><option value="">Todos os status</option>' +
      '<option value="COMPLETED">Concluídas</option><option value="FAILED">Falhas</option>' +
      '<option value="SKIPPED">Ignoradas</option></select><button type="submit" class="button">Buscar ações</button></form>' +
      '<div id="deliveries-list" aria-live="polite"></div>');
  action(root, "create", () => triggerModal());
  function hookModal(hook) {
    let output;
    modal(hook ? "Editar webhook" : "Novo webhook", inputField("name", "Nome do webhook", hook?.name, hook ? "required readonly" : "required") +
      (hook ? environmentBadge(hook.environment || "production") : environmentField("production", true)) +
      inputField("event", "Nome do evento", hook?.event, "required") +
      '<label class="check"><input type="checkbox" name="enabled"' + (!hook || hook.enabled ? " checked" : "") + '> Habilitado</label>',
      "Salvar webhook", async data => {
        output = await api("/api/webhooks/" + segment(data.get("name")), "PUT", { environment: hook ? hook.environment : data.get("environment"), event: data.get("event"), enabled: data.has("enabled") });
      }, async () => {
        await route();
        if (output.secret) showWebhookSecret(output);
      });
  }
  function showWebhookSecret(output) {
    const url = new URL(output.path, location.origin).href;
    const secret = output.secret;
    const title = secret ? "Credencial do webhook" : "Como chamar o webhook";
    const request = [
      "curl --request POST --url '" + url + "'",
      '  --header "Authorization: Bearer $BATUTA_WEBHOOK_TOKEN"',
      "  --header 'Content-Type: application/json'",
      "  --header 'X-Correlation-ID: pedido-B42'",
      "  --data '" + JSON.stringify({ pedido: "B42" }) + "'",
    ].join(" \\" + "\n");
    dialog.innerHTML = '<header class="panel-head"><h2 id="modal-title">' + title +
      '</h2><button type="button" class="button" data-close>Fechar</button></header><div class="panel-body stack">' +
      '<p>Faça um <code>POST</code> para este endpoint e envie o token deste webhook no cabeçalho ' +
      '<code>Authorization: Bearer &lt;TOKEN_DO_WEBHOOK&gt;</code>. Envie o payload como um objeto JSON.</p>' +
      '<div class="stack">' + inputField("hook-url", "URL do webhook", url, "readonly") +
      (secret ? '<div class="stack">' + inputField("hook-token", "Token do webhook", secret, 'readonly type="password"') +
        '<div class="row">' + button("Copiar token", "copy-token") + button("Mostrar token", "reveal-token") + '</div>' +
        '<small>Guarde o token agora. O console só mostra a credencial ao criar ou rotacionar a chave.</small></div>' :
        '<small>Use a credencial entregue na criação. Se precisar de outra, use Rotacionar chave.</small>') + '</div>' +
      '<div class="stack"><h3>Exemplo com curl</h3><p>Defina <code>BATUTA_WEBHOOK_TOKEN</code> no ambiente do emissor com o token deste webhook.</p>' +
      '<pre data-hook-example>' + escape(request) + '</pre><div class="row">' + button("Copiar comando", "copy-hook-example") +
      '</div><small>Para deduplicar reenvios, envie também <code>Idempotency-Key</code> com uma chave única por evento.</small></div>' +
      '<div class="stack"><h3>Como ligar ao workflow</h3><p><strong>Para iniciar</strong>, crie um gatilho com o mesmo nome de evento deste webhook e selecione o workflow. O JSON recebido vira a entrada da execução.</p>' +
      '<p><strong>Para continuar</strong>, configure uma etapa <code>EVENT</code> com o nome do evento deste webhook. Chame o webhook quando a etapa estiver em espera e use em <code>X-Correlation-ID</code> o mesmo ID de correlação da execução. O JSON recebido vira a saída da etapa.</p></div></div>';
    dialog.querySelector("[data-close]").addEventListener("click", () => dialog.close());
    action(dialog, "copy-hook-example", async () => {
      await navigator.clipboard.writeText(request);
      announce("Comando copiado.");
    });
    if (secret) {
      action(dialog, "copy-token", async () => {
        await navigator.clipboard.writeText(secret);
        announce("Token copiado.");
      });
      action(dialog, "reveal-token", () => {
        const input = dialog.querySelector('[name="hook-token"]');
        input.type = input.type === "password" ? "text" : "password";
        dialog.querySelector('[data-action="reveal-token"]').textContent = input.type === "password" ? "Mostrar token" : "Ocultar token";
      });
      const tokenInput = dialog.querySelector('[name="hook-token"]');
      function clearToken() {
        if (dialog.open && dialog.contains(tokenInput)) return;
        if (dialog.contains(tokenInput)) dialog.replaceChildren();
        dialog.removeEventListener("close", clearToken);
      }
      dialog.addEventListener("close", clearToken);
    }
    dialog.showModal();
  }
  function handlerModal(existing) {
    const configuration = existing || { name: "", environment: "production", event: "", active: true, condition: "",
      actions: [{ action: "start_workflow", start_workflow: { name: "", version: 1, input: {} } }],
    };
    modal(existing ? "Editar handler" : "Novo handler", jsonField("configuration", "Configuração do handler", configuration, 15),
      "Salvar handler", data => api("/api/event", existing ? "PUT" : "POST", parseJSON(data, "configuration")), route);
  }
  action(root, "handler-new", () => handlerModal());
  handlers.forEach((handler, index) => {
    action(root, "handler-edit-" + index, () => handlerModal(handler));
    action(root, "handler-remove-" + index, () => confirmation({
      title: "Remover este handler?", target: handler.name, dismiss: "Manter handler", confirm: "Remover handler", danger: true,
      description: "Novos eventos deixarão de disparar as ações deste handler.",
    }, () => api("/api/event/" + segment(handler.name), "DELETE"), route));
  });
  action(root, "hook-new", () => hookModal());
  hooks.forEach((h, i) => {
    const endpoint = "/api/webhooks/" + segment(h.name);
    action(root, "hook-help-" + i, () => showWebhookSecret(h));
    action(root, "hook-edit-" + i, () => hookModal(h));
    action(root, "hook-rotate-" + i, () => {
      let output;
      confirmation({
        title: "Substituir a chave do webhook?", target: h.name, dismiss: "Manter chave", confirm: "Substituir chave", danger: true,
        description: "A chave atual deixará de funcionar. Atualize o serviço emissor com a nova chave para voltar a receber eventos.",
      }, async () => { output = await api(endpoint + "/rotate", "POST"); }, () => showWebhookSecret(output));
    });
    action(root, "hook-remove-" + i, () => confirmation({
      title: "Remover este webhook?", target: h.name, dismiss: "Manter webhook", confirm: "Remover webhook", danger: true,
      description: "Este webhook deixará de receber eventos e a chave atual perderá a validade.",
    }, () => api(endpoint, "DELETE"), route));
  });
  action(root, "publish", () => modal("Publicar evento", environmentField("production", true) + inputField("name", "Evento", "", "required") +
    inputField("correlation", "ID de correlação (opcional)", "", 'maxlength="200"') + jsonField("payload", "Payload JSON", {}),
    "Publicar", data => api("/api/events", "POST", {
      environment: data.get("environment"), name: data.get("name"), correlationId: data.get("correlation"), payload: parseJSON(data, "payload"),
    }), route));
  for (const [index, t] of triggers.entries()) {
    action(root, "edit-" + index, () => triggerModal(t));
    action(root, "delete-" + index, () => confirmation({
      title: "Remover este gatilho?", target: t.name, dismiss: "Manter gatilho", confirm: "Remover gatilho", danger: true,
      description: "Novos eventos deixarão de iniciar execuções por este gatilho.",
    }, () => api("/api/triggers/" + segment(t.name), "DELETE"), route));
  }
  await Promise.all([
    mountPagedSearch(root, "events", "/api/events/search", (target, items) => {
      target.innerHTML = table(["Evento", "Origem", "ID", "Correlação", "Publicado em"], items.map((e, i) => [
        button(escape(e.name), "event-" + i) + ' ' + environmentBadge(e.environment || "production"), eventSources[e.source] || "—",
        '<code>' + escape(e.id) + '</code>', escape(e.correlationId || "—"), date(e.createdAt),
      ]), empty("Nenhum evento encontrado"));
      items.forEach((event, i) => action(target, "event-" + i, () => showEventDetails(event.id)));
    }),
    mountPagedSearch(root, "deliveries", "/api/events/executions/search", (target, items) => {
      target.innerHTML = eventActionTable(items);
    }),
  ]);
}

const eventSources = { api: "API", webhook: "Webhook", workflow: "Workflow", nats: "JetStream", kafka: "Kafka" };

function eventActionTable(deliveries) {
  return table(["Handler", "Ação", "Status", "Execução", "Horário"], deliveries.map(d => [
    escape(d.handler), String(d.actionIndex + 1),
    badge(d.status) + (d.message ? '<br><small class="form-error">' + escape(d.message) + '</small>' : ""),
    d.runId ? '<a class="text-link" href="' + runLink(d.runId) + '">Abrir execução</a>' : "—", date(d.at),
  ]), empty("Nenhuma ação encontrada"));
}

async function mountPagedSearch(root, kind, endpoint, render, scope = {}) {
  const form = root.querySelector("#" + kind + "-filter");
  const list = root.querySelector("#" + kind + "-list");
  const limit = 30;
  let offset = 0;
  let sequence = 0;
  let filter = new URLSearchParams();
  async function refresh() {
    const revision = ++sequence;
    const query = new URLSearchParams(scope);
    for (const [key, value] of filter) if (value.trim()) query.set(key, value.trim());
    query.set("offset", offset);
    query.set("limit", limit);
    const data = await api(endpoint + "?" + query);
    if (!root.isConnected || revision !== sequence) return;
    if (!data.items.length && offset > 0) {
      offset = data.total > 0 ? Math.floor((data.total - 1) / limit) * limit : 0;
      return refresh();
    }
    render(list, data.items, refresh);
    list.insertAdjacentHTML("beforeend", '<div class="panel-body row between"><small>' +
      data.total + ' resultado(s)</small><div class="row">' + (offset ? button("Anterior", "prev") : "") +
      (offset + limit < data.total ? button("Próxima", "next") : "") + '</div></div>');
    action(list, "prev", () => { offset -= limit; return refresh(); });
    action(list, "next", () => { offset += limit; return refresh(); });
  }
  form.addEventListener("submit", event => {
    event.preventDefault();
    filter = new URLSearchParams(new FormData(form));
    offset = 0;
    refresh().catch(error => announce(error.message));
  });
  await refresh();
}

async function showEventDetails(id) {
  const { event, runs, runsTotal, actions, actionsTotal } = await api("/api/events/" + segment(id) + "/detail");
  dialog.innerHTML = '<header class="panel-head"><h2 id="modal-title">' + escape(event.name) +
    '</h2><button type="button" class="button" data-close>Fechar</button></header><div class="panel-body stack">' +
    '<div class="row">' + (eventSources[event.source] ? '<strong>' + eventSources[event.source] + '</strong>' : "") +
    '<code>' + escape(event.id) + '</code><small>' + date(event.createdAt) + '</small>' +
    (event.originRunId ? '<a href="' + runLink(event.originRunId) + '">Execução emissora</a>' : "") + '</div>' +
    '<div><h3>Payload</h3>' + pre(event.payload) + '</div>' +
    '<div><h3>Execuções disparadas · ' + runsTotal + '</h3>' + runTable(runs, "Nenhuma execução disparada") + '</div>' +
    '<div><h3>Ações · ' + actionsTotal + '</h3>' + eventActionTable(actions) + '</div></div>';
  dialog.querySelector("[data-close]").addEventListener("click", () => dialog.close());
  dialog.querySelectorAll("a").forEach(link => link.addEventListener("click", () => dialog.close()));
  dialog.showModal();
}

function displayJSON(title, value, description = "") {
  dialog.innerHTML = '<header class="panel-head"><h2 id="modal-title">' + escape(title) +
    '</h2><button type="button" class="button" data-close>Fechar</button></header><div class="panel-body stack">' +
    (description ? '<p>' + escape(description) + '</p>' : "") + pre(value) + '</div>';
  dialog.querySelector("[data-close]").addEventListener("click", () => dialog.close());
  dialog.showModal();
}

async function route() {
  const sequence = ++routeSequence;
  cleanup?.();
  cleanup = undefined;
  if (!session) { login(); return; }
  const [pathname, search] = location.hash.slice(2).split("?", 2);
  const [path, ...args] = (pathname || "workflows").split("/");
  const section = Object.hasOwn(sections, path) ? path : "workflows";
  const root = frame(section);
  const indicator = app.querySelector("#connection");
  const updateHealth = async () => {
    const ok = await fetch("/api/health", { cache: "no-store", signal: AbortSignal.timeout(5000) })
      .then(response => response.ok).catch(() => false);
    indicator.classList.toggle("offline", !ok);
    indicator.textContent = ok ? "Motor conectado" : "Motor indisponível";
  };
  updateHealth();
  const timer = setInterval(updateHealth, 15000);
  cleanup = () => clearInterval(timer);
  try {
    const [name, second, third] = args.map(decodeURIComponent);
    switch (section) {
      case "projects": await projectsView(root, name); break;
      case "workflows":
        if (name === "new" && (!second || second === "project" && third) && canDevelop()) {
          const [projects, extensions] = await Promise.all([api("/api/projects"), api("/api/extensions")]);
          if (third && !projects.some(project => project.id === third)) throw new Error("Projeto não encontrado.");
          if (root.isConnected) showBuilder(root, null, editorUI(extensions), undefined, projects, third || "");
        } else if (name === "edit" && third && canDevelop()) {
          const [existing, versions, projects, extensions] = await Promise.all([
            api(workflowPath({ name: second, version: third })),
            api("/api/workflows/" + segment(second) + "/versions").catch(() => null),
            api("/api/projects"), api("/api/extensions"),
          ]);
          if (root.isConnected) showBuilder(root, existing, editorUI(extensions), versions?.nextVersion ?? ((versions?.items?.[0]?.version ?? existing.version) + 1),
            projects, workflowProject(projects, second)?.id || "");
        } else await (name ? workflow(root, name, second) : workflows(root));
        break;
      case "runs":
        if (name && second === "definition") await runDefinition(root, name);
        else await (name ? run(root, name, second) : runs(root, new URLSearchParams(search).get("workflow")));
        break;
      case "decisions": await decisions(root); break;
      case "workers": await (name === "-failures" ? workerFailureView(root, second) : name ? queueDetails(root, name) : workers(root)); break;
      case "events": await events(root); break;
      case "settings": await management(root, name, {
        api, announce, action, button, writeButton, date, empty, escape, head, inputField, isAdmin, environmentBadge, environmentField, jsonField, modal, confirmation, panel, parseJSON, pre, table, route, localEnabled, replayHeaders,
      }); break;
    }
  } catch (error) {
    if (sequence === routeSequence) {
      root.innerHTML = '<section class="panel panel-body"><p role="alert">' + escape(error.message) + '</p><br>' +
        button("Tentar novamente", "retry") + '</section>';
      action(root, "retry", route);
    }
  } finally {
    root.setAttribute("aria-busy", "false");
  }
}

boot();
