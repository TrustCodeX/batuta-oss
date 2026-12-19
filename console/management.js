const tabs = {
  schedules: ["Agendamentos", "Execuções recorrentes no fuso configurado."],
  tasks: ["Definições de tarefa", "Políticas reutilizáveis para filas e workers."],
  schemas: ["Schemas", "Contratos JSON versionados para entradas e saídas."],
  users: ["Usuários locais", "Contas que acessam o console com senha."],
  official: ["Extensões oficiais", "Catálogo de extensões mantidas pelo projeto Batuta."],
  extensions: ["Instalações", "Instalações registradas por credenciais de workers."],
  settings: ["Variáveis e secrets", "Valores disponíveis para uma etapa e uma credencial de worker."],
  credentials: ["Credenciais de workers", "Limite o acesso de cada worker a filas e domínios."],
  audit: ["Auditoria", "Histórico das operações administrativas."],
  api: ["API", "Rotas, permissões e formatos de resposta."],
};

export async function management(root, tab, ui) {
  const { api, announce, action, button, writeButton, date, empty, escape, head, inputField, jsonField, modal, panel, parseJSON, pre, table, route } = ui;
  const visibleTabs = Object.entries(tabs).filter(([name]) => {
    if (name === "users") return ui.isAdmin() && ui.localEnabled;
    return !["credentials", "settings", "extensions", "official", "audit"].includes(name) || ui.isAdmin();
  });
  const active = visibleTabs.some(([name]) => name === tab) ? tab : "schedules";
  const [title, description] = tabs[active];
  root.innerHTML = head("Configuração", "Administre os contratos e os disparos da orquestração.") +
    '<div class="settings-tabs" aria-label="Seções de configuração">' + visibleTabs.map(([url, [name]]) =>
      '<a class="button' + (url === active ? ' primary" aria-current="page' : '') +
      '" href="#/settings/' + url + '">' + name + '</a>').join("") +
    '</div><div id="settings-view" aria-busy="true"><p class="dim">Carregando…</p></div>';
  const view = root.querySelector("#settings-view");
  if (active === "users") {
    await showLocalUsers(view, ui);
    view.setAttribute("aria-busy", "false");
    return;
  }
  if (active === "official") {
    const response = await fetch("/official-extensions.json", { credentials: "omit" });
    if (!response.ok) throw new Error("Não foi possível carregar o catálogo de extensões.");
    const catalog = await response.json();
    view.innerHTML = panel(title, '<div class="panel-body stack"><p class="dim">' + escape(description) +
      ' A lista de instalações inclui também as extensões da comunidade.</p>' +
      catalog.map(item => '<article class="extension-guide stack"><div class="row"><h3>' + escape(item.name) +
        '</h3><small>v' + escape(item.version) + '</small><span>' + escape(item.stage) + '</span></div>' +
        '<p>' + escape(item.description) + '</p><div class="row">' +
        item.actions.map(label => '<strong>' + escape(label) + '</strong>').join("") +
        '<small>Fila <code>' + escape(item.queue) + '</code></small></div>' +
        '<details><summary>Como instalar e configurar</summary><ol>' +
        item.setup.map(step => '<li>' + escape(step) + '</li>').join("") + '</ol><pre>' +
        escape(item.commands.join("\n")) + '</pre></details>' +
        '<div class="row"><a class="button primary" href="#/settings/credentials">Gerenciar credenciais</a>' +
        '<a class="button" href="#/settings/settings">Variáveis e secrets</a></div></article>').join("") + '</div>',
      '<a class="button" href="#/settings/extensions">Ver instalações</a>');
    view.setAttribute("aria-busy", "false");
    return;
  }
  if (active === "extensions") {
    const items = await api("/api/extensions");
    view.innerHTML = panel("Extensões instaladas", table(["Extensão", "Credencial", "Ações", "Último contato", "Estado"],
      items.map(({ manifest, name, online, seen, environment }) => [
        escape(manifest.name + " · " + manifest.version) + ' ' + ui.environmentBadge(environment), escape(name),
        manifest.actions.map(a => escape(a.label)).join("<br>"), date(seen), online ? "Conectada" : "Sem contato",
      ]), empty("Nenhuma extensão registrada")),
      '<a class="button" href="#/settings/credentials">Gerenciar credenciais</a>');
    view.setAttribute("aria-busy", "false");
    return;
  }
  if (active === "settings") {
    await showSettings(view, ui);
    view.setAttribute("aria-busy", "false");
    return;
  }
  if (active === "credentials") {
    await showCredentials(view, ui);
    view.setAttribute("aria-busy", "false");
    return;
  }
  if (active === "audit") {
    await showAudit(view, ui);
    view.setAttribute("aria-busy", "false");
    return;
  }
  if (active === "api") {
    await showAPICatalog(view, ui);
    view.setAttribute("aria-busy", "false");
    return;
  }
  const paths = { schedules: "/api/schedules", tasks: "/api/metadata/taskdefs", schemas: "/api/schema" };
  const items = await api(paths[active]);
  if (!root.isConnected) return;
  const afterSave = () => { announce("Configuração salva."); return route(); };

  function schedules() {
    const rows = items.map((schedule, index) => [
      '<strong>' + escape(schedule.name) + '</strong>' + (schedule.lastError ? '<br><small class="form-error">' + escape(schedule.lastError) + '</small>' : ""),
      escape(schedule.workflow) + (schedule.version ? " · v" + schedule.version : ""),
      (schedule.cronSchedules?.length ? schedule.cronSchedules : [{ cronExpression: schedule.cron, zoneId: schedule.timezone }]).map(rule =>
        '<code>' + escape(rule.cronExpression) + '</code><br><small>' + escape(rule.zoneId) + '</small>').join("<br>"),
      schedule.enabled ? date(schedule.nextAt) : "Pausado",
      schedule.lastRunId ? '<a class="text-link" href="#/runs/' + encodeURIComponent(schedule.lastRunId) + '">Abrir execução</a>' : "—",
      '<div class="row">' + writeButton("Editar", "edit-" + index) + writeButton("Executar", "run-" + index) + writeButton("Remover", "remove-" + index, "danger") + '</div>',
    ]);
    view.innerHTML = panel(title, table(["Nome", "Workflow", "Cron", "Próxima", "Última", "Ações"], rows,
      empty("Nenhum agendamento cadastrado", description)), writeButton("+ Novo agendamento", "new", "primary"));
    function edit(existing) {
      const schedule = existing || { cron: "0 9 * * 1-5", timezone: "America/Sao_Paulo", enabled: true };
      const primary = schedule.cronSchedules?.[0];
      function timing(data) {
        const cron = data.get("cron");
        const timezone = data.get("timezone");
        let extra;
        try { extra = JSON.parse(data.get("extraRules")); } catch { throw new Error("Confira o JSON das regras adicionais."); }
        if (!Array.isArray(extra) || extra.length > 19) throw new Error("Informe uma lista de até 19 regras adicionais.");
        return {
          cron, timezone, compatible: schedule.compatible,
          startAt: data.get("startAt").trim() || undefined,
          endAt: data.get("endAt").trim() || undefined,
          cronSchedules: primary || extra.length ? [{ cronExpression: cron, zoneId: timezone }, ...extra] : undefined,
        };
      }
      const form = modal(existing ? "Editar agendamento" : "Novo agendamento",
        '<div class="split">' + inputField("name", "Nome", schedule.name, existing ? "required readonly" : "required") +
        inputField("workflow", "Workflow", schedule.workflow, "required") +
        inputField("version", "Versão (0 usa produção ou a última sem classificação)", schedule.version ?? 0, 'type="number" min="0" required') +
        inputField("cron", "Expressão cron", primary?.cronExpression || schedule.cron, "required") +
        inputField("timezone", "Fuso horário IANA", primary?.zoneId || schedule.timezone, "required") + '</div>' +
        '<details><summary>Janela e regras adicionais</summary><div class="stack">' +
        '<div class="split">' + inputField("startAt", "Início da janela (RFC 3339)", schedule.startAt, 'placeholder="2026-12-05T09:00:00-03:00"') +
        inputField("endAt", "Fim da janela (RFC 3339)", schedule.endAt, 'placeholder="2026-12-05T18:00:00-03:00"') + '</div>' +
        jsonField("extraRules", "Regras adicionais em JSON", schedule.cronSchedules?.slice(1) || [], 4) + '</div></details>' +
        '<label class="check"><input name="enabled" type="checkbox"' + (schedule.enabled ? " checked" : "") + '> Habilitado</label>' +
        '<label class="check"><input name="catchUp" type="checkbox"' + (schedule.catchUp ? " checked" : "") + '> Executar disparos atrasados após indisponibilidade</label>' +
        jsonField("input", "Entrada do workflow", schedule.input || {}, 5) +
        '<div class="row">' + button("Prévia dos disparos", "schedule-preview") + '</div><div class="stack" data-schedule-preview role="status"></div>',
        "Salvar agendamento", data => api("/api/schedules/" + encodeURIComponent(data.get("name")), "PUT", {
          name: data.get("name"), workflow: data.get("workflow"), version: Number(data.get("version")),
          ...timing(data), enabled: data.has("enabled"), catchUp: data.has("catchUp"), input: parseJSON(data, "input"),
          description: schedule.description, correlationId: schedule.correlationId,
          taskToDomain: schedule.taskToDomain, priority: schedule.priority,
        }), afterSave);
      const preview = form.querySelector("[data-action=schedule-preview]");
      const result = form.querySelector("[data-schedule-preview]");
      let sequence = 0;
      preview.addEventListener("click", async () => {
        const request = ++sequence;
        preview.disabled = true;
        result.textContent = "Calculando horários…";
        try {
          const settings = timing(new FormData(form));
          const answer = await api("/api/schedules/preview", "POST", settings);
          if (request !== sequence) return;
          const format = new Intl.DateTimeFormat("pt-BR", {
            dateStyle: "medium", timeStyle: "short", timeZone: answer.timezone,
          });
          result.innerHTML = '<strong>Próximos disparos em ' + escape(answer.timezone) + '</strong>' +
            (answer.occurrences.length ? '<ol class="history">' + answer.occurrences.map(at =>
              '<li>' + escape(format.format(new Date(at))) + '</li>').join("") + '</ol>' :
              '<p class="dim">Nenhum disparo na janela informada.</p>');
        } catch (error) {
          if (request === sequence) result.textContent = error.message;
        } finally {
          if (request === sequence) preview.disabled = false;
        }
      });
      form.addEventListener("input", () => {
        sequence++;
        result.textContent = "";
        preview.disabled = false;
      });
    }
    action(view, "new", () => edit());
    items.forEach((item, index) => {
      const endpoint = "/api/schedules/" + encodeURIComponent(item.name);
      action(view, "edit-" + index, () => edit(item));
      action(view, "remove-" + index, () => ui.confirmation({
        title: "Remover este agendamento?", target: item.name, confirm: "Remover agendamento", danger: true,
        description: "O agendamento deixará de iniciar novas execuções. As que já começaram continuarão normalmente.",
      }, () => api(endpoint, "DELETE"), route));
      action(view, "run-" + index, () => {
        let run;
        const headers = ui.replayHeaders();
        ui.confirmation({
          title: "Executar agendamento agora?", target: item.name, detail: item.workflow + (item.version ? " · v" + item.version : ""),
          description: "Uma execução será iniciada agora com os parâmetros do agendamento.", confirm: "Iniciar execução",
        }, async () => { run = await api(endpoint + "/run", "POST", undefined, { headers }); },
        () => { location.hash = "#/runs/" + encodeURIComponent(run.id); });
      });
    });
  }

  function taskDefinitions() {
    const rows = items.map((item, index) => [
      '<strong>' + escape(item.name) + '</strong>' + (item.description ? '<br><small>' + escape(item.description) + '</small>' : ""),
      (item.retryCount ?? 0) + " · " + escape(item.retryLogic || "FIXED"), item.timeoutSeconds ? item.timeoutSeconds + " s" : "—",
      item.concurrentExecLimit || "—",
      item.rateLimitPerFrequency ? item.rateLimitPerFrequency + " a cada " + (item.rateLimitFrequencyInSeconds || 1) + " s" : "—",
      '<div class="row">' + writeButton("Editar", "edit-" + index) + writeButton("Remover", "remove-" + index, "danger") + '</div>',
    ]);
    view.innerHTML = panel(title, table(["Fila", "Retentativas", "Tempo limite", "Concorrência", "Taxa", "Ações"], rows,
      empty("Nenhuma definição de tarefa cadastrada", description)), writeButton("+ Nova definição", "new", "primary"));
    function edit(item) {
      const initial = item || { name: "", description: "", retryCount: 2, retryDelaySeconds: 10, retryLogic: "EXPONENTIAL_BACKOFF" };
      modal(item ? "Editar definição de tarefa" : "Nova definição de tarefa", jsonField("definition", "Política JSON", initial, 14),
        "Salvar definição", data => api("/api/metadata/taskdefs", "PUT", parseJSON(data, "definition")), afterSave);
    }
    action(view, "new", () => edit());
    items.forEach((item, index) => {
      action(view, "edit-" + index, () => edit(item));
      action(view, "remove-" + index, () => ui.confirmation({
        title: "Remover a política da fila?", target: item.name, dismiss: "Manter política", confirm: "Remover política", danger: true,
        description: "A fila deixará de usar os limites e as regras de repetição desta política.",
      }, () => api("/api/metadata/taskdefs/" + encodeURIComponent(item.name), "DELETE"), route));
    });
  }

  function schemaRegistry() {
    const rows = items.map((item, index) => [
      '<strong>' + escape(item.name) + '</strong>', "v" + item.version, escape(item.type || "JSON"),
      '<div class="row">' + button("Ver documento", "view-" + index) + writeButton("Nova versão", "version-" + index) + '</div>',
    ]);
    view.innerHTML = panel(title, table(["Nome", "Versão", "Tipo", "Ações"], rows,
      empty("Nenhum schema cadastrado", description)), writeButton("+ Novo schema", "new", "primary"));
    function edit(item) {
      const initial = item ? { ...item, version: item.version + 1 } : {
        name: "", version: 1, type: "JSON", schema: { type: "object", properties: {}, required: [] },
      };
      modal("Publicar schema", jsonField("definition", "Documento e versão", initial, 15), "Publicar",
        data => api("/api/schema", "POST", parseJSON(data, "definition")), afterSave);
    }
    action(view, "new", () => edit());
    items.forEach((item, index) => {
      action(view, "version-" + index, () => edit(item));
      action(view, "view-" + index, () => {
        const dialog = document.querySelector("#dialog");
        dialog.innerHTML = '<header class="panel-head"><h2 id="modal-title">' + escape(item.name) + ' · v' + item.version +
          '</h2><button type="button" class="button" data-close>Fechar</button></header><div class="panel-body">' + pre(item.schema) + '</div>';
        dialog.querySelector("[data-close]").addEventListener("click", () => dialog.close());
        dialog.showModal();
      });
    });
  }

  switch (active) {
    case "schedules": schedules(); break;
    case "tasks": taskDefinitions(); break;
    case "schemas": schemaRegistry(); break;
  }
  view.setAttribute("aria-busy", "false");
}

async function showLocalUsers(view, ui) {
  const { action, announce, api, button, escape, modal, panel, route, table } = ui;
  const users = await api("/api/users");
  if (!view.isConnected) return;
  const rows = users.map((user, index) => [
    escape(user.username),
    user.role === "admin" ? "Administrador" : user.role === "developer" ? "Desenvolvedor" : "Consulta",
    user.disabled ? "Desativado" : "Ativo",
    '<div class="row">' + button("Redefinir senha", "password-" + index) +
      (user.username === "admin" ? "" : button("Alterar papel", "role-" + index) +
        button(user.disabled ? "Reativar" : "Desativar", "toggle-" + index)) + '</div>',
  ]);
  view.innerHTML = panel("Usuários locais", table(["Usuário", "Papel", "Estado", "Ações"], rows),
    button("+ Novo usuário", "new-user", "primary"));
  const password = '<label>Nova senha<input name="password" type="password" autocomplete="new-password" minlength="15" required></label>';
  const saved = () => {
    announce("Conta atualizada.");
    return route();
  };
  const roleField = (role = "viewer") => '<label>Papel<select name="role">' +
    '<option value="viewer"' + (role === "viewer" ? " selected" : "") + '>Consulta</option>' +
    '<option value="developer"' + (role === "developer" ? " selected" : "") + '>Desenvolvedor</option>' +
    '<option value="admin"' + (role === "admin" ? " selected" : "") + '>Administrador</option>' +
    '</select></label>';
  action(view, "new-user", () => modal("Novo usuário",
    '<label>Usuário<input name="username" minlength="3" maxlength="64" required></label>' + password + roleField(),
    "Criar usuário", data => api("/api/users", "POST", {
      username: data.get("username"), password: data.get("password"), role: data.get("role"),
    }), saved));
  users.forEach((user, index) => {
    const path = "/api/users/" + encodeURIComponent(user.username);
    action(view, "password-" + index, () => ui.confirmation({
      title: "Redefinir a senha?", target: user.username, dismiss: "Manter senha", confirm: "Redefinir senha", danger: true,
      description: "A senha atual deixará de funcionar e o usuário precisará entrar novamente.", fields: password,
    }, data => api(path, "PATCH", { password: data.get("password") }), saved));
    if (user.username !== "admin") {
      action(view, "role-" + index, () => ui.confirmation({
        title: "Alterar o papel do usuário?", target: user.username, dismiss: "Manter papel", confirm: "Alterar papel",
        description: "O usuário precisará entrar novamente para acessar o console com as novas permissões.", fields: roleField(user.role),
      }, data => api(path, "PATCH", { role: data.get("role") }), saved));
      const label = user.disabled ? "Reativar" : "Desativar";
      action(view, "toggle-" + index, () => ui.confirmation({
        title: label + " este usuário?", target: user.username, confirm: label + " usuário", danger: !user.disabled,
        dismiss: user.disabled ? "Manter desativado" : "Manter ativo",
        description: user.disabled ? "O usuário poderá entrar novamente no console." : "O usuário perderá o acesso ao console até a reativação.",
      }, () => api(path, "PATCH", { disabled: !user.disabled }), saved));
    }
  });
}

async function showCredentials(view, ui) {
  const { api, action, button, date, empty, escape, inputField, modal, panel, table } = ui;
  const endpoint = "/api/worker-credentials";
  const filters = [["", "Todas"], ["active", "Ativas"], ["expired", "Expiradas"], ["revoked", "Revogadas"]];
  const limit = 30;
  let status = "";
  let offset = 0;
  let revision = 0;

  function reveal(issued) {
    const dialog = document.querySelector("#dialog");
    dialog.innerHTML = '<header class="panel-head"><h2 id="modal-title">Token de worker</h2>' +
      '<button type="button" class="button" data-close>Fechar</button></header><div class="panel-body stack">' +
      '<p>Copie o token agora e guarde-o no cofre do worker. Ele só aparece nesta tela.</p>' +
      inputField("secret", "Token de worker", issued.token, "readonly") +
      '<div class="row">' + button("Copiar token", "copy", "primary") + '</div></div>';
    const input = dialog.querySelector("input");
    const clear = () => {
      if (dialog.open) return;
      dialog.removeEventListener("close", clear);
      dialog.replaceChildren();
    };
    dialog.addEventListener("close", clear);
    dialog.querySelector("[data-close]").addEventListener("click", () => dialog.close());
    action(dialog, "copy", async () => {
      if (navigator.clipboard) await navigator.clipboard.writeText(input.value);
      else input.select();
      ui.announce(navigator.clipboard ? "Token copiado." : "Token selecionado.");
    });
    dialog.showModal();
  }

  function create() {
    let issued;
    modal("Nova credencial de worker",
      inputField("name", "Nome da credencial", "", "required") + ui.environmentField("dev", true) +
      inputField("queue", "Fila", "", "required") +
      inputField("domain", "Domínio da fila (opcional)") +
      inputField("days", "Validade em dias", 90, 'type="number" min="1" max="365" required'),
      "Gerar token", async data => {
        issued = await api(endpoint, "POST", { environment: data.get("environment"), name: data.get("name").trim(), expiresInDays: Number(data.get("days")),
          grants: [{ queue: data.get("queue").trim(), domain: data.get("domain").trim() }] });
      }, () => {
        reveal(issued);
        load().catch(error => ui.announce(error.message));
      });
  }

  async function load() {
    const request = ++revision;
    const result = await api(endpoint + "?" + new URLSearchParams({ status, offset, limit }));
    if (revision !== request || !view.isConnected) return;
    if (!result.items.length && offset > 0) {
      offset = Math.max(0, offset - limit);
      return load();
    }
    const rows = result.items.map((item, index) => {
      const state = item.revokedAt ? "Revogada" : Date.parse(item.expiresAt) <= Date.now() ? "Expirada" : "Ativa";
      return [
        '<strong>' + escape(item.name) + '</strong><br><small>' + escape(item.id.slice(0, 8)) + '</small> ' + ui.environmentBadge(item.environment || "production"),
        item.grants.map(grant => '<code>' + escape(grant.queue + (grant.domain ? " / " + grant.domain : "")) + '</code>').join("<br>"),
        date(item.expiresAt), state,
        state === "Ativa" ? button("Revogar", "revoke-" + index, "danger") : "",
      ];
    });
    view.innerHTML = panel("Credenciais de workers",
      table(["Nome", "Filas e domínios", "Validade", "Status", "Ações"], rows, empty("Nenhuma credencial encontrada")) +
      '<div class="row table-foot"><small>' + result.total + ' credencial(is)</small><div class="row">' +
      (offset ? button("Anterior", "previous") : "") +
      (offset + limit < result.total ? button("Próxima", "next") : "") + '</div></div>',
      '<div class="row"><select aria-label="Filtrar credenciais">' + filters.map(([value, label]) =>
        '<option value="' + value + '"' + (status === value ? " selected" : "") + '>' + label + '</option>').join("") +
        '</select>' + button("+ Nova credencial", "new", "primary") + '</div>');
    view.querySelector("select").addEventListener("change", event => {
      status = event.target.value;
      offset = 0;
      load().catch(error => ui.announce(error.message));
    });
    action(view, "new", create);
    action(view, "previous", () => { offset = Math.max(offset - limit, 0); return load(); });
    action(view, "next", () => { offset += limit; return load(); });
    result.items.forEach((item, index) => action(view, "revoke-" + index, () => ui.confirmation({
      title: "Revogar esta credencial?", target: item.name, detail: item.id,
      dismiss: "Manter credencial", confirm: "Revogar credencial", danger: true,
      description: "O worker perderá o acesso imediatamente. As tarefas em andamento seguirão a política de expiração da reserva.",
    }, () => api(endpoint + "/" + encodeURIComponent(item.id) + "/revoke", "POST"), load)));
  }

  await load();
}

async function showAPICatalog(view, ui) {
  const { api, action, button, empty, escape, panel, table } = ui;
  const spec = await api("/api/openapi.json");
  if (!view.isConnected) return;
  const endpoints = Object.entries(spec.paths).flatMap(([path, methods]) =>
    Object.entries(methods).map(([method, info]) => ({
      path, method: method.toUpperCase(), info, security: info.security ?? spec.security ?? [],
    })));
  const labels = { admin: "Token administrativo", consoleSession: "Sessão do console", worker: "Token de worker",
    webhook: "Token de webhook", metrics: "Token de métricas" };
  view.innerHTML = panel("API Batuta",
    '<div id="api-endpoints"></div>', '<div class="row"><input type="search" aria-label="Buscar rota" placeholder="Buscar rota ou operação">' +
    '<select aria-label="Grupo de rotas"><option value="">Todas as operações</option><option value="native">API nativa</option>' +
    '<option value="conductor">Compatibilidade Conductor</option></select>' + button("Baixar OpenAPI", "openapi") + '</div>');
  const result = view.querySelector("#api-endpoints");
  const search = view.querySelector("input");
  const group = view.querySelector("select");
  function paint() {
    const filter = search.value.trim().toLowerCase();
    const rows = endpoints.filter(({ path, method, info }) => {
      const compatible = info.tags.some(tag => tag.startsWith("Conductor"));
      return (!group.value || (group.value === "conductor") === compatible) &&
        (method + " " + path + " " + info.summary + " " + info.tags.join(" ")).toLowerCase().includes(filter);
    });
    result.innerHTML = table(["Método", "Rota", "Operação", "Acesso"], rows.map(({ path, method, info, security }) => [
      '<strong>' + escape(method) + '</strong>', '<code>' + escape(path) + '</code>',
      escape(info.summary), (security.length ? security.flatMap(Object.keys).map(key => escape(labels[key] || key)).join(" · ") : "Público"),
    ]), empty("Nenhuma rota encontrada"));
  }
  paint();
  search.addEventListener("input", paint);
  group.addEventListener("change", paint);
  action(view, "openapi", () => {
    const url = URL.createObjectURL(new Blob([JSON.stringify(spec, null, 2) + "\n"], { type: "application/json" }));
    const link = document.createElement("a");
    link.href = url;
    link.download = "batuta-openapi.json";
    link.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  });
}

async function showAudit(view, ui) {
  const { api, action, button, date, empty, escape, panel, table } = ui;
  view.innerHTML = panel("Operações administrativas", '<div id="audit-results"></div>',
    '<form class="filters"><input name="q" type="search" aria-label="Buscar na auditoria" placeholder="Ação, alvo, responsável ou resultado">' +
    '<button class="button">Buscar</button></form>');
  const form = view.querySelector("form");
  const content = view.querySelector("#audit-results");
  const limit = 50;
  let offset = 0;
  let query = "";
  let current = 0;
  async function load() {
    const request = ++current;
    const result = await api("/api/audit?" + new URLSearchParams({ q: query, offset, limit }));
    if (!view.isConnected || request !== current) return;
    content.innerHTML = table(["Horário", "Operação", "Alvo", "Responsável", "Resultado"], result.items.map(record => [
      date(record.at),
      '<code>' + escape(record.action) + '</code>',
      escape(record.target) + (record.runId ?
        ' <a class="text-link" href="#/runs/' + encodeURIComponent(record.runId) + '">Abrir execução</a>' : ""),
      escape(record.actor),
      record.decision ? escape(record.decision.outcome) +
        (record.decision.policy ? " · " + escape(record.decision.policy) : "") : "—",
    ]), empty("Nenhuma operação encontrada")) + '<div class="row table-foot"><small>' + result.total +
      ' operação(ões)</small><div class="row">' + (offset ? button("Anterior", "previous") : "") +
      (offset + limit < result.total ? button("Próxima", "next") : "") + '</div></div>';
    action(content, "previous", () => { offset -= limit; return load(); });
    action(content, "next", () => { offset += limit; return load(); });
  }
  form.addEventListener("submit", event => {
    event.preventDefault();
    query = (new FormData(form).get("q") || "").trim();
    offset = 0;
    load().catch(error => ui.announce(error.message));
  });
  await load();
}

async function showSettings(view, ui) {
  const { api, action, button, date, empty, escape, inputField, modal, panel, table } = ui;
  const endpoint = "/api/settings";
  const credentials = [];
  for (;;) {
    const page = await api("/api/worker-credentials?status=active&limit=200&offset=" + credentials.length);
    credentials.push(...page.items);
    if (!page.items.length || credentials.length >= page.total) break;
  }
  function edit(kind, item) {
    const secret = kind === "secret";
    const title = (item ? "Alterar " : "Adicionar ") + (secret ? "secret" : "variável");
    const fields = item ? '<p>' + escape(item.name + " · " + item.workflow + " / " + item.step) + '</p>' :
      inputField("name", "Nome", "", 'required pattern="[A-Z_][A-Z0-9_]{0,79}" placeholder="SLACK_CHANNEL"') +
      inputField("workflow", "Workflow", "", "required") +
      inputField("step", "ID da etapa", "", "required") +
      '<label>Credencial do worker<select name="credential" required><option value="">Selecione…</option>' +
      credentials.map(c => '<option value="' + escape(c.id) + '">' + escape(c.name + " · " + (c.environment || "production")) + '</option>').join("") + '</select></label>';
    const form = modal(title, fields +
      inputField("value", item ? "Novo valor" : "Valor", item?.value || "", secret ?
        'type="password" autocomplete="new-password" required' : "required") +
      (secret ? '<small>O valor será entregue ao worker autorizado. Depois de salvar, só será possível substituí-lo.</small>' : ""),
      "Salvar", async data => {
        const { name, workflow, step, credential } = item || Object.fromEntries(data);
        await api(endpoint + "/" + encodeURIComponent(name), "PUT", { workflow, step, credential, kind, value: data.get("value") });
      }, load);
    form.closest("dialog").addEventListener("close", () => { form.elements.value.value = ""; }, { once: true });
  }
  async function load() {
    const { items, secretsEnabled } = await api(endpoint);
    if (!view.isConnected) return;
    const rows = items.map((v, i) => {
      const c = credentials.find(c => c.id === v.credential);
      return [escape(v.name), v.kind === "secret" ? "Secret" : "Variável", escape(v.workflow + " / " + v.step),
        escape(c?.name || "Inativa") + (c ? " " + ui.environmentBadge(c.environment || "production") : ""), v.kind === "secret" ? "••••••" : escape(v.value), date(v.updatedAt),
        (c && (secretsEnabled || v.kind === "env") ? button("Alterar", "edit-" + i) : "") + button("Excluir", "delete-" + i, "danger")];
    });
    view.innerHTML = panel("Variáveis e secrets",
      (!credentials.length ? '<p><a href="#/settings/credentials">Crie uma credencial de worker</a> para adicionar valores.</p>' : "") +
      (!secretsEnabled ? '<p>Configure BATUTA_SETTINGS_KEY no motor para habilitar secrets.</p>' : "") +
      '<p>O acesso vale para versões do workflow com o mesmo ID de etapa no ambiente da credencial. Variáveis ficam visíveis para administradores.</p>' +
      table(["Nome", "Tipo", "Workflow / etapa", "Credencial", "Valor", "Atualização", "Ações"], rows, empty("Nenhum valor cadastrado")),
      credentials.length ? '<div class="row">' + button("+ Variável", "env") +
        (secretsEnabled ? button("+ Secret", "secret", "primary") : "") + '</div>' : "");
    action(view, "env", () => edit("env"));
    action(view, "secret", () => edit("secret"));
    items.forEach((v, i) => {
      action(view, "edit-" + i, () => edit(v.kind, v));
      action(view, "delete-" + i, () => ui.confirmation({
        title: "Excluir esta configuração?", target: v.name, detail: v.workflow + " / " + v.step + " · " + v.credential,
        description: "O worker deixará de receber este valor na etapa indicada em todas as versões do workflow.",
        confirm: "Excluir configuração", danger: true,
      }, () => api(endpoint + "/id/" + v.id, "DELETE"), load));
    });
  }
  await load();
}
