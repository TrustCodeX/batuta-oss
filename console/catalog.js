const pageSize = 25;
const projectPageSize = 10;
const number = new Intl.NumberFormat("pt-BR");
const format = n => number.format(n);
const environments = { production: "Produção", dev: "Dev", sandbox: "Sandbox", legacy: "Sem classificação" };
const searchKey = s => s.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase();
const lock = '<svg width="13" height="14" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.6" aria-hidden="true">' +
  '<rect x="2.8" y="7" width="10.4" height="8" rx="2"/><path d="M5 7V5a3 3 0 0 1 6 0v2"/></svg>';

export const catalogBody = (fixed, admin) =>
  '<div class="catalog' + (fixed ? ' catalog-fixed' : '') + '">' +
  (fixed ? '' : '<aside class="catalog-projects panel" aria-label="Escolher projeto">' +
    '<div class="catalog-project-title"><h2>Projetos</h2><small id="project-count"></small></div>' +
    '<input type="search" id="project-search" placeholder="Buscar projeto" aria-label="Buscar projeto" maxlength="160">' +
    '<div id="project-list"></div><div class="catalog-paging"><button type="button" class="button" data-project-step="-1" aria-label="Projetos anteriores">‹</button>' +
    '<small id="project-range" aria-live="polite"></small><button type="button" class="button" data-project-step="1" aria-label="Próximos projetos">›</button></div></aside>') +
  '<section class="catalog-results" aria-label="Catálogo de workflows"><div class="catalog-tools">' +
  (fixed ? '' : '<select id="project-mobile" aria-label="Projeto"></select>') +
  '<input type="search" id="search" aria-label="Filtrar workflows" placeholder="Buscar workflow ou projeto" maxlength="128">' +
  '<label class="check"><input type="checkbox" id="archived-only"> Arquivadas</label></div>' +
  '<div class="catalog-environments" role="group" aria-label="Filtrar por ambiente">' +
  Object.entries({ "": "Todos", ...environments }).map(([key, name]) =>
    '<button type="button" class="button" data-env="' + key + '">' + (key === "production" ? lock : "") + name + '</button>').join("") +
  '<details class="catalog-help"><summary>Como promover?</summary><p>Abra uma versão ativa. Um administrador escolhe <strong>Promover para produção</strong>, digita o nome do workflow e confirma os testes e as integrações. Os testes podem ser feitos fora do Batuta.</p></details></div>' +
  '<div class="panel">' + (admin ? '<div class="deletion-bar row" hidden><label class="check"><input type="checkbox" id="all-archived"> Selecionar arquivadas visíveis</label>' +
    '<span id="selected-count" aria-live="polite"></span><button class="button danger" type="button" data-action="remove-versions" disabled>Excluir selecionadas</button></div>' +
    '<div id="deletion-progress" role="status"></div><details class="deletion-files" hidden><summary>Exportações recentes</summary><div></div></details>' : '') +
  '<div id="definitions"></div><div class="row table-foot"><small id="result-range" aria-live="polite"></small>' +
  '<div class="catalog-paging"><button type="button" class="button" data-page-step="-1" aria-label="Página anterior">‹</button>' +
  '<label>Página <input type="number" min="1" id="catalog-page" value="1"></label><small id="page-total"></small>' +
  '<button type="button" class="button" data-page-step="1" aria-label="Próxima página">›</button></div></div></div></section></div>';

export function mountCatalog(root, projects, fixed, query, ui) {
  const { api, escape, definitionLink, table, empty, archiveTable, onVisible, onLocation } = ui;
  const find = selector => root.querySelector(selector);
  const results = find("#definitions");
  const search = find("#search");
  const archive = find("#archived-only");
  const pageInput = find("#catalog-page");
  const projectSearch = find("#project-search");
  const mobile = find("#project-mobile");
  const byID = new Map(projects.map(item => [item.id, item]));
  let project = fixed || query.get("project") || "";
  if (project && project !== "-" && !byID.has(project)) throw new Error("Projeto não encontrado.");
  let environment = Object.hasOwn(environments, query.get("environment")) ? query.get("environment") : "";
  let page = Math.max(1, Math.min(100000000, Number.parseInt(query.get("page"), 10) || 1));
  let projectPage = 0;
  let controller, timer;
  search.value = (query.get("q") || "").slice(0, 128);
  archive.checked = query.get("archived") === "true";

  function versionLink(item, key) {
    const v = item.versions[key];
    if (!v) return '<span class="dim" aria-label="Sem versão">—</span>';
    return '<a class="pill env-' + key + '" href="' + definitionLink({ name: item.name, version: v }) +
      '" aria-label="' + environments[key] + ' v' + v + ' · ' + escape(item.name) + '">' +
      (key === "production" ? lock : key === "legacy" ? "Sem classificação " : "") + "v" + v + "</a>";
  }

  function renderRows(items) {
    if (!items.length) {
      if (environment === "production" && !archive.checked) return empty("Nenhuma versão em produção nesta seleção",
        "Um administrador pode promover uma versão ativa após confirmar os testes.");
      return empty(archive.checked ? "Nenhuma versão arquivada encontrada" : "Nenhum workflow encontrado",
        search.value || environment ? "Experimente outro filtro." : "Escolha outro projeto ou ambiente.");
    }
    const projectLabel = d => escape(byID.get(d.project)?.name || d.project || "Sem projeto");
    if (archive.checked) return archiveTable(items, projectLabel);
    return table(["Workflow", "Produção", "Dev", "Sandbox"], items.map(d => {
      const version = d.versions[environment] || Math.max(...Object.values(d.versions));
      const main = '<a class="catalog-name" href="' + definitionLink({ name: d.name, version }) + '">' + escape(d.name) + '</a>' +
        '<div class="catalog-meta"><small>' + projectLabel(d) + '</small>' + (d.versions.legacy ? versionLink(d, "legacy") : "") + '</div>';
      return [main, ...["production", "dev", "sandbox"].map(key => versionLink(d, key))];
    }));
  }

  function locationParams() {
    const p = new URLSearchParams();
    if (!fixed && project) p.set("project", project);
    if (environment) p.set("environment", environment);
    if (archive.checked) p.set("archived", "true");
    if (search.value) p.set("q", search.value);
    if (page > 1) p.set("page", page);
    return p;
  }

  function syncLocation() {
    const p = locationParams();
    const hash = (fixed ? "#/projects/" + encodeURIComponent(fixed) : "#/workflows") + (p.size ? "?" + p : "");
    if (location.hash !== hash && (location.hash || p.size)) history.replaceState(null, "", hash);
    onLocation(hash);
    find(".catalog-results").classList.toggle("catalog-archive", archive.checked);
    const create = find("[data-new-workflow]");
    if (create) create.href = "#/workflows/new" + (byID.has(project) ? "/project/" + encodeURIComponent(project) : "");
    for (const b of root.querySelectorAll("[data-env]")) b.setAttribute("aria-pressed", b.dataset.env === environment);
  }

  function updatePlaceholder() {
    search.placeholder = project ? "Buscar em " + (byID.get(project)?.name || "Sem projeto") : "Buscar workflow ou projeto";
  }

  function renderProjects(reveal = false) {
    if (fixed) return;
    const text = searchKey(projectSearch.value.trim());
    const matches = projects.filter(p => searchKey(p.name + " " + p.id).includes(text));
    if (reveal) projectPage = Math.max(0, Math.floor(matches.findIndex(p => p.id === project) / projectPageSize));
    const start = projectPage * projectPageSize;
    const end = Math.min(start + projectPageSize, matches.length);
    const entry = (id, label, count) => '<button type="button" data-project="' + escape(id) + '" aria-pressed="' + (id === project) +
      '"><span>' + escape(label) + '</span>' + (count === undefined ? "" : '<small>' + format(count) + '</small>') + '</button>';
    find("#project-count").textContent = format(projects.length);
    find("#project-list").innerHTML = entry("", "Todos os projetos") + entry("-", "Sem projeto") +
      matches.slice(start, end).map(p => entry(p.id, p.name, p.count)).join("");
    find("#project-range").textContent = matches.length ? (start + 1) + "–" + end + " de " + matches.length : "Nenhum projeto";
    find('[data-project-step="-1"]').disabled = !start;
    find('[data-project-step="1"]').disabled = end >= matches.length;
    mobile.value = project;
    updatePlaceholder();
  }

  async function load() {
    clearTimeout(timer);
    controller?.abort();
    const request = controller = new AbortController();
    syncLocation();
    results.setAttribute("aria-busy", "true");
    const params = locationParams();
    params.delete("page");
    if (project) params.set("project", project);
    params.set("limit", pageSize);
    params.set("offset", (page - 1) * pageSize);
    try {
      const data = await api("/api/workflow-catalog?" + params, "GET", undefined, { signal: request.signal });
      if (request.signal.aborted || !root.isConnected) return;
      const last = Math.max(1, Math.ceil(data.total / pageSize));
      if (page > last) { page = last; return load(); }
      results.innerHTML = renderRows(data.items);
      onVisible(archive.checked ? data.items : []);
      find("#result-range").textContent = (data.total ? format(data.offset + 1) + "–" + format(data.offset + data.items.length) + " de " : "") +
        format(data.total) + (archive.checked ? " versões arquivadas" : " workflows");
      pageInput.value = page;
      pageInput.max = last;
      find("#page-total").textContent = "de " + format(last);
      find('[data-page-step="-1"]').disabled = page === 1;
      find('[data-page-step="1"]').disabled = page === last;
    } catch (err) {
      if (request.signal.aborted || !root.isConnected) return;
      results.innerHTML = '<div class="empty" role="alert">' + escape(err.message) + '<br><button class="button" type="button">Tentar novamente</button></div>';
      results.querySelector("button").onclick = load;
      find("#result-range").textContent = "";
      onVisible([]);
    } finally {
      if (!request.signal.aborted) results.setAttribute("aria-busy", "false");
    }
  }

  function change(next = 1, delay = 0) {
    page = next;
    controller?.abort();
    clearTimeout(timer);
    results.setAttribute("aria-busy", "true");
    // Never leave a destructive action targeting rows from another filter.
    results.replaceChildren();
    onVisible([]);
    if (root.getBoundingClientRect().top < -120) root.scrollIntoView({ block: "start" });
    if (delay) timer = setTimeout(load, delay);
    else load();
  }

  if (!fixed) {
    mobile.innerHTML = '<option value="">Todos os projetos</option><option value="-">Sem projeto</option>' +
      projects.map(p => '<option value="' + escape(p.id) + '">' + escape(p.name) + '</option>').join("");
    renderProjects(true);
    projectSearch.oninput = () => { projectPage = 0; renderProjects(); };
    for (const step of root.querySelectorAll("[data-project-step]")) step.onclick = () => {
      projectPage += Number(step.dataset.projectStep);
      renderProjects();
    };
    find("#project-list").onclick = e => {
      const target = e.target.closest("[data-project]");
      if (!target) return;
      project = target.dataset.project;
      mobile.value = project;
      for (const b of root.querySelectorAll("[data-project]")) b.setAttribute("aria-pressed", b === target);
      updatePlaceholder();
      change();
    };
    mobile.onchange = () => { project = mobile.value; projectSearch.value = ""; renderProjects(true); change(); };
  }
  for (const b of root.querySelectorAll("[data-env]")) b.onclick = () => { environment = b.dataset.env; change(); };
  for (const b of root.querySelectorAll("[data-page-step]")) b.onclick = () => change(Math.max(1, page + Number(b.dataset.pageStep)));
  pageInput.onchange = () => change(Math.min(Number(pageInput.max), Math.max(1, Math.trunc(pageInput.valueAsNumber) || 1)));
  pageInput.onkeydown = e => { if (e.key === "Enter") pageInput.blur(); };
  archive.onchange = () => change();
  search.oninput = () => change(1, 220);
  return { ready: load(), refresh: load, selectedProject: () => byID.has(project) ? project : "", destroy() { controller?.abort(); clearTimeout(timer); } };
}
