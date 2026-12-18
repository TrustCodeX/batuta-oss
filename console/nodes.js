// The same catalog supplies the picker, the inspector and the diagram.
const groups = {
  integration: "Integrações", decision: "Decisões", wait: "Esperas",
  data: "Dados", task: "Tarefas", flow: "Fluxo",
};

const nodes = [
  ["HTTP", "integration", "globe", "Chamar uma API", "Envie ou consulte dados por HTTP.", "requisição request url get post rest"],
  ["SET", "data", "edit", "Definir dados", "Escolha os campos que vão para a próxima etapa.", "preparar transformar valores saída"],
  ["SWITCH", "decision", "split", "Escolher um caminho", "Direcione o fluxo conforme o valor de um campo.", "se caso condição ramificar if else desvio"],
  ["HUMAN", "decision", "person", "Pedir aprovação", "Aguarde a decisão de uma pessoa no console.", "humano manual aprovar revisar"],
  ["WAIT", "wait", "clock", "Aguardar um tempo", "Pause o fluxo por um intervalo ou até uma data.", "esperar atraso timer delay pausar minutos"],
  ["WORKER", "task", "box", "Enviar tarefa para uma fila", "Um worker recebe a tarefa e devolve o resultado.", "processar executar serviço"],
  ["AGENT", "task", "spark", "Consultar agente de IA", "Delegue uma análise ou decisão a um agente.", "inteligência artificial ai"],
  ["DYNAMIC", "task", "box", "Escolher fila pelos dados", "Use um valor da execução para definir a fila.", "worker dinâmico tarefa"],
  ["PUBLISH_EVENT", "integration", "send", "Publicar evento", "Envie um evento para outros fluxos do Batuta.", "emitir disparar"],
  ["NATS_PUBLISH", "integration", "send", "Publicar no NATS", "Envie uma mensagem para um assunto do JetStream.", "subject broker"],
  ["KAFKA_PUBLISH", "integration", "send", "Publicar no Kafka", "Envie uma mensagem para um tópico do Kafka.", "topic broker"],
  ["DECISION_JOIN", "decision", "merge", "Combinar decisões", "Concilie os votos de uma pessoa e de um agente de IA.", "aprovação conjunta humano"],
  ["JSON_LOGIC", "decision", "code", "Avaliar uma regra", "Aplique uma regra JSONLogic aos dados da etapa.", "condição comparar"],
  ["WAIT_SIGNAL", "wait", "signal", "Aguardar sinal", "Continue quando esta execução receber um sinal.", "esperar receber"],
  ["EVENT", "wait", "signal", "Aguardar evento", "Espere um evento relacionado, inclusive de um webhook.", "escutar receber gatilho"],
  ["YIELD", "wait", "person", "Aguardar resposta manual", "Retome o fluxo quando alguém responder à tarefa.", "humano intervenção decisão"],
  ["SET_VARIABLE", "data", "edit", "Guardar variáveis", "Salve valores para usar em outras etapas da execução.", "definir variável memória"],
  ["INLINE", "data", "code", "Executar JavaScript", "Calcule um valor com uma expressão JavaScript.", "código script função"],
  ["JSON_JQ_TRANSFORM", "data", "code", "Transformar JSON", "Filtre ou reorganize dados com uma consulta jq.", "mapear extrair"],
  ["DO_WHILE", "flow", "loop", "Repetir etapas", "Percorra uma lista ou repita enquanto uma condição valer.", "laço loop iterar cada item"],
  ["FORK_JOIN_DYNAMIC", "flow", "split", "Executar em paralelo", "Distribua uma lista de tarefas entre vários ramos.", "dividir dinâmico"],
  ["JOIN", "flow", "merge", "Aguardar todos os ramos", "Continue depois que as etapas anteriores terminarem.", "juntar unir sincronizar"],
  ["EXCLUSIVE_JOIN", "flow", "merge", "Aguardar o primeiro ramo", "Continue assim que uma das alternativas terminar.", "juntar qualquer unir"],
  ["SUB_WORKFLOW", "flow", "workflow", "Chamar outro workflow", "Inicie um fluxo e aguarde o resultado dele.", "subfluxo filho subprocesso"],
  ["START_WORKFLOW", "flow", "workflow", "Iniciar outro workflow", "Dispare um fluxo e siga sem esperar a conclusão.", "subfluxo paralelo assíncrono"],
  ["NOOP", "flow", "arrow", "Repassar dados", "Passe a entrada adiante sem modificá-la.", "marcador vazio"],
  ["TERMINATE", "flow", "stop", "Encerrar execução", "Finalize o workflow neste ponto.", "parar fim terminar"],
];

const paths = {
  globe: "M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0M2 12h20M12 2C6 8 6 16 12 22 18 16 18 8 12 2Z",
  edit: "m15 5 4 4M4 20l5-1L21 7a2.8 2.8 0 0 0-4-4L5 15Z",
  split: "M4 12h3c6 0 4-7 10-7h3m-3-3 3 3-3 3M7 12c6 0 4 7 10 7h3m-3-3 3 3-3 3",
  person: "M15 7a4 4 0 1 1-8 0 4 4 0 0 1 8 0M3 20a8 7 0 0 1 11-6m0 4 2.5 2.5L22 15",
  clock: "M21.5 12a9.5 9.5 0 1 1-19 0 9.5 9.5 0 1 1 19 0M12 6v6l4 2",
  box: "M3 7l9-5 9 5v10l-9 5-9-5ZM3 7l9 5 9-5M12 12v10M7.5 4.5l9 5",
  spark: "M10 3Q11 11 19 12 11 13 10 21 9 13 1 12 9 11 10 3ZM19 2v6m-3-3h6",
  send: "m3 10 18-7-7 18-3-8-8-3ZM11 13 21 3",
  merge: "M3 5h3c6 0 4 7 10 7h5M3 19h3c6 0 4-7 10-7m1-4 4 4-4 4",
  code: "m7 7-5 5 5 5m10-10 5 5-5 5m-3-14-4 18",
  signal: "M14 12a2 2 0 1 1-4 0 2 2 0 1 1 4 0M7.8 7.8a6 6 0 0 0 0 8.4m8.4 0a6 6 0 0 0 0-8.4M5 5a10 10 0 0 0 0 14m14 0a10 10 0 0 0 0-14",
  loop: "M3 11V9a4 4 0 0 1 4-4h13m-3-3 3 3-3 3M21 13v2a4 4 0 0 1-4 4H4m3 3-3-3 3-3",
  workflow: "M3 3h7v7H3ZM14 14h7v7h-7ZM6.5 10v5a3 3 0 0 0 3 3H14",
  arrow: "M3 12h18m-7-7 7 7-7 7",
  stop: "M21.5 12a9.5 9.5 0 1 1-19 0 9.5 9.5 0 1 1 19 0M9 9h6v6H9Z",
  search: "M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0m-2 5 6 6",
  close: "M6 6l12 12M6 18 18 6",
};
const icon = name => '<svg viewBox="0 0 24 24" aria-hidden="true" width="20" height="20" fill="none" stroke="currentColor" stroke-linecap="round" stroke-linejoin="round" stroke-width="1.8"><path d="' + paths[name] + '"/></svg>';
export const nodeIcon = node => '<span class="node-icon" data-group="' + node.group + '">' + icon(node.icon) + '</span>';
const normalize = text => text.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase().trim();
export const nodeID = name => normalize(name).replace(/[^a-z0-9]+/g, "-").slice(0, 65).replace(/^-|-$/g, "") || "etapa";

export function nodeCatalog(actions) {
  const catalog = new Map();
  function add(key, group, icon, name, description, aliases, offline = false) {
    const search = normalize([key, name, description, aliases, groups[group]].join(" "));
    catalog.set(key, { key, group, icon, name, description, search, offline });
  }
  for (const args of nodes) add(...args);
  for (const [key, action] of actions) {
    add(key, "integration", action.type === "HUMAN" ? "person" : "send",
      action.provider + " · " + action.label, action.installation + " · v" + action.binding.version,
      action.binding.id + " " + action.type, !action.online);
  }
  return catalog;
}

const quick = ["HTTP", "SET", "SWITCH", "HUMAN", "WAIT", "WORKER", "AGENT"];

export function chooseNode(root, catalog, escape, context, current) {
  const dialog = document.createElement("dialog");
  dialog.className = "node-picker";
  dialog.setAttribute("aria-labelledby", "node-picker-title");
  dialog.innerHTML = '<header><div><h2 id="node-picker-title">' + (current ? "Trocar tipo de etapa" : "Adicionar etapa") +
    '</h2><p>' + escape(context) + '</p></div><button type="button" aria-label="Fechar seletor">' + icon("close") + '</button></header>' +
    '<div class="node-search">' + icon("search") + '<input type="search" role="combobox" autofocus autocomplete="off" spellcheck="false" aria-label="Buscar tipo de etapa" ' +
    'aria-controls="node-results" aria-expanded="true" aria-autocomplete="list" placeholder="Buscar ação, app ou código"></div>' +
    '<div class="node-filters" role="group" aria-label="Categorias">' + Object.entries({ all: "Todas", ...groups }).map(([key, label]) =>
      '<button type="button" data-group="' + key + '" aria-pressed="' + (key === "all") + '">' + label + '</button>').join("") +
    '</div><div class="node-results" id="node-results" role="listbox" aria-label="Tipos de etapa"></div>' +
    '<footer><span role="status"></span><span><kbd>↑</kbd> <kbd>↓</kbd> navegar &nbsp; <kbd>Enter</kbd> escolher</span></footer>';
  const input = dialog.querySelector("input");
  const list = dialog.querySelector(".node-results");
  const filters = dialog.querySelector(".node-filters");
  let group = "all";
  let active;
  function highlight(row) {
    active?.setAttribute("aria-selected", "false");
    active = row;
    if (!row) return input.removeAttribute("aria-activedescendant");
    row.setAttribute("aria-selected", "true");
    input.setAttribute("aria-activedescendant", row.id);
    row.scrollIntoView({ block: "nearest" });
  }
  function render() {
    const query = normalize(input.value);
    const words = query.split(/\s+/);
    const results = [...catalog.values()].filter(node => (group === "all" || group === node.group) &&
      words.every(word => node.search.includes(word)));
    if (query) {
      const rank = node => normalize(node.key) === query ? 0 : normalize(node.name).startsWith(query) ? 1 : 2;
      results.sort((a, b) => rank(a) - rank(b));
    }
    const sections = new Map();
    for (const node of results) {
      const heading = query ? "Resultados" : group === "all" && quick.includes(node.key) ? "Acesso rápido" : groups[node.group];
      if (!sections.has(heading)) sections.set(heading, []);
      sections.get(heading).push(node);
    }
    let i = 0;
    list.innerHTML = [...sections].map(([title, items]) =>
      '<div role="group" aria-label="' + title + '"><h3 aria-hidden="true">' + title + '</h3>' + items.map(node =>
        '<div role="option" data-node-key="' + escape(node.key) + '" id="node-option-' + i++ + '" aria-selected="false" title="' + escape(node.key) + '">' +
        nodeIcon(node) + '<span><strong>' + escape(node.name) + '</strong><small>' + escape(node.description) +
        (node.offline ? ' · <b>Offline</b>' : '') + '</small></span>' + (current === node.key ? '<small>Atual</small>' : '') + '</div>'
      ).join("") + '</div>').join("") || '<div class="node-empty">Nenhuma etapa encontrada.<button class="button" type="button">Limpar filtros</button></div>';
    dialog.querySelector("[role=status]").textContent = results.length === 1 ? "1 opção" : results.length + " opções";
    list.scrollTop = 0;
    highlight(list.querySelector("[role=option]"));
  }
  function filter(key) {
    group = key;
    for (const button of filters.children) button.setAttribute("aria-pressed", String(button.dataset.group === group));
    render();
    input.focus();
  }
  filters.onclick = event => {
    const button = event.target.closest("button");
    if (button) filter(button.dataset.group);
  };
  input.oninput = render;
  input.onkeydown = event => {
    if (event.isComposing) return;
    if (event.key === "Escape") {
      event.preventDefault();
      finish();
      return;
    }
    if (!active) return;
    if (event.key === "Enter") {
      event.preventDefault();
      finish(active.dataset.nodeKey);
    }
    if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
    event.preventDefault();
    const rows = [...list.querySelectorAll("[role=option]")];
    const delta = event.key === "ArrowDown" ? 1 : -1;
    highlight(rows[(rows.indexOf(active) + delta + rows.length) % rows.length]);
  };
  list.onclick = event => {
    if (event.target.closest("button")) {
      input.value = "";
      filter("all");
    }
    const row = event.target.closest("[role=option]");
    if (row) finish(row.dataset.nodeKey);
  };
  dialog.querySelector("header button").onclick = () => finish();
  dialog.onclick = event => {
    if (event.target === dialog && event.clientX < dialog.getBoundingClientRect().left) finish();
  };
  // Commit the choice before the next input, without waiting for the queued close event.
  const { promise, resolve } = Promise.withResolvers();
  function finish(key) {
    dialog.close();
    dialog.remove();
    resolve(key);
  }
  dialog.oncancel = event => {
    event.preventDefault();
    finish();
  };
  root.append(dialog);
  dialog.showModal();
  render();
  return promise;
}
