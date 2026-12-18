// Offer paths from the draft and its in-memory test results. Never fetch past runs.
const validKey = key => key && key.trim() === key && !/[.{}\[\]\r\n]/.test(key);
const normalize = text => text.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase();
const knownOutputs = {
  SWITCH: ["selectedCase", "branch"],
  JSON_LOGIC: ["result"], INLINE: ["result"], JSON_JQ_TRANSFORM: ["result"],
  HTTP: ["response", "response.statusCode", "response.body", "response.headers"],
  DO_WHILE: ["iteration"],
};

function fieldsOf(value, schema, prefix = "", fields = new Set()) {
  if (!value || typeof value !== "object") return fields;
  const array = !schema && Array.isArray(value);
  for (const [key, child] of Object.entries(value)) {
    if (!validKey(key)) continue;
    const path = array ? prefix + "[" + key + "]" : (prefix ? prefix + "." : "") + key;
    fields.add(path);
    fieldsOf(schema ? child?.properties : child, schema, path, fields);
  }
  return fields;
}

export function mappingSources({ steps, parents, inputs, variables, loop, exclude, samples }) {
  const byID = new Map(steps.map(step => [step.id, step]));
  const queue = [...parents];
  const seen = new Set([exclude]);
  const sources = [];
  const variableNames = new Set(variables);
  for (const id of queue) {
    const step = byID.get(id);
    if (!step || seen.has(id)) continue;
    seen.add(id);
    queue.push(...(step.after || []), ...(step.afterAny || []));
    const base = ["workflow", "tasks", "event", "loop"].includes(id) ? "tasks." + id : id;
    const fields = fieldsOf(step.outputSchema?.schema?.properties, true);
    fieldsOf(samples?.get(id)?.output, false, "", fields);
    if (["SET", "NOOP", "SET_VARIABLE"].includes(step.type)) fieldsOf(step.input, false, "", fields);
    if (step.type === "SET_VARIABLE") for (const key of fields) variableNames.add(key);
    for (const key of knownOutputs[step.type] || []) fields.add(key);
    sources.push({ name: id, title: "Saída de " + id, path: base + ".output", fields: [...fields], status: base + ".status" });
  }
  const context = [
    { title: "Entradas do workflow", path: "workflow.input", name: "entrada", fields: [...fieldsOf(inputs, true)] },
    { title: "Variáveis do workflow", path: "workflow.variables", name: "variaveis", fields: [...variableNames].filter(validKey) },
    { title: "Dados da execução", path: "workflow", fields: ["id", "correlationId", "name", "version"] },
  ];
  if (loop) context.unshift({ title: "Repetição atual", path: "loop", name: "repeticao", fields: ["iteration", "loopIndex", "loopItem"] });
  return [...sources, ...context];
}

export function chooseData(root, sources, destination, escape, apply) {
  const dialog = document.createElement("dialog");
  dialog.className = "data-picker";
  dialog.setAttribute("aria-labelledby", "mapping-title");
  dialog.innerHTML = '<header class="panel-head"><div><h2 id="mapping-title">Mapear dados</h2><small>Destino · ' +
    escape(destination) + '</small></div><button class="button" type="button" data-dismiss>Voltar</button></header>' +
    '<div class="mapping-search"><input type="search" autofocus aria-label="Buscar dados" placeholder="Buscar etapa ou campo" autocomplete="off">' +
    '<small>Escolha um campo ou todos os dados de uma origem. O valor será preenchido durante a execução.</small></div>' +
    '<div class="mapping-list"></div>';
  const search = dialog.querySelector("input");
  const list = dialog.querySelector(".mapping-list");
  const choices = [];
  function option(label, path, key, hint) {
    const id = choices.push({ path, key }) - 1;
    return '<button type="button" class="mapping-option" data-choice="' + id + '" title="' + escape(path) + '"><span>' +
      escape(label) + '</span><small>' + hint + ' ↗</small></button>';
  }
  function draw() {
    const words = normalize(search.value.trim()).split(/\s+/);
    choices.length = 0;
    let count = 0;
    list.innerHTML = sources.map((source, i) => {
      const { title, path, fields, name, status } = source;
      const matches = field => {
        const text = normalize(title + " " + path + " " + field);
        return words.every(word => text.includes(word));
      };
      const all = matches("");
      const found = all ? fields : fields.filter(matches);
      const showStatus = status && matches("status estado");
      if ((!all && !found.length && !showStatus) || count >= 80) return "";
      const visible = found.slice(0, 80 - count);
      count += visible.length + 1;
      return '<details' + (search.value.trim() || i === 0 || i < 3 && fields.length ? " open" : "") + '><summary>' +
        escape(title) + '</summary>' + visible.map(field =>
          option(field, path + (field.startsWith("[") ? "" : ".") + field, field.split(".").at(-1).replace(/\[\d+\]/g, "") || "item", "Usar")
        ).join("") +
        (all && name ? option("Todos os dados", path, name, "Usar") : "") +
        (showStatus ? option("Estado da etapa", status, "status", "Usar") : "") +
        (all && name ? '<form data-other="' + i + '"><input required aria-label="Outro campo de ' + escape(title) +
          '" placeholder="Outro campo, como cliente.nome" autocomplete="off"><button class="button">Usar campo</button></form>' : "") +
        '</details>';
    }).join("") || '<p class="dim">Nenhum campo encontrado. Limpe a busca para informar outro campo na origem.</p>';
    if (count >= 80) list.insertAdjacentHTML("beforeend", '<small>Refine a busca para ver outros campos.</small>');
    list.scrollTop = 0;
  }
  function pick({ path, key }) {
    dialog.close();
    apply(path, key);
  }
  dialog.querySelector("[data-dismiss]").onclick = () => dialog.close();
  dialog.onclose = () => dialog.remove();
  list.onclick = event => {
    const button = event.target.closest("[data-choice]");
    if (button) pick(choices[button.dataset.choice]);
  };
  list.onsubmit = event => {
    event.preventDefault();
    const field = event.target.querySelector("input");
    const value = field.value.trim();
    if (!/^[^.{}\[\]\s]+(?:\[\d+\]|\.[^.{}\[\]\s]+)*$/.test(value)) {
      field.setCustomValidity("Use o nome do campo, como cliente.nome ou itens[0].codigo.");
      field.reportValidity();
      field.oninput = () => field.setCustomValidity("");
      return;
    }
    pick({ path: sources[event.target.dataset.other].path + "." + value, key: value.split(".").at(-1).replace(/\[\d+\]/g, "") });
  };
  search.oninput = draw;
  search.onkeydown = event => {
    if (event.key === "Enter" && !event.isComposing && choices.length === 1) pick(choices[0]);
  };
  draw();
  root.append(dialog);
  dialog.showModal();
}
