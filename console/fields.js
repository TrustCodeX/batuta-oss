const types = {
  text: "Texto",
  reference: "Referência",
  number: "Número",
  boolean: "Booleano",
  null: "Nulo",
  object: "Objeto",
  array: "Lista",
};

const reference = /^\$\{([^{}]+)\}$/;
const kind = value => value === null ? "null" : Array.isArray(value) ? "array" :
  typeof value === "string" ? (reference.test(value) ? "reference" : "text") : typeof value;

function valueInput(type, value, escape) {
  switch (type) {
    case "object":
    case "array":
      return '<fieldset class="param-container" data-collection="' + type + '"><legend>' + types[type] + '</legend>' +
        rows(value, escape) + '</fieldset>';
    case "null":
      return "";
    case "boolean":
      return '<label>Valor<select data-value><option value="true"' + (value ? " selected" : "") +
        '>Verdadeiro</option><option value="false"' + (!value ? " selected" : "") + '>Falso</option></select></label>';
    case "reference":
      return referenceField(value.match(reference)?.[1] || value, escape);
    case "number":
      return '<label>Valor<input data-value type="number" step="any" required value="' + escape(value) + '"></label>';
    default:
      return '<label>Valor<textarea rows="1" data-value>' + escape(value) + '</textarea></label>';
  }
}

function referenceLabel(path) {
  return path.replace(/^workflow\.input(?=\.|$)/, "Entrada")
    .replace(/^workflow\.variables(?=\.|$)/, "Variáveis").replace(/^tasks\./, "")
    .replace(/\.output(?=\.|$)/, " › Saída").replaceAll(".", " › ");
}

export function referenceField(path, escape) {
  const input = '<label>Caminho da referência<input data-value list="builder-paths" placeholder="workflow.input.pedido" required value="' +
    escape(path) + '"></label>';
  return path ? '<details class="mapped-path"><summary title="Editar caminho da referência">' +
    escape(referenceLabel(path)) + '</summary>' + input + '</details>' : input;
}

export function appendMappedField(collection, key, expression, escape) {
  const list = collection.querySelector(":scope > [data-parameter-rows]");
  const named = collection.dataset.collection === "object";
  const keys = new Set([...list.children].map(row => row.querySelector(":scope > label > [data-parameter-key]")?.value));
  let name = key;
  for (let n = 2; keys.has(name); n++) name = key + "-" + n;
  list.insertAdjacentHTML("beforeend", parameter(name, expression, named, escape));
  const field = list.lastElementChild.querySelector("input,select");
  field.focus();
  if (named) field.select();
}

export function valueFields(value, escape) {
  const type = kind(value);
  return '<div class="param-value"><label>Tipo do valor<select data-value-type>' +
    Object.entries(types).map(([key, label]) => '<option value="' + key + '"' + (key === type ? " selected" : "") + ">" + label + '</option>').join("") +
    '</select></label><div data-value-body>' + valueInput(type, value, escape) +
    '</div><button class="map-link" type="button" data-map-data>Vincular dado</button></div>';
}

function parameter(key, value, named, escape) {
  return '<div class="param-row" data-parameter>' +
    (named ? '<label>Chave<input data-parameter-key value="' + escape(key) + '"></label>' : "") +
    valueFields(value, escape) +
    '<button class="button param-remove" type="button" data-parameter-remove aria-label="Remover parâmetro">×</button></div>';
}

function rows(value, escape) {
  const named = !Array.isArray(value);
  return '<div class="param-rows" data-parameter-rows>' +
    Object.entries(value).map(([key, item]) => parameter(key, item, named, escape)).join("") +
    '</div><button class="button" type="button" data-parameter-add>' + (named ? "+ Parâmetro" : "+ Item") +
    '</button><button class="button map-add" type="button" data-map-data>Mapear dados</button>';
}

export function parameterFields(name, label, value, escape) {
  return '<fieldset class="param-container" data-collection="object" data-parameters="' + name + '"><legend>' +
    label + '</legend>' + rows(value, escape) + '</fieldset>';
}

export function readValue(root) {
  const type = root.querySelector(":scope > label > [data-value-type]").value;
  const body = root.querySelector(":scope > [data-value-body]");
  if (type === "object" || type === "array") return readCollection(body.firstElementChild);
  if (type === "null") return null;
  const input = body.querySelector("[data-value]");
  if (!input.reportValidity()) throw new Error("Confira o valor do parâmetro.");
  if (type === "number") {
    const value = input.valueAsNumber;
    if (!Number.isFinite(value)) throw new Error("Informe um número válido.");
    return value;
  }
  if (type === "boolean") return input.value === "true";
  if (type === "reference") {
    const path = input.value.trim();
    if (!path || /[{}]/.test(path)) throw new Error("Informe o caminho da referência sem chaves.");
    return "${" + path + "}";
  }
  return input.value;
}

export function readCollection(root) {
  const items = [...root.querySelector(":scope > [data-parameter-rows]").children];
  if (root.dataset.collection === "array") return items.map(item => readValue(item.querySelector(":scope > .param-value")));
  const entries = items.map(item => [
    item.querySelector(":scope > label > [data-parameter-key]").value,
    readValue(item.querySelector(":scope > .param-value")),
  ]);
  if (new Set(entries.map(([key]) => key)).size !== entries.length) throw new Error("Use chaves diferentes no mesmo objeto.");
  return Object.fromEntries(entries);
}

export function bindParameterFields(root, escape) {
  root.addEventListener("input", ({ target }) => {
    if (target.matches(".mapped-path [data-value]")) {
      target.closest(".mapped-path").querySelector("summary").textContent = referenceLabel(target.value) || "Escolha um dado";
    }
  });
  root.addEventListener("change", ({ target }) => {
    if (!target.matches("[data-value-type]")) return;
    const type = target.value;
    const initial = { text: "", reference: "", number: 0, boolean: false, null: null, object: {}, array: [] };
    target.closest(".param-value").querySelector(":scope > [data-value-body]").innerHTML = valueInput(type, initial[type], escape);
  });
  root.addEventListener("click", ({ target }) => {
    if (target.matches("[data-parameter-remove]")) {
      const row = target.closest("[data-parameter]");
      const next = row.nextElementSibling || row.previousElementSibling;
      const add = row.parentElement.nextElementSibling;
      row.remove();
      (next?.querySelector("input,select") || add).focus();
      return;
    }
    if (!target.matches("[data-parameter-add]")) return;
    const collection = target.closest("[data-collection]");
    const list = collection.querySelector(":scope > [data-parameter-rows]");
    const named = collection.dataset.collection === "object";
    const keys = new Set([...list.children].map(row => row.querySelector(":scope > label > [data-parameter-key]")?.value));
    let next = list.children.length + 1;
    while (keys.has("parametro-" + next)) next++;
    list.insertAdjacentHTML("beforeend", parameter("parametro-" + next, "", named, escape));
    const field = list.lastElementChild.querySelector("input,select");
    field.focus();
    if (named) field.select();
  });
}
