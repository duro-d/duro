import {createDiagram} from "./diagram.js";

const $ = id => document.getElementById(id);
const paths = {
  quota: "M20 14a8 8 0 1 1-10-10v10z M14 2v8h8a8 8 0 0 0-8-8z",
  auction: "M10 3l7 7-5 5-7-7z M8 5l-2-2m9 9 2 2m-5-7-8 8m11-3 7 7-2 2-7-7M3 21h9",
  external: "M12 5H4v15h15v-8M11 13 21 3m-7 0h7v7",
  code: "M7 6l-6 6 6 6m10-12 6 6-6 6M15 3 9 21",
  copy: "M9 9h12v12H9zM15 6V3H3v12h3",
  up: "M12 20V4m-7 7 7-7 7 7",
  down: "M12 4v16m-7-7 7 7 7-7",
  expand: "M4 9V4h5m6 0h5v5m0 6v5h-5m-6 0H4v-5",
  collapse: "M5 5l14 14m0-14L5 19",
  plus: "M12 4v16M4 12h16",
  spend: "M4 12h16",
  read: "M2 12Q12-4 22 12Q12 28 2 12ZM15 12a3 3 0 1 1-6 0 3 3 0 0 1 6 0",
  lock: "M5 10h14v11H5zM8 10V7a4 4 0 0 1 8 0v3M12 15v2",
  ticket: "M5 3l3 2 4-2 4 2 3-2v18l-3-2-4 2-4-2-3 2zM9 10h6m-6 4h4",
  repeat: "M4 4v6h6M4 10a8 8 0 1 1 1 7",
  conflict: "M3 4h4l10 16h4m-3-3 3 3-3 3M3 20h4l3-5m4-6 3-5h4m-3-3 3 3-3 3",
  refresh: "M3 4v6h6M3 10a9 9 0 0 1 16-4M21 20v-6h-6m6 0a9 9 0 0 1-16 4",
  move: "M3 8h18l-5-5M21 16H3l5 5",
  stop: "M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0M9 9h6v6H9z",
  play: "M6 4v16l14-8z",
  logs: "M3 4h18v16H3zM7 9l3 3-3 3m6 0h4"
};
for (const el of document.querySelectorAll("[data-icon]")) {
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  const path = document.createElementNS(svg.namespaceURI, "path");
  path.setAttribute("d", paths[el.dataset.icon]);
  svg.setAttribute("viewBox", "0 0 24 24");
  svg.setAttribute("class", "icon");
  svg.setAttribute("aria-hidden", "true");
  svg.append(path);
  el.prepend(svg);
}

function set(id, text) {
  const el = $(id);
  if (!el.dataset.icon) {
    if (el.textContent !== text) el.textContent = text;
    return;
  }
  if (el.lastChild.nodeType !== Node.TEXT_NODE) el.append("");
  el.lastChild.nodeValue = text;
}


let state = {items: [], pending: [], logs: [], services: {}};
let current = null;
try { current = sessionStorage.getItem("duro-object"); } catch {}
let kind = "quota";
let connected = false;
let offline = "";
let lastEvent = null;
const pending = new Map();
const local = new Map();
const workers = ["worker1", "worker2"];
const exclusive = ["move", "kill", "heal"];
const active = () => state.items.find(obj => obj.id === current);
const busy = (id = current) => {
  const task = pending.get(id);
  const remote = state.pending.find(item => item.object_id === id);
  return remote?.command === "run" ? remote : task || remote;
};
const locked = () => [...pending.values(), ...state.pending].some(task => exclusive.includes(task.command));
const healthy = status => ["running", "healthy"].includes(status);
const updateDiagram = createDiagram($("diagram"), node => {
  $("node").value = $("node").value === node ? "" : node;
  render();
});

function selectObject(obj) {
  current = obj.id;
  kind = obj.kind;
  try { sessionStorage.setItem("duro-object", current); } catch {}
  const view = local.get(current);
  $("amount").value = view.amount;
  $("bidder").value = view.bidder;
  lastEvent = null;
  if (connected) render();
}

function register(obj, index) {
  const button = document.createElement("button");
  const title = document.createElement("b");
  const value = document.createElement("strong");
  const info = document.createElement("small");
  const name = {quota: "Квота ", auction: "Аукцион ", compute: "Расчёт π "}[obj.kind] + index;
  if (index === 1) button.id = obj.kind;
  button.dataset.objectId = obj.id;
  button.className = obj.kind;
  button.onclick = () => {
    if (obj.id !== current) selectObject(state.items.find(item => item.id === obj.id));
  };
  title.textContent = name;
  button.append(title, value, info);
  $("items").append(button);
  const amount = {quota: "3", auction: "120", compute: "24"}[obj.kind];
  local.set(obj.id, {button, name, amount, bidder: "Ира"});
}

function strip() {
  for (const obj of state.items) {
    const view = local.get(obj.id);
    const {button} = view;
    const task = busy(obj.id);
    const down = state.services[obj.owner] === "exited";
    const auction = obj.kv?.auction;
    const compute = obj.kind === "compute";
    const value = compute ? obj.kv?.steps : obj.kind === "quota" ? obj.kv?.remaining : auction?.price;
    const series = task?.command === "run" && task.total;
    const status = offline || state.error ? "Нет данных" :
      series ? (view.stopping ? "Остановка…" : "В работе") :
      task ? commands[task.command] + "…" : down ? "Остановлен" :
      view.result?.[0] === "error" ? view.result[1] : auction?.closed ? "Закрыт" :
      compute ? "шагов " + (obj.kv?.steps ?? "–") :
      obj.kind === "quota" ? "лимит " + obj.initial : auction?.bidder || "Торги";
    const info = (obj.owner || "?") + " · " + status;
    button.setAttribute("aria-pressed", obj.id === current);
    button.dataset.waiting = !!task || down;
    button.title = obj.id + " · " + (value ?? "–") + " · " + info;
    button.children[1].textContent = series ? task.done + "/" + task.total : compute ?
      obj.kv?.samples ? obj.kv.estimate.toFixed(3) : "–" : value ?? "–";
    button.classList.toggle("running", !!series);
    if (series) button.style.setProperty("--done", task.done / task.total * 100 + "%");
    button.children[2].textContent = info;
  }
}

function health() {
  const list = offline || state.error ? [] : Object.entries(state.services);
  const ready = list.filter(([,status]) => healthy(status)).length;
  $("health").dataset.state = offline || state.error || ready !== list.length ? "error" : "ok";
  set("healthText", offline || state.error ? "Нет данных" : "Сервисы " + ready + "/" + list.length);
  $("services").replaceChildren(...list.map(([name, status]) => {
    const row = document.createElement("div");
    row.className = "line";
    const value = document.createElement("span");
    value.className = healthy(status) ? "good" : "bad";
    value.textContent = status;
    row.append(name, value);
    return row;
  }));
  if (!list.length) set("services", offline || state.error || "Ждём сведения о сервисах.");
  for (const [id, url] of [["grafana", state.grafana], ["grafanaLogs", state.grafana_logs]]) {
    if (/^https?:\/\//.test(url)) $(id).href = url;
    else $(id).removeAttribute("href");
  }
}


const ownerProbe = event => event.request_id?.startsWith("owner-");
const storageRead = event => ["read", "describe"].includes(event.operation);

function pickEvent(batch, task) {
  if (task?.id) {
    const requested = batch.findLast(event => event.request_id === task.id);
    if (requested) return requested;
  }
  if (task?.command === "read") return batch.findLast(event => event.operation === "read");
  if (task?.command === "move") return batch.findLast(event => event.operation === "transfer");
  const call = batch.findLast(event => ["transfer", "invoke", "create"].includes(event.operation) && !ownerProbe(event));
  if (call) return call;
  // При записи дополнительное чтение может попасть в следующий снимок.
  if (task && ["spend", "bid", "close", "create", "auction", "compute", "run"].includes(task.command)) return null;
  return batch.at(-1);
}

function diagramEvent(obj, event, task) {
  if (event.code !== "OK") return event;
  if (obj.kind === "compute" && event.operation === "read") {
    return {...event, result: obj.kv};
  }
  if (event.operation === "read" && task?.command === "read") {
    return {...event, result: obj.kv?.auction || obj.kv};
  }
  if (event.operation === "invoke" && obj.receipt && event.request_id === obj.receipt.id) {
    return {...event, result: obj.receipt.result, replay: task?.replay === true};
  }
  return event;
}

function ms(value) {
  return value == null ? "" : Number(value.toFixed(2)) + " мс";
}

async function trace(panel, event) {
  const header = document.createElement("div");
  header.className = "line";
  const title = document.createElement("b");
  title.textContent = "Исполнение и хранение · ID " + event.request_id;
  header.append(title);
  if ($("grafanaLogs").hasAttribute("href")) {
    const url = new URL(state.grafana_logs);
    url.searchParams.set("var-search", event.request_id);
    const link = document.createElement("a");
    link.href = url.href;
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    link.textContent = "В Grafana ↗";
    header.append(link);
  }
  const body = document.createElement("div");
  body.textContent = "Получаем записи…";
  panel.replaceChildren(header, body);
  const query = new URLSearchParams({object_id: event.object_id, id: event.request_id});
  try {
    const response = await fetch("/api/trace?" + query, {signal: AbortSignal.timeout(8000)});
    const data = await response.json();
    if (!response.ok) {
      body.textContent = data.message || "Не удалось получить записи.";
      return;
    }
    if (!data.events.length) {
      body.textContent = "В последних записях нет этого ID.";
      return;
    }
    body.replaceChildren(...data.events.map(item => {
      const line = document.createElement("div");
      line.className = "entry";
      const time = item.time ? new Date(item.time).toLocaleTimeString("ru-RU") : null;
      const epoch = item.epoch == null ? null : "epoch " + item.epoch;
      for (const value of [time, item.service, item.operation, item.code, epoch, ms(item.duration_ms)]) {
        const cell = document.createElement("span");
        cell.textContent = value || "–";
        line.append(cell);
      }
      if (item.code) line.children[3].className = item.code === "OK" ? "good" : "bad";
      return line;
    }));
  } catch {
    body.textContent = "Не удалось получить записи. Раскройте строку ещё раз.";
  }
}

function logRow(event, current, previous) {
  const row = previous || document.createElement("details");
  const head = document.createElement("summary");
  head.className = "row";
  head.title = "Открыть запись шлюза";
  if (current) head.classList.add(event.code === "OK" ? "success" : "failure");
  const item = state.items.find(obj => obj.id === event.object_id);
  const method = item?.kind === "compute" && event.operation === "invoke" ? "step" :
    event.code === "OK" && item?.history.find(receipt => receipt.id === event.request_id)?.command;
  const route = event.target ? (event.source || "?") + "→" + event.target : event.worker;
  const cells = [
    event.time ? new Date(event.time).toLocaleTimeString("ru-RU") : "",
    local.get(event.object_id)?.name || event.object_id,
    ownerProbe(event) ? "Владелец" : method || event.operation,
    event.request_id || event.reason, route || (storageRead(event) ? "storage" : ""),
    event.epoch, event.code + (event.count > 1 ? " ×" + event.count : ""), ms(event.duration_ms)
  ];
  for (const [i, text] of cells.entries()) {
    const cell = document.createElement("span");
    cell.textContent = text || "–";
    if (!text) cell.dataset.empty = "";
    if (i === 3 && event.request_id) cell.dataset.prefix = "ID ";
    if (i === 5) cell.dataset.prefix = "epoch ";
    if (i === 1) cell.title = event.object_id;
    if (i === 7) cell.title = "Время обработки одного запроса на шлюзе";
    if (i === 4 && event.target) {
      cell.dataset.short = route.replaceAll("worker", "W");
    }
    if (i === 6) cell.className = event.code === "OK" ? "good" : "bad";
    head.append(cell);
  }
  if (!previous) {
    row.append(head);
    if (event.request_id) {
      const panel = document.createElement("div");
      panel.className = "trace";
      row.append(panel);
      row.ontoggle = () => { if (row.open) trace(panel, event); };
    }
    row.append(document.createElement("pre"));
  } else {
    row.firstChild.replaceWith(head);
  }
  row.lastChild.textContent = JSON.stringify(event, null, 2);
  return row;
}

let logKey;
let logRows = new Map();
function journal() {
  const node = $("node").value;
  const source = $("scope").value === "all" ? state.logs : state.logs.filter(e => e.object_id === current);
  const events = [...source].reverse().filter(e => !node || e.service === node ||
    [e.worker, e.target, e.source].includes(node) || (node === "storage" && storageRead(e)));
  const recent = local.get(current)?.highlight;
  const key = JSON.stringify([events, recent]);
  if (key === logKey) return;
  logKey = key;
  // Сохраняем раскрытые строки при обновлении ленты. Записи по ID запрашиваем только при раскрытии.
  const previous = logRows;
  logRows = new Map();
  const rows = events.map(event => {
    const id = JSON.stringify([event.time, event.object_id, event.operation, event.request_id, event.code]);
    const row = logRow(event, recent && recent.time === event.time && event.object_id === current, previous.get(id));
    logRows.set(id, row);
    return row;
  });
  if (!rows.length) {
    const empty = document.createElement("p");
    empty.textContent = node ? "Нет событий для узла" : "Нет событий";
    rows.push(empty);
  }
  $("events").replaceChildren(...rows);
  filterJournal();
}

function filterJournal() {
  const query = $("search").value.trim().toLowerCase();
  const rows = $("events").querySelectorAll("details");
  let matches = 0;
  for (const row of rows) {
    row.hidden = !!query && !(row.firstChild.textContent + row.lastChild.textContent).toLowerCase().includes(query);
    if (!row.hidden) matches++;
  }
  $("noMatch").hidden = !rows.length || matches > 0;
}

$("search").oninput = filterJournal;
$("scope").onchange = journal;


let programRequest;
let codeObject;

function showKV() {
  const obj = state.items.find(item => item.id === codeObject);
  const kv = obj?.kv;
  const partial = obj?.kind === "compute" && kv && !("seed" in kv);
  set("kvTitle", partial ? "Результат шага" : "Состояние KV");
  $("partialHint").hidden = !partial;
  set("kv", kv ? JSON.stringify(kv, null, 2) : "Нет данных");
}

function highlightCode(source, methods) {
  $("source").replaceChildren();
  $("methods").replaceChildren();
  const lines = source.split("\n");
  const targets = new Map();
  const token = /"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|\/\/.*|\b(?:export|const|async|function|await|return|if|typeof|true|false|null)\b|\b\w+(?=\()|\b\d+\b/g;
  for (const [index, line] of lines.entries()) {
    const row = document.createElement("span");
    row.className = "sourceLine";
    row.dataset.line = index + 1;
    let pos = 0;
    for (const match of line.matchAll(token)) {
      const part = match[0];
      row.append(line.slice(pos, match.index));
      const span = document.createElement("span");
      span.textContent = part;
      if (/^["']/.test(part)) span.className = "string";
      else if (part.startsWith("//")) span.className = "comment";
      else if (line[match.index + part.length] === "(") {
        span.className = "function";
        if (methods.includes(part) && !targets.has(part)) targets.set(part, row);
      } else span.className = "keyword";
      row.append(span);
      pos = match.index + part.length;
    }
    row.append(line.slice(pos));
    $("source").append(row);
    if (index < lines.length - 1) $("source").append("\n");
  }
  for (const name of methods) {
    const button = document.createElement("button");
    button.textContent = name;
    button.className = "small";
    button.disabled = !targets.has(name);
    button.onclick = () => {
      $("source").querySelector(".marked")?.classList.remove("marked");
      const target = targets.get(name);
      target.classList.add("marked");
      target.scrollIntoView({block: "center"});
    };
    $("methods").append(button);
  }
  $("source").scrollTop = 0;
}

$("code").onclick = async () => {
  const obj = active();
  codeObject = obj.id;
  const request = new AbortController();
  programRequest = request;
  set("programTitle", local.get(obj.id).name + " · " + obj.id);
  set("codeStatus", "Загрузка…");
  set("copy", "Копировать");
  $("copy").disabled = true;
  $("listing").hidden = true;
  $("program").showModal();
  try {
    const response = await fetch("/api/code?" + new URLSearchParams({object_id: obj.id}), {signal: request.signal});
    const data = await response.json();
    if (request.signal.aborted) return;
    if (!response.ok || data.kind !== obj.kind || typeof data.source !== "string") {
      set("codeStatus", data.message || "Не удалось получить код объекта.");
      return;
    }
    set("codeStatus", "JavaScript · " + data.kind + " · версия " + data.version);
    set("digest", data.sha256);
    showKV();
    highlightCode(data.source, data.methods);
    $("listing").hidden = false;
    $("copy").disabled = false;
    $("copy").onclick = async () => {
      try {
        await navigator.clipboard.writeText(data.source);
        set("copy", "Скопировано");
      } catch {
        window.getSelection().selectAllChildren($("source"));
        set("codeStatus", "Код выделен. Скопируйте его с клавиатуры.");
      }
    };
  } catch {
    if (!request.signal.aborted) set("codeStatus", "Не удалось загрузить код.");
  }
};
$("program").onclose = () => programRequest.abort();
$("dismiss").onclick = () => $("program").close();

function receipt() {
  const obj = active();
  const id = local.get(current)?.receipt;
  if (!id || obj?.receipt?.id === id) return obj?.receipt;
  return obj?.history.find(item => item.id === id) || obj?.receipt;
}

function receiptLabel(item) {
  const operation = item.command === "close" ? "Закрытие" :
    item.command === "spend" ? "Списали " + item.amount : item.bidder + " · " + item.amount;
  return operation + " · " + item.id;
}

let historyKey;
function computation(obj) {
  const task = busy();
  const run = task?.command === "run" ? task : obj.last_run || local.get(current).series;
  const kv = obj.kv;
  set("metric", "Оценка π");
  set("value", kv?.samples ? kv.estimate.toFixed(6) : "–");
  $("value").classList.add("long");
  set("context", (kv?.samples?.toLocaleString("ru-RU") ?? "–") + " точек");
  set("recordTitle", "Всего шагов");
  set("record", String(kv?.steps ?? "–"));
  $("record").classList.add("long");
  set("recordDetail", "");
  set("runLabel", run?.total ? run.done + " из " + run.total : "от 1 до 60");
  $("progress").max = run?.total || 1;
  $("progress").value = run?.done || 0;
  $("progress").hidden = !run;
}

function metrics() {
  const obj = active();
  const item = receipt();
  const auction = obj?.kv?.auction;
  const quota = kind === "quota";
  set("objectId", obj?.id || "Нет объекта");
  const scope = local.get(current)?.name || "Текущий объект";
  if ($("scope").options[0].text !== scope) $("scope").options[0].text = scope;
  $("calculation").hidden = kind !== "compute";
  $("receipts").hidden = kind === "compute";
  if (kind === "compute") return computation(obj);
  set("recordTitle", "По квитанции");
  set("metric", quota ? "Остаток" : auction?.closed ? "Итоговая цена" : "Цена");
  for (const [id, value] of [
    ["value", quota ? obj?.kv?.remaining : auction?.price],
    ["record", quota ? item?.result?.remaining : item?.result?.price]
  ]) {
    set(id, String(value ?? "–"));
    $(id).classList.toggle("long", value != null && String(value).length > 5);
  }
  set("context", !obj ? "" : quota ? "из " + obj.initial : auction?.bidder ||
    (auction?.closed ? "Без ставок" : "Стартовая цена"));
  set("recordDetail", item ? quota ? "списали " + item.amount :
    item.result?.bidder || "без ставок" : "");

  const key = JSON.stringify(obj?.history);
  if (historyKey !== key) {
    historyKey = key;
    const options = (obj?.history || []).map(r => new Option(receiptLabel(r), r.id));
    $("receipt").replaceChildren(...(options.length ? options.reverse() : [new Option("Пока нет", "")]));
  }
  if ($("receipt").value !== (item?.id || "")) $("receipt").value = item?.id || "";
  $("receipt").title = item ? receiptLabel(item) : "";
}

function controls() {
  const obj = active();
  const item = receipt();
  const quota = kind === "quota";
  const stopped = workers.find(name => state.services[name] === "exited");
  const ready = workers.every(name => healthy(state.services[name]));
  const unavailable = !!(offline || state.error || !connected);
  const disabled = !!busy() || unavailable;
  const closed = obj?.kv?.auction?.closed;
  $("new").disabled = unavailable || pending.has("new");
  $("code").disabled = unavailable || !obj;
  const compute = kind === "compute";
  const running = busy()?.command === "run";
  $("action").classList.toggle("auction", kind === "auction");
  $("amount").min = compute ? 1 : -Number.MAX_SAFE_INTEGER;
  $("amount").max = compute ? 60 : Number.MAX_SAFE_INTEGER;
  $("amount").setAttribute("aria-label", compute ? "Число шагов" : "Сумма");
  set("submit", compute ? "Запустить" : quota ? "Списать" : "Ставка");
  $("submit").firstChild.firstChild.setAttribute("d", compute ? paths.play : quota ? paths.spend : paths.auction);
  $("submit").hidden = running;
  $("stopRun").hidden = !running;
  $("stopRun").disabled = !!local.get(current)?.stopping || unavailable;
  $("bidder").hidden = $("close").hidden = kind !== "auction";
  for (const id of ["amount", "submit", "close", "bidder"]) {
    $(id).disabled = !!(disabled || !obj || closed || (id === "bidder" && kind !== "auction"));
  }
  $("read").disabled = $("owner").disabled = disabled || !obj;
  $("receipt").disabled = !!busy() || !item;
  $("replay").disabled = disabled || !item;
  $("conflict").disabled = disabled || !item || item.command === "close";
  set("owner", obj?.owner || "Проверить");
  set("epoch", "epoch " + (obj?.epoch ?? "·"));
  $("move").disabled = !!(disabled || !obj || !ready || locked() || obj.move_wait);
  set("move", obj?.move_wait ? "Через " + obj.move_wait + " с" : "Перенести");
  $("move").title = obj?.move_wait ? "Между переносами одного объекта нужна минута" : "Перенести на другого исполнителя";
  $("kill").hidden = !!stopped;
  $("kill").disabled = disabled || !obj?.owner || !obj.epoch || !ready || locked();
  $("heal").hidden = !stopped;
  $("heal").disabled = disabled || !obj || locked();
  set("heal", "Вернуть " + (stopped || ""));
}

function outcome(tone = "", title = "", message = "", duration = "") {
  $("outcome").hidden = !title;
  $("outcome").dataset.tone = tone;
  set("summary", title);
  set("message", message);
  set("elapsed", duration);
}

const commands = {
  compute: "Новый расчёт π", run: "Расчёт π", stop: "Остановка серии",
  create: "Новая квота", auction: "Новый аукцион", spend: "Списание", bid: "Ставка",
  close: "Закрытие", read: "Чтение", owner: "Проверка владельца", move: "Перенос",
  kill: "Остановка", heal: "Запуск исполнителя"
};


function status() {
  const obj = active();
  const view = local.get(current);
  const task = busy();
  const lost = obj?.owner && state.services[obj.owner] === "exited";
  if (offline || state.error) return outcome("error", "Нет свежих данных", offline || state.error);
  if (!obj) return outcome("", "Нет объектов");
  if (task?.command === "run") {
    const title = view.stopping ? "Остановка после текущего шага" : "Расчёт π";
    return outcome(view.stopError ? "error" : "busy", title, view.stopError,
      view.since ? Math.floor((Date.now() - view.since) / 1000) + " с" : "");
  }
  if (task || lost) {
    const message = lost ? obj.owner + " остановлен. Ждём нового владельца." :
      task.id ? "ID " + task.id : "";
    return outcome("busy", task ? commands[task.command] : "Восстановление", message,
      view.since ? Math.floor((Date.now() - view.since) / 1000) + " с" : "");
  }
  if (view.result) return outcome(...view.result);
  if (!obj.kv) return outcome("error", "Нет данных", "Прочитайте состояние из хранилища.");
  if (kind === "compute" && obj.last_run) {
    const run = obj.last_run;
    const title = !run.ok ? "Ошибка расчёта" : run.stopped ? "Серия остановлена" : "Серия завершена";
    return outcome(run.ok ? "ok" : "error", title);
  }
  if (obj.kv.auction?.closed) return outcome("", "Аукцион закрыт");
  outcome();
}

function render() {
  strip();
  metrics();
  controls();
  journal();
  status();
  const stale = offline || state.error;
  updateDiagram({services: stale ? {} : state.services, object: stale ? null : active() || null, kind,
    items: stale ? [] : state.items, busy: busy(), event: stale ? null : lastEvent, selected: $("node").value || null});
  if ($("program").open) showKV();
}

function sync(next) {
  const prior = state;
  state = next;
  const counts = {quota: 0, auction: 0, compute: 0};
  const known = new Set(prior.logs.map(e => e.time + ":" + e.object_id + ":" + e.count));
  for (const obj of state.items) {
    const index = ++counts[obj.kind];
    if (!local.has(obj.id)) register(obj, index);
    const view = local.get(obj.id);
    const task = busy(obj.id);
    if (task?.command === "run" && task.total) {
      if (view.series?.id !== task.id) {
        view.result = null;
        view.stopError = null;
        view.stopping = false;
      }
      view.series = {id: task.id, done: task.done, total: task.total, observed: true};
      if (task.stopping) view.stopping = true;
    } else if (!task && view.series?.observed) {
      delete view.series;
      view.stopping = false;
    }
    const stopped = state.services[obj.owner] === "exited";
    if (task || stopped) view.since ??= Date.now();
    else delete view.since;
    if (stopped) view.stopped = obj.owner;
    if (view.stopped && obj.owner && view.stopped !== obj.owner && healthy(state.services[obj.owner])) {
      if (!task) view.result = ["ok", view.stopped + " → " + obj.owner + " · epoch " + obj.epoch];
      delete view.stopped;
    }
    const batch = state.logs.filter(e => e.object_id === obj.id && !known.has(e.time + ":" + e.object_id + ":" + e.count));
    const event = pickEvent(batch, task);
    if (event) {
      view.highlight = event;
      if (obj.id === current && connected && !document.hidden) lastEvent = diagramEvent(obj, event, task);
    }
  }
  if (!connected || !active()) {
    const obj = active() || state.items[0];
    if (obj) selectObject(obj);
  }
  connected = true;
}

let polling;
let again = false;
let timer;
function refresh() {
  clearTimeout(timer);
  if (polling) {
    again = true;
    return polling;
  }
  polling = (async () => {
    do {
      again = false;
      let next;
      try {
        const response = await fetch("/api/state", {signal: AbortSignal.timeout(8000)});
        if (!response.ok) throw new Error();
        next = await response.json();
        if (again) continue;
        offline = "";
      } catch {
        offline = "Проверьте, работает ли сервер демо.";
        lastEvent = null;
      }
      if (next) sync(next);
      health();
      render();
    } while (again);
  })().finally(() => {
    polling = null;
    timer = setTimeout(refresh, 900);
  });
  return polling;
}

function requestId() {
  return Array.from(crypto.getRandomValues(new Uint8Array(5)), byte => byte.toString(16).padStart(2, "0")).join("");
}

function action(body) {
  return fetch("/api/action", {
    method: "POST",
    headers: {"Content-Type": "application/json", "X-Duro-Demo": "1"},
    body: JSON.stringify(body)
  });
}

$("stopRun").onclick = async () => {
  const view = local.get(current);
  const task = busy();
  if (view.stopping || task?.command !== "run") return;
  view.stopping = true;
  view.stopError = null;
  render();
  try {
    const response = await action({command: "stop", kind, object_id: current, id: task.id});
    const data = await response.json();
    if (!data.ok) view.stopError = data.message;
  } catch {
    view.stopError = "Не удалось подтвердить остановку.";
  }
  if (view.stopError) view.stopping = false;
  await refresh();
};

async function send(command, args = {}, replay = null) {
  const creating = ["create", "auction", "compute"].includes(command);
  const obj = active();
  const key = creating ? "new" : obj.id;
  if (busy(key) || (exclusive.includes(command) && locked())) return;
  const body = {kind: creating ? $("newKind").value : obj.kind, command, ...args};
  if (!creating) body.object_id = obj.id;
  if (command === "kill") {
    body.owner = obj.owner;
    body.epoch = obj.epoch;
  }
  pending.set(key, {...body, replay: !!replay, ...(command === "run" && {done: 0, total: body.amount})});
  if (command === "run") Object.assign(local.get(key), {stopping: false, stopError: null, series: null});
  if (!creating) {
    local.get(key).since = Date.now();
    lastEvent = null;
  } else set("new", "Создаём…");
  render();
  let data;
  let result;
  try {
    const response = await action(body);
    data = await response.json();
    const duration = ms(data.duration_ms);
    if (!data.ok) {
      const status = "HTTP " + response.status;
      const message = data.message?.replace(new RegExp("^\\w+ " + status + " "), "") || "";
      result = ["error", status, message, duration];
    } else if (replay) {
      result = ["ok", "Повтор ID " + body.id, data.message, duration];
    } else {
      result = ["ok", data.message || commands[command], "", duration];
    }
  } catch {
    result = ["error", "Ответ не получен", "Проверьте журнал шлюза." + (body.id ? " ID " + body.id : "")];
  }
  await refresh();
  pending.delete(key);
  if (creating) set("new", "Добавить");
  const target = state.items.find(item => item.id === (creating ? data?.object_id : key));
  const view = local.get(target?.id || obj?.id);
  if (command === "run" && data?.total) view.series = {done: data.done, total: data.total};
  if (view && data?.ok && body.id && command !== "run") {
    view.receipt = body.id;
    if (replay) {
      const actual = target?.receipt;
      const before = replay.result;
      const after = actual?.result;
      if (!actual || actual.id !== replay.id || !after) {
        result = ["error", "Квитанция не подтверждена", "Проверьте запрос " + body.id + " в журнале."];
      } else if (Object.keys({...before, ...after}).some(k => before[k] !== after[k])) {
        result = ["error", "Квитанции не совпали", "По тому же ID пришёл другой результат."];
      } else if (target.kv && command === "spend" && target.kv.remaining === obj.kv?.remaining) {
        result[2] = "Квитанция совпала. Остаток не изменился.";
      }
    }
  }
  if (view) view.result = result;
  if (creating && target && data?.ok) {
    selectObject(target);
    view.button.focus();
    lastEvent = view.highlight;
  }
  render();
}

function repeat(item, amount = item.amount) {
  const args = {id: item.id};
  if (item.command !== "close") args.amount = amount;
  if (item.command === "bid") args.bidder = item.bidder;
  send(item.command, args, item.amount === amount ? item : null);
}

function dialog(title, text, label, amount, run, creating = false) {
  $("newKind").hidden = !creating;
  const input = $("number");
  set("heading", title);
  set("explain", text);
  set("accept", label);
  $("accept").className = amount == null ? "danger" : "primary";
  input.disabled = input.hidden = amount == null;
  input.value = amount ?? "";
  input.setAttribute("aria-label", text);
  input.setCustomValidity("");
  const obj = active();
  $("confirm").onsubmit = event => {
    event.preventDefault();
    $("prompt").close();
    if (creating || (obj?.id === active()?.id && (amount !== null ||
      (obj?.owner === active()?.owner && obj?.epoch === active()?.epoch)))) run(input.valueAsNumber);
    else {
      local.get(current).result = ["error", "Назначение изменилось", "Проверьте объект и владельца перед повтором."];
      render();
    }
  };
  $("prompt").showModal();
  if (!input.disabled) input.select();
}

for (const id of ["amount", "number"]) {
  $(id).min = -Number.MAX_SAFE_INTEGER;
  $(id).max = Number.MAX_SAFE_INTEGER;
}
$("amount").oninput = () => { local.get(current).amount = $("amount").value; };
$("bidder").oninput = () => { local.get(current).bidder = $("bidder").value; };
$("action").onsubmit = event => {
  event.preventDefault();
  const args = {amount: $("amount").valueAsNumber, id: requestId()};
  if (kind === "auction") args.bidder = $("bidder").value.trim();
  send({quota: "spend", auction: "bid", compute: "run"}[kind], args);
};
$("new").onclick = () => {
  $("newKind").value = kind;
  dialog("Добавить объект", "", "Создать", 10, amount =>
    send($("newKind").value === "quota" ? "create" : $("newKind").value,
      $("newKind").value === "compute" ? {} : {amount}), true);
  $("newKind").onchange();
  if (!$("number").hidden) $("number").select();
};
$("newKind").onchange = () => {
  const quota = $("newKind").value === "quota";
  const compute = $("newKind").value === "compute";
  $("number").disabled = $("number").hidden = compute;
  const label = compute ? "" : quota ? "Лимит" : "Стартовая цена";
  set("explain", label);
  $("number").setAttribute("aria-label", label);
  $("number").value = quota ? 10 : 100;
};
$("receipt").onchange = () => {
  local.get(current).receipt = $("receipt").value;
  render();
};
$("replay").onclick = () => repeat(receipt());
$("conflict").onclick = () => {
  const item = receipt();
  dialog("Другая сумма с тем же ID", "ID " + item.id + " · Исходная сумма " +
    item.amount, "Отправить", item.amount === Number.MAX_SAFE_INTEGER ? item.amount - 1 : item.amount + 1,
    amount => repeat(item, amount));
  $("number").oninput = () => $("number").setCustomValidity(
    $("number").valueAsNumber === item.amount ? "Укажите другую сумму." : "");
};
$("prompt").onclose = () => { $("number").oninput = null; };
$("cancel").onclick = () => $("prompt").close();
$("kill").onclick = () => dialog("Остановить " + active().owner + "?",
  "Контейнер остановится. Запросы ко всем его объектам могут ждать до 30 с.",
  "Остановить", null, () => send("kill"));
$("close").onclick = () => send("close", {id: requestId()});
for (const command of ["read", "move", "owner", "heal"]) $(command).onclick = () => send(command);
$("node").onchange = () => {
  render();
};
document.addEventListener("click", event => {
  if (!$("health").contains(event.target)) $("health").open = false;
});

$("expand").hidden = !document.fullscreenEnabled;
$("expand").onclick = async () => {
  try {
    if (document.fullscreenElement) await document.exitFullscreen();
    else await document.documentElement.requestFullscreen();
  } catch {
    local.get(current).result = ["error", "Полный экран недоступен", "Проверьте разрешения браузера."];
    status();
  }
};
document.addEventListener("fullscreenchange", () => {
  const label = document.fullscreenElement ? "Выйти из полноэкранного режима" : "На весь экран";
  $("expand").title = label + " (F)";
  $("expand").setAttribute("aria-label", label);
});
document.addEventListener("keydown", event => {
  if (event.key === "Escape") $("health").open = false;
  if (event.code === "KeyF" && !event.repeat && !event.ctrlKey && !event.metaKey && !event.altKey &&
    !document.querySelector("dialog[open]") && !event.target.matches("input, select, textarea")) $("expand").click();
});

document.addEventListener("click", event => {
  if (event.detail > 1 && event.target.closest("#controls button, #new, #accept")) {
    event.stopPropagation();
    event.preventDefault();
  }
}, true);
document.addEventListener("visibilitychange", () => {
  if (document.hidden) {
    lastEvent = null;
    render();
  } else refresh();
});

$("elapsed").title = "Время всей команды на сервере демо, включая повторные попытки и чтение после записи";
$("logTable").querySelector(".heading span:last-child").title = "Время одного запроса на шлюзе";

controls();
refresh();
