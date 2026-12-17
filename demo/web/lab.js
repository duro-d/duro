const $ = id => document.getElementById(id);
const workers = ["worker1", "worker2"];
const phases = {
  idle: "Готов к запуску", preparing: "Создание объектов", running: "Идёт нагрузка",
  stopping: "Остановка", done: "Завершено", error: "Ошибка"
};
const active = phase => ["preparing", "running", "stopping"].includes(phase);
let state;
let sending = false;
let offline = false;
let error = "";

for (const name of workers) {
  const panel = $(name);
  panel.append($("workerTemplate").content.cloneNode(true));
  panel.querySelector("h2").textContent = name;
}

function controls() {
  const phase = state?.phase;
  const running = active(phase);
  $("count").disabled = $("hot").disabled = $("seconds").disabled = running || sending;
  $("start").hidden = running;
  $("stop").hidden = !running;
  $("start").disabled = !state || offline || sending || state.policy !== "load";
  $("stop").disabled = sending || !state?.run || phase === "stopping";
  const stopped = phase === "done" && state.elapsed < state.seconds;
  $("phase").textContent = offline ? "Нет связи" : stopped ? "Остановлено" : phases[phase] || "Подключаемся";
  if (!state) return;
  const preparing = phase !== "idle" && !state.source;
  $("timer").textContent = phase === "idle" ? "" :
    preparing ? state.objects.length + " из " + state.count :
    Number(state.elapsed.toFixed(1)) + " / " + state.seconds + " с";
  $("labProgress").max = preparing ? state.count : state.seconds;
  $("labProgress").value = preparing ? state.objects.length : state.elapsed;
  $("labProgress").setAttribute("aria-label", preparing ? "Создано объектов" : "Время нагрузки");
  $("errors").textContent = state.errors;
  $("errors").classList.toggle("error", !!state.errors);
  $("calls").textContent = state.calls;
  const moves = state.moves.filter(move => move.reason === "plan-load");
  $("moveCount").textContent = moves.length;
  const policyError = state.policy !== "load" ? "Нужна политика load." : "";
  const issue = error || (phase !== "preparing" && state.message) || policyError;
  const finalSample = (phase === "done" || phase === "error") &&
    workers.some(name => state.workers[name].sampled_at != null);
  $("message").textContent = [
    issue || (state.source && "Старт на " + state.source),
    finalSample && "Слоты и очередь по последнему замеру"
  ].filter(Boolean).join(" · ");
  $("message").classList.toggle("error", !!(issue && (error || phase !== "stopping")));
  for (const [id, url] of [["grafana", state.grafana], ["grafanaLogs", state.grafana_logs]]) {
    if (/^https?:\/\//.test(url)) $(id).href = url;
  }
}

function updateWorker(name) {
  const panel = $(name);
  const metrics = state.workers[name];
  const owned = state.objects.filter(obj => obj.worker === name);
  panel.querySelector(".load").textContent = "Объектов " + owned.length;
  panel.querySelector(".hotCount").textContent = "Тяжёлых " + owned.filter(obj => obj.hot).length;
  panel.querySelector(".percent").textContent = metrics.busy == null ? "–" : Math.round(metrics.busy * 100) + "%";
  panel.querySelector(".running").textContent = "Занято слотов " + (metrics.running ?? "–") + "/4";
  panel.querySelector(".waiting").textContent = "В очереди " + (metrics.waiting ?? "–");
  panel.querySelector(".slots").classList.toggle("unknown", metrics.running == null);
  panel.querySelectorAll(".slots i").forEach((slot, i) => slot.classList.toggle("filled", i < metrics.running));
}

const tiles = new Map();
let objects = new Map();
let inspected;

function showInfo(tile) {
  const info = $("tileInfo");
  inspected = tile;
  const obj = objects.get(tile?.dataset.objectId);
  info.hidden = !obj?.worker;
  if (info.hidden) return;
  info.textContent = "№ " + obj.label + " · " + obj.worker + " · epoch " + obj.epoch +
    "\n" + (obj.hot ? "Тяжёлый" : "Лёгкий") + " · вызовы " + obj.calls + "\n" + obj.id;
  const rect = tile.getBoundingClientRect();
  const left = rect.left + (rect.width - info.offsetWidth) / 2;
  info.style.left = Math.max(6, Math.min(innerWidth - info.offsetWidth - 6, left)) + "px";
  info.style.top = (rect.top > info.offsetHeight + 10 ?
    rect.top - info.offsetHeight - 8 : rect.bottom + 8) + "px";
}

$("stage").onpointerover = event => {
  if (event.pointerType === "mouse") showInfo(event.target.closest(".tile"));
};
$("stage").onpointerleave = event => {
  if (event.pointerType === "mouse") showInfo(null);
};
document.addEventListener("click", event => showInfo(event.target.closest(".tile")));
document.addEventListener("focusin", event => showInfo(event.target.closest(".tile")));
document.addEventListener("keydown", event => {
  if (event.key === "Escape") showInfo(null);
});
window.addEventListener("scroll", () => showInfo(null), {passive: true});

// Анимируем только смену владельца, которую шлюз подтвердил в этом прогоне.
function board(reset) {
  if (reset) {
    for (const tile of tiles.values()) tile.remove();
    tiles.clear();
    showInfo(null);
  }
  const compact = state.count > 40;
  $("stage").classList.toggle("compact", compact);
  $("stage").classList.toggle("dense", state.count > 250);
  const moves = new Map(state.moves.map(move => [move.id, move]));
  const transitions = [];
  const reduce = matchMedia("(prefers-reduced-motion: reduce)").matches || document.hidden;
  const previous = objects;
  objects = new Map(state.objects.map(obj => [obj.id, obj]));
  for (const obj of state.objects) {
    if (!workers.includes(obj.worker)) {
      tiles.get(obj.id)?.remove();
      continue;
    }
    const old = previous.get(obj.id);
    let tile = tiles.get(obj.id);
    const event = moves.get(obj.id);
    const move = event && event.epoch === obj.epoch && event.target === obj.worker ? event : null;
    const important = obj.hot || !!move;
    if (tile && old?.worker === obj.worker && old.epoch === obj.epoch &&
        old.hot === obj.hot && tile.classList.contains("moved") === !!move) continue;
    if (!tile) {
      tile = document.createElement("span");
      tile.className = "tile";
      tile.dataset.objectId = obj.id;
      tile.textContent = obj.label;
      tiles.set(obj.id, tile);
    }
    const origin = old?.worker;
    const rect = !reduce && origin && move?.source === origin && origin !== obj.worker ?
      tile.getBoundingClientRect() : null;
    tile.classList.toggle("hot", obj.hot);
    tile.classList.toggle("moved", !!move);
    tile.tabIndex = !compact || important ? 0 : -1;
    tile.setAttribute("aria-label", "Объект " + obj.label + ", " + obj.worker + ", epoch " + obj.epoch);
    tile.dataset.epoch = obj.epoch;
    const target = $(obj.worker).querySelector(compact && important ? ".featured" : ".tiles");
    if (target !== tile.parentNode) transitions.push({tile, rect, target});
  }
  for (const {tile, target} of transitions) target.append(tile);
  let delay = 0;
  for (const {tile, rect} of transitions) {
    if (!rect) continue;
    const to = tile.getBoundingClientRect();
    const x = rect.left - to.left;
    const y = rect.top - to.top;
    tile.animate([
      {transform: "translate(" + x + "px," + y + "px)", zIndex: 2},
      {transform: "translate(" + x/2 + "px," + (y/2-34) + "px) scale(1.2)", zIndex: 2},
      {transform: "translate(0,0)", zIndex: 2}
    ], {duration: 1050, easing: "ease-in-out", fill: "backwards", delay});
    delay += 170;
  }
  if (inspected) showInfo(inspected);
  const waiting = state.objects.filter(obj => !obj.worker).length;
  $("unassigned").hidden = !waiting;
  $("unassigned").textContent = "Владелец не подтверждён · " + waiting;
}

let movesKey;
function journal() {
  const key = JSON.stringify([state.phase, state.moves, state.grafana_logs]);
  if (key === movesKey) return;
  movesKey = key;
  if (!state.moves.length) {
    $("moves").textContent = state.phase === "done" ? "Переносов не зафиксировано" : "—";
    return;
  }
  $("moves").replaceChildren(...state.moves.slice().reverse().map(move => {
    const obj = objects.get(move.id);
    const row = document.createElement("div");
    row.className = "move";
    row.dataset.objectId = move.id;
    row.title = move.id + " · " + (move.reason || "");
    for (const [tag, value] of [
      ["span", move.time.toFixed(1) + " с"], ["b", obj?.label || move.id],
      ["span", (move.source || "?") + " → " + (move.target || "?")], ["span", "epoch " + move.epoch]
    ]) {
      const field = document.createElement(tag);
      field.textContent = value;
      row.append(field);
    }
    const status = document.createElement("small");
    const reason = {"plan-load": "Нагрузка", recover: "Восстановление", "plan-manual": "Вручную"}[move.reason];
    status.textContent = (reason || move.reason || "Причина неизвестна") + " · " +
      (move.confirmed ? "✓ Вызов у нового владельца" : "Вызов не подтверждён");
    if (move.confirmed && move.request_id) {
      if (/^https?:\/\//.test(state.grafana_logs)) {
        const url = new URL(state.grafana_logs);
        url.searchParams.set("var-search", move.request_id);
        const link = document.createElement("a");
        link.href = url.href;
        link.target = "_blank";
        link.rel = "noopener noreferrer";
        link.title = "Открыть логи запроса в Grafana";
        link.textContent = move.request_id + " ↗";
        status.append(" · ", link);
      } else {
        status.append(" · ", move.request_id);
      }
    }
    status.classList.toggle("confirmed", move.confirmed);
    row.append(status);
    return row;
  }));
}

function draw() {
  const lines = $("lines");
  lines.replaceChildren();
  $("axisEnd").textContent = (state.phase === "idle" ? $("seconds").value : state.seconds) + " с";
  for (const name of workers) {
    let path = "";
    let start = true;
    for (const sample of state.samples) {
      if (!Number.isFinite(sample[name])) {
        start = true;
        continue;
      }
      const x = 53 + 449 * sample.time / state.seconds;
      const y = 108 - sample[name] * 96;
      path += (start ? "M" : "L") + x + " " + y;
      if (start) path += "l0.01 0";
      start = false;
    }
    const curve = document.createElementNS("http://www.w3.org/2000/svg", "path");
    curve.setAttribute("class", name);
    curve.setAttribute("fill", "none");
    curve.setAttribute("stroke", "currentColor");
    curve.setAttribute("stroke-width", "3");
    curve.setAttribute("stroke-linecap", "round");
    curve.setAttribute("stroke-linejoin", "round");
    curve.setAttribute("d", path);
    lines.append(curve);
  }
}

function render(next) {
  const reset = !state || next.run !== state.run;
  if (!sending && (reset || next.phase !== state.phase)) error = "";
  if (reset || active(next.phase)) {
    const count = String(next.count ?? 500);
    if (![...$("count").options].some(option => option.value === count)) $("count").add(new Option(count));
    $("count").value = count;
    $("hot").value = next.hot;
    $("seconds").value = next.seconds;
  }
  state = next;
  controls();
  for (const name of workers) updateWorker(name);
  board(reset);
  journal();
  draw();
}

let timer;
let query;
async function refresh() {
  clearTimeout(timer);
  if (query) query.abort();
  const controller = new AbortController();
  query = controller;
  try {
    const response = await fetch("/api/lab", {signal: AbortSignal.any([controller.signal, AbortSignal.timeout(6000)])});
    if (!response.ok) throw new Error();
    const data = await response.json();
    if (controller.signal.aborted) return;
    if (offline) error = "";
    offline = false;
    render(data);
  } catch (reason) {
    if (controller.signal.aborted) return;
    offline = true;
    error = state ? "Данные не обновляются." : "Стенд недоступен.";
    $("message").textContent = error;
    controls();
  } finally {
    if (!controller.signal.aborted) timer = setTimeout(refresh, 700);
  }
}

async function action(body) {
  if (sending) return;
  sending = true;
  error = "";
  controls();
  try {
    const response = await fetch("/api/lab", {
      method: "POST",
      signal: AbortSignal.timeout(6000),
      headers: {"Content-Type": "application/json", "X-Duro-Demo": "1"},
      body: JSON.stringify(body)
    });
    const data = await response.json();
    if (!data.ok) error = data.message;
  } catch {
    error = "Не удалось подтвердить команду. Проверьте состояние прогона.";
  } finally {
    await refresh();
    sending = false;
    controls();
  }
}

$("experiment").onsubmit = event => {
  event.preventDefault();
  if (state && !offline && !active(state.phase)) action({
    command: "start", count: Number($("count").value), hot: $("hot").valueAsNumber, seconds: $("seconds").valueAsNumber
  });
};
$("stop").onclick = () => action({command: "stop", run: state.run});
$("seconds").oninput = () => { if (state) draw(); };
refresh();
