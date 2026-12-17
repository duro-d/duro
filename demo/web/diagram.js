// Coordinates are in the plane of the diagram. The grid rises 1 unit per 2 across.
const nodes = {
  router: [357, 258, "Шлюз"],
  worker1: [613, 130, "Worker 1"],
  worker2: [613, 386, "Worker 2"],
  storage: [869, 258, "Хранилище"],
};

const links = {
  client: [225, 324, 269, 302],
  worker1: [445, 214, 525, 174],
  worker2: [445, 302, 525, 342],
  commit1: [701, 174, 783, 215],
  commit2: [701, 342, 783, 301],
  read: [450, 258, 781, 258],
  transfer: [613, 199, 613, 291],
};

const colors = {request: "#c75b10", response: "#157448", error: "#c33e30", transfer: "#27679b"};

const defs = `
  <defs>
    <pattern id="duro-grid" patternUnits="userSpaceOnUse" width="72" height="36" x="33" y="6">
      <path d="M0 0L72 36 M0 36L72 0" fill="none" stroke="#876c53" stroke-width="1"/>
    </pattern>
    <radialGradient id="duro-fade">
      <stop stop-color="white"/><stop offset=".62" stop-color="white" stop-opacity=".85"/>
      <stop offset="1" stop-color="white" stop-opacity="0"/>
    </radialGradient>
    <mask id="duro-mask"><rect x="-45" y="-25" width="1090" height="538" fill="url(#duro-fade)"/></mask>
    <filter id="duro-blur" x="-35%" y="-100%" width="170%" height="300%">
      <feGaussianBlur stdDeviation="9"/>
    </filter>
    <linearGradient id="duro-faces" x2="1" y2="0">
      <stop stop-color="white" stop-opacity=".14"/>
      <stop offset=".47" stop-color="white" stop-opacity=".01"/>
      <stop offset=".53" stop-color="#633a20" stop-opacity=".08"/>
      <stop offset=".96" stop-color="#633a20" stop-opacity=".04"/>
      <stop offset="1" stop-color="white" stop-opacity=".18"/>
    </linearGradient>
    <linearGradient id="duro-bevel" x2=".18" y2="1">
      <stop stop-color="white" stop-opacity=".85"/>
      <stop offset="1" stop-color="white" stop-opacity=".32"/>
    </linearGradient>
    <linearGradient id="duro-metal" x2="1" y2="0">
      <stop stop-color="#b59bd0"/><stop offset=".18" stop-color="#d9c8ee"/>
      <stop offset=".6" stop-color="#c5addf"/><stop offset=".94" stop-color="#ac92cc"/>
      <stop offset="1" stop-color="#cdb6e4"/>
    </linearGradient>
    ${Object.entries(colors).map(([name, color]) => `
      <marker id="duro-${name}" markerUnits="userSpaceOnUse" markerWidth="14" markerHeight="14"
              refX="12" refY="7" orient="auto">
        <path d="M0 0L14 7 0 14 2 7Z" fill="${color}" stroke="none"/>
      </marker>`).join("")}
  </defs>`;

const styles = `
  <style>
    .duro-map { display:block; width:100%; height:auto; user-select:none }
    .duro-map text { font-family:inherit; font-size:19px; font-weight:700; fill:#211e1a;
                     stroke:none; text-anchor:middle }
    .duro-map .caption { font-size:16px }
    .duro-map .wire { fill:none; stroke-width:3; opacity:.48 }
    .duro-map .direct { stroke-dasharray:6 7 }
    .duro-map .request { stroke:${colors.request}; marker-end:url(#duro-request) }
    .duro-map .response { stroke:${colors.response}; marker-end:url(#duro-response) }
    .duro-map .route .wire { opacity:.96; stroke-width:4 }
    .duro-map .failed.route .response, .duro-map .legend.failed .response {
      stroke:${colors.error}; marker-end:url(#duro-error)
    }
    .duro-map .wire.active { stroke-width:6; opacity:1 }
    .duro-map .transfer { fill:none; stroke-width:4; stroke:${colors.transfer};
                          marker-end:url(#duro-transfer); stroke-dasharray:5 6 }
    .duro-map[data-direction="transfer"] .direct { opacity:.08 }
    .duro-map .legend text { font-size:17px }
    .duro-map .count text { font-size:15px }
    .duro-map .service { cursor:pointer; outline:none; --led:#8ad191 }
    .duro-map .case { transition:transform .18s ease,filter .25s ease }
    .duro-map .service:focus-visible .case { transform:translateY(-5px) }
    @media (hover:hover) and (pointer:fine) {
      .duro-map .service:hover .case { transform:translateY(-5px) }
    }
    .duro-map .service:is(:focus-visible,[aria-pressed=true]) .outline { stroke-width:4.5; stroke:#17477b }
    .duro-map [aria-pressed=true] text.name { fill:#153864; text-decoration:underline }
    .duro-map .offline .body { filter:grayscale(.95); opacity:.74 }
    .duro-map .offline { --led:#f16a56 }
    .duro-map .unknown { --led:#ffcf74 }
    .duro-map .light { fill:var(--led) }
    .duro-map .notice text { font-size:15px }
    .duro-map .notice { transition:opacity .2s ease }
    .duro-map .notice .paper { fill:#dceec9 }
    .duro-map .value .paper { fill:#ece0fa }
    .duro-map .offline .paper { fill:#ffd2c6 }
    .duro-map .unknown .paper { fill:#f9e4b7 }
    .duro-map .reply .sheet { fill:#fffbf3 }
    .duro-map .reply .symbol { fill:#b4d99e }
    .duro-map .reply[data-phase="request"] .symbol { fill:#f9bb80 }
    .duro-map .reply.failed .sheet { fill:#fff0eb }
    .duro-map .reply.failed .symbol { fill:#f7a58d }
    .duro-map .reply .result { font-size:17px }
    @media (prefers-reduced-motion: reduce) {
      .duro-map .case, .duro-map .notice { transition:none }
      .duro-map .service:is(:hover,:focus-visible) .case { transform:none }
    }
  </style>`;

function clients() {
  const shirts = ["#a6c8ee", "#f7cd73", "#aece91", "#f6b984", "#c5acde"];
  const crowd = [];
  for (let row = 0; row < 3; row++) {
    for (let col = 0; col < 4; col++) {
      const x = (col - row - .5) * 31;
      const y = (col + row - 2.5) * 15.5;
      crowd.push(`<g transform="translate(${x} ${y})" stroke-width="2.1">
        <ellipse rx="12" ry="5" cy="3" cx="2" fill="#593b2429" stroke="none"/>
        <path d="M-9 -3V-19a9 9 0 0 1 18 0V-3C9 3 -9 3 -9 -3Z" fill="${shirts[(row * 2 + col) % 5]}"/>
        <path d="M-6 -17V-6" stroke="white" opacity=".4"/>
        <circle cy="-33" r="7.5" fill="#fffbef"/>
      </g>`);
    }
  }
  return `<g transform="translate(137 368)">
    <path d="M-126 0L-16 -55 126 16 16 71Z" fill="#734b2f" opacity=".23" filter="url(#duro-blur)" stroke="none"/>
    <path d="M-126 -13V-5Q-126 0 -119 4L5 66Q16 72 27 66L119 20Q126 16 126 11V3"
          fill="#d5c7b5" stroke-width="2"/>
    <path d="M-119 -19L-28 -65Q-16 -71 -4 -65L119 -3Q133 4 119 11L28 57Q16 63 4 57L-119 -5Q-133 -12 -119 -19Z"
          fill="#f3eade" stroke-width="2"/>
    <path d="M-120 -11L6 52Q16 57 26 52L119 6" fill="none" stroke="#fff9ed" stroke-width="3"/>
    ${crowd.join("")}
    <g transform="translate(0 94)" stroke-width="2">
      <rect x="-62" y="-13" width="124" height="30" rx="15" fill="#27231f"/>
      <rect x="-62" y="-15" width="124" height="30" rx="15" fill="#fffbf3"/>
      <circle cx="-37" cy="-4" r="3.2" fill="none"/>
      <path d="M-43 6Q-43 1 -37 1T-31 6M-31 -7a3 3 0 0 1 0 6M-29 1Q-25 2 -25 6" fill="none"/>
      <text class="caption" x="14" y="5">Клиенты</text>
    </g>
  </g>`;
}

const gatewayIcon = `
  <g transform="translate(0 -45)" fill="none" stroke-width="3.6">
    <path d="M-13 0H16M-6 0C5 0 0 -13 11 -13H14M-6 0C5 0 0 13 11 13H14"/>
    <path d="M11 -17L15 -13 11 -9M13 -4L17 0 13 4M11 9L15 13 11 17"/>
    <circle cx="-13" r="4" fill="#27231f"/>
  </g>`;

const serverIcon = [-61, -44].map(y => `
  <g transform="translate(-17 ${y})" stroke-width="2.8">
    <rect width="34" height="13" rx="3.5" fill="#eaf3ff"/>
    <circle cx="7" cy="6.5" r="2" stroke="none" fill="#292622"/>
    <path d="M17 6.5H27"/>
  </g>`).join("");

function cube(router) {
  const shape = "M-81 -34Q-81 -45 -71 -50L-12 -80Q0 -86 12 -80L71 -50Q81 -45 81 -34V13Q81 25 70 30L12 59Q0 65 -12 59L-70 30Q-81 25 -81 13Z";
  const lid = "M-79 -39Q-79 -44 -69 -49L-12 -78Q0 -84 12 -78L69 -49Q87 -40 69 -31L12 -3Q0 3 -12 -3L-69 -31Q-79 -36 -79 -39Z";
  return `
    <path d="${shape}" fill="${router ? "#f7b578" : "#a8c9f0"}" stroke="none"/>
    <path d="${shape}" fill="url(#duro-faces)" stroke="none"/>
    <path d="${lid}" fill="url(#duro-bevel)" stroke="none"/>
    <path d="M-76 -39Q-76 -36 -68 -32L-11 -4Q0 1 11 -4L68 -32Q76 -36 76 -39" fill="none" stroke="#fffcf4" opacity=".58"/>
    <path class="outline" d="${shape}" fill="none"/>
    ${router ? gatewayIcon : serverIcon}`;
}

function database() {
  return `${[[13, 24], [-31, 44], [-53, 22]].map(([y, height]) => `
    <g transform="translate(0 ${y})">
      <path class="outline" d="M-74 0A74 24 0 0 1 74 0V${height}A74 24 0 0 1 -74 ${height}Z" fill="url(#duro-metal)"/>
      <path d="M-69 11v${height - 7}M-64 15v${height - 8}" fill="none" stroke="#fff" opacity=".26"/>
    </g>`).join("")}
    <ellipse class="outline" cy="-53" rx="74" ry="24" fill="#e7d8f6"/>
    <ellipse cy="-53" rx="68" ry="19" stroke="#fffcf5" opacity=".55" fill="none"/>
    <g transform="translate(0 -60)" stroke-width="2.5">
      <path d="M-14 0V15C-14 22 14 22 14 15V0" fill="#eee7f6"/>
      <path d="M-14 7C-14 14 14 14 14 7" fill="none"/>
      <ellipse rx="14" ry="5.5" fill="#f5efff"/>
    </g>`;
}

function service([id, [x, y, label]]) {
  const storage = id === "storage";
  const bottom = id === "worker2";
  return `<g class="service unknown" data-service="${id}" tabindex="0" role="button"
             transform="translate(${x} ${y})" aria-label="${label}">
    <title></title>
    <ellipse rx="79" ry="26" cy="44" cx="4" fill="#5f4028" opacity=".26" filter="url(#duro-blur)" stroke="none"/>
    <g class="case">
      <g class="body">
        ${storage ? database() : cube(id === "router")}
      </g>
      <text class="name" y="${storage ? 16 : 20}">${label}</text>
      ${id.startsWith("worker") ? `<g class="count" visibility="hidden" transform="translate(46 -42)">
        <circle r="13" fill="#fffbf3" stroke-width="2"/><text y="5"></text></g>` : ""}
      <g transform="translate(0 ${storage ? 49 : 36})">
        <rect x="-16" y="-5" width="32" height="10" rx="5" fill="#312e2b" stroke="none"/>
        <circle class="light" cx="-10" r="3.1" stroke="none"/>
        <path d="M-2 0H9" stroke="#f8f3eb" opacity=".6" stroke-width="1.8"/>
      </g>
    </g>
    <g class="notice" opacity="0" transform="translate(0 ${bottom ? 82 : -108})">
      <rect y="-13" height="30" rx="15" fill="#27231f" stroke="none"/>
      <rect class="paper" y="-15" height="30" rx="15" stroke-width="2"/>
      <text y="5"></text>
    </g>
  </g>`;
}

function wire([key, [x1, y1, x2, y2]]) {
  if (key === "transfer") return '<path class="transfer" data-link="transfer" visibility="hidden"/>';
  // Parallel paths keep the two arrowheads distinct, even on the short client link.
  const scale = 8 / Math.hypot(x2 - x1, y2 - y1);
  const dx = (y2 - y1) * scale, dy = (x1 - x2) * scale;
  const css = key === "read" ? "wire direct" : "wire";
  return `<g data-link="${key}">
    <path class="${css} request" d="M${x1+dx} ${y1+dy}L${x2+dx} ${y2+dy}"/>
    <path class="${css} response" d="M${x2-dx} ${y2-dy}L${x1-dx} ${y1-dy}"/>
  </g>`;
}

const legend = `
  <g class="legend" transform="translate(12 10)" stroke-width="4">
    <path class="request" d="M4 26H47"/><text x="91" y="32">Запрос</text>
    <path class="response" d="M188 26H145"/><text class="answer" x="232" y="32">Ответ</text>
    <g class="total" visibility="hidden">
      <text x="340" y="32">Объектов</text>
      <circle cx="406" cy="26" r="13" fill="#fffbf3" stroke-width="2"/>
      <text class="amount" x="406" y="32"></text>
    </g>
  </g>`;

const replyBubble = `
  <g transform="translate(154 148)" stroke-width="2.3">
    <g class="reply" visibility="hidden">
      <path class="shade" fill="#27231f" transform="translate(1 3)"/>
      <path class="sheet"/>
      <text class="operation" y="-8"></text>
      <g class="symbol">
        <circle r="11"/>
        <path fill="none"/>
      </g>
      <text class="result" x="17" y="21"></text>
    </g>
  </g>`;

function appear(element) {
  if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;
  element.animate([
    { transform:"translateY(7px)", opacity:0 },
    { transform:"translateY(-2px)", opacity:1, offset:.7 },
    { transform:"translateY(0)", opacity:1 },
  ], { duration:280, easing:"ease-out" });
}

function estimate(result) {
  return result.steps ? "π ≈ " + result.estimate.toFixed(6) : "Шагов · 0";
}

function showReply(bubble, event, phase = "idle") {
  const { operation, code, count, duration_ms, source, target } = event || {};
  const transfer = operation === "transfer";
  const post = ["invoke", "create", "read", "describe", "registerType"].includes(operation);
  if (!code || (!post && !transfer)) {
    bubble.setAttribute("visibility", "hidden");
    return;
  }
  const ok = code === "OK";
  let title = transfer ? "Смена владельца" : "POST /v1/" + operation;
  if (operation === "invoke" && event.request_id?.startsWith("owner-")) title = "Проверка владельца";
  let result = code;
  const value = event.result?.remaining ?? event.result?.price;
  if (count > 1) result += " ×" + count;
  else if (ok && transfer && source && target) result = source + " → " + target;
  else if (ok && Number.isFinite(event.result?.estimate)) result = estimate(event.result);
  else if (ok && Number.isFinite(value)) {
    const label = event.replay ? "Квитанция" : event.result.remaining != null ? "Остаток" : "Цена";
    result = label + " · " + value;
  }
  else if (ok && Number.isFinite(duration_ms)) result += " · " + Number(duration_ms.toFixed(2)) + " мс";

  let symbol = ok ? "M-5 0L-1 4 5 -4" : "M-4 -4L4 4M-4 4L4 -4";
  if (phase === "request") {
    result = title;
    title = "Запрос";
    symbol = "M-5 0H5M1 -4L5 0 1 4";
  } else if (phase === "response") {
    title = "Ответ";
    symbol = "M5 0H-5M-1 -4L-5 0 -1 4";
  }
  const resultWidth = Math.min(218, result.length * 10.2);
  const width = Math.max(100, title.length * 5.7 + 20, resultWidth / 2 + 34);
  const shape = `M${18-width} -42H${width-18}q18 0 18 18V24q0 18 -18 18H-11
    Q-20 58 -45 64Q-35 52 -37 42H${18-width}q-18 0 -18 -18V-24q0 -18 18 -18Z`;
  bubble.querySelector(".shade").setAttribute("d", shape);
  bubble.querySelector(".sheet").setAttribute("d", shape);
  bubble.querySelector(".operation").textContent = title;
  const output = bubble.querySelector(".result");
  output.textContent = result;
  output.setAttribute("textLength", resultWidth);
  output.setAttribute("lengthAdjust", "spacingAndGlyphs");
  bubble.querySelector(".symbol").setAttribute("transform", `translate(${-resultWidth / 2} 15)`);
  bubble.querySelector(".symbol path").setAttribute("d", symbol);
  bubble.dataset.phase = phase;
  bubble.classList.toggle("failed", !ok && phase !== "request");
  if (bubble.getAttribute("visibility") === "hidden") appear(bubble);
  bubble.setAttribute("visibility", "visible");
}

function refreshService(node, services, object, selected, kind, items) {
  const id = node.dataset.service;
  const state = services[id] || "unknown";
  const up = state === "healthy" || state === "running";
  const stopped = ["exited", "dead", "stopped"].includes(state);
  const down = stopped || state === "unhealthy" || state === "paused";
  const owner = object?.owner === id;
  const value = kind === "compute" ? object?.kv?.estimate :
    kind === "auction" ? object?.kv?.auction?.price : object?.kv?.remaining;
  const reading = id === "storage" && up && Number.isFinite(value);
  const label = nodes[id][2];
  const health = up ? "работает" : down ? "нет связи" : "статус неизвестен";
  let notice = "";
  if (down) notice = "Нет связи";
  if (stopped) notice = id === "storage" ? "Остановлено" : "Остановлен";
  if (state === "starting" || state === "restarting") notice = "Запуск";
  if (reading) notice = kind === "compute" ? estimate(object.kv) :
    (kind === "auction" ? "Цена · " : "Остаток · ") + value;
  if (owner && up) notice = "Владелец · epoch " + object.epoch;
  if (owner && !up) notice = (notice || "Нет данных") + " · epoch " + object.epoch;
  node.setAttribute("aria-pressed", selected === id);
  const count = node.querySelector(".count");
  const quantity = count && up ? items.filter(item => item.owner === id).length : 0;
  if (node.dataset.state === state && node.dataset.notice === notice && +node.dataset.quantity === quantity) return;
  node.dataset.quantity = quantity;
  if (count) {
    count.setAttribute("visibility", up && items.length ? "visible" : "hidden");
    count.querySelector("text").textContent = quantity > 99 ? "99+" : quantity;
    count.querySelector("circle").setAttribute("r", quantity > 99 ? 17 : 13);
  }
  node.dataset.state = state;
  node.dataset.notice = notice;
  node.classList.toggle("offline", down);
  node.classList.toggle("unknown", !up && !down);
  node.classList.toggle("value", reading);
  const name = id === "storage" ? label + " PostgreSQL" : label;
  const description = [name, notice || health, count && up ? "Объектов сеанса " + quantity : "",
    id === "storage" ? "Показать read и describe" : "Показать в журнале"].filter(Boolean).join(". ");
  node.setAttribute("aria-label", description);
  node.querySelector("title").textContent = description;
  const badge = node.querySelector(".notice");
  const width = Math.min(254, Math.max(100, notice.length * 9 + 32));
  for (const rect of badge.querySelectorAll("rect")) {
    rect.setAttribute("x", -width / 2);
    rect.setAttribute("width", width);
  }
  badge.setAttribute("opacity", notice ? 1 : 0);
  badge.setAttribute("pointer-events", notice ? "auto" : "none");
  badge.querySelector("text").textContent = notice;
  if (reading) appear(badge.querySelector("text"));
}

// The gateway log identifies the operation and assignment, not individual RPCs.
// The worker–storage edge covers LoadExecution (also used for replays) and any commit.
function route(event, services) {
  const { operation, worker, code } = event;
  const path = ["client"];
  const complete = ["OK", "DOMAIN_REJECTED", "REQUEST_ID_CONFLICT"].includes(code);
  if (operation === "read" || operation === "describe") {
    if (complete || code === "NOT_FOUND") path.push("read");
  } else if (complete && (operation === "create" || operation === "invoke")) {
    if (!worker) path.push("read"); // Completed creation or lookup without an active owner.
    else if (["worker1", "worker2"].includes(worker) && ["healthy", "running"].includes(services[worker])) {
      path.push(worker, worker === "worker1" ? "commit1" : "commit2");
    }
  }
  return path;
}

function reset(svg) {
  for (const animation of svg.getAnimations({subtree:true})) {
    if (animation.effect.target.matches(".packet,.transfer")) animation.cancel();
  }
  for (const link of svg.querySelectorAll(".route")) link.classList.remove("route", "failed");
  for (const line of svg.querySelectorAll(".wire.active")) line.classList.remove("active");
  svg.querySelector(".transfer").setAttribute("visibility", "hidden");
  svg.querySelector(".legend").classList.remove("failed");
  svg.querySelector(".answer").textContent = "Ответ";
  svg.dataset.direction = "idle";
  svg.dataset.segment = "";
}

async function play(svg, event, services, animate) {
  const reduced = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const packet = svg.querySelector(".packet");
  const bubble = svg.querySelector(".reply");
  const failed = event.code !== "OK";
  if (event.operation === "transfer") {
    showReply(bubble, event);
    if (failed || !["worker1", "worker2"].includes(event.target)) return;
    // Ownership changes logically. In recovery the previous worker may already be gone.
    const arrow = svg.querySelector(".transfer");
    const [x, top, , bottom] = links.transfer;
    const goal = event.target === "worker1" ? top : bottom;
    const planned = event.reason?.startsWith("plan-") && event.source !== event.target &&
      ["healthy", "running"].includes(services[event.source]);
    const start = planned ? (goal === top ? bottom : top) : (top + bottom) / 2;
    arrow.setAttribute("d", "M" + x + " " + start + "V" + goal);
    arrow.setAttribute("visibility", "visible");
    svg.dataset.direction = "transfer";
    svg.dataset.segment = "transfer";
    if (animate && !reduced) arrow.animate([{opacity:.25}, {opacity:1}], {duration:280, easing:"ease-out"});
    return;
  }
  const steps = route(event, services);
  const linksUsed = steps.map(key => svg.querySelector('[data-link="' + key + '"]'));
  for (const link of linksUsed) {
    link.classList.add("route");
    link.classList.toggle("failed", failed);
  }
  if (failed) {
    svg.querySelector(".legend").classList.add("failed");
    svg.querySelector(".answer").textContent = "Ошибка";
  }
  if (!animate || reduced) return showReply(bubble, event);
  for (const direction of ["request", "response"]) {
    showReply(bubble, event, direction);
    if (direction === "response") linksUsed.reverse();
    packet.setAttribute("fill", failed && direction === "response" ? colors.error : colors[direction]);
    for (const link of linksUsed) {
      const key = link.dataset.link;
      const line = link.querySelector("." + direction);
      const points = [line.getPointAtLength(0), line.getPointAtLength(line.getTotalLength())];
      const frames = points.map(p => "translate(" + p.x + "px," + p.y + "px)");
      const duration = event.step ? 120 : key === "read" ? 650 : steps.length === 1 ? 450 : 330;
      svg.dataset.segment = key;
      svg.dataset.direction = direction;
      line.classList.add("active");
      const motion = packet.animate([
        {transform:frames[0], opacity:0},
        {opacity:1, offset:.12},
        {opacity:1, offset:.86},
        {transform:frames[1], opacity:0}
      ], {duration, easing:"linear"});
      try {
        await motion.finished;
      } catch {
        return; // A newer event or a different object cancelled this route.
      }
      line.classList.remove("active");
    }
  }
  svg.dataset.direction = "idle";
  svg.dataset.segment = "";
  showReply(bubble, event);
}

export function createDiagram(container, onSelect) {
  container.innerHTML = `
    <svg xmlns="http://www.w3.org/2000/svg" class="duro-map" viewBox="0 0 1000 488"
         stroke="#27231f" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round"
         role="group" aria-label="Сервисы Duro">
      ${defs}${styles}
      <rect width="1000" height="488" mask="url(#duro-mask)" opacity=".21" fill="url(#duro-grid)" stroke="none"/>
      ${legend}
      ${Object.entries(links).map(wire).join("")}
      ${clients()}
      ${replyBubble}
      ${Object.entries(nodes).map(service).join("")}
      <rect class="packet" x="-9" y="-9" width="18" height="18" rx="5" opacity="0" pointer-events="none"/>
    </svg>`;
  const svg = container.querySelector("svg");
  const buttons = svg.querySelectorAll(".service");
  const total = svg.querySelector(".total");
  for (const node of buttons) {
    node.addEventListener("click", () => onSelect(node.dataset.service));
    node.addEventListener("keydown", e => {
      if (e.key !== "Enter" && e.key !== " ") return;
      e.preventDefault();
      if (!e.repeat) onSelect(node.dataset.service);
    });
  }
  const seen = new Map();
  let active, lastKey, shown;
  reset(svg);
  return ({ services = {}, object, event, selected, kind, items = [], busy }) => {
    if (+total.dataset.count !== items.length) {
      total.dataset.count = items.length;
      total.setAttribute("visibility", items.length ? "visible" : "hidden");
      total.querySelector(".amount").textContent = items.length;
      total.querySelector("circle").setAttribute("r", Math.max(13, String(items.length).length * 5 + 3));
    }
    for (const node of buttons) refreshService(node, services, object, selected, kind, items);
    const stopped = ["worker1", "worker2"].some(id => !["running", "healthy"].includes(services[id]) &&
      svg.querySelector('[data-link="' + id + '"].route'));
    if (active !== object?.id || !services.router || stopped || (busy && !event)) {
      reset(svg);
      active = object?.id;
      lastKey = null;
      showReply(svg.querySelector(".reply"), null);
    }
    if (!services.router || !event || (event.object_id && event.object_id !== active)) return;
    const key = JSON.stringify([event.time, event.operation, event.request_id, event.code, event.epoch, event.worker]);
    if (lastKey === key) {
      if (shown.count !== event.count) {
        shown.count = event.count;
        showReply(svg.querySelector(".reply"), shown, svg.dataset.direction);
      }
      return;
    }
    const step = kind === "compute" && event.operation === "invoke" && !event.request_id?.startsWith("owner-");
    // Let the illustrated step return to the client. Faster progress is already visible on storage.
    if (step && shown?.step && event.code === "OK" && ["request", "response"].includes(svg.dataset.direction)) {
      return;
    }
    reset(svg);
    shown = {...event, step};
    play(svg, shown, services, seen.get(active) !== key);
    seen.set(active, key);
    lastKey = key;
  };
}
