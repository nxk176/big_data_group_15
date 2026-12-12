// Data quality lab: lists the scenarios, runs one on the server and draws every row's fate.
const $ = (id) => document.getElementById(id);
const SVG = "http://www.w3.org/2000/svg";
const GROUPS = {
  reference: "Reference",
  row: "Row checks",
  group: "Same vessel, same instant",
  sequence: "Visit rules over a track",
  stream: "Arrival order",
};
const REASONS = {
  invalid_mmsi: "MMSI is not 9 digits",
  missing_event_time: "no timestamp",
  invalid_coordinates: "position outside -180..180 / -90..90",
  invalid_sog: "negative or non-finite speed",
  same_time_position_conflict: "two different positions at the same instant",
};
const FLAGS_WARN = new Set(["insufficient_confirmation", "long_gap_unknown_continuity", "suspicious_sog", "near_boundary"]);

let catalogue = [];
let current = null;
let confirmMinutes = 10;

const el = (tag, attrs = {}, text) => {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
  if (text !== undefined) node.textContent = text;
  return node;
};
const svg = (tag, attrs = {}, text) => {
  const node = document.createElementNS(SVG, tag);
  for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
  if (text !== undefined) node.textContent = text;
  return node;
};
const clock = (iso) => (iso ? iso.slice(11, 16) : "–");
const minutes = (iso, origin) => (Date.parse(iso) - origin) / 60000;

async function getJSON(url) {
  const response = await fetch(url, { headers: { Accept: "application/json" } });
  if (!response.ok) throw new Error(`${url}: ${response.status}`);
  return response.json();
}

function renderList() {
  const box = $("q-groups");
  box.replaceChildren();
  for (const [group, label] of Object.entries(GROUPS)) {
    const items = catalogue.filter((item) => item.group === group);
    if (!items.length) continue;
    box.append(el("h4", {}, label));
    for (const item of items) {
      const button = el("button", { type: "button", "data-id": item.id, "aria-pressed": "false" });
      button.append(el("span", { class: `dot${item.expected_met ? "" : " fail"}`, "aria-hidden": "true" }), el("span", {}, item.title));
      button.addEventListener("click", () => select(item.id));
      box.append(button);
    }
  }
  const passed = catalogue.filter((item) => item.expected_met).length;
  $("q-pass").textContent = `${passed} / ${catalogue.length}`;
}

async function select(id, keepRule = false) {
  if (!keepRule) {
    confirmMinutes = 10;
    $("q-confirm").value = "10";
    $("q-confirm-out").textContent = "10 min";
  }
  current = await getJSON(`/api/scenarios/${encodeURIComponent(id)}?confirm_minutes=${confirmMinutes}`);
  for (const button of document.querySelectorAll(".q-list button")) {
    button.setAttribute("aria-pressed", String(button.dataset.id === id));
  }
  history.replaceState(null, "", `#${id}`);
  render();
}

function render() {
  const c = current;
  $("q-group").textContent = GROUPS[c.group];
  $("q-title").textContent = c.title;
  $("q-problem").textContent = c.problem;
  const badge = $("q-expected");
  if (c.expected_met === null) {
    badge.className = "q-badge off";
    badge.textContent = "RULE CHANGED";
  } else {
    badge.className = `q-badge ${c.expected_met ? "ok" : "fail"}`;
    badge.textContent = c.expected_met ? "✓ EXPECTED" : "✗ UNEXPECTED";
  }
  $("q-options").replaceChildren(...c.options.map((text) => el("li", {}, text)));
  if (c.expected_met === null) {
    const outcome = c.visits.length ? c.visits.map((v) => v.status).join(", ") : "no visit";
    $("q-decision").textContent = `Rule changed to ${confirmMinutes} min: this case now gives ${outcome}. `
      + `With the default 10-minute rule: ${c.decision}`;
  } else {
    $("q-decision").textContent = c.decision;
  }
  $("q-why").textContent = c.why;
  renderEquation();
  renderRows();
  renderMap();
  renderVisits();
}

function renderEquation() {
  const a = current.accounting;
  const parts = [
    [a.canonical, "kept"], [a.invalid + a.conflict_rows, "rejected"], [a.duplicate_rows, "duplicate"], [a.outside_region, "outside region"],
  ];
  const eq = $("q-equation");
  eq.replaceChildren(el("b", {}, `${a.source_rows} rows`), document.createTextNode(" = "));
  parts.forEach(([value, label], index) => {
    if (index) eq.append(document.createTextNode(" + "));
    eq.append(el("b", {}, String(value)), document.createTextNode(` ${label}`));
  });
  eq.append(document.createTextNode(a.accounted_rows === a.source_rows ? "   ✓ nothing lost" : "   ✗ does not balance"));
}

function fateCell(row) {
  const cell = el("td");
  cell.append(el("span", { class: `fate ${row.fate}` }, row.fate.replace("_", " ")));
  return cell;
}

function renderRows() {
  const body = $("q-rowbody");
  body.replaceChildren();
  for (const row of current.rows) {
    const tr = el("tr", { "data-row": row.row });
    const why = el("td");
    if (row.reason) why.append(document.createTextNode(REASONS[row.reason] || row.reason));
    else if (row.port) why.append(document.createTextNode(`inside port ${row.port} `));
    else if (row.fate === "kept") why.append(document.createTextNode("outside the port "));
    for (const flag of row.flags || []) why.append(el("span", { class: `flag${FLAGS_WARN.has(flag) ? " warn" : ""}` }, flag));
    if (row.implied_knots) why.append(el("span", { class: `flag${row.implied_knots > 50 ? " warn" : ""}` }, `${row.implied_knots} kn from previous`));
    tr.append(
      el("td", { class: "mono" }, String(row.row)),
      el("td", { class: "mono" }, row.mmsi),
      el("td", { class: "mono" }, row.time ? row.time.replace("T", " ").replace("Z", "") : "missing"),
      el("td", { class: "mono" }, `${row.longitude.toFixed(4)}, ${row.latitude.toFixed(4)}`),
      el("td", { class: "mono" }, row.sog === null ? "–" : `${row.sog} kn`),
      fateCell(row),
      why,
    );
    tr.addEventListener("mouseenter", () => highlight(row.row, true));
    tr.addEventListener("mouseleave", () => highlight(row.row, false));
    body.append(tr);
  }
}

function highlight(index, on) {
  document.querySelectorAll(`[data-row="${index}"]`).forEach((node) => node.classList.toggle("hot", on));
}

function renderMap() {
  const map = $("q-map");
  map.replaceChildren();
  const [x0, y0, x1, y1] = current.port.bounds;
  const near = current.rows.filter((r) => Math.abs(r.longitude) < 1 && Math.abs(r.latitude) < 1);
  const far = current.rows.filter((r) => !near.includes(r));
  const xs = [x0, x1, ...near.map((r) => r.longitude)];
  const ys = [y0, y1, ...near.map((r) => r.latitude)];
  let [minX, maxX, minY, maxY] = [Math.min(...xs), Math.max(...xs), Math.min(...ys), Math.max(...ys)];
  const padX = (maxX - minX) * 0.15 || 0.01;
  const padY = (maxY - minY) * 0.25 || 0.01;
  minX -= padX; maxX += padX; minY -= padY; maxY += padY;
  const W = 400, H = 260;
  const scale = Math.min(W / (maxX - minX), H / (maxY - minY));
  const ox = (W - (maxX - minX) * scale) / 2, oy = (H - (maxY - minY) * scale) / 2;
  const px = (lon) => ox + (lon - minX) * scale;
  const py = (lat) => H - oy - (lat - minY) * scale;
  const metres = (0.0009 * scale);
  map.append(svg("rect", { class: "edge", x: px(x0) - metres, y: py(y1) - metres, width: (x1 - x0) * scale + 2 * metres, height: (y1 - y0) * scale + 2 * metres }));
  map.append(svg("rect", { class: "port", x: px(x0), y: py(y1), width: (x1 - x0) * scale, height: (y1 - y0) * scale }));
  map.append(svg("text", { class: "portlabel", x: px(x0) + 4, y: py(y1) + 14 }, `port ${current.port.id}`));
  const kept = near.filter((r) => r.fate === "kept" && r.time).sort((a, b) => a.time.localeCompare(b.time));
  if (kept.length > 1) {
    map.append(svg("polyline", { class: "path", points: kept.map((r) => `${px(r.longitude)},${py(r.latitude)}`).join(" ") }));
  }
  const seen = new Map();
  for (const row of near) {
    const key = `${row.longitude},${row.latitude}`;
    const stack = seen.get(key) || 0;
    seen.set(key, stack + 1);
    const cx = px(row.longitude) + stack * 7, cy = py(row.latitude) - stack * 7;
    const dot = svg("circle", { class: `pt ${row.fate}`, cx, cy, r: 6, "data-row": row.row });
    dot.append(svg("title", {}, `row ${row.row}: ${row.fate}${row.reason ? ` (${row.reason})` : ""}`));
    dot.addEventListener("mouseenter", () => highlight(row.row, true));
    dot.addEventListener("mouseleave", () => highlight(row.row, false));
    map.append(dot, svg("text", { x: cx + 8, y: cy - 6 }, String(row.row)));
  }
  $("q-offmap").textContent = far.length
    ? `Not drawn (far outside this view): ${far.map((r) => `row ${r.row} at ${r.longitude}, ${r.latitude}`).join("; ")}`
    : "Dashed line: 100 m boundary band where positions are flagged near_boundary.";
}

function renderVisits() {
  const box = $("q-visits");
  box.replaceChildren();
  const r = current.rules;
  $("q-rulenote").textContent = `Rules: confirmed after ${r.confirm_minutes} min inside · exit after ${r.exit_minutes} min outside · a gap over ${r.max_gap_minutes} min breaks continuity.`
    + (current.expected_met === null ? " The expected outcome is defined for the 10-minute rule." : "");
  if (!current.visits.length) {
    box.append(el("p", { class: "q-none" }, "No visit: nothing valid stayed in the port."));
    return;
  }
  const times = current.rows.filter((row) => row.time).map((row) => Date.parse(row.time));
  const origin = Math.min(...times);
  const span = Math.max(10, (Math.max(...times) - origin) / 60000);
  const pct = (iso) => `${Math.max(0, Math.min(100, (minutes(iso, origin) / span) * 100))}%`;
  for (const visit of current.visits) {
    const row = el("div", { class: "q-visit" });
    row.append(el("span", { class: `q-status ${visit.status}` }, visit.status));
    const track = el("div", { class: "q-track", role: "img",
      "aria-label": `inside ${clock(visit.first_inside)} to ${clock(visit.last_inside)}` });
    const left = pct(visit.first_inside);
    const width = `calc(${pct(visit.last_inside)} - ${left} + 4px)`;
    const inside = el("div", { class: "in" });
    inside.style.left = left;
    inside.style.width = width;
    track.append(inside);
    const band = (from, to) => {
      if (!from || !to) return;
      const node = el("div", { class: "unc" });
      node.style.left = pct(from);
      node.style.width = `calc(${pct(to)} - ${pct(from)})`;
      track.append(node);
    };
    band(visit.possible_entry_after, visit.possible_entry_by);
    band(visit.possible_exit_after, visit.possible_exit_by);
    for (let m = 0; m <= span; m += span > 60 ? 15 : 10) {
      const tick = el("span", { class: "tick" }, `+${m}′`);
      tick.style.left = `${(m / span) * 100}%`;
      track.append(tick);
    }
    row.append(track);
    const meta = el("div", { class: "q-vmeta" });
    meta.append(document.createTextNode(
      `inside ${clock(visit.first_inside)}–${clock(visit.last_inside)} · ${visit.observation_count} obs · entry `
      + (visit.left_censored ? "unknown (already inside)" : `${clock(visit.possible_entry_after)}–${clock(visit.possible_entry_by)}`)
      + " · exit " + (visit.right_censored ? "unknown" : `${clock(visit.possible_exit_after)}–${clock(visit.possible_exit_by)}`) + " "));
    for (const flag of visit.quality_flags) meta.append(el("span", { class: `flag${FLAGS_WARN.has(flag) ? " warn" : ""}` }, flag));
    row.append(meta);
    box.append(row);
  }
}

function move(step) {
  if (!current) return;
  const index = catalogue.findIndex((item) => item.id === current.id);
  const next = catalogue[(index + step + catalogue.length) % catalogue.length];
  select(next.id);
  document.querySelector(`.q-list button[data-id="${next.id}"]`)?.focus();
}

async function start() {
  const data = await getJSON("/api/scenarios");
  const order = Object.keys(GROUPS);
  catalogue = data.scenarios.sort((a, b) => order.indexOf(a.group) - order.indexOf(b.group));
  renderList();
  const wanted = location.hash.slice(1);
  await select(catalogue.some((item) => item.id === wanted) ? wanted : catalogue[0].id);
  $("q-confirm").addEventListener("input", (event) => {
    $("q-confirm-out").textContent = `${event.target.value} min`;
  });
  $("q-confirm").addEventListener("change", (event) => {
    confirmMinutes = Number(event.target.value);
    select(current.id, true);
  });
  document.addEventListener("keydown", (event) => {
    if (event.target instanceof HTMLInputElement) return;
    if (event.key === "ArrowDown") { event.preventDefault(); move(1); }
    if (event.key === "ArrowUp") { event.preventDefault(); move(-1); }
  });
}

start().catch((error) => {
  $("q-title").textContent = "Could not load the scenarios";
  $("q-problem").textContent = String(error);
});
