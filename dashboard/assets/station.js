import { mountChart } from "./chart.js";
import { mountPipeline, mountPortQuery, mountRule } from "./pipeline.js";

const number = new Intl.NumberFormat("en-US");
const replaySpeed = 180;
const clock = (millis) => new Date(millis).toISOString().slice(11, 19);

function mountReplay(section, chart, samples) {
  const seek = section.querySelector("#hs-seek");
  const play = section.querySelector(".hs-play");
  const action = play.querySelector(".hs-action");
  const glyph = play.querySelector(".hs-glyph");
  const time = section.querySelector(".hs-clock output");
  const rows = Array.from(section.querySelectorAll("[data-event]"));
  const timestamps = samples.map((sample) => Date.parse(sample.time));
  const start = timestamps[0];
  const offsets = timestamps.map((timestamp) => (timestamp - start) / 1000);
  const duration = offsets.at(-1);
  let elapsed = 0,
    current = -1,
    frame = 0,
    origin = 0;
  let playing = false;

  function controls() {
    glyph.textContent = playing ? "Ⅱ" : "▶";
    action.textContent = playing ? "Pause" : elapsed > 0 && elapsed < duration ? "Resume" : "Replay";
  }

  function show(seconds, animate) {
    elapsed = Math.min(duration, Math.max(0, seconds));
    // The time between reports advances the clock only. The marker stays at the last observed position.
    const index = offsets.findLastIndex((offset) => offset <= elapsed);
    const label = clock(start + Math.floor(elapsed) * 1000);
    time.value = label;
    seek.value = String(Math.floor(elapsed));
    seek.setAttribute("aria-valuetext", label + " UTC");
    seek.style.setProperty("--progress", (duration ? (elapsed / duration) * 100 : 100) + "%");
    if (current === index) return;
    current = index;
    const area = chart.select(index, animate);
    section.querySelector(".hs-sub").textContent = area ? "Port of Los Angeles · " + area : "Port of Los Angeles";
    rows.forEach((row, i) => {
      row.dataset.seen = String(i <= index);
      row.setAttribute("aria-current", i === index ? "step" : "false");
      row.querySelector("small").textContent =
        i === 0 ? "First report" : i <= index ? "Report " + (i + 1) : "Queued";
    });
    const complete = index === samples.length - 1;
    section.querySelector(".hs-value").textContent = complete
      ? number.format(duration / 60)
      : String(index + 1);
    section.querySelector(".hs-unit").textContent = complete ? "min" : "/ " + samples.length;
    section.querySelector(".hs-result-label").textContent = complete
      ? "between reports"
      : "reports shown";
    section.querySelector(".hs-bounds").hidden = !complete;
  }

  function pause() {
    playing = false;
    cancelAnimationFrame(frame);
    controls();
  }
  function advance(now) {
    if (!playing) return;
    show(((now - origin) * replaySpeed) / 1000, true);
    if (elapsed >= duration) pause();
    else frame = requestAnimationFrame(advance);
  }
  play.addEventListener("click", () => {
    if (playing) {
      pause();
      return;
    }
    if (elapsed >= duration) show(0, false);
    if (elapsed === 0) chart.pulse();
    origin = performance.now() - (elapsed * 1000) / replaySpeed;
    playing = true;
    controls();
    frame = requestAnimationFrame(advance);
  });
  seek.addEventListener("input", () => {
    pause();
    show(Number(seek.value), true);
    controls();
  });
  rows.forEach((row, index) =>
    row.addEventListener("click", () => {
      pause();
      show(offsets[index], false);
      chart.pulse();
      controls();
    })
  );
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) pause();
  });
  show(0, false);
  controls();
  return { pause };
}

function mountAtlas(section, atlas) {
  const { ports } = atlas;
  const board = section.querySelector(".hs-board");
  const picker = section.querySelector("#hs-select");
  const note = section.querySelector(".hs-boardnote");
  const hint = note.textContent;
  if (!ports.length) {
    section.querySelector(".hs-lookup").hidden = true;
    section.querySelector(".hs-scale").hidden = true;
    note.textContent = "The published run contains no visits.";
    return;
  }

  const columns = Math.min(17, ports.length);
  board.style.setProperty("--columns", String(columns));
  board.dataset.small = String(columns < 17);
  const total = (port) => port.reconciled + port.candidate;
  const title = (port) => port.name + " · " + number.format(total(port)) + (total(port) === 1 ? " visit" : " visits");
  let selected = -1;
  const tiles = ports.map((port) => {
    const tile = document.createElement("button");
    tile.type = "button";
    tile.className = "hs-cell";
    tile.dataset.port = port.id;
    tile.dataset.bin = String([10, 50, 200].filter((threshold) => total(port) >= threshold).length);
    tile.tabIndex = -1;
    tile.setAttribute("aria-label", title(port));
    tile.setAttribute("aria-pressed", "false");
    board.append(tile);
    return tile;
  });
  const byId = new Map(ports.map((port, index) => [port.id, index]));
  const ordered = [...ports].sort((a, b) => a.name.localeCompare(b.name, "en", { numeric: true }));
  for (const port of ordered) picker.add(new Option(port.name, port.id));

  function choose(index) {
    if (selected !== -1) {
      tiles[selected].tabIndex = -1;
      tiles[selected].setAttribute("aria-pressed", "false");
    }
    selected = index;
    const port = ports[index];
    tiles[index].tabIndex = 0;
    tiles[index].setAttribute("aria-pressed", "true");
    picker.value = port.id;
    section.querySelector(".hs-code").textContent = "Port ID " + port.id;
    section.querySelector(".hs-name").textContent = port.name;
    section.querySelector(".hs-porttotal").textContent = number.format(total(port));
    section.querySelector(".hs-rec").textContent = number.format(port.reconciled);
    section.querySelector(".hs-cand").textContent = number.format(port.candidate);
    const results = section.querySelector(".hs-port-results");
    if (atlas.source === "published") {
      results.href = "/results?" + new URLSearchParams({ port: port.id });
      results.hidden = false;
    }
    note.textContent = hint;
  }
  picker.addEventListener("change", () => choose(byId.get(picker.value)));
  board.addEventListener("click", (event) => {
    const tile = event.target.closest(".hs-cell");
    if (tile) choose(byId.get(tile.dataset.port));
  });
  board.addEventListener("pointerover", (event) => {
    const index = byId.get(event.target.dataset.port);
    note.textContent = index === undefined ? hint : title(ports[index]);
  });
  board.addEventListener("pointerleave", () => {
    note.textContent = hint;
  });
  board.addEventListener("keydown", (event) => {
    const moves = {
      ArrowRight: selected + 1,
      ArrowLeft: selected - 1,
      ArrowDown: selected + columns,
      ArrowUp: selected - columns,
      Home: 0,
      End: ports.length - 1
    };
    if (!Object.hasOwn(moves, event.key)) return;
    event.preventDefault();
    choose(Math.min(ports.length - 1, Math.max(0, moves[event.key])));
    tiles[selected].focus();
  });
  choose(byId.get("4120") ?? 0);
}

const data = JSON.parse(document.querySelector("#station-data").textContent);
const panels = {
  pipeline: document.querySelector("#hs-pipeline"),
  map: document.querySelector("#hs-replay"),
  ports: document.querySelector("#hs-ports")
};
const routes = new Map([
  ["#pipeline", "map"], ["#map", "map"], ["#ports", "map"],
  ["#hai-do", "map"], ["#cang", "map"]
]);
let chart, replay, activePanel;
let atlasReady = false;
mountPipeline(panels.pipeline, data.pipeline.late_arrivals);
mountPortQuery(panels.pipeline.querySelector("#spark-query"), data.atlas.ports);
mountRule(panels.map);

function changeView() {
  const name = routes.get(location.hash) || "map";
  const panel = panels[name];
  const moveFocus = activePanel && activePanel !== panel && activePanel.contains(document.activeElement);
  Object.values(panels).forEach((node) => { node.hidden = node !== panel; });
  document.querySelectorAll("[data-view]").forEach((link) => {
    if (link.dataset.view === name) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  });
  let date = data.pipeline.date;
  let source = "Recorded processing results";
  let mode = "All times in UTC";
  let title = "Pipeline";
  if (name === "map") {
    if (!chart) {
      chart = mountChart(panel, data.chart, data.replay.samples);
      replay = mountReplay(panel, chart, data.replay.samples);
    }
    chart.refresh();
    date = data.replay.samples[0].time.slice(0, 10);
    source = "Historical AIS · NOAA";
    mode = replaySpeed + "× playback";
    title = "Harbor map";
  } else {
    replay?.pause();
    if (name === "ports") {
      if (!atlasReady) {
        mountAtlas(panel, data.atlas);
        atlasReady = true;
      }
      date = data.atlas.date;
      source = data.atlas.source === "archive" ? "Archived port totals"
        : data.atlas.synthetic ? "Published fixture" : "Published batch";
      mode = number.format(data.atlas.ports.length) + (data.atlas.ports.length === 1 ? " port" : " ports");
      title = "Port atlas";
    }
  }
  const headerDate = document.querySelector(".hs-date");
  headerDate.hidden = !date;
  if (date) {
    const time = headerDate.querySelector("time");
    time.dateTime = date;
    time.textContent = date;
  }
  document.title = "HarborTrace · " + title;
  document.querySelector(".hs-source").textContent = source;
  document.querySelector(".hs-footmode").textContent = mode;
  if (moveFocus) {
    const heading = panel.querySelector("h2");
    heading.tabIndex = -1;
    heading.focus({ preventScroll: true });
  }
  if (activePanel && activePanel !== panel) {
    const query = document.getElementById("spark-query");
    if (location.hash === "#spark-query" && !query.hidden) query.scrollIntoView();
    else window.scrollTo(0, 0);
  }
  activePanel = panel;
}
window.addEventListener("hashchange", changeView);
changeView();
