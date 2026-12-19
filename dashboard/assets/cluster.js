// Cluster, live: polls /api/cluster every second, draws one card per machine and turns the
// difference between two snapshots into events ("executor 3 lost on hb-worker-huy").
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
let previous = null;
let lastJob = null;
const events = [];

function clock() {
  const d = new Date();
  return d.toTimeString().slice(0, 8);
}

function event(text, kind = "") {
  events.unshift({ at: clock(), text, kind });
  events.length = Math.min(events.length, 80);
  $("c-events").innerHTML = events.map((e) => `<li><time>${e.at}</time><span class="${e.kind}">${esc(e.text)}</span></li>`).join("");
}

function executorsOf(snapshot) {
  const map = new Map();
  for (const node of snapshot.nodes) for (const e of node.executors) map.set(e.id, e);
  for (const e of snapshot.executors_elsewhere || []) map.set(e.id, e);
  return map;
}

function diff(before, now) {
  const nodesBefore = new Map(before.nodes.map((n) => [n.name, n]));
  for (const node of now.nodes) {
    const old = nodesBefore.get(node.name);
    if (!old) { event(`${node.name} joined the cluster`, "ok"); continue; }
    if (old.ready && !node.ready) event(`${node.name} is NotReady: Kubernetes lost contact with the machine`, "bad");
    if (!old.ready && node.ready) event(`${node.name} is Ready again`, "ok");
    if (!old.cordoned && node.cordoned) event(`${node.name} cordoned: no new work goes there`, "warn");
    if (old.cordoned && !node.cordoned) event(`${node.name} uncordoned`, "ok");
    const dnOld = old.datanode, dnNow = node.datanode;
    if (dnOld && dnNow && dnOld.last_contact_s < 10 && dnNow.last_contact_s >= 10)
      event(`DataNode on ${node.name}: no heartbeat for ${dnNow.last_contact_s} s; its blocks are read from the other replicas`, "bad");
    if (dnOld && dnNow && dnOld.last_contact_s >= 10 && dnNow.last_contact_s < 10) event(`DataNode on ${node.name} is back`, "ok");
    if (dnOld?.alive && dnNow && !dnNow.alive) event(`NameNode declared the DataNode on ${node.name} dead; it re-replicates its blocks`, "bad");
  }
  for (const old of before.nodes) if (!now.nodes.find((n) => n.name === old.name)) event(`${old.name} left the cluster`, "bad");

  if (!before.spark_running && now.spark_running) event(`Spark job started: ${now.spark?.app || "application"}`, "ok");
  const exBefore = executorsOf(before), exNow = executorsOf(now);
  for (const [id, e] of exNow) {
    const old = exBefore.get(id);
    if ((!old || old.pending) && e.active) event(`executor ${id} started on ${e.node} (${e.cores} cores)`, "ok");
    if (old?.active && !e.active && !e.pending)
      event(`executor ${id} on ${e.node} lost after ${e.done} task(s)${e.removed_reason ? ": " + reason(e.removed_reason) : ""}`, "bad");
    if (old && e.failed > old.failed) event(`${e.failed - old.failed} task(s) failed on executor ${id}; Spark runs them again elsewhere`, "warn");
  }
  for (const [id, old] of exBefore) {
    if (exNow.has(id) || !now.spark_running) continue;
    if (old.active) event(`executor ${id} on ${old.node} disappeared`, "bad");
    else if (old.pending) event(`executor ${id} on ${old.node} was removed before it registered with Spark`, "bad");
  }
  const jb = before.spark?.job, jn = now.spark?.job;
  if (jn && jb && jn.failed > jb.failed) event(`job ${jn.id}: ${jn.failed} failed task attempt(s) so far, rescheduled`, "warn");
  if (before.spark_running && !now.spark_running) event("Spark job finished; the driver has stopped", "ok");
}

// Spark's removal messages are long; say what happened in plain words and keep the original in a tooltip.
function reason(text) {
  if (!text) return "";
  if (/not found in the cluster|deleted/i.test(text)) return "its pod was deleted; Spark noticed and gave its tasks to other executors";
  if (/heartbeat|timed out|Disconnected|lost/i.test(text)) return "the machine stopped answering; its tasks run again elsewhere";
  return text.slice(0, 120);
}

function machine(node, totalDone) {
  const busy = node.executors.some((e) => e.active && e.running > 0);
  const state = !node.ready ? "down" : node.cordoned ? "cordoned" : busy ? "busy" : "";
  const chips = [
    `<b class="c-chip ${node.role === "main" ? "dim" : "dim"}">${esc(node.role || "node")}</b>`,
    node.ready ? `<b class="c-chip ok">Ready</b>` : `<b class="c-chip bad">NotReady</b>`,
    node.cordoned ? `<b class="c-chip warn">cordoned</b>` : "",
    node.driver ? `<b class="c-chip ok">driver</b>` : "",
  ].join("");
  const execs = node.executors.length ? node.executors.map((e) => {
    const cls = e.pending ? "pending" : e.active ? "" : "dead";
    const cores = Array.from({ length: Math.max(e.cores, 1) }, (_, i) => `<span class="c-core ${e.active && i < e.running ? "on" : ""}"></span>`).join("");
    const count = e.pending ? `pod ${esc(e.pod_phase || "Pending")}` : `${e.done} done${e.failed ? ` · ${e.failed} failed` : ""}`;
    const why = !e.active && !e.pending && e.removed_reason ? `<span class="c-why" title="${esc(e.removed_reason)}">${esc(reason(e.removed_reason))}</span>` : "";
    return `<div class="c-exec ${cls}"><span class="c-id">exec ${esc(e.id)}</span><span class="c-cores">${e.pending ? "" : cores}</span><span class="c-count">${count}</span>${why}</div>`;
  }).join("") : `<p class="c-none">no Spark executor here</p>`;
  const dn = node.datanode;
  const dnText = !dn ? `<b class="c-chip dim">no DataNode</b>`
    : !dn.alive ? `<b class="c-chip bad">dead</b> declared dead by the NameNode`
    : dn.last_contact_s >= 10 ? `<b class="c-chip bad">silent ${dn.last_contact_s} s</b> ${dn.blocks} blocks`
    : `<b class="c-chip ok">live</b> heartbeat ${dn.last_contact_s} s ago · ${dn.blocks} blocks`;
  const done = node.executors.reduce((sum, e) => sum + e.done, 0);
  const share = totalDone ? Math.round((100 * done) / totalDone) : 0;
  const services = node.services.filter((s) => s.phase === "Running").map((s) => s.name);
  return `<article class="c-machine ${state}">
    <div class="c-head"><div><h2>${esc(node.name)}</h2><p class="c-meta">${esc(node.ip)} · ${esc(node.arch)} · ${esc(node.cpu)} CPU</p></div><div class="c-chips">${chips}</div></div>
    <p class="c-sub">Spark executors <span class="c-share">${totalDone ? `${done} tasks done here · ${share}%` : ""}</span></p>
    <div class="c-sharebar" aria-hidden="true"><i style="width:${share}%"></i></div>
    <div class="c-execs">${execs}</div>
    <p class="c-sub">HDFS</p><p class="c-dn">DataNode ${dnText}</p>
    ${services.length ? `<p class="c-services">also runs: ${esc(services.join(", "))}</p>` : ""}
  </article>`;
}

function render(s) {
  const totalDone = s.nodes.flatMap((n) => n.executors).reduce((sum, e) => sum + e.done, 0);
  $("c-machines").innerHTML = s.nodes.map((n) => machine(n, totalDone)).join("");
  const job = s.spark?.job;
  if (s.spark_running) {
    lastJob = { ...s.spark, finishedAt: null, totalDone };
    const pct = job && job.tasks ? Math.round((100 * job.done) / job.tasks) : 0;
    const running = s.nodes.flatMap((n) => n.executors).filter((e) => e.active).length;
    $("c-jobstate").textContent = job ? `${totalDone} tasks done` : "starting";
    $("c-bar").style.width = `${pct}%`;
    $("c-jobdetail").textContent = `${s.spark.app} · step ${job?.id ?? "-"}: ${job?.done ?? 0}/${job?.tasks ?? 0} tasks (${s.spark.jobs_done} steps done) · ${running} executor(s) on ${new Set(s.nodes.filter((n) => n.executors.some((e) => e.active)).map((n) => n.name)).size} machine(s)${job?.failed ? ` · ${job.failed} task attempts failed` : ""}`;
  } else if (lastJob) {
    if (!lastJob.finishedAt) lastJob.finishedAt = clock();
    $("c-jobstate").textContent = `finished · ${lastJob.totalDone} tasks`;
    $("c-bar").style.width = "100%";
    $("c-jobdetail").textContent = `${lastJob.app} ended at ${lastJob.finishedAt}; result checked in the terminal`;
  }
  const h = s.hdfs;
  const live = s.nodes.filter((n) => n.datanode?.alive && n.datanode.last_contact_s < 10).length;
  $("c-hdfs").innerHTML = h
    ? `${live} of ${s.nodes.filter((n) => n.datanode).length} DataNodes answering · ${h.blocks} blocks · under-replicated <b>${h.under_replicated}</b> · missing <b>${h.missing}</b>`
    : "NameNode not answering";
  const errors = Object.entries(s.errors || {});
  $("c-errors").textContent = errors.length ? "Not answering: " + errors.map(([k, v]) => `${k} (${v})`).join("; ") : "";
  drawFlow(s);
}

// Live data-flow diagram. Static shapes are redrawn every second from the snapshot; the packets
// move on their own animation loop and only travel on the wires of machines that are running tasks.
const flow = { lanes: [], packets: [], last: 0, spawn: 0 };
const reduceMotion = matchMedia("(prefers-reduced-motion: reduce)").matches;

function laneState(node, running) {
  const execs = node.executors;
  const active = execs.filter((e) => e.active && !e.pending);
  const killed = execs.some((e) => !e.active && !e.pending && e.removed_reason);
  const busyCores = active.reduce((sum, e) => sum + (e.running || 0), 0);
  const done = execs.reduce((sum, e) => sum + e.done, 0);
  const cores = active.reduce((sum, e) => sum + (e.cores || 0), 0);
  // Only a confirmed NotReady -> Ready transition ends a network interruption.
  // A stopped executor can stay absent even when Kubernetes reports a Ready node.
  if (!node.ready) {
    if (story.losses.get(node.name) === "network cut") story.losses.set(node.name, "NotReady");
    return { cls: "down", wire: "cut", text: "NotReady · not answering", tcls: "bad", busy: 0, done };
  }
  if (story.losses.get(node.name) === "NotReady") story.losses.delete(node.name);
  const loss = running && story.losses.get(node.name);
  if (loss || (killed && !active.length)) {
    return { cls: "down", wire: "cut", text: `${loss || "executor lost"} · ${done} done`, tcls: "bad", busy: 0, done };
  }
  if (busyCores) {
    const load = cores ? `${busyCores} of ${cores} cores busy` : `${busyCores} active tasks`;
    return { cls: "busy", wire: "on", text: `${load} · ${done} done`, tcls: "ok", busy: busyCores, done };
  }
  if (node.cordoned) return { cls: "warn", wire: "", text: `cordoned: no new work · ${done} tasks done`, tcls: "warn", busy: 0, done };
  if (active.length) return { cls: "", wire: "on", text: `executor ready · ${done} tasks done`, tcls: "", busy: 0, done };
  return { cls: "", wire: "", text: done ? `${done} tasks done` : running ? "no executor here" : "idle", tcls: "", busy: 0, done };
}

// A longer task may still be computing. Only report what the counters show.
function trackProgress(node, running, prior, now) {
  const st = laneState(node, running);
  if (!running || !st.busy) return st;

  // A completion on another machine must not restart this lane's animation.
  const workers = node.executors.filter((e) => e.active && !e.pending)
    .map((e) => e.id).sort().join(",");
  const same = prior?.workers === workers && prior.done === st.done;
  const since = same ? prior.since : now;
  const seconds = Math.floor((now - since) / 1000);
  if (seconds < 6) return { ...st, workers, since, tasks: st.busy };
  return {
    ...st, workers, since, tasks: st.busy, quietSeconds: seconds, cls: "warn", wire: "", busy: 0, tcls: "warn",
    text: `${st.busy} running · 0 done in ${seconds} s`,
  };
}

function drawFlow(s) {
  const svg = $("c-flowsvg");
  const nodes = s.nodes;
  const laneH = 118, top = 34;
  const H = top + Math.max(nodes.length, 1) * laneH + 10;
  const mid = top + (Math.max(nodes.length, 1) * laneH) / 2;
  const running = !!s.spark_running;
  svg.setAttribute("viewBox", `0 0 1000 ${H}`);
  const live = nodes.filter((n) => n.datanode?.alive && n.datanode.last_contact_s < 10).length;
  const dnTotal = nodes.filter((n) => n.datanode).length;
  const storageWarning = !dnTotal || live < dnTotal || s.hdfs?.missing || s.hdfs?.under_replicated;
  // Result box: what the last finished run proved, if the story card saw its fingerprints.
  const ref = story.hashes.find((h) => h.ref)?.hash;
  const runs = story.hashes.filter((h) => !h.ref);
  let resCls = "", res1 = "Result file", res2 = "visits.jsonl";
  let res3 = "", res3cls = "";
  const now = performance.now();
  const app = s.spark?.app_id;
  if (running && (!flow.running || flow.app !== app)) {
    flow.lanes = [];
    flow.packets = [];
    flow.seen = new Map();
  }
  flow.app = app;
  const lanes = nodes.map((n, i) => {
    const y = top + i * laneH + laneH / 2;
    const prior = flow.lanes.find((l) => l.name === n.name)?.st;
    const st = trackProgress(n, running, prior, now);
    return { name: n.name, y, st };
  });
  flow.lanes = lanes;
  flow.running = running;
  // One dot per real task: it enters a machine when Spark starts the task, waits in the box while
  // the task runs, and leaves for the result when the task finishes. Nothing is invented.
  flow.seen ||= new Map();
  lanes.forEach((l, i) => {
    const tasks = l.st.wire === "cut" ? 0 : (l.st.tasks ?? l.st.busy ?? 0);
    const done = l.st.done || 0;
    const prev = flow.seen.get(l.name);
    if (running && l.st.wire !== "cut") {
      const finished = prev ? Math.max(0, done - prev.done) : 0;
      const started = prev ? Math.max(0, done + tasks - prev.done - prev.tasks) : tasks;
      for (let k = 0; k < Math.min(finished, 8); k++) flow.packets.push({ lane: i, name: l.name, leg: "out", t: -k * 0.12 });
      for (let k = 0; k < Math.min(started, 8); k++) flow.packets.push({ lane: i, name: l.name, leg: "in", t: -k * 0.12 });
    }
    l.tasks = tasks;
    flow.seen.set(l.name, { done, tasks });
  });

  if (running) {
    const active = lanes.filter((l) => l.st.busy || l.st.quietSeconds);
    const quiet = active.length > 0 && active.every((l) => l.st.quietSeconds);
    resCls = quiet ? "warn" : "busy";
    res2 = "Spark job active";
    if (quiet) {
      const seconds = Math.min(...active.map((l) => l.st.quietSeconds));
      // An offline worker can predate the job. A quiet counter alone cannot prove recovery.
      res2 = story.losses.size ? "After interruption" : "Long tasks running";
      res3 = `0 finished in ${seconds} s`;
      res3cls = "warn";
    }
  } else if (ref && runs.length) {
    const same = runs.every((h) => h.hash === ref);
    resCls = same ? "done" : "down"; res2 = `fingerprint ${runs.at(-1).hash.slice(0, 8)}`;
    res3 = same ? "✓ same as 1 machine" : "✗ differs"; res3cls = same ? "ok" : "bad";
  }
  const wires = lanes.map((l, i) =>
    `<path id="w-in-${i}" class="wire ${l.st.wire}" d="M260 ${mid} C 310 ${mid}, 300 ${l.y}, 350 ${l.y}"/>` +
    `<path id="w-out-${i}" class="wire ${l.st.wire}" d="M710 ${l.y} C 745 ${l.y}, 730 ${mid}, 760 ${mid}"/>`).join("");
  const boxes = lanes.map((l, i) =>
    `<rect id="box-${i}" class="box ${l.st.cls === "busy" ? "" : l.st.cls}" x="350" y="${l.y - 46}" width="360" height="92" rx="4"/>` +
    `<text class="t1" x="366" y="${l.y - 10}">${esc(l.name)}</text>` +
    `<text class="t2 ${l.st.tcls}" x="366" y="${l.y + 24}">${esc(l.st.text)}</text>` +
    (l.st.cls === "down" ? `<text class="x" x="676" y="${l.y - 8}">✗</text>` : "")).join("");
  svg.innerHTML = `
    <text class="lbl" x="250" y="22">read blocks</text><text class="lbl" x="712" y="22">send visits</text>
    ${wires}
    <rect class="box ${storageWarning ? "warn" : ""}" x="10" y="${mid - 56}" width="250" height="112" rx="4"/>
    <text class="t1" x="26" y="${mid - 22}">HDFS input</text>
    <text class="t2" x="26" y="${mid + 8}">${s.hdfs ? esc(s.hdfs.blocks) + " blocks reported" : "Status unavailable"}</text>
    <text class="t2 ${storageWarning ? "warn" : "ok"}" x="26" y="${mid + 36}">${dnTotal ? live + "/" + dnTotal + " DataNodes live" : "No DataNode samples"}</text>
    ${boxes}
    <rect class="box ${resCls}" x="760" y="${mid - 56}" width="232" height="112" rx="4"/>
    <text class="t1" x="774" y="${mid - 22}">${esc(res1)}</text>
    <text class="t2" x="774" y="${mid + 8}">${esc(res2)}</text>
    <text class="t2 ${res3cls}" x="774" y="${mid + 36}">${esc(res3)}</text>
    <g id="c-run"></g><g id="c-pkts"></g>`;
  drawRunning();
  if (!flow.loop && !reduceMotion && flow.packets.length) { flow.loop = true; requestAnimationFrame(animate); }
}

function drawRunning() {
  const layer = $("c-run");
  if (!layer) return;
  let html = "";
  flow.lanes.forEach((l, i) => {
    const coming = reduceMotion ? 0 : flow.packets.filter((p) => p.lane === i && p.leg === "in").length;
    const here = Math.max(0, Math.min((l.tasks || 0) - coming, 8));
    const box = document.getElementById(`box-${i}`);
    if (box && l.st.cls === "busy") box.classList.toggle("busy", here > 0);
    for (let k = 0; k < here; k++)
      html += `<circle class="pkt-run" cx="${628 + (k % 4) * 20}" cy="${l.y - 26 + Math.floor(k / 4) * 18}" r="7"/>`;
  });
  layer.innerHTML = html;
}

function animate(now) {
  const dt = Math.min(0.1, (now - (flow.last || now)) / 1000);
  flow.last = now;
  const layer = $("c-pkts");
  const keep = [];
  let html = "";
  for (const p of flow.packets) {
    const lane = flow.lanes[p.lane];
    // Let dots finish when tasks go idle. A red wire marks a lost executor or node.
    if (!lane || p.name !== lane.name || lane.st.wire === "cut" || story.losses.has(p.name)) continue;
    p.t += dt / 1.1;
    if (p.t >= 1) continue;
    if (p.t < 0) { keep.push(p); continue; }
    const path = document.getElementById(`w-${p.leg}-${p.lane}`);
    if (!path) continue;
    const pt = path.getPointAtLength(p.t * path.getTotalLength());
    html += `<circle class="pkt-${p.leg}" cx="${pt.x.toFixed(1)}" cy="${pt.y.toFixed(1)}" r="${p.leg === "in" ? 6 : 5}"/>`;
    keep.push(p);
  }
  flow.packets = keep.slice(-400);
  if (layer) layer.innerHTML = html;
  drawRunning();
  flow.loop = flow.packets.length > 0;
  if (flow.loop) requestAnimationFrame(animate);
}

async function tick() {
  try {
    const response = await fetch("/api/cluster", { cache: "no-store" });
    const snapshot = await response.json();
    if (previous) diff(previous, snapshot);
    else event(`watching ${snapshot.nodes.length} machine(s)`, "");
    render(snapshot);
    previous = snapshot;
  } catch (error) {
    flow.running = false;
    $("c-flowsvg").replaceChildren();
    $("c-jobstate").textContent = "status unavailable";
    $("c-errors").textContent = `dashboard not answering: ${error}`;
  }
  setTimeout(tick, 1000);
}
tick();

// Story card: reads the same log lines as the terminal and draws them as steps, bars and fingerprints.
const story = { hashes: [], passed: false, failed: false, maxExec: 0, losses: new Map() };
const chip = (name) => `<span class="m">${esc(name)}</span>`;
const pairs = (text) => [...text.matchAll(/([\w.-]+)=(\d+)/g)].map((m) => [m[1], Number(m[2])]);

function storyReset(label) {
  Object.assign(story, { hashes: [], passed: false, failed: false, maxExec: 0, losses: new Map() });
  $("c-story").hidden = true;
  $("s-title").textContent = label || "";
  $("s-kick").textContent = "running";
  $("s-flow").innerHTML = "";
  $("s-bars").innerHTML = "";
  $("s-hashes").innerHTML = "";
  for (const id of ["s-split", "s-compare", "s-same", "s-verdict"]) $(id).hidden = true;
}

function step(at, icon, html, kind = "") {
  $("c-story").hidden = false;
  const li = document.createElement("li");
  li.className = kind;
  li.dataset.t = at === null ? "" : String(at);
  li.innerHTML = `<time>${at === null ? "" : `t=${at}s`}</time><span class="ic" aria-hidden="true">${icon}</span><span>${html}</span>`;
  // Keep the steps in time order: a timed step goes before the first later one.
  const later = at === null ? null : [...$("s-flow").children].find((x) => x.dataset.t !== "" && Number(x.dataset.t) > Number(at));
  $("s-flow").insertBefore(li, later || null);
}

function drawHashes() {
  if (!story.hashes.length) return;
  $("s-compare").hidden = false;
  $("c-story").hidden = false;
  const ref = story.hashes.find((h) => h.ref)?.hash;
  $("s-hashes").innerHTML = story.hashes.map((h) => {
    const diff = ref && h.hash !== ref;
    return `<div class="c-hashrow ${h.ref ? "ref" : ""} ${diff ? "diff" : ""}"><span>${esc(h.label)}</span>` +
      `<code><b>${esc(h.hash.slice(0, 8))}</b>${esc(h.hash.slice(8))}</code></div>`;
  }).join("");
  if (ref && story.hashes.length > 1) {
    const same = story.hashes.every((h) => h.hash === ref);
    const out = $("s-same");
    out.hidden = false;
    out.className = `c-same ${same ? "" : "fail"}`;
    out.textContent = same ? "✓ Identical: the same result, byte for byte" : "✗ Different results";
  }
}

function storyLine(raw) {
  const line = raw.replace(/\x1b\[[0-9;]*m/g, "").trim();
  let m;
  if ((m = line.match(/^t=\s*(\d+)s\s+executors:\s*(.*)$/))) {
    const p = pairs(m[2]);
    const n = p.length;
    if (n > story.maxExec) {
      story.maxExec = n;
      step(m[1], "▶", `Spark executors started on ${n} machine${n > 1 ? "s" : ""}: ${p.map(([k]) => chip(k)).join("")}`);
    } else {
      step(m[1], "…", `Executors now running on ${p.map(([k]) => chip(k)).join("") || "none"}`);
    }
  } else if ((m = line.match(/^t=(\d+)s:\s*cordoned (\S+) and killed its executor/))) {
    story.losses.set(m[2], "executor stopped");
    step(m[1], "✗", `Stopped the executor on ${chip(m[2])}. New pods cannot start there during the test.`, "bad");
  } else if ((m = line.match(/^t=(\d+)s:\s*the job is still running after the loss/))) {
    step(m[1], "↻", "Spark is still running after the interruption", "ok");
  } else if ((m = line.match(/^t=\s*(\d+)s\s+(\S+):\s*node (\S+)/))) {
    const ready = m[3] === "Ready";
    step(m[1], ready ? "✓" : "✗", `${chip(m[2])} is ${esc(m[3])}${ready ? "" : ": Kubernetes no longer hears from it"}`, ready ? "ok" : "bad");
  } else if ((m = line.match(/^t=(\d+)s:\s*(.*)$/))) {
    const cut = m[2].match(/^cutting (\S+) off the network/);
    const down = m[2].match(/^(\S+) is NotReady\b/);
    if (cut) story.losses.set(cut[1], "network cut");
    if (down) story.losses.set(down[1], "NotReady");
    const back = /back|return/i.test(m[2]);
    step(m[1], back ? "✓" : "•", esc(m[2]), back ? "ok" : /cut|lost|unplug|NotReady/i.test(m[2]) ? "bad" : "");
  } else if ((m = line.match(/^executors running on other nodes after the loss:\s*(.*)$/))) {
    step(null, "→", `Executors observed after the interruption on ${m[1].split(/\s+/).filter(Boolean).map(chip).join("")}`, "ok");
  } else if ((m = line.match(/^executors back to (\d+) .* at (\d+) s/))) {
    step(m[2], "↻", `Back to ${m[1]} executors on the remaining machines`, "ok");
  } else if ((m = line.match(/^total time:\s*(\d+) s \(loss at (\d+) s\)/))) {
    step(m[1], "■", `Job finished in ${m[1]} s after an interruption at ${m[2]} s`, "ok");
  } else if ((m = line.match(/^engine ([\d.]+) s, wall (\d+) s/))) {
    step(m[2], "■", `Job finished · Spark computing ${Math.round(Number(m[1]))} s · ${m[2]} s in all, including starting the executors`, "ok");
  } else if ((m = line.match(/^DataNode on (\S+), last heartbeat:\s*(.*)$/))) {
    step(null, "▤", `HDFS DataNode on ${chip(m[1])}: last heartbeat ${esc(m[2])}`);
  } else if ((m = line.match(/^tasks done per machine:\s*(.*)$/))) {
    const p = pairs(m[1]);
    const total = p.reduce((s, [, v]) => s + v, 0) || 1;
    $("s-split").hidden = !p.length;
    $("s-bars").innerHTML = p.map(([k, v]) =>
      `<div class="c-bar"><b>${esc(k)}</b><div class="track"><i data-w="${(100 * v / total).toFixed(1)}"></i></div><span>${v} tasks · ${Math.round(100 * v / total)}%</span></div>`).join("");
    requestAnimationFrame(() => document.querySelectorAll("#s-bars i").forEach((i) => { i.style.width = i.dataset.w + "%"; }));
  } else if ((m = line.match(/^visits_sha256 (on (\d+) machine\(s\)|with a lost worker):\s*([0-9a-f]{64})/))) {
    story.hashes.push({ label: m[2] ? `This run · ${m[2]} machine${m[2] === "1" ? "" : "s"}` : "This run · fault test", hash: m[3] });
    drawHashes();
  } else if ((m = line.match(/^partitions\s+(\d+)\s+engine\s+([\d.]+) s\s+visits_sha256 ([0-9a-f]{64})/))) {
    story.hashes.push({ label: `Split into ${m[1]} partitions · ${Math.round(Number(m[2]))} s`, hash: m[3] });
    drawHashes();
  } else if ((m = line.match(/^(?:visits_sha256 single node|reference\s+visits_sha256):?\s*([0-9a-f]{64})/))) {
    story.hashes.push({ label: "Reference · one machine, saved earlier", hash: m[1], ref: true });
    drawHashes();
  } else if (/^PASS\b/.test(line)) {
    story.passed = true;
  } else if (/^FAIL\b/.test(line)) {
    story.failed = true;
    step(null, "✗", esc(line.replace(/^FAIL[:\s]*/, "") || "Check failed"), "bad");
  }
}

// A matching file cannot override a failed placement check or a nonzero exit.
function showVerdict(s) {
  if (s.running || !s.label || s.code == null) return;
  const ref = story.hashes.find((h) => h.ref);
  const runs = story.hashes.filter((h) => !h.ref);
  const mismatch = ref && runs.some((h) => h.hash !== ref.hash);
  const failed = s.code !== 0 || story.failed || mismatch;
  if (!failed && !story.passed) return;
  const v = $("s-verdict");
  $("c-story").hidden = false;
  v.hidden = false;
  v.className = failed ? "c-verdict fail" : "c-verdict";
  v.textContent = failed ? "✗ FAIL" : "✓ PASS";
}

// Demo buttons: present only when deploy/k3s/demo.sh panel runs on this machine (127.0.0.1:8051).
const control = `${location.protocol}//${location.hostname}:8051`;
let shown = 0, seq = 0;

function paint(line) {
  const cls = /\bPASS\b|Ready for the demo|^\s+OK\b/.test(line) ? "pass"
    : /\bFAIL\b|problem\(s\)|error/i.test(line) ? "fail" : /^==|^\$ /.test(line) ? "head" : "";
  return cls ? `<span class="${cls}">${esc(line)}</span>` : esc(line);
}

function busy(running, actionId) {
  for (const b of document.querySelectorAll(".c-btn")) {
    b.disabled = running;
    b.classList.toggle("on", running && b.dataset.id === actionId);
  }
}

function applyDemoLog(s) {
  for (const line of s.lines) storyLine(line);
  // Keep the timeline when the panel replays a completed run, but never mask a later job.
  if (!s.running) story.losses.clear();
}

async function poll() {
  try {
    const r = await fetch(`${control}/state?since=${shown}`, { cache: "no-store" });
    const s = await r.json();
    if (s.seq !== seq) { seq = s.seq; shown = 0; $("c-out").innerHTML = ""; storyReset(s.label); return setTimeout(poll, 50); }
    applyDemoLog(s);
    if (s.lines.length) {
      const out = $("c-out");
      const stick = out.scrollTop + out.clientHeight >= out.scrollHeight - 20;
      out.insertAdjacentHTML("beforeend", s.lines.map(paint).join("\n") + "\n");
      if (stick) out.scrollTop = out.scrollHeight;
      shown = s.total;
    }
    const secs = s.started ? Math.round((s.running ? Date.now() / 1000 : s.ended) - s.started) : null;
    $("c-runlabel").textContent = s.label ? `${s.label} · ${s.running ? "running" : s.code === 0 ? "done" : `ended (code ${s.code})`}` : "ready";
    $("c-runtime").textContent = secs !== null ? `${secs} s` : "";
    if (s.label) {
      $("s-title").textContent = s.label;
      $("s-kick").textContent = s.running ? `running · ${secs ?? 0} s` : s.code === 0 ? "done" : "ended with an error";
    }
    showVerdict(s);
    busy(s.running, s.action);
  } catch {
    $("c-runlabel").textContent = "button server stopped (deploy/k3s/demo.sh panel)";
  }
  setTimeout(poll, 700);
}

async function start(id) {
  busy(true, id);
  try {
    const r = await fetch(`${control}/run`, { method: "POST", headers: { "Content-Type": "text/plain" }, body: JSON.stringify({ id }) });
    if (!r.ok) event((await r.json()).error || "could not start", "warn");
  } catch (error) {
    event(`button server not answering: ${error}`, "bad");
  }
}

(async () => {
  let actions;
  try {
    const r = await fetch(`${control}/actions`, { cache: "no-store" });
    actions = (await r.json()).actions;
  } catch {
    return; // no button server: the page stays a read-only view
  }
  const groups = new Map();
  // Presentation buttons only. Network cuts, rule and partition runs and reset stay in demo.sh;
  // run and kill already uncordon the workers when they finish.
  for (const a of actions) {
    if (/^(unplug|cut)-|^(rules|partitions|reset)$/.test(a.id)) continue;
    groups.set(a.group, [...(groups.get(a.group) || []), a]);
  }
  $("c-buttons").innerHTML = [...groups].map(([g, list]) => `<div class="c-group"><span>${esc(g)}</span><div>${list.map((a) =>
    `<button class="c-btn ${g === "Break something" ? "break" : ""}" data-id="${esc(a.id)}" title="${esc(a.hint)} · demo.sh ${esc(a.args.join(" "))}">${esc(a.label)}</button>`).join("")}</div></div>`).join("");
  $("c-buttons").addEventListener("click", (e) => { const b = e.target.closest(".c-btn"); if (b && !b.disabled) start(b.dataset.id); });
  $("c-control").hidden = false;
  poll();
})();
