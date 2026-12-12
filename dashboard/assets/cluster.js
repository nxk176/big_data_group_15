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
    $("c-errors").textContent = `dashboard not answering: ${error}`;
  }
  setTimeout(tick, 1000);
}
tick();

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

async function poll() {
  try {
    const r = await fetch(`${control}/state?since=${shown}`, { cache: "no-store" });
    const s = await r.json();
    if (s.seq !== seq) { seq = s.seq; shown = 0; $("c-out").innerHTML = ""; return setTimeout(poll, 50); }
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
  for (const a of actions) groups.set(a.group, [...(groups.get(a.group) || []), a]);
  $("c-buttons").innerHTML = [...groups].map(([g, list]) => `<div class="c-group"><span>${esc(g)}</span><div>${list.map((a) =>
    `<button class="c-btn ${g === "Break something" ? "break" : ""}" data-id="${esc(a.id)}" title="${esc(a.hint)} · demo.sh ${esc(a.args.join(" "))}">${esc(a.label)}</button>`).join("")}</div></div>`).join("");
  $("c-buttons").addEventListener("click", (e) => { const b = e.target.closest(".c-btn"); if (b && !b.disabled) start(b.dataset.id); });
  $("c-control").hidden = false;
  poll();
})();
