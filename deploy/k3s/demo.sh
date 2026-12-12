#!/usr/bin/env bash
set -euo pipefail

# Live demo of the multi-node cluster, one short command per situation, on the main machine.
#   deploy/k3s/demo.sh start              after a reboot: HDFS here and on the workers, services, then check
#   deploy/k3s/demo.sh check              before the talk: nodes, DataNodes, replicas, services, dashboard
#   deploy/k3s/demo.sh panel              buttons for every step below on the /cluster page (keep it open)
#   deploy/k3s/demo.sh                    the demo: dashboard -> cluster -> HDFS -> services -> lose a worker
#                                         (Enter moves to the next step)
#   deploy/k3s/demo.sh run 3              the batch on 3 machines (run 2 [worker], run 1 = main only);
#                                         prints where the executors ran and compares the result
#   deploy/k3s/demo.sh lose [worker]      batch on all machines; kill the worker's executor mid-job
#   deploy/k3s/demo.sh unplug [worker] [s]  batch on all machines; cut the worker off the network
#                                         mid-job for s seconds (default 180); it comes back by itself
#   deploy/k3s/demo.sh cut [worker] [s]   only cut the worker off (no job): watch NotReady, the silent
#                                         DataNode and the return (default 120 s)
#   deploy/k3s/demo.sh nodes | hdfs | services | dashboard   one step
#   deploy/k3s/demo.sh reset              uncordon every worker and remove leftover debug pods
#   deploy/k3s/demo.sh rules              what changes when a visit rule's number changes (measured)
#   deploy/k3s/demo.sh partitions         the same batch with 2, 8 and 32 partitions: same hash
# The dashboard's live page http://localhost:8050/cluster shows the same thing as it happens.
# Settings: HARBORTRACE_VENV (a virtual environment with pyspark; default .venv or
# ~/.venvs/harbortrace), DEMO_WORKER (worker to lose; default the first worker).
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$here/../native/env.sh"
cd "$project_root"
export HADOOP_CONF_DIR="$HARBORTRACE_DATA_DIR/hdfs/conf-cluster"
venv="${HARBORTRACE_VENV:-}"
if [[ -z "$venv" ]]; then
  if [[ -x "$project_root/.venv/bin/spark-submit" ]]; then venv="$project_root/.venv"; else venv="$HOME/.venvs/harbortrace"; fi
fi
export SPARK_SUBMIT="$venv/bin/spark-submit"
export HARBORTRACE_SPARK_UI=1   # lets the dashboard /cluster page follow the job
export SPARK_HOME="${SPARK_HOME:-$("$venv/bin/python" -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))' 2>/dev/null || true)}"
node_url="http://127.0.0.1:30050"
browser_url="http://localhost:8050"   # NodePorts are not forwarded out of WSL; a port-forward is
canonical=/harbortrace/canonical/k3s-check-20261203
reference=data/engine/k3s-check-20261203
hdfs() { "$HADOOP_HOME/bin/hdfs" "$@" 2>/dev/null; }
main_ip() { kubectl get nodes -l harbortrace.io/role=main -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'; }
workers() { kubectl get nodes -l harbortrace.io/role=worker -o jsonpath='{.items[*].metadata.name}'; }
# The worker to lose: DEMO_WORKER, else the first worker with a direct Tailscale path (the faster
# link, so the loss shows sooner), else the first worker.
first_worker() {
  [[ -n "${DEMO_WORKER:-}" ]] && { echo "$DEMO_WORKER"; return; }
  local w ip first=""
  for w in $(workers); do
    [[ -n "$first" ]] || first="$w"
    ip="$(kubectl get node "$w" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
    if command -v tailscale >/dev/null && tailscale status 2>/dev/null | awk -v ip="$ip" '$1 == ip' | grep -q direct; then
      echo "$w"; return
    fi
  done
  echo "$first"
}
uncordon_all() { local w; for w in $(workers); do kubectl uncordon "$w" >/dev/null 2>&1 || true; done; }

bold=$'\e[1m'; green=$'\e[32m'; red=$'\e[31m'; cyan=$'\e[36m'; off=$'\e[0m'
title() { printf '\n%s== %s ==%s\n' "$bold$cyan" "$1" "$off"; }
ok() { printf '  %sOK%s    %s\n' "$green" "$off" "$1"; }
bad() { printf '  %sFAIL%s  %s\n' "$red" "$off" "$1"; problems=$((problems + 1)); }
problems=0
pause() { [[ -t 0 ]] && read -r -p $'\n  [Enter] next step ' _ || true; }

# A port-forward from localhost:8050 to the dashboard, restarted if the dashboard pod changes.
bridge() {
  curl -s -m 2 -o /dev/null "$browser_url/healthz" && return 0
  setsid nohup bash -c 'while true; do kubectl -n harbortrace port-forward --address 127.0.0.1 svc/dashboard 8050:8050; sleep 1; done' \
    >/dev/null 2>&1 < /dev/null &
  for _ in $(seq 1 20); do curl -s -m 2 -o /dev/null "$browser_url/healthz" && return 0; sleep 0.5; done
  return 1
}
open_url() {
  if command -v wslview >/dev/null; then wslview "$1" >/dev/null 2>&1 || true
  elif command -v cmd.exe >/dev/null; then cmd.exe /c start "" "$1" >/dev/null 2>&1 || true
  elif command -v xdg-open >/dev/null; then xdg-open "$1" >/dev/null 2>&1 || true; fi
}

step_nodes() {
  title "Cluster: three physical machines in one Kubernetes cluster"
  kubectl get nodes -o custom-columns='NODE:.metadata.name,STATUS:.status.conditions[-1].type,CORDONED:.spec.unschedulable,ROLE:.metadata.labels.harbortrace\.io/role,CPU:.status.nodeInfo.architecture,OS:.status.nodeInfo.osImage,ADDRESS:.status.addresses[0].address' \
    | sed 's/<none>/no    /'
}

step_hdfs() {
  title "HDFS: one DataNode per machine, every block on every machine"
  hdfs dfsadmin -report | grep -E '^Live datanodes|^Dead datanodes|^Name:|^Last contact' | sed 's/^/  /'
  hdfs fsck "$canonical" | grep -E 'Status:|Average block replication|Missing blocks' | tr -s '\t ' ' ' | sed 's/^/  /'
}

step_services() {
  title "Services on Kubernetes: MongoDB, Kafka, dashboard"
  kubectl -n harbortrace get pods -o wide --no-headers | grep -E '^(mongodb|kafka|dashboard)' \
    | awk '{printf "  %-34s %-6s %-8s %s\n", $1, $2, $3, $7}'
}

# Runs a failover check and shows its important lines as they appear.
follow_failover() {
  local log; log="$(mktemp)"
  important() { grep -E 't=[0-9]+s:|network back|total time|visits_sha256|executors running on|did not return|PASS|FAIL' "$log" | sed 's/^ */  /' || true; }
  deploy/k3s/multinode-failover.sh "$@" >"$log" 2>&1 &
  local job=$! shown=0 now status
  while kill -0 "$job" 2>/dev/null; do
    now="$(important | wc -l)"
    (( now > shown )) && important | sed -n "$((shown + 1)),${now}p"
    shown="$now"
    sleep 1
  done
  wait "$job" && status=0 || status=$?
  now="$(important | wc -l)"
  (( now > shown )) && important | sed -n "$((shown + 1)),${now}p"
  echo "  evidence: $(grep -o 'Evidence: .*' "$log" | head -1 | cut -d' ' -f2-)"
  rm -f "$log"
  return "$status"
}

step_lose() {
  local worker="${1:-$(first_worker)}"
  title "Batch on all machines, then lose $worker's executor while it works"
  echo "  When the executor on $worker has tasks, its pod is deleted and the node cordoned."
  echo "  The job must finish on the other machines with the same result as one machine."
  follow_failover --worker "$worker" --mode pod
}

step_unplug() {
  local worker="${1:-$(first_worker)}" seconds="${2:-180}"
  title "Batch on all machines, then cut $worker off the network for $seconds s"
  echo "  Kubernetes marks a silent machine NotReady after about 40 s; Spark gives up on its"
  echo "  executor after its network timeout (120 s) and runs the lost tasks elsewhere."
  follow_failover --worker "$worker" --mode machine --unplug "$seconds"
}

step_cut() {
  local worker="${1:-$(first_worker)}" seconds="${2:-120}"
  local ip; ip="$(kubectl get node "$worker" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
  title "Cut $worker off the network for $seconds s (no job)"
  "$here/node-unplug.sh" "$worker" "$seconds"
  local start last="" line state contact
  start=$(date +%s)
  while (( $(date +%s) - start < seconds + 150 )); do
    state="$(kubectl get node "$worker" --no-headers 2>/dev/null | awk '{print $2}')"
    contact="$(hdfs dfsadmin -report | awk -v ip="$ip" '/^Name:/ {on = index($0, ip ":") > 0} on && /^Last contact:/ {sub(/^Last contact: /, ""); print; exit}')"
    line="node $state"
    if [[ "$line" != "$last" ]]; then printf '  t=%3ss  %s: %s\n' "$(( $(date +%s) - start ))" "$worker" "$line"; last="$line"; fi
    if [[ "$state" == Ready ]] && (( $(date +%s) - start > seconds )); then break; fi
    sleep 2
  done
  printf '  DataNode on %s, last heartbeat: %s\n' "$worker" "${contact:-unknown}"
}

step_run() {
  local n="${1:-3}" pick="${2:-}" all_workers chosen=() placement start w
  all_workers=($(workers))
  (( n >= 1 && n <= ${#all_workers[@]} + 1 )) || { echo "machines must be 1..$(( ${#all_workers[@]} + 1 ))" >&2; return 2; }
  if (( n == 1 )); then placement=main
  else
    placement=all
    if [[ -n "$pick" ]]; then chosen=("$pick"); else chosen=("${all_workers[@]:0:n-1}"); fi
    (( ${#chosen[@]} == n - 1 )) || { echo "naming a worker works with run 2 only" >&2; return 2; }
  fi
  trap uncordon_all EXIT
  for w in "${all_workers[@]}"; do
    [[ " ${chosen[*]} " == *" $w "* ]] || kubectl cordon "$w" >/dev/null
  done
  title "Batch on $n machine(s): main${chosen[*]:+ + ${chosen[*]}}"
  echo "  $n executor(s) x ${SPARK_EXECUTOR_CORES:-2} cores; input $canonical (1 January 2024, ports 4110 and 4120: 235,713 positions, 33 MB)."
  echo "  Small on purpose: this shows placement and an identical result; speed was measured on 3 days (3 GB)."
  export HARBORTRACE_RUN_ID="demo-$(date -u +%Y%m%dT%H%M%SZ)-$n"
  local out="$HARBORTRACE_DATA_DIR/engine/$HARBORTRACE_RUN_ID" log; log="$(mktemp)"
  start=$(date +%s)
  HARBORTRACE_SPARK_NODES="$placement" SPARK_EXECUTORS="$n" SPARK_EXECUTOR_CORES="${SPARK_EXECUTOR_CORES:-2}" \
    "$here/spark-submit.sh" scripts/engine_batch.py --spark-ui --real --run-id k3s-check-20261203 --ports 4120 4110 \
      --input "hdfs://$(main_ip):9000$canonical" --output "$out" --partitions 16 >"$log" 2>&1 &
  local job=$! seen="" now tasks; tasks="$(mktemp)"
  while kill -0 "$job" 2>/dev/null; do
    record_tasks "http://$(main_ip):4040" "$tasks"
    now="$(kubectl -n harbortrace get pods -l "spark-role=executor,harbortrace-run=$HARBORTRACE_RUN_ID" --field-selector status.phase=Running \
      -o custom-columns=NODE:.spec.nodeName --no-headers 2>/dev/null | sort | uniq -c | awk '{printf "%s=%s ", $2, $1}')"
    if [[ -n "$now" && "$now" != "$seen" ]]; then printf '  t=%3ss  executors: %s\n' "$(( $(date +%s) - start ))" "$now"; seen="$now"; fi
    sleep 2
  done
  if ! wait "$job"; then printf '  %sFAIL%s  the batch failed; log %s\n' "$red" "$off" "$log"; return 1; fi
  local got want elapsed
  got="$(sha256sum <"$out/visits.jsonl" | cut -d' ' -f1)"
  want="$(sha256sum <"$reference/visits.jsonl" | cut -d' ' -f1)"
  elapsed="$(python3 -c "import json;print(json.load(open('$out/manifest.json'))['source']['engine']['elapsed_seconds'])")"
  printf '  engine %s s, wall %s s\n' "$elapsed" "$(( $(date +%s) - start ))"
  printf '  visits_sha256 on %s machine(s): %s\n  visits_sha256 single node:     %s\n' "$n" "$got" "$want"
  rm -f "$log"
  # Placement is checked from the work done, not from where pods started: tasks completed per machine.
  local per worked
  per="$(tasks_per_node "$tasks")"; rm -f "$tasks"
  worked="$(wc -w <<<"$per")"
  printf '  tasks done per machine: %s\n' "${per:-unknown (Spark UI not reachable)}"
  if [[ "$got" != "$want" ]]; then printf '  %sFAIL%s  the visits differ\n' "$red" "$off"; return 1; fi
  if (( worked < n )); then
    printf '  %sFAIL%s  same visits, but only %s of %s machine(s) did any task\n' "$red" "$off" "$worked" "$n"; return 1
  fi
  printf '  %sPASS%s  same visits as one machine, and all %s machine(s) did work\n' "$green" "$off" "$n"
}

# Completed tasks per executor host, read from the driver's REST API while the job runs (the last
# snapshot is kept, so it survives the driver ending).
record_tasks() {
  python3 - "$1" "$2" <<'PY' 2>/dev/null || true
import json, sys, urllib.request
ui, out = sys.argv[1:3]
try:
    apps = json.load(urllib.request.urlopen(ui + "/api/v1/applications", timeout=2))
    execs = json.load(urllib.request.urlopen(f"{ui}/api/v1/applications/{apps[0]['id']}/allexecutors", timeout=2))
except Exception:
    sys.exit(0)
per = {}
for e in execs:
    if e["id"] != "driver":
        host = e["hostPort"].rsplit(":", 1)[0]
        per[host] = per.get(host, 0) + e.get("completedTasks", 0) + e.get("activeTasks", 0)
if per:
    json.dump(per, open(out, "w"))
PY
}
# "node=tasks" for every machine that completed at least one task.
tasks_per_node() {
  [[ -s "$1" ]] || return 0
  kubectl get nodes -o jsonpath='{range .items[*]}{.status.addresses[?(@.type=="InternalIP")].address} {.metadata.name}{"\n"}{end}' \
    | python3 -c "
import json, sys
names = dict(line.split() for line in sys.stdin if line.strip())
per = json.load(open('$1'))
print(' '.join(f'{names.get(h, h)}={n}' for h, n in sorted(per.items()) if n > 0))"
}

# "What if this number changed?" for the three visit rules, from the recorded measurement.
step_rules() {
  title "Visit rules: one value changed at a time (2 ports, 2-4 January 2024)"
  python3 - docs/evidence/rule-sensitivity-2ports-2024-01-02_04.json <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
check = d["check_against_spark"]
print(f"  {d['vessels']} vessels, {d['observations']:,} observations; defaults reproduce Spark: {check['same_visit_ids_as_reference']}")
for rule, rows in d["results"].items():
    if rule == "default":
        continue
    print(f"\n  {rule} (default {d['defaults'][rule]})")
    print("    value   visits  reconciled  candidates  long_gap  jitter")
    for value, r in rows.items():
        mark = " <" if int(value) == d["defaults"][rule] else ""
        print(f"    {value:>5}  {r['visits']:>7}  {r['reconciled']:>10}  {r['candidates']:>10}  "
              f"{r['long_gap_unknown_continuity']:>8}  {r['short_excursion_or_boundary_jitter']:>6}{mark}")
PY
  echo
  echo "  Recompute: PYTHONPATH=src python scripts/rule_sensitivity.py --help"
}

# "What if the number of partitions changed?": the same batch, local Spark, three partition counts.
step_partitions() {
  title "Same batch with 2, 8 and 32 shuffle partitions (local Spark, demo input)"
  local n out sha secs
  for n in 2 8 32; do
    out="$HARBORTRACE_DATA_DIR/engine/demo-partitions-$(date -u +%Y%m%dT%H%M%SZ)-$n"
    PYTHONPATH=src "$venv/bin/python" scripts/engine_batch.py --real --run-id k3s-check-20261203 --ports 4120 4110 \
      --input "hdfs://$(main_ip):9000$canonical" --output "$out" --partitions "$n" --master "local[4]" >/dev/null 2>&1 \
      || { printf '  %sFAIL%s  partitions %s\n' "$red" "$off" "$n"; return 1; }
    sha="$(sha256sum <"$out/visits.jsonl" | cut -d' ' -f1)"
    secs="$(python3 -c "import json;print(json.load(open('$out/manifest.json'))['source']['engine']['elapsed_seconds'])")"
    printf '  partitions %-3s engine %6s s   visits_sha256 %s\n' "$n" "$secs" "$sha"
  done
  printf '  reference                          visits_sha256 %s\n' "$(sha256sum <"$reference/visits.jsonl" | cut -d' ' -f1)"
}

step_dashboard() {
  title "Dashboard"
  if bridge; then
    echo "  live cluster:      $browser_url/cluster"
    echo "  pipeline and map:  $browser_url/"
    echo "  data quality lab:  $browser_url/quality"
    open_url "$browser_url/cluster"
  else
    echo "  the dashboard does not answer; on this machine: $node_url/"
  fi
}

# After a reboot: HDFS on this machine, the DataNode on every Ready worker, the services, the bridge.
# k3s and Tailscale start by themselves; HDFS does not. A worker's DataNode is started from here by a
# short privileged pod: systemd on the worker runs hdfs-start.sh as the owner of the checkout.
worker_datanode() {
  local w="$1" ip unit
  ip="$(kubectl get node "$w" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
  if curl -s -m 5 "http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo" \
      | python3 -c "import json,sys; d=json.loads(json.load(sys.stdin)['beans'][0]['LiveNodes']); sys.exit(0 if any(v.get('infoAddr','').startswith('$ip:') and v.get('lastContact',99) < 30 for v in d.values()) else 1)" 2>/dev/null; then
    ok "DataNode on $w already running"; return
  fi
  unit="harbortrace-datanode-$(date +%s)"
  timeout 120 kubectl debug "node/$w" -n harbortrace --profile=sysadmin --image=busybox:1.36 -q --attach=true -i=false -- \
    nsenter -t 1 -m -u -i -n -p -- sh -c "
      u=\$(stat -c %U '$project_root') &&
      systemd-run --quiet --collect --unit=$unit --uid=\$u -p Type=oneshot -p RemainAfterExit=yes -p KillMode=process \
        --working-directory='$project_root' bash -lc 'eval \"\$(deploy/native/hdfs-cluster-conf.sh $(main_ip))\" && HARBORTRACE_HDFS_ROLE=datanode deploy/native/hdfs-start.sh' ;
      journalctl -u $unit -o cat --no-pager | grep -E 'Started|already|refusing|exited|Error' | tail -2" 2>/dev/null | sed "s/^/  $w: /" || true
  kubectl -n harbortrace get pods --no-headers -o custom-columns=N:.metadata.name 2>/dev/null | grep "^node-debugger-$w-" \
    | xargs -r kubectl -n harbortrace delete pod --wait=false >/dev/null 2>&1 || true
}

step_start() {
  title "Start after a reboot"
  [[ -d "$HADOOP_CONF_DIR" ]] || eval "$(deploy/native/hdfs-cluster-conf.sh "$(tailscale ip -4 | head -1)")"
  deploy/native/hdfs-start.sh 2>&1 | sed 's/^/  /'
  echo "  waiting up to 3 minutes for the workers"
  local w n=0
  for _ in $(seq 1 36); do
    [[ "$(kubectl get nodes --no-headers 2>/dev/null | awk '$2 ~ /^Ready/' | wc -l)" -ge 3 ]] && break; sleep 5
  done
  for w in $(workers); do
    if kubectl get node "$w" --no-headers | awk '{exit !($2 ~ /^Ready/)}'; then worker_datanode "$w"; n=$((n + 1))
    else bad "$w is not Ready: on that Mac start the VM (limactl list; limactl start <name>)"; fi
  done
  kubectl -n harbortrace rollout status deploy/dashboard --timeout=180s >/dev/null 2>&1 || true
  kubectl -n harbortrace wait --for=condition=Ready pod/kafka-0 pod/mongodb-0 --timeout=180s >/dev/null 2>&1 || true
  sleep 10   # DataNodes need a few heartbeats before check counts them
  check
}

# Buttons on the /cluster page: a small server on this machine's loopback runs the same steps.
step_panel() {
  title "Demo buttons"
  bridge || { echo "  the dashboard does not answer"; return 1; }
  echo "  open $browser_url/cluster  (the buttons appear above the machine cards)"
  open_url "$browser_url/cluster"
  if curl -s -m 2 -o /dev/null http://127.0.0.1:8051/actions; then
    echo "  the buttons are already running (another terminal)"; return 0
  fi
  exec python3 "$here/demo_control.py"
}

step_reset() {
  title "Reset"
  local w
  for w in $(workers); do kubectl uncordon "$w" >/dev/null && echo "  uncordoned $w"; done
  kubectl -n harbortrace get pods --no-headers -o custom-columns=N:.metadata.name | grep '^node-debugger-' \
    | xargs -r kubectl -n harbortrace delete pod --wait=false 2>/dev/null | sed 's/^/  /' || true
  bridge && echo "  dashboard at $browser_url"
}

check() {
  problems=0
  title "Pre-flight check"
  local nodes ready live status app
  nodes="$(kubectl get nodes --no-headers 2>/dev/null | wc -l)"
  ready="$(kubectl get nodes --no-headers 2>/dev/null | awk '$2 == "Ready"' | wc -l)"
  [[ "$nodes" -ge 3 && "$ready" -eq "$nodes" ]] && ok "$ready of $nodes nodes Ready" || bad "$ready of $nodes nodes Ready (Ready,SchedulingDisabled means cordoned: demo.sh reset)"
  live="$(hdfs dfsadmin -report | grep -oP '^Live datanodes \(\K[0-9]+' || echo 0)"
  [[ "$live" -eq "$nodes" ]] && ok "$live DataNodes, one per machine" || bad "$live DataNodes for $nodes machines (start the missing DataNode on its machine)"
  status="$(hdfs fsck "$canonical" | grep -oP 'Status: \K\w+' || echo unknown)"
  [[ "$status" == HEALTHY ]] && ok "demo input HEALTHY" || bad "demo input $status"
  for app in mongodb-0 kafka-0; do
    [[ "$(kubectl -n harbortrace get pod "$app" -o jsonpath='{.status.phase}' 2>/dev/null)" == Running ]] && ok "$app running" || bad "$app not running"
  done
  [[ "$(curl -s -o /dev/null -w '%{http_code}' "$node_url/quality")" == 200 ]] && ok "dashboard answers on the node" || bad "dashboard not answering at $node_url"
  bridge && ok "browser address $browser_url/cluster" || bad "cannot forward the dashboard to $browser_url"
  [[ -x "$SPARK_SUBMIT" ]] && ok "spark-submit $SPARK_SUBMIT" || bad "spark-submit missing: set HARBORTRACE_VENV"
  # A worker can be Ready while its pods cannot reach the cluster network (flannel lost its routes):
  # its executors would then never register. Ask cluster DNS from a short pod on each worker.
  local w dns
  for w in $(workers); do
    # Only Ready workers: on a NotReady one the probe pod would wait for ever (already counted above).
    kubectl get node "$w" --no-headers 2>/dev/null | awk '{exit !($2 ~ /^Ready/)}' || continue
    dns="$(timeout 60 kubectl debug "node/$w" -n harbortrace --image=busybox:1.36 -q --attach=true -i=false -- \
      nslookup -timeout=3 kubernetes.default.svc.cluster.local 10.43.0.10 2>/dev/null | grep -c '^Address: 10\.43\.' || true)"
    [[ "$dns" -ge 1 ]] && ok "cluster network from $w" \
      || bad "pods on $w cannot reach cluster DNS (on $w: sudo systemctl restart k3s-agent)"
  done
  kubectl -n harbortrace get pods --no-headers -o custom-columns=N:.metadata.name | grep '^node-debugger-' \
    | xargs -r kubectl -n harbortrace delete pod --wait=false >/dev/null 2>&1 || true
  [[ "$(kubectl -n harbortrace get pods -l spark-role --field-selector status.phase=Running --no-headers 2>/dev/null | wc -l)" -eq 0 ]] \
    && ok "no Spark job running" || bad "a Spark job is still running"
  if command -v tailscale >/dev/null; then
    # "offline" in tailscale status alone is not reliable (it can mean only the coordination server lost
    # the machine), so a machine counts as off only when its Kubernetes node is NotReady too.
    local down
    down="$(kubectl get nodes --no-headers -o custom-columns='IP:.status.addresses[?(@.type=="InternalIP")].address,S:.status.conditions[?(@.type=="Ready")].status' 2>/dev/null | awk '$2 != "True" {print $1}' | tr '\n' ' ')"
    tailscale status 2>/dev/null | awk -v down=" $down" '$1 ~ /^100\./ && $5 != "-" {
      off = index(down, " " $1 " ") > 0
      printf "  link  %-18s %s\n", $2, (off ? "off (machine or VM not running)" : ($0 ~ /direct/ ? "direct" : ($0 ~ /relay/ ? "relay (slower, still works)" : "unknown")))}'
  fi
  echo
  if (( problems == 0 )); then printf '%sReady for the demo.%s\n' "$bold$green" "$off"; else printf '%s%d problem(s) above.%s\n' "$bold$red" "$problems" "$off"; return 1; fi
}

case "${1:-all}" in
  check) check ;;
  nodes) step_nodes ;;
  hdfs) step_hdfs ;;
  services) step_services ;;
  run) step_run "${2:-3}" "${3:-}" ;;
  lose | failover) step_lose "${2:-}" ;;
  unplug) step_unplug "${2:-}" "${3:-180}" ;;
  cut) step_cut "${2:-}" "${3:-120}" ;;
  dashboard) step_dashboard ;;
  rules) step_rules ;;
  partitions) step_partitions ;;
  reset) step_reset ;;
  panel) step_panel ;;
  start) step_start ;;
  all) step_dashboard; pause; step_nodes; pause; step_hdfs; pause; step_services; pause; step_lose
       echo; echo "  More: demo.sh run 1 | run 2 [worker] | run 3 | unplug [worker] | cut [worker]" ;;
  *) sed -n 4,23p "$0"; exit 2 ;;
esac
