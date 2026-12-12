#!/usr/bin/env bash
set -euo pipefail

# Loses a worker in the middle of a multi-node batch run and checks that the result does not change.
# This is what a cluster gives that one machine cannot: the job survives the loss of a machine.
# Run on the main machine after a passing deploy/k3s/multinode-check.sh (which places a replica of
# the check data on every DataNode):
#   deploy/k3s/multinode-failover.sh [--worker <node>] [--mode pod|machine]
#       [--canonical <hdfs dir> --reference <single-node artifact> --ports all] [--unplug <seconds>]
# --unplug N (machine mode): instead of asking someone to switch the worker off, cut it off the
#   network for N seconds with deploy/k3s/node-unplug.sh; it comes back by itself.
# The machine mode needs a job longer than about a minute (NotReady takes 40-60 s), e.g.
#   --canonical /harbortrace/canonical/scale --reference data/engine/<scale run>-1-machine --ports all
# --mode pod (default): once an executor runs on the worker, the worker is cordoned and its executor
#   pods are deleted at once, as if the machine had died; Spark must ask Kubernetes for a
#   replacement executor and recompute the lost tasks on the remaining nodes.
# --mode machine: the script tells you when to switch the worker machine off (for example
#   `limactl stop hb-worker` on the Mac) and waits for the node to become NotReady; this also
#   removes the worker's DataNode, so the remaining replicas must serve its blocks.
# Writes data/k3s/failover-<date>/ and uncordons the worker at the end. The output must have the
# same visits_sha256 as the single-node reference.
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$here/../native/env.sh"
canonical=/harbortrace/canonical/k3s-check-20261203
reference=data/engine/k3s-check-20261203
run_id=k3s-check-20261203
worker=""
mode=pod
unplug=""
ports="4120 4110"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --worker) worker="$2"; shift 2 ;;
    --mode) mode="$2"; shift 2 ;;
    --unplug) unplug="$2"; shift 2 ;;   # machine mode: cut the worker off for N s with node-unplug.sh
    --canonical) canonical="$2"; shift 2 ;;
    --reference) reference="$2"; shift 2 ;;
    --ports) ports="$2"; shift 2 ;;   # e.g. --ports all
    *) echo "unknown argument: $1" >&2; exit 1 ;;
  esac
done
[[ "$mode" == pod || "$mode" == machine ]] || { echo "--mode must be pod or machine" >&2; exit 1; }
cd "$project_root"
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
out="$HARBORTRACE_DATA_DIR/k3s/failover-$stamp"
mkdir -p "$out"
summary="$out/summary.txt"
say() { printf '%s\n' "$*" | tee -a "$summary"; }
fail() { say "FAIL: $*"; exit 1; }
hdfs() { "$HADOOP_HOME/bin/hdfs" "$@"; }
sha_of() { sha256sum | cut -d' ' -f1; }

main_node="$(kubectl get nodes -l harbortrace.io/role=main -o jsonpath='{.items[0].metadata.name}')"
main_ip="$(kubectl get node "$main_node" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
[[ -n "$worker" ]] || worker="$(kubectl get nodes -l harbortrace.io/role=worker -o jsonpath='{.items[0].metadata.name}')"
[[ -n "$worker" ]] || fail "no worker node"
# Only Ready nodes count: a switched-off worker is tainted by Kubernetes and gets no executor.
nodes="$(kubectl get nodes --no-headers | awk '$2 == "Ready"' | wc -l)"
say "HarborTrace failover check $stamp, revision $(git rev-parse --short HEAD), mode $mode, worker to lose: $worker"
kubectl get nodes -o wide -L harbortrace.io/role | tee -a "$summary"
# The main machine and the worker to lose must be Ready (and not cordoned); another worker may be off.
for n in "$main_node" "$worker"; do
  kubectl get node "$n" --no-headers | awk '{exit !($2 == "Ready")}' || fail "$n is not Ready before the test"
done
restore() { kubectl uncordon "$worker" >/dev/null 2>&1 || true; }
trap restore EXIT

say ""
say "1. Replicas of the input before the loss"
hdfs fsck "$canonical" -files -blocks -locations >"$out/fsck-before.txt" 2>/dev/null || true
say "  $(grep -c 'len=' "$out/fsck-before.txt" || true) blocks; $(grep -E 'Average block replication' "$out/fsck-before.txt" | tr -s ' ')"

say ""
say "2. Batch engine with executors on all $nodes nodes; lose $worker while it works"
run_out="$HARBORTRACE_DATA_DIR/engine/failover-$stamp"
export HARBORTRACE_RUN_ID="failover-$stamp"   # label of this job's pods; other Spark jobs are ignored
others="$(kubectl -n harbortrace get pods -l spark-role --field-selector status.phase=Running --no-headers 2>/dev/null | wc -l)"
[[ "$others" -eq 0 ]] || fail "$others Spark pod(s) of another job are running; wait for them to finish"
export SPARK_SUBMIT="${SPARK_SUBMIT:-$project_root/.venv/bin/spark-submit}"
kubectl -n harbortrace get pods -l "spark-role=executor,harbortrace-run=$HARBORTRACE_RUN_ID" -o wide -w --no-headers \
  | while read -r line; do printf '%s %s\n' "$(date -u +%H:%M:%S)" "$line"; done >"$out/executors.txt" 2>&1 &
watcher=$!
# The watcher is a pipeline; killing the subshell leaves kubectl running and holding our output open.
stop_watcher() { kill "$watcher" 2>/dev/null || true; pkill -f "kubectl.*harbortrace-run=$HARBORTRACE_RUN_ID" 2>/dev/null || true; }
start=$(date +%s)
HARBORTRACE_SPARK_NODES=all SPARK_EXECUTORS="${SPARK_EXECUTORS:-$nodes}" SPARK_EXECUTOR_CORES="${SPARK_EXECUTOR_CORES:-2}" \
  "$here/spark-submit.sh" scripts/engine_batch.py ${HARBORTRACE_SPARK_UI:+--spark-ui} --real --run-id "$run_id" --ports $ports \
  --input "hdfs://$main_ip:9000$canonical" --output "$run_out" --partitions "${PARTITIONS:-16}" >"$out/batch.log" 2>&1 &
job=$!

# Timeline for the report: every 2 s, the Ready nodes, the running executors (all and on the
# worker) and whether the job is still running. timeline.csv is plotted as the failover figure.
echo "t_seconds,ready_nodes,executors_running,executors_on_worker,job_running,executor_nodes" >"$out/timeline.csv"
(
  while kill -0 "$job" 2>/dev/null; do
    now=$(( $(date +%s) - start ))
    ready="$(kubectl get nodes --no-headers 2>/dev/null | awk '$2 == "Ready"' | wc -l)"
    placed="$(kubectl -n harbortrace get pods -l "spark-role=executor,harbortrace-run=$HARBORTRACE_RUN_ID" --field-selector status.phase=Running \
      -o custom-columns=NODE:.spec.nodeName --no-headers 2>/dev/null)"
    running="$(grep -c . <<<"$placed" || true)"
    on_worker="$(grep -cx "$worker" <<<"$placed" || true)"
    echo "$now,$ready,$running,$on_worker,1,$(sort <<<"$placed" | tr '\n' ';')" >>"$out/timeline.csv"
    sleep 2
  done
  echo "$(( $(date +%s) - start )),,,,0," >>"$out/timeline.csv"
) &
sampler=$!

worker_ip="$(kubectl get node "$worker" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
# Tasks running or finished on the worker's executors, from the driver's REST API (0 when it is off).
worker_tasks() {
  python3 - "$main_ip" "$worker_ip" <<'PY' 2>/dev/null || echo 0
import json, sys, urllib.request
base = f"http://{sys.argv[1]}:4040/api/v1/applications"
get = lambda url: json.load(urllib.request.urlopen(url, timeout=2))
app = get(base)[0]["id"]
print(sum(e["completedTasks"] + e["activeTasks"] for e in get(f"{base}/{app}/executors")
          if e["hostPort"].rsplit(":", 1)[0] == sys.argv[2]))
PY
}

# Wait until an executor runs on the worker, give it a few seconds to take tasks, then lose it.
lost_at=""
for _ in $(seq 1 180); do
  if ! kill -0 "$job" 2>/dev/null; then break; fi
  victims="$(kubectl -n harbortrace get pods -l "spark-role=executor,harbortrace-run=$HARBORTRACE_RUN_ID" --field-selector "spec.nodeName=$worker,status.phase=Running" -o name 2>/dev/null)"
  if [[ -n "$victims" ]]; then
    if [[ -n "${HARBORTRACE_SPARK_UI:-}" ]]; then
      # With the driver's UI on, wait until the worker's executor is running or has finished tasks,
      # so the loss takes real work with it (a pod can be Running before its executor registers).
      for _ in $(seq 1 60); do
        kill -0 "$job" 2>/dev/null || break
        (( $(worker_tasks) > 0 )) && break
        sleep 1
      done
      sleep "${LOSE_AFTER:-2}"
    else
      sleep "${LOSE_AFTER:-5}"
    fi
    # The loss only counts if the job is still running when it happens.
    kill -0 "$job" 2>/dev/null || break
    lost_at=$(( $(date +%s) - start ))
    asked_at=$lost_at   # the moment we act; in machine mode the loss counts from NotReady
    if [[ "$mode" == pod ]]; then
      kubectl cordon "$worker" >/dev/null
      victims="$(kubectl -n harbortrace get pods -l "spark-role=executor,harbortrace-run=$HARBORTRACE_RUN_ID" --field-selector "spec.nodeName=$worker,status.phase=Running" -o name 2>/dev/null)"
      [[ -n "$victims" ]] || { lost_at=""; kubectl uncordon "$worker" >/dev/null; break; }
      kubectl -n harbortrace delete $victims --grace-period=0 --force >"$out/delete.log" 2>&1 \
        || { stop_watcher; fail "could not delete the executor(s) on $worker, see $out/delete.log"; }
      say "  t=${lost_at}s: cordoned $worker and killed its executor(s): $(tr '\n' ' ' <<<"$victims")"
    else
      if [[ -n "$unplug" ]]; then
        say "  t=${lost_at}s: cutting $worker off the network for $unplug s (deploy/k3s/node-unplug.sh)"
        "$here/node-unplug.sh" "$worker" "$unplug" | tee -a "$summary"
      else
        say "  t=${lost_at}s: SWITCH THE WORKER MACHINE OFF NOW (e.g. limactl stop hb-worker)"
      fi
      down=""
      for _ in $(seq 1 120); do
        kubectl get node "$worker" --no-headers | grep -q " NotReady " && { down=1; break; }
        sleep 2
      done
      [[ -n "$down" ]] || { stop_watcher; fail "$worker never became NotReady; the machine was not lost"; }
      lost_at=$(( $(date +%s) - start ))
      say "  t=${lost_at}s: $worker is NotReady (switch-off asked at ${asked_at} s); recovery is measured from here"
    fi
    kill -0 "$job" 2>/dev/null || { stop_watcher; wait "$job" || true; fail "the job ended before the loss took effect; raise PARTITIONS or set LOSE_AFTER=0"; }
    say "  t=$(( $(date +%s) - start ))s: the job is still running after the loss"
    break
  fi
  sleep 1
done
[[ -n "$lost_at" ]] || { stop_watcher; wait "$job" || true; fail "no executor ran on $worker before the job ended; raise PARTITIONS or LOSE_AFTER=0"; }
wait "$job" || { stop_watcher; fail "the batch failed after the loss, see $out/batch.log"; }
elapsed=$(( $(date +%s) - start ))
stop_watcher
wait "$sampler" 2>/dev/null || true
# First moment after the loss when the executor count is back to what it was before it.
# Executors in the last sample before we acted (in machine mode some may already be gone at NotReady).
before="$(awk -F, -v l="$asked_at" 'NR > 1 && $1 < l && $3 != "" {n = $3} END {print n + 0}' "$out/timeline.csv")"
samples_after="$(awk -F, -v l="$lost_at" 'NR > 1 && $1 > l && $3 != ""' "$out/timeline.csv" | wc -l)"
back_at=""
if (( before > 0 )); then
  back_at="$(awk -F, -v l="$lost_at" -v b="$before" 'NR > 1 && $1 > l && $3 != "" && $3 >= b && $4 == 0 {print $1; exit}' "$out/timeline.csv")"
fi

say "  executors seen (time, pod, ready, phase, restarts, age, ip, node):"
awk '{print "   ", $0}' "$out/executors.txt" | sort -u -k2,2 -k4,4 | tee -a "$summary" >/dev/null
nodes_after="$(awk -F, -v l="$lost_at" -v w="$worker" 'NR > 1 && $1 > l && $5 == 1 {n = split($6, a, ";"); for (i = 1; i <= n; i++) if (a[i] != "" && a[i] != w) print a[i]}' "$out/timeline.csv" | sort -u | tr '\n' ' ')"
say "  executors running on other nodes after the loss: $nodes_after"
say "  total time: ${elapsed} s (loss at ${lost_at} s)"
if (( before == 0 )); then
  say "  no executor sample before the loss; recovery time not measured (the result check below still applies)"
elif [[ -n "$back_at" ]]; then
  say "  executors back to $before on the remaining nodes at ${back_at} s: $(( back_at - lost_at )) s after the loss"
elif (( samples_after == 0 )); then
  say "  no executor sample after the loss; recovery not observed (the result check below still applies)"
else
  say "  executors did not return to $before before the job finished; the job completed with the remaining executors"
fi
say "  timeline: $out/timeline.csv"

say ""
say "3. Result against the single-node reference"
got="$(sha_of <"$run_out/visits.jsonl")"
want="$(sha_of <"$reference/visits.jsonl")"
say "  visits_sha256 with a lost worker: $got"
say "  visits_sha256 single node:        $want"
[[ "$got" == "$want" ]] || fail "the result changed after losing $worker"

say ""
say "4. Replicas of the input after the loss"
hdfs fsck "$canonical" -files -blocks -locations >"$out/fsck-after.txt" 2>/dev/null || true
say "  $(grep -E 'Status:' "$out/fsck-after.txt" | head -1 | tr -s ' '); $(grep -E 'Missing blocks:|Under-replicated blocks:' "$out/fsck-after.txt" | tr -s ' ' | tr '\n' ' ')"

say ""
say "PASS: lost $worker at ${lost_at} s ($mode); the job finished in ${elapsed} s with the same visits as one node."
say "Evidence: $out"
