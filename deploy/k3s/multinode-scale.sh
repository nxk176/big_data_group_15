#!/usr/bin/env bash
set -euo pipefail

# Does a second and third machine make the batch faster? Runs the same all-port batch on k3s with
# executors on 1, 2, ... all machines (the same executors per machine each time; workers that are not
# used in a run are cordoned for that run) and compares engine time and visits_sha256. Run on the main machine after a passing multinode-check.sh.
#   deploy/k3s/multinode-scale.sh [--days N]       (N consecutive days from 2 January, default 3)
# Settings: SCALE_EXECUTORS_PER_NODE (2), SPARK_EXECUTOR_CORES (2), SPARK_EXECUTOR_MEMORY (2g),
# SCALE_PARTITIONS (64), SCALE_SOURCE (local day-partitioned canonical data to upload when missing).
# The input is copied once to hdfs:///harbortrace/canonical/scale/day=... with replication equal to
# the number of live DataNodes, so every executor can read a local replica. Nothing is overwritten.
# The result is only as good as the network: check that `tailscale status` shows "direct", not "relay".
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$here/../native/env.sh"
days=3
while [[ $# -gt 0 ]]; do
  case "$1" in
    --days) days="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 1 ;;
  esac
done
cd "$project_root"
source_root="${SCALE_SOURCE:-data/week07/canonical-all-by-day}"
per_node="${SCALE_EXECUTORS_PER_NODE:-2}"
partitions="${SCALE_PARTITIONS:-64}"
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
out="$HARBORTRACE_DATA_DIR/k3s/scale-$stamp"
mkdir -p "$out"
summary="$out/summary.txt"
say() { printf '%s\n' "$*" | tee -a "$summary"; }
fail() { say "FAIL: $*"; exit 1; }
hdfs() { "$HADOOP_HOME/bin/hdfs" "$@"; }

export SPARK_SUBMIT="${SPARK_SUBMIT:-$project_root/.venv/bin/spark-submit}"
main_node="$(kubectl get nodes -l harbortrace.io/role=main -o jsonpath='{.items[0].metadata.name}')"
main_ip="$(kubectl get node "$main_node" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
[[ -n "$main_ip" ]] || fail "cannot find the main node address"
nodes="$(kubectl get nodes --no-headers | awk '$2 == "Ready"' | wc -l)"
(( nodes >= 2 )) || fail "need at least two Ready nodes, have $nodes"
say "nodes Ready: $nodes"
kubectl get nodes -o wide | tee -a "$summary"
if command -v tailscale >/dev/null; then
  say "tailscale paths (direct is needed for a fair measurement):"
  tailscale status 2>&1 | tee -a "$summary" || true
fi

live="$(hdfs dfsadmin -report 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p')"
(( live >= 1 )) || fail "no live DataNode"
inputs=()
for i in $(seq 0 $((days - 1))); do
  d="$(date -u -d "2024-01-02 + $i day" +%F)"
  target="/harbortrace/canonical/scale/day=$d"
  if ! hdfs dfs -test -d "$target"; then
    local_dir="$source_root/$d/day=$d"
    [[ -d "$local_dir" ]] || fail "missing local input $local_dir"
    say "uploading $d to $target"
    hdfs dfs -mkdir -p /harbortrace/canonical/scale
    # Copy under a temporary name and rename only when complete: an interrupted copy is never used.
    hdfs dfs -test -d "$target._uploading" && fail "an interrupted upload is left at $target._uploading; remove it first"
    hdfs dfs -put "$local_dir" "$target._uploading"
    hdfs dfs -mv "$target._uploading" "$target"
  fi
  hdfs dfs -setrep -w "$live" "$target" >/dev/null
  inputs+=("hdfs://$main_ip:9000$target")
done
say "input: $days days, replication $live"
hdfs dfs -du -s -h /harbortrace/canonical/scale | tee -a "$summary"

run_once() {
  local label=$1 placement=$2 executors=$3 machines=$4
  local artifact="$HARBORTRACE_DATA_DIR/engine/scale-$stamp-$label"
  say "$label: $executors executors x ${SPARK_EXECUTOR_CORES:-2} cores, placement $placement"
  local start end job sampler
  start=$(date +%s)
  export HARBORTRACE_RUN_ID="scale-$stamp-$label"
  HARBORTRACE_SPARK_NODES="$placement" SPARK_EXECUTORS="$executors" SPARK_EXECUTOR_CORES="${SPARK_EXECUTOR_CORES:-2}" \
    "$here/spark-submit.sh" scripts/engine_batch.py ${HARBORTRACE_SPARK_UI:+--spark-ui} --real --run-id "scale-$days-days" --ports all \
      --input "${inputs[@]}" --output "$artifact" --partitions "$partitions" \
      >"$out/$label.log" 2>&1 &
  job=$!
  # Sample the executors while the job runs: after it ends Kubernetes deletes them.
  ( while kill -0 "$job" 2>/dev/null; do
      kubectl -n harbortrace get pods -l "spark-role=executor,harbortrace-run=$HARBORTRACE_RUN_ID" --field-selector status.phase=Running \
        -o custom-columns=POD:.metadata.name,NODE:.spec.nodeName --no-headers 2>/dev/null \
        | sed "s/^/$(( $(date +%s) - start )) /"
      sleep 2
    done ) >"$out/$label-executors.txt" &
  sampler=$!
  wait "$job" || { wait "$sampler" 2>/dev/null || true; fail "$label batch failed, see $out/$label.log"; }
  wait "$sampler" 2>/dev/null || true
  end=$(date +%s)
  # Evidence that the work really ran on $machines machines at the same time: the largest number of
  # distinct nodes with a running executor in one sample, and the executors per node in that sample.
  local best per_node_seen
  best="$(awk '{print $1, $3}' "$out/$label-executors.txt" | sort -u | awk '{n[$1]++} END {m = 0; for (t in n) if (n[t] > m) m = n[t]; print m}')"
  per_node_seen="$(awk '{nodes[$1] = nodes[$1] " " $3; c[$1]++} END {
      best = ""; bn = -1; bc = -1
      for (t in nodes) { split(nodes[t], a, " "); delete u; k = 0; for (i in a) if (!(a[i] in u)) { u[a[i]]; k++ }
        if (k > bn || (k == bn && c[t] > bc)) { bn = k; bc = c[t]; best = t } }
      n = split(nodes[best], a, " "); for (i = 1; i <= n; i++) e[a[i]]++
      for (x in e) printf "%s=%d ", x, e[x] }' "$out/$label-executors.txt")"
  say "$label: executors per node at the busiest moment: ${per_node_seen:-none seen}; at most $best node(s) at the same time"
  [[ "$best" -eq "$machines" ]] || fail "$label: executors ran on at most $best node(s) at once, expected $machines; see $out/$label-executors.txt"
  local elapsed sha
  elapsed=$(python3 -c "import json;print(json.load(open('$artifact/manifest.json'))['source']['engine']['elapsed_seconds'])")
  sha=$(python3 -c "import json;print(json.load(open('$artifact/manifest.json'))['visits_sha256'])")
  say "$label: engine ${elapsed} s, wall $((end - start)) s, visits_sha256 $sha"
  printf '%s %s %s\n' "$label" "$elapsed" "$sha" >>"$out/results.txt"
}

workers=($(kubectl get nodes -l harbortrace.io/role=worker -o jsonpath='{.items[*].metadata.name}'))
uncordon_all() { local u; for u in "${workers[@]}"; do kubectl uncordon "$u" >/dev/null 2>&1 || true; done; }
trap uncordon_all EXIT

run_once 1-machine main "$per_node" 1
for (( k = 2; k <= nodes; k++ )); do
  uncordon_all
  for (( i = k - 1; i < ${#workers[@]}; i++ )); do kubectl cordon "${workers[$i]}" >/dev/null; done
  run_once "$k-machines" all "$((per_node * k))" "$k"
done
# SCALE_EACH_WORKER=1: the main machine with each worker alone, to see whether one worker slows the cluster.
if [[ "${SCALE_EACH_WORKER:-0}" == 1 ]]; then
  for w in "${workers[@]}"; do
    uncordon_all
    for other in "${workers[@]}"; do [[ "$other" == "$w" ]] || kubectl cordon "$other" >/dev/null; done
    run_once "2-machines-main-$w" all "$((per_node * 2))" 2
  done
fi
uncordon_all

read -r _ t1 h1 < <(sed -n 1p "$out/results.txt")
say ""
say "run                               engine_s  speed-up  same visits"
while read -r label tk hk; do
  same=no; [[ "$hk" == "$h1" ]] && same=yes
  say "$(printf '%-33s %8s  %7sx  %s' "$label" "$tk" "$(python3 -c "print(round($t1 / $tk, 2))")" "$same")"
  [[ "$hk" == "$h1" ]] || fail "visits differ with $label"
done <"$out/results.txt"
say "PASS: evidence in $out"
