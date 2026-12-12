#!/usr/bin/env bash
set -euo pipefail

# Checks and records a multi-node run, on the main machine, after multinode-server.sh, a worker's
# multinode-worker.sh, and HDFS started with the cluster configuration:
#   export HADOOP_CONF_DIR=$(deploy/native/hdfs-cluster-conf.sh <main-ip> | cut -d= -f2)
#   deploy/native/hdfs-start.sh   (one DataNode per machine)
#   deploy/k3s/multinode-check.sh [--canonical /harbortrace/canonical/<run>] [--reference data/engine/<run>] [--run-id <run>]
# Steps: nodes and labels; cluster network from the worker (DNS, NameNode); Spark Python packages
# on the worker; a third HDFS replica of the canonical data placed on the worker; the batch engine
# with executors on every node, compared by visits_sha256 with the single-node reference artifact.
# Writes data/k3s/multinode-<date>/ (summary.txt and the logs). Changes nothing else, apart from the
# canonical data's replication (raised to 3) and new output under data/engine/.
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$here/../native/env.sh"
canonical=/harbortrace/canonical/k3s-check-20261203
reference=data/engine/k3s-check-20261203
run_id=k3s-check-20261203
while [[ $# -gt 0 ]]; do
  case "$1" in
    --canonical) canonical="$2"; shift 2 ;;
    --reference) reference="$2"; shift 2 ;;
    --run-id) run_id="$2"; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 1 ;;
  esac
done
cd "$project_root"
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
out="$HARBORTRACE_DATA_DIR/k3s/multinode-$stamp"
mkdir -p "$out"
summary="$out/summary.txt"
say() { printf '%s\n' "$*" | tee -a "$summary"; }
fail() { say "FAIL: $*"; exit 1; }
hdfs() { "$HADOOP_HOME/bin/hdfs" "$@"; }

say "HarborTrace multi-node check $stamp, revision $(git rev-parse --short HEAD)"
main_node="$(kubectl get nodes -l harbortrace.io/role=main -o jsonpath='{.items[0].metadata.name}')"
[[ -n "$main_node" ]] || fail "no node labelled harbortrace.io/role=main: run deploy/k3s/multinode-server.sh"
main_ip="$(kubectl get node "$main_node" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
workers="$(kubectl get nodes -l harbortrace.io/role=worker -o jsonpath='{.items[*].metadata.name}')"
[[ -n "$workers" ]] || fail "no worker node: run deploy/k3s/multinode-worker.sh on the second machine"
kubectl get nodes -o wide -L harbortrace.io/role | tee -a "$summary"
if kubectl get nodes --no-headers | grep -v " Ready "; then
  fail "a node is not Ready"
fi

say ""
say "1. Cluster network seen from each worker"
for worker in $workers; do
  pod="netcheck-$worker"
  kubectl -n harbortrace delete pod "$pod" --ignore-not-found >/dev/null
  kubectl -n harbortrace run "$pod" --restart=Never --image=busybox:1.36 --overrides="{\"spec\": {
      \"nodeName\": \"$worker\", \"tolerations\": [{\"key\": \"harbortrace.io/worker\", \"operator\": \"Exists\"}]}}" \
    --command -- sh -c "nslookup kubernetes.default.svc.cluster.local >/dev/null && echo dns-ok; nc -z -w 5 $main_ip 9000 && echo namenode-ok; nc -z -w 5 $main_ip 6443 && echo apiserver-ok" >/dev/null
  kubectl -n harbortrace wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$pod" --timeout=300s >/dev/null || true
  result="$(kubectl -n harbortrace logs "$pod" 2>&1 | tr '\n' ' ')"
  kubectl -n harbortrace delete pod "$pod" --ignore-not-found >/dev/null
  say "  $worker: $result"
  [[ "$result" == *dns-ok*namenode-ok*apiserver-ok* ]] || fail "$worker cannot reach the cluster DNS, the NameNode or the API server"
done

say ""
say "2. Spark Python packages on the workers"
for worker in $workers; do
  HARBORTRACE_DEPS_NODE="$worker" "$here/spark-python-deps.sh" >"$out/python-deps.log" 2>&1 || fail "see $out/python-deps.log"
done
tail -1 "$out/python-deps.log" | tee -a "$summary"

say ""
say "3. HDFS DataNodes and block placement"
hdfs dfsadmin -report 2>/dev/null | grep -E "^Live datanodes|^Name:" | tee -a "$summary"
for worker in $workers; do
  worker_ip="$(kubectl get node "$worker" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
  hdfs dfsadmin -report 2>/dev/null | grep -q "^Name: $worker_ip:" || fail "no DataNode of $worker ($worker_ip) is live"
done
# One replica per live DataNode, so every worker holds every block whatever the number of workers.
replication="$(hdfs dfsadmin -report 2>/dev/null | sed -n "s/^Live datanodes (\([0-9]*\)).*/\1/p")"
hdfs dfs -setrep -w "$replication" "$canonical" >"$out/setrep.log" 2>&1 || fail "see $out/setrep.log"
hdfs fsck "$canonical" -files -blocks -locations >"$out/fsck.txt" 2>/dev/null || true
blocks="$(grep -c 'len=' "$out/fsck.txt" || true)"
say "  $canonical: $blocks blocks, replication $replication; $(grep -E 'Status:' "$out/fsck.txt" | head -1 | tr -s ' ')"
for worker in $workers; do
  worker_ip="$(kubectl get node "$worker" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
  on_worker="$(grep 'len=' "$out/fsck.txt" | grep -c "$worker_ip:" || true)"
  say "  blocks with a replica on $worker ($worker_ip): $on_worker of $blocks"
  [[ "$on_worker" -eq "$blocks" && "$blocks" -gt 0 ]] || fail "not every block has a replica on $worker"
done

say ""
say "4. Batch engine with executors on every node"
export SPARK_SUBMIT="${SPARK_SUBMIT:-$project_root/.venv/bin/spark-submit}"
run_out="$HARBORTRACE_DATA_DIR/engine/multinode-$stamp"
export HARBORTRACE_RUN_ID="multinode-$stamp"   # only the executors of this job are counted
expected="$(kubectl get nodes --no-headers | awk '$2 == "Ready" {print $1}' | sort | tr '\n' ' ')"
kubectl -n harbortrace get pods -l "spark-role=executor,harbortrace-run=$HARBORTRACE_RUN_ID" -o wide -w --no-headers >"$out/executors.txt" 2>&1 &
watcher=$!
start=$(date +%s)
HARBORTRACE_SPARK_NODES=all SPARK_EXECUTORS="${SPARK_EXECUTORS:-$(kubectl get nodes --no-headers | wc -l)}" SPARK_EXECUTOR_CORES="${SPARK_EXECUTOR_CORES:-2}" \
  "$here/spark-submit.sh" scripts/engine_batch.py ${HARBORTRACE_SPARK_UI:+--spark-ui} --real --run-id "$run_id" --ports 4120 4110 \
  --input "hdfs://$main_ip:9000$canonical" --output "$run_out" --partitions 4 >"$out/batch.log" 2>&1 \
  || { kill "$watcher" 2>/dev/null || true; fail "batch failed, see $out/batch.log"; }
elapsed=$(( $(date +%s) - start ))
kill "$watcher" 2>/dev/null || true
nodes_used="$(awk '$3 == "Running" {print $7}' "$out/executors.txt" | sort -u | tr '\n' ' ')"
say "  executors ran on: $nodes_used"
say "  Ready nodes:       $expected"
say "  time: ${elapsed} s"
missing="$(comm -23 <(tr ' ' '\n' <<<"$expected" | grep . | sort) <(tr ' ' '\n' <<<"$nodes_used" | grep . | sort -u) | tr '\n' ' ')"
[[ -z "$missing" && "$(wc -w <<<"$expected")" -ge 2 ]] || fail "no executor ran on: ${missing:-(fewer than two Ready nodes)}"
got="$(sha_of 256 <"$run_out/visits.jsonl")"
want="$(sha_of 256 <"$reference/visits.jsonl")"
say "  visits_sha256 multi-node:  $got"
say "  visits_sha256 single node: $want"
[[ "$got" == "$want" ]] || fail "the multi-node artifact differs from the single-node reference"

say ""
say "PASS: $(wc -w <<<"$workers") worker(s); executors on $(wc -w <<<"$nodes_used") nodes; every block replicated to the workers; same visits as one node."
say "Evidence: $out"
