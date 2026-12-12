#!/usr/bin/env bash
set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
data_dir="$HARBORTRACE_DATA_DIR"
export HADOOP_HEAPSIZE_MAX=512m
pid_dir="$data_dir/run"
log_dir="$data_dir/logs/native"
name_dir="$data_dir/hdfs/name"
mkdir -p "$pid_dir" "$log_dir" "$name_dir" "$data_dir/hdfs/datanode"
test -x "$HADOOP_HOME/bin/hdfs"

# HARBORTRACE_HDFS_ROLE=datanode starts only DataNodes, on a worker machine whose configuration
# (hdfs-cluster-conf.sh) points at the NameNode of the main machine.
role="${HARBORTRACE_HDFS_ROLE:-all}"
if [[ "$role" == all && ! -f "$name_dir/current/VERSION" ]]; then
  if [[ "${1:-}" != "--init-empty" ]]; then
    echo "No HarborTrace NameNode namespace; pass --init-empty only for a new, empty project store" >&2
    exit 1
  fi
  if [[ -n "$(find "$name_dir" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
    echo "Existing unrecognized NameNode data; refusing to format" >&2
    exit 1
  fi
  if [[ -n "$(find "$data_dir/hdfs/datanode" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
    echo "Existing DataNode data without a recognized NameNode; refusing to format" >&2
    exit 1
  fi
  "$HADOOP_HOME/bin/hdfs" namenode -format -nonInteractive -clusterId harbortrace-local-1 >"$log_dir/namenode-format.log" 2>&1
fi

start_owned() {
  local label="$1" expected="$2" ports="$3" service="$4"
  local pid_file="$pid_dir/$label.pid" pid port
  if [[ -f "$pid_file" ]]; then
    pid="$(cat "$pid_file")"
    if [[ "$pid" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null; then
      if ps -p "$pid" -o args= | grep -Fq "$expected"; then
        printf '%-10s already running on %s (ports %s), PID %s\n' "$label" "$(hostname)" "$ports" "$pid"
        return
      fi
      echo "PID file $pid_file points to another process; refusing to replace it" >&2
      exit 1
    fi
  fi
  for port in $ports; do
    if timeout 2 bash -c "echo >/dev/tcp/127.0.0.1/$port" >/dev/null 2>&1; then
      echo "Port $port is occupied; refusing to start $label" >&2
      exit 1
    fi
  done
  nohup "$HADOOP_HOME/bin/hdfs" "$service" >>"$log_dir/$label.log" 2>&1 </dev/null &
  pid=$!
  printf '%s\n' "$pid" >"$pid_file"
  sleep 3
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "$label exited; inspect $log_dir/$label.log" >&2
    exit 1
  fi
  printf 'Started %-10s on %s (ports %s), PID %s\n' "$label" "$(hostname)" "$ports" "$pid"
}

if [[ "$role" == all ]]; then
  start_owned namenode 'org.apache.hadoop.hdfs.server.namenode.NameNode' '9000 9870' namenode
fi
start_owned datanode 'org.apache.hadoop.hdfs.server.datanode.DataNode' '9866 9864 9867' datanode

# HARBORTRACE_DATANODES=N starts N-1 more DataNodes on this host, each with its own storage
# directory and ports (+10 per node), so replication > 1 and block placement can be exercised
# before worker machines exist. They share one disk and host: no protection against host loss.
datanodes="${HARBORTRACE_DATANODES:-1}"
for ((index = 2; index <= datanodes; index++)); do
  offset=$((10 * (index - 1)))
  conf="$data_dir/hdfs/conf-datanode$index"
  mkdir -p "$conf" "$data_dir/hdfs/datanode$index"
  cp "$HADOOP_CONF_DIR/core-site.xml" "$deploy_dir/log4j.properties" "$conf/"
  sed -e "s#/hdfs/datanode<#/hdfs/datanode$index<#" \
      -e "s#:9866<#:$((9866 + offset))<#" \
      -e "s#:9864<#:$((9864 + offset))<#" \
      -e "s#:9867<#:$((9867 + offset))<#" \
      "$HADOOP_CONF_DIR/hdfs-site.xml" >"$conf/hdfs-site.xml"
  # Hadoop's launcher keeps its own per-role PID file; each extra DataNode needs a separate one.
  shared_conf="$HADOOP_CONF_DIR" shared_pid_dir="${HADOOP_PID_DIR:-}"
  export HADOOP_CONF_DIR="$conf" HADOOP_PID_DIR="$pid_dir/hadoop-datanode$index"
  start_owned "datanode$index" 'org.apache.hadoop.hdfs.server.datanode.DataNode' \
    "$((9866 + offset)) $((9864 + offset)) $((9867 + offset))" datanode
  export HADOOP_CONF_DIR="$shared_conf" HADOOP_PID_DIR="$shared_pid_dir"
done
case "${HARBORTRACE_HDFS_ROLE:-all}" in
  datanode) echo "This machine stores HDFS blocks; it registers with the NameNode in $(grep -o 'hdfs://[^<]*' "${HADOOP_CONF_DIR:-$HADOOP_HOME/etc/hadoop}/core-site.xml" 2>/dev/null | head -1)." ;;
  *) echo "NameNode: metadata and block map (RPC 9000, web http://$(hostname):9870). DataNode(s) on this machine: block storage. Check all machines: hdfs dfsadmin -report" ;;
esac
