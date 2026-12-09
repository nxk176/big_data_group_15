#!/usr/bin/env bash
set -euo pipefail

# Joins this Linux machine (Ubuntu, or WSL2 with systemd) to the HarborTrace cluster as a worker:
#   deploy/k3s/multinode-worker.sh <worker-join.env from the main machine>
# Run it as a normal user with sudo rights. It
#   1. installs the k3s agent with the label harbortrace.io/role=worker and the taint
#      harbortrace.io/worker=true:NoSchedule, so only Spark executors that tolerate it run here;
#   2. clones the repository at the same path as on the main machine, because Spark pods mount the
#      checkout at that path, and prepares the directory for the Spark image's Python packages;
#   3. installs Java 17 and Hadoop and starts a DataNode that registers with the main NameNode.
# Afterwards, on the main machine: deploy/k3s/multinode-check.sh
join="${1:?usage: $0 <worker-join.env>}"
set +x
# shellcheck disable=SC1090
source "$join"
for name in K3S_URL K3S_TOKEN K3S_VERSION HARBORTRACE_MAIN_IP HARBORTRACE_REPO_PATH HARBORTRACE_MAIN_UID HARBORTRACE_REPO_URL; do
  [[ -n "${!name:-}" ]] || { echo "$name is missing from $join" >&2; exit 1; }
done
[[ "$(uname -s)" == Linux ]] || { echo "the worker must be Linux (Ubuntu, or WSL2 on Windows)" >&2; exit 1; }
[[ "$(ps -p 1 -o comm=)" == systemd ]] || {
  echo "systemd is not PID 1. On WSL2 add '[boot]\\nsystemd=true' to /etc/wsl.conf, run 'wsl --shutdown', reopen" >&2; exit 1; }

worker_ip="${HARBORTRACE_WORKER_IP:-$(tailscale ip -4 2>/dev/null | head -1 || true)}"
if [[ ! "$worker_ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "no address: run 'sudo tailscale up', or set HARBORTRACE_WORKER_IP to the LAN address" >&2
  exit 1
fi
iface="$(ip -4 -o addr show | awk -v ip="$worker_ip" '{split($4, a, "/")} a[1] == ip {print $2; exit}')"
[[ -n "$iface" ]] || { echo "no interface of this machine has $worker_ip" >&2; exit 1; }
for port in 6443; do
  if ! timeout 5 bash -c "echo >/dev/tcp/$HARBORTRACE_MAIN_IP/$port" 2>/dev/null; then
    echo "cannot reach $HARBORTRACE_MAIN_IP:$port: is the main machine on, and its firewall open?" >&2
    exit 1
  fi
done

echo "[1/3] k3s agent $K3S_VERSION, node address $worker_ip ($iface)"
if systemctl is-active --quiet k3s; then
  echo "a k3s server runs on this machine; a worker must not run one" >&2
  exit 1
fi
if ! systemctl is-active --quiet k3s-agent; then
  curl -sfL https://get.k3s.io | INSTALL_K3S_VERSION="$K3S_VERSION" K3S_URL="$K3S_URL" K3S_TOKEN="$K3S_TOKEN" \
    INSTALL_K3S_EXEC="agent --node-ip $worker_ip --flannel-iface $iface --node-label harbortrace.io/role=worker --node-taint harbortrace.io/worker=true:NoSchedule" sh -
fi
systemctl is-active --quiet k3s-agent

echo "[2/3] checkout at $HARBORTRACE_REPO_PATH and Spark Python directory"
if [[ ! -d "$HARBORTRACE_REPO_PATH/.git" ]]; then
  sudo mkdir -p "$(dirname "$HARBORTRACE_REPO_PATH")"
  sudo chown "$(id -u):$(id -g)" "$(dirname "$HARBORTRACE_REPO_PATH")"
  git clone "$HARBORTRACE_REPO_URL" "$HARBORTRACE_REPO_PATH"
fi
if [[ -n "${HARBORTRACE_REPO_REVISION:-}" ]]; then
  git -C "$HARBORTRACE_REPO_PATH" fetch --quiet origin
  if ! git -C "$HARBORTRACE_REPO_PATH" merge-base --is-ancestor "$HARBORTRACE_REPO_REVISION" HEAD 2>/dev/null; then
    echo "note: the worker checkout is not at the main machine's revision $HARBORTRACE_REPO_REVISION; run 'git pull' in $HARBORTRACE_REPO_PATH" >&2
  fi
fi
# Spark pods run as the main machine's user, so the checkout must be readable by every user.
chmod -R a+rX "$HARBORTRACE_REPO_PATH" 2>/dev/null || true
python_deps=/var/lib/harbortrace/spark-python
sudo mkdir -p "$python_deps"
sudo chown "$HARBORTRACE_MAIN_UID" "$python_deps"

echo "[3/3] Java 17, Hadoop and a DataNode for NameNode $HARBORTRACE_MAIN_IP:9000"
if ! compgen -G "/usr/lib/jvm/java-17-openjdk-*/bin/java" >/dev/null; then
  sudo apt-get update -qq
  sudo apt-get install -y -qq openjdk-17-jre-headless
fi
cd "$HARBORTRACE_REPO_PATH"
deploy/native/hdfs-install.sh
conf_line="$(deploy/native/hdfs-cluster-conf.sh "$HARBORTRACE_MAIN_IP")"
export "${conf_line#export }"
HARBORTRACE_HDFS_ROLE=datanode deploy/native/hdfs-start.sh
cat <<DONE

Worker ready: k3s agent and a DataNode at $worker_ip.
Stop later with:  HADOOP_CONF_DIR=${HADOOP_CONF_DIR} deploy/native/hdfs-stop.sh ; sudo systemctl stop k3s-agent
If this is WSL2 with networkingMode=mirrored, allow inbound connections once from an administrator PowerShell:
  Set-NetFirewallHyperVVMSetting -Name '{40E0AC32-46A5-438A-A0B2-2B479E8F2E90}' -DefaultInboundAction Allow
DONE
