#!/usr/bin/env bash
set -euo pipefail

# Makes this k3s server the main node of a cluster that other machines can join.
#   deploy/k3s/multinode-server.sh [<main-ip>]
# <main-ip>: the address the workers reach, by default this machine's Tailscale IPv4 address.
# Needs sudo. It rewrites /etc/rancher/k3s/config.yaml (node address, flannel interface, the
# address in the API certificate) and restarts k3s; pods, volumes and data are kept.
# It writes data/k3s/worker-join.env (mode 600): the join token, the main address and the checkout
# path. Send that file privately to the worker's owner: the token lets a machine join the cluster.
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$here/../native/env.sh"
main_ip="${1:-$(tailscale ip -4 2>/dev/null | head -1 || true)}"
if [[ ! "$main_ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "no address: run 'sudo tailscale up' first, or pass the LAN address: $0 <main-ip>" >&2
  exit 1
fi
iface="$(ip -4 -o addr show | awk -v ip="$main_ip" '{split($4, a, "/")} a[1] == ip {print $2; exit}')"
if [[ -z "$iface" ]]; then
  echo "no interface of this machine has $main_ip" >&2
  exit 1
fi
systemctl is-active --quiet k3s || { echo "k3s is not running: sudo systemctl start k3s" >&2; exit 1; }

config="$(mktemp)"
cat >"$config" <<CONFIG
# Written by deploy/k3s/multinode-server.sh
node-ip: $main_ip
advertise-address: $main_ip
tls-san:
  - $main_ip
flannel-iface: $iface
CONFIG
if ! sudo cmp -s "$config" /etc/rancher/k3s/config.yaml 2>/dev/null; then
  if sudo test -f /etc/rancher/k3s/config.yaml && ! sudo test -f /etc/rancher/k3s/config.yaml.before-multinode; then  # keep the first backup
    sudo cp /etc/rancher/k3s/config.yaml "/etc/rancher/k3s/config.yaml.before-multinode"
  fi
  sudo install -m 644 "$config" /etc/rancher/k3s/config.yaml
  sudo systemctl restart k3s
fi
rm -f "$config"

node="$(hostname | tr '[:upper:]' '[:lower:]')"
for _ in {1..90}; do
  if kubectl get node "$node" 2>/dev/null | grep -q " Ready "; then
    break
  fi
  sleep 2
done
kubectl get node "$node" | grep -q " Ready " || { echo "node $node is not Ready; see 'sudo journalctl -u k3s'" >&2; exit 1; }
kubectl label node "$node" harbortrace.io/role=main --overwrite >/dev/null
actual_ip="$(kubectl get node "$node" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
if [[ "$actual_ip" != "$main_ip" ]]; then
  echo "node $node still reports $actual_ip instead of $main_ip" >&2
  exit 1
fi

join="$HARBORTRACE_DATA_DIR/k3s/worker-join.env"
mkdir -p "$(dirname "$join")"
token="$(sudo cat /var/lib/rancher/k3s/server/node-token)"
(umask 077; cat >"$join" <<JOIN
# Join file for a HarborTrace worker. Secret: it contains the cluster join token.
# On the worker: deploy/k3s/multinode-worker.sh <this file>
K3S_URL=https://$main_ip:6443
K3S_TOKEN=$token
K3S_VERSION=$(k3s --version | awk 'NR == 1 {print $3}')
HARBORTRACE_MAIN_IP=$main_ip
HARBORTRACE_REPO_PATH=$project_root
HARBORTRACE_MAIN_UID=$(id -u)
HARBORTRACE_REPO_URL=$(git -C "$project_root" remote get-url origin)
HARBORTRACE_REPO_REVISION=$(git -C "$project_root" rev-parse HEAD)
JOIN
)
kubectl get nodes -o wide
printf '\nMain node %s at %s (interface %s).\nWorker join file: %s (keep it private)\n' "$node" "$main_ip" "$iface" "$join"
