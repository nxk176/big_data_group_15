#!/usr/bin/env bash
set -euo pipefail

# Gives Tailscale a direct path to a worker VM behind Lima's user-mode network on the current LAN.
#   deploy/k3s/worker-direct.sh <worker node> [mac port]      (default 41642)
# Such a VM sits behind its Mac's NAT, so other machines can only reach it through a relay. The Mac
# forwards a UDP port (Lima portForwards: hostPort <mac port> -> guestPort 41641), and tailscaled in
# the VM advertises <Mac LAN address>:<mac port> through TS_DEBUG_PRETENDPOINT. When the Mac gets a new
# LAN address (another Wi-Fi, or a new lease on the hotspot) the advertised address is stale. This
# script learns the Mac's current LAN address by sending one UDP packet from the VM to this machine,
# rewrites that one line in /etc/default/tailscaled (backed up first), restarts tailscaled and then the
# k3s agent (flannel loses its routes when tailscale0 goes away) and waits for a direct path.
# A VM on Lima's vzNAT network does not need this.
worker="${1:?usage: $0 <worker node> [mac port]}"
mac_port="${2:-41642}"
probe_port=47999
role="$(kubectl get node "$worker" -o jsonpath='{.metadata.labels.harbortrace\.io/role}')"
[[ "$role" == worker ]] || { echo "$worker is not a worker node; refusing" >&2; exit 1; }
worker_ip="$(kubectl get node "$worker" -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')"
lan_ip="$(ip -4 route get 1.1.1.1 | sed -n 's/.* src \([0-9.]*\).*/\1/p')"
[[ -n "$lan_ip" ]] || { echo "cannot find this machine's LAN address" >&2; exit 1; }
debug_pods() { kubectl -n harbortrace get pods --no-headers -o custom-columns=N:.metadata.name 2>/dev/null | grep "^node-debugger-$worker-" || true; }
cleanup() { debug_pods | xargs -r kubectl -n harbortrace delete pod --wait=false >/dev/null 2>&1 || true; }
trap cleanup EXIT

if tailscale ping -c 1 --timeout 3s "$worker_ip" 2>/dev/null | grep -q "via [0-9]"; then
  echo "  $worker: already direct ($(tailscale ping -c 1 "$worker_ip" 2>&1 | head -1))"; exit 0
fi

echo "  learning the LAN address of $worker's host (UDP probe to $lan_ip:$probe_port)"
seen_file="$(mktemp)"
python3 - "$probe_port" "$seen_file" <<'PY' &
import socket, sys
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.bind(("0.0.0.0", int(sys.argv[1]))); s.settimeout(40)
try:
    open(sys.argv[2], "w").write(s.recvfrom(64)[1][0])
except OSError:
    pass
PY
listener=$!
sleep 1
kubectl debug "node/$worker" -n harbortrace --profile=sysadmin --image=busybox:1.36 -q --attach=true -i=false -- \
  sh -c "for i in 1 2 3 4 5; do echo probe | nc -u -w1 $lan_ip $probe_port; sleep 1; done" >/dev/null 2>&1 || true
wait "$listener" || true
seen="$(cat "$seen_file")"; rm -f "$seen_file"
host_ip="$seen"
[[ "$host_ip" =~ ^[0-9.]+$ ]] || { echo "  no probe arrived: is $worker's host on the same LAN as this machine?" >&2; exit 1; }
echo "  $worker's host is $host_ip; advertising $host_ip:$mac_port"
kubectl debug "node/$worker" -n harbortrace --profile=sysadmin --image=busybox:1.36 -q --attach=true -i=false -- \
  nsenter -t 1 -m -u -n -p -- sh -c "
    grep -q '^TS_DEBUG_PRETENDPOINT=' /etc/default/tailscaled || { echo '  no TS_DEBUG_PRETENDPOINT line on the worker; nothing changed'; exit 1; }
    cp -p /etc/default/tailscaled /etc/default/tailscaled.bak-\$(date +%Y%m%d%H%M%S)
    sed -i 's/^TS_DEBUG_PRETENDPOINT=.*/TS_DEBUG_PRETENDPOINT=$host_ip:$mac_port/' /etc/default/tailscaled
    systemd-run --quiet --collect --on-active=2s sh -c 'systemctl restart tailscaled; sleep 5; systemctl restart k3s-agent'
    echo '  restarting tailscaled and the k3s agent on the worker'" 2>/dev/null
for _ in $(seq 1 40); do
  if tailscale ping -c 1 --timeout 3s "$worker_ip" 2>/dev/null | grep -q "via [0-9]"; then
    echo "  $worker: $(tailscale ping -c 1 "$worker_ip" 2>&1 | head -1)"
    kubectl wait --for=condition=Ready "node/$worker" --timeout=120s >/dev/null && echo "  $worker Ready"
    exit 0
  fi
  sleep 3
done
echo "  still not direct; check that the Mac forwards UDP $mac_port to the VM (limactl list, lima.yaml portForwards)" >&2
exit 1
