#!/usr/bin/env bash
set -euo pipefail

# Cuts a worker machine off the cluster for a while, as if its network cable were pulled, and
# brings it back by itself. The workers reach the cluster only through Tailscale, so stopping
# tailscaled on the worker silences its k3s agent, its Spark executors and its HDFS DataNode at once.
#   deploy/k3s/node-unplug.sh <worker node> [seconds]     (default 180)
# How: a short privileged pod on that node (kubectl debug, profile sysadmin) sets two systemd timers
# on the worker: stop tailscaled in 2 s, start it again after the given time. The timers live on
# the worker itself, so the second fires even though the main machine can no longer reach it.
# The k3s agent is restarted after Tailscale returns: flannel loses its routes to the other nodes'
# pod networks when tailscale0 goes away, and the node would look Ready while its pods cannot reach
# cluster DNS or the Spark driver (seen on 12 December).
# If the worker does not come back, on the worker: sudo systemctl start tailscaled; sudo systemctl restart k3s-agent
worker="${1:?usage: $0 <worker node> [seconds]}"
seconds="${2:-180}"
[[ "$seconds" =~ ^[0-9]+$ ]] && (( seconds >= 30 && seconds <= 900 )) || { echo "seconds must be 30..900" >&2; exit 1; }
role="$(kubectl get node "$worker" -o jsonpath='{.metadata.labels.harbortrace\.io/role}')"
[[ "$role" == worker ]] || { echo "$worker is not a worker node (role '$role'); refusing" >&2; exit 1; }
unit="harbortrace-replug-$(date +%s)"
kubectl debug "node/$worker" -n harbortrace --profile=sysadmin --image=busybox:1.36 -q --attach=true -i=false -- \
  nsenter -t 1 -m -u -i -n -p -- sh -c "
    systemd-run --quiet --collect --unit=$unit --on-active=$((seconds + 2))s sh -c 'systemctl start tailscaled; sleep 5; systemctl restart k3s-agent' &&
    systemd-run --quiet --collect --unit=$unit-cut --on-active=2s systemctl stop tailscaled &&
    echo \"  $worker: network back at about \$(date -d '+$((seconds + 2)) seconds' +%H:%M:%S) (timer $unit)\"" 2>/dev/null || true
echo "  $worker: Tailscale stops in 2 s; the machine is cut off from the cluster for ${seconds} s"
# Remove the finished debug pods this script created on that node (only those).
kubectl -n harbortrace get pods --no-headers -o custom-columns=N:.metadata.name 2>/dev/null \
  | grep "^node-debugger-$worker-" | xargs -r kubectl -n harbortrace delete pod --wait=false >/dev/null 2>&1 || true
