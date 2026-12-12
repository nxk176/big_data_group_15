#!/usr/bin/env bash
set -euo pipefail

# Writes an HDFS configuration for several machines: the NameNode runs on the main machine and
# every machine (main and workers) runs DataNodes that listen on all interfaces.
#   deploy/native/hdfs-cluster-conf.sh <main-ip>
# then, on that machine: export HADOOP_CONF_DIR=<printed directory> before hdfs-start.sh/hdfs-stop.sh.
# <main-ip> is the main machine's address that every machine can reach (Tailscale or LAN).
# Programs on the main machine can still use hdfs://127.0.0.1:9000: the NameNode binds every address.
# A DataNode is registered under the address it connects from, so its blocks are served to clients
# on other machines at a reachable address instead of 127.0.0.1.
# Worker addresses (Tailscale 100.x) often have no reverse DNS name on the main machine, so the
# NameNode accepts a DataNode by IP (ip-hostname-check off) instead of refusing it.
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
main_ip="${1:?usage: $0 <main-ip>}"
if [[ ! "$main_ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  echo "expected an IPv4 address, got: $main_ip" >&2
  exit 1
fi
conf="$HARBORTRACE_DATA_DIR/hdfs/conf-cluster"
mkdir -p "$conf"
cp "$deploy_dir/log4j.properties" "$conf/"
sed "s#hdfs://127.0.0.1:9000#hdfs://$main_ip:9000#" "$deploy_dir/core-site.xml" >"$conf/core-site.xml"
sed -e "s#<value>127.0.0.1:9000</value>#<value>$main_ip:9000</value>#" \
    -e "s#<value>127.0.0.1:9870</value>#<value>0.0.0.0:9870</value>#" \
    -e "s#<value>127.0.0.1:\(98[0-9][0-9]\)</value>#<value>0.0.0.0:\1</value>#g" \
    -e "s#</configuration>#  <property><name>dfs.namenode.rpc-bind-host</name><value>0.0.0.0</value></property>\n  <property><name>dfs.namenode.datanode.registration.ip-hostname-check</name><value>false</value></property>\n</configuration>#" \
    "$deploy_dir/hdfs-site.xml" >"$conf/hdfs-site.xml"
grep -q "hdfs://$main_ip:9000" "$conf/core-site.xml"
grep -q "<value>$main_ip:9000</value>" "$conf/hdfs-site.xml"
if grep -q "127.0.0.1" "$conf/hdfs-site.xml"; then
  echo "a loopback address is left in $conf/hdfs-site.xml" >&2
  exit 1
fi
printf 'export HADOOP_CONF_DIR=%s\n' "$conf"
