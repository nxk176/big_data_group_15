# HarborTrace on several machines

This extends the [single-node k3s deployment](deploy_k3s.md) to a cluster of physical machines. The main machine keeps the k3s server, the HDFS NameNode, MongoDB, Kafka and the dashboard. Each worker machine joins as a k3s agent and runs an HDFS DataNode. Spark executors then run on every machine and read HDFS blocks from every machine.

```text
main machine (k3s server)                         worker machine (k3s agent)
├── HDFS NameNode :9000, DataNodes :9866 :9876    ├── HDFS DataNode :9866 -> registers with the main NameNode
├── MongoDB, Kafka, dashboard (pods)              ├── taint harbortrace.io/worker: only Spark executors run here
└── Spark driver (writes data/ here) + executors  └── Spark executors (HARBORTRACE_SPARK_NODES=all)
        <──────────── Tailscale (or one LAN): every machine reaches the others ────────────>
```

## Design

- **Network.** The machines need addresses that reach each other in both directions. [Tailscale](https://tailscale.com) (a free WireGuard mesh VPN) gives each machine a fixed `100.x.y.z` address through home routers and NAT, also inside WSL2. Two machines on one LAN can use their LAN addresses instead. k3s uses that address as the node address and runs its pod network (flannel VXLAN) over the same interface.
- **Placement.** The worker is tainted, so MongoDB, Kafka and the dashboard stay on the main machine with their volumes. The Spark driver is pinned to the main machine, because it writes the artifact into the checkout's `data/` directory there. With `HARBORTRACE_SPARK_NODES=all`, executors tolerate the taint and prefer different machines (pod anti-affinity on the host name). The default, `main`, keeps executors on the main machine. That default suits jobs whose executors write local files, such as the streaming engine's update directories.
- **Same paths.** Spark pods mount the checkout at its path on the main machine and run as its user ID. The worker therefore clones the repository at the same path, and gets the Spark image's Python packages in `/var/lib/harbortrace/spark-python`.
- **HDFS addresses.** `hdfs-cluster-conf.sh` makes the NameNode bind every address and the DataNodes listen on every interface. Each DataNode registers under the address it connects from, so a client on any machine is sent to a reachable address. Jobs that run executors on workers must name HDFS by the main address (`hdfs://<main-ip>:9000/...`). Programs on the main machine can keep `hdfs://127.0.0.1:9000`.

## Steps

**1. Network (both machines).** Install Tailscale inside Linux (WSL2 Ubuntu or a VM) and join one tailnet. On a second person's machine, use an auth key from the tailnet admin console (Settings → Keys).

```bash
curl -fsSL https://tailscale.com/install.sh | sh
sudo tailscale up                         # main machine: log in through the printed URL
sudo tailscale up --auth-key=tskey-...    # worker: key from the main machine's owner
tailscale ip -4                           # the machine's 100.x.y.z address
```

**2. Main machine: k3s server and HDFS.** `multinode-server.sh` writes `/etc/rancher/k3s/config.yaml` and restarts k3s. Pods, volumes and data are kept. It also writes the private join file `data/k3s/worker-join.env`.

```bash
deploy/k3s/multinode-server.sh                     # or: deploy/k3s/multinode-server.sh <LAN address>
deploy/native/hdfs-stop.sh                         # restart HDFS with the cluster configuration
eval "$(deploy/native/hdfs-cluster-conf.sh "$(tailscale ip -4 | head -1)")"
HARBORTRACE_DATANODES=2 deploy/native/hdfs-start.sh
```

Send `data/k3s/worker-join.env` to the worker's owner over a private channel. It contains the cluster join token.

**3. Worker machine.** Linux with systemd: Ubuntu, or WSL2 with `systemd=true`. It needs about 8 GB of memory, sudo rights and git.

```bash
git clone https://github.com/nxk176/big_data_group_15.git /tmp/harbortrace-bootstrap
/tmp/harbortrace-bootstrap/deploy/k3s/multinode-worker.sh ~/worker-join.env
```

The script installs the k3s agent with the same k3s version. It clones the repository at the main machine's path, installs Java 17 and Hadoop, and starts a DataNode. If the worker runs WSL2 with `networkingMode=mirrored` and uses LAN addresses, allow inbound connections once from an administrator PowerShell, as the script prints. With Tailscale inside Linux this is not needed.

**4. Main machine: check and record.**

```bash
SPARK_SUBMIT=<venv>/bin/spark-submit deploy/k3s/multinode-check.sh
```

The check fails on the first problem and writes `data/k3s/multinode-<time>/summary.txt` with these checks:

1. every node is Ready;
2. each worker resolves the cluster DNS and reaches the NameNode and the API server;
3. the Spark Python packages are installed on the worker;
4. a DataNode of the worker is live;
5. every block of the canonical data gets a replica on the worker (replication raised to 3);
6. the batch engine runs with executors on at least two machines;
7. its `visits.jsonl` SHA-256 equals the single-node reference artifact.

## Running jobs on the cluster

```bash
# Executors on every machine; input on HDFS by the main address
HARBORTRACE_SPARK_NODES=all deploy/k3s/spark-submit.sh scripts/engine_batch.py --real --run-id <run> \
  --ports 4120 4110 --input hdfs://<main-ip>:9000/harbortrace/canonical/<run> --output "$PWD/data/engine/<run>"
kubectl -n harbortrace get pods -l spark-role=executor -o wide    # NODE column: both machines
```

## Self-test on the main machine, 8 December 2026

Before any worker existed, the main-machine part was run on the laptop. The cluster HDFS configuration used the LAN address 192.168.1.16.

| Check | Result |
|---|---|
| DataNode registration | Both DataNodes registered as `192.168.1.16:9866` and `192.168.1.16:9876`, not as 127.0.0.1 |
| Batch engine, `HARBORTRACE_SPARK_NODES=all`, input `hdfs://192.168.1.16:9000/...` | Driver placed by `nodeSelector harbortrace.io/role=main`; executors carry the toleration and the anti-affinity. Finished in 55 s |
| Output | `visits.jsonl` SHA-256 `e9cd0334…`, equal to the single-node artifact of 3 December |
| Network check pod | Cluster DNS, NameNode :9000 and API server :6443 reached |

With one node, both executors ran on that node. The two-machine result follows.

## Two machines, 10 December 2026

A worker joined over Tailscale: an Ubuntu 24.04 VM (Lima, arm64, 4 CPUs, 8 GB) on a teammate's MacBook. The main machine is the WSL 2 laptop (amd64). `multinode-check.sh` passed (revision `f8d0bbd`):

| Check | Result |
|---|---|
| Nodes | `laptop-b2aubvch` (main, 100.103.230.32, amd64) and `lima-hb-worker` (worker, 100.98.108.74, arm64), both Ready |
| Network from the worker | cluster DNS, NameNode :9000 and API server :6443 reached |
| Spark Python packages | installed on the worker by a Job pinned to it (arm64 wheels) |
| HDFS | 3 live DataNodes, one on the worker. The canonical check data was raised to replication 3: 3 of 3 blocks have a replica on the worker, `fsck` HEALTHY |
| Batch engine | executor 1 on `lima-hb-worker`, executor 2 on `laptop-b2aubvch`, 36 s |
| Output | `visits.jsonl` SHA-256 `e9cd0334…`, equal to the single-node artifact |

The executors ran on two CPU architectures from the same multi-architecture Spark image and produced the same bytes. The machines were connected through a Tailscale relay (no direct path between the two home networks).

What went wrong on the way:

- The worker's Mac went to sleep during the first check, so the node turned NotReady. Keep the worker awake (`caffeinate` on macOS) during a run.
- Hadoop downloaded slowly from archive.apache.org (about 400 KB/s). The worker copied an already downloaded archive; `hdfs-install.sh` accepted it after its SHA-512 check.
- `spark-submit.sh` found PySpark through the checkout's `.venv` even when `SPARK_SUBMIT` pointed to another environment. It now uses the Python next to `SPARK_SUBMIT`.

## Limits

- The main machine is a single point of failure: it runs the k3s server, the NameNode, MongoDB and Kafka.
- Streaming executors stay on the main machine (the default), because the streaming engine writes its update directories from the executors into local files.
- Traffic between machines crosses the internet when Tailscale cannot connect them directly. A large job then reads blocks more slowly than from a local disk.
- The worker must be on during a demonstration that uses it.
- One worker joined so far. Timings are from two laptops over a relayed VPN, so they show distribution, not speed-up.
