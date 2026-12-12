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
deploy/native/hdfs-start.sh                         # one DataNode per machine; workers add theirs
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

## Losing a worker during a job

A cluster is worth its cost here for one reason that a single machine cannot offer: a job survives the loss of a machine. On these networks it is not reliably faster (section "Three machines" below). `deploy/k3s/multinode-failover.sh` tests that reason directly. Run it after a passing `multinode-check.sh`, which leaves a replica of the check data on every DataNode:

```bash
deploy/k3s/multinode-failover.sh --mode pod            # or --worker <node>
deploy/k3s/multinode-failover.sh --mode machine        # switch the worker off when the script says so
deploy/k3s/multinode-failover.sh --mode machine --unplug 180   # or cut it off the network for 180 s
```

It starts the batch engine with one executor per node and waits until an executor runs on the worker. In `pod` mode it then cordons the worker and kills its executors at once, as if the machine had died: Spark must ask Kubernetes for a replacement and recompute the lost tasks on the remaining nodes. In `machine` mode the owner switches the worker off (`limactl stop hb-worker`), so its DataNode disappears too and the remaining replicas must serve its blocks. The run passes only if the job finishes with the single-node `visits_sha256`. The script writes `data/k3s/failover-<date>/` and uncordons the worker.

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
| Batch engine | executor 1 on `lima-hb-worker`, executor 2 on `laptop-b2aubvch`; engine 19.5 s (13.5 s on one node), 36 s with pod start-up |
| Output | `visits.jsonl` SHA-256 `e9cd0334…`, equal to the single-node artifact |

The executors ran on two CPU architectures from the same multi-architecture Spark image and produced the same bytes. The machines were connected through a Tailscale relay (no direct path between the two home networks).

What went wrong on the way:

- The worker's Mac went to sleep during the first check, so the node turned NotReady. Keep the worker awake (`caffeinate` on macOS) during a run.
- Hadoop downloaded slowly from archive.apache.org (about 400 KB/s). The worker copied an already downloaded archive; `hdfs-install.sh` accepted it after its SHA-512 check.
- `spark-submit.sh` found PySpark through the checkout's `.venv` even when `SPARK_SUBMIT` pointed to another environment. It now uses the Python next to `SPARK_SUBMIT`.

## Three machines, 12 December 2026

A second worker joined: another teammate's MacBook with the same kind of VM (Lima, arm64, 4 CPUs,
8 GB). The cluster then had three physical machines, three k3s nodes and three DataNodes, one per
machine, with replication 3. Every test below ran with the three machines in one room.

| Test | Network | Result |
|---|---|---|
| `multinode-check.sh` | Wi-Fi | PASS: executors on all three nodes; 3 of 3 blocks of the check data on each worker; `visits_sha256` `e9cd0334…`, equal to one node |
| `multinode-failover.sh --mode pod` (two-port day) | Wi-Fi | executor on the worker killed at 17 s; job finished at 36 s on the two other machines; same hash |
| `--mode machine`, the worker VM switched off (`limactl stop`), three-day input | Wi-Fi | node NotReady at 103 s (switch-off asked at 17 s); job finished at 547 s; same hash `9f05c24f…`; `fsck` HEALTHY, 0 missing blocks |
| `--mode machine --unplug 180` (the worker cut off the network, then back by itself), two-port day | phone hotspot | NotReady 56 s after the cut; job finished at 238 s; same hash; the worker came back Ready without anyone touching it |
| `demo.sh run 1`, `run 2`, `run 3` (two-port day) | phone hotspot | engine 14 s, 30 s, 37 s; executors on 1, 2 and 3 machines; the same hash every time |

The machine loss costs time because two detectors have to give up first: Kubernetes marks a silent
node NotReady after about 40 s, and Spark removes an executor that stops sending heartbeats after
`spark.network.timeout` (120 s). Both are defaults. Shorter values recover sooner but would also drop a
worker that is only slow. HDFS declares a silent DataNode dead after 10.5 minutes; every test ended
before that, and reads went to the replicas on the two other machines.

**Does a third machine make the batch faster?** `multinode-scale.sh` ran the three-day, all-port input
(2–4 January, 64 partitions) with one executor of 3 cores per machine. Every run gave `visits_sha256`
`9f05c24f…`.

| Run | Round 1, Wi-Fi (the two Macs talk through a relay) | Round 2, Wi-Fi (all paths direct) | Round 3, phone hotspot (all paths direct) |
|---|---|---|---|
| main machine only | 261 s | 247 s | 243 s |
| main + first worker | 206 s (1.27×) | 157 s (1.58×) | 658 s (0.37×) |
| main + first worker, again | not run | 249 s (0.99×) | not run |
| main + second worker | 202 s (1.29×) | 286 s (0.86×) | not run |
| all three machines | 230 s (1.13×) | 237 s (1.04×) | 366 s (0.67×) |

The same two machines took 157 s and 249 s in two consecutive runs. On a shared Wi-Fi with VMs behind
user-mode networking, the variation between runs is larger than the effect of a machine, so these
runs do not show a stable speed-up and we do not claim one. On the phone hotspot used for the live demo
the extra machines made the batch slower: a 100 MB download over Tailscale took 9.7 s from the laptop to
one worker and 7.1 s to the other (about 10–14 MB/s, every machine sharing the phone's radio), while one
machine shuffles in its own memory. The hotspot is therefore used to show placement and failure handling
on the small input, not speed. A first attempt with two executors per
machine took 521 s on three machines: two 2.5 GB executors on an 8 GB VM, and the laptop could only
place one of its two (`Insufficient memory`). What the cluster did show is correct results on several
machines and survival of a machine loss.

**Live view.** The dashboard page `/cluster` draws one card per machine with its executors (one
square per core, lit while a task runs), its DataNode's last heartbeat and its Kubernetes state, and
lists what changed every second. It reads the Kubernetes API with a read-only service account
(`deploy/k3s/manifests/dashboard-rbac.yaml`), the driver's REST API and the NameNode's JMX.
`deploy/k3s/demo.sh` runs each situation with one command (`check`, `run N`, `lose`, `unplug`, `cut`,
`reset`).

What went wrong on the way:

- The second worker's DataNode was refused: "hostname cannot be resolved". Tailscale addresses have no
  reverse DNS, so `hdfs-cluster-conf.sh` now sets `dfs.namenode.datanode.registration.ip-hostname-check=false`.
- An extra DataNode on the main machine (left from the single-machine setup) held the only replica of
  one small old file. Removing it reported a missing block, so we restarted it, raised that directory
  to replication 3 and only then removed it. Check `fsck` for single-replica files before removing a DataNode.
- One worker could not be reached directly from the other: Tailscale used a relay in Singapore,
  130–440 ms. A UDP port forwarded from the Mac to the VM gave a direct path (8–16 ms).
- After its Tailscale was stopped and started (the network-loss test), a worker came back Ready but
  its pods could not reach cluster DNS: flannel had lost its routes to the other nodes' pod networks.
  Its executors then never registered with the driver, and jobs ran without it. Restarting the k3s
  agent restored the routes; `node-unplug.sh` now does that itself, and `demo.sh check` asks cluster
  DNS from a pod on every worker.
- On the phone hotspot, a worker behind Lima's user-mode network went through a relay again, because
  its advertised address still named the Mac's old Wi-Fi address. `deploy/k3s/worker-direct.sh` learns
  the Mac's current LAN address with one UDP packet and updates it; the worker on Lima's vzNAT network
  needed nothing.
- An interrupted upload left a partial input day on HDFS. `multinode-scale.sh` now uploads under a
  temporary name and renames it when complete.

## Limits

- The main machine is a single point of failure: it runs the k3s server, the NameNode, MongoDB and Kafka.
- Streaming executors stay on the main machine (the default), because the streaming engine writes its update directories from the executors into local files.
- Traffic between machines crosses the internet when Tailscale cannot connect them directly. A large job then reads blocks more slowly than from a local disk.
- The worker must be on during a demonstration that uses it.
- Three machines on Wi-Fi or a phone hotspot, two of them VMs with user-mode networking. Timings vary more between runs than with the number of machines, so they show distribution and fault tolerance, not speed-up.
