"""Live, read-only view of the cluster for the /cluster page.

Three sources, read on every request (cached for a second) and each optional, so one that does
not answer is reported instead of breaking the page:
- Kubernetes API (the dashboard's service account may only get/list nodes and list pods):
  which machines exist, whether each is Ready or cordoned, and which Spark pods run where;
- the running Spark driver's REST API (port 4040 on the main node; the driver uses the host network):
  the application's executors with their running, finished and failed tasks, and the current job;
- the HDFS NameNode's JMX endpoint (port 9870): live and dead DataNodes, seconds since each last
  heartbeat, and under-replicated or missing blocks.
"""
from __future__ import annotations

import json
import os
import ssl
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

SERVICE_ACCOUNT = "/var/run/secrets/kubernetes.io/serviceaccount"
NAMESPACE = os.environ.get("HARBORTRACE_NAMESPACE", "harbortrace")
TIMEOUT = 1.5


def _get(url: str, *, headers: dict | None = None, context=None):
    request = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(request, timeout=TIMEOUT, context=context) as response:
        return json.load(response)


def _kubernetes(path: str):
    host = os.environ.get("KUBERNETES_SERVICE_HOST")
    if not host:
        raise RuntimeError("not running in Kubernetes")
    with open(f"{SERVICE_ACCOUNT}/token", encoding="utf-8") as handle:
        token = handle.read().strip()
    context = ssl.create_default_context(cafile=f"{SERVICE_ACCOUNT}/ca.crt")
    port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
    return _get(f"https://{host}:{port}{path}", headers={"Authorization": f"Bearer {token}"}, context=context)


def _ip(hostport: str | None) -> str:
    return (hostport or "").rsplit(":", 1)[0].strip("[]")


def read_nodes() -> list[dict]:
    nodes = []
    for item in _kubernetes("/api/v1/nodes")["items"]:
        meta, spec, status = item["metadata"], item.get("spec", {}), item.get("status", {})
        ready = next((c for c in status.get("conditions", []) if c["type"] == "Ready"), {})
        nodes.append({
            "name": meta["name"],
            "role": meta.get("labels", {}).get("harbortrace.io/role", ""),
            "ip": next((a["address"] for a in status.get("addresses", []) if a["type"] == "InternalIP"), ""),
            "arch": status.get("nodeInfo", {}).get("architecture", ""),
            "cpu": status.get("allocatable", {}).get("cpu", ""),
            "memory": status.get("allocatable", {}).get("memory", ""),
            "ready": ready.get("status") == "True",
            "ready_reason": ready.get("reason", ""),
            "ready_since": ready.get("lastTransitionTime", ""),
            "cordoned": bool(spec.get("unschedulable")),
        })
    return sorted(nodes, key=lambda n: (n["role"] != "main", n["name"]))


def read_pods() -> list[dict]:
    pods = []
    for item in _kubernetes(f"/api/v1/namespaces/{NAMESPACE}/pods")["items"]:
        meta, status = item["metadata"], item.get("status", {})
        labels = meta.get("labels", {})
        phase = status.get("phase", "")
        if meta.get("deletionTimestamp"):
            phase = "Terminating"
        if phase in ("Succeeded", "Failed") and labels.get("spark-role"):
            continue  # finished Spark pods are history, not the cluster's current state
        pods.append({
            "name": meta["name"],
            "app": labels.get("app") or labels.get("app.kubernetes.io/name") or meta["name"],
            "spark_role": labels.get("spark-role", ""),
            "executor_id": labels.get("spark-exec-id", ""),
            "run": labels.get("harbortrace-run", ""),
            "node": item.get("spec", {}).get("nodeName", ""),
            "phase": phase,
        })
    return pods


def read_spark(url: str) -> dict | None:
    apps = _get(f"{url}/api/v1/applications")
    if not apps:
        return None
    app = apps[0]
    base = f"{url}/api/v1/applications/{app['id']}"
    executors = [{
        "id": e["id"],
        "ip": _ip(e.get("hostPort")),
        "active": e.get("isActive", False),
        "cores": e.get("totalCores", 0),
        "running": e.get("activeTasks", 0),
        "done": e.get("completedTasks", 0),
        "failed": e.get("failedTasks", 0),
        "removed_reason": e.get("removeReason", ""),
    } for e in _get(f"{base}/allexecutors")]
    jobs = _get(f"{base}/jobs")
    running = [j for j in jobs if j.get("status") == "RUNNING"]
    job = (running or jobs or [None])[0]
    return {
        "app": app.get("name", ""),
        "app_id": app["id"],
        "started": (app.get("attempts") or [{}])[0].get("startTime", ""),
        "jobs_total": len(jobs),
        "jobs_done": sum(j.get("status") == "SUCCEEDED" for j in jobs),
        "job": job and {
            "id": job.get("jobId"), "name": (job.get("name") or "")[:80], "status": job.get("status"),
            "tasks": job.get("numTasks", 0), "done": job.get("numCompletedTasks", 0),
            "running": job.get("numActiveTasks", 0), "failed": job.get("numFailedTasks", 0),
        },
        "executors": executors,
    }


def read_hdfs(url: str) -> dict:
    beans = _get(f"{url}/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo")["beans"][0]
    system = _get(f"{url}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem")["beans"][0]

    def nodes(field: str, alive: bool) -> list[dict]:
        return [{
            "ip": _ip(info.get("xferaddr")), "alive": alive,
            "last_contact_s": info.get("lastContact", 0),
            "blocks": info.get("numBlocks", 0), "state": info.get("adminState", ""),
        } for info in json.loads(beans.get(field) or "{}").values()]

    return {
        "datanodes": nodes("LiveNodes", True) + nodes("DeadNodes", False),
        "under_replicated": system.get("UnderReplicatedBlocks", 0),
        "missing": system.get("MissingBlocks", 0),
        "blocks": system.get("BlocksTotal", 0),
    }


def assemble(nodes, pods, spark, hdfs, errors: dict) -> dict:
    """Join the sources by machine: Kubernetes node name, InternalIP for Spark and HDFS."""
    by_ip = {n["ip"]: n for n in nodes or []}
    by_name = {n["name"]: n for n in nodes or []}
    for node in by_name.values():
        node.update(executors=[], services=[], driver=False, datanode=None)
    for pod in pods or []:
        node = by_name.get(pod["node"])
        if not node:
            continue
        if pod["spark_role"] == "driver":
            node["driver"] = pod["phase"] == "Running"
        elif not pod["spark_role"]:
            node["services"].append({"name": pod["app"], "phase": pod["phase"]})
    pod_phase = {(p["executor_id"]): p["phase"] for p in pods or [] if p["spark_role"] == "executor"}
    lost = []
    for executor in (spark or {}).get("executors", []):
        if executor["id"] == "driver":
            continue
        executor["pod_phase"] = pod_phase.get(executor["id"], "")
        node = by_ip.get(executor["ip"])
        executor["node"] = node["name"] if node else executor["ip"]
        (node["executors"] if node else lost).append(executor)
    if spark:
        # executors that Kubernetes still schedules but that Spark has not registered yet
        known = {e["id"] for e in spark["executors"]}
        for pod in pods or []:
            if pod["spark_role"] == "executor" and pod["executor_id"] not in known and pod["node"] in by_name:
                by_name[pod["node"]]["executors"].append({
                    "id": pod["executor_id"], "active": False, "pending": True, "pod_phase": pod["phase"],
                    "cores": 0, "running": 0, "done": 0, "failed": 0, "removed_reason": "", "node": pod["node"]})
    datanodes = (hdfs or {}).get("datanodes", [])
    for datanode in datanodes:
        if datanode["ip"] in by_ip:
            by_ip[datanode["ip"]]["datanode"] = datanode
    return {
        "time": time.time(),
        "nodes": list(by_name.values()),
        "spark": spark and {k: v for k, v in spark.items() if k != "executors"},
        "spark_running": spark is not None,
        "executors_elsewhere": lost,
        "pending_pods": [p for p in pods or [] if p["spark_role"] == "executor" and p["phase"] == "Pending"],
        "hdfs": hdfs and {k: v for k, v in hdfs.items() if k != "datanodes"},
        "errors": errors,
    }


_lock = threading.Lock()
_cache: tuple[float, dict] | None = None


def snapshot() -> dict:
    global _cache
    with _lock:
        if _cache and time.monotonic() - _cache[0] < 0.9:
            return _cache[1]
        errors: dict[str, str] = {}

        def safe(name, function, *args):
            try:
                return function(*args)
            except Exception as error:  # a source that does not answer is shown, not fatal
                errors[name] = f"{type(error).__name__}: {error}"[:200]
                return None

        with ThreadPoolExecutor(2) as pool:
            nodes_future = pool.submit(safe, "kubernetes nodes", read_nodes)
            pods_future = pool.submit(safe, "kubernetes pods", read_pods)
            nodes, pods = nodes_future.result(), pods_future.result()
        main_ip = next((n["ip"] for n in nodes or [] if n["role"] == "main"), "127.0.0.1")
        spark_url = os.environ.get("HARBORTRACE_SPARK_UI", f"http://{main_ip}:4040")
        hdfs_url = os.environ.get("HARBORTRACE_NAMENODE_HTTP", f"http://{main_ip}:9870")
        driver_running = any(p["spark_role"] == "driver" and p["phase"] == "Running" for p in pods or [])
        with ThreadPoolExecutor(2) as pool:
            spark_future = pool.submit(safe, "spark", read_spark, spark_url) if driver_running else None
            hdfs_future = pool.submit(safe, "hdfs", read_hdfs, hdfs_url)
            spark = spark_future.result() if spark_future else None
            hdfs = hdfs_future.result()
        result = assemble(nodes, pods, spark, hdfs, errors)
        _cache = (time.monotonic(), result)
        return result
