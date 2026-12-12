"""The /cluster view joins Kubernetes, Spark and HDFS by machine; a missing source is not fatal."""
from dashboard import cluster

NODES = [
    {"name": "main", "role": "main", "ip": "100.0.0.1", "arch": "amd64", "cpu": "16", "memory": "8Gi",
     "ready": True, "ready_reason": "", "ready_since": "", "cordoned": False},
    {"name": "w1", "role": "worker", "ip": "100.0.0.2", "arch": "arm64", "cpu": "4", "memory": "8Gi",
     "ready": False, "ready_reason": "NodeStatusUnknown", "ready_since": "", "cordoned": True},
]
PODS = [
    {"name": "d", "app": "harbortrace-spark", "spark_role": "driver", "executor_id": "", "run": "r", "node": "main", "phase": "Running"},
    {"name": "e1", "app": "harbortrace-spark", "spark_role": "executor", "executor_id": "1", "run": "r", "node": "w1", "phase": "Running"},
    {"name": "e3", "app": "harbortrace-spark", "spark_role": "executor", "executor_id": "3", "run": "r", "node": "main", "phase": "Pending"},
    {"name": "mongodb-0", "app": "mongodb", "spark_role": "", "executor_id": "", "run": "", "node": "main", "phase": "Running"},
]
SPARK = {"app": "harbortrace-engine-batch", "app_id": "a", "started": "", "jobs_total": 2, "jobs_done": 1,
         "job": {"id": 1, "name": "collect", "status": "RUNNING", "tasks": 16, "done": 4, "running": 2, "failed": 1},
         "executors": [
             {"id": "driver", "ip": "100.0.0.1", "active": True, "cores": 0, "running": 0, "done": 0, "failed": 0, "removed_reason": ""},
             {"id": "1", "ip": "100.0.0.2", "active": False, "cores": 2, "running": 0, "done": 3, "failed": 1,
              "removed_reason": "Executor heartbeat timed out"},
             {"id": "2", "ip": "100.0.0.1", "active": True, "cores": 2, "running": 2, "done": 9, "failed": 0, "removed_reason": ""},
         ]}
HDFS = {"datanodes": [{"ip": "100.0.0.1", "alive": True, "last_contact_s": 1, "blocks": 34, "state": "In Service"},
                      {"ip": "100.0.0.2", "alive": True, "last_contact_s": 75, "blocks": 34, "state": "In Service"}],
        "under_replicated": 0, "missing": 0, "blocks": 34}


def copy(rows):
    return [dict(row) for row in rows]


def test_executors_and_datanodes_are_placed_on_their_machine():
    spark = {**SPARK, "executors": copy(SPARK["executors"])}
    view = cluster.assemble(copy(NODES), PODS, spark, HDFS, {})
    main, worker = view["nodes"]
    assert main["driver"] is True
    assert [e["id"] for e in main["executors"]] == ["2", "3"]          # registered, then still pending
    assert main["executors"][1]["pending"] is True
    assert [e["id"] for e in worker["executors"]] == ["1"]
    assert worker["executors"][0]["active"] is False and "timed out" in worker["executors"][0]["removed_reason"]
    assert worker["datanode"]["last_contact_s"] == 75
    assert main["services"] == [{"name": "mongodb", "phase": "Running"}]
    assert view["spark"]["job"]["done"] == 4 and "executors" not in view["spark"]
    assert view["hdfs"] == {"under_replicated": 0, "missing": 0, "blocks": 34}


def test_missing_sources_leave_an_empty_but_valid_view():
    view = cluster.assemble(copy(NODES), None, None, None, {"spark": "URLError"})
    assert view["spark_running"] is False and view["spark"] is None and view["hdfs"] is None
    assert all(n["executors"] == [] and n["datanode"] is None for n in view["nodes"])
    assert view["errors"] == {"spark": "URLError"}


def test_snapshot_outside_kubernetes_reports_instead_of_failing(monkeypatch):
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    monkeypatch.setenv("HARBORTRACE_NAMENODE_HTTP", "http://127.0.0.1:9")   # nothing listens there
    cluster._cache = None
    view = cluster.snapshot()
    assert view["nodes"] == [] and "kubernetes nodes" in view["errors"] and "hdfs" in view["errors"]
