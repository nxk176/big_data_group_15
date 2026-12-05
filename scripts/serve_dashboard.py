"""Serve the read-only HarborTrace dashboard.

    # Against MongoDB, with HARBORTRACE_MONGO_READER_URI set to the read account:
    PYTHONPATH=src:. python scripts/serve_dashboard.py --database harbortrace_dev

    # Recorded Spark run, vessel replay and archived port atlas:
    PYTHONPATH=src:. python scripts/serve_dashboard.py --memory

    # In-memory database with a published SYNTHETIC batch for the atlas and results table:
    PYTHONPATH=src:. python scripts/serve_dashboard.py --memory --load-fixtures

    # Run Spark queries on a real completed batch and read visit records from MongoDB:
    PYTHONPATH=src:. python scripts/serve_dashboard.py --mongo-uri mongodb://127.0.0.1:27017 \
        --database harbortrace_dev --spark-artifact data/engine/all-ports-2024-01-01

Open http://127.0.0.1:8050/ for the pipeline or /results for the filtered tables.
Set HARBORTRACE_DASHBOARD_TOKEN to require a bearer token.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from contextlib import ExitStack
from pathlib import Path
from socketserver import ThreadingMixIn
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT)]

from dashboard.app import make_app  # noqa: E402
from harbortrace import serving  # noqa: E402


class DashboardServer(ThreadingMixIn, WSGIServer):
    """Serve assets and records while another connection is idle or running Spark."""
    daemon_threads = True


class QuietHandler(WSGIRequestHandler):
    def log_message(self, *args):  # the app already logs one JSON line per request
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mongo-uri")
    parser.add_argument("--database", default=os.environ.get("HARBORTRACE_DATABASE", "harbortrace_dev"))
    parser.add_argument("--memory", action="store_true")
    parser.add_argument("--load-fixtures", action="store_true", help="With --memory: publish the synthetic fixtures")
    parser.add_argument("--spark-artifact", type=Path, metavar="DIR",
                        help="Start local Spark for read-only queries on this completed batch artifact")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8050)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if args.memory:
        import mongomock
        db = mongomock.MongoClient()[args.database]
        if args.load_fixtures:
            fixtures = ROOT / "tests/fixtures/serving"
            serving.publish(db, serving.load_artifact(fixtures / "generation_a"), owner="dashboard-demo")
            updates = json.loads((fixtures / "provisional_updates.json").read_text(encoding="utf-8"))
            for step in updates["steps"]:
                try:
                    serving.apply_update(db, step["update"])
                except (serving.StaleUpdateError, serving.ConflictError):
                    pass
    else:
        uri = args.mongo_uri or os.environ.get("HARBORTRACE_MONGO_READER_URI")
        if not uri:
            parser.error("Set HARBORTRACE_MONGO_READER_URI, specify --mongo-uri explicitly or select --memory")
        db = serving.connect(uri, args.database, read_only=True)
    with ExitStack() as resources:
        ranking = None
        if args.spark_artifact:
            from dashboard.spark_query import PortRanking
            from harbortrace.analytics import analytics_session

            manifest = serving.load_artifact(args.spark_artifact).manifest
            spark = resources.enter_context(analytics_session(name="HarborTrace port ranking"))
            ranking = PortRanking(spark, args.spark_artifact, manifest)
        server = resources.enter_context(make_server(args.host, args.port, make_app(db, ranking=ranking),
                                                      server_class=DashboardServer, handler_class=QuietHandler))
        print(f"HarborTrace dashboard on http://{args.host}:{args.port}/ (Ctrl+C to stop)", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
