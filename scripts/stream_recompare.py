#!/usr/bin/env python3
"""Classify an existing stream output against a batch artifact again, without rerunning the stream.

    PYTHONPATH=src python scripts/stream_recompare.py data/stream/pilot-2024-01-01 data/engine/pilot-2024-01-01

The watermark is read from the stream output's report.json, as engine_stream.py wrote it.
"""
from __future__ import annotations

import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from engine_stream import compare, provisional_view, read_artifact  # noqa: E402


def main() -> None:
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    output, artifact = Path(sys.argv[1]), Path(sys.argv[2])
    report = json.loads((output / "report.json").read_text(encoding="utf-8"))
    watermark = datetime.fromisoformat(report["watermark"].replace("Z", "+00:00"))
    result = compare(provisional_view(output), read_artifact(artifact), watermark)
    print(json.dumps({"stream": str(output), "artifact": str(artifact), "watermark": report["watermark"],
                      "recorded": report.get("comparison_with_batch"), "now": result}, indent=2))


if __name__ == "__main__":
    main()
