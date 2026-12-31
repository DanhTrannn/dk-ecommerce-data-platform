"""Refresh the offline Superset definition snapshot separately from static analysis."""

import hashlib
import json
import os
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
SOURCE = HERE.parents[1] / "infrastructure/superset"


def export():
    os.environ.pop("SUPERSET_HISTORY_END", None)
    sys.path.insert(0, str(SOURCE))
    import retail

    dashboards = {}
    for key, board in retail.DASHBOARDS.items():
        charts = []
        for chart in board.charts:
            metrics = chart.get("metrics") or ([chart["metric"]] if chart.get("metric") else [])
            charts.append([chart["title"], chart["dataset"], metrics])
        dashboards[key] = [board.title, charts]
    datasets = {}
    for name, data in retail.DATASETS.items():
        views = sorted(set(re.findall(r"gold\.bi_(\w+)", data.sql)))
        datasets[name] = dict(views=views, date=data.date, metrics=data.metrics)
    hashes = {
        name: hashlib.sha256((SOURCE / name).read_bytes()).hexdigest()
        for name in ("sales.py", "retail.py", "dashboard.py")
    }
    payload = dict(dashboards=dashboards, datasets=datasets, hashes=hashes)
    (HERE / "content/bi.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n")


if __name__ == "__main__":
    export()
