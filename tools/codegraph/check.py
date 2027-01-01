"""Check the generated snapshot against source files and representative project paths."""

import ast
import json
from pathlib import Path

from catalog import discover, metadata, read_source
from walkthroughs import LESSONS, SUBJECTS

HERE = Path(__file__).resolve().parent


def check():
    """Verify source coverage, navigation targets and representative graph paths."""
    html = (HERE / "artifacts/codegraph.html").read_text(encoding="utf-8")
    graph, _ = json.JSONDecoder().raw_decode(html.split("const graph=", 1)[1])
    files = graph["files"]
    nodes = graph["nodes"]
    links = {(a, b) for a, b, _, _ in graph["edges"]}
    assert set(files) == set(discover()), set(files).symmetric_difference(discover())
    roots = [node for node in nodes.values() if node.get("fileGuide")]
    assert len(roots) == len(files) and {node["path"] for node in roots} == set(files)
    lengths = {name: max(1, len(text.splitlines())) for name, text in files.items()}
    empty = {path for path, source in files.items() if not source.strip()}
    assert all(path.endswith("/__init__.py") for path in empty), empty
    for name, source in files.items():
        expected, notebook = read_source(name)
        assert source == expected, name
        if notebook:
            assert nodes[name]["notebook"] == notebook, name
    atlas = graph["atlas"]
    models = {n["name"]: k for k, n in nodes.items() if n["kind"] in ("Silver", "Gold")}
    functions = {k for k, n in nodes.items() if n["kind"] in ("Hàm", "API")}
    assert metadata(files, nodes, models, functions) == atlas, "Rebuild metadata"
    for name in ("study.js", "explorer.js", "notebook.js"):
        assert (HERE / name).read_text() in html, name
    assert not atlas["outdated"], atlas["outdated"]
    assert not atlas["stale"], atlas["stale"]
    assert all(model in nodes and path in files for model, _, _, path, _ in atlas["tests"])
    assert all(key in nodes and item["columns"] for key, item in atlas["catalog"].items())
    assert all(view in models for ds in atlas["bi"]["datasets"].values() for view in ds["views"])
    assert all(ds in atlas["bi"]["datasets"] for _, charts in atlas["bi"]["dashboards"].values() for _, ds, _ in charts)
    assert not any("/tests/" in name and not name.startswith("dbt/tests/") for name in files)
    definitions = 0
    for path, source in files.items():
        if path.endswith(".py"):
            for node in ast.walk(ast.parse(source)):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    definitions += 1
    assert definitions == sum(n["kind"] in {"Hàm", "API", "Lớp"} for n in nodes.values())
    purposes = json.loads((HERE / "content/purposes.json").read_text(encoding="utf-8"))
    guides = json.loads((HERE / "content/guides.json").read_text(encoding="utf-8"))
    assert functions == set(purposes), functions.symmetric_difference(purposes)
    assert set(guides) == functions, functions.symmetric_difference(guides)
    assert set(LESSONS) <= nodes.keys(), set(LESSONS) - nodes.keys()
    for key, lesson in LESSONS.items():
        node = nodes[key]
        assert node["purpose"] == lesson["purpose"] and node["output"] == lesson["output"], key
        steps = list(lesson["steps"].values())
        if node["kind"] == "Gold" and key.endswith(".sql"):
            assert node["rationale"] and node["rationale"] == lesson["rationale"], key
            assert node["questions"] and node["questions"] == lesson["questions"], key
        if node["kind"] == "Notebook":
            cells = node["notebook"]["cells"]
            lines = [c["start"] for c in cells if c["type"] == "code"]
            assert lines == [s[0] for s in node["steps"]], key
            assert node["math"] == {str(line): step["math"] for line, step in zip(lines, steps, strict=True)}, key
            headings = {line for c in cells if c["type"] == "markdown" for line in c["source"].splitlines()}
            assert node["sections"] == lesson["sections"] and node["sections"].keys() <= headings, key
            steps = [step["text"] for step in steps]
        assert [s[2] for s in node["steps"]] == steps, key
    for key, note in SUBJECTS["sections"].items():
        module, _, name = key.rpartition(".")
        assert any(text == name + " · " + note for _, _, text in nodes[module]["steps"]), key
    for key, node in nodes.items():
        path = node["path"]
        assert 1 <= node["start"] <= node["end"] <= lengths[path], key
        if node.get("fileGuide"):
            assert node["start"] == 1 and node["end"] == lengths[path], key
        assert node.get("purpose") and node.get("output") and isinstance(node.get("inputs"), list), key
        assert bool(node["steps"]) == (path not in empty), key
        if key in functions:
            assert node.get("authored") and node["purpose"] == purposes[key], key
            assert node["purpose"].rstrip(".") != node["steps"][0][2].rstrip("."), key
        for name, description in node["inputs"]:
            assert name and description, (key, name)
        previous = node["start"] - 1
        for line, end, text in node["steps"]:
            assert previous < line <= end <= node["end"] and text, (key, line, end)
            previous = end
    extract = nodes["lakehouse.oltp.staging.extract_table"]
    source = files[extract["path"]].splitlines()
    replay = [
        source[start - 1 : end]
        for start, end, _ in extract["steps"]
        if any("if replay is not None" in line for line in source[start - 1 : end])
    ]
    assert len(replay) == 1 and "chain(earlier_chunks, chunks)" in replay[0][-1]
    assert "None" in nodes["tasks.oltp.staging_full"]["output"]
    assert "luồng" in nodes["lakehouse.oltp.source.source_chunks"]["output"].lower()
    worker = nodes["platform_app.api.modules.checkout.service.checkout._work"]
    assert any(name == "idempotency_key" for name, _ in worker["inputs"])
    assert any("trừ tồn" in text for _, _, text in worker["steps"])
    checkout = nodes["platform_app.api.modules.checkout.service.checkout"]
    assert checkout["steps"][1:-1] == worker["steps"][1:]
    print(
        f"OK · {len(files) - len(empty)} files with steps · {len(empty)} empty packages · {len(guides)} function guides"
    )
    paths = [
        [
            "dags.lakehouse_oltp_init",
            "tasks.oltp.staging_full",
            "lakehouse.oltp.staging.extract_table",
            "lakehouse.oltp.source.source_chunks",
            "lakehouse.utils.postgres.source_query",
        ],
        ["tasks.oltp.staging_incremental", "tasks.oltp._replay_window"],
        ["datagen.cli.main", "datagen.cli._generate", "datagen.oltp.run.generate", "datagen.oltp.run._load_history"],
        ["datagen.cli.main", "datagen.cli._verify"],
        [
            "platform_app.ui.scenarios.steps.buy",
            "platform_app.api.modules.checkout.router.create_checkout",
            "platform_app.api.modules.checkout.service.checkout",
            "platform_app.api.modules.checkout.service.checkout._work",
            "platform_app.api.models.order.Order",
            "postgres.orders",
        ],
        [
            "dbt/models/oltp/mart_sales_daily.sql",
            "dbt/models/oltp/fact_order.sql",
            "dbt/models/silver/orders.sql",
            "bronze.orders",
            "staging.orders",
            "postgres.orders",
        ],
    ]
    for path in paths:
        for pair in zip(path, path[1:]):
            assert pair in links, pair
    assert nodes["platform_app.api.modules.checkout.router.create_checkout"]["route"] == "POST /api/v1/checkout"
    assert ("dags.lakehouse_oltp_incremental_daily.silver", "dbt/models/silver/products.sql") not in links
    assert ("dags.lakehouse_oltp_full_daily.silver", "dbt/models/silver/products.sql") in links
    for layer in ("silver", "gold"):
        selected = {
            b for a, b, kind, _ in graph["edges"] if a == "dags.lakehouse_oltp_sync." + layer and kind == "Chọn"
        }
        assert selected and selected == {
            b
            for a, b, kind, _ in graph["edges"]
            if a == "dags.lakehouse_oltp_incremental_daily." + layer and kind == "Chọn"
        }
    print(f"OK · {definitions} Python definitions · {len(paths)} paths · {len(graph['flows'])} reading guides")


if __name__ == "__main__":
    check()
