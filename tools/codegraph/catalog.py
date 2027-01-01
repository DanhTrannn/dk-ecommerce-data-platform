import ast
import hashlib
import html
import json
import os
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
SKIP = {
    "Code-Atlas-backup",
    "data",
    "artifacts",
    "target",
    "dbt_packages",
    "venv",
    "node_modules",
    "build",
    "__pycache__",
    "logs",
    "test-reports",
    "evidence",
    "test",
    "__tests__",
}
CONFIG_FILES = {
    ".github/workflows/ci.yml",
    ".dockerignore",
    "infrastructure/minio/policies/lakehouse-polaris.json",
    "infrastructure/trino/access-rules.json",
    "infrastructure/superset/constraints.txt",
    "infrastructure/superset/requirements.in",
}


def discover():
    for folder, dirs, names in os.walk(ROOT):
        base = Path(folder).relative_to(ROOT)
        dirs[:] = sorted(
            d
            for d in dirs
            if d not in SKIP
            and (not d.startswith(".") or base / d == Path(".github"))
            and (d != "tests" or base == Path("dbt"))
        )
        for name in sorted(names):
            path = base / name
            if (ROOT / path).is_symlink():
                continue
            if path.as_posix() in CONFIG_FILES:
                yield path.as_posix()
                continue
            if name.startswith("."):
                continue
            if (
                name.endswith("_test.py")
                or name == "conftest.py"
                or (name.startswith("test_") and name.endswith(".py"))
            ):
                continue
            if (
                path.suffix
                in {".py", ".sql", ".sh", ".toml", ".yml", ".yaml", ".ipynb", ".js", ".html", ".puml", ".iuml"}
                or (path.is_relative_to("infrastructure/trino") and path.suffix == ".properties")
                or name in {"Makefile", "Dockerfile"}
                or (path.parent == Path("dbt/seeds") and path.suffix == ".csv")
            ):
                yield path.as_posix()


def notebook_output(saved_output):
    if saved_output["output_type"] == "stream":
        return {"text": "".join(saved_output["text"])}
    if saved_output["output_type"] == "error":
        return {"error": "\n".join(saved_output["traceback"])}
    data = saved_output.get("data", {})
    if "image/png" in data:
        return {"png": "".join(data["image/png"])}
    # Keep Polars table values, never the notebook's HTML or styles.
    markup = "".join(data.get("text/html", ""))
    rows = [
        [
            html.unescape(re.sub(r"<[^>]*>", "", value))
            for value in re.findall(r"<t[dh]\b[^>]*>(.*?)</t[dh]>", row, re.S)
        ]
        for row in re.findall(r"<tr\b[^>]*>(.*?)</tr>", markup, re.S)
    ]
    if rows:
        shape = re.search(r"<small>(shape: [^<]+)</small>", markup)
        return {"rows": rows, "shape": shape[1] if shape else ""}
    return {"text": "".join(data.get("text/plain", "Không có bản văn bản để hiển thị."))}


def read_source(name):
    text = (ROOT / name).read_text(encoding="utf-8")
    if not name.endswith(".ipynb"):
        return text, None
    book = json.loads(text)
    language = book["metadata"].get("language_info", {})
    cells = []
    parts = []
    line = 1
    for cell in book["cells"]:
        source = "".join(cell["source"])
        if cell["cell_type"] != "code":
            cells.append({"type": cell["cell_type"], "source": source})
            continue
        end = line + source.count("\n")
        cells.append(
            {
                "type": "code",
                "start": line,
                "end": end,
                "execution": cell.get("execution_count"),
                "outputs": [notebook_output(output) for output in cell.get("outputs", [])],
            }
        )
        parts.append(source)
        line = end + 2
    return "\n\n".join(parts), {
        "language": language.get("name", "python").capitalize(),
        "version": language.get("version", ""),
        "cells": cells,
    }


def projection(sql):
    # Split the final SELECT at top-level commas, preserving function arguments.
    selected = re.findall(r"^SELECT\b(.*?)(?=^FROM\b)", sql, re.M | re.S | re.I)
    if not selected:
        return {}
    fields = {}
    depth = start = 0
    for match in re.finditer(r"'(?:''|[^'])*'|[(),]", selected[0] + ","):
        token = match[0]
        if token == "(":
            depth += 1
        elif token == ")":
            depth -= 1
        elif token == "," and not depth:
            expr = " ".join(selected[0][start : match.start()].split())
            name = re.search(r"(\w+)$", expr)
            if name:
                fields[name[1]] = expr
            start = match.end()
    return fields


def metadata(files, nodes, models, functions):
    content = HERE / "content"
    bi = json.loads((content / "bi.json").read_text())
    outdated = [
        name
        for name, digest in bi["hashes"].items()
        if hashlib.sha256((ROOT / "infrastructure/superset" / name).read_bytes()).hexdigest() != digest
    ]
    ddl = files["database/schema.sql"]
    catalog = {}
    for name, body in re.findall(r"^CREATE TABLE (\w+) \((.*?)^\);", ddl, re.M | re.S):
        cols = dict(re.findall(r"^\s*(?!CONSTRAINT)(\w+) +([^\n]+?)(?:,)?$", body, re.M))
        catalog["postgres." + name] = dict(columns=cols, pk=re.search(r"PRIMARY KEY \((.*?)\)", body)[1], fk={})
    for table, col, parent, key in re.findall(
        r"ALTER TABLE (\w+) .*?FOREIGN KEY\((.*?)\) REFERENCES (\w+) \((.*?)\)", ddl
    ):
        catalog["postgres." + table]["fk"][col] = [parent, key]
    for path in models.values():
        sql = files[path]
        if path.endswith(".csv"):
            continue
        columns = projection(sql)
        unique = re.search(r"unique_key\s*=\s*(\[[^]]+\]|'\w+')", sql)
        group = re.search(r"^GROUP BY ([\d, ]+)$", sql, re.M)
        grain = ""
        if unique:
            grain = str(ast.literal_eval(unique[1]))
        elif group:
            grain = ", ".join(list(columns)[int(i) - 1] for i in group[1].split(",") if int(i) <= len(columns))
        catalog[path] = dict(columns=columns, pk=grain, fk={})
    tests = []
    path = "dbt/models/oltp/gold.yml"
    for number, line in enumerate(files[path].splitlines(), 1):
        if line.startswith("- name:"):
            model = models[line.split()[-1]]
        elif line.startswith("  - name:"):
            column = line.split()[-1]
        elif "data_tests: [" in line or "accepted_values:" in line:
            rules = ["accepted_values"] if "accepted_values:" in line else line.split("[")[1].strip("]").split(", ")
            for rule in rules:
                tests.append([model, column, rule, path, number])
                if rule == "unique" and not catalog[model]["pk"]:
                    catalog[model]["pk"] = column
    silver = "dbt/models/silver/silver.yml"
    for number, line in enumerate(files[silver].splitlines(), 1):
        if line.startswith("  - name:"):
            model = models[line.split()[-1]]
        if "key: " in line:
            tests.append([model, line.split()[-1], "matches_bronze", silver, number])
    baseline = json.loads((content / "baseline.json").read_text())
    lines = {path: text.splitlines() for path, text in files.items()}
    stale = []
    for key in set(functions) | {k for k, n in nodes.items() if n.get("fileGuide")}:
        item = nodes[key]
        block = "\n".join(lines[item["path"]][item["start"] - 1 : item["end"]])
        digest = hashlib.sha256(block.encode()).hexdigest()
        if baseline.get(key) != digest:
            stale.append(key)
    technologies = json.loads((content / "technologies.json").read_text(encoding="utf-8"))
    for slug, tech in technologies.items():
        if not tech["uses"] or not set(tech["related"]) <= technologies.keys():
            raise ValueError(f"Invalid technology links: {slug}")
        for example in tech["uses"]:
            _, _, key, focus, explanation, notes = example
            node = nodes[key]
            source = lines[node["path"]]
            annotated = {}
            for marker, note in [(focus, explanation), *notes.items()]:
                matches = [i for i in range(node["start"], node["end"] + 1) if marker in source[i - 1]]
                if len(matches) != 1 or matches[0] in annotated or not note.strip():
                    raise ValueError(f"Invalid annotation for {slug} in {key}: {marker}")
                annotated[matches[0]] = note
            example[3:] = [next(iter(annotated)), [[line, annotated[line]] for line in sorted(annotated)]]
    recovery = json.loads((content / "recovery.json").read_text(encoding="utf-8"))
    for name, case, root in recovery["cases"]:
        if not {root, case["other"], case["model"]} <= nodes.keys():
            raise ValueError(f"Invalid recovery source: {name}")
        if case["query"] != "-" and case["query"] not in recovery["queries"]:
            raise ValueError(f"Missing recovery query: {name}")
        if case["level"] not in {"auto", "retry", "manual", "gap"} or len(case["path"]) != 3:
            raise ValueError(f"Invalid recovery scenario: {name}")
    terms = json.loads((content / "parameters.json").read_text())
    terms.update(json.loads((content / "columns.json").read_text()))
    return dict(
        recovery=recovery,
        technologies=technologies,
        catalog=catalog,
        bi=bi,
        stale=sorted(stale),
        outdated=outdated,
        tests=tests,
        terms=terms,
        discovered=len(list(discover())),
    )
