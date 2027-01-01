"""Build a self-contained, offline source explorer without importing project code."""

import ast
import json
import re
from pathlib import Path

from catalog import discover, metadata, read_source
from explain import explain
from walkthroughs import explain_sources

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
OUTPUT = HERE / "artifacts" / "codegraph.html"
PREFIXES = ("services/platform-app/src/", "generator/src/", "airflow/", "infrastructure/superset/")
files = {}
nodes = {}
edges = []
flows = []
models = {}
macros = {}
tables = {}
calls = []
functions = {}
definitions = {}
routes = {}
mounts = {}
imports = []
http = []


def add(key, path, kind, name, start=1, end=None, doc=""):
    """Index an exact range in the source snapshot."""
    if key in nodes:
        raise ValueError(f"Duplicate symbol {key} in {path}")
    nodes[key] = dict(path=path, kind=kind, name=name, start=start,
                      end=end or max(1, len(files[path].splitlines())), doc=doc)
    if kind in {"Module", "DAG", "Tệp", "Notebook"} or key == path:
        nodes[key]["fileGuide"] = True


def link(origin, target, kind, line):
    """Keep the source location of every reference."""
    edges.append([origin, target, kind, line])


def module(path):
    """Use the import roots of the application, Airflow and Superset containers."""
    for prefix in PREFIXES:
        if path.startswith(prefix):
            path = path[len(prefix):]
            break
    return path[:-3].replace("/", ".").removesuffix(".__init__")


def literal(node):
    """Return a literal string, leaving dynamic expressions unresolved."""
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else ""


class PythonIndex(ast.NodeVisitor):
    """Track lexical scopes and defer resolving calls until every module is known."""

    def __init__(self, path):
        """Start with the file as the scope for module-level calls."""
        self.path = path
        self.scope = self.root = module(path)
        self.aliases = {}
        self.owner = None
        self.prefix = {}
        self.commands = {}

    def visit_ImportFrom(self, node):
        """Record aliases in the declaring scope."""
        base = node.module or ""
        if node.level:
            depth = node.level - int(self.path.endswith("/__init__.py"))
            parent = self.root.split(".")
            base = ".".join((parent[:-depth] if depth else parent) + ([base] if base else []))
        imports.append((self.scope, base, node.lineno))
        for item in node.names:
            self.aliases[self.scope, item.asname or item.name] = base + "." + item.name

    def visit_Import(self, node):
        """Track qualified imports."""
        for item in node.names:
            imports.append((self.scope, item.name, node.lineno))
            if item.asname:
                self.aliases[self.scope, item.asname] = item.name

    def resolve(self, name, scope, owner):
        """Resolve local functions, class methods and imported names without guessing by suffix."""
        head, _, tail = name.partition(".")
        if head in ("self", "cls") and owner:
            return owner + "." + tail
        while True:
            if scope + "." + name in nodes:
                return scope + "." + name
            if (scope, head) in self.aliases:
                return self.aliases[scope, head] + name[len(head):]
            if scope == self.root:
                return name
            scope = scope.rsplit(".", 1)[0]

    def definition(self, node):
        """Index nested functions, classes, signatures and FastAPI handlers."""
        old, owner = self.scope, self.owner
        key = old + "." + node.name
        kind = "Hàm"
        if isinstance(node, ast.ClassDef):
            kind = "Lớp"
            self.owner = key
            definitions[key] = node
        start = min([node.lineno] + [item.lineno for item in node.decorator_list])
        add(key, self.path, kind, node.name, start, node.end_lineno, ast.get_docstring(node) or "")
        self.scope = key
        if kind == "Hàm":
            functions[key] = node
            nodes[key]["signature"] = ast.unparse(node.args)
            if node.returns:
                nodes[key]["returns"] = ast.unparse(node.returns)
            for dec in node.decorator_list:
                if isinstance(dec, ast.Call) and isinstance(dec.func, ast.Attribute):
                    if dec.func.attr in ("get", "put", "post", "patch", "delete") and dec.args:
                        router = ast.unparse(dec.func.value)
                        routes[key] = (self.root + "." + router, dec.func.attr.upper(),
                                       self.prefix.get(router, "") + literal(dec.args[0]))
                        nodes[key]["kind"] = "API"
        self.generic_visit(node)
        self.scope, self.owner = old, owner

    visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = definition

    def visit_Assign(self, node):
        """Read FastAPI prefixes, ORM tables and the generator command registry."""
        if self.root == "datagen.cli" and ast.unparse(node.targets[0]) == "PRESET_COMMANDS":
            if isinstance(node.value, ast.Dict):
                for command, handler in zip(node.value.keys, node.value.values):
                    if literal(command) and isinstance(handler, ast.Name):
                        self.commands[literal(command)] = handler.id
        if ast.unparse(node.targets[0]) == "__tablename__" and literal(node.value):
            link(self.scope, "postgres." + literal(node.value), "Ánh xạ ORM", node.lineno)
        if isinstance(node.value, ast.Call) and ast.unparse(node.value.func) == "APIRouter":
            for arg in node.value.keywords:
                if arg.arg == "prefix":
                    self.prefix[ast.unparse(node.targets[0])] = literal(arg.value)
        self.generic_visit(node)

    def visit_Call(self, node):
        """Capture direct calls and explicit callback registrations at their call sites."""
        name = ast.unparse(node.func)
        if self.root.startswith("platform_app.ui.scenarios.") and name in ("ctx.call", "ctx.admin_call"):
            if len(node.args) >= 2 and literal(node.args[1]):
                route = literal(node.args[0]) + " /api/v1" + literal(node.args[1]).split("?")[0]
                http.append((self.scope, route, node.lineno))
            name = "platform_app.ui.scenarios.steps.Attempt." + node.func.attr
        if name.endswith(".include_router") and node.args:
            arg = ast.unparse(node.args[0])
            target = self.aliases.get((self.root, arg))
            if target:
                mounts[target] = self.prefix.get(name.split(".")[0], "")
        if self.commands and name == "PRESET_COMMANDS[args.command]":
            for command, handler in self.commands.items():
                calls.append((self, self.scope, self.owner, handler, node.lineno, "Lệnh " + command))
        else:
            calls.append((self, self.scope, self.owner, name, node.lineno, "Gọi"))
        for arg in node.args + [kw.value for kw in node.keywords]:
            if isinstance(arg, (ast.Name, ast.Attribute)):
                calls.append((self, self.scope, self.owner, ast.unparse(arg), arg.lineno,
                              "Depends" if name == "Depends" else "Truyền hàm"))
        self.generic_visit(node)


def resolve_calls():
    """Preserve unresolved call expressions separately from confirmed internal links."""
    for origin, target, line in imports:
        if target in nodes and target != origin:
            link(origin, target, "Import", line)
    for index, scope, owner, name, line, kind in calls:
        target = index.resolve(name, scope, owner)
        if target in nodes and nodes[target]["kind"] in ("API", "Hàm", "Lớp"):
            if kind == "Gọi" or nodes[target]["kind"] != "Lớp":
                link(scope, target, kind, line)
        elif kind == "Gọi":
            nodes[scope].setdefault("other", []).append([line, name])
    for key, (router, verb, path) in routes.items():
        nodes[key]["route"] = verb + " " + mounts.get(router, "") + path
    endpoints = {nodes[key]["route"]: key for key in routes}
    for scope, route, line in http:
        if route in endpoints:
            link(scope, endpoints[route], "HTTP", line)


def index_sql(path, source):
    """Identify dbt models, macro definitions and PostgreSQL table declarations."""
    name = Path(path).stem
    kind = "SQL"
    if path.startswith(("dbt/models/", "dbt/seeds/")):
        kind = "Silver" if "/silver/" in path else "Gold"
        models[name] = path
    add(path, path, kind, name)
    for match in re.finditer(r"{%-?\s*macro\s+(\w+).*?{%-?\s*endmacro\s*-?%}", source, re.S):
        key = macros[match[1]] = "macro." + match[1]
        add(key, path, "Macro", match[1], source.count("\n", 0, match.start()) + 1,
            source.count("\n", 0, match.end()) + 1)
    for match in re.finditer(r"^CREATE TABLE (\w+)\s*\(.*?;", source, re.M | re.S):
        key = "postgres." + match[1]
        add(key, path, "PostgreSQL", match[1], source.count("\n", 0, match.start()) + 1,
            source.count("\n", 0, match.end()) + 1)


def lineage():
    """Follow literal dbt dependencies and the project's live() wrapper."""
    for key, item in list(nodes.items()):
        path = item["path"]
        if not path.endswith(".sql") or (path.startswith("dbt/macros/") and item["kind"] != "Macro"):
            continue
        for number, line in enumerate(files[path].splitlines(), 1):
            if not item["start"] <= number <= item["end"]:
                continue
            line = line.split("--")[0]
            for match in re.finditer(r"""\b(ref|live)\(\s*['"](\w+)['"]""", line):
                link(key, models[match[2]], match[1], number)
            for table in re.findall(r"""source\(\s*['"]bronze['"],\s*['"](\w+)['"]""", line):
                link(key, "bronze." + table, "source", number)
            for macro in re.findall(r"\b(\w+)\(", line):
                if macro in macros and key != macros[macro]:
                    link(key, macros[macro], "Macro", number)


def airflow_tables(tree, path):
    """Read TableSpec declarations without running DAGs."""
    for item in ast.walk(tree):
        if not isinstance(item, ast.Call) or ast.unparse(item.func) != "TableSpec":
            continue
        name, cursor, pk = [literal(arg) for arg in item.args[:3]]
        tables[name] = any(kw.arg == "full_load" and ast.literal_eval(kw.value) for kw in item.keywords)
        add("bronze." + name, path, "Bronze", name, item.lineno, item.end_lineno,
            f"Khóa {pk} · Cột thời gian {cursor} · " + ("Nạp toàn bộ" if tables[name] else "Nạp tăng dần"))
        add("staging." + name, path, "Staging", name, item.lineno, item.end_lineno)
        nodes["bronze." + name]["spec"] = dict(pk=pk, cursor=cursor, full=tables[name],
                                                 columns_line=item.args[3].lineno,
                                                 columns=ast.literal_eval(item.args[3]),
                                                 excluded=next((ast.literal_eval(kw.value) for kw in item.keywords
                                                                if kw.arg == "excluded"), ()))
        link("staging." + name, "postgres." + name, "Nguồn OLTP", item.lineno)
        link("bronze." + name, "staging." + name, "Nạp", item.lineno)


def airflow_flows():
    """Map the five DAGs to the operators and dbt selections declared in this repository."""
    titles = dict(init="Khởi tạo", incremental_daily="Nạp tăng dần", full_daily="Nạp danh mục",
                  sync="Đồng bộ", purge="Dọn dữ liệu")
    reference = re.search(r"REFERENCE_GOLD = frozenset\((\{.*?\})\)", files["airflow/tasks/dbt.py"])
    refs = ast.literal_eval(reference[1])
    for slug, title in titles.items():
        root = "dags.lakehouse_oltp_" + slug
        path = nodes[root]["path"]
        source = files[path]
        groups = {stmt.lineno: stmt.end_lineno for stmt in ast.walk(definitions[root])
                  if isinstance(stmt, (ast.With, ast.Assign))}
        steps = [root]
        for match in re.finditer(r'python_callable=oltp\.(\w+)|gold = gold_task_group|with TaskGroup\("silver"\)|silver_gold = BashOperator', source):
            line = source.count("\n", 0, match.start()) + 1
            if match[1]:
                step = "tasks.oltp." + match[1]
            elif match[0].startswith("silver_gold"):
                step = macros["purge_deleted"]
            else:
                gold = match[0].startswith("gold")
                step = root + (".gold" if gold else ".silver")
                add(step, path, "dbt", "Gold" if gold else "Silver", line, groups[line],
                    "Nhóm mô hình theo bộ chọn của DAG. Xem từng mô hình để lần theo nguồn dữ liệu.")
                link(root, step, "Nhóm", line)
                if gold:
                    link(step, "tasks.dbt.gold_task_group", "Điều phối", line)
                for name, model in models.items():
                    if (nodes[model]["kind"] == "Gold") != gold:
                        continue
                    ref = name in refs if gold else tables[name]
                    if slug != "init" and ref != (slug == "full_daily"):
                        continue
                    link(step, model, "Chọn", line)
                if gold and slug != "full_daily":
                    link(step, macros["publish_gold"], "Sau kiểm thử", line)
            if step not in steps:
                steps.append(step)
        if slug == "incremental_daily":
            link(root, "dags.lakehouse_oltp_full_daily", "Chờ trước Gold",
                 source[:source.index("external_dag_id=")].count("\n") + 1)
        flows.append([title, steps])


def build():
    """Generate the offline HTML snapshot, failing on broken graph references."""
    for name in sorted(discover()):
        path = Path(name)
        source, notebook = read_source(name)
        files[name] = source
        if notebook:
            add(name, name, "Notebook", path.name)
            nodes[name]["notebook"] = notebook
        elif path.suffix == ".py":
            tree = ast.parse(source, filename=name)
            key = module(name)
            definitions[key] = tree
            kind = "DAG" if name.startswith("airflow/dags/") else "Module"
            add(key, name, kind, path.name, doc=ast.get_docstring(tree) or "")
            PythonIndex(name).visit(tree)
            if key == "lakehouse.oltp.sources":
                airflow_tables(tree, name)
        elif path.suffix in (".sql", ".csv"):
            index_sql(name, source)
        else:
            add(name, name, "Tệp", path.name)
    resolve_calls()
    lineage()
    airflow_flows()
    flows.extend([
        ["Sinh dữ liệu", ["database.seeds.seed_catalog.seed", "datagen.cli.main", "datagen.cli._generate",
                         "datagen.oltp.run.generate", "datagen.oltp.run._load_history", "datagen.cli._verify"]],
        ["Đặt hàng", ["platform_app.ui.scenarios.flows.purchase", "platform_app.ui.scenarios.steps.buy",
                     "platform_app.api.modules.checkout.router.create_checkout",
                     "platform_app.api.modules.checkout.service.checkout", "platform_app.api.modules.checkout.service.checkout._work"]],
        ["Doanh thu", ["postgres.orders", "staging.orders", "bronze.orders", models["orders"], models["fact_order"], models["mart_sales_daily"]]],
        ["Giao diện", ["platform_app.ui.app.main", "platform_app.ui.views.scenarios.render", "platform_app.ui.views.access.render"]],
        ["Superset", ["sync_dashboard.sync", "sync_dashboard.sync_dashboard", "dashboard.chart_payload"]],
        ["dbt · Nạp đơn hàng", ["dbt/dbt_project.yml", "dbt/models/sources.yml", models["orders"],
                                macros["watermark"], macros["in_changed"], models["fact_order"], models["mart_orders_daily"]]],
        ["dbt · Công bố Gold", ["tasks.dbt.gold_task_group", "dbt/models/oltp/gold.yml",
                               "dbt/tests/oltp/sales_marts_agree.sql", macros["publish_gold"], "retail"]],
        ["Phân quyền BI", ["access_sync", "retail", "infrastructure/trino/access-rules.json",
                           "infrastructure/trino/catalog/lakehouse.properties", "infrastructure/minio/policies/lakehouse-polaris.json"]],
        ["Khởi động", ["Makefile", "docker-compose.yml", "services/platform-app/start.sh",
                        "platform_app.api.main", "platform_app.api.routes.router", "platform_app.ui.app"]],
    ])
    for key in nodes:
        if key.startswith("platform_app.ui.scenarios.flows.") and nodes[key]["kind"] == "Hàm":
            if nodes[key]["name"] != "purchase":
                flows.append(["Mô phỏng · " + nodes[key]["name"], [key] + list(dict.fromkeys(
                    b for a, b, kind, _ in edges if a == key and kind in ("Gọi", "HTTP")
                ))])
    edges.sort(key=lambda edge: edge[3])
    for a, b, _, line in edges:
        assert a in nodes and b in nodes and 1 <= line <= len(files[nodes[a]["path"]].splitlines()), (a, b, line)
    for _, steps in flows:
        for step in steps:
            assert step in nodes, step
    explain(functions, nodes, edges, files)
    atlas = metadata(files, nodes, models, functions)
    explain_sources(nodes, files, edges, definitions, atlas)
    payload = json.dumps(dict(atlas=atlas, files=files, nodes=nodes, edges=edges, flows=flows), ensure_ascii=False).replace("<", r"\u003c")
    template = (HERE / "template.html").read_text(encoding="utf-8")
    scripts = "\n".join((HERE / name).read_text(encoding="utf-8") for name in ("study.js", "explorer.js", "notebook.js"))
    template = template.replace("/*EXPLORER*/", scripts)
    OUTPUT.parent.mkdir(exist_ok=True)
    OUTPUT.write_text(template.replace("/*GRAPH*/", payload), encoding="utf-8")
    print(f"{len(files)} files, {len(nodes)} nodes, {len(edges)} edges, {len(routes)} routes → {OUTPUT}")


if __name__ == "__main__":
    build()
