import re
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import TaskGroup

DBT_PROJECT = Path("/opt/project/dbt")
GOLD_TESTS = "path:tests/oltp"
# dbt runs on Trino, so its tasks get their own pool instead of the one bounding the Python tasks' memory.
DBT_POOL = "lakehouse_dbt"
# Gold built only from reference data, by lakehouse_oltp_full_daily; everything else is built from transactions.
REFERENCE_GOLD = frozenset({"calendar_events", "delivery_sla", "dim_city", "dim_product", "dim_store", "dim_variant"})
# Marts read Gold through the live() macro, which wraps ref(); both name a parent.
REF = re.compile(r"""(?:ref|live)\(\s*['"]([a-z0-9_]+)['"]\s*\)""")


def gold_seeds(project=DBT_PROJECT):
    """Return Gold seed names from the CSV files mounted with the dbt project."""
    return {path.stem for path in (project / "seeds").glob("*.csv")}


def gold_dependencies(project=DBT_PROJECT):
    """Map each Gold model and seed to the Gold models and seeds its SQL refs."""
    models = sorted((project / "models" / "oltp").glob("*.sql"))
    seeds = gold_seeds(project)
    names = seeds | {path.stem for path in models}
    graph = {name: () for name in sorted(seeds)}
    for path in models:
        dependencies = []
        for parent in REF.findall(path.read_text()):
            if parent in names and parent not in dependencies:
                dependencies.append(parent)
        graph[path.stem] = tuple(dependencies)
    return graph


def dbt_command(verb, select):
    """Build a dbt invocation, reserving cross-model tests for the final Gold task."""
    exclude = f" --exclude {GOLD_TESTS}" if verb == "build" else ""
    selector = " " if verb == "run-operation" else " --select "
    return f'echo "DBT_AS_OF=$DBT_AS_OF" && dbt {verb}{selector}{select}{exclude}'


def dbt_env(node):
    """Give parallel tasks separate writable directories outside the read-only project."""
    work = "/tmp/dbt/{{ run_id }}/" + node
    return {
        "DBT_PROJECT_DIR": str(DBT_PROJECT),
        "DBT_PROFILES_DIR": str(DBT_PROJECT),
        "DBT_TARGET_PATH": work,
        "DBT_LOG_PATH": work,
        "DBT_AS_OF": "{{ dag_run.run_after.isoformat() }}",
        "DBT_USE_COLORS": "false",
        "DBT_PARTIAL_PARSE": "false",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }


def gold_task_group(full_refresh, reference=None, outlets=None):
    """Build the Gold tasks: the reference nodes, the others (with the Gold tests), or every node when None."""
    refresh = " --full-refresh" if full_refresh else ""
    with TaskGroup("gold") as group:
        graph = gold_dependencies()
        seeds = gold_seeds()
        models = {}
        for node in graph:
            is_reference = node in REFERENCE_GOLD
            if reference is not None and is_reference != reference:
                continue

            if node in seeds:
                command = dbt_command("seed", node)
            else:
                command = dbt_command("build", node) + refresh
            models[node] = BashOperator(
                task_id=node,
                bash_command=command,
                env=dbt_env(node),
                append_env=True,
                pool=DBT_POOL,
            )

        for node, task in models.items():
            for parent in graph[node]:
                if parent in models:
                    models[parent] >> task

        if not reference:
            checks = BashOperator(
                task_id="tests",
                bash_command=dbt_command("test", GOLD_TESTS),
                env=dbt_env("tests"),
                append_env=True,
                pool=DBT_POOL,
            )
            publish = BashOperator(
                task_id="publish",
                bash_command=dbt_command("run-operation", "publish_gold"),
                env=dbt_env("publish"),
                append_env=True,
                pool=DBT_POOL,
                outlets=outlets,
            )
            list(models.values()) >> checks >> publish
    return group
