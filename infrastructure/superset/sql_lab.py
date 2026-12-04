"""Provision the opt-in, separately scoped SQL Lab connection."""

import json
import os

SQL_ANALYST_ROLE = "bi_sql_analyst"
SQL_LAB_DATABASE = "Retail Gold SQL Lab (read only)"
SQL_LAB_PERMISSIONS = (
    ("menu_access", "SQL Lab"),
    ("menu_access", "SQL Editor"),
    ("can_read", "SQLLab"),
    ("can_execute_sql_query", "SQLLab"),
    ("can_read", "Database"),
    ("can_get", "TabStateView"),
    ("can_post", "TabStateView"),
    ("can_put", "TabStateView"),
    ("can_activate", "TabStateView"),
    ("can_delete", "TabStateView"),
    ("can_post", "TableSchemaView"),
    ("can_expanded", "TableSchemaView"),
    ("can_delete", "TableSchemaView"),
)


def trino_tls_options():
    return {"http_scheme": "https", "verify": os.environ["TRINO_CA_FILE"]}


def configure_trino_tls(database):
    extra = json.loads(database.extra or "{}")
    connect_args = extra.setdefault("engine_params", {}).setdefault("connect_args", {})
    connect_args.update(trino_tls_options())
    database.extra = json.dumps(extra)


def sql_lab_permissions(session, security_manager):
    password = os.environ.get("TRINO_SQL_LAB_PASSWORD")
    if not password:
        return []

    from sqlalchemy.engine import URL
    from superset.models.core import Database

    database = session.query(Database).filter_by(database_name=SQL_LAB_DATABASE).one_or_none()
    if database is None:
        database = Database(database_name=SQL_LAB_DATABASE)
        session.add(database)
    uri = URL.create(
        "trino",
        username="sql_lab_reader",
        password=password,
        host=os.environ.get("SUPERSET_TRINO_HOST", "trino"),
        port=int(os.environ.get("SUPERSET_TRINO_PORT", "8443")),
        database="lakehouse/gold",
    )
    database.set_sqlalchemy_uri(uri.render_as_string(hide_password=False))
    database.expose_in_sqllab = True
    database.allow_dml = False
    database.allow_ctas = False
    database.allow_cvas = False
    database.allow_file_upload = False
    database.allow_run_async = False
    database.impersonate_user = False
    configure_trino_tls(database)
    session.flush()

    permissions = []
    for action, resource in (*SQL_LAB_PERMISSIONS, ("database_access", database.perm)):
        permission = security_manager.find_permission_view_menu(action, resource)
        if permission is None:
            raise RuntimeError(f"Initialize Superset before granting SQL Lab permission {action}:{resource}")
        permissions.append(permission)
    return permissions
