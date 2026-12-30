"""Synchronize Superset dashboard RBAC, row-level security, and mapped API user roles."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dashboard import asset_uuid
from retail import DASHBOARD_ROLES, STORE_SCOPED_DATASETS
from sales import fingerprint as original_sales_fingerprint
from sql_lab import SQL_ANALYST_ROLE, sql_lab_permissions

ROLE_TO_BI = {
    "admin": "bi_admin",
    "sales_manager": "bi_sales_manager",
    "store_manager": "bi_store_manager",
    "inventory_manager": "bi_inventory_manager",
    "operations_manager": "bi_operations_manager",
    "marketing_manager": "bi_marketing_manager",
    "system_admin": "bi_system_admin",
}

ALLOWED_PERMISSIONS = (
    ("can_dashboard", "Superset"),
    ("can_read", "Dashboard"),
    ("can_read", "Chart"),
    ("can_read", "Dataset"),
    ("can_read", "DashboardFilterStateRestApi"),
    ("can_write", "DashboardFilterStateRestApi"),
    ("can_read", "DashboardPermalinkRestApi"),
    ("menu_access", "Home"),
    ("menu_access", "Dashboards"),
)


@dataclass(frozen=True)
class MappingEntry:
    superset_username: str
    api_public_id: str
    sql_lab: bool = False


@dataclass(frozen=True)
class IdentityRecord:
    public_id: str
    role: str
    status: str
    store_id: int | None


def load_access_mapping() -> list[MappingEntry]:
    raw_json = os.environ.get("SUPERSET_ACCESS_MAPPING_JSON", "").strip()
    if not raw_json:
        mapping_path = os.environ.get("SUPERSET_ACCESS_MAPPING_FILE", "").strip()
        if not mapping_path:
            default_path = Path("/app/project/access_mapping.json")
            if not default_path.is_file():
                return []
            mapping_path = str(default_path)
        raw_json = Path(mapping_path).read_text(encoding="utf-8")

    payload = json.loads(raw_json)
    entries: list[MappingEntry] = []
    seen_users: set[str] = set()
    seen_ids: set[str] = set()
    for item in payload.get("users", []):
        username = str(item.get("superset_username", "")).strip()
        public_id = str(item.get("api_public_id", "")).strip()
        if not username or not public_id:
            raise ValueError("Each access mapping entry requires non-empty superset_username and api_public_id")
        if username in seen_users or public_id in seen_ids:
            raise ValueError(f"Duplicate access mapping entry for {username} / {public_id}")
        seen_users.add(username)
        seen_ids.add(public_id)
        sql_lab = item.get("sql_lab", False)
        if not isinstance(sql_lab, bool):
            raise ValueError(f"sql_lab must be a boolean for {username}")
        entries.append(MappingEntry(superset_username=username, api_public_id=public_id, sql_lab=sql_lab))
    return entries


def resolve_user_bi_roles(identity: IdentityRecord | None, *, sql_lab: bool = False) -> frozenset[str]:
    if identity is None or identity.status != "active":
        return frozenset()
    bi_role = ROLE_TO_BI.get(identity.role)
    if bi_role is None:
        return frozenset()
    if identity.role == "store_manager":
        if identity.store_id is None:
            return frozenset()
        return frozenset({bi_role, f"bi_store_{int(identity.store_id)}"})
    if sql_lab and identity.store_id is None and identity.role in {"admin", "sales_manager"}:
        return frozenset({bi_role, SQL_ANALYST_ROLE})
    return frozenset({bi_role})


def fetch_source_identities(public_ids: list[str]) -> dict[str, IdentityRecord]:
    if not public_ids:
        return {}
    import psycopg2

    uri = os.environ.get("SUPERSET_ECOMMERCE_DB_URI", "").strip()
    if uri:
        conn = psycopg2.connect(uri)
    else:
        user = os.environ.get("POSTGRES_ECOMMERCE_READER_USER") or os.environ.get(
            "POSTGRES_ECOMMERCE_USER", "ecommerce_reader"
        )
        password = os.environ.get("POSTGRES_ECOMMERCE_READER_PASSWORD") or os.environ.get(
            "POSTGRES_ECOMMERCE_PASSWORD", ""
        )
        conn = psycopg2.connect(
            host=os.environ.get("POSTGRES_ECOMMERCE_HOST", "postgres"),
            port=int(os.environ.get("POSTGRES_ECOMMERCE_PORT", "5432")),
            dbname=os.environ.get("POSTGRES_ECOMMERCE_DB", "ecommerce"),
            user=user,
            password=password,
        )
    try:
        conn.set_session(readonly=True, autocommit=False)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT public_id::text, role, status, store_id
                FROM public.customers
                WHERE public_id::text = ANY(%s)
                """,
                (public_ids,),
            )
            rows = cur.fetchall()
        conn.commit()
    finally:
        conn.close()

    return {
        row[0]: IdentityRecord(
            public_id=row[0],
            role=row[1],
            status=row[2],
            store_id=int(row[3]) if row[3] is not None else None,
        )
        for row in rows
    }


def _ensure_role(security_manager: Any, role_name: str) -> Any:
    role = security_manager.find_role(role_name)
    if role is None:
        role = security_manager.add_role(role_name)
    if role is None:
        raise RuntimeError(f"Could not create Superset role {role_name}")
    return role


def _retired_city_role(name: str) -> bool:
    prefix, _, scope_id = name.rpartition("_")
    return name == "bi_city_planner" or (prefix == "bi_city" and scope_id.isdecimal())


def _managed_role(name: str) -> bool:
    prefix, _, scope_id = name.rpartition("_")
    return (
        name == SQL_ANALYST_ROLE
        or name in ROLE_TO_BI.values()
        or (prefix == "bi_store" and scope_id.isdecimal())
        or _retired_city_role(name)
    )


def _find_store_tables(session: Any) -> list[Any]:
    """Find retail datasets that require store-level access rules."""
    from superset.connectors.sqla.models import SqlaTable

    prefixes = tuple(f"retail_{name}_" for name in STORE_SCOPED_DATASETS)
    store_tables = []
    for table in session.query(SqlaTable).all():
        if table.table_name.startswith(prefixes):
            store_tables.append(table)
    return store_tables


def _upsert_rls_rule(
    session: Any,
    *,
    name: str,
    filter_type: str,
    group_key: str | None,
    clause: str,
    roles: list[Any],
    tables: list[Any],
) -> None:
    from superset.connectors.sqla.models import RowLevelSecurityFilter

    rule = session.query(RowLevelSecurityFilter).filter_by(name=name).one_or_none()
    if rule is None:
        rule = RowLevelSecurityFilter(name=name)
        session.add(rule)
    rule.filter_type = filter_type
    rule.group_key = group_key
    rule.clause = clause
    rule.roles = roles
    rule.tables = tables


def sync_rls_rules(session: Any, role_map: dict[str, Any], *, store_ids: set[int]) -> None:
    from superset.connectors.sqla.models import RowLevelSecurityFilter

    active_names = set()
    tables = _find_store_tables(session)
    if tables:
        base_name = "rls_store_base_deny"
        scope_roles = {store_id: role_map[f"bi_store_{store_id}"] for store_id in sorted(store_ids)}
        _upsert_rls_rule(
            session,
            name=base_name,
            filter_type="Base",
            group_key=None,
            clause="1 = 0",
            roles=[role_map["Admin"], role_map["bi_admin"], *scope_roles.values()],
            tables=tables,
        )
        active_names.add(base_name)
        for store_id, role in scope_roles.items():
            name = f"rls_store_{store_id}"
            _upsert_rls_rule(
                session,
                name=name,
                filter_type="Regular",
                group_key="store_scope",
                clause=f"store_key = {store_id}",
                roles=[role],
                tables=tables,
            )
            active_names.add(name)

    for rule in session.query(RowLevelSecurityFilter).all():
        if rule.name.startswith("rls_store_") and rule.name not in active_names:
            session.delete(rule)


def find_retail_dashboard(session: Any, key: str) -> Any:
    from superset.models.dashboard import Dashboard

    dashboard = session.query(Dashboard).filter_by(uuid=asset_uuid("dashboard", key)).one_or_none()
    if dashboard is None and key == "sales":
        legacy_uuid = asset_uuid(original_sales_fingerprint(), "dashboard")
        dashboard = session.query(Dashboard).filter_by(uuid=legacy_uuid).one_or_none()
    return dashboard


def sync_dashboard_roles(session: Any, role_map: dict[str, Any]) -> None:
    retired_dashboard = find_retail_dashboard(session, "city")
    if retired_dashboard is not None:
        retired_dashboard.published = False
        retired_dashboard.roles = []
    for key, required_roles in DASHBOARD_ROLES.items():
        dashboard = find_retail_dashboard(session, key)
        if dashboard is not None:
            dashboard.roles = [role_map[name] for name in required_roles]


def sync_access_controls(session: Any, security_manager: Any) -> dict[str, Any]:
    """Reconcile managed BI roles for mapped and previously managed users."""
    entries = load_access_mapping()
    admin_username = os.environ.get("SUPERSET_ADMIN_USER", "admin")
    if any(entry.superset_username.casefold() == admin_username.casefold() for entry in entries):
        raise ValueError("Map business BI users separately from the Superset bootstrap admin")
    identities = fetch_source_identities([entry.api_public_id for entry in entries])
    analyst_permissions = sql_lab_permissions(session, security_manager)

    target_by_username: dict[str, frozenset[str]] = {}
    store_ids: set[int] = set()

    for entry in entries:
        identity = identities.get(entry.api_public_id)
        roles = resolve_user_bi_roles(identity, sql_lab=entry.sql_lab and bool(analyst_permissions))
        target_by_username[entry.superset_username] = roles
        if identity is not None and identity.role == "store_manager" and identity.store_id is not None and roles:
            store_ids.add(identity.store_id)

    business_roles = set(ROLE_TO_BI.values())
    needed_role_names = set(business_roles)
    for role_set in target_by_username.values():
        needed_role_names.update(role_set)

    role_map = {name: _ensure_role(security_manager, name) for name in sorted(needed_role_names)}
    permissions = []
    for action, resource in ALLOWED_PERMISSIONS:
        permission = security_manager.find_permission_view_menu(action, resource)
        if permission is not None:
            permissions.append(permission)
    for name, role in role_map.items():
        role.permissions = permissions if name in business_roles else []
    analyst_role = role_map.get(SQL_ANALYST_ROLE) or security_manager.find_role(SQL_ANALYST_ROLE)
    if analyst_role is not None:
        analyst_role.permissions = analyst_permissions
    admin_role = security_manager.find_role("Admin")
    if admin_role is None:
        raise RuntimeError("Initialize the Superset Admin role before synchronizing access")
    role_map["Admin"] = admin_role

    all_users = session.query(security_manager.user_model).all()
    users_by_name = {user.username: user for user in all_users}

    counts = {"granted": 0, "updated": 0, "revoked": 0, "unchanged": 0, "missing_superset_users": []}
    candidates = set(target_by_username)
    for user in all_users:
        if user.username == admin_username:
            continue
        if any(_managed_role(role.name) for role in user.roles):
            candidates.add(user.username)

    for username in sorted(candidates):
        user = users_by_name.get(username)
        if user is None:
            counts["missing_superset_users"].append(username)
            continue
        current_roles = {r.name for r in user.roles}
        target_bi = set(target_by_username.get(username, frozenset()))
        if current_roles == target_bi:
            counts["unchanged"] += 1
            continue
        # Role permissions are additive, including permissions from the default Gamma role.
        user.roles = [role_map[name] for name in sorted(target_bi)]
        if not target_bi:
            counts["revoked"] += 1
        elif not any(_managed_role(name) for name in current_roles):
            counts["granted"] += 1
        else:
            counts["updated"] += 1

    sync_rls_rules(session, role_map, store_ids=store_ids)
    sync_dashboard_roles(session, role_map)
    for role in security_manager.get_all_roles():
        if _retired_city_role(role.name):
            for rule in list(role.row_level_security_filters):
                rule.roles.remove(role)
            session.delete(role)
    session.flush()
    return {
        **counts,
        "managed_stores": sorted(store_ids),
        "synced_at": datetime.now(timezone.utc).isoformat(),
    }


def main() -> dict[str, Any]:
    from superset.app import create_app
    from superset import db, security_manager

    app = create_app()
    with app.app_context():
        try:
            result = sync_access_controls(db.session, security_manager)
            db.session.commit()
            return result
        except BaseException:
            db.session.rollback()
            raise


if __name__ == "__main__":
    print("SUPERSET_ACCESS_RESULT " + json.dumps(main(), ensure_ascii=False), flush=True)
