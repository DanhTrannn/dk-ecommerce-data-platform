"""Local admin-only BI PoC; warehouse writes remain denied by Trino/Polaris."""

import os

from sqlalchemy.engine import URL

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
if len(SECRET_KEY) < 32:
    raise ValueError("Set SUPERSET_SECRET_KEY to at least 32 random characters")
if not os.environ.get("SUPERSET_DB_PASSWORD"):
    raise ValueError("Set SUPERSET_DB_PASSWORD before starting BI")
SQLALCHEMY_DATABASE_URI = URL.create(
    "postgresql+psycopg2",
    username=os.environ.get("SUPERSET_DB_USER", "superset"),
    password=os.environ["SUPERSET_DB_PASSWORD"],
    host=os.environ.get("SUPERSET_DB_HOST", "postgres"),
    port=5432,
    database=os.environ.get("SUPERSET_DB_NAME", "superset"),
).render_as_string(hide_password=False)
SQLALCHEMY_TRACK_MODIFICATIONS = False
WTF_CSRF_ENABLED = True
SESSION_COOKIE_NAME = "superset_session"
SESSION_COOKIE_HTTPONLY = True
SESSION_COOKIE_SAMESITE = "Lax"
SESSION_COOKIE_SECURE = os.environ.get("SUPERSET_COOKIE_SECURE", "false").lower() == "true"
ENABLE_PROXY_FIX = os.environ.get("SUPERSET_PROXY_FIX", "false").lower() == "true"
TALISMAN_ENABLED = False  # Local HTTP only; shared/public deployment is outside this PoC.
FEATURE_FLAGS = {
    "ENABLE_TEMPLATE_PROCESSING": False,
    "GLOBAL_ASYNC_QUERIES": False,
    "THUMBNAILS_SQLA_LISTENERS": False,
    "DASHBOARD_RBAC": True,
}
CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
DATA_CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
APP_NAME = "Retail Lakehouse BI"
ROW_LIMIT = 10000
SQL_MAX_ROW = 10000
SUPERSET_WEBSERVER_TIMEOUT = 120
THEME_DEFAULT = {
    "token": {
        "brandAppName": "D&K Analytics",
        "colorPrimary": "#1e3a8a",
        "colorLink": "#1e3a8a",
        "colorSuccess": "#15803d",
        "colorWarning": "#b45309",
        "colorError": "#b91c1c",
        "colorInfo": "#2563eb",
        "colorBgBase": "#ffffff",
        "colorBgLayout": "#f8fafc",
        "colorBgContainer": "#ffffff",
        "colorBgElevated": "#ffffff",
        "colorText": "#0f172a",
        "colorTextSecondary": "#475569",
        "colorTextTertiary": "#64748b",
        "colorBorder": "#cbd5e1",
        "colorBorderSecondary": "#e2e8f0",
        "colorFillSecondary": "#f1f5f9",
        "fontFamily": "Inter, system-ui, -apple-system, BlinkMacSystemFont, Segoe UI, sans-serif",
        "fontSize": 13,
        "borderRadius": 8,
        "controlHeight": 34,
    },
    "components": {
        "Button": {"fontWeight": 550, "primaryShadow": "none", "defaultShadow": "none"},
        "Card": {"borderRadiusLG": 12},
        "Table": {"headerBg": "#f1f5f9", "headerColor": "#334155", "borderColor": "#e2e8f0"},
        "Tabs": {"itemSelectedColor": "#1e3a8a", "itemHoverColor": "#1e3a8a", "inkBarColor": "#1e3a8a"},
        "Select": {"optionSelectedBg": "#eff6ff", "optionSelectedColor": "#1e3a8a"},
        "Menu": {"itemSelectedBg": "#eff6ff", "itemSelectedColor": "#1e3a8a"},
    },
    "algorithm": "default",
}
EXTRA_CATEGORICAL_COLOR_SCHEMES = [
    {
        "id": "retailMuted",
        "description": "Muted analytical palette inspired by dashboard best practices",
        "label": "Retail Muted",
        "isDefault": True,
        "colors": [
            "#4e79a7",
            "#76b7b2",
            "#9ca3af",
            "#e15759",
            "#edc948",
            "#59a14f",
            "#f28e2b",
            "#b07aa1",
        ],
    }
]
EXTRA_SEQUENTIAL_COLOR_SCHEMES = [
    {
        "id": "retailBlues",
        "description": "Clean slate-blue sequential scale",
        "isDiverging": False,
        "label": "Retail Blues",
        "isDefault": True,
        "colors": ["#f1f5f9", "#cbd5e1", "#93c5fd", "#60a5fa", "#4e79a7", "#1e3a8a"],
    }
]
