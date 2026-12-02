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
APP_NAME = "D&K Analytics"
ROW_LIMIT = 10000
SQL_MAX_ROW = 10000
SUPERSET_WEBSERVER_TIMEOUT = 120
THEME_DEFAULT = {
    "token": {
        "brandAppName": "D&K Analytics",
        "brandLogoUrl": "/static/assets/images/dk-logo.svg",
        "brandLogoHref": "/",
        "brandLogoAlt": "D&K Analytics",
        "brandLogoHeight": "32px",
        "brandLogoMargin": "12px 0",
        "colorPrimary": "#007FA8",
        "colorInfo": "#007FA8",
        "colorSuccess": "#16852D",
        "colorWarning": "#D97706",
        "colorError": "#DC2626",
        "colorBgLayout": "#ECEFF2",
        "colorBgContainer": "#FFFFFF",
        "colorBgElevated": "#FFFFFF",
        "colorText": "#101828",
        "colorTextSecondary": "#667085",
        "colorBorder": "#D6DCE5",
        "colorBorderSecondary": "#E5E7EB",
        "fontFamily": "Inter, system-ui, sans-serif",
        "fontSize": 13,
        "borderRadius": 8,
        "borderRadiusLG": 12,
        "controlHeight": 36,
    },
    "components": {
        "Card": {"bodyPadding": 16},
        "Table": {
            "headerBg": "#F8FAFC",
            "headerColor": "#475467",
            "rowHoverBg": "#F3F6F9",
            "borderColor": "#D6DCE5",
            "cellPaddingBlock": 10,
            "cellPaddingInline": 14,
        },
        "Tabs": {
            "inkBarColor": "#007FA8",
            "itemSelectedColor": "#007FA8",
            "itemColor": "#667085",
        },
        "Button": {"primaryShadow": "none"},
    },
    "algorithm": "default",
}
EXTRA_CATEGORICAL_COLOR_SCHEMES = [
    {
        "id": "dk_coupler",
        "description": "D&K Analytics Color Palette",
        "label": "D&K — Coupler",
        "isDefault": False,
        "colors": [
            "#007FA8",
            "#E5AA16",
            "#8B397C",
            "#16852D",
            "#14B8A6",
            "#DC2626",
            "#64748B",
            "#6366F1",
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
