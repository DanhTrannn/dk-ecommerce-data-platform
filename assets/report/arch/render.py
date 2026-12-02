"""Render the report's architecture diagrams with stack logos.

Run from the repository root:
    uv run --no-project --with diagrams python assets/report/arch/render.py
Graphviz ``dot`` must be on PATH.
"""

import base64
import re
from pathlib import Path

from diagrams import Cluster, Diagram, Edge
from diagrams.custom import Custom
from diagrams.onprem.analytics import Dbt, Superset, Trino
from diagrams.onprem.client import User, Users
from diagrams.onprem.database import Postgresql
from diagrams.onprem.workflow import Airflow
from diagrams.programming.framework import Fastapi
from diagrams.programming.language import Python

HERE = Path(__file__).resolve().parent
OUT = HERE.parent
LOGOS = HERE / "logos"
FONT = "DejaVu Sans"
GRAPH = {"fontname": FONT, "fontsize": "20", "pad": "0.4", "nodesep": "0.7", "ranksep": "1.1", "bgcolor": "white", "splines": "spline", "labelloc": "t"}
NODE = {"fontname": FONT, "fontsize": "13"}
EDGE = {"fontname": FONT, "fontsize": "12", "color": "#555555"}


def logo(name, label):
    return Custom(label, str(LOGOS / f"{name}.png"))


def cluster(label, color):
    return Cluster(label, graph_attr={"fontname": FONT, "fontsize": "15", "bgcolor": color, "pencolor": "#B0B8C4", "style": "rounded", "margin": "18"})


def diagram(name, title, direction="LR"):
    return Diagram(title, filename=str(OUT / name), outformat="svg", show=False, direction=direction,
                   graph_attr=GRAPH, node_attr=NODE, edge_attr=EDGE)


def inline_images(name):
    """Embed icon files as data URIs so the SVG does not depend on local paths."""
    path = OUT / f"{name}.svg"

    def encode(match):
        data = base64.b64encode(Path(match.group(2)).read_bytes()).decode()
        return f'{match.group(1)}="data:image/png;base64,{data}"'

    path.write_text(re.sub(r'(xlink:href|href)="(/[^"]+\.png)"', encode, path.read_text()))


def overview():
    with diagram("architecture-overview", "Kiến trúc tổng thể nền tảng dữ liệu D&K"):
        engineer = User("Kỹ sư dữ liệu")
        viewers = Users("Người xem BI")
        with cluster("Nguồn giao dịch (OLTP)", "#EEF4FB"):
            console = logo("streamlit", "Streamlit Console\n:8501")
            api = Fastapi("FastAPI\n:8000")
            source = Postgresql("PostgreSQL\necommerce")
        with cluster("Điều phối và xử lý", "#F3F8EE"):
            airflow = Airflow("Airflow 3\n5 DAG OLTP")
            pyiceberg = Python("PyIceberg\nstaging, bronze")
            dbt = Dbt("dbt\nsilver, gold")
        with cluster("Lakehouse", "#FDF5EC"):
            polaris = logo("polaris", "Apache Polaris\nREST catalog")
            iceberg = logo("iceberg", "Bảng Iceberg\nstaging → gold")
            minio = logo("minio", "MinIO\nbucket lakehouse")
        with cluster("Truy vấn và BI", "#F6F0FA"):
            trino = Trino("Trino")
            superset = Superset("Superset\n8 dashboard")
        engineer >> console >> Edge(label="REST") >> api >> Edge(label="SQL") >> source
        source >> Edge(label="SELECT chỉ đọc") >> airflow
        airflow >> pyiceberg
        airflow >> dbt >> Edge(label="SQL") >> trino
        pyiceberg >> Edge(label="Iceberg REST") >> polaris
        trino >> Edge(label="Iceberg REST") >> polaris
        polaris - Edge(label="metadata") - iceberg
        iceberg - Edge(label="Parquet") - minio
        polaris >> Edge(label="credential tạm (STS)", style="dashed") >> minio
        api >> Edge(label="quản trị quyền", style="dashed") >> polaris
        viewers >> superset >> Edge(label="SQL") >> trino
    inline_images("architecture-overview")


def source_app():
    with diagram("architecture-web", "Kiến trúc ứng dụng nguồn (platform-app)"):
        engineer = User("Kỹ sư dữ liệu")
        with cluster("platform-app", "#EEF4FB"):
            console = logo("streamlit", "Streamlit Console\nmô phỏng, quản trị quyền")
            with cluster("FastAPI", "#FFFFFF"):
                shop = Fastapi("API bán hàng\n/api/v1")
                ops = Fastapi("API vận hành\n/api/v1/admin, /pos")
                access = Fastapi("Quản trị quyền\n/api/v1/access")
        source = Postgresql("PostgreSQL\n28 bảng")
        polaris = logo("polaris", "Apache Polaris")
        exporter = Python("credential-exporter")
        engineer >> console
        console >> shop >> Edge(label="SQLAlchemy") >> source
        console >> ops >> source
        console >> access >> Edge(label="REST quản trị") >> polaris
        access >> Edge(label="JWT ký") >> exporter
    inline_images("architecture-web")


def lakehouse():
    with diagram("lakehouse", "Kiến trúc nền tảng Lakehouse"):
        source = Postgresql("PostgreSQL\nnguồn")
        with cluster("Airflow", "#F3F8EE"):
            pyiceberg = Python("Task PyIceberg\nprincipal batch_airflow")
            dbt = Dbt("Task dbt\nuser dbt_writer")
        with cluster("MinIO: bucket lakehouse, bảng Iceberg", "#FDF5EC"):
            staging = logo("iceberg", "staging")
            bronze = logo("iceberg", "bronze")
            silver = logo("iceberg", "silver")
            gold = logo("iceberg", "gold")
        with cluster("Trino", "#F6F0FA"):
            etl = Trino("lakehouse_etl\nprincipal trino_writer")
            reader = Trino("lakehouse\nprincipal trino_reader")
        superset = Superset("Superset\nanalytics_reader")
        with cluster("Quản lý metadata và quyền", "#EEF4FB"):
            polaris = logo("polaris", "Apache Polaris\ncatalog lakehouse")
            minio = logo("minio", "MinIO\nmột tài khoản của Polaris")
        source >> Edge(label="SELECT") >> pyiceberg >> Edge(label="ghi") >> staging
        staging >> Edge(label="đối soát, upsert") >> bronze >> silver >> gold
        dbt >> Edge(label="SQL") >> etl
        etl >> Edge(label="dựng", style="dashed") >> silver
        gold >> Edge(label="đọc") >> reader >> Edge(label="SQL") >> superset
        pyiceberg >> Edge(label="Iceberg REST", style="dotted", color="#2C7FB8") >> polaris
        etl >> Edge(style="dotted", color="#2C7FB8") >> polaris
        reader >> Edge(style="dotted", color="#2C7FB8") >> polaris
        polaris >> Edge(label="credential tạm (STS)") >> minio
    inline_images("lakehouse")


if __name__ == "__main__":
    overview()
    source_app()
    lakehouse()
