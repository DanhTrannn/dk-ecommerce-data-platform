# Cài đặt và khởi chạy

Lệnh bên dưới chạy từ root repo. Xem [ARCHITECTURE.md](ARCHITECTURE.md) để chọn thành phần và [OPERATIONS.md](OPERATIONS.md) để kiểm tra/phục hồi.

## 1. Chuẩn bị môi trường

Cần Docker Engine/Compose có BuildKit, Python 3.11 và `uv`. Version image/package lấy từ [Compose](../docker-compose.yml), [workspace](../pyproject.toml) và lock files.

```bash
[ -f .env ] || cp .env.example .env
uv sync --locked --all-packages
docker compose config --quiet
```

Chỉ copy khi chưa có `.env`; `make up` cũng chỉ tạo file nếu thiếu. `.env` thật không được commit. Khi dùng volume đã có, giữ credential đúng với tài nguyên đã khởi tạo; đổi biến env không tự đổi password role hoặc secret đã lưu.

| Nhóm | Cấu hình cần chú ý |
|---|---|
| PostgreSQL | `POSTGRES_*`, các database/user nguồn, Airflow và Polaris; password reader không để trống |
| Generator | `GENERATOR_DATABASE_URL` dùng `postgresql://` với user nguồn và port PostgreSQL trên host |
| API | `API_SECRET_KEY` ít nhất 32 ký tự; host `API_DATABASE_URL` dùng owner nguồn; schema trống và admin bootstrap được khởi tạo bởi `platform-admin-init` |
| Storage/catalog | Root chỉ dùng quản trị/provisioning; đủ `MINIO_*_ACCESS_KEY/SECRET_KEY`, bucket, realm/catalog và Polaris root secret |
| Airflow | Secret/JWT/Fernet, admin và `AIRFLOW_UID` phù hợp; Fernet phải là key hợp lệ |
| Streamlit | Bind/port/UID/GID qua `PLATFORM_APP_*`; `./data` cần ghi được với UID đó |
| Superset | Đặt riêng `SUPERSET_SECRET_KEY` (ít nhất 32 ký tự), `SUPERSET_DB_PASSWORD` và `SUPERSET_ADMIN_PASSWORD` |

Ví dụ sinh Fernet hợp lệ bằng thư viện chuẩn Python:

```bash
python3 -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

Compose dùng hostname nội bộ `postgres` và `trino`. API và Streamlit chạy cùng container, và `SCENARIO_API_BASE_URL` mặc định trỏ tới API trong container. Khi đổi cấu hình runtime, kiểm tra những biến được truyền trong `environment` của Compose.

## 2. Khởi động

Với môi trường mới, mở Console để cấp quyền, tạo tài khoản đọc nguồn bằng `make source-reader`, rồi dùng `make up` để mở toàn bộ stack. [Các bước cấp quyền](LAKEHOUSE_ACCESS_SETUP.md)

```bash
make up SERVICES=platform-app
```

`platform-app` chạy FastAPI cổng 8000 và Streamlit cổng 8501. API quản trị Polaris dùng chung FastAPI tại `/api/v1/access`. Compose khởi động các dependency quản trị cùng ứng dụng.

### Tạo quyền và credential trên Streamlit

1. Mở `http://127.0.0.1:8501` → **Quản trị quyền**. Đăng nhập bằng admin cấu hình qua `API_BOOTSTRAP_ADMIN_EMAIL`/`API_BOOTSTRAP_ADMIN_PASSWORD`; admin khác và `system_admin` không được quản trị hạ tầng.
2. MinIO không cần cấu hình tay: `minio-init` tạo bucket `MINIO_LAKEHOUSE_BUCKET` và account `MINIO_POLARIS_ACCESS_KEY` mà Polaris dùng để cấp credential lưu trữ tạm. Workload không có account MinIO riêng.
3. Trong Polaris, tạo catalog với bucket tương ứng, principal, principal role và catalog role. Gán principal → principal role → catalog role và các privilege cần thiết. Tên catalog phải khớp cấu hình consumer. Hai file Trino `infrastructure/trino/catalog/lakehouse*.properties` hiện đặt warehouse là `lakehouse`; đổi `POLARIS_CATALOG_NAME` trong `.env` không tự sửa các file này.
4. Mở **Cấp cho workload**, chọn principal có credential đã lưu và cấp cho consumer cần dùng:

| Workload | Volume | File consumer đọc |
|---|---|---|
| `batch-airflow` | `polaris-batch-airflow-credentials` | `/run/polaris/clients.env` trong Airflow |
| `trino-reader` | `polaris-trino-reader-credentials` | `/run/polaris/clients.env` trong Trino |
| `trino-writer` | `polaris-trino-writer-credentials` | `/run/polaris-writer/clients.env` trong Trino |

Sau khi thay credential đang dùng, khởi động lại consumer. Luồng cấp và các ràng buộc ở [platform-app](../services/platform-app/README.md#cấp-credential-polaris-cho-workload).

### Khởi tạo metadata Superset lần đầu

Điền các biến Superset trong `.env` rồi chạy `make up`. Compose đợi PostgreSQL sẵn sàng, tạo database và role metadata, chạy migration và tạo admin nếu thiếu rồi mới mở Superset.

Với volume PostgreSQL đã có, `POSTGRES_PASSWORD` và `SUPERSET_DB_PASSWORD` phải khớp mật khẩu đang lưu. Các bước khởi tạo giữ mật khẩu của tài khoản đã tạo.

## 3. Khởi tạo schema và nạp dữ liệu

PostgreSQL init tạo database/user `ecommerce`, `airflow`, `polaris`. Sau đó `platform-admin-init` áp dụng `database/schema.sql` nếu schema nguồn trống, tạo admin bootstrap và chuẩn bị thư mục secret/audit. Database mới chỉ có tài khoản admin, chưa có product/catalog mẫu. Khi schema đã đủ, startup giữ dữ liệu và password. Schema dở dang cần migration riêng.

Nếu chỉ chạy PostgreSQL mà không chạy bootstrap của ứng dụng, có thể nạp DDL thủ công vào database nguồn trống theo [database guide](../database/README.md#bootstrap-database-trống). Không nạp lại DDL sau khi `make up` đã tạo schema.

Schema được render từ ORM và bổ sung trigger UTC. Kiểm tra/ghi lại DDL từ code:

```bash
uv run --locked --package platform-app -- \
  python -m platform_app.api.db.schema --output database/schema.sql --check
```

Không dùng DDL bootstrap để nâng cấp volume đang có. Đổi schema thực cần thao tác/migration được review riêng.

### Seed và dữ liệu lịch sử

```bash
make seed
```

Seed đọc `API_DATABASE_URL` và `API_SECRET_KEY` trong môi trường host; URL phải tới PostgreSQL qua port host và dùng owner nguồn. Seed bổ sung catalog/admin còn thiếu và giữ record/credential đã có; **không tạo `cities`/`stores`**.

Nạp 12 tháng lịch sử tổng hợp (khách, đơn online/POS, giao vận, trả hàng, sổ kho, kèm `cities`/`stores`) sau khi seed. Lệnh đọc `GENERATOR_DATABASE_URL` trong `.env` và chỉ cần PostgreSQL:

```bash
make generate PRESET=100k
make generate-verify PRESET=100k
```

Với database demo mới, `100k` là preset nhỏ nhất. Generator từ chối nạp khi nguồn đã có dữ liệu sinh hoặc đơn từ API. `verify` chỉ đọc và trả mã lỗi khi một phép kiểm vượt ngưỡng. Nếu `.env` cũ thiếu `GENERATOR_DATABASE_URL`, lấy dòng cùng tên trong mẫu và dùng cấu hình PostgreSQL hiện có. [Mẫu `.env`](../.env.example)

Preset log có các mức `1m`, `10m`, `50m`. Ví dụ dưới đây cần dữ liệu OLTP của preset `1m`:

```bash
uv run --locked --env-file .env --package data-generator -- \
  datagen logs --preset 1m --out data/generator/logs/1m
```

Chọn thư mục đích mới hoặc rỗng. Lệnh ghi Parquet theo ngày vào thư mục đích. Chi tiết dữ liệu và số đo lịch sử ở [generator](../generator/README.md).

Muốn nạp lại: `uv run --locked --env-file .env --package data-generator -- datagen reset --yes` (xóa trắng 28 bảng nguồn, từ chối nếu có đơn do API tạo), rồi `make seed` và `make generate`. Preset, kiểm tra và số đo: [generator](../generator/README.md).

### API và Streamlit

```bash
make up SERVICES=platform-app
```

Mở Streamlit tại `http://127.0.0.1:8501`; FastAPI `/docs` tại port 8000 nếu docs được bật. Console có các phần:

- Mô phỏng API: khách mới → catalog → giỏ → quote → checkout → hậu kiểm; chưa tự fulfillment/POS/đổi trả.
- Quản trị quyền dùng admin bootstrap để quản lý tài nguyên và binding Polaris, rồi cấp credential cho workload. `minio-init` quản lý bucket và account lưu trữ của Polaris.

Nguồn cần catalog active và tồn kho đủ để runner mua hàng. Không tự replay thao tác ghi có kết quả chưa rõ. Run mô phỏng được ghi dưới `data/scenarios/` để tiếp tục xem sau restart.

Chạy local thay Docker:

```bash
uv run --locked --env-file .env --package platform-app -- \
  uvicorn platform_app.api.main:app --host 127.0.0.1 --port 8000 --no-access-log
# Terminal khác:
uv run --locked --env-file .env --package platform-app platform-app
```

Compose truyền `API_BOOTSTRAP_ADMIN_EMAIL` vào API để xác định người được quản trị hạ tầng. `platform-admin-init` dùng email và password để tạo tài khoản lần đầu. Chạy trên host cần schema và admin đã khởi tạo, cùng các đường dẫn credential và exporter phù hợp. `--env-file .env` đưa biến UI vào môi trường tiến trình.

## 4. Chạy pipeline OLTP

Sau khi có schema nguồn, dữ liệu và quyền workload (`batch-airflow`, `trino-reader`, `trino-writer`):

```bash
make source-reader   # role chỉ SELECT 27 bảng, cần POSTGRES_ECOMMERCE_READER_PASSWORD
make up              # bật toàn bộ stack
docker compose exec -T airflow-scheduler airflow dags unpause lakehouse_oltp_init
docker compose exec -T airflow-scheduler airflow dags trigger lakehouse_oltp_init
# Khi lần init xong
docker compose exec -T airflow-scheduler airflow dags unpause lakehouse_oltp_full_daily
docker compose exec -T airflow-scheduler airflow dags unpause lakehouse_oltp_incremental_daily
# Bật sau khi incremental chạy bù xong nếu có nhiều kỳ đang chờ.
docker compose exec -T airflow-scheduler airflow dags unpause lakehouse_oltp_sync
```

`airflow-init` tạo connection `oltp_postgres` từ `POSTGRES_ECOMMERCE_DB` và `POSTGRES_ECOMMERCE_READER_*` ở lần khởi động đầu; sau đó sửa trong Airflow UI (**Admin → Connections**). DAG, tầng dữ liệu và cách chạy lại: [airflow/README.md](../airflow/README.md).

## 5. Access log

FastAPI ghi access log `ecommerce.access` phiên bản 1.0.0 dạng JSON ra stdout. Xem log bằng `docker compose logs platform-app`. [Hợp đồng log và phạm vi hiện tại](DATA.md#access-log-contract)

`datagen logs` xuất log tổng hợp ra Parquet theo ngày và không nạp vào lakehouse:

```bash
uv run --locked --env-file .env --package data-generator -- \
  datagen logs --preset 1m --out data/generator/logs/1m
```

## 6. Dashboard Superset

Bản hiện tại định nghĩa 8 dashboard, 67 biểu đồ và 24 dataset gắn với dashboard. Số tiền hiển thị bằng triệu VND. Giao diện **D&K Preset Teal** dùng theme Superset 6.1, logo D&K Analytics và bảng màu biểu đồ `dk_coupler`: biểu đồ một chuỗi dùng màu thương hiệu, danh mục và trạng thái đơn giữ màu cố định trên mọi dashboard. [Cấu hình theme](../infrastructure/superset/superset_config.py) · [Định nghĩa dashboard](../infrastructure/superset/retail.py)

Trước khi đồng bộ:

1. Chạy xong `lakehouse_oltp_init` để có Silver và Gold. Dashboard Vận hành nền tảng dữ liệu đọc danh sách mart hiện có từ metadata của Trino.
2. Đặt `SUPERSET_HISTORY_END` trong `.env` là ngày cuối của lịch sử do generator sinh, ví dụ `2026-06-30` với `100k`. Xem [mốc lịch sử](#mốc-lịch-sử).
3. Với tài khoản BI nghiệp vụ, tạo người dùng Superset và nạp ánh xạ tài khoản API đã duyệt qua `SUPERSET_ACCESS_MAPPING_JSON`. Ví dụ cấu trúc JSON:

   ```json
   {"users":[{"superset_username":"<ten-dang-nhap-superset>","api_public_id":"<public-id-api>"}]}
   ```

   Ánh xạ rỗng thu hồi các role BI đang được quản lý. Quyền được commit trước bước kiểm tra dataset qua Trino, kể cả khi phần tài sản BI gặp lỗi. [Cơ chế RBAC/RLS](#superset-access-policy) · [Đồng bộ riêng quyền](OPERATIONS.md#dong-bo-quyen-superset)

```bash
# Khi nâng cấp từ phiên bản cũ, build lại để web server nạp theme và bảng màu mới.
make up SERVICES=superset
make superset-sync
```

Nếu dùng tệp ánh xạ, `SUPERSET_ACCESS_MAPPING_FILE` phải trỏ đến đường dẫn đọc được **trong container**. Ví dụ với tệp được duyệt lưu ở `data/access-admin/superset-access.json` và để trống `SUPERSET_ACCESS_MAPPING_JSON`:

```bash
SUPERSET_ACCESS_MAPPING_FILE=/tmp/superset-access.json \
  docker compose run --build --rm --no-deps -T \
  -v "$PWD/data/access-admin/superset-access.json:/tmp/superset-access.json:ro" superset-sync
```

Mở `http://127.0.0.1:8088` và đăng nhập bằng `SUPERSET_ADMIN_USER`/`SUPERSET_ADMIN_PASSWORD` (hoặc tài khoản đã ánh xạ, kể cả `bi_system_admin`). Mục `SUPERSET_RESULT.dashboards` in URL của từng dashboard. Có thể mở từ danh sách **Dashboards**.

| Dashboard | Biểu đồ | Phạm vi |
|---|---:|---|
| Doanh thu bán lẻ (`bi_admin`, `bi_sales_manager`) | 17 | Đơn đặt, doanh thu, lợi nhuận gộp, hoàn tiền, phân tích đa chiều theo điểm bán/danh mục/tháng và chi tiết sản phẩm |
| Tổng quan điều hành (`bi_admin`) | 8 | Một màn hình: bốn thẻ KPI (doanh thu thuần, lãi gộp, đơn đặt, giao đúng hạn toàn chuỗi), mỗi thẻ là tháng gần nhất so với tháng trước kèm đường xu hướng; doanh thu theo tuần, theo kênh, theo tháng và điểm bán; tồn tại cửa hàng |
| Vận hành đơn hàng (`bi_admin`, `bi_operations_manager`) | 7 | Giao đúng hạn theo thành phố, vận đơn giao đúng hạn, giao trễ và giao thất bại theo tuần, tồn đọng bình quân mỗi ngày theo tuần, hủy đơn, đổi trả và tiền hoàn |
| Tồn kho và bổ sung hàng (`bi_admin`, `bi_inventory_manager`) | 8 | Thẻ tổng tồn, tồn tại cửa hàng, SKU cần bổ sung (hết hàng hoặc đủ bán ≤ 14 ngày) và tỷ lệ hết hàng; treemap vị trí × danh mục; tồn và SKU cần bổ sung theo vị trí; bảng SKU theo ngày đủ bán |
| Cửa hàng của tôi (`bi_admin`, `bi_store_manager`) | 10 | Chi nhánh đang xem, heatmap POS giờ × nhân viên, bar tồn theo danh mục/trạng thái và SKU cần bổ sung; tự động lọc RLS theo `store_key` |
| Bán hàng tại cửa hàng (POS) (`bi_admin`, `bi_sales_manager`) | 3 | Doanh thu POS theo cửa hàng/tháng, heatmap giờ × cửa hàng, top nhân viên POS và bộ lọc **Cửa hàng → Nhân viên** |
| Khách hàng và marketing (`bi_admin`, `bi_marketing_manager`) | 6 | Tỷ lệ mua lặp lại, cohort quay lại, giảm giá coupon theo đợt sale/tháng (tách đơn ghi nhận/hủy) và chi tiết đánh giá |
| Vận hành nền tảng dữ liệu (`bi_admin`, `bi_system_admin`) | 8 | Theo dõi lớp Lakehouse, độ mới Bronze và Gold (giờ Việt Nam), số lượng và danh sách mart Gold hiện có |

Sau lần init thành công, mở **Vận hành nền tảng dữ liệu** và đối chiếu KPI **Số mart Gold hiện có** với 14 dòng ở tab **Danh sách mart Gold**. Dataset lấy tên các bảng thuộc danh sách 14 mart dbt từ `lakehouse.information_schema.tables`. Chỉ số này đo số mart hiện diện. Để kiểm tra lần dựng mart gần nhất, xem task Gold tương ứng trong Airflow.

Các dataset nghiệp vụ đọc 14 mart OLTP Gold qua Trino. Chạy lại `make superset-sync` khi định nghĩa thay đổi. Batch OLTP cập nhật số liệu của dashboard đã tạo. Nếu dashboard trống, kiểm tra nguồn có đơn, DAG init đã thành công và bộ lọc **Khoảng ngày** nằm trong lịch sử. [Các truy vấn kiểm tra](OPERATIONS.md#3-kiểm-tra-bằng-trino)

<a id="superset-access-policy"></a>

### Phân quyền dashboard

Bộ đồng bộ đọc `public_id`, `role`, `status` và `store_id` từ PostgreSQL trong phiên chỉ đọc. RBAC quyết định dashboard nào được mở; RLS quyết định dòng nào được trả trên **Cửa hàng của tôi**. Quản lý cần cả `bi_store_manager` và vai trò của chi nhánh. Ba dataset phạm vi cửa hàng đều lọc theo `store_key`; thiếu phạm vi thì không nhận dữ liệu, còn `Admin` và `bi_admin` được miễn quy tắc chặn mặc định. Vai trò dashboard không tự cấp Explore, quyền xuất hoặc quyền SQL Lab. Khi chuyển chi nhánh, vô hiệu hóa tài khoản hoặc xóa ánh xạ, chạy [đồng bộ quyền](OPERATIONS.md#dong-bo-quyen-superset) để cập nhật truy vấn mới.

<a id="sql-lab-superset"></a>

### SQL Lab chỉ đọc (tùy chọn)

SQL Lab là trình soạn SQL riêng, không nằm trong dashboard. Mặc định không cấp quyền. Để bật cho một tài khoản phân tích:

1. Tạo hoặc dùng lại một tài khoản Superset đã ánh xạ với tài khoản nguồn `sales_manager` hoặc `admin` đang `active` và không gán chi nhánh (`store_id IS NULL`). Không dùng tài khoản Superset bootstrap admin làm tài khoản ánh xạ.
2. Trong `.env`, đặt `TRINO_SQL_LAB_PASSWORD` thành một mật khẩu riêng, ví dụ sinh bằng `openssl rand -hex 32`. Không dùng lại mật khẩu của các tài khoản Trino khác và không đưa giá trị thật vào Git.
3. Thêm `"sql_lab": true` vào **mục hiện có** của tài khoản trong ánh xạ được duyệt; giữ nguyên các mục khác. Dùng cùng nguồn ánh xạ (JSON hoặc tệp) như khi đồng bộ dashboard. Ví dụ một mục:

   ```json
   {"superset_username":"sales_analyst","api_public_id":"<public_id-cua-tai-khoan-nguon>","sql_lab":true}
   ```

4. Với stack đã chạy, build image, cập nhật thông tin xác thực Trino rồi cập nhật Superset. Các lệnh dưới đây không dựng lại dashboard:

   ```bash
   docker compose build platform-app superset
   docker compose up -d --no-deps --force-recreate trino-auth-init
   docker compose wait trino-auth-init
   docker compose up -d --no-deps --wait superset
   docker compose run --rm --no-deps -T superset-sync python /app/project/access_sync.py
   ```

   Nếu ánh xạ dùng tệp, bổ sung bind mount chỉ đọc và `SUPERSET_ACCESS_MAPPING_FILE` như ví dụ phía trên. Nếu Trino chưa nạp bộ quy tắc có `sql_lab_reader` (ví dụ container giữ bản mount cũ), tạo lại riêng service Trino sau khi `trino-auth-init` thành công. Với cài đặt mới, có thể chạy `make up` rồi `make superset-sync` sau khi Gold đã có dữ liệu.

5. Đăng nhập bằng tài khoản được cấp, vào **SQL → SQL Editor**, chọn **Retail Gold SQL Lab (read only)** và thử:

   ```sql
   SELECT * FROM lakehouse.gold.mart_sales_daily LIMIT 10;
   ```

Quyền `bi_sql_analyst` là bổ sung, không thay vai trò dashboard. Kết nối dùng danh tính Trino riêng `sql_lab_reader`, chỉ có `SELECT` trên `lakehouse.gold.mart_orders_daily` và `lakehouse.gold.mart_sales_daily`. SQL tự nhập không áp RLS theo cửa hàng hoặc bộ lọc lịch sử của dashboard; khai báo khoảng ngày trong truy vấn nếu cần. Xem [kiểm tra và thu hồi](OPERATIONS.md#dong-bo-quyen-superset).

### Mốc lịch sử

Dashboard nghiệp vụ là báo cáo batch trên lịch sử do generator sinh. `SUPERSET_HISTORY_END` (ngày `YYYY-MM-DD`, tính cả ngày đó) giới hạn chúng như sau:

- Mọi dataset nghiệp vụ chỉ lấy các ngày đến mốc, nên đơn và thao tác từ kịch bản console sau đó không xuất hiện.
- Tồn kho hiện tại và số ngày đủ bán được tính lại tại ngày mốc từ `fact_inventory_daily`, theo cùng công thức với `mart_inventory_current`.
- Thẻ KPI tháng gần nhất và cohort cũng dừng ở mốc. Biểu đồ theo tuần bỏ tuần cuối nếu mốc rơi giữa tuần, để không so một tuần chưa trọn.
- Dashboard Vận hành nền tảng dữ liệu không bị giới hạn, vì nó theo dõi trạng thái hiện tại.

Để trống biến này thì dashboard đọc mọi ngày Gold đã dựng, kể cả kết quả kịch bản. Sinh lại dữ liệu với khoảng lịch sử khác thì sửa mốc rồi chạy lại `make superset-sync`.

Superset dùng một web worker và bốn thread. Truy vấn chạy bằng `analytics_reader` qua HTTPS, xác thực bằng CA trong volume `trino-ca`. Phiên web dùng cookie `superset_session` riêng với Airflow. Giữ `SUPERSET_SECRET_KEY` ổn định cùng bản sao lưu metadata. Phân quyền theo vai trò (`DASHBOARD_RBAC`, bao gồm `bi_system_admin`) và RLS theo cửa hàng (`store_key`) được đồng bộ qua `access_sync.py`. [Cấu hình Superset](../infrastructure/superset/) · [Sao lưu](OPERATIONS.md#6-sao-lưu)

## 7. Endpoint và dừng dịch vụ

Port dưới đây là mặc định, cần xem override/bind address trong `.env` và Compose:

| Service | Host endpoint |
|---|---|
| Streamlit / FastAPI | `127.0.0.1:8501` / `127.0.0.1:8000` |
| Airflow | `localhost:8080` |
| Trino HTTPS | `https://127.0.0.1:8084`, cần CA được tạo bởi `trino-auth-init` |
| Superset | `127.0.0.1:8088` |
| MinIO API / console | `127.0.0.1:9000` / `127.0.0.1:9001` |
| Polaris catalog / health | `127.0.0.1:8181/api/catalog` / `127.0.0.1:8182/q/health` |
| PostgreSQL | `localhost:5432` |
| Lakehouse access admin | `127.0.0.1:8000/api/v1/access`, chung FastAPI; yêu cầu admin bootstrap |
| Credential exporter | Nội bộ `credential-exporter:8011`, không publish port |

Cấu hình Compose dành cho môi trường local. Kiểm tra địa chỉ bind của PostgreSQL trước khi chạy trên máy có public interface.

```bash
make ps
# Dừng, giữ container và volume:
docker compose stop
# Gỡ container/network, vẫn giữ named volumes:
make down
```
