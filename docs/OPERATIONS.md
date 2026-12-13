# Vận hành và xử lý sự cố

Cài đặt ở [SETUP.md](SETUP.md); chi tiết pipeline ở [airflow/README.md](../airflow/README.md).

## 1. Kiểm tra nhanh

| Thành phần | Kiểm tra |
|---|---|
| Container | `make ps`; trạng thái health trong Compose |
| API | `curl -fsS http://127.0.0.1:8000/health/ready` (chỉ kiểm tra kết nối DB) |
| Airflow | Lần chạy mới nhất của `lakehouse_oltp_init`/`_full_daily`/`_incremental_daily`/`_sync` xanh; log task có dòng `STAGING`, `RECONCILED`, `BRONZE`, `SCHEMA`, `SYNC`, `PURGE` |
| Lakehouse | Truy vấn Trino ở mục 3 |
| Superset | `curl -fsS http://127.0.0.1:8088/health`, sau đó mở một dashboard và kiểm tra dữ liệu của biểu đồ |

```bash
docker compose logs --tail=100 platform-app postgres
docker compose logs --tail=100 airflow-scheduler airflow-dag-processor
docker compose logs --tail=100 trino polaris
```

Không in `docker compose config` với `.env` thật hay dump biến môi trường khi chia sẻ log.

## 2. Log và dữ liệu cần giữ

| Nơi | Nội dung |
|---|---|
| Volume `airflow-logs` | Log task Airflow, gồm log dbt của từng model |
| Container `platform-app` | Log API có request ID |
| `data/scenarios/` | Journal kịch bản mua hàng của runner |
| `data/access-admin/audit.jsonl` | Journal thao tác quản trị quyền |

## 3. Kiểm tra bằng Trino

```sql
SHOW TABLES FROM lakehouse.gold;
SELECT max(_ingested_at), count(*) FROM lakehouse.bronze.orders;
SELECT min(order_date), max(order_date), sum(orders), sum(order_value_vnd)
FROM lakehouse.gold.mart_orders_daily;
SELECT sum(net_revenue_vnd), sum(gross_profit_vnd) FROM lakehouse.gold.mart_sales_daily;
```

## 4. Xử lý sự cố

| Task đỏ hoặc triệu chứng | Nguyên nhân thường gặp | Xử lý |
|---|---|---|
| `create_schema`, `staging.<bảng>` lỗi kết nối nguồn | Connection `oltp_postgres` sai, chưa chạy `make source-reader`, mật khẩu reader trống | Sửa connection trong Airflow UI, **Clear** task |
| `schema.<bảng>` lỗi `SchemaChanged ... unlisted` | Nguồn có cột mới chưa duyệt | Nạp: thêm vào `columns` trong `sources.py` **và** model Silver, cùng một commit. Không nạp: thêm vào `excluded`. Rồi **Clear** task; sync tự thêm cột và nạp lại bảng |
| Log `schema.<bảng>` có `silver_missing=[...]` | Bronze có cột mà Silver chưa có | Thêm cột vào model Silver, rồi chạy `lakehouse_oltp_init` để các dòng cũ có giá trị |
| `staging.<bảng>` hoặc `schema.<bảng>` lỗi `SchemaChanged ... dropped` | Cột đang nạp đã bị bỏ ở nguồn | Bỏ cột khỏi `sources.py`, model Silver và các model Gold dùng nó, rồi **Clear** task. Bronze giữ cột cũ làm lịch sử |
| `SchemaChanged ... incompatible` | Cột đổi loại (số ↔ chữ…) | Sửa model Silver theo kiểu mới. Iceberg không đổi được loại cột, nên phải xoá bảng Bronze đó rồi chạy init (cần duyệt; mất lịch sử xoá mềm của bảng) |
| `staging.<bảng>` lỗi giá trị vượt kiểu, nhắc `lakehouse_oltp_sync` | Nguồn đã nới kiểu, sync chưa chạy | Trigger tay `lakehouse_oltp_sync`, rồi **Clear** task incremental |
| `staging.<bảng>` báo thiếu data interval | Trigger tay DAG incremental không có kỳ hợp lệ | Chạy theo lịch hoặc chọn kỳ đã kết thúc bằng Backfill |
| Cần nạp bù dữ liệu đến ngoài cửa sổ đọc lùi | Giao dịch thuộc kỳ cũ mới xuất hiện trong nguồn | Backfill `lakehouse_oltp_full_daily` và `lakehouse_oltp_incremental_daily` cùng logical date; so `data_interval_start` và `data_interval_end` của hai lượt rồi đối soát khóa và KPI. Dùng init khi phải dựng lại toàn bộ lịch sử |
| `wait_full_daily` chờ lâu hoặc đỏ | Run `lakehouse_oltp_full_daily` cùng ngày chưa xong, lỗi hoặc DAG đang tạm dừng | Bật hoặc sửa run full daily cùng ngày; sensor tự chạy tiếp, hoặc **Clear** `wait_full_daily` |
| Dòng đã xoá ở nguồn vẫn sống ở Gold sau purge | Purge chạy khi lần sync trước chưa xong | Chạy `lakehouse_oltp_init` |
| `reconcile.<bảng>` lỗi `ReconciliationFailed` | Bản trích xuất lệch nguồn tại mốc chạy (số dòng, tổng tiền, sổ kho); Bronze chưa đổi | Xem log, **Clear** `staging.<bảng>` kèm downstream |
| `silver.<bảng>` lỗi test `matches_bronze` | Silver và Bronze lệch khoá | Chạy `lakehouse_oltp_init` để dựng lại Silver |
| `gold.fact_order` hoặc `gold.fact_return` lỗi MERGE nhắc `_previous_dates` | Bảng Gold giữ schema từ phiên bản cũ | Chạy `lakehouse_oltp_init` theo [hướng dẫn nạp lại](../airflow/README.md#run). Init dựng lại model với `--full-refresh` |
| `gold.<model>` lỗi | Lỗi SQL dbt hoặc Trino | Chạy tay theo [airflow/README.md](../airflow/README.md#run), **Clear** task kèm downstream |
| `maintenance.<task>` báo `Invalid credentials` hoặc `cannot become user` | `TRINO_MAINTAINER_PASSWORD` thiếu trong `.env`, hoặc `trino-auth-init` chạy bằng image cũ | Thêm biến vào `.env`, build lại `platform-app`, chạy lại `trino-auth-init` rồi restart Trino |
| Airflow báo `The CSRF session token is missing` khi đăng nhập | Cookie phiên thiếu, hết hạn hoặc còn từ trước khi tách cookie hai ứng dụng | Mở lại trang đăng nhập Airflow từ đúng địa chỉ host. Nếu lỗi còn, xóa cookie của host hoặc thử cửa sổ riêng tư. Superset dùng cookie `superset_session` |
| Superset chạy nhưng danh sách dashboard trống | Metadata đã khởi tạo, các tài sản BI chưa được đồng bộ | Kiểm tra [điều kiện đồng bộ BI](SETUP.md#6-dashboard-superset), chạy `make superset-sync` và mở URL từ `SUPERSET_RESULT.dashboards` |
| Superset sync báo thiếu `lakehouse.gold._mart_state` | Image đồng bộ còn dùng dataset từ bản cũ | Cập nhật code và chạy lại `make superset-sync` để build image mới. Platform Ops hiện lấy danh sách mart từ metadata Trino |
| Dashboard báo `No data` | Nguồn chưa có đơn, mart rỗng, `SUPERSET_HISTORY_END` sớm hơn lịch sử, hoặc bộ lọc nằm ngoài lịch sử | Đối chiếu phạm vi ngày và tổng đơn bằng SQL ở mục 3 với [mốc lịch sử](SETUP.md#mốc-lịch-sử). Chọn **No filter** để xem toàn kỳ |
| Kết quả kịch bản console không hiện trên dashboard nghiệp vụ | Dashboard dừng ở `SUPERSET_HISTORY_END` | Kiểm tra kết quả trong Gold bằng Trino. Muốn dashboard hiện mọi ngày thì để trống biến và chạy lại `make superset-sync` |
| Superset sync báo `COLUMN_NOT_FOUND` | Model Gold đã thêm cột nhưng bảng chưa được dựng lại | Chạy DAG incremental hoặc build riêng model đó bằng dbt, rồi chạy lại `make superset-sync` |
| Superset báo `TLS/SSL is required for authentication` khi đọc Trino | Kết nối BI cũ thiếu HTTPS trong `connect_args` | Chạy `make superset-sync` để cập nhật kết nối, rồi tải lại dashboard. Kiểm tra `trino-ca` được mount vào Superset |
| Không thấy SQL Editor hoặc kết nối `Retail Gold SQL Lab (read only)` | Chưa bật SQL Lab, tài khoản chưa đồng bộ hoặc không đủ điều kiện | Kiểm tra `TRINO_SQL_LAB_PASSWORD`, `sql_lab: true`, trạng thái `active`, vai trò và `store_id IS NULL`; chạy lại [đồng bộ quyền](#dong-bo-quyen-superset) |
| SQL Lab báo `Invalid credentials` | Khởi tạo Trino chưa nạp mật khẩu riêng, hoặc mật khẩu kết nối Superset chưa đồng bộ | Chạy lại `trino-auth-init` và đồng bộ quyền theo [thứ tự thiết lập SQL Lab](SETUP.md#sql-lab-superset). Không thay bằng credential của dashboard |
| SQL Lab báo `PERMISSION_DENIED` khi đọc fact, dimension hoặc ghi dữ liệu | Ngoài danh sách được phép tại Trino | Chọn một trong hai mart `mart_orders_daily`, `mart_sales_daily`; không nới quyền của `sql_lab_reader` để chạy truy vấn ngoài phạm vi |
| Generator báo thiếu `GENERATOR_DATABASE_URL` | `.env` cũ chưa có cấu hình kết nối cho generator | Bổ sung dòng tương ứng từ [`.env.example`](../.env.example) và dùng các giá trị PostgreSQL hiện có |
| Lỗi credential Polaris | Workload chưa được cấp credential, hoặc consumer chưa restart sau khi đổi | Kiểm tra tab **Cấp cho workload** và exporter; restart consumer |
| S3 `403` khi đọc/ghi bảng | Account MinIO của Polaris thiếu hoặc lệch secret với `.env` | Xem `docker compose logs minio-init`, chạy lại `docker compose up minio-init`, rồi restart Polaris |
| Trino từ chối quyền ghi | Đúng thiết kế với catalog `lakehouse`; dbt ghi qua `lakehouse_etl` | Không cấp quyền ghi cho reader |
| Compose báo thiếu biến | `.env` thiếu biến mới | So với `.env.example` |
| API thiếu bảng | `platform-admin-init` không áp được schema | Xem log init; bootstrap không migrate schema dở dang |

Staging được ghi lại. Bronze bảng danh mục được ghi đè, bảng giao dịch upsert theo khóa. Silver giao dịch và fact merge từ watermark của chúng; dimension và mart dựng lại mỗi lần chạy. Dùng **Clear** cho task đã lỗi và downstream cần chạy lại. Nếu một cửa sổ incremental bị bỏ sót, hoặc một cập nhật commit muộn ngoài cửa sổ, chạy lại init. Xem cách [so khóa và xử lý xóa](../airflow/README.md#deleted-rows) và [đồng bộ thay đổi cột](../airflow/README.md#column-changes).

<a id="dong-bo-quyen-superset"></a>

### Đồng bộ quyền Superset

Lệnh dưới đây chạy đồng bộ quyền mà không chạy truy vấn kiểm tra mart hoặc dựng lại dashboard. Trước khi chạy, kiểm tra ánh xạ đã duyệt theo [hướng dẫn thiết lập](SETUP.md#6-dashboard-superset). Với ánh xạ từ tệp, dùng cùng biến và bind mount như ví dụ trong hướng dẫn, rồi thêm `python /app/project/access_sync.py` sau tên service. Ánh xạ rỗng thu hồi quyền BI đang được quản lý.

```bash
docker compose run --build --rm --no-deps -T superset-sync python /app/project/access_sync.py
```

Sau khi chuyển chi nhánh hoặc thu hồi quyền, xem `SUPERSET_ACCESS_RESULT`, rồi kiểm tra lại bằng tài khoản bị ảnh hưởng. Nếu nguồn PostgreSQL không truy cập được và cần thu hồi ngay, dùng tài khoản Superset Admin gỡ vai trò BI của người dùng trong giao diện quản trị. Sửa ánh xạ hoặc trạng thái tài khoản nguồn trước lần sync tiếp theo.

Để thu hồi riêng SQL Lab, bỏ `sql_lab` hoặc đặt `false` ở mục ánh xạ của người dùng rồi chạy lại lệnh trên. Tài khoản vẫn giữ quyền dashboard hợp lệ; truy vấn SQL mới phải bị chặn sau khi đồng bộ. Để tắt với mọi tài khoản, bỏ `TRINO_SQL_LAB_PASSWORD`, chạy lại `trino-auth-init` rồi đồng bộ quyền; bản ghi kết nối có thể còn trong metadata, nhưng vai trò được quản lý không còn được cấp và danh tính Trino riêng không còn mật khẩu hợp lệ. Không thu hồi được kết quả đã tải xuống trước đó.

Kiểm tra sau khi cấp quyền:

- Mở cùng URL **Cửa hàng của tôi** bằng hai tài khoản chi nhánh. Đối chiếu chi nhánh và KPI với Trino; bộ lọc sang chi nhánh khác phải trả rỗng. Kiểm thêm một URL ngoài vai trò và tài khoản thiếu phạm vi.
- Mở SQL Editor bằng tài khoản toàn chuỗi đã chọn bật SQL Lab. Hai mart được phép phải truy vấn được; bảng giao dịch thô và tài khoản quản lý chi nhánh phải bị từ chối. Sau khi thu hồi, thử gửi truy vấn mới trong chính phiên đang mở.

## 5. Bảo trì Iceberg

### Xác nhận một kỳ nạp

1. Ghi mã lượt, logical date, hai đầu cửa sổ và trạng thái từng DAG. Kiểm tra năm phép thử Gold, mốc công bố và số lần chạy từng tác vụ; không suy từ trạng thái `healthy` của container.
2. Đối chiếu hai mart BI đã công bố qua danh tính chỉ đọc với nguồn PostgreSQL theo cùng kỳ. Nếu Gold lỗi trước công bố, kiểm tra BI còn phục vụ mốc cũ. Không truy vấn mart thô để xác nhận số liệu mà BI đang hiển thị.
3. Đối chiếu sự kiện `OLTP_LOADED` do `gold.publish` phát với lượt `lakehouse_oltp_sync` tiêu thụ sự kiện đó. Sync phải chờ lượt ghi trước kết thúc mới nhận khóa. Một lần công bố Gold thành công không chứng minh bảo trì thành công; ghi riêng trạng thái `optimize`, `expire` và `orphan`.
4. Nếu nghi lỗi đọc đối tượng, giữ nguyên bản ghi task, query ID, tên bảng và snapshot để điều tra. Sao lưu trước khi dựng lại; không bỏ kiểm checksum, xoá thủ công tệp Iceberg hay chạy purge để làm mất dấu lỗi.

Nhóm `maintenance` chạy cuối các DAG init, full daily, incremental và sync; full daily chỉ bảo trì bảng danh mục, incremental và sync chỉ bảo trì bảng giao dịch, init bảo trì tất cả. Mọi task chạy `ALTER TABLE … EXECUTE` qua Trino bằng tài khoản `lakehouse_maintainer` (chỉ có `SELECT`, không ghi dòng hay xoá bảng được).

| Task | Việc |
|---|---|
| `optimize` | `EXECUTE optimize`: gộp file nhỏ của Bronze, Silver, Gold (staging bị ghi lại mỗi lần nạp nên bỏ qua) |
| `expire` | `EXECUTE expire_snapshots(retention_threshold => '7d')` cho mọi tầng |
| `orphan` | `EXECUTE remove_orphan_files(retention_threshold => '7d')`: **xoá** file không snapshot nào còn tham chiếu và cũ hơn 7 ngày |

7 ngày là mức tối thiểu mặc định của Trino; file và snapshot trẻ hơn không bị đụng tới, nên reader hay lần ghi đang chạy vẫn an toàn.

## 6. Sao lưu

| Volume | Nội dung |
|---|---|
| `postgres-data` | Nguồn nghiệp vụ, metadata Airflow, Polaris, Superset |
| `minio-data` | Dữ liệu và metadata Iceberg |
| `access-admin-secrets`, `credential-export-state` | Credential principal, khoá ký exporter, phân công workload |
| Volume credential của consumer | `clients.env` của Airflow và Trino |
| `./data` | Journal kịch bản và audit quản trị quyền |
| `.env` | Credential và secret khớp với dữ liệu đã lưu |

`make down` giữ named volumes nhưng không phải bản sao lưu. Backup/restore đồng bộ nhiều hệ thống chưa được kiểm chứng.

## 7. Kiểm tra mã và CI

```bash
uv lock --check
uvx ruff check .
make test                                                    # khi đã có đủ các bộ test local
docker compose --env-file .env.example config --quiet
uv run --locked --package platform-app -- \
  python -m platform_app.api.db.schema --output database/schema.sql --check
```

`make test` dùng container `airflow-scheduler` đang chạy cho test Python của pipeline. Các bộ platform-app, generator và Superset chạy trong Python workspace trên host. Data test trong `dbt/tests` chạy qua task dbt của Airflow hoặc lệnh dbt riêng với Trino. Các test được thêm để kiểm chứng cục bộ tuân theo quy ước của repo.

CI kiểm tra cấu hình Compose, compile DAG và chạy Ruff. [Workflow](../.github/workflows/ci.yml)
