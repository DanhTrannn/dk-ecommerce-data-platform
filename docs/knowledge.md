# D&K E-Commerce Data Platform — Sổ tay ôn tập

## 01. Init — Từ đơn hàng đến báo cáo

**Mục tiêu.** Airflow chạy thủ công DAG `lakehouse_oltp_init` để nạp lần đầu hoặc dựng lại lịch sử từ 19 bảng PostgreSQL. Tạm dừng hai DAG daily vì chúng ghi cùng bảng.

**Luồng chính**  
PostgreSQL → Staging → Đối soát → Bronze → Silver → Gold → Công bố cho BI → Bảo trì

Các bảng trong một nhóm có thể chạy song song. Nhóm sau chờ cả nhóm trước thành công. Ví dụ, chỉ một bảng đối soát sai cũng chặn bước nạp Bronze của cả 19 bảng.

### Các lời gọi chính

| Bước và lời gọi | Đầu vào | Xử lý chính | Đầu ra |
|---|---|---|---|
| 1. Chuẩn bị · `create_schema() → create_oltp_schema()` | Cấu hình 19 bảng và cấu trúc PostgreSQL | Tạo 4 vùng dữ liệu, tạo hoặc cập nhật cột đã duyệt | Bảng Iceberg ở Staging và Bronze sẵn sàng |
| 2. Trích xuất · `staging_full() → extract_table()` | Dòng có `created_at < dag_run.run_after` | `source_chunks()` đọc 10.000 dòng/lần. `write_staging()` gắn giờ nạp, gom 200.000 dòng mỗi đợt và ghi phần dư | 19 bảng tạm thay cho lượt trước |
| 3. Đối soát · `reconcile()` | PostgreSQL và Staging | `source_reconciliation()` tính số chuẩn. `reconcile_table()` so số dòng, tổng tiền đơn, thanh toán, hoàn tiền và biến động kho tùy bảng | Cho phép nạp Bronze hoặc báo sai lệch |
| 4. Lưu dữ liệu nguồn · `bronze_full() → merge_bronze(full=True)` | Staging và Bronze cũ | `full_load_tombstones()` đánh dấu xóa các khóa biến mất. `replace_table()` ghi lại từng bảng | Bronze giữ cả dòng hiện hành và dấu xóa |
| 5. Chuẩn hóa · `dbt build --full-refresh` | Bronze | Ép kiểu tiền, mã và thời gian. `matches_bronze()` tìm khóa thiếu ở mỗi phía | 19 bảng Silver |
| 6. Tính chỉ số · `gold_task_group()` | Silver và 2 tệp CSV tham chiếu | Sắp thứ tự chạy theo phụ thuộc. dbt dùng Trino tính số liệu chi tiết rồi tổng hợp | 7 bảng mô tả, 6 bảng sự kiện và 14 bảng báo cáo |
| 7. Kiểm tra và công bố · `gold.tests → publish_gold()` | Gold đã dựng | Chạy 5 kiểm tra về đơn hàng, chiết khấu, doanh thu và tồn kho. Khi đạt, gắn từng view với phiên bản Iceberg rồi kích hoạt mã công bố | 18 view cho BI và mã trong `gold._bi_publication` |
| 8. Bảo trì · `maintain() → maintain_tables()` | Bảng Iceberg | Gộp tệp nhỏ, dọn phiên bản cũ và tệp không còn được tham chiếu theo ngưỡng 7 ngày | Hoàn tất lượt init |

### Chi tiết 8 bước theo lời gọi hàm

Mỗi mục dưới đây đi theo thứ tự xử lý của một bảng. **Đầu ra** có thể là dữ liệu hàm trả về cho hàm gọi nó hoặc thay đổi đã ghi vào kho. Giữa các tác vụ Airflow, tác vụ sau mở lại bảng đã ghi để đọc.

#### 1. Chuẩn bị cấu trúc — [create_schema()](../airflow/tasks/oltp.py)

**Đầu vào** gồm kết nối PostgreSQL, cấu hình Polaris và [`SOURCE_TABLES`](../airflow/lakehouse/oltp/sources.py). Mỗi bảng có tên, khóa chính, cột theo dõi thay đổi, danh sách cột cần lấy và cột chủ động bỏ qua.

1. `source_connection()` dùng kết nối Airflow `oltp_postgres` để mở PostgreSQL. `iceberg_catalog()` gọi `catalog_properties()` đọc địa chỉ và thông tin xác thực của tài khoản batch, sau đó mở danh mục bảng Iceberg trên Polaris. Các tệp dữ liệu nằm ở MinIO.
2. [`create_oltp_schema()`](../airflow/lakehouse/oltp/schema.py) tạo bốn vùng Staging, Bronze, Silver và Gold nếu thiếu. Trong một giao dịch đọc, `source_columns()` chạy `SELECT * ... LIMIT 0` cho từng bảng để lấy mô tả cột. `arrow_source_schema()` đổi kiểu PostgreSQL sang kiểu Arrow dùng trong bộ nhớ. Kiểu chưa hỗ trợ ở cột cần lấy sẽ gây lỗi.
3. [`classify()`](../airflow/lakehouse/oltp/drift.py) so cột thực tế với cấu hình và cấu trúc Bronze. `normalized()` đưa các kiểu tương đương về cùng dạng. `promotes()` kiểm tra có thể mở rộng kiểu mà vẫn giữ giá trị cũ hay không, ví dụ từ số nguyên 32 bit lên 64 bit.
4. **Chưa có Bronze.** `refuse()` dừng nếu nguồn thiếu cột đã cấu hình. `create_staging_and_bronze()` thêm giờ nạp `_ingested_at` cho cả hai bảng và thêm `_is_deleted`, `_deleted_at` riêng cho Bronze. `create_or_evolve()` tạo bảng Iceberg v2 dùng Parquet nén Zstd hoặc bổ sung cột còn thiếu theo tên.
5. **Đã có Bronze.** `evolve_schema()` dừng nếu cột cần lấy bị mất hoặc đổi kiểu không tương thích. Hàm thêm cột đã duyệt, mở rộng kiểu được hỗ trợ ở cả hai tầng và ghi danh sách cột mới cần nạp bù vào thuộc tính Bronze. Cột ngoài cấu hình không tự được đưa vào.
6. Khi chạy lại, `rewrite_files_lacking_columns()` kiểm tra trực tiếp phiên bản Bronze hiện tại và danh mục tệp của phiên bản đó. Nếu một tệp cũ thiếu mã cột, hàm đọc và ghi lại cả bảng trong một lần để các tệp phù hợp với cấu trúc mới.

**Đầu ra** là cấu trúc Staging và Bronze sẵn sàng, kèm log `INIT` theo bảng. Silver và Gold mới có vùng chứa. dbt sẽ dựng bảng ở bước 5 và 6.

#### 2. Trích xuất — [staging_full() → extract_table()](../airflow/lakehouse/oltp/staging.py)

**Đầu vào** là tên bảng và thông tin lượt chạy. Ví dụ với `orders`, cần phân biệt mốc chọn đơn với thời điểm đánh dấu đã nạp đơn.

1. `staging_full()` tra cấu hình bảng, dùng `ExtractWindow(created_before=...)` với mốc chốt `dag_run.run_after` và giờ UTC hiện tại làm `_ingested_at`. Khi thử lại cùng lượt, mốc chốt giữ nguyên còn giờ nạp có thể thay đổi.
2. `extract_table()` mở [`source_read_transaction()`](../airflow/lakehouse/utils/postgres.py) ở mức `REPEATABLE READ` để các lần đọc trong cùng giao dịch thấy dữ liệu nhất quán. Hàm chuyển luồng đọc từ `source_chunks()` cho `write_staging()`. Khi đọc xong, hàm kết thúc giao dịch bằng rollback. Sau đó `source_connection()` đóng kết nối.
3. `source_query()` dùng `identifier()` kiểm tra tên bảng và cột, dùng `_utc()` kiểm tra múi giờ và đổi mốc sang UTC. SQL chỉ chọn cột đã cấu hình với `created_at < mốc_chốt`. Dòng tạo đúng mốc bị loại. Init không lọc theo ngày cập nhật gần nhất.
4. [`source_chunks()`](../airflow/lakehouse/oltp/source.py) mở con trỏ phía PostgreSQL, lấy tối đa 10.000 dòng mỗi lần. `to_arrow()` chuyển UUID thành chuỗi, chuẩn hóa thời gian về UTC và tạo bảng Arrow. Hàm kiểm tra có cột khóa chính và cột theo dõi thay đổi trước khi chuyển từng lô cho bên ghi.
5. `write_staging()` mở một giao dịch Iceberg cho bảng, yêu cầu xóa nội dung cũ rồi nhận từng lô. Hàm thêm cột `_ingested_at` với cùng giờ nạp cho mọi dòng trong lô. Nếu lô có cột mà Staging chưa có, hàm báo lỗi để tránh bỏ sót cột khi ghi.
6. Khi gom đủ 200.000 dòng, `align_arrow()` sắp cột theo bảng đích, ép kiểu và điền NULL đúng kiểu nếu thiếu. Hàm ghi lô, xóa bộ đệm rồi tiếp tục. Cuối cùng ghi phần dư và xác nhận toàn bộ thay đổi của bảng. Nguồn rỗng cũng thay Staging cũ bằng bảng rỗng.

**Đầu ra** là bảng `staging.<tên_bảng>` mới. `write_staging()` trả số dòng cho `extract_table()` ghi log `STAGING`. Hai ngưỡng 10.000 và 200.000 lần lượt kiểm soát lượng đọc từ nguồn và lượng gom trước khi ghi.

#### 3. Đối soát — [reconcile() → source_reconciliation() → reconcile_table()](../airflow/lakehouse/oltp/reconcile.py)

**Đầu vào** là bảng Staging vừa ghi và dữ liệu PostgreSQL được đọc lại với cùng mốc chốt.

1. `source_reconciliation()` đếm số dòng nguồn trước mốc. Với `orders`, hàm cộng `total_vnd`. Với `payments` và `refunds`, hàm cộng `amount_vnd` riêng cho từng bảng.
2. Riêng `inventory_transactions`, hàm đọc thêm tồn kho tổng và tồn tại cửa hàng. Với mỗi cặp cửa hàng và biến thể sản phẩm, **biến động trước mốc = tồn hiện tại − tồn đầu kỳ − biến động từ mốc trở đi**. Ví dụ tồn đầu 10, hiện còn 7, sau mốc bán 2 thì biến động trước mốc là 7 − 10 − (−2) = −1.
3. Hàm trả bộ số chuẩn `rows`, `total`, `ledger`. `reconcile_table()` gọi `read_extract()`, bên trong dùng `staging_rows()` chỉ đọc các cột cần kiểm tra rồi chuyển sang Polars để đếm dòng và cộng tiền.
4. Với giao dịch kho, `ledger_failures()` cộng `quantity_delta` ở Staging theo từng cặp khóa, so cả các cặp chỉ xuất hiện ở một phía và đếm số cặp lệch.
5. `reconcile_table()` gom mọi sai lệch của bảng vào lỗi `ReconciliationFailed`. Nếu khớp, hàm ghi log `RECONCILED`.

**Đầu ra** là quyết định cho phép nạp Bronze khi cả 19 bảng đạt. Đây là kiểm tra theo chỉ tiêu tổng hợp. Hai đơn chênh lệch cùng số tiền theo hai chiều ngược nhau vẫn có thể qua kiểm tra tổng.

#### 4. Nạp Bronze — [bronze_full() → merge_bronze(full=True)](../airflow/lakehouse/oltp/bronze.py)

**Đầu vào** là Staging đã qua đối soát và phiên bản Bronze hiện có, có thể chưa có dòng nào.

1. `merge_bronze()` dùng `load_table()` mở Bronze, lấy cấu trúc đích và mở luồng đọc Staging.
2. `full_load_tombstones()` so khóa chính hai phía, lấy các dòng còn ở Bronze nhưng vắng trong Staging. Dòng vừa mất được đặt `_is_deleted=true` và gắn giờ nạp làm thời điểm phát hiện xóa. Nếu Staging rỗng, dùng giờ UTC hiện tại. Dòng đã đánh dấu từ trước giữ thời điểm cũ.
3. Với từng lô có mặt trong Staging, `prepare_active_rows()` gọi `align_arrow()` rồi `with_values()` đặt `_is_deleted=false`, `_deleted_at=NULL`. Khóa đã từng bị xóa sẽ hoạt động trở lại nếu xuất hiện trong lần nạp này.
4. `replace_table()` dùng hàm con `batches()` phát các lô hiện hành trước, sau đó thêm các dòng đã đánh dấu xóa. Lần đầu dùng `append` nếu bảng chưa có phiên bản, những lần sau dùng `overwrite`. Mỗi bảng được ghi trong một lần xác nhận riêng.
5. Sau khi ghi thành công, `reload_pending()` kiểm tra còn cột chờ nạp bù không. Nếu có, hàm xóa cờ vì lượt nạp toàn bộ đã điền dữ liệu.

**Đầu ra** là Bronze mới. Ví dụ Bronze cũ có A, B và Staging có A, C. Bronze mới có A, C đang hoạt động và B đã đánh dấu xóa. Log `BRONZE` ghi **2 dòng nạp**, trong khi bảng lưu **3 dòng**.

#### 5. Dựng Silver — [dbt_command() và dbt_env()](../airflow/tasks/dbt.py)

**Đầu vào** là 19 bảng Bronze. Airflow tạo một tác vụ cho mỗi bảng. dbt quản lý SQL và các phép kiểm tra, Trino thực thi truy vấn.

1. `dbt_command()` tạo lệnh chọn một model, tức một truy vấn định nghĩa bảng đích. DAG thêm `--full-refresh` để dựng lại toàn bộ và loại bộ kiểm tra liên bảng Gold khỏi lần build này.
2. `dbt_env()` đặt thư mục dự án, tách log và kết quả theo lượt chạy và tên model, truyền mốc chốt vào `DBT_AS_OF`.
3. Ví dụ [`orders.sql`](../dbt/models/silver/orders.sql) dùng `source('bronze', 'orders')` đọc Bronze. Do `is_incremental()` trả về sai khi full refresh, truy vấn lấy toàn bộ dòng, ép kiểu mã, tiền và thời gian, giữ giờ nạp và dấu xóa.
4. [`matches_bronze()`](../dbt/tests/generic/matches_bronze.sql) ghép hai bảng theo khóa chính bằng `FULL OUTER JOIN`. Khóa chỉ xuất hiện ở một phía được trả về kèm phía thiếu, khiến kiểm tra thất bại.

**Đầu ra** là 19 bảng Silver đã chuẩn hóa. Phép kiểm tra trên xác nhận sự hiện diện của khóa, chưa kiểm tra từng giá trị hoặc chứng minh khóa duy nhất.

#### 6. Dựng Gold — [gold_task_group(full_refresh=True)](../airflow/tasks/dbt.py)

**Đầu vào** gồm Silver, các tệp SQL Gold và hai tệp CSV tham chiếu. Airflow xác định thứ tự chạy khi đọc DAG. Trino thực thi SQL sau khi Silver hoàn tất.

1. `gold_seeds()` tìm các tệp CSV. `dbt seed` nạp `calendar_events` và `delivery_sla` thành bảng lịch sự kiện và cam kết giao hàng.
2. `gold_dependencies()` đọc các lời gọi `ref()` và `live()` trong SQL, giữ những quan hệ phụ thuộc giữa các model và seed Gold. `gold_task_group()` tạo tác vụ, nối bảng đầu vào với bảng dùng nó. Ví dụ `dim_city` phải chờ `delivery_sla`.
3. `dbt build --full-refresh` dựng từng model và chạy kiểm tra đi kèm. Trong [các macro dbt](../dbt/macros/incremental.sql), `in_changed()` cho mọi khóa đi qua khi init, `latest()` chọn giờ nạp mới nhất của các đầu vào và `live()` loại dòng đã đánh dấu xóa khi tính báo cáo.
4. [`fact_order`](../dbt/models/oltp/fact_order.sql) ghép đơn với cửa hàng, lịch sử trạng thái, dòng hàng và hoàn tiền qua thanh toán. Truy vấn tổng hợp số lượng, lý do hủy, tiền hoàn thành công và xác định ngày doanh thu khi có cả giờ thanh toán lẫn giờ hoàn thành.
5. [`fact_order_item`](../dbt/models/oltp/fact_order_item.sql) tính tổng tiền các dòng còn hiệu lực. [`floor_allocate()`](../dbt/macros/relations.sql) tính phần giảm giá lũy kế theo tỷ trọng tiền hàng, làm tròn xuống. Lấy chênh lệch hai mức lũy kế liên tiếp để chia đúng tổng giảm giá đến từng đồng.
6. [`mart_sales_daily`](../dbt/models/oltp/mart_sales_daily.sql) cộng tiền hàng, giảm giá và giá vốn theo ngày ghi nhận. Khoản hoàn thành công của đơn đã ghi nhận được trừ vào ngày hoàn. Hàng trả được chấp nhận làm giảm giá vốn. Cuối cùng, truy vấn nhóm theo ngày Việt Nam, kênh bán, cửa hàng và thành phố.

**Đầu ra** gồm 2 bảng tham chiếu từ CSV và 27 model Gold. Trong đó 7 dimension mô tả đối tượng phân tích, 6 fact lưu số đo nghiệp vụ và 14 mart tổng hợp chỉ số báo cáo. Ba model trên minh họa đường đi của doanh thu.

#### 7. Kiểm tra và công bố — [gold.tests](../dbt/tests/oltp) → [publish_gold()](../dbt/macros/publish_gold.sql)

**Đầu vào** là toàn bộ Gold đã dựng. Sau khi 29 tác vụ dữ liệu thành công, Airflow chạy riêng 5 truy vấn. Mỗi truy vấn trả về các trường hợp vi phạm.

| Kiểm tra | Điều kiện để đạt |
|---|---|
| `orders_match_silver` | Số đơn và tổng giá trị khớp giữa Silver, fact đơn và mart đơn theo ngày. |
| `discount_allocation_conserves` | Tổng giảm giá phân bổ bằng giảm giá đơn, tối đa bằng tổng tiền hàng. |
| `sales_marts_agree` | Doanh thu sau giảm giá, tiền hoàn và giá vốn hàng trả khớp giữa các bảng liên quan. Tiền hoàn còn được so theo ngày, kênh và cửa hàng. |
| `inventory_daily_grain` | Không trùng tổ hợp ngày, loại địa điểm, cửa hàng và biến thể sản phẩm. |
| `inventory_matches_ledger` | Tồn cuối ngày báo cáo khớp biến động lũy kế theo từng vị trí và biến thể. |

Nếu kiểm tra lỗi, Airflow dừng trước công bố. Khi đạt, `dbt run-operation publish_gold` thực hiện lần lượt các bước sau.

1. Dùng mã thực thi dbt làm `publication_id`, tạo bảng `gold._bi_publication` nếu chưa có.
2. Chọn 14 mart cùng `fact_inventory_daily`, `dim_store`, `dim_variant` và `dim_product`. Với từng bảng, `run_query()` đọc mã phiên bản Iceberg hiện tại trên nhánh `main`.
3. Tạo hoặc thay từng view `bi_*` để truy vấn đúng phiên bản qua `FOR VERSION AS OF`. View chỉ trả dữ liệu khi mã công bố khớp. Bảng chưa có phiên bản trả rỗng. Bốn bảng ngoài mart còn loại dòng đã xóa.
4. Khi mọi view đã tạo xong, thay bản ghi công bố bằng mã mới, ngày nghiệp vụ Việt Nam từ `business_date()` và giờ xác nhận. Ghi log `GOLD_PUBLISHED`.

**Đầu ra** là 18 view cho Superset. Các view được thay lần lượt. Nếu quá trình dừng giữa chừng, view đã thay có thể tạm trả rỗng vì mã mới chưa được kích hoạt.

#### 8. Bảo trì — [maintain() → maintain_tables()](../airflow/lakehouse/utils/maintenance.py)

**Đầu vào** là thao tác bảo trì và danh sách bảng. Init chọn cả bảng tham chiếu lẫn giao dịch, gồm các model và seed Gold.

1. `maintain()` chọn bảng cho từng thao tác. `maintain_tables()` mở kết nối Trino bằng tài khoản bảo trì. `statement()` ghép tên bảng và thao tác thành lệnh SQL, thực thi lần lượt từng bảng.
2. `optimize` gộp tệp nhỏ ở Bronze, Silver và Gold. Staging được thay toàn bộ nên bỏ qua. Trước mỗi lệnh, `current_snapshot()` lấy mã phiên bản để truy lỗi nếu cần.
3. `expire` dọn các phiên bản Iceberg cũ đủ điều kiện. Sau đó `orphan` dọn tệp không còn được tham chiếu. Cả hai áp dụng ngưỡng 7 ngày và bao gồm cả Staging.
4. Mỗi bảng thành công được ghi nhận là `done`. Nếu Trino báo lỗi truy vấn, hàm ghi tên bảng, thao tác, mã truy vấn và mã phiên bản nếu có, sau đó báo lỗi cho Airflow. Kết nối luôn được đóng.

**Đầu ra** là kết quả từng thao tác trong log. Ba tác vụ chạy tuần tự sau công bố, nên lỗi bảo trì cần được phân biệt với lỗi tính toán hay lỗi công bố.

### Vì sao tiền đơn khác doanh thu trên báo cáo?

Ví dụ một đơn **500.000 đồng**, giảm **50.000 đồng**, miễn phí vận chuyển. Đơn được thanh toán ngày 02/12, giao xong ngày 04/12 và hoàn thành công 100.000 đồng ngày 08/12.

- **Đối soát** kiểm tra giá trị đơn 450.000 đồng và khoản hoàn 100.000 đồng riêng ở hai bảng.
- **`fact_order`** ghi nhận doanh thu ngày 04/12 vì lúc đó đơn mới đủ cả hai điều kiện thanh toán và hoàn thành.
- **`mart_sales_daily`** ghi +450.000 đồng ngày 04/12 và −100.000 đồng ngày 08/12. Doanh thu thuần cả kỳ là **350.000 đồng**.

### Ba ý cần nhớ khi bảo vệ

- **Cùng mốc chốt vẫn có thể lệch.** Mốc chốt lọc theo ngày tạo. Đơn cũ có thể bị sửa giữa hai lần đọc PostgreSQL.
- **Hai lần kiểm tra trả lời hai câu hỏi.** Trước Bronze, dữ liệu lấy về có khớp nguồn theo các chỉ tiêu đã chọn? Trước công bố, các bảng phân tích có nhất quán với nhau?
- **DAG lỗi vẫn có thể đã cập nhật báo cáo.** Bảo trì chạy sau công bố. Kiểm tra log `GOLD_PUBLISHED` và mã công bố trước khi quyết định nạp lại.

**Tra mã nguồn** · [DAG](../airflow/dags/lakehouse_oltp_init.py) · [Hàm nạp](../airflow/tasks/oltp.py) · [Đối soát](../airflow/lakehouse/oltp/reconcile.py) · [Điều phối dbt](../airflow/tasks/dbt.py) · [Ngày doanh thu](../dbt/models/oltp/fact_order.sql) · [Doanh thu thuần](../dbt/models/oltp/mart_sales_daily.sql) · [Công bố](../dbt/macros/publish_gold.sql)

## 02. Phong cách tổ chức code trong D&K

**Đọc từ luồng chung xuống quy tắc cụ thể.** Ví dụ khi cần giải thích vì sao đơn hàng chưa vào Bronze, có thể lần theo ba lớp.

1. [DAG init](../airflow/dags/lakehouse_oltp_init.py) thể hiện thứ tự chạy. Cả nhóm Bronze phải chờ mọi tác vụ đối soát thành công.
2. [Hàm điều phối](../airflow/tasks/oltp.py) nhận tên bảng và lượt chạy. `reconcile()` lấy mốc chốt, mở kết nối và chuyển dữ liệu cho hàm kiểm tra.
3. [Logic đối soát](../airflow/lakehouse/oltp/reconcile.py) tách cách tính số chuẩn ở nguồn, so sánh Staging và kiểm tra riêng giao dịch kho. Thông báo lỗi ghi rõ bảng và chỉ tiêu bị lệch.

Cách chia này giúp người đọc tìm đúng nơi cần kiểm tra. Khi thay đổi cách tính số chuẩn, có thể kiểm thử riêng logic đối soát mà vẫn giữ nguyên thứ tự chạy của DAG.

### Thiết kế hàm dễ gọi và dễ đọc

Khi review một hàm, đọc cả nơi gọi. Nếu người đọc phải mở định nghĩa để phân biệt nhiều giá trị cùng kiểu, hãy đặt tên đối số hoặc nhóm các giá trị cùng mô tả một đối tượng. Nếu hàm con chỉ dùng một lần, xử lý vài dòng và không có quy tắc riêng, cân nhắc gộp ngay tại nơi dùng.

| Ví dụ trong repo | Cách triển khai | Lý do |
|---|---|---|
| [Sinh đơn POS](../generator/src/datagen/oltp/run.py) | Gom cửa hàng, tháng, số đơn và chỉ số lô thành `PosBatch`, tương tự `CustomerBatch`. | Bốn số nguyên liên tiếp dễ truyền nhầm. Giữ nguyên chỉ số lô vì nó quyết định chuỗi số ngẫu nhiên. |
| [Sinh log duyệt hàng](../generator/src/datagen/logs/run.py) | Dùng lại `LogInputs` cho sản phẩm, biến thể và khách hàng. Vẫn truyền riêng đơn đã lọc theo ngày. | `inputs.orders` chứa đơn của cả kỳ, khác với các đơn trong ngày đang xử lý. |
| [Kiểm tra tệp Bronze](../airflow/lakehouse/oltp/schema.py) | Kiểm tra snapshot và danh mục tệp ngay đầu `rewrite_files_lacking_columns()`. | Hàm kiểm tra chỉ có một nơi gọi và hai dòng xử lý. |
| [Nạp Bronze](../airflow/lakehouse/oltp/bronze.py) | Giữ riêng thao tác thay toàn bảng và cập nhật theo khóa. Cả hai gọi trực tiếp `prepare_active_rows()` để chuẩn hóa cột và bỏ cờ xóa khi khóa xuất hiện lại. | Hai cách ghi có phạm vi và thời điểm xác nhận khác nhau. |
| [Giỏ hàng và danh sách yêu thích](../generator/src/datagen/oltp/engagement.py) | Hai hàm dùng chung `ShoppingActivity` gồm khách hàng, vòng đời đơn và dòng hàng. | Cùng một lô dữ liệu phục vụ hai nghiệp vụ riêng. |
| [Trích xuất PostgreSQL](../airflow/lakehouse/utils/postgres.py) | `ExtractWindow` chứa mốc tạo cho nạp toàn bộ hoặc khoảng cập nhật cho nạp tăng dần. | Tránh truyền lẫn hai chế độ. Khoảng chạy bù được đọc trước khoảng chính. |
| [Tìm sản phẩm](../services/platform-app/src/platform_app/api/modules/catalog/router.py) | Router giữ tham số HTTP và tạo `ProductSearch` để gọi `list_products(db, search)`. | Bộ lọc, thứ tự sắp xếp và con trỏ phân trang cùng thuộc một truy vấn. |
| [Phân quyền Polaris](../services/platform-app/src/platform_app/ui/views/access.py) | Form tạo nội dung yêu cầu và chuyển cho `_apply(payload)`. | Dữ liệu đã đúng định dạng API, chỉ cần gửi một lần. |
