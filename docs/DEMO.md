# Kịch bản bảo vệ đồ án Data Lakehouse bán lẻ đa kênh

**Mạch trình diễn:** Một đơn hàng được ghi nhận như thế nào, khi nào được tính vào doanh thu và ai được xem kết quả? Dùng một đơn đã qua kỳ nạp để truy vết. Tạo thêm một đơn mới trên bản sao để minh họa vì sao dữ liệu nguồn và báo cáo theo lô có thể khác nhau tại cùng thời điểm.

## Lịch trình 15 phút

Mở sẵn các tab theo thứ tự dưới đây. Người trình bày thao tác trên giao diện; người hỗ trợ giữ cửa sổ SQL và các ảnh dự phòng. Thời lượng dành cho trình bày, **không bao gồm thời gian chạy pipeline**.

| Phút | Mở ở đâu | Thao tác chính | Kết quả cần chỉ ra |
|---|---|---|---|
| 00–01 | [01. Hệ thống](#d01) · [02. Dữ liệu 1m](#d02) | Hiện dịch vụ và kết quả đếm nguồn | Quy mô thật của kỳ đã nạp |
| 01–03 | [03. Giao dịch](#d03) | Mô phỏng một đơn COD, đọc lại PostgreSQL | Mã đơn, thanh toán, giao hàng, biến động kho |
| 03–06 | [05. Medallion](#d05) · [06. Airflow](#d06) · [07. Nạp tăng dần](#d07) | Chuyển sang đơn đã nạp; theo dấu khóa, mở hai lượt cùng kỳ | Khác biệt giữa dòng đơn và số tổng hợp; chạy lại không nhân đôi |
| 06–09 | [08. Chất lượng](#d08) · [10. Phục hồi](#d10) | So lượt lỗi trước công bố với lượt đã khắc phục | Kỳ BI phục vụ và số tiền trước/sau |
| 09–12 | [11. Phân tích BI](#d11) | Tổng quan → doanh thu → tồn kho | Một KPI khớp SQL, một quyết định bổ sung hàng |
| 12–15 | [12. Phân quyền BI](#d12) | Đặt hai phiên quản lý cạnh nhau; thử mở báo cáo ngoài quyền | Cùng dashboard, khác chi nhánh; không đọc được dữ liệu bị hạn chế |

**Khi phản biện:** [04. Polaris](#d04), [09. Đồng bộ nguồn](#d09), [13. Bảo trì Iceberg](#d13). Nếu thiếu giờ, giữ các phần 03, 07, 10, 11 và 12; bỏ thao tác chuyển quyền trực tiếp.

## Trước buổi demo

- [ ] Đứng tại thư mục gốc repo. Dùng môi trường đã chuẩn bị theo [SETUP](SETUP.md) và [OPERATIONS](OPERATIONS.md). Xác nhận đúng dự án Compose, dữ liệu và quyền trước khi chạy. Chỉ thực hiện thao tác ghi trên bản sao thử nghiệm có thể khôi phục; tách cả PostgreSQL, catalog, kho đối tượng và metadata Airflow/Superset khỏi hệ chính.
- [ ] Nạp xong lịch sử `1m`, chuẩn bị một kỳ có phát sinh, một lượt chạy lại cùng kỳ và một ca lỗi trước công bố đã khắc phục. Không sinh lại dữ liệu, chạy `init`, bật hàng loạt lịch cũ hay chạy `purge` trên sân khấu.
- [ ] Ghi `order_id` lịch sử, `order_id` mới, ngày ghi nhận doanh thu, kênh, chi nhánh, hai biên kỳ, `run_id`, `publication_id` và mốc lịch sử trên dashboard. Lưu kết quả trước mỗi lần ghi; Staging có thể bị thay ở lần chạy kế tiếp.
- [ ] Chuẩn bị hai cửa sổ **khác hồ sơ trình duyệt** cho quản lý A/B và một phiên quản trị riêng. Kiểm tra biểu đồ đã tải, bộ lọc giống nhau. Không chiếu thông tin đăng nhập, dữ liệu khách hàng, tệp cấu hình bí mật hoặc nhật ký thô.
- [ ] Mở sẵn các ảnh dự phòng. Nếu dịch vụ lỗi, nói rõ đang dùng **bằng chứng lượt trước**. Không ghép số liệu của các bản sao khác nhau thành một lần chạy.

| Dịch vụ mặc định | Quyền và việc cần chuẩn bị |
|---|---|
| [Platform Console](http://127.0.0.1:8501) · [FastAPI](http://127.0.0.1:8000) | Cấu hình sẵn quyền chạy kịch bản giao hàng/POS. Admin nền tảng dùng riêng cho quản trị Polaris. |
| [Airflow](http://localhost:8080) | Tài khoản xem DAG và log; chỉ người vận hành bản sao được chạy lại tác vụ. |
| PostgreSQL `localhost:5432` | Kết nối SQL chỉ đọc tới đúng cơ sở dữ liệu bán lẻ, không phải metadata Airflow. |
| [MinIO Console](http://127.0.0.1:9001) · [Polaris health](http://127.0.0.1:8182/q/health) | Xem metadata và tên tệp; không chỉnh sửa đối tượng. |
| Trino `https://127.0.0.1:8084` | Dùng SQL client với CA của hệ thống. Tách kết nối kỹ thuật được phép xem các tầng và kết nối chỉ đọc BI. Không cấp thêm quyền cho quản lý để chạy SQL. |
| [Superset](http://127.0.0.1:8088) | Quản trị BI, hai quản lý chi nhánh khác nhau; xem [ma trận tài khoản](#d12). |

Nếu cổng khác mặc định, dùng địa chỉ thực tế từ `docker compose ps`. Chạy các khối SQL trong kết nối ghi ngay phía trên. Thay `123456` bằng mã đơn thực tế và các ngày mẫu bằng kỳ đã chọn. Các truy vấn bên dưới chỉ đọc.

> **Hai mốc dễ nhầm:** lịch nạp tăng dần chốt lúc 03:00 giờ Việt Nam; ngày trên dashboard nghiệp vụ còn bị giới hạn bởi `SUPERSET_HISTORY_END` nếu được cấu hình. Đơn tạo sau mốc lịch sử không xuất hiện trên các dashboard này dù đã vào Gold. Giữ nguyên mốc khi trình diễn, không đổi bộ lọc để ép khớp.

<a id="d01"></a>

## 01. Tổng quan hệ thống · P1

**Mục tiêu:** phân biệt dịch vụ đang chạy với dữ liệu đã sẵn sàng. Trước buổi tập, nếu môi trường đã cấu hình nhưng chưa bật, kiểm tra các lịch có thể tự chạy rồi mới dùng `make up` trên bản sao. Khi trình diễn chỉ đọc trạng thái:

```bash
git rev-parse --short HEAD
docker compose ps -a
curl -fsS http://127.0.0.1:8088/health
curl -fsS http://127.0.0.1:8182/q/health
```

Mở Console, Airflow và Superset. Phân biệt tiến trình dài hạn với tác vụ khởi tạo đã thoát thành công. Mở một biểu đồ có dữ liệu và đối chiếu kỳ ở demo 06. Nếu dịch vụ chưa sẵn sàng, chuyển sang [ảnh danh sách DAG](../assets/report/screenshots/airflow-dags.png), không khởi động lại giữa buổi.

**Nói:** “API ghi giao dịch vào PostgreSQL. Airflow điều phối việc nạp theo lô; Superset đọc phiên bản dữ liệu đã công bố.”

<a id="d02"></a>

## 02. Bộ sinh dữ liệu lịch sử · P1

**Mục tiêu:** giải thích quy mô `1m`. Trên bản sao chỉ có lịch sử vừa sinh, lưu kết quả kiểm tra trước khi thêm giao dịch Console. Không chạy lệnh sinh dữ liệu trong buổi bảo vệ.

```bash
make generate-verify PRESET=1m
```

PostgreSQL — kiểm tra theo nguồn phát sinh, kênh và tháng:

```sql
SELECT data_origin, channel,
       date_trunc('month', created_at AT TIME ZONE 'Asia/Ho_Chi_Minh') AS month_vn,
       count(*) AS orders, sum(total_vnd) AS order_value_vnd
FROM public.orders GROUP BY 1, 2, 3 ORDER BY 1, 2, 3;

SELECT count(*) AS orders, count(DISTINCT order_id) AS distinct_orders,
       sum(total_vnd) AS order_value_vnd
FROM public.orders WHERE data_origin = 'synthetic';
```

**Đối chiếu:** bản lịch sử trong [phụ lục báo cáo](FINAL_REPORT.md#phu-luc) có 1.147.317 đơn và 4.218.889 dòng chi tiết. `1m` là quy mô đơn online kỳ vọng, còn có POS. Nếu khác, kiểm tra preset, kỳ và nguồn phát sinh trước khi so; không lấy kết quả kiểm bộ sinh thay cho kiểm tra pipeline.

**Nói:** “Bộ sinh ghi lịch sử vào nguồn. Phần tiếp theo tạo giao dịch qua API để kiểm tra đường ghi nghiệp vụ.”

<a id="d03"></a>

## 03. Tạo đơn và đọc lại giao dịch · P0

**Chuẩn bị:** bản sao không có người ghi khác, sản phẩm còn hàng, kịch bản được cấp quyền. PostgreSQL — ghi lại mốc trước khi bấm:

```sql
SELECT clock_timestamp() AS started_at, max(order_id) AS last_id FROM public.orders;
```

1. Console → **Mô phỏng API** → **Kịch bản** → **Mua và giao thành công**. Chọn **Số lượt** = 1, **Số lượng mỗi lượt (1 SKU)** = 1. Kịch bản này dùng COD. Dùng dữ liệu nhận hàng mô phỏng.
2. Bấm **Bắt đầu mô phỏng** một lần. Trong **Lịch sử mô phỏng**, chọn đúng lượt, ghi `run_id` và kiểm tra **Đã xác minh** = 1, **Thất bại** = 0, **Chưa xác định** = 0.
3. Console không nhất thiết hiển thị mã đơn thành công. Trong PostgreSQL, thay `123455` bằng `last_id` đã ghi. So giờ tạo và trạng thái; nếu có nhiều ứng viên, xác minh mã đơn qua nhật ký nội bộ trước khi tiếp tục, không mặc định dòng mới nhất.

```sql
SELECT order_id, order_number, channel, status, created_at, updated_at,
       paid_at, completed_at, subtotal_vnd, discount_amount_vnd, shipping_fee_vnd, total_vnd
FROM public.orders WHERE order_id > 123455 ORDER BY order_id;

SELECT variant_id, store_id, movement_type, quantity_delta, created_at
FROM public.inventory_transactions WHERE order_id = 123456 ORDER BY transaction_id;
```

**Đạt:** khớp đơn đã tạo, có mốc thanh toán và hoàn tất, đối chiếu biến động xuất kho với số lượng mua. Nếu trạng thái chưa xác định, tra cứu giao dịch trước khi thử lại. Không xóa đơn để diễn lại; dùng lượt mới với mốc mới hoặc khôi phục bản sao. [Ảnh Console](../assets/report/screenshots/console-scenarios.png).

**Nếu được hỏi:** chạy riêng **Bán tại quầy**, **Khách huỷ đơn** hoặc **Đổi trả, hoàn tiền**; mỗi kịch bản tạo giao dịch riêng. Kiểm tra trạng thái và sổ kho theo mã tương ứng, không dùng đơn bị hủy làm mẫu doanh thu.

**Nói:** “Đơn này đã hoàn tất ở nguồn. Để không chờ lịch nạp, em chuyển sang một đơn đã được xử lý ở kỳ trước.”

<a id="d04"></a>

## 04. Quyền truy cập Lakehouse · P1 · phản biện

1. Console → **Quản trị quyền** → **Đăng nhập quản trị** → **Tải lại quyền** → **Danh sách**. Chọn một workload đã cấp quyền; lần theo principal → principal role → catalog role → quyền trên catalog, namespace hoặc bảng.
2. Mở **Gán / Gỡ quyền** để chỉ phạm vi, không bấm áp dụng. Xem **Audit thao tác gần đây**. Không mở thông tin xác thực khi trình chiếu.
3. Dùng kết nối Trino chỉ đọc BI đã chuẩn bị, chạy riêng từng câu sau. Trước đó dùng kết nối kỹ thuật xác nhận cả hai đối tượng tồn tại.

```sql
SELECT count(*) FROM lakehouse.gold.bi_mart_sales_daily;
SELECT count(*) FROM lakehouse.gold.mart_sales_daily;
```

**Đạt:** danh tính BI đọc được view và bị từ chối trên mart thô. Lỗi mạng hoặc không tìm thấy bảng không chứng minh bị từ chối quyền. Đây là phép thử qua Trino, không quy toàn bộ quyết định cho Polaris. Nếu quyền không đúng, dừng và kiểm tra danh tính; dùng [ảnh quản trị](../assets/report/screenshots/console-access.png) để giới thiệu mô hình.

**Nói:** “Quyền của dịch vụ truy cập dữ liệu khác với quyền của nhân viên xem dashboard.”

<a id="d05"></a>

## 05. Theo dấu một đơn qua các tầng · P0

Trino kỹ thuật — chọn một đơn đã ghi nhận trong kỳ mẫu, sau đó thay tất cả `123456` bằng cùng `order_id`. Đọc lại đơn đó ở PostgreSQL bằng truy vấn demo 03 với điều kiện `order_id = 123456`.

```sql
SELECT order_id, revenue_date, channel, store_key, total_vnd, shipping_fee_vnd
FROM lakehouse.gold.fact_order
WHERE NOT _is_deleted AND revenue_date = DATE '2026-06-15'
ORDER BY order_id LIMIT 1;

SELECT 'staging' AS layer, order_id, status, total_vnd FROM lakehouse.staging.orders WHERE order_id = 123456
UNION ALL SELECT 'bronze', order_id, status, total_vnd FROM lakehouse.bronze.orders WHERE order_id = 123456
UNION ALL SELECT 'silver', order_id, status, total_vnd FROM lakehouse.silver.orders WHERE order_id = 123456
UNION ALL SELECT 'gold', order_id, status, total_vnd FROM lakehouse.gold.fact_order WHERE order_id = 123456;

SELECT committed_at, snapshot_id, operation
FROM lakehouse.bronze."orders$snapshots" ORDER BY committed_at DESC LIMIT 5;
```

- Staging chỉ chứa lần trích xuất gần nhất của bảng. Để thấy đủ các tầng, dùng ảnh hoặc kết quả lưu ngay sau lần nạp tương ứng. Vắng đơn cũ ở Staging hiện tại chưa chứng minh mất dữ liệu.
- So khóa, trạng thái và tiền ở Bronze, Silver, fact trên cùng mốc. Sang mart, chuyển từ khóa đơn sang ngày ghi nhận, kênh và cửa hàng; không tìm `order_id` trong số tổng hợp.
- MinIO Console → mở bucket đã cấu hình, tìm đường dẫn bảng từ metadata, chỉ tệp dữ liệu và metadata Iceberg. Nếu có snapshot cũ còn giữ, thay số mẫu dưới đây bằng `snapshot_id` thật của **chính bảng đó**.

```sql
SELECT order_id, status, total_vnd FROM lakehouse.bronze.orders
FOR VERSION AS OF 123456789 WHERE order_id = 123456;
```

**Nói:** “Snapshot cho phép đọc trạng thái bảng ở một thời điểm mà không cần hoàn tác bảng đang dùng.” Nếu snapshot đã hết hạn, chỉ trình bày danh sách còn lại.

<a id="d06"></a>

## 06. Điều phối bằng Airflow · P0

Airflow → **DAGs** → tìm `lakehouse_oltp_` → mở **Grid** của lượt đã chọn, chuyển sang **Graph**, chọn tác vụ và **Logs**. Chụp lại hai biên kỳ, `run_id`, lần thử và dòng log liên quan.

| DAG | Điểm cần mở |
|---|---|
| `lakehouse_oltp_init` | `staging` → `reconcile` → `bronze` → `silver` → `gold` → `maintenance`. Chỉ xem lượt khởi tạo cũ. |
| `lakehouse_oltp_full_daily` | Nạp danh mục, dựng phần Gold tham chiếu; không tự công bố dashboard. |
| `lakehouse_oltp_incremental_daily` | Mở `staging.orders`, tìm `STAGING_WINDOW`. Gold chờ Silver và `wait_full_daily` của đúng kỳ. Mở `gold.tests` rồi `gold.publish`. |
| `lakehouse_oltp_sync` | Từ sự kiện của `gold.publish` tăng dần, lần tới lượt đồng bộ. Kiểm tra schema, khóa nguồn và lần công bố sau đồng bộ. |
| `lakehouse_oltp_purge` | Giải thích xóa vật lý thủ công. Không kích hoạt. |

Trino với quyền đọc metadata công bố — lưu kết quả trước/sau, đối chiếu `GOLD_PUBLISHED` trong log với đúng lượt. Nếu sync đã công bố tiếp thì mã hiện tại có thể khác mã của incremental.

```sql
SELECT publication_id, business_date, verified_at FROM lakehouse.gold._bi_publication;
```

**Nói:** “Công bố và bảo trì là hai mốc khác nhau. Lỗi bảo trì sau công bố không có nghĩa là báo cáo chưa cập nhật.” Dự phòng: [các lượt chạy](../assets/report/verification-main-p0-runs.png) · [sự kiện đồng bộ](../assets/report/verification-main-p0-asset.png).

<a id="d07"></a>

## 07. Nạp tăng dần và chạy lại cùng kỳ · P0

**Buổi tập trên bản sao:** chọn một kỳ đã đóng có giao dịch, không có lượt ghi khác. Lưu kết quả SQL bên dưới tại T0 trước nạp, T1 sau nạp và T2 sau chạy lại. Cố định nguồn và ngày đối soát. Kiểm tra riêng sau đồng bộ để biết bước nào thực sự đưa đơn vào.

1. Chọn lượt theo lịch có `data_interval_start` và `data_interval_end`, xác nhận `full_daily` cùng kỳ thành công. Không bấm Trigger trống cho incremental. Lịch 03:00 có đọc lùi thêm một kỳ; xem biên thực tế trong `STAGING_WINDOW`. `orders` lọc theo `updated_at`, cận đầu lấy, cận cuối loại.
2. Lưu T1 và đợi cả bảo trì lẫn sync kết thúc. Trên bản sao, kiểm tra không còn lượt ghi khác. Chọn đúng lượt incremental → **Clear** toàn bộ nhóm `staging` và các tác vụ phía sau trong đúng kỳ này. Xem trước danh sách trước khi xác nhận: phải trích xuất lại tất cả bảng giao dịch vì sync có thể đã thay Staging. Nếu phạm vi không đúng, hủy thao tác. Chạy lại cùng kỳ không thay thế nạp bù ngoài cửa sổ.
3. Đợi công bố và sync hoàn tất, chạy lại đúng SQL lấy T2. Trong buổi bảo vệ mở hai bộ kết quả đã lưu, không đợi chạy mới.

Trino — thay mã đơn và ngày; chọn ngày ghi nhận của đơn, không mặc định là ngày tạo. So cả hai chiều ngày và kênh, không chỉ tổng toàn hệ thống.

```sql
SELECT count(*) AS live_rows, sum(total_vnd) AS order_value_vnd
FROM lakehouse.gold.fact_order WHERE order_id = 123456 AND NOT _is_deleted;

SELECT revenue_date, channel, store_key, sum(recognized_orders) AS orders,
       sum(net_revenue_vnd) AS net_vnd, sum(refund_vnd) AS refund_vnd
FROM lakehouse.gold.bi_mart_sales_daily WHERE revenue_date = DATE '2026-06-15'
GROUP BY 1, 2, 3 ORDER BY 1, 2, 3;
```

**Đạt:** với đơn mới đủ điều kiện, số dòng fact còn hiệu lực từ 0 → 1 → 1; số đơn và tiền từng nhóm tại T2 khớp T1. Nếu T0 đã có đơn hoặc kỳ không phát sinh, không dùng làm bằng chứng nạp mới. Nếu lệch, giữ cả ba kết quả và kiểm tra sync, giao dịch khác và thời điểm chốt trước khi thao tác tiếp.

**Nói:** “Chạy lại có thể tạo snapshot mới, nhưng không được nhân đôi giá trị nghiệp vụ.” Dự phòng: [kiểm tra biên kỳ](../assets/report/verification-incremental-boundaries.png) và ca nạp bù ở demo 10.

<a id="d08"></a>

## 08. Kiểm tra trước khi công bố · P0

1. Trên lượt `init`, mở `reconcile.orders`: so số dòng và tổng tiền nguồn với Staging. Không gán bước này cho mọi DAG.
2. Mở `silver.orders`: giải thích `matches_bronze` so tập khóa hai chiều. Tập khóa khớp chưa chứng minh mọi thuộc tính đúng hay không có dòng trùng.
3. Mở `gold.tests`, tìm kết quả từng phép kiểm trong log, sau đó xem `gold.publish` có thực sự chạy không.

| Phép kiểm Gold | Câu hỏi cần trả lời |
|---|---|
| `orders_match_silver` | Đơn ở Gold có khớp Silver không? |
| `discount_allocation_conserves` | Phân bổ giảm giá có bảo toàn tổng không? |
| `inventory_daily_grain` | Có trùng vị trí, biến thể và ngày tồn không? |
| `inventory_matches_ledger` | Tồn cuối ngày có khớp sổ biến động không? |
| `sales_marts_agree` | Hai mart có khớp doanh thu và hoàn tiền, kể cả theo nhóm ngày hoàn, kênh, cửa hàng không? |

**Đạt:** các phép kiểm bắt buộc đạt trước công bố. Nếu kiểm tra lỗi, mở log lỗi và trạng thái bước công bố, không đổi mức kiểm tra. Cảnh báo của lượt cũ không chứng minh đã chặn công bố. [Ảnh kiểm tra Gold](../assets/report/verification-main-p0-gold.png) · [đối soát hoàn tiền](../assets/report/verification-main-p0-refund-reconciliation.png).

**Nói:** “Tổng tiền hoàn có thể đúng dù một khoản bị gán nhầm cửa hàng. Vì vậy nhóm kiểm tra cả từng nhóm nghiệp vụ.”

<a id="d09"></a>

## 09. Đồng bộ thay đổi nguồn · P1 · phản biện

Dùng lượt `lakehouse_oltp_sync` đã chuẩn bị trên bản sao. Không sửa schema hay xóa giao dịch thật khi trình chiếu.

1. Chọn một bảng ở nhóm `schema`, tìm `SCHEMA` và đối chiếu danh sách cột đã duyệt. So một lượt thay đổi tương thích với một lượt dừng vì cột chưa duyệt hoặc kiểu không tương thích. Nếu không có lượt lỗi, chỉ trình bày quy tắc, không tuyên bố đã chạy thử.
2. Chọn tác vụ tương ứng ở nhóm `detect`, tìm `SYNC` và các số `deleted`, `restored`, `reload`. Việc so khóa có thể đánh dấu xóa ngay ở bước phát hiện. Đừng chạy nếu chưa chắc nguồn đầy đủ.
3. Trên bản sao có khóa thử đã được chuẩn bị, so kết quả Trino trước khi mất khóa, sau đồng bộ và sau khi nguồn khôi phục khóa rồi đồng bộ lại.

```sql
SELECT order_id, _is_deleted, _deleted_at FROM lakehouse.bronze.orders WHERE order_id = 123456;
SELECT order_id, _is_deleted, _deleted_at FROM lakehouse.silver.orders WHERE order_id = 123456;
```

**Đạt:** bản ghi mất ở nguồn được đánh dấu thay vì xóa vật lý; khi trở lại, chỉ có một dòng hiệu lực. Nếu không có dữ liệu thử, trình bày log và [quy trình đồng bộ](../airflow/lakehouse/oltp/sync.py). Khôi phục bằng bản sao sạch, không dùng `purge`.

**Nói:** “Đồng bộ khóa xử lý bản ghi biến mất hoặc trở lại; chỉ so khóa không phát hiện mọi thay đổi thuộc tính.”

<a id="d10"></a>

## 10. Khi một mart lỗi trước công bố · P0

**Ưu tiên phát lại lượt đã ghi nhận.** Đây là phục hồi do người vận hành thực hiện, không phải tác tử AI. Không gây lỗi trên hệ thống chính.

| Thời điểm | Mở ở đâu | Cần chứng minh |
|---|---|---|
| Trước lỗi | SQL ở 06 và 07, dashboard | Có mã công bố tốt và một nhóm KPI khác rỗng làm đối chứng |
| Lỗi | Airflow → lượt nạp bù → `gold.mart_sales_daily` → Logs | Xác định lỗi xảy ra trước `gold.publish`; kiểm tra mã công bố và đọc lại view bằng quyền BI |
| Khắc phục | Trên bản sao, sau khi sửa nguyên nhân và không còn lượt ghi cạnh tranh | Chọn task lỗi → **Clear** → **Downstream**, xem trước danh sách tác vụ đúng kỳ, gồm kiểm tra và công bố; không chạy riêng bước publish |
| Sau phục hồi | `gold.tests`, `gold.publish`, Trino và Superset | Mã mới, đơn đúng một lần, doanh thu đúng nhóm. Chạy lại cùng kỳ theo 07 không tăng KPI |

**Số liệu dự phòng của ca nạp bù đã ghi nhận trên bản sao 1m:** đơn đến muộn 158.000 VND, trong đó 30.000 VND phí giao; doanh thu thuần tăng 128.000 VND đúng một lần. Không gán số này cho đơn mới tạo trên Console. [Lượt lỗi và chạy lại](../assets/report/verification-gold-recovery-airflow.png) · [nạp bù](../assets/report/verification-late-data-rebuild-airflow.png) · [đối soát trong phụ lục](FINAL_REPORT.md#phu-luc).

**Nếu lỗi giữa lúc thay view:** không cam kết toàn bộ BI vẫn đọc kỳ cũ. Kiểm tra riêng từng view bằng nhóm có dữ liệu đã biết; dừng nếu trả rỗng bất thường. Giữ snapshot và log để điều tra.

**Nói:** “Chúng em xác nhận phục hồi bằng dữ liệu đọc lại, không chỉ bằng màu xanh của tác vụ.”

<a id="d11"></a>

## 11. Từ câu hỏi kinh doanh đến số liệu BI · P0

Superset → **Dashboards**. Dùng tài khoản quản trị BI để giới thiệu, không dùng phiên này để chứng minh RLS. Chỉ đi sâu ba màn hình đầu:

| Dashboard | Thao tác và câu hỏi |
|---|---|
| [Tổng quan điều hành](../assets/report/screenshots/superset/retail-executive.png) | Chỉ tháng gần nhất và tháng so sánh. Doanh thu và lãi gộp thay đổi cùng chiều không? |
| [Doanh thu bán lẻ](../assets/report/screenshots/superset/retail-sales.png) | Tab **Tổng quan** → chọn kỳ, kênh và điểm bán → áp dụng. So **Giá trị đặt hàng** với **Doanh thu thuần**. Bỏ lọc kênh và điểm bán trước khi đối chiếu tổng theo SQL dưới đây. |
| [Tồn kho và bổ sung hàng](../assets/report/screenshots/superset/retail-inventory.png) | Chỉ ngày chốt, tìm mặt hàng cần xem xét bổ sung. Không cộng tồn cuối ngày qua nhiều ngày. |
| [Bán hàng tại cửa hàng (POS)](../assets/report/screenshots/superset/retail-pos.png) | Khung giờ nào có nhiều đơn? |
| [Vận hành đơn hàng](../assets/report/screenshots/superset/retail-operations.png) | Đơn đang vướng ở khâu nào? |
| [Khách hàng và marketing](../assets/report/screenshots/superset/retail-customers.png) | Nhóm khách nào quay lại mua? |
| [Cửa hàng của tôi](../assets/report/screenshots/superset/retail-my_store.png) | Chuyển sang hai tài khoản ở demo 12. |
| [Vận hành nền tảng dữ liệu](../assets/report/screenshots/superset/retail-platform_ops.png) | Phân biệt tình trạng vận hành hiện tại với kỳ báo cáo lịch sử. |

Trino chỉ đọc BI — ví dụ chọn trọn tháng 06/2026 trên dashboard doanh thu, không lọc kênh hoặc điểm bán. Thay kỳ nếu dữ liệu khác; cận cuối SQL không bao gồm ngày 01/07.

```sql
SELECT sum(net_revenue_vnd) AS net_vnd,
       sum(net_revenue_vnd) / 1000000.0 AS net_million_vnd,
       sum(gross_revenue_vnd - discount_vnd - refund_vnd) AS recomputed_vnd
FROM lakehouse.gold.bi_mart_sales_daily
WHERE revenue_date >= DATE '2026-06-01' AND revenue_date < DATE '2026-07-01';
```

**Đạt:** hai số VND khớp và số triệu khớp thẻ sau làm tròn. Đây là đối chiếu cách hiển thị với view, không phải kiểm chứng độc lập từ nguồn. Nếu lệch, kiểm tra ngày ghi nhận, ngày hoàn, bộ lọc, mốc lịch sử, phiên bản công bố và cache. Đặt lại bộ lọc trước khi đổi màn hình.

**Nói:** “Đơn được đếm theo ngày đặt; doanh thu chỉ được ghi nhận khi đơn đã hoàn tất và thanh toán, còn tiền hoàn đi theo ngày hoàn.”

<a id="d12"></a>

## 12. Phân quyền BI · P0

### Ma trận tài khoản cần chuẩn bị

| Phiên | Quyền cần có | Dùng để làm gì |
|---|---|---|
| Quản trị BI | `bi_admin` hoặc quản trị Superset phù hợp | Mở Tổng quan điều hành, lưu URL làm đối chứng |
| Quản lý A | `bi_store_manager` + `bi_store_1` | Xem D&K Hồ Chí Minh 1 |
| Quản lý B | `bi_store_manager` + `bi_store_2` | Xem D&K Hồ Chí Minh 2 |
| Thiếu phạm vi, tùy chọn | Chỉ `bi_store_manager` trên bản thử độc lập, không có quyền rộng | Thử quy tắc mặc định không trả dòng |

`manager_a` và `manager_b` là nhãn tài khoản ở lần thử cũ, không đảm bảo là username trên máy demo. Kiểm tra tên đăng nhập thật trong Superset và ánh xạ đã duyệt theo [thiết lập BI](SETUP.md#6-dashboard-superset). Hai tài khoản quản lý phải đang hoạt động, ánh xạ đến hai định danh nguồn riêng và không kiêm quản trị. Không ghi mật khẩu vào tài liệu.

### Trình diễn trực tiếp

1. **Quyền mở báo cáo:** dùng quản trị mở **Tổng quan điều hành**, sao chép URL. Sang phiên A, mở URL đó. Kỳ vọng không xem được dashboard hay dữ liệu biểu đồ. Lần thử cũ trả 404 cho dashboard và 403 cho truy vấn biểu đồ; không lấy riêng 404 làm bằng chứng nếu chưa xác nhận tài nguyên tồn tại.
2. **Quyền xem dòng:** mở **Cửa hàng của tôi** bằng A và B ở hai cửa sổ cạnh nhau. Cùng URL, cùng khoảng ngày, không lọc nhân viên hoặc giờ. Đợi biểu đồ tải xong. Chỉ tên chi nhánh, doanh thu POS và giá trị tồn. Đừng dùng số đơn làm dấu hiệu duy nhất.
3. **Đối chiếu:** dùng kết nối kiểm chứng đọc các view BI toàn chuỗi, không phải tài khoản quản lý. Ví dụ dưới đây dùng toàn lịch sử tới hết 30/06/2026 và tồn đúng ngày đó.

```sql
SELECT store_key, min(store_name) AS store_name, sum(orders) AS pos_orders,
       sum(revenue_vnd) AS pos_revenue_vnd
FROM lakehouse.gold.bi_mart_pos_hourly
WHERE store_key IN (1, 2) AND order_date <= DATE '2026-06-30'
GROUP BY store_key ORDER BY store_key;

SELECT store_key, sum(closing_value_vnd) AS stock_value_vnd
FROM lakehouse.gold.bi_fact_inventory_daily
WHERE inventory_date = DATE '2026-06-30' AND location_type = 'store' AND store_key IN (1, 2)
GROUP BY store_key ORDER BY store_key;
```

Bằng chứng trên **bản sao 1m ngày 04/12/2026**, kỳ dữ liệu tới 30/06/2026. Đối chiếu đơn vị triệu VND trên giao diện với VND bên dưới; không dùng bảng làm mục tiêu cho snapshot khác.

| Phiên và ảnh dự phòng | Đơn POS | Doanh thu POS (VND) | Giá trị tồn (VND) |
|---|---:|---:|---:|
| [A · Hồ Chí Minh 1](../assets/report/screenshots/superset/retail-my-store-rls-a.png) | 37.412 | 34.456.130.000 | 2.188.577.560 |
| [B · Hồ Chí Minh 2](../assets/report/screenshots/superset/retail-my-store-rls-b.png) | 37.412 | 34.253.940.000 | 2.140.871.398 |

### Khi được hỏi về điều chuyển và thu hồi

Chỉ thực hiện trên bản sao có tài khoản thử và ánh xạ đầy đủ đã duyệt. Nếu thiếu bất kỳ điều kiện nào, dùng kết quả đã ghi trong [Hình 4.9 của báo cáo](FINAL_REPORT.md#hinh-4-9) và không thực hiện thay đổi. **Ánh xạ rỗng có thể thu hồi toàn bộ quyền do quy trình quản lý.**

1. Ghi lại trạng thái nguồn và vai trò ban đầu của A. Người quản trị bản sao chuyển A từ cửa hàng 1 sang 2 ở nguồn. Chạy lệnh đồng bộ riêng quyền dưới đây **chỉ nếu** service đã nhận đúng ánh xạ đầy đủ qua cấu hình JSON. Nếu dùng tệp, áp dụng bind mount theo [hướng dẫn](OPERATIONS.md#dong-bo-quyen-superset), không chạy lệnh trần.

```bash
docker compose run --build --rm --no-deps -T superset-sync python /app/project/access_sync.py
```

2. Kiểm tra `SUPERSET_ACCESS_RESULT`, tải lại cùng phiên A, xác nhận truy vấn mới chỉ còn cửa hàng 2. Không dùng dữ liệu đã tải sẵn để kết luận.
3. Quản trị vô hiệu hóa A tại nguồn thử, đồng bộ lại, tải lại phiên A. Kiểm tra truy vấn biểu đồ mới không trả dữ liệu; lần thử trước trả 403. B vẫn phải xem được đúng cửa hàng 2.
4. Khôi phục trạng thái hoạt động và cửa hàng 1 của A, đồng bộ rồi đăng nhập lại để kiểm chứng cả A và B. Nếu chưa khôi phục được, dừng buổi tập và báo quản trị, không cấp quyền rộng để thay thế.
5. **Ca thiếu phạm vi:** tài khoản thử chỉ có vai trò dashboard mà không có vai trò chi nhánh phải nhận dữ liệu rỗng do điều kiện `1 = 0`. Phân biệt với tài khoản nguồn `store_manager` không có `store_id`: đồng bộ chuẩn không cấp vai trò BI cho trường hợp này.

**Nói:** “RBAC quyết định mở được báo cáo nào, RLS quyết định được đọc dòng nào. Thay đổi bộ lọc giao diện không cấp thêm quyền. SQL trực tiếp qua Trino là lớp kiểm soát khác.”

<a id="d13"></a>

## 13. Bảo trì Iceberg · P2 · phản biện

Airflow → lượt đã hoàn tất → `maintenance` → `optimize` → `expire` → `orphan`. Đọc log từng bước. Trino kỹ thuật — xem số tệp hiện tại và các snapshot đã ghi nhận ở demo 05:

```sql
SELECT count(*) AS data_files, sum(file_size_in_bytes) AS bytes_on_disk
FROM lakehouse.bronze."orders$files" WHERE content = 0;
```

**Đối chiếu:** dùng hai kết quả lưu trước và sau `optimize` trên cùng bảng, không có nạp xen giữa. So số tệp, số dòng và tổng tiền; có thể không có tệp đủ điều kiện gộp. Chỉ có một lần đo thì không kết luận hiệu quả. Không chạy xóa snapshot hoặc tệp thủ công. Nếu thiếu log, mở [mô tả bảo trì](OPERATIONS.md#5-bảo-trì-iceberg).

**Nói:** “Gộp file thay đổi cách lưu vật lý. Hết hạn snapshot và dọn tệp không còn tham chiếu là hai việc khác nhau; phải bảo vệ phiên bản BI còn sử dụng.”

## Kết thúc và tập lại

- [ ] Ghi lại kỳ, mã đơn, mã lượt, phiên bản công bố, bộ lọc và kết quả từng bước. Ghi rõ phần nào thực hiện trực tiếp, phần nào dùng ảnh cũ.
- [ ] Đặt lại bộ lọc, kiểm tra đã hoàn nguyên quyền tài khoản thử và đăng xuất các phiên trình chiếu. Không xóa giao dịch, volume hoặc snapshot trên hệ chính.
- [ ] Nếu cần lặp lại từ trạng thái ban đầu, dùng bản sao sạch đã kiểm tra. Không dùng lại mã đơn của lần trước để tính chênh lệch của lần mới.

**Câu hỏi chốt:** “Airflow xanh đã đủ chưa?” — Chưa. Phải đối chiếu dữ liệu nguồn, kết quả biến đổi, phiên bản công bố và dữ liệu người dùng thực sự nhìn thấy trong đúng phạm vi quyền.
