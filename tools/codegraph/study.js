const dag = name => 'dags.lakehouse_oltp_' + name;
const gold = name => 'dbt/models/oltp/' + name + '.sql';
const silver = name => 'dbt/models/silver/' + name + '.sql';
const api = name => 'platform_app.api.modules.' + name;
const test = name => 'dbt/tests/oltp/' + name + '.sql';
const publish = 'macro.publish_gold';
const sales = gold('mart_sales_daily');
const order = gold('fact_order');
const inventory = gold('fact_inventory_daily');
const extract = 'lakehouse.oltp.staging.extract_table';
const replay = 'tasks.oltp._replay_window';
const merge = 'lakehouse.oltp.bronze.merge_bronze';
const checkSales = test('sales_marts_agree');
const checkStock = test('inventory_matches_ledger');

const architecture = {
  'Dòng dữ liệu': [
    ['Streamlit', 'Chọn một kịch bản mua hàng rồi theo lời gọi HTTP của Console.', 'platform_app.ui.scenarios.steps.buy'],
    ['FastAPI', 'Kiểm tra tài khoản và giỏ, khóa các dòng cần cập nhật rồi ghi đơn.', api('checkout.service.checkout')],
    ['PostgreSQL', 'Lưu đơn theo order_id. Bộ sinh cũng nạp lịch sử trực tiếp vào nguồn.', 'postgres.orders'],
    ['PyArrow · Staging', 'Đọc từng lô theo cửa sổ thời gian và thay bản trích gần nhất.', extract],
    ['PyIceberg · Bronze', 'Hợp nhất theo khóa. Iceberg quản lý snapshot, MinIO lưu tệp dữ liệu và metadata.', merge],
    ['dbt · Silver', 'Trino thực thi SQL chuẩn hóa kiểu dữ liệu của từng đơn.', silver('orders')],
    ['Gold · Fact', 'Tính lại đơn có thay đổi và xác định ngày doanh thu theo giờ Việt Nam.', order],
    ['Gold · Mart', 'Tổng hợp theo ngày, kênh, cửa hàng và thành phố. Hoàn tiền giảm doanh thu vào ngày hoàn.', sales],
    ['BI View', 'Sau kiểm tra, ghim snapshot và chuyển mã kỳ để các view trả dữ liệu.', publish],
    ['Superset', 'Dataset truy vấn qua Trino. Biểu đồ tổng hợp theo bộ lọc của người xem.', 'retail']
  ],
  'Điều phối': [
    ['Khởi tạo thủ công', 'Tạo bảng, nạp lịch sử, đối soát Staging với nguồn rồi dựng Silver và Gold.', dag('init')],
    ['Danh mục · 03:00', 'Nhánh song song A nạp lại bảng tham chiếu và dựng chiều liên quan.', dag('full_daily')],
    ['Giao dịch · 03:00', 'Nhánh B nạp tăng dần. Sensor đợi nhánh A cùng kỳ trước Gold. Xem retries và pool trong DAG.', dag('incremental_daily')],
    ['Kiểm tra và công bố', 'Task tests lỗi sẽ chặn publish. Sau sửa lỗi, chạy lại task bị lỗi và các bước phụ thuộc cần thiết.', 'tasks.dbt.gold_task_group'],
    ['Đồng bộ theo Asset', 'Sự kiện công bố kích hoạt kiểm tra cấu trúc, khóa mất và dòng khôi phục.', dag('sync')],
    ['Dọn thủ công', 'Nhánh riêng chỉ dùng khi quyết định loại dòng đã đánh dấu. Xóa Gold và Silver trước Bronze.', dag('purge')]
  ],
  'Phân quyền': [
    ['Quản trị', 'Console chuyển yêu cầu cấp quyền sang backend.', 'platform_app.ui.views.access.render'],
    ['Polaris', 'Quản lý principal, role và quyền catalog cho mỗi workload.', 'platform_app.access_admin.polaris'],
    ['Credential exporter', 'Ghi credential vào vùng lưu trữ của workload tương ứng.', 'platform_app.credential_export.storage'],
    ['Iceberg và MinIO', 'Client dùng catalog lấy thông tin bảng và quyền lưu trữ tạm thời.', 'lakehouse.utils.iceberg'],
    ['Trino', 'Lớp truy vấn có quy tắc truy cập riêng cho từng tài khoản.', 'platform_app.provisioning.trino'],
    ['Superset', 'RBAC giới hạn dashboard, RLS lọc dòng theo cửa hàng trên dataset được cấu hình.', 'access_sync']
  ]
};
const businesses = {
  'Đặt hàng': [
    ['Gửi checkout', 'Mang khóa chống lặp và thông tin thanh toán tới API.', api('checkout.router.create_checkout')],
    ['Kiểm tra yêu cầu', 'Tra đơn đã tồn tại. Cùng khách thì trả đơn cũ, khác khách báo xung đột.', api('checkout.service.checkout')],
    ['Ghi giao dịch', 'Khóa giỏ và SKU, kiểm tra tồn và coupon. Lỗi làm giao dịch dừng. Theo dõi từng dòng trừ kho trong _work.', api('checkout.service.checkout._work')],
    ['Đọc lại đơn', 'Một đơn có nhiều dòng hàng. Không cộng lại total_vnd trên từng dòng.', 'postgres.orders'],
    ['Chờ kỳ nạp', 'Đơn phải thuộc cửa sổ đọc. Giao dịch commit muộn có thể cần nạp bù.', 'tasks.oltp.staging_incremental'],
    ['Ghi nhận doanh thu', 'Cần cả completed_at và paid_at. Đơn COD mới xác nhận chưa đủ điều kiện.', order],
    ['Báo cáo', 'BI đọc kỳ đã công bố, còn chịu giới hạn lịch sử và quyền cửa hàng.', publish]
  ],
  'Hủy đơn': [
    ['Yêu cầu hủy', 'Xác định chủ đơn và khóa yêu cầu.', api('orders.router.cancel_customer_order')],
    ['Kiểm tra và hoàn tồn', 'Nhánh hủy này đòi hỏi trạng thái paid và thanh toán thành công. Kiểm tra lịch sử để tránh hoàn hai lần.', api('orders.service.cancel_order._work')],
    ['Sổ kho', 'Đối chiếu lượng hoàn tại nơi xuất theo order_id và variant_id.', 'postgres.inventory_transactions'],
    ['Phân tích hủy', 'Nhóm theo ngày đặt, kênh, lý do và phương thức thanh toán.', gold('mart_cancellations_daily')],
    ['Doanh thu', 'Hoàn tiền của đơn chưa ghi nhận không bị trừ vào doanh thu.', sales]
  ],
  'Trả hàng và hoàn tiền': [
    ['Tạo yêu cầu', 'Kiểm tra dòng hàng và số lượng có thể trả.', api('returns.router.create_return_request')],
    ['Kiểm định', 'Sau duyệt và nhận hàng, chỉ tính phần được chấp nhận. Chặn vượt số tiền còn được hoàn.', api('returns.service.inspect_and_resolve_admin_return')],
    ['Thanh toán', 'Theo refund qua payment_id và phân biệt hoàn thành với yêu cầu đang chờ.', 'postgres.refunds'],
    ['Phân bổ', 'Tính phần tiền từng dòng theo chênh lệch lũy kế để bảo toàn số nguyên VND.', gold('fact_return')],
    ['Giảm doanh thu', 'Ghi giảm ngày hoàn thành công. Điều chỉnh giá vốn cho phần nhận lại.', sales],
    ['Đối soát', 'Kiểm tra cả tổng và nhóm ngày hoàn, kênh, cửa hàng.', checkSales]
  ],
  'Nhập kho': [
    ['Nhận phiếu', 'Kiểm tra khóa idempotency trước khi ghi.', api('inbound.router.create_receipt')],
    ['Ghi nhận', 'Theo các cập nhật chi tiết phiếu, giá vốn và tồn kho trong giao dịch.', api('inbound.service.create_inbound_receipt')],
    ['Sổ biến động', 'Kiểm tra lượng tăng theo vị trí và SKU.', 'postgres.inventory_transactions'],
    ['Tồn cuối ngày', 'Biến động đến muộn có thể đổi mọi số dư từ ngày phát sinh trở đi.', inventory],
    ['Xác minh', 'Nếu số dư khác sổ, tìm vị trí và ngày lệch đầu tiên trước khi dựng lại.', checkStock],
    ['Báo cáo tồn', 'Đọc số dư tại ngày chốt, tránh cộng tồn qua nhiều ngày.', gold('mart_inventory_current')]
  ],
  'Giao dịch đến muộn': [
    ['Xác định khoảng thiếu', 'Giao dịch chưa commit khi trích xuất có thể bị bỏ sót dù timestamp nằm trong kỳ.', 'tasks.oltp.staging_incremental'],
    ['Nạp bù', 'Kiểm tra mốc có múi giờ và giới hạn cuối. Tách phần cũ khỏi cửa sổ thường lệ.', replay],
    ['Gộp đầu vào', 'Đọc bù và kỳ chính trong cùng lần ghi Staging.', extract],
    ['Chặn ghi lùi', 'So sánh phiên bản theo khóa trước upsert.', 'lakehouse.oltp.bronze.filter_current'],
    ['Đối chiếu', 'So khóa và giá trị đơn với Silver, kiểm tra lại KPI và kỳ công bố.', test('orders_match_silver')]
  ]
};

// Symptom, detection, possible effect, retry condition, verification, implementation.
const failures = [
 ['Schema drift','Kiểm tra cột báo thay đổi phá vỡ cấu trúc','Bảng nguồn và model Silver liên quan bị chặn','Duyệt kiểu hoặc cột mới, sửa TableSpec và model trước khi đồng bộ và nạp lại','So schema và khóa Bronze với Silver','lakehouse.oltp.drift.classify'],
 ['Giao dịch đến muộn','Khóa có ở nguồn nhưng thiếu ở kỳ trích','Số đơn và doanh thu có thể thiếu dù DAG xanh','Khi nguồn đã commit, chọn cửa sổ replay bao phủ mốc giao dịch bị thiếu','So khóa và tổng tiền, chạy lại cùng kỳ để kiểm tra trùng',replay],
 ['Nạp trùng','Kiểm tra unique hoặc grain trả dòng lỗi','Đơn hoặc tồn kho bị đếm lặp','Tìm khóa hoặc phép JOIN nhân dòng. Sửa nguyên nhân trước khi dựng lại phạm vi sai','Đếm theo khóa và đối chiếu với nguồn','lakehouse.oltp.bronze.upsert_table'],
 ['Sai tiền hoàn','sales_marts_agree trả nhóm refund_grain','Hai Mart doanh thu lệch, kiểm tra chặn công bố','Tách ngày hoàn, kênh và cửa hàng lệch. Sửa phép phân bổ rồi dựng lại Fact và Mart liên quan','Đối chiếu hai Mart với tiền hoàn thành công và PostgreSQL',checkSales],
 ['Lệch tồn kho','inventory_matches_ledger báo sai số dư','Số dư các ngày sau cũng có thể sai','Xác định vị trí, SKU và ngày đầu sai. Khôi phục biến động trước khi tính lại chuỗi tồn','So sổ kho và tính duy nhất của vị trí theo ngày',checkStock],
 ['PostgreSQL mất kết nối','Task trích xuất báo lỗi kết nối','Staging thiếu kỳ mới, downstream chờ','Sau khi kết nối ổn định, kiểm tra mốc kỳ và chạy lại tác vụ đọc lỗi','So đếm nguồn với bản trích cùng mốc','tasks.oltp.staging_full'],
 ['Trino gián đoạn','Truy vấn dbt mất kết nối','Một số model có thể đã commit','Xem trạng thái truy vấn và snapshot trước khi retry. Dựng lại các phụ thuộc cần thiết khi cụm ổn định','Chạy lại kiểm thử và kiểm tra kỳ BI','tasks.dbt.gold_task_group'],
 ['Lỗi ghi Iceberg','Commit báo lỗi hoặc trạng thái chưa rõ','Bảng đích có thể giữ snapshot trước','Đọc lại snapshot hiện hành, kiểm tra xung đột ghi trước khi nạp lại theo khóa','So khóa và mốc ingestion sau ghi',merge],
 ['Lỗi giữa công bố','Task publish lỗi khi thay view','Một số view mới có thể trả rỗng vì sai publication_id','Chốt tập snapshot hợp lệ, kiểm tra lại test, hoàn tất công bố đồng bộ khi không còn tiến trình ghi cạnh tranh','Kiểm tra từng view, mã kỳ và tổng KPI',publish],
 ['Maintenance lỗi sau publish','Optimize, expire hoặc orphan báo lỗi','Kỳ mới có thể đã phục vụ và sự kiện sync đã phát','Xác minh snapshot BI còn đọc được và nguyên nhân bảo trì. Chỉ chạy lại bước bảo trì an toàn','Đọc lại các view và trạng thái sync sau bảo trì','lakehouse.utils.maintenance.maintain_tables']
];
const ruleText = {
  unique: ['Duy nhất','Một khóa khác NULL xuất hiện nhiều lần.'],
  not_null: ['Đầy đủ','Cột bắt buộc nhận NULL.'],
  accepted_values: ['Hợp lệ','Nhóm trạng thái ngoài completed, cancelled, failed, processing.'],
  matches_bronze: ['Đầy đủ','Khóa chỉ có ở một phía khi đối chiếu Bronze và Silver.'],
  discount_allocation_conserves: ['Nhất quán','Tổng giảm giá phân bổ lệch giảm giá của đơn.'],
  sales_marts_agree: ['Nhất quán','Tổng doanh thu, tiền hoàn, giá vốn hoàn hoặc nhóm hoàn tiền lệch giữa các nguồn đối chiếu.'],
  inventory_daily_grain: ['Duy nhất','Vi phạm mức chi tiết vị trí và ngày tồn kho.'],
  inventory_matches_ledger: ['Nhất quán','Số dư tồn lệch với biến động sổ kho.'],
  orders_match_silver: ['Nhất quán','Số liệu đơn ở Gold lệch so với Silver.']
};
