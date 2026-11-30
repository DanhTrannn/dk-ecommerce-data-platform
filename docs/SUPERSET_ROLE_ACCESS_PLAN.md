# Dashboard theo vai trò và phạm vi cửa hàng

Thiết kế này đã được triển khai trong Superset. Ma trận 8 dashboard và số biểu đồ theo vai trò nằm trong [hướng dẫn thiết lập](SETUP.md#6-dashboard-superset). Danh sách kiểm chứng bên dưới dùng khi cấp quyền, đổi chi nhánh hoặc nâng cấp dataset.

## 1. Ánh xạ tài khoản

Tạo tài khoản trong Superset rồi ánh xạ `superset_username` sang `api_public_id` theo [hướng dẫn thiết lập](SETUP.md#6-dashboard-superset). Giữ tài khoản Superset bootstrap admin riêng. Bộ đồng bộ đọc `public_id`, `role`, `status` và `store_id` từ PostgreSQL trong phiên chỉ đọc. Tài khoản API phải ở trạng thái `active`.

Mỗi vai trò API được ánh xạ sang vai trò BI tương ứng, ví dụ `sales_manager` sang `bi_sales_manager`. Quản lý cửa hàng cần đồng thời có `bi_store_manager` và `bi_store_<store_id>`. Bộ đồng bộ đặt lại toàn bộ danh sách vai trò của người dùng được quản lý theo ánh xạ hiện tại. Chuyển chi nhánh thay vai trò phạm vi. Vô hiệu hóa, xóa ánh xạ hoặc thiếu chi nhánh khiến người dùng mất vai trò BI được quản lý. [Mã ánh xạ và đồng bộ](../infrastructure/superset/access_sync.py)

## 2. Quyền xem và phạm vi dòng

- Dashboard RBAC cấp quyền theo ma trận khai báo trong `DASHBOARD_ROLES`. `bi_system_admin` xem Platform Ops. `bi_admin` có quyền xem toàn chuỗi.
- Dashboard **Cửa hàng của tôi** dùng ba dataset phạm vi cửa hàng `store_pos`, `store_inventory` và `store_stock_health`. RLS áp `store_key = <store_id>`. Quy tắc mặc định `1 = 0` chặn truy vấn khi thiếu vai trò phạm vi. `Admin` và `bi_admin` được miễn khỏi quy tắc mặc định để xem toàn chuỗi.
- Quyền BI nghiệp vụ cho phép xem dashboard và sử dụng bộ lọc. Danh sách quyền do repo quản lý không cấp Explore, SQL Lab hay quyền xuất dữ liệu. [Định nghĩa dashboard và dataset](../infrastructure/superset/retail.py) · [Danh sách quyền và quy tắc RLS](../infrastructure/superset/access_sync.py)

## 3. Đồng bộ và thu hồi

`make superset-sync` commit quyền trước khi chạy truy vấn kiểm tra dataset qua Trino. Nếu tài khoản API thay đổi, quyền BI có hiệu lực sau lần đồng bộ quyền kế tiếp. Khi chỉ cần cập nhật quyền, dùng lệnh đồng bộ riêng trong [hướng dẫn vận hành](OPERATIONS.md#đồng-bộ-quyền-superset).

Đồng bộ giữ URL dashboard hiện có. Khi fingerprint thay đổi, repo tạo phiên bản dataset và biểu đồ cần thiết, cập nhật dashboard và gắn lại quyền RLS trong giao dịch metadata. Platform Ops hiện theo dõi thống kê lớp Lakehouse, độ mới Bronze và danh sách mart Gold hiện có. Trạng thái DAG và kết quả đồng bộ BI xem trong Airflow và log lệnh đồng bộ.

## 4. Bài nghiệm thu

| Tình huống | Kết quả đạt |
|---|---|
| Quản lý A và B mở cùng URL, hai chi nhánh có chung SKU nhưng doanh số và tồn khác nhau | Mỗi tài khoản thấy đúng số liệu chi nhánh của mình, khớp truy vấn đối soát trong Trino |
| Mở URL dashboard toàn chuỗi hoặc gọi API biểu đồ bằng tài khoản chi nhánh | Truy cập ngoài quyền bị từ chối. API của biểu đồ được cấp chỉ trả dữ liệu đúng phạm vi |
| Đổi tham số bộ lọc sang chi nhánh khác, mở danh sách giá trị bộ lọc và thử xuất | Truy vấn giữ đúng điều kiện RLS. Bộ lọc chỉ hiển thị dữ liệu được phép. Thao tác xuất bị chặn |
| Tài khoản có role nghiệp vụ nhưng thiếu role phạm vi | Truy cập bị từ chối hoặc mọi truy vấn phạm vi trả 0 dòng |
| Chuyển quản lý từ A sang B khi phiên còn mở, rồi đồng bộ quyền | Truy vấn mới trả dữ liệu B và quyền với dữ liệu A đã bị thu hồi |
| Vô hiệu hóa tài khoản hoặc xóa ánh xạ, rồi đồng bộ | Phiên đang mở mất quyền truy vấn dữ liệu BI được quản lý |
| Chạy đồng bộ hai lần hoặc publish lại với dataset mới | Role và rule giữ đúng cấu hình, không sinh bản trùng. Dataset mới áp RLS từ truy vấn đầu tiên |
| Hai người dùng thuộc các phòng ban khác nhau | Mỗi người mở được các dashboard đúng vai trò của mình |
