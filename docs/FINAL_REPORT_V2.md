# **Thiết kế và triển khai Data Lakehouse phục vụ xử lý và phân tích dữ liệu bán lẻ thời trang đa kênh**

<a id="tom-tat"></a>

## TÓM TẮT

Đồ án xây dựng một Data Lakehouse để phân tích dữ liệu bán lẻ thời trang đa kênh trong môi trường mô phỏng, gồm đơn trực tuyến và giao dịch tại quầy (POS). Bộ sinh CLI lịch sử độc lập ghi thẳng dữ liệu vào PostgreSQL, còn Platform Console gọi HTTP API FastAPI để backend ghi giao dịch kiểm thử vào PostgreSQL. Airflow điều phối nạp theo lô vào các bảng Iceberg trên MinIO. Polaris quản lý catalog và quyền truy cập bảng, còn dbt và Trino phục vụ chuẩn hóa và tổng hợp trước khi Superset trình bày kết quả. Số đơn, doanh thu, hoàn tiền và tồn kho dùng những mốc thời gian khác nhau để không đánh đồng ngày đặt với ngày ghi nhận doanh thu hoặc cộng sai số dư tồn.

Tập minh chứng chính cho KPI, dashboard và phân quyền là lịch sử tổng hợp preset 1m, gồm 997.667 đơn online và 149.650 đơn POS, tổng cộng 1.147.317 đơn đến hết ngày 30/06/2026. Tám dashboard được quan sát trên một môi trường cô lập đọc bản sao Iceberg. Số đơn, doanh thu thuần, giao đúng hạn và tồn kho được đối chiếu theo kỳ và đơn vị tương ứng. Kết quả là bằng chứng truy vấn và hiển thị trên dữ liệu mô phỏng, không đại diện cho doanh số thị trường hay năng lực chịu tải sản xuất.

Một phép thử riêng trên ba đơn tổng hợp xác nhận hai luồng nạp danh mục và nạp tăng dần chạy thành công cùng kỳ. Đơn có mốc cập nhật ở biên đầu vào Gold đúng một lần; đơn ở biên cuối không được nạp trong kỳ. Đối soát độc lập giữa PostgreSQL và Gold khớp cả số đơn và số tiền trong phạm vi phép thử.

Một phép thử đầu cuối khác tạo một đơn online qua API nghiệp vụ bằng bộ chạy kịch bản Console. Sau khi nạp, PostgreSQL, Gold và API biểu đồ Superset khớp 1 đơn và 1.000.000 VND doanh thu thuần. Chạy lại cùng kỳ mà không phát sinh giao dịch mới không làm tăng hai chỉ tiêu.

Trong một môi trường cô lập dựng từ preset 1m, đối soát PostgreSQL, Gold và Superset ghi nhận 1.000 đơn online và 197.525.000 VND doanh thu thuần cho ngày 04/12/2026. Trình duyệt hiển thị doanh thu làm tròn là 198 triệu VND. Luồng tăng dần đạt 61/64 tác vụ, dừng ở bước bảo trì sau Gold và có một cảnh báo đối soát tồn kho trên 19 dòng. Trạng thái cuối của DAG là `failed`. Phép thử dùng dữ liệu và lượt chạy riêng với phần minh họa dashboard lịch sử và benchmark Staging trên preset 100k.

Hai phép thử vận hành bổ sung xác nhận một mart có thể còn ở phiên bản cũ khi tác vụ Gold khác đã ghi thành công, và hai kỳ tăng dần đều có thể xanh dù bỏ sót đơn commit sau trích xuất. Trong phạm vi thử, chạy lại đúng tác vụ và khởi tạo lại từ nguồn lần lượt khôi phục số liệu của hai ca.

Trên tập 100k riêng cho benchmark PostgreSQL → Iceberg Staging, trung vị qua ba lượt của mỗi phương án là 2,61 giây khi nạp hằng ngày và 31,09 giây khi nạp lại toàn bộ. Phần dữ liệu cùng phạm vi khớp sau khi đọc lại; số đo chỉ phản ánh chặng Staging, không phải độ trễ toàn tuyến hay kết quả trên tập dashboard.

Từ khóa: Data Lakehouse, Apache Iceberg, dữ liệu mô phỏng, xử lý theo lô, bán lẻ đa kênh, phân quyền cấp dòng.

Bộ minh chứng riêng đi kèm báo cáo cung cấp số liệu đối soát, trạng thái thực thi và ảnh quan sát để kiểm tra lại các kết quả thực nghiệm.

## MỤC LỤC

- [Tóm tắt](#tom-tat)
- [DANH MỤC HÌNH](#danh-muc-hinh)
- [DANH MỤC BẢNG](#danh-muc-bang)
- [DANH MỤC TỪ VIẾT TẮT](#danh-muc-tu-viet-tat)
- [CHƯƠNG 1. TỔNG QUAN ĐỀ TÀI](#chuong-1)
  - [1.1. Tính cấp thiết của đề tài](#muc-1-1)
  - [1.2. Mục tiêu nghiên cứu](#muc-1-2)
  - [1.3. Nhiệm vụ nghiên cứu](#muc-1-3)
  - [1.4. Đối tượng và phạm vi nghiên cứu](#muc-1-4)
  - [1.5. Tổng quan các công trình liên quan](#muc-1-5)
  - [1.6. Kết quả dự kiến đạt được](#muc-1-6)
- [CHƯƠNG 2. CƠ SỞ LÝ THUYẾT VÀ CÔNG NGHỆ ÁP DỤNG](#chuong-2)
  - [2.1. Tổng quan về thương mại điện tử và bán hàng đa kênh](#muc-2-1)
    - [2.1.1. Mô hình thương mại điện tử và bán hàng đa kênh](#muc-2-1-1)
    - [2.1.2. Quy trình quản lý bán hàng, đơn hàng và tồn kho](#muc-2-1-2)
    - [2.1.3. Vai trò của phân tích dữ liệu trong hoạt động kinh doanh](#muc-2-1-3)
    - [2.1.4. Hệ thống chỉ số KPI trong thương mại điện tử](#muc-2-1-4)
  - [2.2. Kiến trúc và công nghệ của lớp giao dịch nguồn](#muc-2-2)
    - [2.2.1. Dịch vụ giao dịch và giao diện REST API](#muc-2-2-1)
    - [2.2.2. Cơ sở dữ liệu giao dịch OLTP](#muc-2-2-2)
    - [2.2.3. Xác thực, phân quyền và bảo mật hệ thống](#muc-2-2-3)
  - [2.3. Kiến trúc và công nghệ lưu trữ Data Lakehouse](#muc-2-3)
    - [2.3.1. Tổng quan về kiến trúc Data Lakehouse](#muc-2-3-1)
    - [2.3.2. Mô hình kiến trúc dữ liệu phân tầng Medallion](#muc-2-3-2)
    - [2.3.3. Lưu trữ Object Storage và định dạng bảng mở Apache Iceberg](#muc-2-3-3)
    - [2.3.4. Mô hình dữ liệu phân tích Kimball](#muc-2-3-4)
  - [2.4. Công nghệ thu thập và xử lý dữ liệu lớn](#muc-2-4)
    - [2.4.1. Thu thập và xử lý dữ liệu theo lô với PyIceberg và dbt](#muc-2-4-1)
    - [2.4.2. Đồng bộ thay đổi nguồn](#muc-2-4-2)
    - [2.4.3. Điều phối luồng dữ liệu tự động với Apache Airflow](#muc-2-4-3)
    - [2.4.4. Kiểm soát chất lượng dữ liệu và quản lý lỗi](#muc-2-4-4)
  - [2.5. Công nghệ phân tích và trực quan hóa dữ liệu](#muc-2-5)
    - [2.5.1. Công cụ truy vấn dữ liệu phân tán Apache Trino](#muc-2-5-1)
    - [2.5.2. Trực quan hóa dữ liệu và xây dựng Dashboard với Apache Superset](#muc-2-5-2)
- [CHƯƠNG 3. PHÂN TÍCH VÀ THIẾT KẾ HỆ THỐNG](#chuong-3)
  - [3.1. Phân tích yêu cầu hệ thống](#muc-3-1)
    - [3.1.1. Bối cảnh và phát biểu bài toán](#muc-3-1-1)
    - [3.1.2. Tác nhân và phạm vi hệ thống](#muc-3-1-2)
    - [3.1.3. Yêu cầu chức năng](#muc-3-1-3)
    - [3.1.4. Yêu cầu phi chức năng](#muc-3-1-4)
  - [3.2. Phân tích chức năng và quy trình nghiệp vụ](#muc-3-2)
    - [3.2.1. Sơ đồ use case tổng quát](#muc-3-2-1)
    - [3.2.2. Phân hệ nguồn giao dịch](#muc-3-2-2)
    - [3.2.3. Phân hệ pipeline dữ liệu](#muc-3-2-3)
    - [3.2.4. Phân hệ quản trị quyền Lakehouse](#muc-3-2-4)
    - [3.2.5. Phân hệ BI](#muc-3-2-5)
    - [3.2.6. Sơ đồ tuần tự các luồng chính](#muc-3-2-6)
  - [3.3. Thiết kế kiến trúc tổng thể](#muc-3-3)
    - [3.3.1. Kiến trúc tổng thể toàn hệ thống](#muc-3-3-1)
    - [3.3.2. Thiết kế API nguồn dữ liệu](#muc-3-3-2)
    - [3.3.3. Kiến trúc nền tảng Data Lakehouse và phục vụ phân tích](#muc-3-3-3)
    - [3.3.4. Mô hình tương tác giữa các luồng dữ liệu](#muc-3-3-4)
  - [3.4. Thiết kế cơ sở dữ liệu giao dịch (OLTP)](#muc-3-4)
    - [3.4.1. Phân tích các cụm thực thể nghiệp vụ](#muc-3-4-1)
    - [3.4.2. Thiết kế sơ đồ quan hệ thực thể (ERD)](#muc-3-4-2)
    - [3.4.3. Thiết kế lớp miền nghiệp vụ (Class diagram)](#muc-3-4-3)
    - [3.4.4. Thiết kế lược đồ cơ sở dữ liệu vật lý PostgreSQL (28 bảng)](#muc-3-4-4)
    - [3.4.5. Ràng buộc toàn vẹn và bảo đảm tính nhất quán giao dịch](#muc-3-4-5)
  - [3.5. Thiết kế nền tảng Data Lakehouse (OLAP)](#muc-3-5)
    - [3.5.1. Xác định và phân loại nguồn dữ liệu](#muc-3-5-1)
    - [3.5.2. Thiết kế quy trình trích xuất Batch và đồng bộ nguồn](#muc-3-5-2)
    - [3.5.3. Thiết kế các tầng dữ liệu Medallion](#muc-3-5-3)
    - [3.5.4. Thiết kế mô hình dữ liệu Dimensional Model (Star Schema) và Data Marts](#muc-3-5-4)
    - [3.5.5. Thiết kế quy trình kiểm soát chất lượng dữ liệu và bảo mật thông tin](#muc-3-5-5)
  - [3.6. Thiết kế Platform Console và Dashboard Superset](#muc-3-6)
    - [3.6.1. Thiết kế màn hình Mô phỏng API trên Console](#muc-3-6-1)
    - [3.6.2. Thiết kế màn hình Quản trị quyền Lakehouse trên Console](#muc-3-6-2)
    - [3.6.3. Thiết kế hệ thống Dashboard BI trên Superset](#muc-3-6-3)
- [CHƯƠNG 4. TRIỂN KHAI VÀ ĐÁNH GIÁ THỰC NGHIỆM](#chuong-4)
  - [4.1. Môi trường và kiến trúc triển khai](#muc-4-1)
    - [4.1.1. Tổ chức các thành phần và môi trường phát triển](#muc-4-1-1)
    - [4.1.2. Đóng gói và triển khai dịch vụ bằng Docker Compose](#muc-4-1-2)
    - [4.1.3. Cấu hình mạng, kết nối và phân bổ tài nguyên](#muc-4-1-3)
  - [4.2. Xây dựng Backend và cơ sở dữ liệu giao dịch](#muc-4-2)
    - [4.2.1. Khởi tạo cơ sở dữ liệu và quản lý lược đồ](#muc-4-2-1)
    - [4.2.2. Xây dựng dịch vụ xác thực, phân quyền và bảo mật API](#muc-4-2-2)
    - [4.2.3. Triển khai các module nghiệp vụ](#muc-4-2-3)
  - [4.3. Xây dựng Platform Console](#muc-4-3)
    - [4.3.1. Màn hình Mô phỏng API trên Console (Streamlit)](#muc-4-3-1)
    - [4.3.2. Màn hình Quản trị quyền Lakehouse trên Console (Streamlit)](#muc-4-3-2)
  - [4.4. Xây dựng hệ thống thu thập dữ liệu](#muc-4-4)
    - [4.4.1. Thu thập dữ liệu giao dịch PostgreSQL theo lô bằng PyIceberg và Airflow](#muc-4-4-1)
    - [4.4.2. Đồng bộ dòng bị xoá và thay đổi cột ở nguồn](#muc-4-4-2)
  - [4.5. Xây dựng nền tảng Data Lakehouse](#muc-4-5)
    - [4.5.1. Triển khai lớp lưu trữ MinIO S3, Iceberg và Polaris REST Catalog](#muc-4-5-1)
    - [4.5.2. Xử lý và chuyển đổi dữ liệu tại tầng Bronze và Silver](#muc-4-5-2)
    - [4.5.3. Xây dựng tầng Gold và các Data Mart phục vụ phân tích](#muc-4-5-3)
    - [4.5.4. Điều phối toàn diện Pipeline bằng Apache Airflow](#muc-4-5-4)
    - [4.5.5. Kiểm soát chất lượng dữ liệu và khả năng chạy lại (idempotency)](#muc-4-5-5)
  - [4.6. Xây dựng hệ thống Business Intelligence và phục vụ phân tích](#muc-4-6)
    - [4.6.1. Kết nối Apache Trino và phân quyền truy vấn phân tích](#muc-4-6-1)
    - [4.6.2. Trực quan hóa dữ liệu với Apache Superset](#muc-4-6-2)
    - [4.6.3. Kiểm soát phân quyền truy cập dữ liệu phân tích](#muc-4-6-3)
  - [4.7. Xây dựng dữ liệu mô phỏng phục vụ trình diễn và kiểm thử](#muc-4-7)
    - [4.7.1. Mục đích và phương pháp phân tích dữ liệu khám phá (EDA)](#muc-4-7-1)
    - [4.7.2. Các tập dữ liệu thực nghiệm và nguồn khảo sát đối chiếu](#muc-4-7-2)
    - [4.7.3. Phân tích chi tiết các quy luật hành vi mua hàng OLTP (R01 – R07)](#muc-4-7-3)
    - [4.7.4. Tham số kịch bản và giới hạn chuyển nguồn](#muc-4-7-4)
    - [4.7.5. Hiện thực hóa các quy luật vào bộ sinh dữ liệu](#muc-4-7-5)
    - [4.7.6. Đối soát dữ liệu sinh và ý nghĩa đối với Lakehouse](#muc-4-7-6)
  - [4.8. Đánh giá kết quả, giới hạn hệ thống và hướng phát triển](#muc-4-8)
    - [4.8.1. Đánh giá kết quả đạt được của đề tài](#muc-4-8-1)
      - [Kiểm chứng checkout đồng thời và khóa chống lặp](#kiem-chung-checkout-dong-thoi)
      - [Kiểm chứng nạp tăng dần cùng kỳ từ PostgreSQL tới Gold](#kiem-chung-incremental-cung-ky)
      - [Kiểm chứng đầu cuối từ Console đến Superset](#kich-ban-console-den-superset)
      - [Kiểm chứng PostgreSQL đến trình duyệt Superset trên preset 1m](#kiem-chung-trinh-duyet-1m)
      - [Tiêu chí nghiệm thu chất lượng và độ mới dữ liệu](#nghiem-thu-chat-luong-va-do-moi)
      - [Phục hồi sau lỗi ghi một mart Gold](#phuc-hoi-loi-gold)
      - [Phát hiện và nạp lại dữ liệu đến muộn](#du-lieu-den-muon)
      - [So sánh nạp tăng dần và dựng lại toàn bộ cho dữ liệu bán hàng](#do-hieu-nang-theo-chang)
    - [4.8.2. Các giới hạn hiện tại của hệ thống](#muc-4-8-2)
    - [4.8.3. Hướng nghiên cứu và phát triển trong tương lai](#muc-4-8-3)
- [KẾT LUẬN](#ket-luan)
- [TÀI LIỆU THAM KHẢO](#tai-lieu-tham-khao)

<a id="danh-muc-hinh"></a>

## DANH MỤC HÌNH

- [Hình 3.1. Phạm vi chức năng theo nhóm tác nhân của hệ thống D&K](#hinh-3-1)
- [Hình 3.2. Nghiệp vụ bán hàng, kho và hậu mãi được mô phỏng qua API nguồn](#hinh-3-2)
- [Hình 3.3. Các điểm can thiệp của kỹ sư dữ liệu trong vòng đời nạp và đồng bộ](#hinh-3-3)
- [Hình 3.4. Thao tác quản trị Polaris và cấp thông tin xác thực cho tiến trình dịch vụ](#hinh-3-4)
- [Hình 3.5. Truy cập báo cáo thông qua Superset và lớp truy vấn Trino](#hinh-3-5)
- [Hình 3.6. Trình tự xác nhận giao dịch ở nguồn và công bố dữ liệu sau kỳ nạp](#hinh-3-6)
- [Hình 3.7. Từ xác thực principal đến commit snapshot của một bảng Bronze](#hinh-3-7)
- [Hình 3.8. Trình tự kiểm tra quyền và đọc dữ liệu khi mở dashboard](#hinh-3-8)
- [Hình 3.9. Hai đường ghi vào PostgreSQL và luồng dữ liệu đến lớp phân tích](#hinh-3-9)
- [Hình 3.10. Console gọi các nhóm API nghiệp vụ và quản trị qua cùng ứng dụng nguồn](#hinh-3-10)
- [Hình 3.11. Phân công giữa lưu trữ đối tượng, catalog, công cụ xử lý và công cụ truy vấn](#hinh-3-11)
- [Hình 3.12. Quan hệ giữa đơn, dòng hàng và các thực thể tham chiếu của giao dịch bán](#hinh-3-12)
- [Hình 3.13. Liên kết từ dòng mua và thanh toán đến vận đơn, trả hàng, hoàn tiền và đánh giá](#hinh-3-13)
- [Hình 3.14. Khóa của số dư tồn và các tham chiếu nghiệp vụ trong sổ kho](#hinh-3-14)
- [Hình 3.15. Ranh giới giữa danh mục, giỏ tạm và dữ liệu đã chốt trên đơn](#hinh-3-15)
- [Hình 3.16. Các lớp nghiệp vụ phối hợp xử lý giao vận, đổi trả và biến động tồn](#hinh-3-16)
- [Hình 3.17. Chọn cửa sổ, đọc theo lô và ghi bản trích của từng bảng vào Staging](#hinh-3-17)
- [Hình 3.18. Đồng bộ qua hai bước: xét thay đổi cột, sau đó đối chiếu khóa giao dịch](#hinh-3-18)
- [Hình 3.19. Dữ liệu đi từ bản trích theo bảng đến dữ liệu chuẩn hóa và mô hình phân tích](#hinh-3-19)
- [Hình 3.20. Fact đơn và dòng đơn dùng các chiều chung để phân tích bán hàng](#hinh-3-20)
- [Hình 3.21. Grain của giao vận, dòng trả, snapshot tồn hằng ngày và đánh giá](#hinh-3-21)
- [Hình 3.22. Chuỗi cấp quyền Polaris theo danh tính dịch vụ; không thay thế phân quyền người dùng BI](#hinh-3-22)
- [Hình 3.23. Biểu mẫu kịch bản mua hàng, với đầu vào và cảnh báo trước khi ghi giao dịch](#hinh-3-23)
- [Hình 3.24. Tab cấp thông tin xác thực và bảng trạng thái của từng tiến trình nhận](#hinh-3-24)
- [Hình 3.25. Tư liệu giao diện doanh thu bán lẻ từ bản trước: bộ lọc bên trái, thẻ KPI và biểu đồ xu hướng ở tab tổng quan](#hinh-3-25)
- [Hình 4.1. Ảnh lịch sử của giao diện Airflow: run full daily ngày 29/11/2026 hiển thị thành công, run incremental cùng ngày hiển thị thất bại](#hinh-4-1)
- [Hình 4.2. Doanh thu bán lẻ, tab Tổng quan: các thẻ KPI, xu hướng tuần và cơ cấu trạng thái đơn trên dữ liệu mô phỏng 1m đến hết 30/06/2026](#hinh-4-2)
- [Hình 4.3. Tổng quan điều hành: bốn thẻ tháng gần nhất và phân tích theo tuần, kênh, điểm bán](#hinh-4-3)
- [Hình 4.4. Vận hành đơn hàng, tab Giao vận: số vận đơn theo kết quả từng tuần và tỷ lệ đúng hạn theo thành phố](#hinh-4-4)
- [Hình 4.5. Tồn kho và bổ sung hàng, tab Tồn hiện tại: giá trị tồn, cơ cấu theo vị trí × danh mục và danh sách vị trí cần xem xét bổ sung](#hinh-4-5)
- [Hình 4.6. Cửa hàng của tôi, tab Bán hàng & Tổng quan: tài khoản thử được giới hạn ở D&K Hồ Chí Minh 1; ảnh dừng trước vùng biểu đồ hiện tên nhân viên](#hinh-4-6)
- [Hình 4.7. Bán hàng tại cửa hàng (POS): doanh thu theo tháng và điểm bán, số đơn theo giờ và cửa hàng](#hinh-4-7)
- [Hình 4.8. Khách hàng và marketing, tab Cohort: tỷ lệ mua lặp lại và tỷ lệ hoạt động theo tháng kể từ lần mua đầu](#hinh-4-8)
- [Hình 4.9. Vận hành nền tảng dữ liệu, tab Tổng quan: số bảng theo tầng, số dòng Bronze hiệu lực và số mart Gold hiện diện trong bản sao](#hinh-4-9)
- [Hình 4.10. Kiểm chứng RLS: tài khoản quản lý A chỉ thấy D&K Hồ Chí Minh 1](#hinh-4-10)
- [Hình 4.11. Kiểm chứng RLS: tài khoản quản lý B mở cùng dashboard nhưng chỉ thấy D&K Hồ Chí Minh 2](#hinh-4-11)
- [Hình 4.12. Phân phối số lần mua H&M kênh online năm 2019 so với Log-series và Poisson](#hinh-4-12)
- [Hình 4.13. Khoảng cách giữa hai lần mua trên dữ liệu H&M 2019](#hinh-4-13)
- [Hình 4.14. Phân phối log lượng bán sản phẩm H&M 2019](#hinh-4-14)
- [Hình 4.15. Số sản phẩm phân biệt mỗi nhóm khách–ngày H&M 2019](#hinh-4-15)
- [Hình 4.16. Tỷ lệ đơn theo giờ địa phương trên dữ liệu Olist 2017](#hinh-4-16)
- [Hình 4.17. Phân phối điểm đánh giá 1–5 sao theo nhóm trễ trên dữ liệu Olist 2017](#hinh-4-17)
- [Hình 4.18. Khoảng thời gian giao theo vùng dùng để cấu hình bộ sinh](#hinh-4-18)
- [Hình 4.19. Kiểm chứng checkout đồng thời và gửi lại](#hinh-4-19)
- [Hình 4.20. Kiểm chứng hai cận của cửa sổ nạp tăng dần](#hinh-4-20)
- [Hình 4.21. Hai lượt chạy lại cùng kỳ trên Airflow](#hinh-4-21)
- [Hình 4.22. Lưới tác vụ của lượt nạp tăng dần khi chạy lại](#hinh-4-22)
- [Hình 4.23. KPI bán lẻ trên Superset trước và sau nạp trên preset 1m](#hinh-4-23)
- [Hình 4.24. Cảnh báo chất lượng Gold trong Airflow](#hinh-4-24)
- [Hình 4.25. Phục hồi tác vụ Gold trong Airflow](#hinh-4-25)
- [Hình 4.26. Khởi tạo lại sau khi phát hiện đơn đến muộn](#hinh-4-26)
- [Hình 4.27. Thời gian đến mốc bán hàng trên preset 1m](#hinh-4-27)
- [Hình 4.28. Thời gian trích và ghi PostgreSQL → Iceberg Staging qua ba lần lặp trên preset 100k](#hinh-4-28)
- [Hình 4.29. Bốn lượt chạy nghiệm thu trên preset 1m](#hinh-4-29)
- [Hình 4.30. Kết quả năm phép kiểm Gold của lượt dựng lại lịch sử](#hinh-4-30)
- [Hình 4.31. Sự kiện công bố Gold kích hoạt lượt đồng bộ](#hinh-4-31)
- [Hình 4.32. Kỳ Gold đang phục vụ dashboard Doanh thu bán lẻ](#hinh-4-32)
- [Hình 4.33. Đối soát tiền hoàn sau đồng bộ trên preset 1m](#hinh-4-33)

<a id="danh-muc-bang"></a>

## DANH MỤC BẢNG

- [Bảng 3.1. Tác nhân và phạm vi trách nhiệm](#bang-3-1)
- [Bảng 3.2. Yêu cầu chức năng và kết quả cần quan sát](#bang-3-2)
- [Bảng 3.3. Đặc tả các ca sử dụng tổng quát](#bang-3-3)
- [Bảng 3.4. Đặc tả UC-01. Đăng ký, đăng nhập](#bang-3-4)
- [Bảng 3.5. Đặc tả UC-02. Duyệt sản phẩm, quản lý giỏ hàng](#bang-3-5)
- [Bảng 3.6. Đặc tả UC-03. Đặt hàng trực tuyến](#bang-3-6)
- [Bảng 3.7. Đặc tả UC-04. Theo dõi và quản lý đơn đã đặt](#bang-3-7)
- [Bảng 3.8. Đặc tả UC-05. Đánh giá sản phẩm](#bang-3-8)
- [Bảng 3.9. Đặc tả UC-06. Yêu cầu đổi trả](#bang-3-9)
- [Bảng 3.10. Đặc tả UC-07. Bán hàng tại quầy](#bang-3-10)
- [Bảng 3.11. Đặc tả UC-08. Nhập hàng](#bang-3-11)
- [Bảng 3.12. Đặc tả UC-09. Xử lý đơn hàng và cập nhật vận đơn](#bang-3-12)
- [Bảng 3.13. Đặc tả UC-10. Duyệt đổi trả, hoàn tiền](#bang-3-13)
- [Bảng 3.14. Đặc tả UC-11. Quản lý sản phẩm](#bang-3-14)
- [Bảng 3.15. Đặc tả UC-12. Mô phỏng giao dịch nghiệp vụ](#bang-3-15)
- [Bảng 3.16. Đặc tả UC-13. Quản lý tài khoản khách hàng](#bang-3-16)
- [Bảng 3.17. Đặc tả UC-14. Quản lý mã giảm giá](#bang-3-17)
- [Bảng 3.18. Đặc tả UC-15. Điều chỉnh tồn kho cửa hàng](#bang-3-18)
- [Bảng 3.19. Đặc tả UC-16. Khởi tạo Lakehouse](#bang-3-19)
- [Bảng 3.20. Đặc tả UC-17. Vận hành nạp dữ liệu định kỳ](#bang-3-20)
- [Bảng 3.21. Đặc tả UC-18. Đồng bộ thay đổi nguồn](#bang-3-21)
- [Bảng 3.22. Đặc tả UC-19. Duyệt cột nguồn mới](#bang-3-22)
- [Bảng 3.23. Đặc tả UC-20. Xóa cứng dòng đã đánh dấu xóa](#bang-3-23)
- [Bảng 3.24. Đặc tả UC-21. Theo dõi và chạy lại tác vụ](#bang-3-24)
- [Bảng 3.25. Đặc tả UC-22. Tra cứu principal, role và quyền](#bang-3-25)
- [Bảng 3.26. Đặc tả UC-23. Quản lý principal và role](#bang-3-26)
- [Bảng 3.27. Đặc tả UC-24. Gán, gỡ quyền](#bang-3-27)
- [Bảng 3.28. Đặc tả UC-25. Cấp thông tin xác thực cho workload](#bang-3-28)
- [Bảng 3.29. Đặc tả UC-26. Xem nhật ký quản trị](#bang-3-29)
- [Bảng 3.30. Đặc tả UC-27. Xem báo cáo phân tích](#bang-3-30)
- [Bảng 3.31. Phân nhóm 28 bảng nghiệp vụ trong PostgreSQL](#bang-3-31)
- [Bảng 3.32. Mức chi tiết của 14 mart nghiệp vụ ở Gold](#bang-3-32)
- [Bảng 4.1. Các dashboard Superset và dữ liệu sử dụng](#bang-4-1)
- [Bảng 4.2. Quyền xem dashboard theo vai trò](#bang-4-2)
- [Bảng 4.3. Quy mô kỳ vọng và kết quả kiểm tra dữ liệu mô phỏng OLTP](#bang-4-3)
- [Bảng 4.4. Kết quả đối soát KPI trên dữ liệu mô phỏng preset 1m](#bang-4-4)
- [Bảng 4.5. Đối chiếu mục tiêu nghiên cứu với bằng chứng](#bang-4-5)
- [Bảng 4.6. Đối soát trước và sau lượt nạp tăng dần cùng kỳ](#bang-4-6)
- [Bảng 4.7. Đối soát trước nạp, sau nạp và sau chạy lại cùng kỳ](#bang-4-7)
- [Bảng 4.8. Đối soát đơn hàng và doanh thu đến trình duyệt Superset trên preset 1m](#bang-4-8)
- [Bảng 4.9. Tín hiệu chất lượng và độ mới để nghiệm thu một kỳ](#bang-4-9)
- [Bảng 4.10. Trạng thái dữ liệu trước, khi lỗi và sau phục hồi Gold](#bang-4-10)
- [Bảng 4.11. Đối soát đơn đến muộn trước và sau khi nạp lại nguồn](#bang-4-11)
- [Bảng 4.12. So sánh hai cách nạp đến mốc dữ liệu bán hàng](#bang-4-12)
- [Bảng 4.13. Benchmark PostgreSQL → Iceberg Staging trên preset 100k](#bang-4-13)

<a id="danh-muc-tu-viet-tat"></a>

## DANH MỤC TỪ VIẾT TẮT

| Viết tắt | Tên đầy đủ | Nghĩa hoặc cách dùng trong đồ án |
|---|---|---|
| API | Application Programming Interface | Giao diện để các ứng dụng trao đổi và yêu cầu xử lý nghiệp vụ. |
| BI | Business Intelligence | Phân tích và trình bày dữ liệu phục vụ quản trị. |
| CA | Certificate Authority | Tổ chức cấp chứng chỉ; chứng chỉ CA được dùng để xác minh chứng chỉ máy chủ. |
| CDC | Change Data Capture | Thu nhận thay đổi dữ liệu; khác với cách đọc tăng dần theo cửa sổ thời gian trong đồ án. |
| CLI | Command-Line Interface | Giao diện dòng lệnh. |
| COD | Cash on Delivery | Thanh toán khi nhận hàng. |
| CSRF | Cross-Site Request Forgery | Giả mạo yêu cầu liên trang. |
| DAG | Directed Acyclic Graph | Đồ thị có hướng không chu trình mô tả các tác vụ và phụ thuộc trong Airflow. |
| dbt | data build tool | Công cụ tổ chức, chạy và kiểm tra các mô hình biến đổi dữ liệu bằng SQL. |
| EDA | Exploratory Data Analysis | Phân tích khám phá dữ liệu. |
| ERD | Entity–Relationship Diagram | Sơ đồ thực thể và mối quan hệ. |
| ETL | Extract, Transform, Load | Trích xuất, biến đổi và nạp dữ liệu. |
| GHN | Giao Hàng Nhanh | Đơn vị vận chuyển được dùng làm nguồn đối chiếu. |
| GHTK | Giao Hàng Tiết Kiệm | Đơn vị vận chuyển có bảng thời gian giao dùng làm tham chiếu. |
| HTTP | Hypertext Transfer Protocol | Giao thức trao đổi dữ liệu trên web. |
| HTTPS | Hypertext Transfer Protocol Secure | HTTP qua kết nối được bảo vệ bằng TLS. |
| JWT | JSON Web Token | Định dạng token dùng để xác thực phiên tại API. |
| KPI | Key Performance Indicator | Chỉ số theo dõi kết quả hoặc hiệu suất nghiệp vụ. |
| OLAP | Online Analytical Processing | Xử lý truy vấn phân tích và tổng hợp dữ liệu. |
| OLTP | Online Transaction Processing | Xử lý giao dịch trực tuyến, chẳng hạn đặt hàng và cập nhật tồn. |
| ORM | Object–Relational Mapping | Ánh xạ giữa đối tượng trong ứng dụng và bảng quan hệ. |
| POS | Point of Sale | Điểm bán hoặc giao dịch bán tại quầy. |
| RBAC | Role-Based Access Control | Kiểm soát truy cập dựa trên vai trò. |
| REST | Representational State Transfer | Kiểu kiến trúc dùng để tổ chức giao diện dịch vụ theo tài nguyên. |
| RLS | Row-Level Security | Kiểm soát phạm vi dữ liệu ở cấp dòng. |
| SKU | Stock Keeping Unit | Mã đơn vị hàng hóa theo dõi tồn, thường ứng với một biến thể. |
| SLA | Service-Level Agreement | Cam kết mức dịch vụ; trong đồ án là ngưỡng ngày để đánh giá giao đúng hạn. |
| SQL | Structured Query Language | Ngôn ngữ truy vấn và thao tác dữ liệu. |
| STS | Security Token Service | Dịch vụ cấp thông tin xác thực tạm thời, dùng ở lớp lưu trữ MinIO. |
| UC | Use Case | Ca sử dụng; tiền tố của các mã đặc tả trong Chương 3. |
| URL | Uniform Resource Locator | Địa chỉ của một tài nguyên. |
| UTC | Coordinated Universal Time | Giờ phối hợp quốc tế, dùng để biểu diễn thời điểm trong hệ thống. |
| UUID | Universally Unique Identifier | Mã định danh duy nhất phổ quát. |
| VND | Vietnamese đồng | Mã tiền tệ của đồng Việt Nam. |
| WAL | Write-Ahead Log | Nhật ký ghi trước của hệ quản trị cơ sở dữ liệu. |
| YAML | YAML Ain’t Markup Language | Định dạng văn bản dùng để biểu diễn cấu hình. |

<a id="chuong-1"></a>

# **CHƯƠNG 1. TỔNG QUAN ĐỀ TÀI**

<a id="muc-1-1"></a>

## **1.1. Tính cấp thiết của đề tài**

Trong mô hình bán lẻ thời trang mô phỏng của đề tài, đơn trực tuyến và đơn tại quầy dùng chung danh mục sản phẩm nhưng lấy hàng từ hai nơi khác nhau: kho trung tâm cho đơn trực tuyến, chi nhánh cho đơn tại quầy. Khi phát sinh thanh toán, giao nhận, hủy đơn và trả hàng, cơ sở dữ liệu nguồn phải giữ đúng trạng thái của từng giao dịch. Báo cáo lại cần đọc lịch sử và tổng hợp trên nhiều đơn. Nếu xử lý hai tải công việc trên cùng nguồn mà không tách phạm vi, truy vấn thống kê có thể cạnh tranh tài nguyên với luồng ghi đơn. Ngay cả khi nguồn hoạt động bình thường, báo cáo của hai bộ phận vẫn có thể lệch nhau nếu dùng ngày nghiệp vụ hoặc định nghĩa chỉ tiêu khác nhau.

Các sai lệch có thể xảy ra ngay cả khi dữ liệu nguồn đúng: đếm trùng đơn hàng khi nối bảng đầu đơn với bảng chi tiết dòng hàng, ghi nhận doanh thu sai kỳ báo cáo đối với đơn giao vắt qua cuối tháng, hoặc cộng dồn tồn kho qua nhiều ngày như một đại lượng cộng tính. Bên cạnh đó, yêu cầu phân tách quyền truy cập dữ liệu theo từng chi nhánh đặt ra bài toán vừa đảm bảo tính mở của nền tảng phân tích, vừa kiểm soát được phạm vi dữ liệu hiển thị cho từng nhóm người dùng.

Đề tài chọn xây dựng một luồng Data Lakehouse tách khỏi ứng dụng giao dịch. Hệ thống OLTP tiếp tục xử lý đơn, thanh toán và tồn kho; dữ liệu được nạp theo lô để phục vụ các truy vấn phân tích (OLAP). Nạp theo lô là cách nhận dữ liệu, không phải định nghĩa của OLAP. Để báo cáo có thể kiểm tra, mỗi chỉ tiêu giữ quy tắc tính, mức chi tiết và ngày nghiệp vụ từ lúc thiết kế mô hình đến lúc trình bày.

<a id="muc-1-2"></a>

## **1.2. Mục tiêu nghiên cứu**

Mục tiêu tổng quát của đề tài là xây dựng một nền tảng Data Lakehouse triển khai thử nghiệm cục bộ cho bài toán phân tích bán lẻ thời trang đa kênh mô phỏng tại Việt Nam, kết nối xuyên suốt từ nguồn giao dịch nghiệp vụ đến lớp phân tích kinh doanh. Hệ thống không hướng tới mô phỏng thị trường thực tế hay đánh giá hiệu năng cụm phân tán, mà tập trung chứng minh tính đúng đắn về nghiệp vụ, tính nhất quán dữ liệu và khả năng kiểm soát chất lượng xuyên suốt đường ống dữ liệu.

Các mục tiêu cụ thể và tiêu chí có thể kiểm chứng được xác định như sau:

1. **Bảo đảm tính toàn vẹn nghiệp vụ tại lớp giao dịch:** Các thao tác tạo đơn, cập nhật thanh toán, giao nhận, hủy đơn và trả hàng trong kịch bản API phải đi qua lớp dịch vụ ứng dụng để kiểm tra xác thực, phân quyền theo chủ đơn hoặc chi nhánh và quy tắc chuyển trạng thái; cập nhật tồn kho và sổ biến động phải thực hiện trong cùng một giao dịch cơ sở dữ liệu có khóa dòng nhằm ngăn tranh chấp tồn kho. Tiêu chí kiểm chứng là khi chạy các kịch bản xung đột đồng thời hoặc gửi lại yêu cầu checkout hợp lệ với khóa chống lặp, hệ thống không bán quá lượng tồn khả dụng và không tạo đơn trùng lặp.
2. **Chuẩn hóa hệ thống chỉ số phân tích (KPI) theo đúng bản chất nghiệp vụ:** Phân biệt rõ ngày đặt đơn, ngày đủ cả điều kiện hoàn tất và thanh toán, và ngày hoàn tiền theo múi giờ Việt Nam với đơn vị tiền tệ VND; tách bạch doanh thu hàng hóa, phí vận chuyển, giảm giá phân bổ theo dòng và lãi gộp điều chỉnh giá vốn hàng trả đạt kiểm định. Tiêu chí kiểm chứng là số liệu tổng hợp tại tầng phân tích khớp với kết quả tính toán đối chứng trên dữ liệu nguồn theo cùng quy tắc định nghĩa.
3. **Thiết lập đường ống Data Lakehouse phân tầng có kiểm soát chất lượng:** Dữ liệu từ nguồn giao dịch đi qua các tầng Staging, Bronze, Silver và Gold với cơ chế nạp khởi tạo có đối soát và nạp gia tăng theo cửa sổ thời gian; các lỗi khóa giữa tầng Bronze và Silver phải chặn tiến trình để bảo vệ tầng phân tích, trong khi kiểm thử dữ liệu sau tầng Gold phát cảnh báo kịp thời.
4. **Cung cấp lớp trực quan hóa có kiểm soát truy cập:** Xây dựng các tập dữ liệu và bảng điều khiển phục vụ theo dõi vận hành và chỉ số theo đúng trục thời gian nghiệp vụ, kết hợp phân quyền truy cập bảng điều khiển (RBAC) và giới hạn dòng dữ liệu theo chi nhánh (RLS).

<a id="muc-1-3"></a>

## **1.3. Nhiệm vụ nghiên cứu**

Để đạt được các mục tiêu đề ra, đề tài thực hiện các nhiệm vụ trọng tâm sau:

- **Phân tích nghiệp vụ bán lẻ thời trang đa kênh:** Làm rõ luồng xử lý đơn hàng trực tuyến và tại quầy, cơ chế trừ kho phân tách giữa kho trung tâm và chi nhánh, vòng đời thanh toán (bao gồm COD và mô phỏng VietQR), quy trình giao nhận, hủy đơn, trả hàng có kiểm định chất lượng và hoàn tiền theo điều kiện.
- **Thiết kế và đánh giá cơ chế giao dịch OLTP:** Nghiên cứu tổ chức dịch vụ API kiểm soát xác thực bằng JWT trong cookie HttpOnly, chống giả mạo yêu cầu trên các thao tác ghi, kiểm soát quyền theo chủ đơn và chi nhánh, cũng như cơ chế khóa dòng và khóa chống lặp cho luồng checkout.
- **Nghiên cứu kiến trúc Data Lakehouse phân tầng:** Tìm hiểu vai trò của kho lưu trữ đối tượng, định dạng bảng mở quản lý snapshot và manifest, danh mục REST quản lý quyền và cấp thông tin lưu trữ tạm theo bảng, cùng công cụ truy vấn SQL phân tán tách bạch kết nối đọc và ghi.
- **Thiết kế mô hình dữ liệu chiều và quy trình nạp biến đổi theo lô:** Áp dụng kỹ thuật mô hình hóa chiều theo hạt dữ liệu (grain) rõ ràng cho các bảng sự kiện đơn hàng, dòng đơn hàng, vận đơn, dòng trả hàng, đánh giá và ảnh chụp tồn kho; thiết kế cơ chế nạp khởi tạo đối soát trước Bronze, nạp gia tăng theo cửa sổ nửa mở, đồng bộ schema và khóa, cùng cơ chế điều phối phụ thuộc bằng Asset.
- **Thiết kế lớp trực quan hóa và đối soát kiểm thử:** Xác định cách tổ chức tập dữ liệu từ tầng mart và siêu dữ liệu, xây dựng bảng điều khiển vận hành theo hiện trạng và phân tích cơ chế phân quyền theo vai trò kết hợp giới hạn dữ liệu theo chi nhánh.

<a id="muc-1-4"></a>

## **1.4. Đối tượng và phạm vi nghiên cứu**

**Đối tượng nghiên cứu** của đề tài là dữ liệu và quy trình xử lý trong hệ thống bán lẻ thời trang đa kênh mô phỏng tại Việt Nam, bao gồm: danh mục sản phẩm và biến thể theo màu sắc, kích cỡ; luồng giao dịch đơn hàng, thanh toán, vận chuyển, hủy và trả hàng; sổ biến động tồn kho; và chuỗi xử lý phân tích từ cơ sở dữ liệu quan hệ đến kho dữ liệu Lakehouse và giao diện trực quan hóa. Nguồn PostgreSQL có 28 bảng nghiệp vụ; luồng phân tích chọn 19 bảng. Thông tin xác thực không thuộc tập dữ liệu cần nạp.

**Phạm vi nghiên cứu** được giới hạn rõ ràng nhằm bảo đảm tính tập trung và trung thực khoa học:

- **Về dữ liệu:** Tập chính dùng để minh họa KPI, dashboard và phân quyền là lịch sử tổng hợp preset 1m trong 12 tháng đến hết 30/06/2026. H&M và Olist chỉ làm nguồn tham chiếu cho quy luật sinh. Các kịch bản tổng hợp nhỏ dùng để kiểm tính đúng và phục hồi; benchmark dùng các lượt nạp riêng trên dữ liệu sinh theo preset 1m hoặc 100k, không đo trên bản sao dùng để chụp dashboard. Các kết quả chỉ phục vụ kiểm chứng mô hình kỹ thuật, không đại diện cho số liệu thị trường thực tế.
- **Về ứng dụng nguồn:** Đề tài triển khai API giao dịch và Console để mô phỏng nghiệp vụ, quản trị quyền; không triển khai trang bán hàng cho khách hoặc giao diện POS độc lập. Kênh trực tuyến và kênh tại quầy là hai luồng nghiệp vụ và hai nhóm dữ liệu phân tích.
- **Về tích hợp ngoại vi:** Không kết nối cổng thanh toán thật hay đơn vị vận chuyển thật; phương thức thanh toán VietQR chỉ dừng ở mức mô phỏng trạng thái, còn đơn thanh toán khi nhận hàng (COD) chưa ghi nhận thu tiền tại thời điểm mới xác nhận đơn.
- **Về hạ tầng triển khai:** Toàn bộ kiến trúc được đóng gói và triển khai thử nghiệm cục bộ trên môi trường một nút thông qua Compose. Đề tài không thực hiện đo kiểm hiệu năng cụm đa nút và không đưa ra khẳng định về khả năng chịu tải ở môi trường sản xuất.
- **Về phân quyền:** Quyền xem dashboard và giới hạn dòng theo chi nhánh đã được thiết kế và áp dụng, nhưng báo cáo không khẳng định mọi tổ hợp vai trò đã qua nghiệm thu.

<a id="muc-1-5"></a>

## **1.5. Tổng quan các công trình liên quan**

Armbrust và cộng sự đề xuất kiến trúc Lakehouse để kết hợp lưu trữ bằng định dạng tệp mở với khả năng quản lý và truy vấn thường dùng trong kho dữ liệu.[1] Đề tài vận dụng cách tách lưu trữ khỏi công cụ tính toán và dùng lớp quản lý bảng trên kho đối tượng; không tái lập phép đo hiệu năng của công trình.

Về phương pháp tổ chức dữ liệu phục vụ phân tích, nhóm nghiên cứu Kimball Group đã chuẩn hóa hệ thống kỹ thuật mô hình hóa chiều, trong đó nhấn mạnh việc xác định chính xác mức độ chi tiết nhỏ nhất của bảng sự kiện (grain), phân loại các đại lượng cộng tính, bán cộng tính và phi cộng tính, cũng như tổ chức bảng chiều chia sẻ dùng chung giữa nhiều quy trình nghiệp vụ.[2] Những nguyên tắc này giúp nhận diện và tránh đếm trùng khi nối nhiều cấp chi tiết và sai lệch cộng dồn tồn kho theo thời gian.

Đặc tả Apache Iceberg mô tả snapshot, manifest list và manifest làm căn cứ để công cụ đọc xác định tập tệp thuộc một trạng thái bảng. Một commit công bố thay đổi ở cấp bảng, không tạo giao dịch nguyên tử cho nhiều bảng trong đường nạp.[3]

Trong điều phối đường ống dữ liệu, tài liệu về Airflow Asset Definitions giới thiệu cách tiếp cận điều phối hướng dữ liệu thông qua khái niệm Asset [4]. Thay vì chỉ phụ thuộc cứng nhắc vào lịch thời gian cố định, các tác vụ hạ nguồn có thể kích hoạt dựa trên sự kiện cập nhật dữ liệu hoàn tất từ luồng thượng nguồn, giúp giảm độ trễ và tránh chạy phân tích trên dữ liệu chưa sẵn sàng.

Đối với tầng khai thác và bảo mật trực quan hóa, tài liệu của Apache Superset trình bày quy trình kết nối tập dữ liệu phân tích để xây dựng biểu đồ và bảng điều khiển [5], đồng thời làm rõ sự phân tách giữa cơ chế phân quyền dựa trên vai trò (RBAC) nhằm kiểm soát quyền mở tài nguyên và cơ chế bảo mật cấp dòng (RLS) nhằm lọc dữ liệu theo ngữ cảnh người dùng [6].

Kế thừa các nền tảng lý thuyết và công nghệ trên, đề tài tập trung vào việc tích hợp đồng bộ toàn bộ chuỗi từ một hệ thống OLTP có ràng buộc giao dịch chặt chẽ sang kiến trúc Lakehouse phân tầng, đồng thời làm rõ các đánh đổi kỹ thuật khi vận hành nạp gia tăng thay cho CDC thời gian thực trong điều kiện thử nghiệm cục bộ.

<a id="muc-1-6"></a>

## **1.6. Kết quả dự kiến đạt được**

Sau khi hoàn thành nghiên cứu và thử nghiệm mô hình, đề tài kỳ vọng đạt được các kết quả cụ thể như sau (phân biệt rõ giữa mục tiêu kỳ vọng của thiết kế và phạm vi kết quả kiểm chứng thực tế trên môi trường thử nghiệm):

- **Về mặt lý thuyết và phương pháp:** Xây dựng được đặc tả nghiệp vụ và dữ liệu cho bài toán bán lẻ thời trang đa kênh, bao gồm ma trận quy tắc trạng thái đơn hàng, công thức chuẩn hóa các chỉ số KPI tài chính – vận hành và kiến trúc chuyển đổi dữ liệu từ mô hình quan hệ chuẩn hóa sang mô hình chiều Kimball trên nền tảng Lakehouse.
- **Về hệ thống nguồn:** Hoàn thiện API giao dịch FastAPI và màn hình Mô phỏng API trên Platform Console. Kiểm tra đầu ra bằng mã đơn, trạng thái và biến động tồn; phép thử đồng thời và gửi lại checkout là tiêu chí nghiệm thu riêng.
- **Về mặt đường ống dữ liệu và phân tích:** Vận hành thông suốt chuỗi nạp khởi tạo và nạp gia tăng theo lô từ cơ sở dữ liệu nguồn qua các tầng Staging, Bronze, Silver, Gold trên kho đối tượng và danh mục quản lý bảng, phục vụ truy vấn SQL và hiển thị các chỉ số cốt lõi trên bảng điều khiển trực quan với cơ chế chặn lỗi khóa và cảnh báo chất lượng dữ liệu. Về BI, báo cáo cần cho phép đối soát KPI theo một kỳ đã xác định và kiểm tra riêng vai trò mở dashboard với phạm vi dữ liệu được xem.

<a id="chuong-2"></a>

# **CHƯƠNG 2. CƠ SỞ LÝ THUYẾT VÀ CÔNG NGHỆ ÁP DỤNG**

<a id="muc-2-1"></a>

## **2.1. Tổng quan về thương mại điện tử và bán hàng đa kênh**

<a id="muc-2-1-1"></a>

### **2.1.1. Mô hình thương mại điện tử và bán hàng đa kênh**

Trong phạm vi đề tài, bán lẻ đa kênh nghĩa là mô hình hóa giao dịch trực tuyến và giao dịch tại quầy (POS), rồi phân tích chúng trên cùng nền dữ liệu. Hai kênh dùng chung định danh sản phẩm và biến thể, nhưng có quy trình thực hiện và hoàn tất đơn riêng. Đề tài không tích hợp sàn hoặc nhận diện hành trình của một khách xuyên kênh.

Trong bài toán bán lẻ thời trang, đặc trưng nổi bật là cấu trúc biến thể sản phẩm (SKU) theo hai chiều thuộc tính phổ biến là màu sắc và kích cỡ. Một mẫu áo hoặc quần có thể phát sinh hàng chục biến thể khác nhau, mỗi biến thể lại có mức tồn kho và tốc độ luân chuyển riêng biệt. Việc dùng chung danh mục biến thể giữa kênh trực tuyến và kênh bán tại quầy (POS) giúp doanh nghiệp quản lý giá niêm yết thống nhất và theo dõi sức mua tổng thể của từng mẫu mã. Tuy nhiên, về mặt vật lý kho vận, hai kênh lại đòi hỏi quy tắc phân bổ nguồn hàng khác nhau: đơn đặt trực tuyến thường được điều phối xuất từ kho trung tâm để tách tồn phục vụ giao hàng khỏi số dư tại quầy, trong khi giao dịch tại quầy phải trừ tồn trực tiếp tại chi nhánh phát sinh hóa đơn để phản ánh đúng lượng hàng thực tế trên kệ.

Sự khác biệt này tạo ra yêu cầu chặt chẽ đối với kiến trúc hệ thống: cơ sở dữ liệu phải phân tách rõ khái niệm vị trí lưu trữ (kho trung tâm và từng chi nhánh) gắn với từng biến thể sản phẩm, đồng thời gắn mỗi đơn hàng với kênh phát sinh và vị trí xuất hàng tương ứng ngay từ thời điểm khởi tạo giao dịch.

<a id="muc-2-1-2"></a>

### **2.1.2. Quy trình quản lý bán hàng, đơn hàng và tồn kho**

Đơn online có vòng đời từ đặt hàng đến giao nhận và hoàn tất, hoặc chuyển sang nhánh hủy hay trả hàng. Không phải mọi trạng thái đều làm phát sinh tiền hoặc biến động kho. Chẳng hạn, xác nhận COD chưa phải thu tiền, và yêu cầu trả hàng chưa phải một khoản hoàn.

Khi kiểm và trừ tồn, hệ thống cần phân biệt giữa lượng hàng vật lý đang có trong kho và lượng hàng khả dụng có thể bán. Khi nhiều khách hàng cùng đặt mua một biến thể có số lượng giới hạn, nếu ứng dụng chỉ đọc số lượng tồn rồi mới tính toán cập nhật mà không có cơ chế khóa phù hợp, hiện tượng tranh chấp đồng thời có thể dẫn đến bán quá tồn. Tương tự, tại khâu thanh toán, các phương thức khác nhau mang lại trạng thái dòng tiền khác nhau: thanh toán khi nhận hàng (COD) tại thời điểm xác nhận đơn mới chỉ ghi nhận cam kết mua hàng chứ chưa phát sinh dòng tiền thu vào; VietQR trong đồ án ghi nhận thanh toán mô phỏng nội bộ, không chờ xác nhận từ ngân hàng.

Khi đơn được hủy ở trạng thái cho phép, hệ thống hoàn lượng tồn đã trừ. Đơn COD chưa thu không phát sinh hoàn tiền; đơn đã thu được xử lý hoàn theo điều kiện. Với trả hàng, hệ thống tách các bước yêu cầu, nhận hàng, kiểm định và quyết định hoàn. Chỉ số lượng đạt kiểm định mới được hoàn vào tồn và làm căn cứ tính phần tiền hoàn trong luồng đã triển khai. Sổ biến động giúp kiểm tra phần thay đổi tồn tại đúng vị trí.

<a id="muc-2-1-3"></a>

### **2.1.3. Vai trò của phân tích dữ liệu trong hoạt động kinh doanh**

Nếu hệ thống giao dịch trả lời câu hỏi "đơn hàng này đang ở trạng thái nào và kho còn bao nhiêu sản phẩm", thì hệ thống phân tích dữ liệu trả lời câu hỏi "kênh nào đang tăng trưởng bền vững, tỷ lệ hoàn trả tập trung ở biến thể nào và lợi nhuận gộp thực tế sau hoàn trả là bao nhiêu". Trong môi trường bán lẻ thời trang có tính mùa vụ cao và tỷ lệ đổi trả lớn, quyết định nhập hàng hoặc điều chuyển tồn kho giữa kho trung tâm và các chi nhánh nếu chỉ dựa vào cảm tính hoặc số liệu tổng hợp thô rất dễ gây ứ đọng vốn hoặc thiếu hụt hàng bán chạy.

Phân tích dữ liệu đóng vai trò kết nối các mảng nghiệp vụ rời rạc thành bức tranh nhất quán. Chẳng hạn, kết hợp dữ liệu bán hàng theo dòng sản phẩm với dữ liệu giao nhận giúp phát hiện những khu vực có tỷ lệ giao hàng trễ cao dẫn đến tỷ lệ hủy đơn hoặc trả hàng tăng vọt. Tuy nhiên, để phân tích đạt độ tin cậy, dữ liệu phục vụ báo cáo cần được tách khỏi cơ sở dữ liệu vận hành nhằm tránh ảnh hưởng hiệu năng giao dịch, đồng thời phải trải qua quá trình làm sạch, chuẩn hóa quy tắc thời gian và kiểm tra tính nhất quán khóa trước khi đưa tới tay người ra quyết định.

<a id="muc-2-1-4"></a>

### **2.1.4. Hệ thống chỉ số KPI trong thương mại điện tử**

Xây dựng hệ thống chỉ số hiệu suất cốt lõi (KPI) đòi hỏi sự thống nhất tuyệt đối về định nghĩa toán học, hạt dữ liệu và trục thời gian ghi nhận (theo múi giờ Việt Nam và đơn vị tiền tệ VND). Dưới đây là các chỉ số trọng tâm và những bẫy tính toán thường gặp:

- **Số đơn hiệu lực và giá trị đặt hàng:** Số đơn hiệu lực tính theo ngày đặt hàng bao gồm cả những đơn sau đó bị hủy, phản ánh lượt đặt hàng, không phải lượt bán thành công. Giá trị đặt hàng bao gồm cả phí giao hàng mà khách hàng phải trả.
- **Doanh thu hàng hóa:** Khác với giá trị đặt hàng, doanh thu hàng hóa loại trừ phí vận chuyển và trừ đi các khoản giảm giá được phân bổ về từng dòng sản phẩm. Ngày ghi nhận doanh thu hàng hóa là ngày muộn hơn giữa ngày hoàn tất đơn hàng và ngày thanh toán thành công, theo quy tắc ghi nhận của đồ án.
- **Hoàn tiền thành công và doanh thu thuần:** Chỉ những giao dịch hoàn tiền thành công gắn với đơn hàng trước đó đã từng được ghi nhận vào doanh thu mới được tính giảm trừ, và khoản này được ghi nhận theo ngày thực hiện hoàn tiền. Doanh thu thuần được xác định bằng doanh thu hàng hóa trừ đi hoàn tiền thành công trong cùng kỳ quan sát.
- **Lãi gộp:** Được tính từ doanh thu thuần trừ đi giá vốn hàng bán đã điều chỉnh cho phần hàng trả lại đạt kiểm định nhập kho. Cần nhấn mạnh rằng lãi gộp không phải là lợi nhuận ròng do chưa trừ chi phí vận hành, tiếp thị, nhân sự.
- **Tồn chốt cuối kỳ:** Được xác định theo tổ hợp ngày, vị trí kho và biến thể sản phẩm. Đây là đại lượng bán cộng tính (semi-additive): có thể cộng qua các biến thể hoặc các kho trong cùng một ngày, nhưng tuyệt đối không được cộng dồn qua nhiều ngày liên tiếp.
- **Tỷ lệ giao hàng đúng hạn:** Được tính bằng tổng số vận đơn giao đúng hạn chia cho tổng số vận đơn đã giao thành công trong kỳ, không tính bằng cách lấy trung bình cộng các tỷ lệ của từng ngày hoặc từng chi nhánh vì sẽ làm sai lệch trọng số quy mô.

Để minh họa cơ chế ghi nhận theo thời gian và phân bổ dòng hàng, xét ví dụ giả định sau: Một đơn hàng trực tuyến được đặt vào ngày 30 tháng 11 gồm hai dòng sản phẩm: Áo sơ mi (đơn giá 500.000 VND, giá vốn 300.000 VND) và Quần tây (đơn giá 500.000 VND, giá vốn 300.000 VND), tổng giá trị hàng trước giảm giá là 1.000.000 VND. Đơn được áp dụng mã giảm giá toàn đơn 100.000 VND (tỷ lệ 10%, phân bổ đều mỗi dòng 50.000 VND) và phí giao hàng 30.000 VND. Tại thời điểm ngày 30 tháng 11, khách chọn COD nên đơn mới xác nhận, chưa giao và chưa thu tiền. Sang ngày 02 tháng 12, đơn được giao thành công và thu tiền COD hoàn tất; giả sử ngày 05 tháng 12 khách trả lại Áo sơ mi, qua kiểm định hàng đạt chuẩn nhập lại kho và hệ thống hoàn tiền thành công 450.000 VND.

Khi hạch toán KPI theo giả định trên:
- Trong **tháng 11** (theo ngày đặt 30/11): hệ thống ghi nhận 1 đơn hiệu lực với giá trị đặt hàng là 930.000 VND (1.000.000 - 100.000 + 30.000). Doanh thu hàng hóa tháng 11 bằng 0 VND vì ngày muộn hơn giữa hoàn tất và thanh toán rơi vào tháng 12.
- Trong **tháng 12**: vào ngày 02/12, doanh thu hàng hóa ghi nhận 900.000 VND (đã loại phí ship 30.000 VND và trừ giảm giá phân bổ 100.000 VND). Vào ngày 05/12, hoàn tiền thành công ghi nhận 450.000 VND. Như vậy doanh thu thuần tháng 12 của đơn này là 450.000 VND. Do Áo sơ mi trả lại đạt kiểm định, giá vốn được hoàn lại 300.000 VND, nên giá vốn thực chịu chỉ còn 300.000 VND của Quần tây, cho lãi gộp là 150.000 VND.

Một sai sót phổ biến khác là lỗi đếm trùng khi nối bảng (fan-trap). Nếu bảng đầu đơn có 1 dòng chứa mã đơn và phí giao hàng 30.000 VND được nối trực tiếp (JOIN) với bảng chi tiết gồm 2 dòng sản phẩm như ví dụ trên rồi thực hiện đếm số dòng hoặc tính tổng phí giao hàng, kết quả sẽ bị nhân đôi thành 2 đơn hàng và 60.000 VND phí giao hàng. Do đó, mọi phép tổng hợp bắt buộc phải tách riêng theo đúng cấp hạt dữ liệu của từng bảng sự kiện.

<a id="muc-2-2"></a>

## **2.2. Kiến trúc và công nghệ của lớp giao dịch nguồn**

<a id="muc-2-2-1"></a>

### **2.2.1. Dịch vụ giao dịch và giao diện REST API**

Lớp giao dịch nguồn sử dụng FastAPI để cung cấp các API cho nghiệp vụ giỏ hàng, đặt hàng trực tuyến, bán tại quầy (POS) và cập nhật trạng thái đơn; hệ thống không triển khai giao diện mua hàng cho khách hoặc màn hình POS riêng, nên các nghiệp vụ trực tuyến và POS đều được mô phỏng qua API. Streamlit Console đảm nhận việc chạy kịch bản mô phỏng bằng cách gọi HTTP API tới FastAPI (không ghi SQL trực tiếp) và dùng để quản trị quyền. Hai thành phần này chạy chung container nhưng tách biệt vai trò: Streamlit Console gửi yêu cầu HTTP để điều phối kịch bản hoặc thao tác quản trị quyền, còn FastAPI tiếp nhận, xác thực, kiểm tra quyền, áp dụng quy tắc nghiệp vụ và trả kết quả. Bên cạnh đó, bộ sinh lịch sử hoạt động như một luồng độc lập, ghi trực tiếp dữ liệu lịch sử tổng hợp vào PostgreSQL.

Giá bán và số lượng tồn kho hiển thị khi xem hoặc tra cứu chỉ là ảnh chụp dữ liệu tại thời điểm đọc. Khi thực hiện checkout, dịch vụ tính lại tiền theo giá hiện tại, đồng thời khóa dòng tồn kho trung tâm để kiểm tra đủ số lượng trước khi trừ tồn và ghi sổ. Việc tạo đơn, ghi bản ghi thanh toán, lưu lịch sử trạng thái và ghi nhận biến động tồn nằm trong cùng một giao dịch PostgreSQL, nên các lỗi phát sinh trong quá trình ghi trước khi commit (ví dụ thiếu tồn kho) sẽ làm PostgreSQL hoàn tác toàn bộ giao dịch; riêng lỗi kết nối có thể khiến kết quả commit không xác định. Ngược lại, các API được gọi riêng lẻ trong chuỗi kịch bản không dùng chung một giao dịch như vậy.

API checkout yêu cầu `Idempotency-Key` hợp lệ sau khi đã loại bỏ khoảng trắng hai đầu; bên gọi dùng lại cùng một khóa khi gửi lại cùng lần checkout và dùng khóa mới cho lần checkout mới. Sau khi qua các bước kiểm tra xác thực, phân quyền và điều kiện áp dụng, nếu khóa đã gắn với đơn của cùng khách hàng, hệ thống đọc từ bản ghi đơn và thanh toán hiện tại thay vì tạo thêm đơn mới, còn khóa thuộc khách hàng khác sẽ trả về xung đột HTTP 409. Cơ chế này không so sánh payload giữa bản gửi lại với bản ban đầu, không bảo đảm phản hồi giống hệt lần đầu và không áp dụng chung cho mọi API. Ngoài ra, Console runner không tự retry thao tác ghi khi gặp lỗi kết nối, mà giữ lại thông tin lượt chạy để đối soát khi chưa rõ dữ liệu đã được ghi hay chưa.

<a id="muc-2-2-2"></a>

### **2.2.2. Cơ sở dữ liệu giao dịch OLTP**

PostgreSQL là nguồn OLTP, dùng giao dịch và các ràng buộc toàn vẹn tham chiếu để giữ quan hệ giữa đơn, dòng hàng, thanh toán và tồn. Tạo đơn cần công bố đủ các thay đổi liên quan hoặc hoàn tác khi có lỗi; nó khác với truy vấn báo cáo đọc nhiều dòng lịch sử mà không ghi dữ liệu nguồn. Đề tài dùng một tài khoản chỉ đọc riêng để trích xuất dữ liệu phân tích.

Cơ chế cốt lõi bảo vệ tính toàn vẹn là gom nhóm các thao tác liên quan chặt chẽ vào trong cùng một giao dịch cơ sở dữ liệu kết hợp khóa mức dòng (row-level locking). Ví dụ, khi xác nhận trừ tồn kho cho một đơn hàng, hệ thống khóa dòng tương ứng của cặp biến thể và vị trí kho, kiểm tra số lượng khả dụng, cập nhật giảm tồn kho và đồng thời ghi thêm một bản ghi vào bảng sổ biến động kho trong cùng giao dịch đó. Nếu quá trình ghi sổ biến động gặp sự cố, toàn bộ thao tác trừ tồn kho sẽ được hoàn tác (rollback), không để thao tác này làm thay đổi số dư mà thiếu dòng sổ kho. Việc dùng khóa mức dòng giúp ngăn chặn hiệu quả tình trạng tranh chấp ghi (race condition) khi hai đơn hàng đồng thời mua cùng một biến thể cuối cùng trong kho, dù có thể tạo ra thời gian chờ khóa khi lưu lượng truy cập tập trung vào cùng một mã hàng phổ biến.

<a id="muc-2-2-3"></a>

### **2.2.3. Xác thực, phân quyền và bảo mật hệ thống**

Bảo mật ở lớp ứng dụng giao dịch được thiết kế theo mô hình phòng thủ nhiều lớp nhằm ngăn chặn truy cập trái phép và giả mạo thao tác ghi:

- **Xác thực bằng JWT trong cookie HttpOnly:** Máy chủ dùng JWT để nhận diện phiên; thuộc tính HttpOnly ngăn JavaScript đọc trực tiếp cookie, nhưng không thay cho kiểm soát quyền hoặc bảo vệ yêu cầu ghi.
- **Bảo vệ chống giả mạo yêu cầu liên trang (CSRF):** Cookie có thể đi kèm yêu cầu do trình duyệt gửi. Trên các tuyến ghi được bảo vệ, máy chủ đối chiếu token CSRF của phiên với token được gửi trong yêu cầu để chặn yêu cầu không có token phù hợp.
- **Phân quyền theo tài nguyên:** Đăng nhập không cấp quyền trên mọi bản ghi. Khách chỉ xem và yêu cầu hủy đơn của mình khi đủ điều kiện; quyền bán POS và điều chỉnh tồn cửa hàng được kiểm tra theo vai trò và phạm vi chi nhánh của từng thao tác.

<a id="muc-2-3"></a>

## **2.3. Kiến trúc và công nghệ lưu trữ Data Lakehouse**

<a id="muc-2-3-1"></a>

### **2.3.1. Tổng quan về kiến trúc Data Lakehouse**

Lakehouse kết hợp dữ liệu lưu theo định dạng mở với lớp quản lý bảng dùng cho truy vấn phân tích. Công trình của Armbrust và cộng sự trình bày đây là một cách phục vụ nhiều tải phân tích trên cùng nền lưu trữ, thay vì duy trì thêm các bản sao chỉ để đáp ứng riêng từng công cụ.[1] Đề tài dùng hướng tiếp cận đó cho truy vấn BI, không đánh giá chi phí hay hiệu năng so với kho dữ liệu truyền thống.

PostgreSQL vẫn là nguồn ghi giao dịch. Lakehouse chỉ nhận các bảng và cột được chọn, rồi công bố bảng phân tích theo lô để Trino và Superset truy vấn. Vì vậy, một đơn có thể đã tồn tại ở ứng dụng nhưng chưa xuất hiện trong báo cáo; Lakehouse phản ánh dữ liệu đã xử lý, không phản ánh tức thời mọi thao tác ở nguồn.

<a id="muc-2-3-2"></a>

### **2.3.2. Mô hình kiến trúc dữ liệu phân tầng Medallion**

Để kiểm soát chất lượng dữ liệu khi đi qua nhiều bước xử lý, kiến trúc Lakehouse trong đề tài được tổ chức theo mô hình phân tầng Medallion kết hợp tầng đệm trung gian: PostgreSQL → Staging → Bronze → Silver → Gold → Superset (truy vấn qua Trino). Mỗi tầng đảm nhận một trách nhiệm rõ ràng và có đánh đổi thiết kế riêng:

- **Tầng Staging:** Đóng vai trò vùng hạ cánh tạm thời tiếp nhận dữ liệu trích xuất từ PostgreSQL. Dữ liệu tại tầng này bị thay thế hoàn toàn theo từng lượt chạy nhằm đơn giản hóa thao tác nạp và giảm chi phí quản lý trạng thái tại vùng đệm.
- **Tầng Bronze:** Lưu trữ dữ liệu phản ánh cấu trúc từ nguồn nhưng đã chuyển sang định dạng bảng mở phục vụ quản trị Lakehouse. Một đánh đổi quan trọng trong thiết kế của đề tài là tầng Bronze lưu giữ phiên bản hiện tại theo khóa chính và áp dụng cơ chế xóa mềm (soft-delete) đối với các giao dịch bị xóa, chứ không lưu toàn bộ lịch sử mọi lần cập nhật (full audit history). Cách tổ chức này giảm số phiên bản phải giữ trong tập dữ liệu hiện hành và đơn giản hóa đối soát theo khóa, phù hợp với bài toán phân tích hiện trạng và chuỗi thời gian nghiệp vụ chuẩn hóa, nhưng đồng nghĩa không thể tái tạo lại mọi trạng thái trung gian trong quá khứ của một bản ghi nếu bản ghi đó đã bị ghi đè nhiều lần giữa các kỳ nạp.
- **Tầng Silver:** Chuẩn hóa kiểu định danh và thời gian, giữ cùng mức chi tiết và dấu xóa để đối chiếu với Bronze. Phép kiểm chặn so tập khóa hai chiều, kể cả khóa xóa mềm; nó không so mọi giá trị của từng cột. Ngày nghiệp vụ ở Gold được xác định theo giờ Việt Nam, còn timestamp vẫn giữ UTC.
- **Tầng Gold:** Tổ chức dữ liệu theo mô hình chiều phục vụ trực tiếp cho các bài toán kinh doanh, bao gồm các bảng sự kiện (fact), bảng chiều (dimension) và các bảng tổng hợp chuyên biệt (mart) tối ưu cho từng nhóm báo cáo trên Superset.

<a id="muc-2-3-3"></a>

### **2.3.3. Lưu trữ Object Storage và định dạng bảng mở Apache Iceberg**

Tầng lưu trữ vật lý sử dụng MinIO làm kho lưu trữ đối tượng tương thích giao thức S3, nơi chứa toàn bộ các tệp dữ liệu dạng cột Parquet và hệ thống tệp siêu dữ liệu. Định dạng Parquet giúp nén dữ liệu hiệu quả theo từng cột và hỗ trợ đọc chọn lọc cột (column pruning), rất phù hợp với các truy vấn phân tích thường chỉ đọc một số trường nhất định trên tập dữ liệu lớn.

Parquet quy định cách lưu dữ liệu trong một tệp, không tự công bố một trạng thái bảng. Iceberg dùng snapshot, manifest list và manifest để mô tả tập tệp cần đọc. Tác vụ có thể ghi tệp mới trước; chỉ sau commit metadata, trạng thái mới của bảng mới được công bố. Người đọc dùng snapshot đã xác định thay vì quét toàn bộ thư mục MinIO. Tính nhất quán này áp dụng cho từng bảng, không đồng nghĩa mọi bảng trong một báo cáo được cập nhật cùng lúc.[3]

Để quản lý các bảng Iceberg và kiểm soát quyền truy cập tập trung, hệ thống sử dụng Polaris đóng vai trò REST Catalog. Thay vì để các công cụ xử lý tự do truy cập trực tiếp vào toàn bộ kho lưu trữ đối tượng bằng khóa tĩnh, Polaris quản lý danh mục bảng, kiểm tra quyền và cấp phát thông tin xác thực lưu trữ tạm thời theo phạm vi từng bảng cụ thể. Một điểm cần lưu ý về mặt kiến trúc là tính nguyên tử (atomicity) được đảm bảo ở cấp độ từng bảng Iceberg riêng lẻ, không tự động mở rộng thành một giao dịch nguyên tử cho toàn bộ nhiều bảng trong cùng một luồng chạy. Do đó, tầng điều phối phải chịu trách nhiệm xử lý thứ tự phụ thuộc và khôi phục nếu một bảng trong chuỗi bị lỗi giữa chừng.

<a id="muc-2-3-4"></a>

### **2.3.4. Mô hình dữ liệu phân tích Kimball**

Tại Gold, đề tài dùng mô hình chiều của Kimball để tổ chức dữ liệu theo câu hỏi phân tích. Fact chứa sự kiện hoặc số dư đã định nghĩa rõ mức chi tiết; dimension cung cấp thuộc tính dùng để lọc và nhóm. Hệ thống nguồn tiếp tục dùng mô hình quan hệ để thực hiện giao dịch. Hai cách tổ chức phục vụ hai mục tiêu khác nhau.[2]

Nguyên tắc nền tảng trong thiết kế Kimball là xác định rõ mức hạt dữ liệu (grain) cho từng bảng sự kiện trước khi chọn khóa chiều và thước đo [2]. Trong hệ thống bán lẻ thời trang, thay vì gộp chung mọi thông tin vào một bảng giao dịch duy nhất, tầng Gold tách riêng các bảng sự kiện theo đúng bản chất hạt của chúng:
- Bảng sự kiện cấp **đơn hàng**: mỗi dòng là một đơn hàng, chứa phí giao hàng và trạng thái tổng thể để đếm số đơn hiệu lực và giá trị đặt hàng mà không bị nhân bản bởi số lượng mặt hàng.
- Bảng sự kiện cấp **dòng đơn hàng**: mỗi dòng là một biến thể sản phẩm trong đơn, chứa số lượng bán, đơn giá, giảm giá phân bổ và giá vốn để tính doanh thu hàng hóa và lãi gộp.
- Bảng sự kiện cấp **vận đơn**: mỗi dòng là một vận đơn, không phải một lần thử giao; dùng để phân tích kết quả giao và tỷ lệ đúng hạn.
- Bảng sự kiện cấp **dòng trả hàng** và **đánh giá**: phản ánh chi tiết từng sản phẩm bị hoàn trả (kèm trạng thái kiểm định) và phản hồi của khách hàng.
- Bảng sự kiện **ảnh chụp tồn kho (snapshot tồn)**: mỗi dòng ghi nhận lượng tồn chốt theo tổ hợp ngày, vị trí kho và biến thể sản phẩm, tuân thủ chặt chẽ tính chất bán cộng tính của chỉ số tồn kho.

Các bảng chiều dùng chung (conformed dimensions) như chiều thời gian, chiều sản phẩm biến thể, chiều chi nhánh/kho hàng và chiều khách hàng được chia sẻ giữa các bảng sự kiện có cùng trục phân tích. Từ các bảng nền tảng này, hệ thống xây dựng thêm các bảng mart tổng hợp theo nhu cầu đặc thù của từng bảng điều khiển để biểu đồ không phải nối lại mọi bảng giao dịch trên mỗi lần truy vấn.

<a id="muc-2-4"></a>

## **2.4. Công nghệ thu thập và xử lý dữ liệu lớn**

<a id="muc-2-4-1"></a>

### **2.4.1. Thu thập và xử lý dữ liệu theo lô với PyIceberg và dbt**

Quá trình đưa dữ liệu từ nguồn vào Lakehouse được thực hiện theo mô hình xử lý theo lô (batch processing) gồm hai giai đoạn tách biệt: nạp dữ liệu thô bằng PyIceberg và biến đổi dữ liệu bằng dbt.

Ở pha nạp dữ liệu, tác vụ trích xuất đọc PostgreSQL bằng tài khoản chỉ đọc; PyIceberg ghi dữ liệu trích vào Staging rồi cập nhật Bronze qua catalog Polaris. Lần khởi tạo lấy một mốc chung, đối soát số dòng, tổng tiền và sổ kho trước khi ghi Bronze. Sau đó, dữ liệu danh mục được chụp lại toàn bộ; các bảng giao dịch được đọc theo thời điểm tạo hoặc cập nhật trong cửa sổ nửa mở `[đầu, cuối)` và cập nhật theo khóa. Nhờ loại mốc cuối, bản ghi nằm đúng ranh giới được xét ở kỳ kế tiếp, không phải cả hai kỳ.

Ở pha biến đổi dữ liệu từ Bronze sang Silver và Gold, dbt (data build tool) được sử dụng để tổ chức toàn bộ logic chuyển đổi dưới dạng các mô hình SQL có quản lý phụ thuộc. Các mô hình dbt không tự lưu trữ hay tính toán trên máy chủ dbt mà biên dịch thành câu lệnh SQL phù hợp với Trino thực thi trực tiếp trên động cơ truy vấn Trino. Cách tiếp cận này giúp tách định nghĩa phép biến đổi khỏi thao tác ghi tệp, hỗ trợ kiểm thử tự động và tái tạo lại bảng phân tích một cách nhất quán.

<a id="muc-2-4-2"></a>

### **2.4.2. Đồng bộ thay đổi nguồn**

Một điểm cần phân tích kỹ về mặt đánh đổi kiến trúc là cơ chế nạp gia tăng theo cửa sổ thời gian `[đầu, cuối)` kết hợp cập nhật theo khóa không đồng nhất với cơ chế thu thập dữ liệu thay đổi thời gian thực (Change Data Capture – CDC) đọc từ nhật ký giao dịch của cơ sở dữ liệu.

Ưu điểm của phương pháp nạp gia tăng theo cửa sổ là kiến trúc gọn nhẹ, dễ kiểm soát điểm dừng khi triển khai cục bộ và không tạo áp lực đọc liên tục lên nhật ký ghi trước (WAL) của PostgreSQL. Tuy nhiên, nó mang theo các giới hạn kỹ thuật rõ ràng:
1. **Độ trễ dữ liệu:** Dữ liệu chỉ đến báo cáo sau khi bản ghi thuộc kỳ nạp đã được xử lý và mart đã công bố. Độ trễ phụ thuộc thời điểm phát sinh, thời điểm chạy lô và thời gian xử lý; không có cam kết cập nhật tức thì.
2. **Xử lý khóa mất hoặc xuất hiện lại:** Trích theo thời điểm cập nhật không thấy khóa đã bị xóa vật lý. Đồng bộ so khóa nguồn với Bronze để đánh dấu xóa mềm cho khóa mất và nạp lại khóa xuất hiện trở lại. Với bảng danh mục, lượt nạp đầy đủ phản ánh tập khóa hiện tại.
3. **Giới hạn với thay đổi lược đồ và giao dịch trễ:** Cơ chế đồng bộ hiện tại được thiết kế an toàn theo hướng không tự động nạp các cột mới chưa được phê duyệt để tránh phá vỡ hợp đồng dữ liệu ở tầng dưới; đồng thời, nếu một giao dịch dài mở trước mốc `cuối` nhưng thực hiện commit sau khi cửa sổ nạp đã quét qua (late commit), cửa sổ gia tăng thông thường có thể bỏ sót nếu không có khoảng gối đầu hoặc bước đối soát bổ sung.

<a id="muc-2-4-3"></a>

### **2.4.3. Điều phối luồng dữ liệu tự động với Apache Airflow**

Airflow điều phối lịch, tác vụ phụ thuộc và trạng thái lượt chạy. Tác vụ được chia theo bảng hoặc mô hình để người vận hành xác định nơi lỗi. Asset biểu diễn đầu ra logic; sự kiện cập nhật Asset có thể làm điều kiện lập lịch cho luồng sau, nhưng không vận chuyển các bản ghi.[4]

Hai luồng nạp định kỳ khởi động lúc 03:00 giờ Việt Nam. Luồng danh mục chụp lại các bảng tương ứng; luồng giao dịch đọc theo cửa sổ gia tăng. Trước khi xây Gold giao dịch, tác vụ chờ kiểm tra lượt danh mục cùng kỳ đã hoàn tất. Điểm chờ này không phải sự kiện Asset. Sau khi luồng gia tăng hoàn tất thành công, tác vụ cuối mới phát Asset để lập lịch đồng bộ lược đồ và khóa. Khi chạy bù nhiều kỳ, tạm dừng đồng bộ rồi chạy lại sau để tránh các lượt ghi chồng lấn lên Staging.

<a id="muc-2-4-4"></a>

### **2.4.4. Kiểm soát chất lượng dữ liệu và quản lý lỗi**

Chất lượng dữ liệu trong đường ống Lakehouse được kiểm soát thông qua chiến lược phân cấp mức độ nghiêm trọng của lỗi thay vì xử lý đồng nhất. Không phải mọi cảnh báo đều nên làm dừng toàn bộ hệ thống báo cáo, nhưng một số lỗi mang tính nền tảng bắt buộc phải chặn ngay lập tức để ngăn lan truyền dữ liệu sai lệch.

Cụ thể, hệ thống phân chia làm hai tuyến kiểm soát chính:
- **Kiểm tra chặn:** Lần nạp đầu đối soát với nguồn trước khi ghi Bronze. Sau khi dựng Silver, so tập khóa của từng bảng Silver với Bronze tương ứng; hai tập phải khớp theo cả hai chiều. Kiểm tra này không chứng minh rằng mọi thuộc tính đã được chuyển đổi đúng.
- **Kiểm tra cảnh báo sau Gold:** Kiểm tra ràng buộc khóa, tổng giảm giá phân bổ, đối soát đơn với Silver, doanh thu giữa các mart và tồn với sổ kho. Các sai lệch ghi cảnh báo để điều tra; chúng không tự thu hồi dữ liệu Gold đã công bố.

<a id="muc-2-5"></a>

## **2.5. Công nghệ phân tích và trực quan hóa dữ liệu**

<a id="muc-2-5-1"></a>

### **2.5.1. Công cụ truy vấn dữ liệu phân tán Apache Trino**

Apache Trino là công cụ truy vấn SQL phân tán, được lựa chọn làm lớp tính toán trung gian kết nối giữa tầng lưu trữ bảng mở Iceberg và các công cụ khai thác dữ liệu như dbt hay Superset. Điểm mạnh của Trino nằm ở khả năng đọc trực tiếp các tệp Parquet thông qua siêu dữ liệu Iceberg mà không cần di chuyển dữ liệu vào định dạng lưu trữ độc quyền, đồng thời hỗ trợ chuẩn SQL phong phú cho các phép nối và hàm cửa sổ phức tạp.

Trong kiến trúc triển khai của đề tài, Trino được cấu hình tách bạch hai luồng kết nối: kết nối có quyền ghi phục vụ riêng cho tiến trình biến đổi dữ liệu của dbt khi tạo và cập nhật các bảng Silver, Gold; và kết nối chỉ đọc phục vụ cho công cụ trực quan hóa Superset. Việc tách kết nối đọc và ghi giúp giảm thiểu rủi ro thao tác nhầm từ lớp hiển thị làm thay đổi dữ liệu tầng Gold, đồng thời tạo tiền đề tách biệt tài nguyên phục vụ nếu mở rộng hệ thống trong tương lai. Tuy nhiên, cần nhấn mạnh rằng trong phạm vi thử nghiệm cục bộ bằng Compose, Trino chỉ vận hành trên một nút đơn lẻ; do đó mọi quan sát về thời gian phản hồi truy vấn chỉ có ý nghĩa kiểm chứng tính đúng đắn về mặt logic và kết nối, không thể ngoại suy sang hiệu năng của một cụm phân tán đa nút.

<a id="muc-2-5-2"></a>

### **2.5.2. Trực quan hóa dữ liệu và xây dựng Dashboard với Apache Superset**

Apache Superset đảm nhiệm vai trò giao diện khai thác và trực quan hóa dữ liệu cuối cùng cho người dùng nghiệp vụ. Theo quy trình chuẩn từ tài liệu hướng dẫn xây dựng bảng điều khiển của Superset [5], Superset tổ chức dataset truy vấn 14 mart Gold và các nguồn vận hành qua Trino. Tám dashboard dùng các dataset này cho báo cáo nghiệp vụ và theo dõi độ mới của nền tảng, từ đó xây dựng các biểu đồ và gom nhóm thành các bảng điều khiển theo từng chủ đề quản trị.

Mỗi KPI dùng cột ngày thích hợp: số đơn theo ngày đặt, doanh thu hàng hóa theo ngày đủ điều kiện ghi nhận, hoàn tiền theo ngày hoàn và tồn theo ngày chốt. Báo cáo nghiệp vụ có thể dừng ở mốc cuối lịch sử mô phỏng: giao dịch đã có ở Gold nhưng sau mốc này không hiện. Màn hình Vận hành nền tảng đọc độ mới và sự hiện diện của bảng theo trạng thái hiện tại, không dùng mốc lịch sử nghiệp vụ.

Về mặt an toàn thông tin, Superset tách biệt rõ hai cơ chế kiểm soát truy cập theo tài liệu bảo mật chính thức [6]:
- **Phân quyền theo vai trò (RBAC):** Quy định vai trò nào được mở dashboard hoặc dùng các chức năng BI. Quyền mở dashboard không đồng nghĩa được xem mọi dòng thuộc dataset.
- **Bảo mật cấp dòng (RLS):** Giới hạn các dòng mà truy vấn được trả. Dashboard Cửa hàng của tôi dùng phạm vi cửa hàng được ánh xạ vào vai trò; người xem không tự chọn được phạm vi đó bằng bộ lọc.

Bộ lọc người dùng chỉ thu hẹp tập dữ liệu đã được cấp, không thay cho quyền ở lớp BI. Một ảnh chụp có dữ liệu đúng chi nhánh là bằng chứng hiển thị ở tài khoản được thử; để nghiệm thu quyền còn phải so hai tài khoản có phạm vi khác nhau, thử truy cập ngoài quyền và đối chiếu số liệu trả về. Đề tài không suy ra mọi tổ hợp vai trò đã qua kiểm thử.

<a id="chuong-3"></a>

# **CHƯƠNG 3. PHÂN TÍCH VÀ THIẾT KẾ HỆ THỐNG**

<a id="muc-3-1"></a>

## **3.1. Phân tích yêu cầu hệ thống**

<a id="muc-3-1-1"></a>

### **3.1.1. Bối cảnh và phát biểu bài toán**

D&K mô phỏng một nhà bán lẻ thời trang tại Việt Nam với hai kênh nhận đơn trực tuyến và bán tại quầy. Hai kênh dùng chung danh mục nhưng xuất hàng từ vị trí khác nhau: đơn online trừ tồn kho trung tâm, còn giao dịch POS trừ tồn chi nhánh. Vì mỗi sản phẩm có nhiều biến thể theo màu và kích cỡ, tồn tổng của sản phẩm không đủ để kết luận còn hàng đúng SKU tại nơi bán. Tương tự, một đơn đã đặt chưa chắc tạo ra doanh thu do đơn có thể bị hủy, giao thất bại hoặc phát sinh hoàn tiền sau khi ghi nhận.

Bài toán gồm hai phần liên kết nhưng khác mục đích: nguồn giao dịch cần ghi nhận nhất quán đơn hàng, thanh toán, trạng thái và biến động kho, trong khi nền tảng phân tích phải chuyển các dữ kiện đó thành chỉ số theo thời gian, kênh, cửa hàng và sản phẩm mà không truy vấn báo cáo trực tiếp lên nguồn. Cụ thể, ngày đặt dùng để đo nhu cầu, ngày đơn vừa hoàn tất vừa thu tiền dùng để ghi nhận doanh thu, còn ngày hoàn tiền dùng để ghi nhận khoản giảm trừ. Việc tách bạch các mốc thời gian này giúp cùng một đơn được diễn giải đúng ngữ nghĩa trong từng báo cáo.

<a id="muc-3-1-2"></a>

### **3.1.2. Tác nhân và phạm vi hệ thống**

<a id="bang-3-1"></a>

*Bảng 3.1. Tác nhân và phạm vi trách nhiệm*

| Tác nhân | Trách nhiệm và giới hạn |
|---|---|
| Khách mua online | Vai trò gọi API công khai để duyệt danh mục; sau khi xác thực có thể gọi API quản lý giỏ, đặt hàng và thao tác trên đơn của mình. |
| Nhân sự điểm bán, quản lý cửa hàng | Bán tại quầy trong phạm vi được phép; quản lý cửa hàng có thể xem, điều chỉnh tồn và xử lý đơn thuộc chi nhánh được giao theo quyền API. |
| Quản lý kho, marketing, quản trị viên nghiệp vụ | Quản lý kho phụ trách hàng hóa và nhập kho; marketing quản lý coupon và kiểm duyệt đánh giá; quản trị viên nghiệp vụ xử lý giao vận, đổi trả và tài khoản theo chức năng được cấp. |
| Kỹ sư dữ liệu và quản trị nền tảng | Kỹ sư chạy mô phỏng, theo dõi lô và đồng bộ nguồn; quản trị nền tảng dùng tài khoản bootstrap để quản trị Polaris và cấp thông tin xác thực cho tiến trình dịch vụ. |
| Người xem BI | Xem báo cáo được cấp theo vai trò; quản lý cửa hàng chỉ đọc dữ liệu chi nhánh của mình trên báo cáo dành cho cửa hàng. |

Một người có thể đảm nhận nhiều vai trò, nhưng tài khoản tại API nguồn, principal của dịch vụ và tài khoản BI (Superset) không dùng thay thế cho nhau. Nhân viên giao hàng chỉ là thực thể được gán vào vận đơn và không có kênh đăng nhập riêng. Phạm vi đồ án bao gồm API giao dịch FastAPI, Platform Console (Streamlit nội bộ) với hai màn hình Mô phỏng API và Quản trị quyền, pipeline Lakehouse theo lô từ OLTP cùng lớp BI riêng; trong đó thanh toán được ghi nhận nội bộ để mô phỏng và chưa tích hợp xác nhận từ ngân hàng, cổng thanh toán hay hãng vận chuyển.

<a id="muc-3-1-3"></a>

### **3.1.3. Yêu cầu chức năng**

<a id="bang-3-2"></a>

*Bảng 3.2. Yêu cầu chức năng và kết quả cần quan sát*

| Mã | Yêu cầu | Kết quả cần quan sát |
|---|---|---|
| F1 | Duyệt sản phẩm, kiểm tra khả dụng, quản lý giỏ và đặt hàng; hỗ trợ COD và VietQR mô phỏng. | Đơn, dòng hàng, thanh toán, lịch sử trạng thái và biến động kho liên kết đúng. |
| F2 | Bán POS, nhập hàng, điều chỉnh tồn và bổ sung hàng từ kho trung tâm cho chi nhánh. | Biến động có vị trí, SKU và tham chiếu nghiệp vụ; tồn quầy không bị ghi sang tồn trung tâm. |
| F3 | Xử lý giao thành công, giao thất bại, hủy, sử dụng coupon, đánh giá và trả hàng hoàn tiền. | Trạng thái, lượt giao, giảm giá, hoàn tiền và hoàn kho phản ánh kết quả từng nghiệp vụ. |
| F4 | Nạp ban đầu, nạp danh mục định kỳ, nạp gia tăng giao dịch và đồng bộ thay đổi nguồn. | Truy xuất được bảng và kỳ có lỗi; dòng bị xóa ở nguồn không tiếp tục góp vào mart giao dịch. |
| F5 | Quản trị quyền catalog, cấp thông tin xác thực theo dịch vụ và ghi nhật ký quản trị. | Có thể kiểm tra đối tượng, liên kết quyền, dịch vụ nhận và kết quả thay đổi. |
| F6 | Phục vụ báo cáo nghiệp vụ và theo dõi nền tảng. | Chỉ số có định nghĩa và mốc ngày rõ ràng; quyền xem và phạm vi dòng được kiểm tra riêng. |

<a id="muc-3-1-4"></a>

### **3.1.4. Yêu cầu phi chức năng**

Các giao dịch ghi nhiều bảng phải bảo đảm tính toàn vẹn, tránh tình trạng lỗi giữa chừng khi tạo đơn và trừ tồn làm phát sinh dữ liệu dở dang. Đối với những thao tác có quy định khóa chống lặp, yêu cầu gửi lại hợp lệ không được tạo thêm giao dịch mới. Khi kết quả ghi chưa xác định, client cần đọc lại trạng thái trước khi gửi lại thay vì mặc định lần thực hiện trước đã thất bại.

Luồng phân tích cần hỗ trợ chạy lại theo từng bảng, model và kỳ, đồng thời số liệu công bố phải gắn mốc ngày nghiệp vụ theo giờ Việt Nam và tách biệt với thời điểm nạp. Hệ thống thiết kế theo lịch chạy hằng ngày nên không cam kết hiển thị giao dịch tức thì. Mỗi dịch vụ chỉ được phép thực hiện các thao tác đúng phạm vi trách nhiệm; thông tin xác thực không được ghi vào nhật ký và dữ liệu cá nhân không phục vụ phân tích được loại khỏi bản trích. Kiến trúc hiện hướng tới triển khai cục bộ bằng Docker Compose, do đó tính sẵn sàng cao và khả năng chịu tải ở quy mô sản xuất chưa phải tiêu chí đã được chứng minh.

<a id="muc-3-2"></a>

## **3.2. Phân tích chức năng và quy trình nghiệp vụ**

<a id="muc-3-2-1"></a>

### **3.2.1. Sơ đồ use case tổng quát**

Sơ đồ phân tách ba nhóm tác nhân: người tạo giao dịch, người vận hành dữ liệu và người dùng báo cáo. Các vai trò khách hàng, nhân sự cửa hàng và quản trị nghiệp vụ là vai trò tại API giao dịch FastAPI, không hàm ý có website khách hàng hay UI vận hành POS/quản trị cửa hàng riêng. Platform Console thực thi tám kịch bản thông qua HTTP API để backend ghi PostgreSQL, không ghi tắt vào cơ sở dữ liệu; người xem BI (Superset) đi qua luồng đọc riêng nên không làm thay đổi đơn hàng hay tồn kho.

<a id="hinh-3-1"></a>

![Use case tổng quát](../assets/report/uc-overview.svg)

*Hình 3.1. Phạm vi chức năng theo nhóm tác nhân của hệ thống D&K.*

#### Đặc tả tổng quát theo mục tiêu

Hình 3.1 nhóm các ca sử dụng theo kết quả mà từng tác nhân cần đạt được. Bảng dưới đây đặc tả các ca sử dụng ở mức toàn hệ thống, còn luồng xử lý và ngoại lệ chi tiết được trình bày ngay dưới sơ đồ của từng phân hệ tương ứng ở các mục sau.

<a id="bang-3-3"></a>

*Bảng 3.3. Đặc tả các ca sử dụng tổng quát*

| Ca sử dụng tổng quát | Tác nhân và tiền điều kiện | Luồng chính và kết quả | Ngoại lệ hoặc giới hạn | Ca chi tiết |
|---|---|---|---|---|
| Mua hàng trực tuyến | Khách có biến thể cần mua; phải xác thực trước khi dùng API giỏ hàng và đặt hàng. | Gọi API duyệt hàng → cập nhật giỏ → xác nhận đặt; nhận mã đơn và có thể theo dõi đơn. | Hết tồn, sai giá hoặc coupon không hợp lệ thì kiểm tra lại báo giá; không ghi đơn dở dang. | UC-01–UC-04 |
| Bán hàng tại quầy | Quản lý cửa hàng hoặc nhân sự có quyền tại điểm bán gọi API POS. | Gửi thông tin mặt hàng, kiểm tồn tại quầy và ghi thanh toán qua API; đơn POS hoàn tất tại chi nhánh. | Sai chi nhánh hoặc thiếu tồn thì API từ chối ghi. | UC-07 |
| Quản lý tồn kho | Quản lý kho, quản lý cửa hàng hoặc quản trị viên, theo quyền của từng thao tác. | Nhập, điều chỉnh hoặc bổ sung hàng; số dư và sổ biến động thay đổi ở đúng vị trí. | Không điều chỉnh ngoài phạm vi, không chuyển quá số tồn ở kho nguồn. | UC-08, UC-15 |
| Xử lý đơn hàng và đổi trả | Quản trị viên nghiệp vụ; đơn hay yêu cầu trả ở trạng thái phù hợp. | Xử lý vận đơn hoặc tiếp nhận, kiểm định hàng trả; ghi trạng thái và khoản hoàn nếu đủ điều kiện. | Không bỏ qua bước nghiệp vụ; không hoàn theo lượng không đạt kiểm định. | UC-06, UC-09, UC-10 |
| Quản lý tài khoản khách hàng | Quản trị viên nghiệp vụ; tài khoản đích tồn tại. | Tra cứu, cập nhật trạng thái hoặc khôi phục quyền COD; đọc lại kết quả ở nguồn. | Thiếu quyền hoặc thao tác không hợp lệ thì không thay đổi tài khoản. | UC-13 |
| Mô phỏng giao dịch nghiệp vụ | Kỹ sư dữ liệu đã chuẩn bị dữ liệu và tài khoản thử. | Chạy kịch bản qua API; đọc kết quả và trạng thái nguồn theo từng bước. | Lỗi giữa chừng không tự hoàn tác các bước đã ghi. | UC-12 |
| Nạp và xử lý dữ liệu | Kỹ sư dữ liệu; kết nối nguồn và quyền Lakehouse sẵn sàng. | Khởi tạo, nạp định kỳ, đồng bộ; kiểm tra bảng hoặc kỳ trước khi xác nhận kết quả. | Xử lý sai lệch từ bước gặp lỗi; xóa cứng là thao tác riêng, không tự chạy theo lịch nạp. | UC-16–UC-21 |
| Quản lý quyền truy cập dữ liệu | Quản trị nền tảng có phiên bootstrap. | Tra cứu và thay đổi quyền hoặc cấp thông tin xác thực; đọc lại trạng thái và nhật ký. | Gán quyền ở catalog và cấp thông tin xác thực cho workload là hai việc riêng. | UC-22–UC-26 |
| Xem báo cáo phân tích | Người xem có tài khoản BI và vai trò phù hợp. | Mở dashboard, chọn phạm vi báo cáo và đọc chỉ tiêu trên dữ liệu đã công bố. | Bộ lọc không mở rộng quyền; truy vấn lỗi không phải giá trị 0. | UC-27 |

<a id="muc-3-2-2"></a>

### **3.2.2. Phân hệ nguồn giao dịch**

Bộ chạy Console tra cứu danh mục, tự chọn một biến thể đủ tồn từ phản hồi API, rồi gửi yêu cầu cập nhật giỏ hàng và lấy báo giá. Khi nhận yêu cầu đặt hàng, FastAPI kiểm tra lại giỏ hàng, tồn kho, khả năng bán, điều kiện coupon và phương thức thanh toán. Luồng COD tạo đơn đã xác nhận nhưng chưa thu tiền; hệ thống ghi thu COD khi hoàn tất đơn đã giao. VietQR mô phỏng ghi nhận thành công ngay trong hệ thống. Nếu thiếu tồn hoặc coupon không hợp lệ, API từ chối đặt thay vì tạo một đơn thiếu dữ kiện. Đơn POS đủ điều kiện được hoàn tất tại quầy, gắn cửa hàng và nhân sự bán; khách vãng lai không bắt buộc có tài khoản thành viên.

Quản trị viên điều phối giao hàng và ghi nhận kết quả từng lần thử. Hai lần giao thất bại đầu chưa đóng đơn; lần thứ ba kết thúc luồng thất bại và hoàn tồn theo nghiệp vụ. Hủy đơn ở trạng thái cho phép sẽ trả hàng về tồn, giải phóng lượt coupon nếu có và chỉ hoàn tiền khi đã thu. Khách chỉ được yêu cầu trả hàng với đơn của mình đã giao hoặc hoàn tất, trong cửa sổ bảy ngày và không vượt số lượng còn lại có thể trả. Sau khi duyệt và nhận hàng, quản trị viên kiểm định; chỉ lượng đạt mới được hoàn kho và tính tiền hoàn. Lược đồ có loại đổi, nhưng luồng khách tự tạo hiện chỉ xử lý trả hàng hoàn tiền, chưa hỗ trợ đổi màu hoặc kích cỡ trọn vẹn.

<a id="hinh-3-2"></a>

![Use case nguồn giao dịch](../assets/report/uc-source.svg)

*Hình 3.2. Nghiệp vụ bán hàng, kho và hậu mãi được mô phỏng qua API nguồn.*

#### Đặc tả các ca sử dụng nguồn giao dịch

##### UC-01. Đăng ký, đăng nhập

<a id="bang-3-4"></a>

*Bảng 3.4. Đặc tả UC-01. Đăng ký, đăng nhập*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách hàng. Đăng ký cần email chưa được sử dụng; đăng nhập cần tài khoản đang hoạt động. |
| **Luồng chính** | 1) Khách gửi yêu cầu API kèm thông tin đăng ký hoặc đăng nhập.<br>2) Backend chuẩn hóa email, kiểm tra dữ liệu rồi tạo tài khoản khách mới hoặc xác thực tài khoản hiện có.<br>3) Hệ thống thiết lập phiên xác thực qua cookie. |
| **Luồng thay thế, ngoại lệ** | Email trùng thì không tạo tài khoản mới; thông tin xác thực sai hoặc tài khoản không còn hoạt động thì không cấp phiên. |
| **Hậu điều kiện** | Khách có phiên hợp lệ để thao tác trên tài nguyên thuộc mình. |

##### UC-02. Duyệt sản phẩm, quản lý giỏ hàng

<a id="bang-3-5"></a>

*Bảng 3.5. Đặc tả UC-02. Duyệt sản phẩm, quản lý giỏ hàng*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách hàng. Có thể duyệt danh mục khi chưa đăng nhập; đọc hoặc đổi giỏ cần đăng nhập. |
| **Luồng chính** | 1) Khách gọi API tra cứu, lọc danh mục sản phẩm và lấy chi tiết.<br>2) Khách gửi yêu cầu thêm, đổi số lượng hoặc xóa biến thể trong giỏ.<br>3) Hệ thống kiểm tra biến thể và trả về giỏ hàng đã cập nhật. |
| **Luồng thay thế, ngoại lệ** | Biến thể không hợp lệ hoặc số lượng không đáp ứng điều kiện thì không cập nhật dòng giỏ. Thêm vào giỏ không giữ chỗ tồn kho. |
| **Hậu điều kiện** | Giỏ lưu các lựa chọn hiện tại, chưa phát sinh đơn hay thanh toán. |

##### UC-03. Đặt hàng trực tuyến

<a id="bang-3-6"></a>

*Bảng 3.6. Đặc tả UC-03. Đặt hàng trực tuyến*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách đã đăng nhập, có giỏ không rỗng và cung cấp thông tin giao hàng, phương thức thanh toán. |
| **Luồng chính** | 1) Khách gọi API lấy báo giá kèm mã giảm giá nếu có.<br>2) Khi gửi yêu cầu đặt hàng, backend kiểm tra lại biến thể, tồn, giá, coupon và điều kiện thanh toán.<br>3) Hệ thống ghi đơn, dòng hàng, thanh toán, lịch sử trạng thái và biến động tồn rồi trả về mã đơn. |
| **Luồng thay thế, ngoại lệ** | COD ghi thanh toán chờ; VietQR mô phỏng ghi nhận thanh toán nội bộ. Thiếu tồn, coupon hết hiệu lực hoặc yêu cầu không hợp lệ thì không tạo đơn dở dang. Gửi lại hợp lệ với cùng khóa chống lặp không tạo đơn thứ hai. |
| **Hậu điều kiện** | Đơn tra cứu được theo mã; số lượng và tiền có bản ghi đối chiếu ở nguồn. |

##### UC-04. Theo dõi và quản lý đơn đã đặt

<a id="bang-3-7"></a>

*Bảng 3.7. Đặc tả UC-04. Theo dõi và quản lý đơn đã đặt*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách đã đăng nhập và là chủ đơn. |
| **Luồng chính** | 1) Khách gọi API lấy danh sách đơn rồi truy vấn một mã đơn.<br>2) Hệ thống trả về chi tiết và trạng thái hiện tại.<br>3) Nếu cần, khách gửi yêu cầu hủy hoặc xác nhận hoàn tất qua API; hệ thống chỉ chấp nhận nếu trạng thái cho phép và ghi chuyển trạng thái. |
| **Luồng thay thế, ngoại lệ** | Không trả chi tiết đơn của người khác. Không hủy hoặc hoàn tất bằng cách bỏ qua bước nghiệp vụ. Với đơn được hủy, xử lý hoàn tồn, lượt coupon và khoản tiền đã thu theo dữ kiện của đơn. |
| **Hậu điều kiện** | Chi tiết phản ánh trạng thái đã lưu; chỉ thao tác chuyển trạng thái thành công mới thay đổi dữ liệu. |

##### UC-05. Đánh giá sản phẩm

<a id="bang-3-8"></a>

*Bảng 3.8. Đặc tả UC-05. Đánh giá sản phẩm*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách sở hữu đơn đã hoàn tất; dòng hàng chưa được đánh giá. |
| **Luồng chính** | 1) Khách gửi yêu cầu API kèm mã dòng hàng, số sao và nội dung đánh giá nếu có.<br>2) Hệ thống kiểm tra quyền sở hữu, trạng thái đơn và dòng hàng.<br>3) Hệ thống ghi đánh giá gắn với dòng hàng và sản phẩm rồi trả về kết quả. |
| **Luồng thay thế, ngoại lệ** | Đơn chưa hoàn tất, dòng không thuộc đơn hoặc đã có đánh giá thì không tạo đánh giá mới. |
| **Hậu điều kiện** | Có một đánh giá cho dòng hàng; đánh giá được công khai theo trạng thái duyệt hiện tại. |

##### UC-06. Yêu cầu đổi trả

<a id="bang-3-9"></a>

*Bảng 3.9. Đặc tả UC-06. Yêu cầu đổi trả*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách sở hữu đơn đã giao hoặc hoàn tất, còn trong thời hạn bảy ngày và còn lượng hàng đủ điều kiện trả. |
| **Luồng chính** | 1) Khách gửi yêu cầu trả hàng kèm mã dòng, số lượng và lý do.<br>2) Hệ thống đối chiếu thời hạn và lượng có thể trả.<br>3) Hệ thống ghi yêu cầu và trả về mã theo dõi. |
| **Luồng thay thế, ngoại lệ** | Quá hạn hoặc vượt lượng được trả thì từ chối. Khách chỉ hủy yêu cầu ở trạng thái còn cho phép. Chức năng khách tự gửi hiện là trả hàng hoàn tiền, chưa bao gồm một quy trình đổi màu hoặc kích cỡ. |
| **Hậu điều kiện** | Có yêu cầu chờ xử lý; chưa phát sinh hoàn tồn hoặc hoàn tiền khi mới gửi. |

##### UC-07. Bán hàng tại quầy

<a id="bang-3-10"></a>

*Bảng 3.10. Đặc tả UC-07. Bán hàng tại quầy*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản lý cửa hàng hoặc nhân sự có quyền POS tại điểm bán. Phạm vi cửa hàng được kiểm tra riêng bên cạnh quyền truy cập POS. |
| **Luồng chính** | 1) Nhân sự gọi API truy vấn cửa hàng và sản phẩm còn bán tại đó.<br>2) Gửi yêu cầu bán POS kèm biến thể, số lượng, thông tin thanh toán và khách hàng nếu có.<br>3) Hệ thống kiểm tra tồn tại cửa hàng, ghi giao dịch hoàn tất và các biến động tồn tại quầy rồi trả về kết quả. |
| **Luồng thay thế, ngoại lệ** | Có thể bán cho khách vãng lai. Sai phạm vi hoặc thiếu tồn thì không ghi giao dịch. Khi chưa rõ kết quả, kiểm tra giao dịch đã tạo trước khi gửi lại; POS không chống lặp theo khóa do khách gửi. |
| **Hậu điều kiện** | Đơn POS có điểm bán, nhân sự thực hiện và thanh toán; tồn kho trung tâm không bị trừ thay cho tồn quầy. |

##### UC-08. Nhập hàng

<a id="bang-3-11"></a>

*Bảng 3.11. Đặc tả UC-08. Nhập hàng*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản lý kho hoặc quản trị viên; có thông tin phiếu nhập hợp lệ và các biến thể cần nhập. |
| **Luồng chính** | 1) Tác nhân kê các dòng nhập.<br>2) Hệ thống kiểm tra thông tin và khóa chống lặp.<br>3) Hệ thống ghi phiếu, các dòng chi tiết, số dư kho và biến động tương ứng. |
| **Luồng thay thế, ngoại lệ** | Dữ liệu không hợp lệ thì không nhập từng phần. Gửi lại cùng yêu cầu hợp lệ không làm tăng kho lần thứ hai. |
| **Hậu điều kiện** | Tra cứu được phiếu và đối chiếu được số lượng nhập với sổ kho. Đây là chức năng API, không phải một trong tám kịch bản Console hiện có. |

##### UC-09. Xử lý đơn hàng và cập nhật vận đơn

<a id="bang-3-12"></a>

*Bảng 3.12. Đặc tả UC-09. Xử lý đơn hàng và cập nhật vận đơn*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản trị viên nghiệp vụ; đơn nguồn tồn tại và đang ở trạng thái phù hợp với thao tác. |
| **Luồng chính** | 1) Quản trị viên gọi API lấy chi tiết đơn.<br>2) Gửi yêu cầu xác nhận (nếu đơn còn chờ), xuất giao và gán thông tin giao phù hợp.<br>3) Gửi kết quả giao qua API; hệ thống cập nhật vận đơn, lần giao và lịch sử đơn. |
| **Luồng thay thế, ngoại lệ** | Với lần giao thất bại thứ nhất hoặc thứ hai, đơn còn có thể được giao tiếp; lần thứ ba kết thúc luồng thất bại và hoàn tồn. Lệnh trái trạng thái bị từ chối; việc hủy đơn tuân theo điều kiện hủy. |
| **Hậu điều kiện** | Trạng thái và lịch sử vận đơn truy xuất được. Giao thành công không đồng nghĩa COD đã được ghi thu trước bước hoàn tất đơn. |

##### UC-10. Duyệt đổi trả, hoàn tiền

<a id="bang-3-13"></a>

*Bảng 3.13. Đặc tả UC-10. Duyệt đổi trả, hoàn tiền*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản trị viên nghiệp vụ; có yêu cầu trả hàng ở trạng thái phù hợp. |
| **Luồng chính** | 1) Quản trị viên gọi API lấy danh sách yêu cầu trả hàng và gửi yêu cầu duyệt.<br>2) Gửi xác nhận đã nhận hàng qua API.<br>3) Gửi kết quả kiểm định từng dòng; hệ thống dùng lượng đạt để hoàn kho và tính phần tiền hoàn. |
| **Luồng thay thế, ngoại lệ** | Quản trị viên có thể từ chối khi duyệt; lượng không đạt không được hoàn kho hoặc tính tiền hoàn theo lượng đạt. Thao tác nhận hoặc kiểm định sai thứ tự bị từ chối. |
| **Hậu điều kiện** | Có kết quả xử lý theo từng dòng và, nếu đủ điều kiện, bản ghi hoàn kho và hoàn tiền mô phỏng. |

##### UC-11. Quản lý sản phẩm

<a id="bang-3-14"></a>

*Bảng 3.14. Đặc tả UC-11. Quản lý sản phẩm*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản lý kho hoặc quản trị viên có quyền ghi danh mục; đối tượng tham chiếu và mã sản phẩm phải hợp lệ. |
| **Luồng chính** | 1) Tác nhân chọn tạo hoặc cập nhật sản phẩm hay cập nhật biến thể.<br>2) Hệ thống kiểm tra định danh và thuộc tính.<br>3) Hệ thống lưu thay đổi để danh mục phản ánh trạng thái mới. |
| **Luồng thay thế, ngoại lệ** | Có thể yêu cầu xóa sản phẩm; hệ thống không cho xóa nếu không đáp ứng điều kiện liên kết dữ liệu. Yêu cầu thiếu quyền hoặc trùng định danh không được lưu. |
| **Hậu điều kiện** | Danh mục nguồn thay đổi; thay đổi chỉ đến BI sau lần nạp và dựng lại dữ liệu liên quan. |

##### UC-12. Mô phỏng giao dịch nghiệp vụ

<a id="bang-3-15"></a>

*Bảng 3.15. Đặc tả UC-12. Mô phỏng giao dịch nghiệp vụ*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Kỹ sư dữ liệu hoặc người chạy demo đã chuẩn bị dữ liệu thử, ứng dụng nguồn và tài khoản phù hợp với kịch bản. |
| **Luồng chính** | 1) Chọn kịch bản mua, giao, giao thất bại, hủy, đánh giá, trả hàng, coupon hoặc POS.<br>2) Điền đầu vào và chạy.<br>3) Console gọi API theo thứ tự nghiệp vụ và hiển thị kết quả từng bước để đối chiếu với trạng thái nguồn. |
| **Luồng thay thế, ngoại lệ** | Nếu lỗi giữa chừng, kiểm tra bước cuối đã ghi thành công trước khi chạy lại. Các lời gọi đã thành công không tự hoàn tác chỉ vì bước sau thất bại. |
| **Hậu điều kiện** | Có kết quả của lần chạy và dữ liệu nguồn tương ứng với những bước đã ghi; kịch bản không trực tiếp kích hoạt nạp Lakehouse. |

##### UC-13. Quản lý tài khoản khách hàng

<a id="bang-3-16"></a>

*Bảng 3.16. Đặc tả UC-13. Quản lý tài khoản khách hàng*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản trị viên nghiệp vụ có phiên hợp lệ; tài khoản đích tồn tại khi cập nhật. |
| **Luồng chính** | 1) Tra cứu tài khoản theo email.<br>2) Chọn trạng thái tài khoản cần cập nhật.<br>3) Hệ thống kiểm tra quyền, lưu và cho phép đọc lại trạng thái đã cập nhật. |
| **Luồng thay thế, ngoại lệ** | Khôi phục quyền COD là thao tác quản trị riêng. Định danh không tồn tại hoặc thay đổi không hợp lệ thì không cập nhật. |
| **Hậu điều kiện** | Trạng thái mới được lưu ở nguồn. Nếu vô hiệu hóa một tài khoản có ánh xạ BI, quyền Superset do hệ thống quản lý được thu hồi ở lần đồng bộ quyền tiếp theo. |

##### UC-14. Quản lý mã giảm giá

<a id="bang-3-17"></a>

*Bảng 3.17. Đặc tả UC-14. Quản lý mã giảm giá*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản trị viên hoặc quản lý marketing được cấp quyền; có thông tin mã và quy tắc áp dụng. |
| **Luồng chính** | 1) Tạo hoặc cập nhật mã, mức giảm, thời hạn và các điều kiện sử dụng.<br>2) Hệ thống kiểm tra quy tắc rồi lưu.<br>3) Khi khách đặt hàng, hệ thống kiểm lại khả năng áp dụng trên giỏ và thời điểm đặt. |
| **Luồng thay thế, ngoại lệ** | Có thể yêu cầu xóa theo điều kiện hệ thống. Mã hết hạn, không đủ điều kiện hoặc hết lượt không được áp dụng chỉ vì từng xuất hiện trong danh sách. |
| **Hậu điều kiện** | Quy tắc mã có hiệu lực ở nguồn; khoản giảm thực tế chỉ phát sinh khi đơn áp dụng mã được ghi. |

##### UC-15. Điều chỉnh tồn kho cửa hàng

<a id="bang-3-18"></a>

*Bảng 3.18. Đặc tả UC-15. Điều chỉnh tồn kho cửa hàng*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản lý cửa hàng được gán đúng chi nhánh hoặc quản trị viên; có vị trí và biến thể hợp lệ. |
| **Luồng chính** | 1) Đọc số dư tại chi nhánh.<br>2) Gửi lượng tồn sau điều chỉnh.<br>3) Hệ thống đối chiếu phạm vi, tính phần chênh và ghi số dư cùng biến động vào sổ kho. |
| **Luồng thay thế, ngoại lệ** | Sai chi nhánh hoặc số lượng không hợp lệ thì từ chối. Chuyển hàng từ kho trung tâm là thao tác riêng của quản trị viên và phải đủ tồn tại kho nguồn. |
| **Hậu điều kiện** | Tồn đúng vị trí được cập nhật, có thể đối chiếu với biến động đã ghi. |

<a id="muc-3-2-3"></a>

### **3.2.3. Phân hệ pipeline dữ liệu**

Kỹ sư thực hiện nạp ban đầu khi chưa có Lakehouse hoặc cần dựng lại từ nguồn. Hai luồng hằng ngày chạy lúc 03:00 theo giờ Việt Nam để chụp lại danh mục và đọc giao dịch theo cửa sổ gia tăng. Khâu Gold của luồng gia tăng chờ luồng danh mục cùng kỳ hoàn tất. Sau khi luồng gia tăng thành công, sự kiện Asset kích hoạt đồng bộ lược đồ và khóa nguồn theo cơ chế điều phối của Airflow [4]. Khi chạy bù nhiều kỳ, cần tạm dừng đồng bộ để tránh tiến trình khác thay staging lúc đang đọc, rồi đồng bộ lại sau khi bắt kịp. Xóa cứng là thao tác riêng do người vận hành chủ động chạy khi các luồng ghi liên quan đã dừng.

<a id="hinh-3-3"></a>

![Use case pipeline](../assets/report/uc-pipeline.svg)

*Hình 3.3. Các điểm can thiệp của kỹ sư dữ liệu trong vòng đời nạp và đồng bộ.*

#### Đặc tả các ca sử dụng pipeline

##### UC-16. Khởi tạo Lakehouse

<a id="bang-3-19"></a>

*Bảng 3.19. Đặc tả UC-16. Khởi tạo Lakehouse*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Kỹ sư dữ liệu; nguồn sẵn sàng, các dịch vụ có quyền đọc/ghi cần thiết và các luồng ghi trùng phạm vi đã dừng. |
| **Luồng chính** | 1) Kích hoạt nạp ban đầu; lượt chạy xác định một mốc trích xuất chung.<br>2) Trích dữ liệu theo mốc vào Staging và đối soát với nguồn.<br>3) Sau khi đối soát đạt, nạp Bronze rồi dựng Silver và Gold theo phụ thuộc. |
| **Luồng thay thế, ngoại lệ** | Nếu đối soát không đạt, khâu nạp Bronze chưa bắt đầu; sửa nguyên nhân và chạy lại từ bước trích bị ảnh hưởng. Nếu lỗi xảy ra sau khi đã bắt đầu ghi, các commit đã thành công không tự hoàn tác. |
| **Hậu điều kiện** | Khi toàn bộ lượt chạy thành công, dữ liệu giao dịch đã có ở các tầng và mart có thể được truy vấn. |

##### UC-17. Vận hành nạp dữ liệu định kỳ

<a id="bang-3-20"></a>

*Bảng 3.20. Đặc tả UC-17. Vận hành nạp dữ liệu định kỳ*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Kỹ sư dữ liệu bật lịch sau khi khởi tạo; bộ lập lịch vận hành các lượt hằng ngày. |
| **Luồng chính** | 1) Nạp lại danh mục và trích giao dịch gia tăng theo cửa sổ kỳ.<br>2) Hợp nhất phần thay đổi qua các tầng.<br>3) Tác vụ Gold giao dịch chờ luồng danh mục cùng kỳ; sau khi luồng gia tăng thành công, phát tín hiệu kích hoạt đồng bộ. |
| **Luồng thay thế, ngoại lệ** | Nếu luồng danh mục cùng kỳ chưa thành công, xử lý lượt đó trước khi tiếp tục Gold giao dịch. Khi chạy bù nhiều kỳ, tạm dừng đồng bộ rồi chạy lại sau khi bắt kịp. |
| **Hậu điều kiện** | Khi các tác vụ của kỳ đạt, mart phản ánh dữ liệu đã xử lý của kỳ; dashboard nghiệp vụ vẫn chịu mốc lọc lịch sử nếu đã đặt. |

##### UC-18. Đồng bộ thay đổi nguồn

<a id="bang-3-21"></a>

*Bảng 3.21. Đặc tả UC-18. Đồng bộ thay đổi nguồn*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Kỹ sư dữ liệu; có nguồn và bảng đích để so sánh. Lượt chạy do tín hiệu cuối luồng gia tăng hoặc do kích hoạt thủ công. |
| **Luồng chính** | 1) So lược đồ nguồn với phạm vi cột được phép.<br>2) Với bảng giao dịch, so khóa nguồn và Bronze; đánh dấu khóa đã mất, nạp lại khóa xuất hiện trở lại.<br>3) Truyền thay đổi xuống các tầng sau để mart không tính dòng đã xóa mềm. |
| **Luồng thay thế, ngoại lệ** | Cột chưa duyệt hoặc kiểu không tương thích làm bước liên quan báo lỗi. Bảng danh mục được thay theo lịch nạp đầy đủ, không dùng cùng cơ chế xóa mềm. |
| **Hậu điều kiện** | Tập khóa hoạt động phản ánh kết quả đối chiếu; dòng xóa mềm vẫn tồn tại vật lý cho đến lượt xóa cứng riêng. |

##### UC-19. Duyệt cột nguồn mới

<a id="bang-3-22"></a>

*Bảng 3.22. Đặc tả UC-19. Duyệt cột nguồn mới*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Kỹ sư dữ liệu; nguồn phát sinh cột ngoài hợp đồng trích xuất. |
| **Luồng chính** | 1) Kiểm tra kiểu, giá trị, mục đích phân tích và độ nhạy cảm.<br>2) Quyết định đưa vào phạm vi nạp hoặc loại trừ.<br>3) Nếu đưa vào, cập nhật hợp đồng và biến đổi Silver tương ứng rồi chạy lại đồng bộ để bổ sung cột và nạp lại bảng khi cần. |
| **Luồng thay thế, ngoại lệ** | Nếu loại trừ, ghi nhận quyết định và không sao chép cột vào Lakehouse. Nếu kiểu không tương thích, cần phương án chuyển đổi riêng, không tự đổi kiểu rồi tiếp tục. |
| **Hậu điều kiện** | Cột được xử lý theo quyết định đã duyệt, thay vì tự xuất hiện trong tầng phân tích. |

##### UC-20. Xóa cứng dòng đã đánh dấu xóa

<a id="bang-3-23"></a>

*Bảng 3.23. Đặc tả UC-20. Xóa cứng dòng đã đánh dấu xóa*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Kỹ sư dữ liệu; đã xác nhận phạm vi cần dọn và dừng các lượt ghi có thể chồng lấn. Thao tác kích hoạt thủ công. |
| **Luồng chính** | 1) Xác định các dòng có dấu xóa mềm.<br>2) Dọn các dòng tương ứng ở Gold, Silver rồi Bronze theo thứ tự phụ thuộc.<br>3) Kiểm tra kết quả từng tầng. |
| **Luồng thay thế, ngoại lệ** | Lỗi giữa các tầng có thể để lại trạng thái dọn một phần; kiểm tra tầng đã hoàn tất trước khi chạy lại. Xóa dòng khỏi bảng không đồng nghĩa các tệp thuộc snapshot cũ biến mất ngay. |
| **Hậu điều kiện** | Sau lượt chạy thành công, dòng thuộc phạm vi dọn không còn trong trạng thái hiện tại của các bảng đích tương ứng. PostgreSQL nguồn không bị xóa và lượt này không dựng lại mart. |

##### UC-21. Theo dõi và chạy lại tác vụ

<a id="bang-3-24"></a>

*Bảng 3.24. Đặc tả UC-21. Theo dõi và chạy lại tác vụ*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Kỹ sư dữ liệu; có lượt chạy cần theo dõi hoặc tác vụ bị lỗi, kẹt hay cho kết quả bất thường. |
| **Luồng chính** | 1) Mở lượt chạy, xác định kỳ và tác vụ đầu tiên có vấn đề.<br>2) Đọc nhật ký và đối chiếu trạng thái bảng bị ảnh hưởng.<br>3) Sửa nguyên nhân, chạy lại tác vụ và phần phụ thuộc cần thiết rồi kiểm tra kết quả. |
| **Luồng thay thế, ngoại lệ** | Lỗi chờ danh mục cần xử lý ở lượt danh mục cùng kỳ. Nếu cần nạp lại toàn bộ lịch sử do bỏ lỡ cửa sổ, chọn luồng khởi tạo thay vì giả định chạy lại một tác vụ sẽ đọc tất cả các ngày. |
| **Hậu điều kiện** | Có trạng thái mới của lượt chạy và căn cứ xác định dữ liệu nào đã được cập nhật; lượt lỗi chưa xử lý không được coi là hoàn tất. |

<a id="muc-3-2-4"></a>

### **3.2.4. Phân hệ quản trị quyền Lakehouse**

Quản trị viên bootstrap thực hiện tra cứu, tạo và quản lý principal, role, catalog, thiết lập hoặc gỡ bỏ liên kết quyền rồi cấp principal riêng cho Airflow, Trino đọc và Trino ghi. Console không cho phép xóa một principal đang được cấp cho dịch vụ. Khi phát sinh lỗi hoặc có thay đổi đồng thời, người vận hành cần tải lại trạng thái hiện hành trước khi thao tác tiếp. Lưu ý rằng việc gỡ cấp trên Console chỉ xóa thông tin xác thực đã xuất cho dịch vụ; để thu hồi quyền tại catalog, quản trị viên phải xử lý cả liên kết quyền lẫn thông tin xác thực còn hiệu lực bên trong Polaris.

<a id="hinh-3-4"></a>

![Use case quản trị quyền](../assets/report/uc-access.svg)

*Hình 3.4. Thao tác quản trị Polaris và cấp thông tin xác thực cho tiến trình dịch vụ.*

#### Đặc tả các ca sử dụng quản trị quyền

##### UC-22. Tra cứu principal, role và quyền

<a id="bang-3-25"></a>

*Bảng 3.25. Đặc tả UC-22. Tra cứu principal, role và quyền*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản trị nền tảng đăng nhập Console bằng tài khoản bootstrap được phép; Polaris có thể truy cập. |
| **Luồng chính** | 1) Mở trang quản trị quyền.<br>2) Hệ thống đọc principal, role, catalog và liên kết quyền hiện có từ Polaris.<br>3) Console trình bày dữ liệu để đối chiếu trước khi thay đổi. |
| **Luồng thay thế, ngoại lệ** | Hết phiên hoặc không kết nối được Polaris thì báo không tải được trạng thái; không diễn giải thành danh sách quyền rỗng. |
| **Hậu điều kiện** | Quản trị viên có thông tin tra cứu; không phát sinh thay đổi quyền. |

##### UC-23. Quản lý principal và role

<a id="bang-3-26"></a>

*Bảng 3.26. Đặc tả UC-23. Quản lý principal và role*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản trị nền tảng có phiên bootstrap hợp lệ và biết phạm vi đối tượng cần quản lý. |
| **Luồng chính** | 1) Chọn thao tác tạo hoặc quản lý vòng đời principal, role.<br>2) Hệ thống kiểm tra thông tin, ghi nhận yêu cầu quản trị và gọi Polaris.<br>3) Trả kết quả rồi tải lại trạng thái đối tượng. |
| **Luồng thay thế, ngoại lệ** | Tên trùng, đối tượng không tồn tại hoặc phụ thuộc không cho phép thì báo lỗi. Không xóa principal khi còn được cấp cho dịch vụ. |
| **Hậu điều kiện** | Đối tượng được cập nhật khi Polaris xác nhận; có thông tin đối chiếu trong nhật ký quản trị. |

##### UC-24. Gán, gỡ quyền

<a id="bang-3-27"></a>

*Bảng 3.27. Đặc tả UC-24. Gán, gỡ quyền*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản trị nền tảng; các principal, role hoặc đối tượng catalog liên quan đã tồn tại. |
| **Luồng chính** | 1) Chọn các đầu của liên kết và phạm vi quyền.<br>2) Gửi thao tác gán hoặc gỡ.<br>3) Hệ thống chuyển yêu cầu sang Polaris, ghi kết quả và tải lại liên kết để kiểm tra. |
| **Luồng thay thế, ngoại lệ** | Đối tượng đã đổi hoặc yêu cầu không hợp lệ thì không suy ra quyền mới từ trạng thái cũ; tải lại trước khi thử tiếp. |
| **Hậu điều kiện** | Quan hệ quyền thay đổi theo kết quả Polaris. Gán quyền không tự cấp thông tin xác thực cho workload. |

##### UC-25. Cấp thông tin xác thực cho workload

<a id="bang-3-28"></a>

*Bảng 3.28. Đặc tả UC-25. Cấp thông tin xác thực cho workload*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản trị nền tảng; có principal phù hợp và đối tượng nhận đã được định danh là Airflow, Trino đọc hoặc Trino ghi. |
| **Luồng chính** | 1) Chọn principal và workload nhận.<br>2) Console chuyển yêu cầu cấp cho thành phần xuất thông tin xác thực.<br>3) Thành phần này ghi thông tin xác thực vào vùng dành riêng cho workload và trả trạng thái để kiểm tra. |
| **Luồng thay thế, ngoại lệ** | Nếu xuất thất bại, kiểm tra lại trạng thái thay vì coi việc cấp đã xong. Gỡ bản cấp cho workload không mặc nhiên thu hồi quyền hoặc thông tin xác thực còn hiệu lực ở Polaris. |
| **Hậu điều kiện** | Workload có thể sử dụng thông tin xác thực đã cấp với đúng quyền của principal; thao tác được ghi nhật ký mà không ghi giá trị bí mật. |

##### UC-26. Xem nhật ký quản trị

<a id="bang-3-29"></a>

*Bảng 3.29. Đặc tả UC-26. Xem nhật ký quản trị*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản trị nền tảng có phiên bootstrap hợp lệ. |
| **Luồng chính** | 1) Mở nhật ký.<br>2) Hệ thống trả các sự kiện quản trị đã ghi.<br>3) Quản trị viên đối chiếu tác nhân, thao tác, đối tượng và kết quả để hiểu thay đổi quyền hoặc nguyên nhân lỗi. |
| **Luồng thay thế, ngoại lệ** | Nếu không có sự kiện phù hợp, kiểm tra phạm vi quan sát và trạng thái lưu nhật ký; không suy ra thao tác đã thành công mà không có kết quả ghi nhận. |
| **Hậu điều kiện** | Có căn cứ kiểm tra thao tác đã ghi; xem nhật ký không thay đổi quyền hay dữ liệu. |

<a id="muc-3-2-5"></a>

### **3.2.5. Phân hệ BI**

Người dùng đăng nhập Superset, mở dashboard được cấp, chọn khoảng ngày hoặc bộ lọc phù hợp để xem kết quả truy vấn Trino. Quyền xem dashboard tách biệt với phạm vi dòng: điều kiện giới hạn chi nhánh xuất phát từ vai trò, không từ giá trị bộ lọc do người dùng chọn. Dashboard nghiệp vụ đọc dữ liệu Gold, còn báo cáo kỹ thuật theo dõi độ mới Bronze và sự hiện diện của bảng phân tích. Cần phân biệt kết quả trống với trường hợp bị từ chối truy cập, kỳ chưa nạp hoặc kỳ nằm ngoài mốc báo cáo.

<a id="hinh-3-5"></a>

![Use case BI](../assets/report/uc-bi.svg)

*Hình 3.5. Truy cập báo cáo thông qua Superset và lớp truy vấn Trino.*

#### Đặc tả ca sử dụng BI

##### UC-27. Xem báo cáo phân tích

<a id="bang-3-30"></a>

*Bảng 3.30. Đặc tả UC-27. Xem báo cáo phân tích*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Người xem BI có tài khoản Superset và quyền tương ứng; quản lý cửa hàng cần thêm phạm vi chi nhánh để đọc dữ liệu của chi nhánh đó. |
| **Luồng chính** | 1) Người dùng đăng nhập và chọn dashboard được quyền xem.<br>2) Chọn kỳ hoặc bộ lọc của nhóm biểu đồ.<br>3) Superset kiểm tra quyền, áp điều kiện cấp dòng khi cần rồi gửi truy vấn qua Trino.<br>4) Dashboard hiển thị kết quả theo phạm vi và đơn vị của từng chỉ tiêu. |
| **Luồng thay thế, ngoại lệ** | Từ chối truy cập dashboard ngoài vai trò. Bộ lọc không mở rộng phạm vi chi nhánh. Không có dữ liệu trong kỳ hoặc kỳ nằm ngoài mốc lịch sử thì kiểm tra phạm vi ngày; nếu truy vấn lỗi thì kiểm tra kết nối và dữ liệu, không diễn giải lỗi thành giá trị 0. |
| **Hậu điều kiện** | Người dùng xem được dữ liệu đã công bố trong quyền của mình, không cập nhật giao dịch nguồn hay dữ liệu Lakehouse. Danh mục dashboard và cách đọc kết quả được trình bày ở mục 4.6.2. |

<a id="muc-3-2-6"></a>

### **3.2.6. Sơ đồ tuần tự các luồng chính**

Luồng thứ nhất nối một lượt mô phỏng với lần nạp kế tiếp. Console gọi API tạo giao dịch, rồi đọc lại mã đơn, giỏ hoặc trạng thái để đối chiếu. Airflow lấy dữ liệu theo lịch, không do nút chạy kịch bản gọi trực tiếp. Giao dịch có thể đã có ở PostgreSQL nhưng chưa vào Gold, hoặc đã có ở Gold nhưng nằm ngoài kỳ hiển thị BI.

<a id="hinh-3-6"></a>

![Tuần tự từ giao dịch đến BI](../assets/report/seq-end-to-end.svg)

*Hình 3.6. Trình tự xác nhận giao dịch ở nguồn và công bố dữ liệu sau kỳ nạp.*

Luồng thứ hai diễn ra khi tác vụ PyIceberg mở bảng Bronze. Polaris xác thực principal, kiểm tra quyền và cấp thông tin truy cập lưu trữ tạm theo bảng qua MinIO STS. Tác vụ ghi tệp rồi xác nhận snapshot mới. Việc ghi được tệp chưa đồng nghĩa bảng đã công bố phiên bản mới; điểm xác nhận là commit snapshot của bảng Iceberg [3].

<a id="hinh-3-7"></a>

![Tuần tự xác thực và ghi Bronze](../assets/report/seq-credential.svg)

*Hình 3.7. Từ xác thực principal đến commit snapshot của một bảng Bronze.*

Luồng thứ ba bắt đầu từ phiên BI. Superset kiểm tra quyền trên dashboard và áp điều kiện dòng khi dataset yêu cầu. Trino kết nối bằng danh tính đọc, lấy metadata qua Polaris, đọc các tệp thuộc snapshot của bảng rồi trả kết quả cho biểu đồ. Quyền đọc bảng của Trino không thay thế quyền của người dùng trên Superset.

<a id="hinh-3-8"></a>

![Tuần tự phục vụ dashboard](../assets/report/seq-dashboard.svg)

*Hình 3.8. Trình tự kiểm tra quyền và đọc dữ liệu khi mở dashboard.*

<a id="muc-3-3"></a>

## **3.3. Thiết kế kiến trúc tổng thể**

<a id="muc-3-3-1"></a>

### **3.3.1. Kiến trúc tổng thể toàn hệ thống**

Kiến trúc tổng thể tách biệt bốn phần: nguồn giao dịch, xử lý dữ liệu Lakehouse, quản trị quyền và phục vụ BI. Platform Console gọi HTTP API FastAPI để backend ghi dữ liệu kiểm thử vào PostgreSQL, còn bộ sinh CLI lịch sử độc lập ghi thẳng dữ liệu lịch sử vào PostgreSQL mà không qua Platform Console hay FastAPI. Airflow trích xuất dữ liệu bằng phiên chỉ đọc và dùng PyIceberg ghi vào Staging cùng Bronze; tiếp đó dbt định nghĩa các phép biến đổi cho Silver và Gold để Trino thực thi cũng như phục vụ truy vấn cho Superset (BI riêng). Cách phân tách này giúp cách ly tải phân tích khỏi PostgreSQL nguồn, đồng thời cho phép truy vết nguyên nhân sai lệch theo từng lớp dữ liệu.

<a id="hinh-3-9"></a>

![Kiến trúc tổng thể](../assets/report/architecture-overview.svg)

*Hình 3.9. Hai đường ghi vào PostgreSQL và luồng dữ liệu đến lớp phân tích. Console gọi FastAPI để tạo giao dịch; bộ sinh nạp trực tiếp lịch sử mô phỏng vào PostgreSQL.*

<a id="muc-3-3-2"></a>

### **3.3.2. Thiết kế API nguồn dữ liệu**

API phân chia thao tác theo tài nguyên và nghiệp vụ: danh mục, giỏ, đơn, thanh toán liên quan, kho, giao vận, hậu mãi và POS. Các lệnh như hủy hoặc hoàn tất thực hiện chuyển trạng thái có điều kiện, không cho sửa trực tiếp trạng thái. Tài nguyên công khai dùng mã công khai như UUID, slug hoặc mã đơn tùy nghiệp vụ. API xác thực bằng JWT qua cookie HttpOnly; thao tác ghi trong phiên được bảo vệ bằng CSRF theo tuyến. Ngoài vai trò, dịch vụ kiểm tra quyền sở hữu đơn hoặc chi nhánh; mã đơn hợp lệ không đồng nghĩa có quyền truy cập. API quản trị Polaris dùng chung ứng dụng nhưng đòi hỏi đúng danh tính bootstrap.

<a id="hinh-3-10"></a>

![Kiến trúc API nguồn](../assets/report/architecture-web.svg)

*Hình 3.10. Console gọi các nhóm API nghiệp vụ và quản trị qua cùng ứng dụng nguồn.*

<a id="muc-3-3-3"></a>

### **3.3.3. Kiến trúc nền tảng Data Lakehouse và phục vụ phân tích**

Trong hạ tầng Lakehouse, MinIO lưu trữ tệp dữ liệu và metadata bảng, còn Iceberg định nghĩa lược đồ, snapshot và tập tệp của từng phiên bản [3]. Polaris cung cấp REST Catalog và quản lý quyền theo principal, cho phép PyIceberg và Trino cùng truy cập các bảng mà không cần cấp khóa lưu trữ dài hạn cho từng dịch vụ. Trino cấu hình hai catalog cùng trỏ vào Lakehouse: `lakehouse` phục vụ đọc phân tích và `lakehouse_etl` phục vụ dbt cùng tác vụ bảo trì, nhờ vậy việc mở quyền ghi cho đường ETL không làm phát sinh quyền ghi từ phía Superset. Airflow điều phối thứ tự thực thi và ghi nhận lỗi tác vụ, trong khi Superset quản lý dataset, biểu đồ và dashboard mà không lưu bản sao dữ liệu báo cáo làm nguồn riêng [5].

<a id="hinh-3-11"></a>

![Kiến trúc Lakehouse](../assets/report/lakehouse.svg)

*Hình 3.11. Phân công giữa lưu trữ đối tượng, catalog, công cụ xử lý và công cụ truy vấn.*

<a id="muc-3-3-4"></a>

### **3.3.4. Mô hình tương tác giữa các luồng dữ liệu**

Luồng ghi nguồn chạy độc lập với luồng nạp. Luồng đọc BI truy vấn các bảng đã commit, không chờ từng yêu cầu đặt hàng. Cần phân biệt thời gian sự kiện nguồn, cửa sổ trích xuất và mốc chốt báo cáo: giao dịch có thể đổi sau ngày đặt, một lần trích có thể chạy lại, còn số dư kho là trạng thái tại ngày chốt. Iceberg commit theo từng bảng, không có commit chung cho toàn bộ bảng và dashboard; vì vậy, khi đối soát phải ghi rõ kỳ và trạng thái tác vụ liên quan.

<a id="muc-3-4"></a>

## **3.4. Thiết kế cơ sở dữ liệu giao dịch (OLTP)**

<a id="muc-3-4-1"></a>

### **3.4.1. Phân tích các cụm thực thể nghiệp vụ**

Tài khoản, phân công cửa hàng và xác thực xác định chủ thể được phép thao tác. Danh mục mô tả sản phẩm; biến thể là đơn vị định giá, kiểm tồn và ghi dòng đơn. Giỏ và danh sách yêu thích phản ánh ý định, còn đơn, thanh toán và hoàn tiền lưu giao dịch. Nhóm giao vận và hậu mãi ghi vòng đời sau đặt hàng: lần thử giao thuộc vận đơn, yêu cầu trả tham chiếu đơn, từng món trả tham chiếu dòng mua. Nhóm tồn kho tách số dư kiểm tra nhanh ở quầy và kho trung tâm khỏi sổ biến động dùng đối soát. Phiếu nhập cũng tách đầu phiếu và dòng để cùng một lần nhập chứa nhiều SKU với giá nhập riêng.

<a id="muc-3-4-2"></a>

### **3.4.2. Thiết kế sơ đồ quan hệ thực thể (ERD)**

Cụm bán hàng lấy đơn hàng làm trung tâm kết nối khách hàng, kênh bán, cửa hàng và coupon (nếu có). Một đơn gồm nhiều dòng nhưng chỉ có một dòng cho mỗi biến thể và tối đa một bản ghi thanh toán; riêng đơn POS có thể không gắn khách thành viên hoặc giỏ hàng. Mỗi dòng đơn lưu giữ số lượng, giá bán và giá vốn tại thời điểm bán để các thay đổi danh mục về sau không làm sai lệch giá giao dịch lịch sử.

<a id="hinh-3-12"></a>

![ERD cụm bán hàng](../assets/report/erd-conceptual-sales.svg)

*Hình 3.12. Quan hệ giữa đơn, dòng hàng và các thực thể tham chiếu của giao dịch bán.*

Ở cụm hậu mãi, một vận đơn chứa các lần thử giao được đánh số thứ tự. Một đơn có thể phát sinh nhiều yêu cầu trả theo thời gian; mỗi yêu cầu gồm nhiều dòng và gắn tối đa một khoản hoàn tiền riêng tham chiếu về thanh toán gốc. Bản ghi đánh giá tham chiếu trực tiếp đến dòng mua thay vì chỉ tham chiếu sản phẩm, nhằm xác thực người đánh giá đã thực sự mua hàng và ngăn chặn đánh giá lặp lại trên cùng dòng.

<a id="hinh-3-13"></a>

![ERD cụm hậu mãi](../assets/report/erd-conceptual-after-sales.svg)

*Hình 3.13. Liên kết từ dòng mua và thanh toán đến vận đơn, trả hàng, hoàn tiền và đánh giá.*

Ở cụm kho, tồn kho trung tâm được định danh theo biến thể, còn tồn kho cửa hàng dùng cặp khóa cửa hàng–biến thể. Sổ kho ghi nhận lượng biến động có dấu theo từng vị trí, kèm tham chiếu đến đơn hàng, phiếu nhập hoặc yêu cầu trả khi phù hợp. Nghiệp vụ điều chuyển tạo ra hai biến động trái dấu tại hai vị trí thay vì sửa trực tiếp một con số tồn dùng chung.

<a id="hinh-3-14"></a>

![ERD cụm kho](../assets/report/erd-conceptual-stock.svg)

*Hình 3.14. Khóa của số dư tồn và các tham chiếu nghiệp vụ trong sổ kho.*

<a id="muc-3-4-3"></a>

### **3.4.3. Thiết kế lớp miền nghiệp vụ (Class diagram)**

Trong miền bán hàng, Giỏ tập hợp các dòng theo biến thể, còn Đơn chứa các dòng mua đã chốt và vận hành theo vòng đời riêng sau bước checkout. Khách hàng, sản phẩm và cửa hàng đóng vai trò đối tượng tham chiếu; mọi thay đổi ở các đối tượng này không làm biến đổi giá bán hay giá vốn trên dòng đã bán. Sơ đồ lớp chỉ chọn lọc các thuộc tính cần thiết để làm rõ quan hệ miền, không thay thế cho lược đồ vật lý.

<a id="hinh-3-15"></a>

![Lớp miền bán hàng](../assets/report/class-domain.svg)

*Hình 3.15. Ranh giới giữa danh mục, giỏ tạm và dữ liệu đã chốt trên đơn.*

Ở miền vận hành, Vận đơn quản lý quá trình giao hàng cùng các lần thử; Yêu cầu trả tập hợp các dòng trả và kết quả kiểm định; còn Thanh toán và Hoàn tiền mô tả hai dòng tiền khác nhau. Các thao tác phối hợp nhiều đối tượng được đặt ở tầng nghiệp vụ: khi xử lý trả hàng, hệ thống kiểm tra yêu cầu, ghi nhận kết quả kiểm định, thực hiện nhập lại kho và tạo khoản hoàn tiền nếu đủ điều kiện.

<a id="hinh-3-16"></a>

![Lớp miền vận hành](../assets/report/class-domain-operations.svg)

*Hình 3.16. Các lớp nghiệp vụ phối hợp xử lý giao vận, đổi trả và biến động tồn.*

<a id="muc-3-4-4"></a>

### **3.4.4. Thiết kế lược đồ cơ sở dữ liệu vật lý PostgreSQL (28 bảng)**

Thống kê tổng hợp các bảng thực tế được khai báo trong lược đồ nguồn; mỗi bảng được xếp vào một cụm theo trách nhiệm chính, còn liên kết chéo giữa các cụm được thể hiện qua khóa ngoại.

<a id="bang-3-31"></a>

*Bảng 3.31. Phân nhóm 28 bảng nghiệp vụ trong PostgreSQL*

| Cụm | Bảng vật lý | Số bảng |
|---|---|---:|
| Tài khoản và xác thực | `customers`, `customer_credentials` | 2 |
| Danh mục và SKU | `categories`, `products`, `product_variants` | 3 |
| Giỏ và yêu thích | `carts`, `cart_items`, `wishlist_items` | 3 |
| Đơn hàng và dòng tiền | `orders`, `order_items`, `order_status_history`, `payments`, `refunds` | 5 |
| Khuyến mại và đánh giá | `coupons`, `coupon_redemptions`, `product_reviews` | 3 |
| Địa điểm và số dư tồn | `cities`, `stores`, `inventory`, `store_inventory` | 4 |
| Nhập hàng và sổ kho | `inbound_receipts`, `inbound_receipt_items`, `inventory_transactions` | 3 |
| Giao vận | `delivery_staff`, `shipments`, `shipment_attempts` | 3 |
| Trả hàng | `return_requests`, `return_items` | 2 |
| **Tổng** | | **28** |

Lược đồ sử dụng khóa nội bộ kiểu số cho phần lớn quan hệ, UUID gốc cho các định danh công khai có khai báo, số tiền kiểu nguyên theo đơn vị VND và timestamp có múi giờ. Các chỉ mục duy nhất kiểm soát mã đơn, khóa chống lặp và những tổ hợp nghiệp vụ như giỏ–biến thể. Chỉ mục theo thời điểm và khóa hỗ trợ truy vấn theo kỳ, trong khi chỉ mục theo khách hàng và ngày tạo phục vụ tra cứu lịch sử đơn. Bảng xác thực được tách riêng khỏi hồ sơ khách và không cấp quyền đọc cho luồng batch.

<a id="muc-3-4-5"></a>

### **3.4.5. Ràng buộc toàn vẹn và bảo đảm tính nhất quán giao dịch**

Khóa ngoại bảo vệ tham chiếu; ràng buộc kiểm tra chặn tồn âm, số lượng mua không dương, điểm đánh giá ngoài 1–5 và trạng thái không hợp lệ. Mỗi khách chỉ có tối đa một giỏ hoạt động; số lần thử giao và lượt hoàn theo từng yêu cầu có ràng buộc riêng. Kiểm tra một dòng không đủ cho quy tắc liên bảng. Checkout khóa dữ liệu cần cập nhật, đồng thời ghi đơn, dòng đơn, thanh toán, lịch sử, coupon và trừ tồn trong một giao dịch. Điều chỉnh và bổ sung hàng cập nhật cả số dư lẫn sổ kho. Với cơ chế thử lại, chỉ lỗi làm hủy giao dịch như xung đột tuần tự hóa hoặc deadlock mới được thử lại có giới hạn; mất kết nối không phải bằng chứng chưa commit.

Tồn OLTP bằng tồn đầu cộng biến động theo từng biến thể và vị trí. Trong dữ liệu demo, tồn đầu được biểu diễn qua biến động sổ kho nên cột tồn đầu bằng 0 và Gold có thể tính từ sổ. Trigger cập nhật thời điểm sửa hỗ trợ trích gia tăng nhưng không tự sinh dòng lịch sử đơn hay giao dịch kho; việc nhập dữ liệu trực tiếp phải giữ nguyên các quan hệ này.

<a id="muc-3-5"></a>

## **3.5. Thiết kế nền tảng Data Lakehouse (OLAP)**

<a id="muc-3-5-1"></a>

### **3.5.1. Xác định và phân loại nguồn dữ liệu**

Pipeline chọn 19 trong 28 bảng PostgreSQL gồm danh mục tham chiếu, khách, đơn, thanh toán, hoàn tiền, vận đơn, hậu mãi, đánh giá, sổ kho và dòng nhập. Hai bảng số dư tồn chỉ đọc để đối soát lúc nạp đầu, không nạp thành bảng phân tích. Bảy bảng tham chiếu chụp toàn bộ. 12 bảng giao dịch nạp theo thời điểm tạo hoặc sửa. Lịch sử do bộ sinh nạp mang nhãn `synthetic` và định danh đợt sinh; giao dịch từ API, kể cả qua Console, mang nhãn `manual`. Các nhãn này không biến dữ liệu mô phỏng thành quan sát thị trường.

<a id="muc-3-5-2"></a>

### **3.5.2. Thiết kế quy trình trích xuất Batch và đồng bộ nguồn**

Mỗi tác vụ đọc một bảng trong giao dịch chỉ đọc có ảnh chụp nhất quán riêng. Nạp đầu giới hạn dòng tạo trước mốc chạy chung, không phải snapshot xuyên bảng. Nạp gia tăng lấy cửa sổ nửa mở `[bắt đầu, kết thúc)` theo cột thời gian đã chọn và không nhìn lùi. Con trỏ phía máy chủ đọc từng đợt tối đa 10.000 dòng; tác vụ gom tới 200.000 dòng trước khi ghi một lô Staging và gắn thời điểm nạp. Chạy lại sẽ thay bản trích theo bảng. Bronze hợp nhất theo khóa, không cho cursor cũ hơn ghi đè phiên bản mới hơn.

<a id="hinh-3-17"></a>

![Hoạt động trích xuất batch](../assets/report/activity-batch-extract.svg)

*Hình 3.17. Chọn cửa sổ, đọc theo lô và ghi bản trích của từng bảng vào Staging.*

Đồng bộ đối chiếu lược đồ với danh sách cột được duyệt. Cột mới chưa duyệt không vào luồng gia tăng và làm bước đồng bộ báo lỗi; cột đã duyệt có thể thêm và nạp lại, còn việc nới kiểu tương thích áp dụng theo quy tắc. Cột đang dùng bị bỏ hoặc đổi kiểu không tương thích sẽ làm tác vụ lỗi. Ở bảng giao dịch, so khóa giúp phát hiện dòng mất để đánh dấu xóa mềm hoặc nạp lại dòng xuất hiện lại. Danh mục ghi đè nên dòng mất không được lưu như lịch sử xóa mềm của giao dịch. So khóa không phát hiện mọi thay đổi nội dung trên khóa cũ: nếu cập nhật commit muộn và lọt khỏi cửa sổ, cần trích lại kỳ liên quan hoặc nạp lại toàn bộ.

<a id="hinh-3-18"></a>

![Hoạt động đồng bộ nguồn](../assets/report/flow-sync.svg)

*Hình 3.18. Đồng bộ qua hai bước: xét thay đổi cột, sau đó đối chiếu khóa giao dịch.*

<a id="muc-3-5-3"></a>

### **3.5.3. Thiết kế các tầng dữ liệu Medallion**

Staging giữ bản trích gần nhất; Bronze giữ bản chiếu nguồn theo khóa, UUID dạng chuỗi và cờ xóa cho giao dịch đã mất ở nguồn. Bronze không phải nhật ký mọi phiên bản dòng. Silver chuẩn hóa UUID sang 16 byte và timestamp có múi giờ; danh mục được dựng lại, còn giao dịch hợp nhất theo thời điểm nạp. Kiểm tra tập khóa Silver–Bronze chặn bước phụ thuộc nếu hai tầng lệch. Gold dùng fact, dimension và mart để tách phép đo khỏi cách trình bày. Fact cập nhật các khóa bị ảnh hưởng, còn dimension và mart dựng lại khi tác vụ tương ứng chạy. Các mart chỉ tính trên dòng còn hiệu lực; cờ xóa vẫn giữ ở dimension và fact liên quan để truy vết.

<a id="hinh-3-19"></a>

![Phân tầng Medallion](../assets/report/medallion.svg)

*Hình 3.19. Dữ liệu đi từ bản trích theo bảng đến dữ liệu chuẩn hóa và mô hình phân tích.*

<a id="muc-3-5-4"></a>

### **3.5.4. Thiết kế mô hình dữ liệu Dimensional Model (Star Schema) và Data Marts**

Thiết kế xác định rõ đối tượng đại diện của một dòng (grain) trước khi lựa chọn các chỉ số và chiều phân tích [2]. Tầng Gold gồm 7 dimension dùng chung là ngày, thành phố, cửa hàng, khách hàng, nhân viên, sản phẩm và biến thể, cùng hai bảng tham chiếu nạp sẵn bổ sung lịch sự kiện và SLA giao hàng. Sáu bảng fact được thiết kế theo từng grain riêng biệt: một đơn, một dòng đơn, một vận đơn, một dòng trả, một đánh giá và một ngày cho mỗi cặp vị trí–biến thể đã quan sát. Do khác biệt về grain, không thể nối bảng đơn với dòng đơn rồi đếm số dòng làm số đơn, cũng như không được cộng dồn số dư tồn cuối ngày qua nhiều ngày giống như lượng nhập hay xuất.

<a id="hinh-3-20"></a>

![Mô hình Gold bán hàng](../assets/report/gold-sales.svg)

*Hình 3.20. Fact đơn và dòng đơn dùng các chiều chung để phân tích bán hàng.*

<a id="hinh-3-21"></a>

![Mô hình Gold vận hành](../assets/report/gold-operations.svg)

*Hình 3.21. Grain của giao vận, dòng trả, snapshot tồn hằng ngày và đánh giá.*

<a id="bang-3-32"></a>

*Bảng 3.32. Mức chi tiết của 14 mart nghiệp vụ ở Gold*

| Mart | Grain nghiệp vụ |
|---|---|
| `mart_orders_daily` | Ngày đặt × kênh × cửa hàng × thành phố × phương thức thanh toán |
| `mart_sales_daily` | Ngày ghi nhận bán hoặc hoàn × kênh × cửa hàng × thành phố |
| `mart_product_sales_daily` | Ngày ghi nhận nghiệp vụ × kênh × cửa hàng × sản phẩm |
| `mart_pos_hourly` | Ngày × cửa hàng × nhân viên bán × giờ địa phương |
| `mart_cancellations_daily` | Ngày đặt × kênh × lý do hủy × phương thức thanh toán |
| `mart_delivery_daily` | Ngày kết thúc vận đơn × thành phố × nhân viên giao × phương thức thanh toán |
| `mart_fulfilment_backlog_daily` | Ngày × giai đoạn chờ xuất/đang giao × nhóm tuổi 0–4, 5–8 hoặc từ 9 ngày |
| `mart_returns_daily` | Ngày yêu cầu × biến thể × loại yêu cầu |
| `mart_inventory_current` | Vị trí × biến thể tại ngày chốt |
| `mart_inventory_health_daily` | Ngày × vị trí × danh mục |
| `mart_coupon_daily` | Ngày đặt × coupon và mức giảm lưu trên đơn × đợt sale |
| `mart_reviews_daily` | Ngày đánh giá × sản phẩm × nhóm đúng hạn, trễ hoặc không có giao hàng xác định |
| `mart_customer_value` | Một khách có đơn được ghi nhận |
| `mart_customer_cohort_monthly` | Tháng mua đầu × tháng hoạt động |

Giá trị đặt hàng bao gồm cả phí giao hàng nên không đồng nghĩa với doanh thu. Doanh thu hàng hóa được tính sau khi trừ giảm giá phân bổ, không gồm phí giao, và được ghi nhận vào ngày muộn hơn giữa thời điểm hoàn tất và thu tiền. Giảm giá được phân bổ theo tỷ lệ giá trị dòng và làm tròn lũy kế để tổng các dòng khớp với mức của đơn. Khoản hoàn tiền thành công thuộc đơn đã ghi nhận sẽ làm giảm doanh thu thuần vào ngày hoàn, còn hoàn tiền cho đơn chưa ghi nhận thì không làm giảm doanh thu. Lãi gộp bằng doanh thu thuần trừ giá vốn đã ghi nhận (theo mức giá vốn lưu trên dòng đơn), có cộng lại giá vốn của hàng trả đạt kiểm định vào ngày hoàn tiền thành công.

Tồn cuối ngày cộng dồn lượng biến động theo vị trí; độ phủ lấy tồn cuối kỳ chia lượng bán trung bình trong 28 ngày, để trống nếu không có lượng bán. Giao đúng hạn so ngày giao thực tế với ngày đặt cộng SLA thành phố theo giờ Việt Nam. Tỷ lệ và thời gian bình quân tính từ tổng tử số và mẫu số tương ứng, không lấy trung bình của các bình quân. Một yêu cầu trả nhiều biến thể được tính cho từng biến thể liên quan; không cộng số yêu cầu qua các biến thể rồi hiểu thành số yêu cầu duy nhất.

<a id="muc-3-5-5"></a>

### **3.5.5. Thiết kế quy trình kiểm soát chất lượng dữ liệu và bảo mật thông tin**

Nạp đầu đối chiếu số dòng, tổng tiền đơn, thanh toán, hoàn tiền và số dư sổ kho với nguồn theo mốc. Nhóm Bronze chỉ chạy sau khi toàn bộ nhóm đối soát đạt; một phép kiểm lỗi sẽ chặn bước nạp Bronze của cả lượt đó, chứ không riêng bảng bị lỗi. Tiếp theo là kiểm tra khóa giữa Bronze và Silver. Kiểm tra chất lượng chéo ở Gold như bảo toàn phân bổ giảm giá, khớp số đơn, doanh thu giữa mart và tồn theo sổ được ghi cảnh báo; cảnh báo không đồng nghĩa lần chạy bị chặn. Người vận hành xác định bảng và tác vụ lỗi để chạy lại phần ảnh hưởng, không suy từ một tác vụ thành công rằng cả kỳ đã đồng nhất.

Bản trích tuân theo danh sách cột cho phép, không chứa mật khẩu, số điện thoại, địa chỉ nhận hàng hoặc nội dung đính kèm có thông tin ngân hàng. Polaris kiểm tra principal và role trước khi cấp quyền lưu trữ tạm theo bảng. Quy tắc SQL Trino cấu hình cho danh tính BI đọc, dbt ghi Silver/Gold và danh tính bảo trì chạy thủ tục mà không cấp quyền sửa dòng.

Tại lớp BI, RBAC kiểm soát quyền truy cập dashboard, còn RLS giới hạn phạm vi dòng dữ liệu trên các dataset chi nhánh [6]. Vai trò quản lý cửa hàng yêu cầu đồng thời cả vai trò nghiệp vụ và vai trò phạm vi; khi đó, chỉ những bản ghi có khóa cửa hàng khớp với chi nhánh được giao mới hiển thị trong dữ liệu POS, tồn kho và tình trạng hàng. Nếu truy vấn thiếu vai trò phạm vi, quy tắc mặc định sẽ không trả về dòng nào, ngoại trừ vai trò quản trị được miễn áp dụng để theo dõi toàn chuỗi. Các vai trò nghiệp vụ do hệ thống quản lý chỉ hỗ trợ xem và lọc, không cấp quyền truy vấn SQL tùy ý hay xuất dữ liệu. Cơ chế ánh xạ dựa trên tài khoản nguồn đang hoạt động, nên việc đổi chi nhánh hoặc vô hiệu hóa tài khoản sẽ có hiệu lực trên quyền BI do hệ thống quản lý sau lần đồng bộ kế tiếp.

<a id="hinh-3-22"></a>

![Phân quyền theo workload](../assets/report/security-engines.svg)

*Hình 3.22. Chuỗi cấp quyền Polaris theo danh tính dịch vụ; không thay thế phân quyền người dùng BI.*

<a id="muc-3-6"></a>

## **3.6. Thiết kế Platform Console và Dashboard Superset**

<a id="muc-3-6-1"></a>

### **3.6.1. Thiết kế màn hình Mô phỏng API trên Console**

Màn hình mô phỏng cho phép cấu hình kịch bản, số lượt chạy, số lượng của một SKU mỗi lượt, khoảng nghỉ giữa các lượt và thông tin người nhận giả lập, đồng thời thông báo trước các bước sẽ ghi vào API trước khi thực thi. Danh sách kịch bản hỗ trợ gồm mua hàng, giao thành công, giao thất bại, hủy đơn, đánh giá, trả hoàn tiền, coupon và POS; kết quả hiển thị theo từng lượt và không dùng làm số liệu BI. Khi bấm nút dừng, hệ thống chờ lượt đang chạy hoàn tất nhưng không hoàn tác dữ liệu đã ghi. Trường hợp lỗi mạng hoặc lỗi ghi khiến trạng thái kết quả chưa xác định, hệ thống sẽ dừng các lượt kế tiếp và lưu lại mã tra cứu để người vận hành đối chiếu trực tiếp với nguồn thay vì bấm chạy mới để gửi lại.

<a id="hinh-3-23"></a>

![Console mô phỏng nghiệp vụ](../assets/report/screenshots/console-scenarios.png)

*Hình 3.23. Biểu mẫu kịch bản mua hàng, với đầu vào và cảnh báo trước khi ghi giao dịch.*

<a id="muc-3-6-2"></a>

### **3.6.2. Thiết kế màn hình Quản trị quyền Lakehouse trên Console**

Màn hình quyền tách riêng danh sách, tạo/sửa/xóa, gán quyền và cấp cho dịch vụ. Bảng trạng thái hiển thị principal được cấp cùng quyền đọc thông tin xác thực của tiến trình; việc cấp lại không tự khởi động lại dịch vụ. Thao tác quản trị có nhật ký theo người thực hiện và kết quả, không lưu giá trị bí mật. Các tác vụ bán hàng POS và quản trị nghiệp vụ được xử lý trực tiếp tại API, bao gồm kiểm tra quyền nhân sự quầy. Màn hình Mô phỏng API chỉ tự động hóa một số tác vụ đó chứ không phải màn hình vận hành POS hay quản trị cửa hàng.

<a id="hinh-3-24"></a>

![Console quản trị quyền Lakehouse](../assets/report/screenshots/console-access.png)

*Hình 3.24. Tab cấp thông tin xác thực và bảng trạng thái của từng tiến trình nhận.*

<a id="muc-3-6-3"></a>

### **3.6.3. Thiết kế hệ thống Dashboard BI trên Superset**

Thiết kế thông tin phân chia báo cáo theo câu hỏi nghiệp vụ của người dùng: thẻ KPI mở đầu thể hiện quy mô tổng thể, biểu đồ xu hướng phản ánh biến động theo thời gian, còn phần phân nhóm hoặc bảng chi tiết hỗ trợ truy nguyên theo điểm bán, nhóm hàng hay trạng thái. Các trang có nhiều nội dung được tổ chức thành từng tab, kèm bộ lọc khoảng ngày, kênh, điểm bán hoặc danh mục áp dụng theo phạm vi biểu đồ. Nhãn hiển thị ghi rõ đơn vị tính (chẳng hạn triệu VND) và phân biệt rạch ròi giữa ngày đặt, ngày ghi nhận và ngày hoàn. Bộ lọc chỉ phục vụ phân tích chứ không thay thế cơ chế kiểm soát truy cập. Trong khi báo cáo kỹ thuật phản ánh trạng thái dữ liệu hiện tại, báo cáo nghiệp vụ khi cấu hình mốc lịch sử chỉ lấy dữ liệu đến hết ngày mốc ngay cả khi tầng Gold đã có giao dịch mới hơn, đồng thời chốt số tồn theo đúng ngày mốc thay vì dùng số tồn hôm nay.

<a id="hinh-3-25"></a>

![Tư liệu lịch sử dashboard doanh thu bán lẻ](../assets/report/screenshots/superset-sales.png)

*Hình 3.25. Tư liệu giao diện doanh thu bán lẻ từ bản trước: bộ lọc bên trái, thẻ KPI và biểu đồ xu hướng ở tab tổng quan. Ảnh minh họa cách tổ chức thông tin, không dùng số trên ảnh làm kết quả của phiên bản hiện tại.*

Chương 4 sẽ trình bày chi tiết từng dashboard, bộ lọc và kết quả triển khai cụ thể. Ở góc độ thiết kế, nguyên tắc xuyên suốt là đảm bảo tính nhất quán về grain, mốc ngày và phạm vi quyền từ tầng dataset đến biểu đồ để người xem xác định chính xác những chỉ số có thể đối chiếu với nhau.

<a id="chuong-4"></a>

# **CHƯƠNG 4. TRIỂN KHAI VÀ ĐÁNH GIÁ THỰC NGHIỆM**

Phần này trình bày các bước triển khai từ hệ thống giao dịch đến các bảng phân tích, trong đó phân biệt rạch ròi ba trạng thái: dịch vụ đã khởi động, dữ liệu đã nạp và kết quả đã qua đối soát.

<a id="muc-4-1"></a>

## **4.1. Môi trường và kiến trúc triển khai**

<a id="muc-4-1-1"></a>

### **4.1.1. Tổ chức các thành phần và môi trường phát triển**

Dịch vụ FastAPI đảm nhận xử lý giao dịch, còn Console Streamlit mô phỏng các kịch bản thao tác qua API. Bộ sinh dữ liệu chạy độc lập để chuẩn bị lịch sử mô phỏng trong PostgreSQL. Airflow điều phối quá trình trích xuất từ nguồn và ghi vào các tầng đầu của Lakehouse, sau đó dbt xác định thứ tự phụ thuộc giữa các phép biến đổi để Trino thực thi và dựng các bảng phân tích.

Môi trường phát triển sử dụng Python 3.11 kết hợp `uv` để cố định phiên bản thư viện, cùng Docker Engine và Compose v2 để đóng gói dịch vụ. Cấu hình triển khai gồm PostgreSQL 16.8, Airflow 3.3.2, Polaris 1.8.0, Trino 483 và Superset 6.1.0.

<a id="muc-4-1-2"></a>

### **4.1.2. Đóng gói và triển khai dịch vụ bằng Docker Compose**

Sau khi thiết lập bí mật và thông tin kết nối, hệ thống khởi động nhóm dịch vụ nền trước để PostgreSQL thực hiện bootstrap lược đồ, MinIO tạo bucket cùng tài khoản lưu trữ và Polaris khởi tạo realm. Người vận hành mở Console để tạo catalog, gán quyền và cấp credential cho workload, sau đó tạo tài khoản đọc nguồn. Với nguồn demo mới chưa có dữ liệu sinh hoặc đơn từ API, có thể seed danh mục trước rồi mới sinh dữ liệu lịch sử.

Khi bật toàn bộ stack, Compose chờ tác vụ khởi tạo xong hoặc dịch vụ phụ thuộc đạt healthcheck. Airflow tách riêng scheduler, bộ xử lý DAG và máy chủ API; API nghiệp vụ dùng chung container với Console và cùng dừng nếu một tiến trình thoát. Trạng thái `healthy` không thay thế việc chạy init và đọc thử Gold. Volume giữ dữ liệu khi gỡ container thông thường, nhưng không phải bản sao lưu.

<a id="muc-4-1-3"></a>

### **4.1.3. Cấu hình mạng, kết nối và phân bổ tài nguyên**

Các dịch vụ giao tiếp qua hostname trong mạng Compose. Cổng mặc định gồm 5432 cho PostgreSQL, 8000 cho FastAPI, 8501 cho Console và 8080 cho Airflow. Trino dùng HTTPS 8443 nội bộ, ánh xạ ra 8084; dbt và Superset xác minh CA. Credential exporter không mở cổng ra máy chủ. PostgreSQL không bind loopback tường minh; cấu hình này dành cho môi trường cục bộ.

Airflow cấu hình `LocalExecutor` với pool Python giới hạn 4 slot nhằm kiểm soát số lô hoặc tập khóa giữ đồng thời, còn pool dbt có 8 slot do phần thực thi truy vấn nằm ở Trino. Polars sử dụng tối đa 2 luồng, trong khi Trino chạy trên một nút với giới hạn bộ nhớ truy vấn cấu hình ở mức 1 GB. Các ngưỡng tài nguyên trên một máy dùng chung này là giới hạn cấu hình, không phải số đo thông lượng.

<a id="muc-4-2"></a>

## **4.2. Xây dựng Backend và cơ sở dữ liệu giao dịch**

<a id="muc-4-2-1"></a>

### **4.2.1. Khởi tạo cơ sở dữ liệu và quản lý lược đồ**

PostgreSQL tách cơ sở dữ liệu nghiệp vụ khỏi metadata các dịch vụ. Với nguồn trống, bootstrap tạo 28 bảng theo ORM, gắn khóa ngoại sau để xử lý liên kết vòng, thêm chỉ mục và trigger rồi tạo tài khoản admin ban đầu. Khi đã đủ bảng, bootstrap giữ nguyên dữ liệu và mật khẩu; lược đồ dở dang bị từ chối. Nâng cấp nguồn đang dùng cần migration riêng.

Tiền lưu theo số nguyên VND, UUID dùng kiểu nguyên bản và thời gian có múi giờ. Trigger cập nhật `updated_at` khi nội dung đổi mà bên ghi không đặt mốc mới; hệ thống không tự sinh bút toán hay lịch sử trạng thái. Seed danh mục không tạo thành phố và cửa hàng, nên cần chuẩn bị riêng cho luồng dùng địa điểm.

<a id="muc-4-2-2"></a>

### **4.2.2. Xây dựng dịch vụ xác thực, phân quyền và bảo mật API**

Cơ chế đăng nhập sử dụng email đã chuẩn hóa, hàm băm Argon2 và JWT có thời hạn lưu trong cookie `HttpOnly`. Khi xử lý yêu cầu, API đọc lại trạng thái tài khoản cùng vai trò hiện hành; các tuyến ghi áp dụng bảo vệ CSRF bằng cách đối chiếu token giữa cookie và header, còn tuyến xác nhận nội bộ dùng bí mật riêng.

Khách chỉ thao tác trên đơn của mình, còn quản lý cửa hàng bị giới hạn theo chi nhánh. Quản trị hạ tầng đòi hỏi đúng danh tính admin bootstrap, không chỉ vai trò `admin`. Healthcheck sẵn sàng của API chỉ kiểm tra kết nối PostgreSQL.

<a id="muc-4-2-3"></a>

### **4.2.3. Triển khai các module nghiệp vụ**

Luồng mua trực tuyến đi qua các bước tra cứu sản phẩm, chọn biến thể, cập nhật giỏ hàng, xem báo giá và checkout, trong đó bước báo giá không tạo đơn. Tại bước checkout, dịch vụ kiểm tra lại giỏ hàng, tồn kho và điều kiện khuyến mãi, khóa các dòng cần cập nhật rồi ghi đơn hàng, chi tiết đơn, thanh toán, lịch sử trạng thái và biến động kho trong cùng một giao dịch. Khóa idempotency giúp trả về kết quả checkout đã ghi thay vì tạo đơn trùng; cơ chế retry chỉ áp dụng cho một số lỗi giao dịch PostgreSQL như deadlock và không tự gửi lại yêu cầu khi mất kết nối mà chưa rõ trạng thái commit.

COD khởi đầu ở trạng thái xác nhận với thanh toán chờ; VietQR chỉ mô phỏng. Giao vận kiểm tra chuyển trạng thái và ghi lịch sử. Hủy đơn có thể hoàn tồn và hoàn tiền đã thu. Trả hàng đi qua các bước yêu cầu, duyệt, nhận, kiểm hàng và xử lý hoàn; hàng đạt được trả về kho kèm bút toán tương ứng. Nhập hàng, điều chỉnh và bổ sung kho cập nhật cả số dư tồn lẫn ledger. POS trừ hàng trong kho của chi nhánh và tạo khóa nội bộ, không khử trùng yêu cầu client gửi lại.

<a id="muc-4-3"></a>

## **4.3. Xây dựng Platform Console**

<a id="muc-4-3-1"></a>

### **4.3.1. Màn hình Mô phỏng API trên Console (Streamlit)**

Console có tám kịch bản từ mua hàng đến giao vận, đổi trả và POS; runner gọi API thay vì ghi trực tiếp vào PostgreSQL. Hệ thống cần nguồn đã có lược đồ, sản phẩm đang bán và đủ tồn; bước quản trị cần tài khoản riêng, giao hàng cần nhân viên giao hoạt động, còn POS cần có hàng trong kho của chi nhánh bán. Lượt online dùng khách mới và một SKU, lưu mã đơn rồi đọc lại đơn và giỏ để hậu kiểm.

Cơ chế khóa ngăn chặn hai lượt mô phỏng chạy đồng thời trên cùng vùng trạng thái. Khi có yêu cầu dừng, hệ thống chờ lượt hiện tại kết thúc chứ không hoàn tác các giao dịch đã ghi; nếu gặp kết quả ghi không xác định, runner dừng các lượt kế tiếp và giữ lại định danh để tra cứu thay vì tự retry hoặc chạy tiếp lần cũ. Nhật ký chỉ phục vụ hậu kiểm chứ không thay thế dữ liệu nghiệp vụ, đồng thời Console không tự kích hoạt Airflow nên các thay đổi chỉ tới tầng Gold khi những tác vụ nạp và dựng mô hình tương ứng thực thi.

<a id="muc-4-3-2"></a>

### **4.3.2. Màn hình Quản trị quyền Lakehouse trên Console (Streamlit)**

Tài khoản admin bootstrap đăng nhập qua FastAPI để tạo catalog và gán quyền theo chuỗi principal → principal role → catalog role → đặc quyền. Do Console chỉ hiển thị các liên kết trực tiếp, người quản trị cần kiểm tra thêm các đường thừa kế khác khi gỡ quyền; ngoài ra, giao diện này không quản trị MinIO.

Ở bước cấp phát riêng, hệ thống chọn principal có credential đã lưu cho `batch-airflow`, `trino-reader` hoặc `trino-writer`, sau đó API ký yêu cầu chuyển thông tin xác thực qua dịch vụ nội bộ để từng workload nhận đúng quyền đã cấp. Mọi thao tác đều được ghi audit và hệ thống không cho phép xóa principal đang được sử dụng; khi thay đổi credential, cần kiểm tra lại trạng thái cấp phát rồi khởi động lại consumer.

<a id="muc-4-4"></a>

## **4.4. Xây dựng hệ thống thu thập dữ liệu**

<a id="muc-4-4-1"></a>

### **4.4.1. Thu thập dữ liệu giao dịch PostgreSQL theo lô bằng PyIceberg và Airflow**

Airflow dùng tài khoản PostgreSQL chỉ đọc với phiên UTC. Tài khoản này đọc được 27 bảng nhưng không đọc thông tin đăng nhập; pipeline chỉ nạp 19 bảng và đọc thêm hai bảng số dư để đối soát. Hợp đồng trích xuất quy định rõ khóa, cột được nạp và cột loại trừ như số điện thoại người nhận; hệ thống không tự nhận bảng hay cột mới.

Luồng init trích xuất các dòng tạo trước mốc `run_after` của lần chạy, lịch full daily lấy toàn bộ bảy bảng danh mục theo cùng quy tắc cắt, còn luồng incremental đọc 12 bảng giao dịch dựa theo `updated_at` hoặc `created_at` tùy bảng. Cửa sổ incremental lấy cả biên đầu, loại biên cuối và không đọc lùi; nếu thiếu một trong hai biên thì bước staging báo lỗi, do đó không kích tay một lần incremental thông thường để thay thế lịch chạy. Mỗi bảng dùng một giao dịch `REPEATABLE READ` riêng với cursor phía máy chủ đọc 10.000 dòng mỗi lượt, chuyển sang Arrow, gắn `_ingested_at` theo thời điểm xử lý và ghi vào staging qua PyIceberg theo lô khoảng 200.000 dòng. Staging luôn bị làm trống trước khi ghi kể cả khi kỳ đó không có dòng mới, và việc dùng chung mốc cắt không tạo ra một snapshot PostgreSQL dùng chung giữa các bảng.

<a id="muc-4-4-2"></a>

### **4.4.2. Đồng bộ dòng bị xoá và thay đổi cột ở nguồn**

Đọc theo timestamp không phát hiện được dòng đã biến mất. Với danh mục, lần chụp toàn bộ hằng ngày loại bỏ khóa không còn khỏi bảng hiện hành; khóa ngoại nguồn có thể chặn xóa danh mục đang được tham chiếu. Với giao dịch, sync đối chiếu tập khóa nguồn với khóa còn sống ở Bronze. Khóa mất được gắn `_is_deleted` và `_deleted_at` theo mốc phát hiện; các lần sync sau không đổi mốc của dòng đã đánh dấu. Khóa mới hoặc xuất hiện lại được đọc vào staging rồi ghi thành dòng sống. Silver và Gold nhận thay đổi qua `_ingested_at`; dimension và fact giữ dấu xóa, còn mart loại dòng đã đánh dấu khỏi phép tính. So khóa không phát hiện thay đổi nội dung đến muộn nếu khóa vẫn còn ở cả hai phía.

Purge khác xóa mềm: DAG thủ công xóa các dòng đã đánh dấu khỏi trạng thái hiện hành theo thứ tự dimension/fact Gold, Silver rồi Bronze. Chỉ được chạy sau khi sync thành công và incremental/sync đã dừng; DAG không tự kiểm tra các điều kiện này. Nếu purge trước khi tầng dưới đọc dấu xóa, số liệu tổng hợp có thể còn tính dòng cũ và phải dựng lại bằng init. Snapshot Iceberg cũ có thể vẫn tham chiếu dữ liệu, nên purge không đồng nghĩa tệp lưu trữ bị xóa ngay.

Bước kiểm tra lược đồ diễn ra trước khi so khóa: cột mới chưa được duyệt sẽ bị bỏ qua ở incremental nhưng làm sync báo lỗi, buộc người duyệt quyết định nạp cột kèm cập nhật mô hình Silver hoặc đưa vào danh sách loại trừ. Khi được duyệt, cột mới được bổ sung vào staging và Bronze kèm cờ chờ nạp lại trong cùng lần cập nhật lược đồ; sau đó sync nạp lại toàn bộ bảng giao dịch mà vẫn giữ dấu xóa, còn danh mục được điền ở lần full daily kế tiếp. Hệ thống hỗ trợ nới kiểu dữ liệu tương thích như từ `int` lên `long` hoặc tăng độ chính xác thập phân giữ nguyên thang chứ không tự ép kiểu hẹp hơn.[3] Nếu cột đang nạp bị xóa hoặc đổi kiểu không tương thích, cần điều chỉnh hợp đồng trích xuất trước khi chạy lại, và thông báo thiếu cột ở Silver chỉ mang tính chẩn đoán chứ không thay cho việc sửa mô hình và điền lại dữ liệu cũ.

<a id="muc-4-5"></a>

## **4.5. Xây dựng nền tảng Data Lakehouse**

<a id="muc-4-5-1"></a>

### **4.5.1. Triển khai lớp lưu trữ MinIO S3, Iceberg và Polaris REST Catalog**

MinIO lưu trữ các đối tượng dữ liệu và metadata bảng, còn Polaris quản lý REST catalog, phân quyền tài nguyên và cấp credential lưu trữ tạm thời theo từng bảng. Khi truy cập bảng, PyIceberg hoặc Trino xác thực qua principal của Polaris rồi dùng credential được cấp để làm việc với MinIO, nhờ đó các workload không cần tài khoản MinIO dài hạn riêng. Trên Trino, catalog truy vấn chỉ đọc `lakehouse` được tách khỏi catalog xử lý `lakehouse_etl`, quy tắc SQL giới hạn quyền ghi của dbt vào hai tầng Silver và Gold, còn tài khoản bảo trì riêng chỉ được gọi các thủ tục bảng mà không có quyền ghi dòng hay xóa bảng.

Các bảng staging và Bronze được khởi tạo theo chuẩn Iceberg v2 sử dụng định dạng Parquet nén Zstandard. Iceberg quản lý tập tệp thuộc trạng thái bảng thông qua snapshot và manifest, trong đó mỗi commit cập nhật con trỏ metadata của **một bảng** một cách nguyên tử.[3] Cơ chế này cho phép thay thế toàn bộ dữ liệu Bronze của một bảng mà truy vấn không bị đọc phải trạng thái ghi đè dở dang, nhưng không cung cấp giao dịch nguyên tử cho nhiều bảng, nhiều commit hay toàn bộ DAG.

<a id="muc-4-5-2"></a>

### **4.5.2. Xử lý và chuyển đổi dữ liệu tại tầng Bronze và Silver**

Tầng Bronze lưu một phiên bản hiện hành cho mỗi khóa nguồn kèm thời điểm nạp và dấu xóa, thay vì giữ toàn bộ lịch sử biến đổi nghiệp vụ thành từng dòng riêng. Luồng init thay thế dữ liệu từng bảng bằng bản trích đã đối soát và giữ lại các dòng bị mất dưới dạng xóa mềm, còn lịch full daily ghi đè bảng danh mục nhưng giữ nguyên `_ingested_at` đối với các dòng không đổi. Luồng incremental thực hiện chèn hoặc cập nhật theo khóa, không ghi đè phiên bản đang có cursor mới hơn, bỏ qua dòng trùng cursor nếu nội dung giữ nguyên và có thể commit từng lô riêng lẻ.

Silver dùng dbt trên Trino để chuẩn hóa kiểu, đồng thời giữ khóa, dấu xóa và thời điểm nạp. UUID dạng chuỗi được chuyển sang nhị phân 16 byte. Silver danh mục được dựng lại, còn Silver giao dịch hợp nhất các dòng có `_ingested_at` lớn hơn watermark hiện có; init dựng lại toàn bộ. Test đối chiếu tập khóa hai chiều với Bronze, gồm cả khóa xóa mềm, không so từng giá trị cột.

<a id="muc-4-5-3"></a>

### **4.5.3. Xây dựng tầng Gold và các Data Mart phục vụ phân tích**

Tầng Gold gồm 7 dimension, 6 fact, 14 mart cùng 2 bộ dữ liệu tham chiếu cho lịch sự kiện và SLA giao hàng. Các bảng fact duy trì grain theo nghiệp vụ với một dòng cho mỗi đơn, dòng đơn, vận đơn, dòng trả, đánh giá hoặc tổ hợp ngày–vị trí–biến thể đối với tồn kho. Trong quá trình chạy, dbt hợp nhất bảng fact theo các khóa chịu tác động từ đầu vào còn dimension và mart được dựng lại trong nhánh phụ trách; với dữ liệu con bị xóa mềm, bảng fact có thể loại giá trị khỏi phép cộng nhưng vẫn giữ mốc nạp để nhận diện tác động của lần xóa.

Bảng `mart_orders_daily` tổng hợp theo ngày đặt và tính mọi trạng thái đơn, trong khi `mart_sales_daily` xác định ngày theo múi giờ Việt Nam dựa trên mốc muộn hơn giữa thời điểm hoàn tất và thời điểm đã thanh toán khi có đủ cả hai. Các khoản hoàn tiền thành công của đơn đã ghi nhận làm giảm doanh thu tại ngày hoàn và giá vốn của lượng hàng nhận lại được điều chỉnh tương ứng khi hoàn, do đó giá trị đặt hàng không thay thế cho doanh thu thuần. Số tồn hiện tại lấy theo số dư tại ngày nghiệp vụ của lần chạy thay vì cộng dồn qua nhiều ngày, và ngày chốt phân tích bám theo mốc lập lịch của lần nạp để phép tính giữ nguyên mốc ban đầu khi chạy lại cùng kỳ.

<a id="muc-4-5-4"></a>

### **4.5.4. Điều phối toàn diện Pipeline bằng Apache Airflow**

Trước hết, người vận hành chạy thủ công `lakehouse_oltp_init` theo trình tự tạo lược đồ, staging, đối soát, Bronze, Silver, Gold và bảo trì, đồng thời tạm dừng các DAG ghi cùng bảng và bảo đảm không còn lượt ghi nào đang chạy. Các tác vụ được tách theo từng bảng hoặc mô hình để dễ khoanh vùng điểm lỗi, trong khi các mô hình Gold chạy theo quan hệ phụ thuộc. Sau khi quy trình khởi tạo hoàn tất thành công, người vận hành chủ động bật `lakehouse_oltp_full_daily` và `lakehouse_oltp_incremental_daily`; cả hai DAG này đều chạy lúc 03:00 giờ Việt Nam và bật cơ chế catchup. Luồng full daily làm mới các bảng danh mục, seed và dimension tham chiếu. Luồng incremental có thể chạy độc lập các tầng staging, Bronze và Silver giao dịch, nhưng tầng Gold chỉ khởi chạy khi Silver giao dịch hoàn tất **và** sensor `wait_full_daily` xác nhận toàn bộ lượt chạy full daily cùng kỳ logic đã thành công. Sensor này không lấy lượt chạy xanh gần nhất của kỳ khác; nếu lượt chạy cùng kỳ gặp lỗi hoặc chờ quá hạn, Gold incremental sẽ bị chặn.

Sau bước Gold, tác vụ bảo trì lần lượt thực hiện gộp tệp nhỏ, hết hạn snapshot và dọn tệp mồ côi, trong đó bước gộp tệp không áp dụng cho staging và hai bước sau dùng ngưỡng lưu giữ bảy ngày. Khi tác vụ cuối của luồng incremental hoàn tất, hệ thống phát Asset `lakehouse_oltp_loaded` để kích lịch cho `lakehouse_oltp_sync`.[4] Vì đây chỉ là tín hiệu điều phối chứ không phải khóa liên DAG và mỗi DAG chỉ cho phép một run hoạt động tại một thời điểm, việc chạy bù nhiều kỳ có thể khiến sync của kỳ trước ghi đè vùng staging của incremental kỳ kế tiếp; do đó cần tạm dừng sync trong lúc catchup rồi kích thủ công một lần khi hoàn tất chạy bù.

<a id="hinh-4-1"></a>

![Danh sách năm DAG trong giao diện Airflow](../assets/report/screenshots/airflow-dags.png)

*Hình 4.1. Ảnh lịch sử của giao diện Airflow: run full daily ngày 29/11/2026 hiển thị thành công, run incremental cùng ngày hiển thị thất bại. Hình minh họa cách đọc trạng thái từng DAG, không xác nhận kết quả hiện tại hoặc nguyên nhân lỗi.*

<a id="muc-4-5-5"></a>

### **4.5.5. Kiểm soát chất lượng dữ liệu và khả năng chạy lại (idempotency)**

Cổng kiểm soát đầu tiên trong luồng init đặt sau bước staging và trước khi nạp dữ liệu vào Bronze. Hệ thống đối chiếu số dòng từng bản trích với nguồn tại cùng mốc cắt, so tổng tiền của đơn hàng, thanh toán và hoàn tiền, đồng thời kiểm tra sổ kho theo từng cặp vị trí–biến thể bằng cách so tổng biến động trước mốc với tồn hiện tại trừ tồn đầu và trừ biến động từ mốc cắt trở đi. Mọi chênh lệch được báo cáo chi tiết theo bảng và nếu có phép kiểm nào không đạt thì nhóm tác vụ nạp Bronze sẽ bị chặn; tuy nhiên, vì đây không phải snapshot chung cho toàn nguồn, các giao dịch phát sinh xen giữa hai lượt đọc vẫn có thể gây lệch đối soát và cần được điều tra.

Cổng kiểm soát kế tiếp là kiểm tra tập khóa giữa Bronze và Silver, có vai trò chặn các mô hình Gold phụ thuộc nếu thất bại. Nhóm kiểm tra trên Gold đánh giá tính duy nhất của khóa, phân bổ giảm giá, đối chiếu tổng đơn cùng tiền đơn từ Silver đến mart, so sánh doanh thu giữa các mart và đối chiếu tồn kho với ledger; tuy nhiên các sai lệch ở nhóm này chỉ cấu hình ở mức cảnh báo chứ không hoàn tác dữ liệu đã ghi. Do Gold được đọc trực tiếp qua Trino và không có cổng publish nguyên tử cho toàn bộ mart, người vận hành cần xem cảnh báo và đọc kiểm tra lại bảng đích như đối chiếu phạm vi ngày cùng tổng đơn giữa mart với fact và Silver, thay vì chỉ dựa vào trạng thái xanh của DAG.

Khi phát sinh lỗi cục bộ, người vận hành cần xác định đúng task gặp sự cố và khắc phục nguyên nhân trước khi dùng **Clear** cho task đó cùng các bước phụ thuộc cần chạy lại. Việc tránh nhân bản dữ liệu khi chạy lại dựa trên các cơ chế tạo lại bản trích ở staging, so khóa và cursor ở Bronze, dùng watermark ở Silver cùng fact và thay mới kết quả thay vì cộng dồn ở dimension cùng mart; các cơ chế này không bảo đảm dữ liệu nguồn vẫn giữ nguyên như lần đọc trước hay mọi bảng cùng lùi về trạng thái cũ khi một task lỗi. Trong trường hợp lỡ cửa sổ chạy, có cập nhật commit muộn hoặc dữ liệu giữa các tầng mất nhất quán, cần dùng luồng init theo runbook để đọc lại nguồn hiện còn và dựng lại các tầng, lưu ý rằng init không tái tạo chính xác mọi trạng thái quá khứ.

[Bảng 4.9](#bang-4-9) phân định rõ các cổng kiểm soát được thực thi tự động với những phép đối soát mà người vận hành cần tự kiểm tra trước khi đánh giá số liệu của một kỳ là đủ tin cậy.

<a id="muc-4-6"></a>

## **4.6. Xây dựng hệ thống Business Intelligence và phục vụ phân tích**

Tầng BI dùng chung dữ liệu Gold nhưng không quy mọi biểu đồ về cùng một cơ sở ngày. Cụ thể, số đơn phản ánh lượng đơn đặt trong kỳ, còn doanh thu phản ánh số tiền được ghi nhận trong kỳ; hai chỉ tiêu này có thể lệch xu hướng khi đơn đặt cuối tháng sang tháng sau mới hoàn tất và thanh toán. Trong khi đó, tồn kho là số dư tại một ngày chứ không phải lượng phát sinh cộng dồn qua các ngày. Các màn hình giữ nguyên những khác biệt này trong tiêu đề, phạm vi lọc và công thức tính chỉ tiêu.

<a id="muc-4-6-1"></a>

### **4.6.1. Kết nối Apache Trino và phân quyền truy vấn phân tích**

Superset gửi truy vấn qua HTTPS tới Trino bằng tài khoản phân tích chỉ đọc kèm bước kiểm tra chứng chỉ của máy chủ. Luồng đọc nghiệp vụ đi qua catalog Lakehouse tới 14 mart Gold, còn dashboard vận hành đọc thêm metadata Iceberg, danh mục bảng và thống kê Bronze. Do tài khoản kết nối BI không đảm nhiệm việc tạo bảng hay sửa dữ liệu, luồng ghi của công cụ biến đổi được tách biệt khỏi luồng phục vụ báo cáo; người xem cũng không cần biết địa chỉ object storage hay nắm giữ khóa truy cập MinIO.

Để đưa một chỉ tiêu lên màn hình, quy trình bắt đầu bằng việc chọn đầu ra có đúng cấp chi tiết, sau đó khai báo cột ngày nghiệp vụ, các trường nhóm/lọc và phép tổng hợp. Chẳng hạn, tỷ lệ giao đúng hạn được tính bằng tổng số vận đơn đúng hạn chia tổng số vận đơn đã giao sau lọc, thay vì lấy trung bình tỷ lệ của từng thành phố. Giá trị tiền tệ dùng đơn vị VND tại tầng dữ liệu và chỉ được quy đổi sang triệu VND trên giao diện đối với các chỉ tiêu gắn nhãn tương ứng. Trước khi cập nhật tài sản BI, đợt đồng bộ sẽ kiểm tra khả năng truy vấn của dataset. Trong vận hành thường ngày, dữ liệu tự cập nhật khi pipeline dựng lại đầu ra nên không cần tạo lại dashboard mỗi ngày; khi định nghĩa biểu đồ hoặc dataset thay đổi, quá trình đồng bộ chỉ cập nhật tài sản tương ứng và giữ nguyên URL dashboard đã có.

<a id="muc-4-6-2"></a>

### **4.6.2. Trực quan hóa dữ liệu với Apache Superset**

Hệ thống khai báo tám dashboard với 67 biểu đồ dựa trên 24 dataset có gắn biểu đồ. Trong thiết kế này, một dataset đóng vai trò là nguồn truy vấn biểu đồ chứ không tương đương một mart; chẳng hạn, cùng dữ liệu POS được trình bày qua góc nhìn toàn chuỗi và qua một dataset giới hạn phạm vi chi nhánh. Superset nhóm các biểu đồ thành từng tab theo câu hỏi phân tích, trong đó bộ lọc tích hợp chỉ tác động lên nhóm biểu đồ tương thích.[5]

<a id="bang-4-1"></a>

*Bảng 4.1. Các dashboard Superset và dữ liệu sử dụng*

| Dashboard | Số biểu đồ | Dữ liệu chính và độ chi tiết |
|---|---:|---|
| Doanh thu bán lẻ | 17 | Đơn theo ngày đặt; doanh thu theo ngày ghi nhận; chi tiết điểm bán, danh mục và sản phẩm |
| Tổng quan điều hành | 8 | Chỉ tiêu tháng, doanh thu theo thời gian/kênh/điểm bán và tồn ở ngày chốt |
| Vận hành đơn hàng | 7 | Vận đơn theo ngày kết thúc, tồn đọng theo ngày, hủy theo ngày đặt, đổi/trả theo ngày yêu cầu, tiền hoàn theo ngày hoàn |
| Tồn kho và bổ sung hàng | 8 | Số dư theo vị trí × SKU tại ngày chốt, và sức khỏe tồn theo ngày |
| Cửa hàng của tôi | 10 | POS theo ca giờ và nhân viên; tồn và tỷ lệ hết hàng theo chi nhánh được cấp |
| Bán hàng tại cửa hàng (POS) | 3 | Đơn đã ghi nhận theo cửa hàng × ngày × giờ × nhân viên |
| Khách hàng và marketing | 6 | Khách và cohort theo lần mua đầu; coupon theo đơn đặt; đánh giá theo ngày đánh giá |
| Vận hành nền tảng dữ liệu | 8 | Số bảng theo tầng, tình trạng tám bảng Bronze và metadata của 14 mart Gold |

Khi thiết lập mốc kết thúc lịch sử, các dashboard nghiệp vụ chỉ lấy dữ liệu đến hết ngày mốc đó nên dữ liệu do Console tạo sau mốc không làm thay đổi số liệu trên bộ báo cáo lịch sử. Riêng màn hình tồn kho dựng số dư tại đúng ngày mốc; bộ lọc ngày của biểu đồ lịch sử không làm thay đổi ngày chốt trên các thẻ tồn hiện tại. Các biểu đồ theo tuần được cấu hình loại bỏ tuần cuối chưa đủ ngày nhằm tránh so sánh tuần dở dang với tuần đầy đủ, còn dashboard vận hành nền tảng không áp dụng mốc lịch sử. Do đó, ảnh chụp ở các đợt chạy khác nhau chỉ minh họa giao diện của từng đợt tương ứng và không dùng để đối chiếu trực tiếp tổng tiền hay số đơn.

Các hình minh họa trong mục này được chụp trực tiếp từ Superset trên môi trường cô lập theo đúng định nghĩa dashboard của dự án. Trong môi trường thử nghiệm đó, Trino sử dụng catalog JDBC cô lập thay cho Polaris hay tài khoản môi trường chính để truy vấn bản sao bảng Iceberg chứa dữ liệu mô phỏng preset 1m, với mốc cuối của dashboard nghiệp vụ là 30/06/2026 (không áp dụng cho màn hình vận hành nền tảng). Mỗi hình chỉ thể hiện một tab hoặc khung nhìn đại diện chứ không bao gồm toàn bộ biểu đồ của dashboard. Vì vậy, kết quả chụp này xác minh khâu truy vấn và hiển thị, không phải lần chạy lại từ PostgreSQL hay phép kiểm chứng quyền catalog của môi trường gốc.

#### 4.6.2.1. Doanh thu bán lẻ

Tab Tổng quan đặt số đơn và giá trị đặt hàng cạnh doanh thu thuần và lợi nhuận gộp, trong đó biểu đồ đường nhóm số tiền theo tuần ghi nhận còn biểu đồ cột chồng trạng thái nhóm đơn theo tuần đặt. Biểu đồ cầu nối thể hiện rõ thứ tự cấu thành: giảm giá làm giảm doanh thu hàng hóa, hoàn tiền làm giảm doanh thu thuần, giá vốn làm giảm lợi nhuận gộp và phần giá vốn của hàng trả về làm tăng lợi nhuận gộp. Tab Điểm bán & danh mục phân tổ theo kênh, điểm bán và nhóm hàng, còn tab Chi tiết đi sâu theo tháng, sản phẩm và tiền hoàn. Bộ lọc danh mục chỉ tác động lên các biểu đồ có cấp dữ liệu sản phẩm do không thể chia giá trị của một đơn qua nhiều danh mục bằng cách nhân bản tổng đơn.

Trong Hình 4.2, thẻ doanh thu thuần hiển thị 893.331 triệu VND sau khi làm tròn. Dù thẻ giá trị đặt hàng có số liệu cao hơn, không thể lấy phần chênh lệch giữa hai thẻ này làm tiền hoàn vì hai chỉ tiêu dùng tập giao dịch, khoản mục và mốc thời gian khác nhau.

<a id="hinh-4-2"></a>

![Ảnh Superset Doanh thu bán lẻ, tab Tổng quan](../assets/report/screenshots/superset/retail-sales.png)

*Hình 4.2. Doanh thu bán lẻ, tab Tổng quan: các thẻ KPI, xu hướng tuần và cơ cấu trạng thái đơn trên dữ liệu mô phỏng 1m đến hết 30/06/2026.*

#### 4.6.2.2. Tổng quan điều hành

Màn hình Tổng quan điều hành đặt bốn KPI trên cùng một hàng gồm doanh thu thuần, lãi gộp, đơn đặt và giao đúng hạn toàn chuỗi; mỗi thẻ so sánh tháng gần nhất với tháng liền trước kèm dải xu hướng, đồng thời giữ nguyên ngày tính riêng của từng nghiệp vụ doanh thu, đơn hàng và giao vận. Người xem có thể dựa vào đường doanh thu và lãi gộp để xác định tuần biến động rồi đối chiếu phân tổ theo kênh hoặc điểm bán để khoanh vùng. Bộ lọc kênh và điểm bán không chuyển KPI giao đúng hạn toàn chuỗi thành số liệu của riêng một cửa hàng, còn thẻ tồn tại cửa hàng chỉ phản ánh số dư tại một ngày chốt nên không dùng để suy ra luồng nhập/xuất trong tháng.

<a id="hinh-4-3"></a>

![Ảnh Superset Tổng quan điều hành](../assets/report/screenshots/superset/retail-executive.png)

*Hình 4.3. Tổng quan điều hành: bốn thẻ tháng gần nhất và phân tích theo tuần, kênh, điểm bán. Thẻ giao đúng hạn tính trên toàn chuỗi.*

#### 4.6.2.3. Vận hành đơn hàng

Tab Giao vận tách số vận đơn đúng hạn, trễ và thất bại theo tuần kết thúc giao, sau đó so sánh tỷ lệ đúng hạn giữa các thành phố; vì mẫu số là số vận đơn giao thành công chứ không phải tổng mọi vận đơn, người xem cần đọc thêm nhóm thất bại trước khi đánh giá chất lượng. Tab Đơn tồn đọng tách riêng trạng thái chờ xuất kho và đang giao theo các nhóm tuổi 0–4 ngày, 5–8 ngày và từ 9 ngày, trong đó mỗi giá trị tuần là số tồn bình quân mỗi ngày trong tập dữ liệu đã lọc chứ không phải số đơn duy nhất đi qua tuần đó. Tab Hủy & đổi trả phân tích lý do hủy và sản phẩm có yêu cầu trả/đổi bên cạnh tiền hoàn đã thành công, lưu ý rằng yêu cầu đổi/trả chưa xử lý không mặc nhiên trở thành tiền hoàn.

<a id="hinh-4-4"></a>

![Ảnh Superset Vận hành đơn hàng, tab Giao vận](../assets/report/screenshots/superset/retail-operations.png)

*Hình 4.4. Vận hành đơn hàng, tab Giao vận: số vận đơn theo kết quả từng tuần và tỷ lệ đúng hạn theo thành phố.*

#### 4.6.2.4. Tồn kho và bổ sung hàng

Tab Tồn hiện tại hiển thị giá trị tồn toàn mạng, phần tại cửa hàng, số SKU cần bổ sung và tỷ lệ hết hàng. Người dùng có thể lọc theo vị trí, danh mục, trạng thái; treemap phân bổ giá trị tồn theo vị trí và danh mục. Ở cấp vị trí × SKU, số ngày đủ bán bằng tồn cuối ngày chia mức bán bình quân mỗi ngày trong 28 ngày gần nhất. Tồn bằng 0 bị đánh dấu hết hàng; còn tồn với độ phủ không quá 14 ngày thuộc nhóm cần bổ sung. Nếu không có lượng bán trong cửa sổ, độ phủ để không xác định, không thay bằng 0 ngày. Tab Chi tiết tồn kho lưu lượng tồn, ngày chốt và độ phủ giúp xác định SKU và vị trí cần kiểm tra trước; đây chỉ là gợi ý ưu tiên theo dữ liệu hiện có, không tự phát lệnh nhập hàng.

<a id="hinh-4-5"></a>

![Ảnh Superset Tồn kho và bổ sung hàng, tab Tồn hiện tại](../assets/report/screenshots/superset/retail-inventory.png)

*Hình 4.5. Tồn kho và bổ sung hàng, tab Tồn hiện tại: giá trị tồn, cơ cấu theo vị trí × danh mục và danh sách vị trí cần xem xét bổ sung.*

#### 4.6.2.5. Cửa hàng của tôi

Trên màn hình Cửa hàng của tôi, quản lý chi nhánh xem được tên chi nhánh, ngày chốt, thẻ số đơn/doanh thu POS, giá trị tồn và tỷ lệ hết hàng. Biểu đồ nhiệt bố trí giờ bán và nhân viên trên hai trục với mã màu theo số đơn giúp phát hiện các khung giờ cần xem lại khi phân ca, nhưng số đơn chưa chuẩn hóa theo số giờ làm này không phải điểm năng suất cá nhân. Tab Cần bổ sung tổng hợp các SKU đủ điều kiện vào một bảng theo từng chi nhánh; phạm vi chi nhánh do RLS áp dụng ngay khi truy vấn chứ không phụ thuộc bộ lọc giao diện, còn ngày của biểu đồ POS và ngày chốt tồn được trình bày tách biệt.

<a id="hinh-4-6"></a>

![Ảnh Superset Cửa hàng của tôi, phạm vi một chi nhánh](../assets/report/screenshots/superset/retail-my_store.png)

*Hình 4.6. Cửa hàng của tôi, tab Bán hàng & Tổng quan: tài khoản thử được giới hạn ở D&K Hồ Chí Minh 1; ảnh dừng trước vùng biểu đồ hiện tên nhân viên.*

#### 4.6.2.6. Bán hàng tại cửa hàng (POS)

Màn hình Bán hàng tại cửa hàng (POS) phục vụ so sánh hoạt động POS giữa các điểm bán thông qua đường xu hướng doanh thu theo tháng, biểu đồ nhiệt số đơn theo giờ Việt Nam và chi nhánh, cùng bảng xếp hạng nhân viên theo doanh thu. Việc chọn trước một hoặc nhiều cửa hàng sẽ thu hẹp danh sách nhân viên ở bộ lọc phụ thuộc, giúp người xem đi từ tháng biến động doanh thu đến khung giờ và nhóm nhân viên tương ứng. Các chuỗi dữ liệu theo tháng không bao gồm đơn online, còn bảng xếp hạng chỉ đo tổng doanh thu POS trong tập đã lọc mà không hiệu chỉnh theo mặt bằng, thời lượng làm việc hay lưu lượng khách.

<a id="hinh-4-7"></a>

![Ảnh Superset Bán hàng tại cửa hàng POS](../assets/report/screenshots/superset/retail-pos.png)

*Hình 4.7. Bán hàng tại cửa hàng (POS): doanh thu theo tháng và điểm bán, số đơn theo giờ và cửa hàng. Khung chụp không hiện tên nhân viên.*

#### 4.6.2.7. Khách hàng và marketing

Tab Cohort phân nhóm khách hàng theo tháng mua đầu, trong đó ô tháng tương đối lấy số khách hoạt động tại tháng đó chia cho số khách tháng 0 của cùng nhóm, còn thẻ mua lặp lại thể hiện tỷ trọng khách có từ hai đơn ghi nhận trong nhóm ngày mua đầu đang xem; hai chỉ số này trả lời hai câu hỏi riêng biệt là khách có quay lại hay không và họ hoạt động vào tháng thứ mấy. Tab Coupon đối chiếu giá trị giảm trên đơn ghi nhận với phần gắn vào đơn đã hủy nhằm tránh đánh đồng coupon nhập lúc đặt với mức giảm thực hiện. Tab Đánh giá phân tổ theo số sao, sản phẩm và tình trạng giao, trong đó chênh lệch số sao giữa các nhóm giao hàng chỉ mang tính mô tả trên tập đánh giá chứ không chứng minh giao trễ là nguyên nhân duy nhất.

<a id="hinh-4-8"></a>

![Ảnh Superset Khách hàng và marketing, tab Cohort](../assets/report/screenshots/superset/retail-customers.png)

*Hình 4.8. Khách hàng và marketing, tab Cohort: tỷ lệ mua lặp lại và tỷ lệ hoạt động theo tháng kể từ lần mua đầu.*

#### 4.6.2.8. Vận hành nền tảng dữ liệu

Tab Tổng quan đối chiếu số lượng bảng tại bốn tầng Staging, Bronze, Silver, Gold cùng số dòng còn hiệu lực và số dòng xóa mềm ở tám bảng Bronze chính. Tab Danh sách mart Gold liệt kê các mart hiện có nên chỉ tiêu số mart chỉ đếm sự hiện diện chứ không chứng minh mart đã cập nhật đúng kỳ; để kiểm tra độ mới, tab độ mới Gold đọc thời điểm commit Iceberg gần nhất của từng mart còn tab Chi tiết Bronze hiển thị thời điểm nạp cuối theo từng bảng tính theo giờ Việt Nam. Khi điều tra tình trạng chậm cập nhật, người vận hành cần đối chiếu cả hai mốc thời gian này với lần chạy Airflow vì việc có snapshot mới không đồng nghĩa mọi dữ liệu nghiệp vụ đã qua đối soát, và số dòng đánh dấu xóa mềm cũng không phải số tệp đã xóa khỏi MinIO.

<a id="hinh-4-9"></a>

![Ảnh Superset Vận hành nền tảng dữ liệu, tab Tổng quan](../assets/report/screenshots/superset/retail-platform_ops.png)

*Hình 4.9. Vận hành nền tảng dữ liệu, tab Tổng quan: số bảng theo tầng, số dòng Bronze hiệu lực và số mart Gold hiện diện trong bản sao.*

<a id="muc-4-6-3"></a>

### **4.6.3. Kiểm soát phân quyền truy cập dữ liệu phân tích**

Tài khoản nguồn đang hoạt động được ánh xạ sang tài khoản Superset thông qua định danh công khai. Vai trò BI quy định các dashboard được phép mở — chẳng hạn quản lý bán hàng xem Doanh thu bán lẻ và POS, còn quản lý vận hành xem Vận hành đơn hàng — riêng quản lý chi nhánh cần được gán thêm vai trò phạm vi tương ứng với chi nhánh phụ trách. Cơ chế phân quyền theo vai trò và lọc ở cấp dòng (RLS) trên Superset giải quyết hai lớp kiểm soát khác nhau.[6]

<a id="bang-4-2"></a>

*Bảng 4.2. Quyền xem dashboard theo vai trò*

| Nhóm quyền | Dashboard nghiệp vụ hoặc vận hành được cấp |
|---|---|
| Quản trị BI | Cả tám dashboard |
| Quản lý bán hàng | Doanh thu bán lẻ, Bán hàng tại cửa hàng (POS) |
| Quản lý vận hành | Vận hành đơn hàng |
| Quản lý tồn kho | Tồn kho và bổ sung hàng |
| Quản lý cửa hàng | Cửa hàng của tôi, giới hạn đúng chi nhánh |
| Quản lý marketing | Khách hàng và marketing |
| Quản trị hệ thống BI | Vận hành nền tảng dữ liệu |

Các dataset POS, tồn tại cửa hàng và sức khỏe tồn phục vụ chi nhánh đều chứa khóa cửa hàng để hệ thống áp điều kiện RLS vào truy vấn. Nếu tài khoản có vai trò quản lý cửa hàng nhưng thiếu vai trò phạm vi, người dùng vẫn mở được dashboard nhưng không nhận được dữ liệu chi nhánh, trong khi quản trị BI không chịu bộ lọc mặc định này. Khi tài khoản nguồn thay đổi cửa hàng phụ trách hoặc bị vô hiệu hóa, quyền BI đang quản lý sẽ được thay đổi hoặc thu hồi ở lần đồng bộ kế tiếp.

**Kiểm chứng trên hai tài khoản.** Ngày 04/12/2026, hai tài khoản thử nghiệm được ánh xạ từ PostgreSQL và cấp vai trò qua quy trình đồng bộ của dự án, sau đó cùng đăng nhập vào URL **Cửa hàng của tôi** trên Superset 6.1.0 để truy vấn bản sao Gold của tập mô phỏng 1m chốt ngày 30/06/2026 qua Trino. Kết quả hiển thị cho thấy quản lý A chỉ thấy D&K Hồ Chí Minh 1 còn quản lý B chỉ thấy D&K Hồ Chí Minh 2; dù hai chi nhánh đều có 37.412 đơn POS khiến số đơn riêng lẻ chưa đủ phân biệt phạm vi, doanh thu POS lần lượt là 34.456.130.000 và 34.253.940.000 VND cùng giá trị tồn lần lượt là 2.188.577.560 và 2.140.871.398 VND. Số liệu trả về cho từng tài khoản khớp với kết quả truy vấn trực tiếp trên Trino, còn ảnh minh họa làm tròn số tiền theo triệu VND.

<a id="hinh-4-10"></a>

![Tài khoản quản lý A nhìn thấy D&K Hồ Chí Minh 1 trên dashboard Cửa hàng của tôi](../assets/report/screenshots/superset/retail-my-store-rls-a.png)

*Hình 4.10. Kiểm chứng RLS: tài khoản quản lý A chỉ thấy D&K Hồ Chí Minh 1.*

<a id="hinh-4-11"></a>

![Tài khoản quản lý B nhìn thấy D&K Hồ Chí Minh 2 trên cùng dashboard](../assets/report/screenshots/superset/retail-my-store-rls-b.png)

*Hình 4.11. Kiểm chứng RLS: tài khoản quản lý B mở cùng dashboard nhưng chỉ thấy D&K Hồ Chí Minh 2.*

**Kiểm tra giới hạn và thu hồi.** Khi gửi yêu cầu dữ liệu biểu đồ kèm điều kiện chọn chi nhánh còn lại, cả hai tài khoản đều nhận về tập rỗng, cho thấy bộ lọc giao diện không thay đổi điều kiện RLS. Với URL **Tổng quan điều hành**, hai tài khoản quản lý nhận mã HTTP 404 và yêu cầu dữ liệu của biểu đồ thử nghiệm trả về HTTP 403, trong khi tài khoản quản trị đối chứng vẫn đọc được dashboard qua API. Một tài khoản thử có vai trò quản lý nhưng thiếu quyền phạm vi vẫn mở được **Cửa hàng của tôi**, song bảng chi nhánh không có dòng và bốn KPI đều trống giá trị. Cuối cùng, khi giữ nguyên phiên đăng nhập của A, chuyển chi nhánh nguồn từ 1 sang 2 rồi chạy đồng bộ, truy vấn mới chỉ trả về chi nhánh 2; sau khi vô hiệu hóa tài khoản nguồn và đồng bộ lại, phiên đó không còn mở được dashboard và API dữ liệu biểu đồ trả về HTTP 403.

Phép thử chỉ xác nhận các kịch bản nêu trên trong môi trường cô lập, chứ không nghiệm thu toàn bộ vai trò, quyền xuất dữ liệu hay khả năng thu hồi bản dữ liệu đã tải xuống. Bộ minh chứng lưu lại kết quả theo từng tài khoản cùng các truy vấn Trino độc lập dùng để đối chiếu số liệu theo chi nhánh được phép xem.

**Truy vấn trực tiếp bằng SQL Lab.** Người phân tích toàn chuỗi có thể được cấp thêm quyền mở trình soạn SQL trong Superset, sử dụng kết nối riêng biệt với dashboard để Trino xác thực một tài khoản chỉ đọc giới hạn ở hai mart tổng hợp đơn hàng và doanh thu. Do bộ lọc thời gian và RLS của dashboard không áp dụng cho câu SQL tự nhập, người viết truy vấn phải tự xác định điều kiện thời gian; quyền này cũng không cấp cho quản lý cửa hàng hay tài khoản gắn chi nhánh. Trong môi trường thử nghiệm, tài khoản phân tích nhập và chạy được câu `SELECT` trực tiếp trên giao diện, còn trên stack chính, lần kiểm ngày 04/12/2026 xác nhận kết nối được cấp đã truy vấn có dữ liệu trên cả hai mart trong khi yêu cầu đọc bảng giao dịch thô bị Trino từ chối.

<a id="muc-4-7"></a>

## **4.7. Xây dựng dữ liệu mô phỏng phục vụ trình diễn và kiểm thử**

<a id="muc-4-7-1"></a>

### **4.7.1. Mục đích và phương pháp phân tích dữ liệu khám phá (EDA)**

Bộ dữ liệu tạo bằng cách rải đều đơn theo ngày và chọn đều sản phẩm có thể dùng để thử kết nối, nhưng khó kiểm tra các tình huống quan trọng như số đơn tăng đột biến trong đợt khuyến mại, một nhóm nhỏ sản phẩm chiếm phần lớn lượng bán, khách quay lại sau khoảng thời gian ngắn, hoặc đơn đã đặt nhưng chưa đủ điều kiện ghi nhận doanh thu tại ngày chốt. Do đó, EDA nhằm chọn lọc những đặc điểm cần tái hiện để dữ liệu thử bộc lộ các tình huống này, chứ không nhằm ước lượng nhu cầu toàn thị trường thời trang Việt Nam.

Quy trình gồm ba bước: trước hết chọn đơn vị quan sát phù hợp — khách đã mua cho tần suất đặt, hai lần mua liền nhau của cùng một khách cho khoảng cách mua lại, sản phẩm cho độ tập trung nhu cầu và đơn có kết quả giao cho phân tích đánh giá; tiếp theo, đối chiếu phân phối quan sát với một mô hình ít tham số hoặc dùng trực tiếp bảng tần suất nếu quan hệ khó biểu diễn bằng công thức; cuối cùng, chuyển các kết quả phù hợp thành tham số và kiểm lại trên dữ liệu sinh. Việc chỉ khớp giá trị trung bình là chưa đủ, nên phép kiểm cần xem xét thêm tỷ lệ khách mua một lần, nhóm mua lại trong 30 ngày hoặc tỷ trọng số lượng của nhóm sản phẩm bán chạy.

Khi diễn giải tham số, cần phân biệt ba mức căn cứ: số đo trên mẫu công khai (`measured`), giả định khi chuyển số đo sang cửa hàng mô phỏng (`transfer`) và quyết định kịch bản không có số đo trực tiếp (`assumption`). Một tham số đo chính xác trên H&M hoặc Olist không mặc nhiên đúng cho nhà bán lẻ Việt Nam. Các số liệu EDA dưới đây được lấy từ kết quả phân tích đã lưu, không phải lần đo mới trên hệ thống của đề tài.

<a id="muc-4-7-2"></a>

### **4.7.2. Các tập dữ liệu thực nghiệm và nguồn khảo sát đối chiếu**

**H&M, kênh online năm 2019.** Trong tập dữ liệu này, mỗi dòng biểu diễn một đơn vị hàng đã bán.[7] Do thiếu mã đơn, quá trình phân tích gom 11.397.400 dòng thành 2.682.063 nhóm khách–ngày, đồng thời gom các biến thể màu cùng gốc sản phẩm về cấp sản phẩm khi đo cơ cấu giỏ. Cách gom này giúp ước lượng tần suất mua và số sản phẩm trong giỏ, nhưng có thể gộp hai lần mua trong cùng một ngày thành một. Giá trong nguồn dùng thang chuẩn hóa nên không quy đổi sang VND để đặt giá cho cửa hàng mô phỏng.

**Olist, Brazil, năm 2017.** Tập dữ liệu có sẵn mã đơn và mốc thời gian, cho phép đối chiếu lịch đặt theo ngày và giờ mà không cần suy đơn từ nhóm khách–ngày.[8] Sau khi lọc năm phân tích, tập lịch đặt còn 45.101 đơn. Riêng phép phân tích số sao chỉ giữ lại các đơn đã giao và có đánh giá để so sánh thời điểm giao thực tế với ngày dự kiến; do hai phép đo có điều kiện lọc khác nhau, không được dùng số đơn của tập lịch làm mẫu số cho bảng điểm đánh giá. Ngoài ra, Olist là dữ liệu sàn tại Brazil, không phải mẫu cửa hàng thời trang một thương hiệu ở Việt Nam.

**Nguồn đối chiếu trong nước.** Khảo sát PwC về kênh mua sắm và báo cáo Ipsos về mua sắm trước Tết chỉ dùng để giải thích bối cảnh, không dùng để hiệu chỉnh xác suất đặt đơn.[9][10] Các khoảng thời gian giao theo vùng được chọn từ bảng GHTK Express mà tài liệu phân tích gốc ghi hiệu lực ngày 10/11/2026 (Hình 4.18). Bản hiện hiển thị trên trang GHTK có hiệu lực từ 12 giờ ngày 04/12/2026 và giữ cùng các khoảng ngày của những vùng được dùng trong mô phỏng.[11] Công bố của GHN chỉ dùng để đối chiếu, không dùng để đặt tham số. Đây đều là thời gian do hãng công bố, không phải phép đo trên vận đơn của đồ án.[12]

<a id="muc-4-7-3"></a>

### **4.7.3. Phân tích chi tiết các quy luật hành vi mua hàng OLTP (R01 – R07)**

Các Hình 4.12–4.17 trình bày kết quả EDA trên mẫu tham chiếu H&M và Olist, không phải kết quả đối soát dữ liệu sinh trên preset 1m. Hình 4.18 trình bày tham số thời gian giao dùng trong bộ sinh.

#### R01. Số đơn trên mỗi khách có mua

Phân tích đếm số nhóm khách–ngày cho từng khách đã mua và loại người chưa mua khỏi mẫu. Trên tập H&M 12 tháng, có 42,0% khách chỉ mua đúng một lần. Khi khớp trên cùng tập dữ liệu, phân phối log-series có sai lệch lớn nhất khoảng 1,1 điểm phần trăm giữa các nhóm số đơn, thấp hơn mức 30,7 điểm phần trăm của phân phối Poisson vốn giả định mọi khách có cùng cường độ mua. Vì vậy, bộ sinh chọn log-series để giữ đồng thời nhóm mua một lần chiếm tỷ trọng lớn và nhóm mua nhiều lần nhỏ hơn, thay vì ấn định trước tỷ trọng cho từng nhóm khách.

Tham số được biểu diễn theo công thức θ = T/(α + T), trong đó T là độ dài lịch sử tính theo năm và α = 0,1141 năm được ước lượng từ cửa sổ sáu tháng. Khi áp sang cửa sổ 12 tháng, mô hình dự báo tỷ lệ mua một lần là 39,4% so với mức quan sát 42,0%; phép so sánh này nhằm kiểm tra khả năng dùng chung tham số cho độ dài lịch sử khác nhau, không phải kiểm định trên một nhà bán lẻ độc lập. Với cơ chế này, tổng số đơn online là hệ quả từ số khách có mua và tần suất lấy mẫu, không phải chỉ tiêu ép tạo cho đủ.

<a id="hinh-4-12"></a>

![Tỷ lệ khách theo số lần mua trên kênh online H&M năm 2019, cùng hai đường Log-series và Poisson](../assets/report/eda-online-orders-per-customer.png)

*Hình 4.12. Phân phối số lần mua H&M kênh online năm 2019 so với Log-series và Poisson. Mẫu chỉ gồm khách có mua; do dữ liệu không có mã đơn hàng, mỗi nhóm khách–ngày được dùng để xấp xỉ một lần mua. Trục ngang là số lần mua trên mỗi khách, trục đứng là tỷ lệ phần trăm khách.*

Đường Log-series bám sát các cột quan sát H&M hơn đường Poisson đối chứng, đặc biệt ở nhóm khách chỉ mua một lần.

#### R02. Khoảng cách giữa hai lần mua liên tiếp

Ở nhóm khách có đúng hai đơn, khoảng cách trung bình quan sát được vào khoảng 90 ngày, ngắn hơn mức xấp xỉ 122 ngày nếu đặt hai mốc ngẫu nhiên trên cả năm; do đó, cách rải đều dễ khiến khách mua ít lần trông như hoạt động trải suốt kỳ. Để khắc phục, mô hình dùng phân phối mũ với giá trị trung bình T(1 − c/k)/(k + 1), trong đó T tính bằng ngày, k là số đơn của khách và c = 0,518. Thành phần hiệu chỉnh này làm giảm khoảng cách mạnh hơn khi k nhỏ và giảm dần tác động khi khách có nhiều đơn.

Bên cạnh giá trị trung bình, phân tích còn kiểm tra tỷ lệ khoảng cách không quá 30 ngày. Ở nhóm hai đơn, dữ liệu gốc đạt 33,7%, trong khi mô hình đạt 28,3% — gần với thực tế hơn mức 21,9% của cách rải đều. Tuy vậy, mô hình vẫn thấp hơn quan sát 5,4 điểm phần trăm ở nhóm này, nên không thể dùng dữ liệu sinh để kết luận về tỷ lệ quay lại sớm của khách thật. Khi sinh dữ liệu, các khoảng cách được đặt lên trục thời gian có trọng số theo R05 trước khi ánh xạ sang ngày lịch, nên khoảng cách theo ngày cuối cùng còn chịu tác động của lịch khuyến mại và giới hạn kỳ.

<a id="hinh-4-13"></a>

![Khoảng cách trung bình giữa hai lần mua liên tiếp trên dữ liệu H&M, so với cách rải đều và mô hình hiệu chỉnh.](../assets/report/eda-repeat-purchase-interval.png)

*Hình 4.13. Khoảng cách giữa hai lần mua trên dữ liệu H&M 2019. Với mỗi nhóm khách có cùng số lần mua, biểu đồ đối chiếu khoảng cách trung bình quan sát được với cách rải đều cả năm và mô hình hiệu chỉnh. Trục tung tính bằng ngày trên thang log.*

#### R03. Mức độ tập trung nhu cầu theo sản phẩm

Khi ước lượng độ lệch trên thang log, phân tích chỉ xét các sản phẩm có bán trong cả 12 tháng nhằm tránh đánh đồng hàng bày bán ngắn ngày với hàng ít người mua. Trọng số nhu cầu của từng sản phẩm được lấy từ phân phối log-normal với μ = 0, σ = 1,35 rồi nhân với hệ số nhóm hàng. Trong thiết kế này, tỷ trọng sản phẩm theo nhóm dùng để phân chia danh mục, còn hệ số nhu cầu dùng để điều chỉnh xác suất sản phẩm được chọn; hai tham số đảm nhiệm vai trò tách biệt.

Khi so sánh trên danh mục mẫu 200 sản phẩm, nhóm 10% bán chạy nhất chiếm 54,5% tổng lượng bán ở mẫu H&M và 51,6% trong mô hình. Kết quả cho thấy mô hình tái hiện được mức độ tập trung nhu cầu, dù vẫn phân tán hơn mẫu gốc. Việc ánh xạ nhóm hàng H&M sang danh mục cửa hàng là một giả định, nên không dùng các tỷ trọng này để dự báo doanh số theo danh mục tại Việt Nam.

<a id="hinh-4-14"></a>

![Hai biểu đồ lượng bán trên thang log: toàn bộ sản phẩm ở bên trái và nhóm có bán ở cả 12 tháng ở bên phải, kèm đường phân phối chuẩn.](../assets/report/eda-product-demand-distribution.png)

*Hình 4.14. Phân phối log lượng bán sản phẩm H&M 2019. Cả hai biểu đồ dùng log tự nhiên của lượng bán trên trục ngang. Biểu đồ trái đếm sản phẩm theo khoảng giá trị; biểu đồ phải biểu diễn mật độ của nhóm có bán ở cả 12 tháng, kèm đường phân phối chuẩn khớp với nhóm này.*

#### R04. Cấu trúc giỏ hàng

Bộ sinh tách giỏ hàng thành ba đại lượng: số sản phẩm phân biệt trong đơn, số biến thể chọn cho mỗi sản phẩm và số đơn vị mua trên mỗi biến thể. Mẫu H&M ghi nhận trung bình 3,37 sản phẩm trên mỗi nhóm khách–ngày, tương ứng xấp xỉ phân phối hình học với p = 0,296. Hai đại lượng còn lại sử dụng bảng tần suất theo các nhóm 1, 2 và từ 3 trở lên; trong mẫu, khoảng 92,1% trường hợp chỉ chọn một biến thể cho mỗi sản phẩm và 86,9% trường hợp ở cấp biến thể chỉ mua một đơn vị.

Việc chọn H&M thay cho Olist để mô phỏng giỏ hàng của một cửa hàng thời trang dùng chung danh mục là một giả định chuyển nguồn, trong đó cách gộp theo ngày có thể làm giỏ hàng lớn hơn một đơn thực tế. Khi lấy mẫu, bộ sinh chọn sản phẩm theo trọng số R03 và không lặp lại sản phẩm trong cùng một giỏ, sau đó mới chọn từ các biến thể hiện có của sản phẩm và gán số lượng. Nhờ vậy, nếu giỏ gồm một mẫu áo với hai biến thể màu, hệ thống vẫn tính là một sản phẩm nhưng tạo ra hai dòng hàng để đối soát.

<a id="hinh-4-15"></a>

![Tỷ lệ nhóm khách–ngày theo số sản phẩm phân biệt trên dữ liệu H&M, đối chiếu với phân phối hình học.](../assets/report/eda-basket-size-distribution.png)

*Hình 4.15. Số sản phẩm phân biệt mỗi nhóm khách–ngày H&M 2019. Các cột là tỷ lệ quan sát đối với nhóm có từ 1 đến 7 sản phẩm phân biệt; đường nối biểu diễn tỷ lệ tương ứng theo phân phối hình học. Hình không đếm số biến thể hay tổng số đơn vị hàng.*

#### R05. Lịch đặt hàng và đợt khuyến mại

Chỉ số đợt sale được tính bằng tỷ số giữa số đơn ngày sự kiện và trung vị số đơn ngày trong 28 ngày liền trước; riêng Black Friday đạt hệ số 5,55 ở H&M và 7,24 ở Olist. Cấu hình bộ sinh đặt hệ số ngày sale là 6,39 và giảm xuống 2,6 cho ba ngày kế tiếp. Do hai nguồn dữ liệu không thống nhất về mẫu hình theo thứ trong tuần, bộ sinh không áp hệ số riêng theo thứ; phân bố theo giờ được lấy từ Olist cho hai nhóm ngày thường và ngày sale, rồi áp dụng cho các dịp 11/11, Black Friday và 12/12 trong kịch bản như một quyết định chuyển nguồn.

Hệ số sale đóng vai trò là trọng số phân bổ đơn lên ngày lịch, chứ không phải phép nhân làm tăng số khách hay bảo đảm đúng số đơn ngày sale. Khi tổng lượng đơn đã được xác định từ R01, việc tăng trọng số ở một ngày chỉ dồn tỷ phần lớn hơn của tổng đó vào ngày tương ứng. Do ngày đặt còn bị ràng buộc đồng thời bởi lịch và khoảng cách mua lại, phép kiểm cần đo số đơn sinh thực tế thay vì giả định đầu ra luôn khớp đúng hệ số đầu vào.

<a id="hinh-4-16"></a>

![Hai đường tỷ lệ đơn theo giờ địa phương trên dữ liệu Olist: Black Friday và các ngày còn lại.](../assets/report/eda-hourly-order-pattern.png)

*Hình 4.16. Tỷ lệ đơn theo giờ địa phương trên dữ liệu Olist 2017. Mỗi đường dùng tổng số đơn của nhóm tương ứng làm mẫu số: nhóm Black Friday và nhóm các ngày còn lại (nhãn “ngày thường”). Hình thể hiện cách đơn phân bố theo giờ, không thể hiện số đơn tuyệt đối hay mức tăng của cả ngày.*

#### R06. Mức đánh giá theo tình trạng giao

Phép đo trên 43.098 đơn Olist đã giao và có đánh giá ghi nhận tỷ lệ trễ khoảng 5,5%. Tỷ lệ đạt 5 sao giảm dần theo độ trễ: 61,6% ở nhóm đúng hẹn, 32,8% ở nhóm trễ 1–3 ngày, 17,4% ở nhóm trễ 4–7 ngày và 8,4% ở nhóm trễ từ tám ngày. Vì vậy, bộ sinh dùng bảng xác suất 1–5 sao riêng cho từng nhóm thay vì gán một mức điểm cố định cho mọi đơn trễ.

Cần tách biệt xác suất khách viết đánh giá với phân bố số sao khi đã có đánh giá: xác suất viết đánh giá là giả định kịch bản, còn bảng điểm theo độ trễ được rút từ nhóm đơn đã giao và có phản hồi. Do mẫu không bao phủ mọi trường hợp mua, quan sát này không chứng minh giao trễ là nguyên nhân duy nhất gây điểm thấp; đồng thời, nhóm trễ do bộ sinh lấy mẫu cũng không thay thế phép tính SLA ở tầng Gold.

<a id="hinh-4-17"></a>

![Ảnh chụp bảng tỷ lệ đánh giá từ 1 đến 5 sao của các đơn đã giao và có đánh giá, chia theo bốn nhóm độ trễ.](../assets/report/eda-delivery-delay-ratings-notebook.png)

*Hình 4.17. Phân phối điểm đánh giá 1–5 sao theo nhóm trễ trên dữ liệu Olist 2017. Ảnh chụp phần hiển thị của bảng kết quả EDA đã lưu. Tỷ lệ được tính riêng theo từng nhóm, chỉ trên các đơn đã giao và có đánh giá.*

#### R07. Ngày lấy hàng và thời gian giao theo vùng

Mô hình không lấy số ngày giao quan sát ở Brazil để áp cho thời gian giao tại Việt Nam. Với kho trung tâm ở TP.HCM, bộ sinh xác định ngày lấy hàng theo giờ bàn giao nội bộ: trước 10 giờ 30 lấy trong ngày, từ 10 giờ 30 trở đi lấy vào ngày kế tiếp. Sau đó, số ngày giao được lấy đều trong khoảng theo vùng nhận: TP.HCM 1–2, Bình Dương/Cần Thơ 2–4, Hà Nội 3–4 và Đà Nẵng/Hải Phòng 4–6 ngày; riêng các đơn rơi vào nhóm trễ ở R06 được cộng thêm số ngày trễ mô phỏng. Các khoảng cơ sở dựa trên công bố dịch vụ, còn giả định phân bố đều trong từng khoảng là lựa chọn thiết kế của đề tài.[11]

Bộ sinh dùng mốc bàn giao và ngày lấy hàng để tạo thời gian giao, trong khi chỉ tiêu giao đúng hạn trên dashboard lại tính từ ngày đặt và SLA của thành phố nhận. Do đó, khi phân tích vận đơn, cần tính lại KPI từ các mốc ngày lưu ở nguồn thay vì dùng nhãn nhóm trễ của bộ sinh làm kết quả báo cáo.

<a id="hinh-4-18"></a>

![Ảnh chụp quy tắc xác định ngày lấy hàng theo mốc 10 giờ 30 và bảng bốn khoảng thời gian giao theo vùng, tính từ lúc lấy hàng.](../assets/report/eda-delivery-windows-notebook.png)

*Hình 4.18. Khoảng thời gian giao theo vùng dùng để cấu hình bộ sinh. Ảnh chụp phần thuyết minh tham số: thời gian giao tính từ lúc lấy hàng, không phải số đo trên vận đơn thực tế hay KPI giao đúng hạn. Số hiệu trích dẫn trong ảnh thuộc tài liệu phân tích gốc.*

<a id="muc-4-7-4"></a>

### **4.7.4. Tham số kịch bản và giới hạn chuyển nguồn**

Một số tham số phải tự thiết lập do các tập dữ liệu công khai không phản ánh đúng bối cảnh đồ án, gồm mức giá VND, cơ cấu phương thức thanh toán, xác suất COD thất bại, hủy đơn, trả hàng, dùng coupon và các tham số POS như giờ mở cửa hay tỷ lệ khách vãng lai. Các giá trị này nhằm tạo đủ tình huống kiểm thử nghiệp vụ chứ không phải tỷ lệ ước lượng từ khách hàng của đề tài; việc tách bạch chúng với R01–R07 giúp phân biệt chỉ tiêu đang kiểm chứng cơ chế xử lý với chỉ tiêu mô phỏng theo phân bố đo được từ nguồn khác.

Khi kiểm thử, cần thay đổi từng nhóm tham số trong khi giữ cố định các nhóm còn lại và seed: ví dụ, tăng trọng số ngày sale để kiểm tra mart theo ngày không đếm trùng, hoặc thay đổi tỷ lệ hủy để xác nhận tổng đơn đặt vẫn tính cả đơn hủy nhưng doanh thu không bị ghi nhận sai. Để áp dụng các quy luật này cho quyết định kinh doanh thực tế, cần hiệu chỉnh và đánh giá lại trên một tập giao dịch Việt Nam độc lập có quyền sử dụng hợp lệ.

<a id="muc-4-7-5"></a>

### **4.7.5. Hiện thực hóa các quy luật vào bộ sinh dữ liệu**

Bốn mức quy mô 100k, 1m, 10m và 50m dùng chung bộ quy luật cho 12 tháng lịch sử, chỉ khác nhau chủ yếu ở số lượng khách, danh mục và số cửa hàng. Tên mức phản ánh xấp xỉ số đơn online kỳ vọng (chưa tính POS): trên kỳ 12 tháng với trung bình kỳ vọng khoảng 3,846 đơn mỗi khách có mua, mức 100k sử dụng 26.000 khách có mua, và số đơn thực tế có thể lệch khỏi tên mức do tần suất được lấy mẫu ngẫu nhiên. Khách hàng, đơn hàng và các bản ghi liên quan được sinh theo lô, đồng thời gắn nhãn nguồn và mã lần sinh cho khách và đơn để phân biệt lịch sử tổng hợp với giao dịch tạo qua API.

**Ví dụ minh họa từ khách đến trạng thái đơn.** Giả sử R01 lấy mẫu được hai đơn online cho một khách; khi đó R02 đặt khoảng cách trên trục có trọng số, còn R05 ánh xạ sang hai ngày kèm khung giờ phù hợp và một đơn có thể rơi vào ngày sale. Với đơn hàng đó, R04 lấy hai sản phẩm phân biệt, trong đó R03 khiến mẫu phổ biến dễ được chọn hơn nhưng mỗi dòng vẫn phải xác định biến thể và số lượng cụ thể trước khi bộ sinh tính tiền hàng, giảm giá (nếu có) và phí giao. Nếu phương thức lấy mẫu là COD, đơn có thể ở trạng thái đã xác nhận nhưng chưa có mốc thu tiền. Trường hợp khách ở Hà Nội và thời điểm bàn giao là 11 giờ, ngày lấy sẽ là ngày kế tiếp; việc chọn ba ngày giao theo R07 đồng nghĩa cộng thêm ba ngày từ ngày lấy trước khi cộng độ trễ nếu có, và nếu đơn có đánh giá thì số sao được lấy theo nhóm tương ứng của R06. Nếu tại mốc chốt đơn mới ở bước xuất giao, bộ sinh chỉ giữ lại các sự kiện đã phát sinh mà không điền trước ngày giao, hoàn tất hay thu COD. Ví dụ này chỉ nhằm giải thích cơ chế, không phải một đơn được trích từ một lần chạy thực tế.

Ở cấp toàn bộ lịch sử, bộ sinh gom nhu cầu tồn kho theo kỳ để tạo phiếu nhập và điều chuyển trước khi phát sinh xuất dùng, còn giao dịch POS phát sinh theo kênh riêng và trừ tồn trực tiếp tại chi nhánh. Dữ liệu được nạp theo lô vào PostgreSQL trong một giao dịch duy nhất thay vì gọi từng API: hệ thống kiểm tra lược đồ, từ chối nếu đã tồn tại lịch sử mô phỏng hoặc đơn tạo qua API, tạm tháo khóa ngoại, ràng buộc duy nhất và chỉ mục phụ để nạp nhanh rồi dựng lại trước khi commit, đồng thời hoàn tác toàn bộ nếu quá trình nạp hoặc dựng lại thất bại. Cơ chế này bảo đảm tính tái lập khi giữ nguyên cấu hình, seed và trạng thái nguồn ban đầu, nhưng không dùng để nạp bổ sung dữ liệu hàng ngày vào cơ sở dữ liệu đang phục vụ giao dịch.

<a id="muc-4-7-6"></a>

### **4.7.6. Đối soát dữ liệu sinh và ý nghĩa đối với Lakehouse**

Quá trình đối soát sau nạp chỉ thực hiện thao tác đọc, không chỉnh sửa dữ liệu để ép khớp kỳ vọng. Nhóm kiểm tra hành vi đánh giá số đơn trên mỗi khách có mua, khoảng cách ở nhóm hai đơn, tỷ trọng lượng bán của nhóm sản phẩm dẫn đầu, số sản phẩm mỗi giỏ và tỷ lệ đơn ngày sale. Nhóm kiểm tra vòng đời chọn mẫu số theo đúng điều kiện phát sinh, chẳng hạn chỉ đo kết quả hậu mãi trên các đơn đã đủ thời gian phát sinh sự kiện thay vì xem đơn mới đặt gần ngày chốt là không bao giờ trả hàng. Trong khi đó, nhóm kiểm tra sổ kho đối chiếu số dư với tổng tồn đầu cộng biến động, rà soát tồn âm theo thời gian và xác nhận mọi biến động đều có chứng từ tham chiếu.

Bảng 4.3 đối chiếu mục tiêu cấu hình với kết quả kiểm tra lịch sử của bộ sinh trên PostgreSQL cục bộ. Bảng chỉ liệt kê các mức đã có kết quả.

<a id="bang-4-3"></a>

*Bảng 4.3. Quy mô kỳ vọng và kết quả kiểm tra dữ liệu mô phỏng OLTP*

| Mức | Khách có mua | Đơn online kỳ vọng | Kết quả kiểm tra đã ghi nhận |
|---|---:|---:|---|
| 100k | 26.000 | Khoảng 100.000 | 20/22 đạt, gồm 4/4 kiểm tra sổ kho. R03 và R05 vượt dung sai. |
| 1m | 260.000 | Khoảng 1.000.000 | 22/22 kiểm tra đạt |
| 10m | 2.600.000 | Khoảng 10.000.000 | 22/22 kiểm tra đạt |

Ở mức 100k, R03 đo nhóm 10% sản phẩm bán chạy chiếm 60,88% lượng bán so với kỳ vọng 52,73%. Chênh lệch 8,15 điểm phần trăm vượt dung sai 8 điểm. R05 đo số đơn online ngày sale cao gấp 7,226 lần mức tham chiếu, so với kỳ vọng 6,390 lần. Sai lệch tương đối 13,08% vượt dung sai 12%. Cả hai phép kiểm đánh giá độ khớp của phân phối hành vi mua.

Dữ liệu đầu ra cho phép kiểm chứng độc lập từng ranh giới của Lakehouse: một đơn mới đặt được tính vào chỉ tiêu đếm theo ngày đặt nhưng chưa đóng góp doanh thu; một lần hoàn tiền chỉ làm thay đổi đúng kỳ ghi nhận khoản hoàn; và tồn cuối ngày có thể tính lại từ sổ kho theo từng vị trí và biến thể. Tuy nhiên, các lượt kiểm tra ở nguồn chỉ xác nhận chất lượng đầu vào chứ không thay thế việc kiểm tra từng chỉ tiêu qua các tầng; để xác nhận kết quả xuyên suốt từ nguồn đến dashboard, vẫn phải đối soát qua từng tầng dữ liệu, mart và bộ lọc tương ứng như lượt kiểm tra truy vấn tại mục 4.8.1.

<a id="muc-4-8"></a>

## **4.8. Đánh giá kết quả, giới hạn hệ thống và hướng phát triển**

<a id="muc-4-8-1"></a>

### **4.8.1. Đánh giá kết quả đạt được của đề tài**

**Đối chiếu thiết kế.** Luồng OLTP nạp theo lô 19 trên 28 bảng nguồn; dbt trên Trino xây dựng 7 bảng chiều, 6 bảng sự kiện nghiệp vụ và 14 mart Gold. Bản dashboard dùng trong đợt chụp lịch sử có 8 dashboard, 67 biểu đồ và 24 tập dữ liệu gắn với biểu đồ. Bản nghiệm thu ngày 13/12/2026 có 75 biểu đồ, gồm các thẻ kỳ Gold đã đối soát. Hệ thống đối soát khi nạp ban đầu và kiểm tra khóa từ Bronze sang Silver. Các phép kiểm cuối Gold từng chỉ phát cảnh báo ở lượt thử cũ; ở bản nghiệm thu, phép kiểm không đạt sẽ chặn công bố kỳ mới cho BI. Quyền lưu trữ, quyền truy vấn và phạm vi dòng dữ liệu BI được kiểm soát riêng.

**Truy vấn đối soát và chụp dashboard.** Trên môi trường Superset cô lập, toàn bộ tám dashboard đều tải và hiển thị dữ liệu tại các khung hình đã chọn. Để kiểm chứng các chỉ tiêu lựa chọn, truy vấn Trino chạy trực tiếp trên bản sao Iceberg và giữ nguyên giá trị tiền tệ theo đơn vị VND trước khi làm tròn. Cụ thể, đơn đặt đọc từ mart theo ngày đặt, doanh thu đọc theo ngày ghi nhận, tỷ lệ giao đúng hạn tính theo ngày kết thúc giao, còn giá trị tồn kho lấy theo số dư tại đúng ngày chốt. Các số đo bên dưới phản ánh dữ liệu mô phỏng của preset 1m, không đại diện cho doanh số hay hoạt động vận hành thực tế của cửa hàng. Bộ minh chứng lưu kèm số liệu Trino trước làm tròn, phạm vi dữ liệu, phiên bản môi trường và mã kiểm tra của tám ảnh chụp.

<a id="bang-4-4"></a>

*Bảng 4.4. Kết quả đối soát KPI trên dữ liệu mô phỏng preset 1m*

| Kết quả đối soát | Phạm vi hoặc cách đọc | Giá trị |
|---|---|---:|
| Đơn đặt | Toàn chuỗi đến hết 30/06/2026 | 1.147.317 đơn |
| Đơn online / POS | Cùng phạm vi; tổng hai kênh bằng tổng đơn | 997.667 / 149.650 đơn |
| Doanh thu thuần lũy kế | Theo ngày ghi nhận và ngày hoàn đến hết 30/06/2026 | 893.330.652.300 VND |
| Doanh thu thuần tháng 5 và tháng 6 | Lần lượt tháng 5 và 6/2026 | 63.236.922.900 / 55.376.903.200 VND |
| Biến động doanh thu thuần | Tháng 6 so với tháng 5/2026 | −12,43% |
| Giao đúng hạn | Tháng 6/2026; 47.738 trên 50.416 vận đơn đã giao | 94,69% |
| Giá trị tồn | Kho và các cửa hàng tại ngày 30/06/2026 | 84.464.629.850 VND |
| Mart Gold hiện diện | Số bảng mart có trong catalog của môi trường chụp | 14 mart |

Số lượng đơn đặt khớp với thẻ hiển thị trên dashboard **Doanh thu bán lẻ**. Sau khi quy đổi đơn vị và làm tròn trên giao diện, doanh thu lũy kế hiển thị 893.331 triệu VND, doanh thu tháng 6 đạt 55.377 triệu VND, tỷ lệ giao đúng hạn đạt 94,7% và giá trị tồn kho ở mức 84.465 triệu VND; phần chênh lệch chữ số so với truy vấn gốc xuất phát từ cơ chế làm tròn này. Đợt đối soát này không thay thế cho việc kiểm thử toàn bộ 67 biểu đồ, cũng như không xác nhận luồng nạp lại từ đầu hay quyền truy cập của các tài khoản bên ngoài môi trường chụp.

**Minh chứng vận hành trước đó.** Theo ảnh chụp Airflow ngày 29/11/2026, lượt khởi tạo và lượt tải đủ danh mục đều thành công, nhưng lượt nạp tăng dần thất bại và chưa xác định được nguyên nhân. Ảnh chụp Console cho thấy biểu mẫu mô phỏng thao tác mua hàng cùng phần cấp thông tin xác thực, song chưa chứng minh mọi kịch bản đều đã chạy hay các yêu cầu ngoài phạm vi cho phép đều bị từ chối.

**Lần đo trước của bộ sinh.** Ở mức 100k thực hiện ngày 22/11/2026, bộ sinh tạo 101.730 đơn online và 15.260 đơn POS, đạt 20/22 phép kiểm tra, gồm toàn bộ bốn phép kiểm tra sổ kho; tuy nhiên, độ tập trung sản phẩm và tỷ lệ đơn trong ngày sale vẫn vượt dung sai. Các mức 1m và 10m từng đạt 22/22 phép kiểm tra trên PostgreSQL cục bộ, nhưng kết quả này chưa phải benchmark đầu cuối, còn mức 50m hiện mới dừng ở cấu hình. Giá trị kỳ vọng và hai phép kiểm chưa đạt của mức 100k được nêu tại [Bảng 4.3](#bang-4-3).

<a id="bang-4-5"></a>

*Bảng 4.5. Đối chiếu mục tiêu nghiên cứu với bằng chứng*

| Mục tiêu ở Chương 1 | Bằng chứng hiện có | Phạm vi đã xác minh |
|---|---|---|
| Toàn vẹn giao dịch nguồn | Đối soát sổ kho của bộ sinh, ca một đơn COD từ API đến Superset và lượt thử [checkout đồng thời, gửi lại cùng khóa](#kiem-chung-checkout-dong-thoi) trên PostgreSQL 16.8. | Hai yêu cầu tranh một đơn vị tồn chỉ tạo một đơn; gửi lại cùng khóa không ghi thêm đơn hoặc trừ tồn lần nữa. Kết quả giới hạn ở một lượt thử cô lập, không phải phép đo tải. |
| Chuẩn hóa chỉ số phân tích | Bảng 4.4 và tám màn hình trên bản sao 1m; Bảng 4.6 đối soát nguồn–Gold; Bảng 4.7 mở rộng đối soát đến API của hai biểu đồ Superset và Bảng 4.8 xác nhận hai chỉ tiêu trên trình duyệt ở lượt thử riêng trên preset 1m. | Đã kiểm các chỉ tiêu được chọn trong từng phép thử, chưa nghiệm thu mọi chỉ tiêu trên cùng một luồng đầu cuối. |
| Vận hành Lakehouse theo lô | Trạng thái Airflow, cảm biến chờ danh mục, đối soát cùng kỳ, hai ca vận hành ở Bảng 4.10–4.11 và phép đo ở Bảng 4.12–4.13. | Đã kiểm hai biên thời gian, chạy lại không đếm trùng, phục hồi một lỗi Gold và nạp lại một đơn đến muộn trên các tập nhỏ. Đã đo lặp chặng Staging trên 100k; phép đo riêng trên 1m chỉ so được đến mốc bán hàng, chưa xác nhận độ trễ hay khôi phục toàn tuyến ở quy mô đó. Chưa kiểm chạy bù hàng loạt. |
| Trực quan hóa có kiểm soát truy cập | Tám dashboard và phép kiểm hai tài khoản quản lý trên cùng URL ở mục 4.6.3. | Đã đối soát phạm vi chi nhánh, chặn dashboard ngoài vai trò, kiểm tài khoản thiếu phạm vi và xác nhận chuyển/thu hồi quyền trong cùng phiên. Chưa nghiệm thu mọi vai trò, quyền xuất hoặc môi trường gốc. |

<a id="kiem-chung-checkout-dong-thoi"></a>

#### Kiểm chứng checkout đồng thời và khóa chống lặp

Ngày 06/12/2026, hai khách đã xác thực cùng gửi yêu cầu checkout COD cho một biến thể chỉ còn một đơn vị tồn, mỗi khách dùng một khóa chống lặp khác nhau. Bộ kiểm thử gửi yêu cầu trực tiếp tới ứng dụng FastAPI trong cùng tiến trình, với PostgreSQL 16.8 thật trong môi trường cô lập. Một phiên PostgreSQL giữ khóa dòng tồn cho đến khi xác nhận cả hai yêu cầu đã chờ trực tiếp hoặc gián tiếp trong cùng chuỗi khóa, rồi mới nhả khóa. Phép thử không dùng trình duyệt, không chạy Airflow và tách biệt với các lượt thử 1m.

API trả một phản hồi HTTP 200 và một phản hồi HTTP 409 (`OUT_OF_STOCK`). Đối soát SQL ghi nhận tồn giảm từ 1 xuống 0, đúng một biến động −1 và đúng một đơn, một dòng hàng, một thanh toán chờ và một dòng lịch sử trạng thái. Khách còn lại không có đơn. Khi khách đặt thành công gửi lại chính yêu cầu với cùng khóa, API trả HTTP 200 cùng mã đơn; tập bản ghi đã ghi và mức tồn không đổi. Đây là kết quả của một lượt thử có kiểm soát, không phải số đo hiệu năng hay bảo đảm cho mọi kịch bản gửi lại.

<a id="hinh-4-19"></a>

![HTTP 200 và HTTP 409 OUT_OF_STOCK, tồn kho từ 1 xuống 0, gửi lại giữ nguyên dữ liệu.](../assets/report/verification-checkout-readback.png)

*Hình 4.19. Kiểm chứng checkout đồng thời và gửi lại. Ảnh chụp bảng trích kết quả API và đối soát PostgreSQL đã lưu. Trong lượt thử này, gửi lại cùng khóa trả cùng mã đơn và không làm thay đổi bản ghi hay tồn kho.*

<a id="kiem-chung-incremental-cung-ky"></a>

#### Kiểm chứng nạp tăng dần cùng kỳ từ PostgreSQL tới Gold

**Phạm vi và cách chạy.** Phép thử tiến hành ngày 04/12/2026 trên một môi trường Docker riêng biệt, sử dụng bộ lập lịch Airflow 3.3.2 với LocalExecutor. Luồng xử lý nguyên bản đọc dữ liệu từ PostgreSQL, ghi bảng Iceberg qua Polaris và MinIO, rồi dựng tầng Gold bằng dbt trên Trino. Hai lượt chạy định kỳ được xếp lịch chạy bù có chủ đích cho đúng một kỳ và giữ nguyên quan hệ phụ thuộc. Dữ liệu thử gồm ba đơn hàng tổng hợp chèn trực tiếp bằng SQL trong nguồn riêng, không đi qua FastAPI và không dùng tập dữ liệu 1m của dashboard.

**Chuẩn bị và kiểm tra cửa sổ.** Sau lượt khởi tạo, cả PostgreSQL và tầng Gold đều có đơn nền 910001 trị giá 125.000 VND. Tiếp theo, hai đơn đã hoàn tất và thanh toán được bổ sung vào nguồn: đơn 910002 trị giá 250.000 VND mang mốc cập nhật đúng 03:00 ngày 25/11/2026, còn đơn 910003 trị giá 375.000 VND mang mốc cập nhật đúng 03:00 ngày 26/11/2026. Hai luồng chạy cùng ngày logic `2026-11-24 20:00 UTC`, ứng với cửa sổ từ 03:00 ngày 25/11 đến trước 03:00 ngày 26/11/2026 theo giờ Việt Nam. Do đó, PostgreSQL lưu cả ba đơn, nhưng chỉ đơn 910002 nằm trong cửa sổ tăng dần của kỳ kiểm thử.

**Kết quả điều phối.** Lượt khởi tạo hoàn thành 110/110 tác vụ, lượt nạp danh mục đạt 30/30 tác vụ và lượt nạp tăng dần đạt 64/64 tác vụ. Cảm biến chờ danh mục kiểm tra lại hai lần theo lịch; luồng danh mục kết thúc trước khi cảm biến báo thành công và trước khi tác vụ Gold tăng dần đầu tiên khởi chạy. Tác vụ kiểm tra dbt ở cuối tầng Gold đạt 5/5 phép kiểm mà không phát sinh cảnh báo. Kết quả cuối cho thấy đơn 910002 xuất hiện đúng một lần tại Gold, còn đơn 910003 vẫn ở lại nguồn và không đi vào Staging, Bronze, Silver hay Gold trong lượt chạy này.

<a id="bang-4-6"></a>

*Bảng 4.6. Đối soát trước và sau lượt nạp tăng dần cùng kỳ*

| Chỉ tiêu đối soát độc lập | Sau khởi tạo | Sau nạp tăng dần | Thay đổi |
|---|---:|---:|---:|
| Tổng số đơn có ở PostgreSQL, kể cả biên cuối | 1 | 3 | +2 |
| Số đơn đủ điều kiện ở PostgreSQL, khớp số đơn duy nhất trong `fact_order` | 1 | 2 | +1 |
| Giá trị đặt hàng từ PostgreSQL, khớp `mart_orders_daily` (VND) | 125.000 | 375.000 | +250.000 |
| Doanh thu thuần từ PostgreSQL, khớp `mart_sales_daily` (VND) | 125.000 | 375.000 | +250.000 |
| Số đơn vị hàng đã bán, khớp `mart_sales_daily` | 1 | 3 | +2 |
| Lợi nhuận gộp, khớp `mart_sales_daily` (VND) | 75.000 | 225.000 | +150.000 |

Phạm vi đối soát mart giới hạn ở ngày nghiệp vụ 25/11/2026, kênh online cùng nhóm cửa hàng và thành phố thử nghiệm; riêng mart đơn hàng lọc thêm phương thức thanh toán VietQR. Khi xét đủ trạng thái trước nạp, sau nạp và phần chênh lệch, toàn bộ 33 dòng đối soát giữa PostgreSQL và Trino đều khớp. Kết quả này chỉ xác nhận một lượt nạp không rỗng và xử lý đúng biên thời gian, không phải phép đo hiệu năng hay nghiệm thu tải 1m. Bộ minh chứng lưu lại cửa sổ nạp, trạng thái của hai luồng, cảm biến chờ danh mục cùng kết quả đọc trước và sau nạp để kiểm chứng biên thời gian và chênh lệch nguồn–mart.

<a id="hinh-4-20"></a>

![Đơn 910002 ở cận dưới vào Staging, Gold có đơn 910001 và 910002, đơn 910003 ở cận trên chỉ có tại nguồn.](../assets/report/verification-incremental-boundaries.png)

*Hình 4.20. Kiểm chứng hai cận của cửa sổ nạp tăng dần. Ảnh chụp bảng trích kết quả đã lưu của lượt thử ngày 04/12/2026. Đơn ở cận dưới được nạp; đơn ở cận trên bị loại.*

<a id="kich-ban-console-den-superset"></a>

#### Kiểm chứng đầu cuối từ Console đến Superset

**Tạo giao dịch qua API.** Ngày 05/12/2026, trên môi trường Docker cô lập, bộ chạy kịch bản Console gọi API nghiệp vụ để đặt hàng, thanh toán COD và giao một đơn online gồm 8 sản phẩm; phép thử thực thi trực tiếp bộ chạy kịch bản, không thao tác màn hình Streamlit. Tại PostgreSQL, đơn hàng được ghi nhận hoàn tất với vận đơn đã giao và khoản thanh toán 1.000.000 VND, còn tồn kho của biến thể thử giảm từ 10 xuống 2 mà không có thao tác chèn đơn bằng SQL. Để chạy bù cho một kỳ đã đóng, quy trình chỉ dịch chuyển dấu thời gian của đơn và các bản ghi liên quan trong nguồn thử, giữ nguyên mã đơn, trạng thái, số lượng và số tiền sao cho ngày đặt và ngày ghi nhận cùng rơi vào 04/12/2026.

**Nạp và chạy lại cùng kỳ.** Sau bước khởi tạo (110/110 tác vụ), bộ lập lịch kích hoạt nạp danh mục và nạp tăng dần cho ngày logic `2026-12-03 20:00 UTC`, ứng với cửa sổ từ 03:00 ngày 04/12 đến trước 03:00 ngày 05/12/2026 theo giờ Việt Nam. Cả lượt chạy đầu và lượt chạy lại đều hoàn tất 30/30 tác vụ danh mục và 64/64 tác vụ tăng dần. Metadata của hai lượt xác nhận luồng nạp danh mục kết thúc trước khi cảm biến báo thành công và trước khi tác vụ Gold tăng dần đầu tiên chạy; giữa hai lượt không phát sinh giao dịch mới.

<a id="hinh-4-21"></a>

![Danh sách Dag Runs trên Airflow lọc theo một mã lượt chạy. Cả lượt nạp danh mục và lượt nạp tăng dần đều có trạng thái Success.](../assets/report/airflow-console-replay-runs.png)

*Hình 4.21. Hai lượt chạy lại cùng kỳ trên Airflow. Giao diện đọc bản sao metadata của ca một đơn COD ngày 05/12/2026; thời gian trên màn hình theo múi giờ Việt Nam.*

<a id="hinh-4-22"></a>

![Giao diện Airflow của lượt chạy lại luồng tăng dần, hiển thị 64 tác vụ và trạng thái Success của cảm biến chờ danh mục.](../assets/report/airflow-console-replay-grid.png)

*Hình 4.22. Lưới tác vụ của lượt nạp tăng dần khi chạy lại. Cảm biến chờ nạp danh mục có trạng thái thành công; số liệu nguồn–Gold–Superset được đối soát riêng ở Bảng 4.7.*

**Đối soát đến Superset.** Các truy vấn độc lập đọc dữ liệu trực tiếp từ PostgreSQL và các bảng Gold qua Trino. Trên dashboard **Doanh thu bán lẻ**, hai biểu đồ số đơn theo ngày đặt và doanh thu thuần theo ngày ghi nhận được kiểm tra qua API Superset có xác thực, áp dụng bộ lọc kênh online cho ngày nghiệp vụ 04/12/2026. Tại cả ba thời điểm kiểm tra, hai yêu cầu lấy dữ liệu biểu đồ đều trả về mã HTTP 200.

<a id="bang-4-7"></a>

*Bảng 4.7. Đối soát trước nạp, sau nạp và sau chạy lại cùng kỳ*

| Điểm đối soát | Sau khởi tạo, trước tạo đơn | Sau nạp lần đầu | Sau chạy lại cùng kỳ |
|---|---:|---:|---:|
| PostgreSQL: số đơn / doanh thu thuần (VND) | 0 / 0 | 1 / 1.000.000 | 1 / 1.000.000 |
| Gold: dòng còn hiệu lực trong `fact_order` theo mã đơn | 0 | 1 | 1 |
| Gold: số đơn và giá trị đặt trong `mart_orders_daily` (VND) | 0 / 0 | 1 / 1.000.000 | 1 / 1.000.000 |
| Gold: doanh thu thuần trong `mart_sales_daily` (VND) | 0 | 1.000.000 | 1.000.000 |
| API Superset: số đơn / doanh thu thuần (triệu VND) | Không có dữ liệu cho cả hai | 1 / 1,0 | 1 / 1,0 |

Kết quả cho thấy hệ thống không đếm lặp đơn hàng hay doanh thu khi nạp lại cùng kỳ trong ca thử này. Bộ minh chứng dùng mã đơn, thời điểm gốc và cửa sổ thử để liên kết trạng thái Airflow với số liệu PostgreSQL, tầng Gold và phản hồi của hai biểu đồ. Tuy nhiên, bằng chứng phía BI ở đây là phản hồi API chứ không phải ảnh chụp giao diện sau nạp; ca thử cũng không dùng bản sao 1m, không đo hiệu năng và không xác nhận mọi kịch bản mua hàng hay toàn bộ biểu đồ.

<a id="kiem-chung-trinh-duyet-1m"></a>

#### Kiểm chứng PostgreSQL đến trình duyệt Superset trên preset 1m

Môi trường sandbox được dựng nền từ dữ liệu PostgreSQL tổng hợp gồm 997.667 đơn online và 149.650 đơn POS. Ở lượt khởi tạo, 107 tác vụ dựng và kiểm tra dữ liệu hoàn thành, nhưng `maintenance.optimize` gặp lỗi khiến hai tác vụ bảo trì phụ thuộc không chạy. Nhóm thử dùng SQL để chèn trực tiếp 1.000 đơn online và ghi một điều chỉnh tồn kho vào PostgreSQL. Dữ liệu của ca này không đi qua FastAPI, khác với ca một đơn COD tạo bằng bộ chạy Console. Tám ảnh dashboard lịch sử và các bảng benchmark ở phần sau thuộc về những phép thử khác.

Hai lượt chạy bù dùng chung ngày logic `2026-12-03 20:00 UTC`, tương ứng cửa sổ từ 03:00 ngày 04/12 đến trước 03:00 ngày 05/12/2026 theo giờ Việt Nam. Luồng nạp danh mục đạt 30/30 tác vụ, trong khi luồng nạp tăng dần dừng ở trạng thái `failed` với 61/64 tác vụ thành công tính đến lần đọc cuối lúc `2026-12-05T18:15:19Z`; các tác vụ chưa hoàn thành gồm `maintenance.expire` (`upstream_failed`), `maintenance.optimize` (`failed`) và `maintenance.orphan` (`upstream_failed`). Tác vụ `gold.tests` kết thúc với 4/5 phép kiểm đạt, 0 lỗi và 1 cảnh báo (`inventory_matches_ledger`, 19 dòng). Tiến trình dbt của `gold.mart_customer_cohort_monthly` thoát với mã `-11` ở lần đầu nhưng thành công khi Airflow tự động thử lại; riêng `maintenance.optimize` gặp 3 lần lỗi `GENERIC_INTERNAL_ERROR` bắt nguồn từ `java.io.IOException`, nên toàn bộ lượt nạp hằng ngày chưa được nghiệm thu trọn vẹn. Theo nhật ký metadata UTC, luồng nạp danh mục kết thúc lúc `18:00:10.794292`, cảm biến `wait_full_daily` báo thành công lúc `18:00:48.945118` và tác vụ Gold tăng dần đầu tiên khởi chạy lúc `18:00:49.993564` trong ngày 05/12.

<a id="bang-4-8"></a>

*Bảng 4.8. Đối soát đơn hàng và doanh thu đến trình duyệt Superset trên preset 1m*

| Điểm đối soát, kênh Online ngày 04/12/2026 | Mốc nền | Sau cập nhật Gold |
|---|---:|---:|
| PostgreSQL và `fact_order`, số đơn / giá trị đặt (VND) | 0 / 0 | 1.000 / 197.525.000 |
| `mart_orders_daily`, số đơn / giá trị đặt (VND) | 0 / 0 | 1.000 / 197.525.000 |
| PostgreSQL và `mart_sales_daily`, số đơn ghi nhận / doanh thu thuần (VND) | 0 / 0 | 1.000 / 197.525.000 |
| Hai thẻ **Số đơn đặt** và **Doanh thu thuần** trên trình duyệt | `No data` ở cả hai | `1,000` đơn / `198` triệu VND |

Ở cả hai mốc đối soát, tập mã đơn sau khi sắp xếp cho mã băm SHA-256 khớp nhau giữa nguồn và bảng fact, với 1.000 mã đơn duy nhất sau nạp; tổng số đơn online tăng lên 998.667, còn kênh POS giữ nguyên 149.650. Cả hai truy vấn biểu đồ đều trả về mã HTTP 200 khi áp dụng cùng bộ lọc Online từ ngày 04/12 đến trước ngày 05/12, ghi nhận sau nạp 1.000 đơn và 197,525 triệu VND, trong khi thẻ doanh thu làm tròn đến triệu VND hiển thị `198`. Tại kho trung tâm, bảng `fact_inventory_daily` ghi nhận biến thể 20 có mức điều chỉnh +7 đơn vị khớp với PostgreSQL, tăng từ 151 đầu ngày lên 158 cuối ngày.

<a id="hinh-4-23"></a>

![Dashboard Doanh thu bán lẻ với bộ lọc Online ngày 04/12/2026. Trước nạp, thẻ số đơn đặt và doanh thu thuần đều báo No data. Sau nạp, hai thẻ hiển thị 1.000 đơn và 198 triệu VND.](../assets/report/end-to-end-superset-1m.png)

*Hình 4.23. KPI bán lẻ trên Superset trước và sau nạp trên preset 1m, kênh Online ngày 04/12/2026. Doanh thu thuần 197.525.000 VND được làm tròn thành 198 triệu VND trên thẻ KPI.*

Bộ minh chứng lưu kết quả kiểm tra tập mã đơn và các chỉ tiêu qua từng tầng dữ liệu, kèm hai ảnh chụp trình duyệt trước và sau nạp với cùng bộ lọc.

<a id="nghiem-thu-chat-luong-va-do-moi"></a>

#### Tiêu chí nghiệm thu chất lượng và độ mới dữ liệu

Trước khi sử dụng số liệu của một kỳ, cần đối chiếu thống nhất theo cùng cửa sổ Airflow, phạm vi nghiệp vụ và mức độ chi tiết kiểm tra. Trạng thái xanh của DAG chỉ cho biết các tác vụ bắt buộc đã hoàn tất theo cấu hình, còn một snapshot mới chỉ xác nhận trạng thái bảng vừa thay đổi; cả hai tín hiệu này đều không thay thế được bước đối soát số liệu.

<a id="bang-4-9"></a>

*Bảng 4.9. Tín hiệu chất lượng và độ mới để nghiệm thu một kỳ*

| Điểm kiểm | Cách xử lý hiện có | Bằng chứng cần đọc trước khi dùng số liệu |
|---|---|---|
| PostgreSQL → Staging khi khởi tạo | Sai số dòng, tổng tiền hoặc sổ kho làm chặn toàn bộ nhóm nạp Bronze. | Đọc kết quả đối soát theo bảng trên Airflow. Nếu lệch, xác định mốc cắt và giao dịch nguồn có thể đã thay đổi giữa hai lần đọc. |
| Bronze → Silver | Sai tập khóa làm thất bại tác vụ kiểm tra và chặn Gold phụ thuộc. | So tập khóa, số dòng thiếu hoặc thừa và trạng thái xóa mềm của bảng liên quan; không chỉ so tổng số dòng. |
| Danh mục và giao dịch → Gold | Luồng tăng dần chờ nạp danh mục thành công đúng kỳ trước khi dựng Gold. | Đọc ngày logic, hai biên kỳ và thứ tự kết thúc của luồng danh mục, cảm biến chờ và tác vụ Gold đầu tiên. |
| Chất lượng cuối Gold | Kết quả không đạt chặn công bố kỳ mới; các bảng đã ghi không bị hoàn tác, nhưng BI tiếp tục đọc bản đã công bố trước đó. | Đọc kết quả từng phép kiểm; đối chiếu số đơn, doanh thu hoặc tồn theo cùng kỳ và nhóm nghiệp vụ trước khi công bố lại. |
| Độ mới kỹ thuật theo bảng | Dashboard vận hành hiển thị lần nạp Bronze và lần commit Iceberg gần nhất của từng mart. | Dùng các mốc này cùng trạng thái Airflow để khoanh vùng chặng cập nhật chậm; không suy ra dữ liệu của kỳ đã đủ. |
| Kỳ Gold đang phục vụ BI | Dashboard hiển thị kỳ Gold đã công bố, thời điểm đối soát và trạng thái độ mới; thẻ không đổi theo bộ lọc ngày của các KPI. | So mốc trên thẻ với lượt công bố và kết quả đối soát nguồn–Gold. Snapshot mới không đủ để xác nhận một kỳ mới đã đạt. |

Khi theo dõi vận hành, cần tách bạch mốc độ mới kỹ thuật với mốc dữ liệu đã đối soát. Chẳng hạn, một bảng mart vừa dựng lại vẫn có thể thiếu đơn hàng mang mốc cập nhật của kỳ cũ nếu giao dịch đó chỉ được commit sau thời điểm trích xuất; ngược lại, một kỳ không phát sinh nghiệp vụ không thể bị xem là lỗi chỉ vì số dòng dữ liệu không tăng.

<a id="hinh-4-24"></a>

![Nhật ký dbt trên Airflow ghi inventory_matches_ledger có 19 dòng và tổng cộng một cảnh báo.](../assets/report/verification-gold-quality-warning-airflow.png)

*Hình 4.24. Cảnh báo chất lượng Gold trong Airflow. Nhật ký Airflow ghi 19 dòng của phép kiểm inventory_matches_ledger và tổng cộng một cảnh báo. Bộ kiểm thử đạt 4/5 phép kiểm.*

<a id="phuc-hoi-loi-gold"></a>

#### Phục hồi sau lỗi ghi một mart Gold

Ngày 05/12/2026, phép thử sử dụng một đơn COD tổng hợp mang mã khóa `920001`, kèm dòng hàng và khoản thanh toán cùng trị giá 125.000 VND, nạp trong cửa sổ từ 03:00 ngày 01/12 đến trước 03:00 ngày 02/12/2026 theo giờ Việt Nam. Nhóm thực hiện chủ động chèn lỗi cú pháp SQL vào bản sao mô hình mart doanh thu riêng trong môi trường sandbox, giữ nguyên mô hình gốc. Khi chạy, luồng danh mục đạt 30/30 tác vụ; ở luồng tăng dần, `fact_order` và mart đơn hàng commit thành công, nhưng mart doanh thu lỗi sau ba lần thử lại, khiến lượt chạy dừng ở 59 tác vụ thành công, một tác vụ lỗi và bốn tác vụ phụ thuộc không chạy.

<a id="bang-4-10"></a>

*Bảng 4.10. Trạng thái dữ liệu trước, khi lỗi và sau phục hồi Gold*

| Điểm đối soát cho ngày 01/12/2026, kênh online | Trước nạp | Khi lượt chạy lỗi | Sau phục hồi |
|---|---:|---:|---:|
| PostgreSQL: số đơn và số tiền thanh toán (VND) | 1 / 125.000 | 1 / 125.000 | 1 / 125.000 |
| Gold: dòng còn hiệu lực của đơn trong `fact_order` | 0 | 1 | 1 |
| Gold: số đơn và giá trị đặt trong `mart_orders_daily` (VND) | 0 / 0 | 1 / 125.000 | 1 / 125.000 |
| Gold: số đơn ghi nhận và doanh thu thuần trong `mart_sales_daily` (VND) | Không có dòng | Không có dòng | 1 / 125.000 |

Sau khi gỡ lỗi cú pháp, người vận hành chọn **Clear** đúng tác vụ lỗi cùng bốn tác vụ phụ thuộc, giữ nguyên mã lượt chạy và cửa sổ dữ liệu. Mart doanh thu thành công ở lần thử thứ tư, đưa lượt nạp tăng dần về trạng thái hoàn tất với 64/64 tác vụ thành công; hai tác vụ dựng bảng fact và mart đơn hàng không phải chạy lại, còn mã đơn thử nghiệm vẫn chỉ có một dòng hiệu lực. Dù Iceberg ghi thêm một snapshot `replace` cho bảng fact ở bước gộp tệp, số liệu của fact không đổi, cho thấy mốc commit mới không đồng nghĩa với việc có thêm dữ liệu nghiệp vụ. Phép thử này xác nhận khả năng phục hồi cục bộ và cho thấy các bảng Gold có thể bất nhất trong khoảng thời gian **trước khi** phục hồi, chứ không chứng minh tính nguyên tử cho toàn bộ pipeline.

<a id="hinh-4-25"></a>

![Airflow ghi mart doanh thu lỗi ở lần thử 1–3 và thành công ở lần 4.](../assets/report/verification-gold-recovery-airflow.png)

*Hình 4.25. Phục hồi tác vụ Gold trong Airflow. Ba lần thử đầu thất bại; lần thứ tư thành công sau khi gỡ lỗi thử nghiệm và chạy lại tác vụ. Kết quả dữ liệu được đối soát riêng ở Bảng 4.10.*

<a id="du-lieu-den-muon"></a>

#### Phát hiện và nạp lại dữ liệu đến muộn

Trong phép thử tiếp theo, một giao dịch chèn đơn `920002` cùng các dòng hàng và khoản thanh toán được giữ ở trạng thái chưa commit, với mốc `updated_at` đặt trong kỳ nghiệp vụ 02/12/2026 tại thời điểm `2026-12-02 02:00 UTC`. Lượt chạy bù quét cửa sổ `[2026-12-01 20:00 UTC, 2026-12-02 20:00 UTC)`, trong đó toàn bộ 12 tác vụ Staging hoàn tất lúc `09:05:44 UTC` ngày 05/12/2026; đồng hồ PostgreSQL đọc ngay sau khi giao dịch commit ghi nhận mốc `09:05:45 UTC` và truy vấn độc lập xác nhận đơn đã xuất hiện tại nguồn. Bước sang kỳ kế tiếp, vì mốc `updated_at` vẫn thuộc cửa sổ cũ nên đơn này không được trích xuất lại. Đáng chú ý, cả hai kỳ đều hoàn thành 30/30 tác vụ danh mục và 64/64 tác vụ tăng dần dù tầng Gold vẫn thiếu đơn.

<a id="bang-4-11"></a>

*Bảng 4.11. Đối soát đơn đến muộn trước và sau khi nạp lại nguồn*

| Điểm đối soát cho ngày 02/12/2026, kênh online | Sau nạp kỳ của đơn | Sau nạp kỳ kế tiếp | Sau khởi tạo lại |
|---|---:|---:|---:|
| PostgreSQL: dòng đơn `920002` | 1 | 1 | 1 |
| Staging và fact: dòng của đơn `920002` ở mỗi tầng | 0 | 0 | 1 |
| Gold: số đơn và giá trị đặt (VND) | Không có dòng | Không có dòng | 1 / 125.000 |
| Gold: số đơn ghi nhận và doanh thu thuần (VND) | Không có dòng | Không có dòng | 1 / 125.000 |

Sau khi tạm dừng các luồng nạp định kỳ, lượt chạy lại khởi tạo từ nguồn đạt 110/110 tác vụ, đưa đơn đến muộn xuất hiện đúng một lần ở tầng Gold mà không làm thay đổi số liệu của đơn đối chứng ngày 01/12. Đây thực chất là thao tác nạp lại theo quy trình hiện hành, chưa phải cơ chế tự động phát hiện hay tự khắc phục dữ liệu đến muộn. Bộ minh chứng liên kết cửa sổ nạp, trạng thái tác vụ và snapshot với giao dịch nguồn cùng kết quả truy vấn Gold để kiểm chứng hai ca phục hồi này.

<a id="hinh-4-26"></a>

![Airflow hiển thị trạng thái Success của lượt khởi tạo lại và danh sách 110 tác vụ.](../assets/report/verification-late-data-rebuild-airflow.png)

*Hình 4.26. Khởi tạo lại sau khi phát hiện đơn đến muộn. Airflow hiển thị lượt khởi tạo lại thành công. Đối soát độc lập ở Bảng 4.11 xác nhận đơn đến muộn xuất hiện đúng một lần trong Gold.*

<a id="do-hieu-nang-theo-chang"></a>

#### So sánh nạp tăng dần và dựng lại toàn bộ cho dữ liệu bán hàng

Phép thử ngày 05/12/2026 đánh giá mức giảm khối lượng dữ liệu trích xuất khi chạy luồng nạp hằng ngày thay vì đọc lại toàn bộ lịch sử. Tập dữ liệu lịch sử được sinh riêng theo preset `1m`, gồm 1.147.317 đơn hàng và 17.791.057 dòng trên 19 bảng nguồn Airflow, tách biệt với bản sao Iceberg dùng để chụp dashboard. Trên nền dữ liệu này, kịch bản thử chèn thêm 1.000 đơn COD tổng hợp, mỗi đơn có một dòng hàng và một khoản thanh toán; toàn bộ 3.000 dòng phát sinh nằm trong cửa sổ từ 03:00 ngày 04/12 đến trước 03:00 ngày 05/12/2026 theo giờ Việt Nam. Ca thử bán hàng này không tạo biến động tồn kho, và dữ liệu nguồn PostgreSQL được giữ nguyên giữa lượt nạp hằng ngày và lượt dựng lại.

Hai lượt chạy được thực thi tuần tự trong cùng sandbox trên máy dùng bộ xử lý Ryzen 7 5700U, có 16 luồng CPU logic và khoảng 22,8 GiB RAM do hệ điều hành nhận diện. Trong cấu hình thử nghiệm, Airflow dùng LocalExecutor với độ song song 12, còn Trino chạy đơn nút với giới hạn bộ nhớ cục bộ 1 GB cho mỗi truy vấn. Ở nhánh hằng ngày (gồm cả DAG danh mục và DAG tăng dần), mốc bắt đầu tính từ lúc DAG đầu tiên khởi chạy và mốc kết thúc tính khi cả `fact_order`, `mart_orders_daily` và `mart_sales_daily` cùng dựng xong, **không** đòi hỏi toàn bộ tầng Gold thành công hay các tác vụ bảo trì hoàn tất. Thời gian tầng Staging của mỗi nhóm được đo từ lúc tác vụ đầu tiên bắt đầu đến khi tác vụ cuối cùng kết thúc, không cộng dồn hai khoảng nếu chúng chạy chồng lấn.

<a id="bang-4-12"></a>

*Bảng 4.12. So sánh hai cách nạp đến mốc dữ liệu bán hàng*

| Chỉ tiêu | Nạp hằng ngày: danh mục + tăng dần | Dựng lại toàn bộ |
|---|---:|---:|
| Số dòng ghi vào Staging theo log tác vụ | 5.540: 2.540 danh mục + 3.000 giao dịch | 17.794.057 |
| Khoảng thực thi nhóm Staging (giây) | Danh mục: 3,86; giao dịch: 8,76 | 118,88 |
| Thời gian từ lúc DAG đầu tiên bắt đầu đến khi ba bảng bán hàng dựng xong (giây) | 314,49 | 332,02 |
| Đối soát phần phát sinh: số đơn / doanh thu thuần (VND) | 1.000 / 197.525.000 | 1.000 / 197.525.000 |
| Trạng thái cuối của luồng chính | Lỗi ở `fact_inventory_daily`; kiểm thử cuối Gold không chạy | Dựng Gold xong, 5/5 phép kiểm đạt; lỗi ở bước gộp tệp sau Gold |

Truy vấn đọc độc lập xác nhận 1.000 khóa đơn mới không trùng lặp; tổng giá trị đơn, thanh toán và doanh thu thuần trong phạm vi thử nghiệm đều khớp nguồn. Hai nhánh cũng thống nhất về số dòng, giá trị tổng và dấu kiểm tổng hợp trên các trường nghiệp vụ được chọn của bảng fact và hai mart. Trong lần đo này, nạp hằng ngày ghi ít dòng vào Staging hơn hẳn nhưng đạt mốc bán hàng chỉ sớm hơn 17,53 giây (5,28%). Thời gian thực thi không giảm tương ứng theo tỷ lệ số dòng; cả hai nhánh đều chạy các bước phụ thuộc và dựng lại mart.

Ở nhánh tăng dần, tác vụ tồn kho chạm ngưỡng bộ nhớ Trino trong cả ba lần chạy thử khiến hai mart tồn kho và bộ kiểm thử cuối Gold không được kích hoạt. Ở nhánh dựng lại, Trino không mở được một tệp S3 trong bước gộp tệp sau Gold, nên chưa thể xem hai lượt này là chạy toàn tuyến thành công. Do mỗi nhánh chỉ đo một lượt không xóa cache, đồng thời stack chính khởi động trên cùng máy vào gần cuối phép đo bán hàng của nhánh tăng dần rồi chạy tiếp sang lượt dựng lại, con số 17,53 giây chỉ phản ánh chênh lệch trong lần đo đơn lẻ chứ không phải mức cải thiện ổn định hay cam kết độ trễ. Bộ minh chứng lưu lại các mốc chạy Airflow, số dòng Staging và mã truy vấn Trino dùng để đối chiếu kết quả bán hàng giữa hai phương thức nạp.

<a id="hinh-4-27"></a>

![Biểu đồ trục từ 0 cho thấy nạp hằng ngày mất 314,49 giây và dựng lại toàn bộ mất 332,02 giây.](../assets/report/verification-sales-checkpoint-1m.png)

*Hình 4.27. Thời gian đến mốc bán hàng trên preset 1m. Mỗi phương thức có một quan sát đến khi dựng xong ba bảng bán hàng. Cả hai lượt đều chưa hoàn tất toàn tuyến.*

**Kiểm tra sau điều chỉnh.** Trên sandbox 1m ban đầu, truy vấn đọc của mô hình tồn kho trước khi chỉnh sửa tái hiện đúng lỗi vượt giới hạn 1 GB, với toán tử dựng bảng băm tiêu thụ 752,75 MB tại thời điểm báo lỗi. Bản sửa lỗi tách tập khóa và ngày cần tính lại khỏi phép nối lấy số dư đầu kỳ, chỉ truy xuất số dư ở bước tính tồn. Trên cùng mốc dữ liệu và giới hạn bộ nhớ, truy vấn đọc sau chỉnh sửa hoàn thành trong 8,58 giây theo đồng hồ máy khách và trả về 0 dòng cho kỳ không có biến động cần ghi. Trên một bộ thử nghiệm riêng gồm biến động đến muộn, nối sang ngày mới, thay đổi giá vốn và xóa biến động duy nhất, kết quả 11 dòng trước và sau khi sửa khớp hoàn toàn trên các trường số dư đầu ngày, cuối ngày, giá trị và cờ xóa. Tuy nhiên, hai phép kiểm này chưa xác nhận thao tác ghi vào Gold hay một lượt DAG hoàn chỉnh.

Khi đọc trực tiếp từ MinIO, lỗi lặp lại tại đúng vị trí cũ trong tệp Parquet: yêu cầu đọc toàn bộ tệp chỉ nhận được 37.748.736 trên 77.971.642 byte. Một đối tượng multipart tạo mới trên cùng dịch vụ vẫn đọc đủ dữ liệu và khớp checksum, nhưng phép thử này không khôi phục tệp đang hỏng. Trong sandbox mới, lượt dựng lại 1m đầu tiên phải dừng vì PostgreSQL báo lỗi checksum trang khi đếm bảng lịch sử trạng thái đơn. Hiện chưa xác định được hai lỗi đọc trên có cùng nguyên nhân hay không; bộ minh chứng lưu lại kết quả đọc kiểm tra trên cả hai hệ thống cùng phần đối chiếu truy vấn tồn kho.

Lượt dựng lại 1m kế tiếp được triển khai trên volume PostgreSQL mới và kho đối tượng tạm riêng. Kết quả kiểm tra toàn vẹn cho thấy PostgreSQL quét qua 883.192 block không gặp lỗi checksum, còn tệp Parquet đối chứng đọc đủ dữ liệu, khớp mã băm SHA-256 và giải mã bình thường. Ở nhánh khởi tạo, mô hình tồn kho dựng thành công nhưng JVM của Trino dừng đột ngột với tín hiệu `SIGSEGV` khiến luồng khởi tạo chưa hoàn tất. Khi chạy lại đúng nhóm tác vụ bị ảnh hưởng, hai mart khách hàng khớp với bảng fact ở mức 897.403 đơn hàng và 797.806.074.700 VND doanh thu thuần, đồng thời bộ kiểm thử Gold đạt yêu cầu; tuy nhiên, scheduler sau đó thoát với mã 139 trong giai đoạn bảo trì. Bộ minh chứng lưu lại kết quả kiểm tra toàn vẹn nguồn, kho đối tượng và đối soát Gold sau khi chạy lại, và các lần chạy này không được tính vào thời gian so sánh.

**Benchmark lặp lại ở chặng trích và ghi Staging.** Ngày 06/12/2026, nhóm thực hiện chạy tách riêng logic nạp thực tế của 19 bảng trên preset `100k` (gồm 116.990 đơn lịch sử) trên cùng máy với phép thử 1m. Sandbox sử dụng PostgreSQL 16.8, Polaris và MinIO với vùng lưu trữ tạm trong bộ nhớ giới hạn ở 4 GiB; kiểm tra trước khi đo cho thấy PostgreSQL quét 96.291 block không lỗi checksum và đối tượng Parquet kiểm soát đọc lại đủ dữ liệu, khớp mã băm SHA-256. Tập dữ liệu nguồn được giữ nguyên giữa hai chiến lược nạp, bổ sung 1.000 đơn COD mới, 1.000 dòng hàng, 1.000 khoản thanh toán cùng một điều chỉnh tồn kho +7 trong cửa sổ từ 03:00 ngày 04/12 đến trước 03:00 ngày 05/12/2026; theo đó, luồng nạp hằng ngày đọc toàn bộ bảy bảng danh mục và chỉ trích xuất giao dịch phát sinh trong kỳ, còn luồng nạp lại đọc toàn bộ lịch sử đủ điều kiện trên cả 19 bảng tính đến cùng cận trên.

Mỗi phương án được chạy lặp lại ba lần theo từng cặp, đảo ngược thứ tự thực hiện ở cặp thứ hai và không xóa cache giữa các lượt. Các bảng được trích xuất và ghi tuần tự; thời gian đo được là tổng thời lượng chạy các lệnh trích và ghi Iceberg, loại trừ thời gian khởi động, đọc lại, đối soát hoặc điều phối Airflow, đồng thời không chạy Trino trong suốt các lượt đo. Hai phương án nạp khớp nhau hoàn toàn về tập khóa và giá trị băm SHA-256 trên dữ liệu của bảy bảng danh mục cùng toàn bộ giao dịch trong cửa sổ (không tính cột thời điểm nạp). Kết quả đọc kiểm tầng Staging xác nhận có 1.000 đơn không trùng khóa, tổng giá trị đơn hàng, dòng hàng và thanh toán đều đạt 306.074.000 VND cùng mức điều chỉnh tồn kho +7; riêng nhánh nạp lại còn đối soát thêm số dòng hợp lệ của cả 19 bảng với PostgreSQL.

<a id="bang-4-13"></a>

*Bảng 4.13. Benchmark PostgreSQL → Iceberg Staging trên preset 100k*

| Chỉ tiêu | Nạp hằng ngày | Nạp lại toàn bộ lịch sử |
|---|---:|---:|
| Số dòng ghi mỗi lượt | 4.070: 1.069 danh mục + 3.001 giao dịch | 1.838.215 |
| Trung vị thời gian trích và ghi (giây) | 2,61 | 31,09 |
| Khoảng quan sát qua ba lượt (giây) | 2,30–2,71 | 30,40–31,27 |

<a id="hinh-4-28"></a>

![Biểu đồ cột có trục giây bắt đầu từ 0. Thời gian nạp hằng ngày và nạp lại toàn bộ lịch sử lần lượt là 2,61 và 30,40 giây ở lần 1, 2,71 và 31,27 giây ở lần 2, 2,30 và 31,09 giây ở lần 3.](../assets/report/staging-benchmark-100k.png)

*Hình 4.28. Tổng thời gian trích và ghi tuần tự từ PostgreSQL vào Iceberg Staging qua ba lần lặp trên preset 100k. Phạm vi đo loại trừ thời gian đọc lại độc lập và các chặng còn lại của pipeline.*

Trong cấu hình thử nghiệm này, luồng nạp hằng ngày ghi ít hơn 99,78% số dòng, còn trung vị thời gian của luồng nạp lại lớn gấp 11,91 lần. Mức chênh lệch này chỉ phản ánh hiệu quả riêng tại chặng Staging, không phải hệ số tăng tốc của toàn bộ pipeline. Vì Bảng 4.12 đo đến mốc bán hàng trên quy mô và điều kiện vận hành khác, không thể ghép trực tiếp số liệu thời gian giữa hai bảng. Bộ minh chứng lưu chi tiết số đo theo từng bảng và từng lượt chạy, kết quả so sánh dấu kiểm phần dữ liệu chung cùng kết quả kiểm tra tính toàn vẹn.

Ban đầu Trino không khởi động được do bản Jetty trong image sandbox gặp lỗi CRC ở một lớp. Sau khi thay thành phần Jetty bằng bản cùng phiên bản đã kiểm tra checksum, truy vấn Trino xác nhận lại 117.990 dòng đơn hàng tại Staging, gồm đúng 1.000 đơn mới, 306.074.000 VND và mức điều chỉnh kho +7 khớp với số liệu đối soát. Phép đọc này diễn ra sau khi kết thúc đo, không tính vào thời gian thực thi và không chứng minh lỗi JVM ở lượt 1m có cùng nguyên nhân.

**Kiểm tra bổ sung khả năng phục hồi và tính đúng đắn trên preset 1m.** Sau các lượt thử trên, hệ thống dùng cùng mốc chốt cho số dư tồn kho và phép đối chiếu sổ kho. Tiền hoàn được ghi nhận theo ngày hoàn ở Việt Nam, kênh và cửa hàng, đồng thời đối soát giữa hai bảng tổng hợp bán hàng. BI chỉ chuyển sang kỳ mới khi Gold đã vượt qua các phép kiểm bắt buộc.

Ngày 13/12/2026, lượt dựng lại lịch sử số 13 trên môi trường triển khai chính đạt 112/112 tác vụ. Số dòng, khóa và tổng giá trị tại Silver khớp PostgreSQL cho 1.147.317 đơn và 4.218.889 dòng chi tiết đơn. Hai luồng nạp cùng kỳ tiếp theo đạt 31/31 tác vụ danh mục (lượt 14) và 66/66 tác vụ tăng dần (lượt 15); luồng đồng bộ nhận đúng sự kiện công bố của lượt 15 và đạt 84/84 tác vụ (lượt 16). Cả bốn lượt hoàn tất ngay lần đầu, gồm ba bước bảo trì mỗi lượt. Năm phép kiểm Gold đều đạt ở ba lượt có tạo và công bố Gold. Kỳ nạp thử từ 03:00 ngày 12/12 đến trước 03:00 ngày 13/12/2026 theo giờ Việt Nam không có giao dịch mới, nên kết quả xác nhận điều phối và tính nhất quán của dữ liệu hiện có, không đại diện cho độ trễ dưới tải.

Hình 4.29–4.31 được chụp từ giao diện Airflow mở bản sao chỉ đọc của các lượt trên môi trường triển khai chính. Đây là trạng thái và nhật ký lưu lại của ngày 13/12/2026, không phải lượt chạy mới.

<a id="hinh-4-29"></a>

![Bảng Dag Runs hiển thị bốn lượt khởi tạo, nạp danh mục, nạp tăng dần và đồng bộ ở trạng thái Success.](../assets/report/verification-main-p0-runs.png)

*Hình 4.29. Bốn lượt chạy nghiệm thu trên preset 1m. Lượt dựng lại chạy thủ công, hai lượt nạp chạy bù cùng kỳ và lượt đồng bộ được kích hoạt bằng sự kiện. Các mốc hiển thị theo giờ Việt Nam.*

<a id="hinh-4-30"></a>

![Nhật ký tác vụ kiểm tra Gold ghi năm phép kiểm đạt, gồm đối chiếu tồn kho với sổ kho và đối chiếu các bảng tổng hợp bán hàng.](../assets/report/verification-main-p0-gold.png)

*Hình 4.30. Kết quả năm phép kiểm Gold của lượt dựng lại lịch sử. Nhật ký dbt ghi 5 phép kiểm đạt, không có cảnh báo, lỗi hoặc phép kiểm bị bỏ qua.*

<a id="hinh-4-31"></a>

![Màn hình Airflow ghi sự kiện lúc 21:39:05 từ luồng nạp tăng dần và lượt đồng bộ được kích hoạt.](../assets/report/verification-main-p0-asset.png)

*Hình 4.31. Sự kiện công bố Gold kích hoạt lượt đồng bộ. Bản ghi lúc 21:39:05 ngày 13/12/2026 theo giờ Việt Nam liên kết lượt nạp tăng dần số 15 với lượt đồng bộ số 16. Phép đối chiếu dữ liệu sau đồng bộ được trình bày riêng bên dưới.*

<a id="hinh-4-32"></a>

![Thẻ kỳ Gold của dashboard Doanh thu bán lẻ hiển thị ngày nghiệp vụ 13/12/2026, công bố lúc 21:42 giờ Việt Nam, trạng thái Đã đối soát.](../assets/report/verification-main-p0-bi-publication.png)

*Hình 4.32. Kỳ Gold đang phục vụ dashboard Doanh thu bán lẻ. Ảnh chụp thẻ Superset ở chế độ mở rộng trên môi trường triển khai chính. Thẻ hiển thị mốc công bố của lượt đồng bộ số 16: 21:42 ngày 13/12/2026 theo giờ Việt Nam.*

Trên nguồn lịch sử có 25.562 khoản hoàn đủ điều kiện ghi nhận, tổng 5.542.321.700 VND. Trước nạp hằng ngày và sau đồng bộ, hai bảng tổng hợp BI đều khớp PostgreSQL ở cả 360 nhóm ngày hoàn, kênh và cửa hàng. Đọc lại cấu hình BI xác nhận tám dashboard, 75 biểu đồ và tám thẻ kỳ đã đối soát; tài khoản quản lý bán hàng đọc được thẻ trên dashboard được cấp, không đọc được dashboard quản trị. Vai trò quản lý cửa hàng được kiểm riêng trên bản sao, không phải trên môi trường triển khai chính.

<a id="hinh-4-33"></a>

![Terminal hiển thị PostgreSQL và hai mart BI đều có 360 nhóm hoàn tiền, tổng 5.542.321.700 VND mỗi nguồn và không có nhóm lệch.](../assets/report/verification-main-p0-refund-reconciliation.png)

*Hình 4.33. Đối soát tiền hoàn sau đồng bộ trên preset 1m. Ảnh chụp kết quả truy vấn chỉ đọc trên môi trường triển khai chính: so từng nhóm theo ngày hoàn, kênh và cửa hàng, không phát hiện nhóm thiếu hoặc lệch tiền giữa PostgreSQL và hai bảng tổng hợp BI.*

Các phép thử chủ động trên bản sao 1m cho thấy giao dịch mới đến muộn được nạp bù đúng một lần; cập nhật đến muộn của đơn đã có được thu lại trong cửa sổ đọc lùi. Khi ngắt ghi Staging, bản dữ liệu trước đó vẫn đọc được; khi một bảng tổng hợp Gold lỗi, BI giữ kỳ đã công bố và chỉ chuyển kỳ sau khi phục hồi và đối soát. Các ca gây lỗi này không được thực hiện trên môi trường triển khai chính.

<a id="muc-4-8-2"></a>

### **4.8.2. Các giới hạn hiện tại của hệ thống**

Hệ thống hiện mới vận hành trên một máy đơn lẻ. Phép đo 1m chỉ so sánh đến mốc ba bảng bán hàng; phép đo 100k chỉ bao quát chặng Staging. Lượt dựng lại bổ sung xác nhận khả năng đọc, xử lý và đối soát dữ liệu lịch sử, nhưng không xác nhận độ trễ toàn tuyến dưới tải đồng thời. Hai bảng Iceberg từng có đối tượng lỗi đã được dựng lại từ nguồn; nguyên nhân vật lý làm hỏng dữ liệu cũ chưa được xác định. Chưa thử mất cả dịch vụ lưu trữ hoặc khôi phục đồng bộ toàn hệ thống. Giao dịch đến ngoài cửa sổ đọc lùi vẫn cần nạp bù, và dashboard bị giới hạn bởi ngày chốt lịch sử có thể không hiển thị đơn mới từ Console dù Gold đã cập nhật.

Dữ liệu mẫu nước ngoài có khác biệt về đặc thù thị trường và cách định nghĩa một đơn hàng, trong khi các tỷ lệ COD, hủy đơn, đổi trả và sử dụng mã giảm giá vẫn dựa trên giả định; vì vậy, các dashboard nghiệp vụ hiện phản ánh giao dịch mô phỏng chứ chưa đo lường hành vi khách hàng thực tế.

<a id="muc-4-8-3"></a>

### **4.8.3. Hướng nghiên cứu và phát triển trong tương lai**

Hướng phát triển tiếp theo là mở rộng đối soát đầu cuối trên preset 1m qua nhiều kỳ, đồng thời kiểm tra thêm các lỗi ở những tầng khác cùng chu trình xóa hoặc khôi phục dòng. Cần đánh giá cơ chế phát hiện dữ liệu đến muộn để tránh phải dựng lại toàn bộ dữ liệu mỗi lần. Về phía BI, cần mở rộng đối soát bộ lọc và KPI sau nạp sang các biểu đồ và vai trò còn lại, kèm kiểm thử quyền xuất dữ liệu và môi trường triển khai gốc. Trước khi thực hiện đo lại, phải kiểm tra tính toàn vẹn của dữ liệu nguồn và kho đối tượng, rồi đối soát thao tác ghi tồn kho của cả hai chiến lược trên cùng tập đầu vào; sau đó lặp lại phép đo trong điều kiện tải nền được kiểm soát để so sánh độ trễ toàn tuyến và diễn tập sao lưu, khôi phục trước khi triển khai công khai.

Nếu thu thập được dữ liệu giao dịch Việt Nam có quyền sử dụng hợp lệ, cần đánh giá lại các tham số chuyển nguồn trên một mẫu độc lập trước khi dùng kết quả để diễn giải hành vi hoặc hỗ trợ quyết định kinh doanh.

<a id="ket-luan"></a>

## KẾT LUẬN

Đồ án kết nối ba lớp công việc: API giao dịch FastAPI và bộ sinh CLI lịch sử độc lập là hai đường đưa dữ liệu vào PostgreSQL nguồn; Lakehouse lưu, chuẩn hóa và tổng hợp dữ liệu theo kỳ; tầng BI (Superset) trình bày và giải thích kết quả theo ngày và phạm vi được cấp. Một phép phân tích bán hàng có thể truy ngược từ chỉ tiêu trên dashboard đến grain của mart, sự kiện ghi nhận trong fact và trạng thái của giao dịch nguồn. Độ tin cậy của đường đi đó đến từ quy tắc tính và các điểm đối soát, không chỉ từ việc biểu đồ có dữ liệu.

Các đầu ra đã thiết kế bao gồm cả câu hỏi nghiệp vụ và sức khỏe nền tảng. Số đơn, doanh thu, giao đúng hạn và tồn kho được đọc theo những mốc riêng; vai trò xem dashboard và điều kiện lọc theo cửa hàng được kiểm soát ở hai lớp. Dữ liệu mô phỏng phù hợp để lặp lại kịch bản và kiểm tra công thức, nhưng không đại diện cho thị trường thời trang hoặc chứng minh khả năng vận hành ở tải sản xuất. Những nghiệm thu tiếp theo nên đo riêng độ trễ lô, phục hồi sau gián đoạn và tải đồng thời của BI.

Trên cùng một dashboard, hai quản lý nhận đúng số liệu của hai chi nhánh theo truy vấn đối soát độc lập. Phép thử cũng xác nhận việc chuyển phạm vi và thu hồi quyền có hiệu lực với truy vấn mới trong phiên đang mở sau khi đồng bộ quyền.

Phép thử cùng kỳ xác nhận trên tập nhỏ rằng luồng nạp tăng dần chờ nạp danh mục trước khi dựng Gold, đồng thời giữ đúng biên thời gian và cho kết quả khớp PostgreSQL. Minh chứng này bổ sung cho tám màn hình trên tập 1m, nhưng hai phép thử trả lời hai câu hỏi khác nhau: tính đúng của một lượt nạp từ nguồn và khả năng truy vấn, hiển thị các chỉ tiêu trên bản sao dữ liệu lớn hơn.

Ở ca đầu cuối riêng, một đơn COD tạo qua API nghiệp vụ xuất hiện đúng một lần trong Gold; hai chỉ tiêu trên API biểu đồ Superset khớp PostgreSQL sau lượt nạp đầu và giữ nguyên sau khi chạy lại cùng kỳ.

Phép thử checkout độc lập trên FastAPI và PostgreSQL xác nhận hai yêu cầu tranh đơn vị tồn cuối chỉ tạo một đơn. Gửi lại yêu cầu thành công với cùng khóa không tạo thêm bản ghi hoặc trừ tồn lần thứ hai trong phạm vi ca thử.

[Bảng 4.8](#bang-4-8) ghi nhận một lượt thử cô lập trên preset 1m cho ngày 04/12/2026. PostgreSQL và Gold khớp 1.000 đơn online và 197.525.000 VND doanh thu thuần. Trình duyệt Superset hiển thị 1.000 đơn và làm tròn doanh thu thành 198 triệu VND. Luồng nạp tăng dần ở trạng thái `failed` với 61/64 tác vụ thành công do lỗi bảo trì sau Gold. Kiểm tra sau Gold cảnh báo lệch tồn kho trên 19 dòng. Phạm vi xác nhận là hai chỉ tiêu bán hàng của kỳ thử trên môi trường cô lập. Tám dashboard lịch sử và benchmark Staging 100k dùng các lượt thử riêng.

Các ca vận hành cho thấy trạng thái hoàn thành kỹ thuật không thay thế đối soát kỳ nghiệp vụ. Trên bản sao 1m, cửa sổ đọc lùi và nạp bù thu lại dữ liệu đến muộn; việc tách bản Gold công bố giúp BI giữ số liệu đã kiểm trong lúc phục hồi. Trên môi trường triển khai chính, lượt dựng lại và chuỗi nạp–đồng bộ của một kỳ không có giao dịch mới đều thành công; 360 nhóm tiền hoàn khớp PostgreSQL và hai bảng tổng hợp BI. Đây là kết quả kiểm tính đúng đắn, không phải phép đo độ trễ dưới tải.

[Bảng 4.13](#bang-4-13) cho thấy trên tập benchmark 100k, nạp hằng ngày giảm từ 1.838.215 xuống 4.070 dòng cần ghi vào Staging; trung vị thời gian trích và ghi giảm từ 31,09 xuống 2,61 giây qua ba lượt đo cho mỗi phương án. Phần dữ liệu cùng phạm vi khớp sau khi đọc lại. Kết quả định lượng lợi ích của nạp tăng dần về khối lượng và thời gian ở chặng tiếp nhận dữ liệu. Phạm vi đo giới hạn ở Staging trên môi trường thử nghiệm.

<a id="tai-lieu-tham-khao"></a>

# **TÀI LIỆU THAM KHẢO**

[1] https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf — Armbrust, M.; Ghodsi, A.; Xin, R.; Zaharia, M. (2021). Lakehouse: A New Generation of Open Platforms that Unify Data Warehousing and Advanced Analytics. CIDR.
[2] https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques — Kimball Group. Dimensional Modeling Techniques.
[3] https://iceberg.apache.org/spec — Apache Iceberg. Table Specification.
[4] https://airflow.apache.org/docs/apache-airflow/3.3.2/authoring-and-scheduling/assets.html — Apache Airflow 3.3.2. Asset Definitions.
[5] https://superset.apache.org/user-docs/6.1.0/using-superset/creating-your-first-dashboard — Apache Superset 6.1.0. Creating Your First Dashboard.
[6] https://superset.apache.org/admin-docs/6.1.0/security — Apache Superset 6.1.0. Security Configurations.
[7] https://www.kaggle.com/competitions/h-and-m-personalized-fashion-recommendations/data — H&M Group. H&M Personalized Fashion Recommendations: Data. Kaggle.
[8] https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce — Olist. Brazilian E-Commerce Public Dataset by Olist. Kaggle.
[9] https://www.pwc.com/vn/vn/publications/vietnam-publications/voice-of-consumer-2024.html — PwC Việt Nam (2024). Khảo sát Người tiêu dùng tại Châu Á Thái Bình Dương: Báo cáo tại Việt Nam.
[10] https://www.ipsos.com/en-vn/tet-2026-vietnam-festive-hearts-sharper-carts — Ipsos (2026). TẾT 2026 in Vietnam: Festive Hearts, Sharper Carts.
[11] https://ghtk.vn/dich-vu-giao-hang/bang-gia-dich-vu-ghtk/ — Giao Hàng Tiết Kiệm. Bảng giá dịch vụ giao hàng, mục Quy định về thời gian giao – nhận (bản có hiệu lực từ 12 giờ ngày 04/12/2026).
[12] https://ghn.vn/pages/dich-vu-giao-hang — Giao Hàng Nhanh (GHN). Dịch vụ giao hàng.
