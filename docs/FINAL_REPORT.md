# **Thiết kế và triển khai Data Lakehouse phục vụ xử lý và phân tích dữ liệu bán lẻ thời trang đa kênh**

<a id="tom-tat"></a>

## TÓM TẮT

Đồ án xây dựng một Data Lakehouse để phân tích bán lẻ thời trang đa kênh. FastAPI xử lý giao dịch nghiệp vụ và bộ sinh độc lập tạo lịch sử mô phỏng trong PostgreSQL. Airflow điều phối nạp theo lô vào các bảng Iceberg trên MinIO, Polaris quản lý danh mục và quyền truy cập bảng, còn dbt và Trino chuẩn hóa, tổng hợp dữ liệu trước khi Superset trình bày kết quả. Các chỉ tiêu đơn hàng, doanh thu, hoàn tiền và tồn kho được tính theo mốc nghiệp vụ tương ứng.

Các phép thử sử dụng dữ liệu mô phỏng preset 1m với 1.147.317 đơn lịch sử. Trên môi trường triển khai chính, lượt dựng lại lịch sử và chuỗi nạp danh mục, nạp tăng dần, đồng bộ của một kỳ không phát sinh giao dịch mới hoàn thành 293 tác vụ trong bốn lượt, tất cả ngay ở lần thử đầu. Đối soát sau đồng bộ xác nhận 360 nhóm tiền hoàn khớp giữa PostgreSQL và hai bảng tổng hợp BI. Trên bản sao 1m riêng, phép thử chủ động xác nhận có thể nạp bù đơn đến muộn mà không đếm trùng, đồng thời BI giữ kỳ đã đối soát trong lúc phục hồi lỗi Gold.

Tám dashboard được quan sát trên bản sao Iceberg với kỳ lịch sử chốt đến hết ngày 30/06/2026. Phép thử phân quyền trên hai tài khoản quản lý xác nhận mỗi tài khoản truy vấn được dữ liệu trong phạm vi chi nhánh được cấp. Kết quả đánh giá tập trung vào tính đúng đắn của dữ liệu, điều phối và công bố theo kỳ trong môi trường mô phỏng.

Từ khóa: Data Lakehouse, Apache Iceberg, dữ liệu mô phỏng, xử lý theo lô, bán lẻ đa kênh, phân quyền cấp dòng.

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
    - [4.7.2. Dữ liệu mô phỏng và các nguồn tham chiếu](#muc-4-7-2)
    - [4.7.3. Phân tích chi tiết các quy luật hành vi mua hàng OLTP (R01 – R07)](#muc-4-7-3)
    - [4.7.4. Tham số kịch bản và giới hạn chuyển nguồn](#muc-4-7-4)
    - [4.7.5. Hiện thực hóa các quy luật vào bộ sinh dữ liệu](#muc-4-7-5)
    - [4.7.6. Đối soát dữ liệu sinh và ý nghĩa đối với Lakehouse](#muc-4-7-6)
  - [4.8. Đánh giá kết quả, giới hạn hệ thống và hướng phát triển](#muc-4-8)
    - [4.8.1. Đánh giá kết quả đạt được của đề tài](#muc-4-8-1)
    - [4.8.2. Các giới hạn hiện tại của hệ thống](#muc-4-8-2)
    - [4.8.3. Hướng nghiên cứu và phát triển trong tương lai](#muc-4-8-3)
- [KẾT LUẬN](#ket-luan)
- [TÀI LIỆU THAM KHẢO](#tai-lieu-tham-khao)
- [PHỤ LỤC. MINH CHỨNG NGHIỆM THU PRESET 1m](#phu-luc)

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
- [Hình 4.1. Doanh thu bán lẻ, tab Tổng quan: các thẻ KPI, xu hướng tuần và cơ cấu trạng thái đơn trên dữ liệu mô phỏng 1m đến hết 30/06/2026](#hinh-4-1)
- [Hình 4.2. Tổng quan điều hành: bốn thẻ tháng gần nhất và phân tích theo tuần, kênh, điểm bán](#hinh-4-2)
- [Hình 4.3. Vận hành đơn hàng, tab Giao vận: số vận đơn theo kết quả từng tuần và tỷ lệ đúng hạn theo thành phố](#hinh-4-3)
- [Hình 4.4. Tồn kho và bổ sung hàng, tab Tồn hiện tại: giá trị tồn, cơ cấu theo vị trí × danh mục và danh sách vị trí cần xem xét bổ sung](#hinh-4-4)
- [Hình 4.5. Cửa hàng của tôi, tab Bán hàng & Tổng quan: tài khoản thử được giới hạn ở D&K Hồ Chí Minh 1; ảnh dừng trước vùng biểu đồ hiện tên nhân viên](#hinh-4-5)
- [Hình 4.6. Bán hàng tại cửa hàng (POS): doanh thu theo tháng và điểm bán, số đơn theo giờ và cửa hàng](#hinh-4-6)
- [Hình 4.7. Khách hàng và marketing, tab Cohort: tỷ lệ mua lặp lại và tỷ lệ hoạt động theo tháng kể từ lần mua đầu](#hinh-4-7)
- [Hình 4.8. Vận hành nền tảng dữ liệu, tab Tổng quan: số bảng theo tầng, số dòng Bronze hiệu lực và số mart Gold hiện diện trong bản sao](#hinh-4-8)
- [Hình 4.9. Kiểm chứng RLS: tài khoản quản lý A chỉ thấy D&K Hồ Chí Minh 1](#hinh-4-9)
- [Hình 4.10. Kiểm chứng RLS: tài khoản quản lý B mở cùng dashboard nhưng chỉ thấy D&K Hồ Chí Minh 2](#hinh-4-10)
- [Hình 4.11. Phân phối số lần mua H&M kênh online năm 2019 so với Log-series và Poisson](#hinh-4-11)
- [Hình 4.12. Khoảng cách giữa hai lần mua trên dữ liệu H&M 2019](#hinh-4-12)
- [Hình 4.13. Phân phối log lượng bán sản phẩm H&M 2019](#hinh-4-13)
- [Hình 4.14. Số sản phẩm phân biệt mỗi nhóm khách–ngày H&M 2019](#hinh-4-14)
- [Hình 4.15. Tỷ lệ đơn theo giờ địa phương trên dữ liệu Olist 2017](#hinh-4-15)
- [Hình 4.16. Phân phối điểm đánh giá 1–5 sao theo nhóm trễ trên dữ liệu Olist 2017](#hinh-4-16)
- [Hình 4.17. Khoảng thời gian giao theo vùng dùng để cấu hình bộ sinh](#hinh-4-17)
- [Hình 4.18. Bốn lượt chạy nghiệm thu trên Airflow với preset 1m](#hinh-4-18)
- [Hình 4.19. Kỳ Gold đã đối soát trên dashboard Doanh thu bán lẻ](#hinh-4-19)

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
- [Bảng 4.3. Quy mô và đối soát dữ liệu mô phỏng preset 1m](#bang-4-3)
- [Bảng 4.4. Đối chiếu mục tiêu, kết quả và phạm vi kiểm chứng trên preset 1m](#bang-4-4)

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

Để đánh giá tình hình kinh doanh đa kênh, người dùng cần tổng hợp lịch sử giao dịch của từng kênh qua nhiều kỳ. Trong mô hình bán lẻ thời trang của đề tài, hai kênh dùng chung danh mục sản phẩm nhưng khác nơi xuất hàng. Đơn trực tuyến lấy hàng từ kho trung tâm, còn đơn tại quầy lấy hàng từ kho chi nhánh bán hàng.

Chẳng hạn, một đơn đặt vào cuối tháng và giao sang tháng sau có thể được tính vào số đơn của tháng trước nhưng chỉ đủ điều kiện ghi nhận doanh thu trong tháng sau. Dùng ngày đặt đơn cho cả hai chỉ tiêu sẽ làm sai doanh thu từng tháng. Số đơn cũng có thể bị đếm trùng khi mỗi dòng hàng được tính như một đơn. Nếu chạy trực tiếp trên nguồn, truy vấn tổng hợp lịch sử còn có thể cạnh tranh tài nguyên với thao tác ghi đơn. Khi khai thác báo cáo chung, người dùng tại mỗi chi nhánh chỉ được xem dữ liệu thuộc phạm vi được cấp quyền.

Đề tài xây dựng nền tảng Data Lakehouse tách khỏi ứng dụng giao dịch. Dữ liệu được nạp theo lô để phục vụ phân tích. Mỗi chỉ tiêu có quy tắc tính, mức chi tiết và ngày nghiệp vụ thống nhất. Hệ thống kiểm soát quyền mở báo cáo theo vai trò và giới hạn dữ liệu hiển thị theo chi nhánh.

<a id="muc-1-2"></a>

## **1.2. Mục tiêu nghiên cứu**

Mục tiêu chung của đề tài là xây dựng và thử nghiệm cục bộ nền tảng Data Lakehouse phục vụ phân tích bán lẻ thời trang đa kênh mô phỏng tại Việt Nam, bảo đảm có thể kiểm chứng tính nhất quán của dữ liệu từ giao dịch nguồn đến báo cáo.

1. **Bảo đảm tính toàn vẹn của giao dịch.** Trạng thái đơn hàng, thanh toán, giao nhận, hủy và trả hàng phải phù hợp với quy tắc nghiệp vụ. Sau mỗi giao dịch, số dư tồn kho ở nơi xuất hoặc nhận lại hàng phải khớp với sổ biến động. Khi nhiều yêu cầu mua hàng diễn ra đồng thời, số lượng bán không vượt quá tồn khả dụng. Gửi lại yêu cầu đặt hàng với cùng khóa chống lặp không tạo thêm đơn.

2. **Chuẩn hóa các chỉ số phân tích (KPI).** Ngày ghi nhận doanh thu là ngày đơn hàng đáp ứng cả hai điều kiện hoàn tất và đã thanh toán. Ngày đặt đơn, ngày ghi nhận doanh thu và ngày hoàn tiền được xác định theo giờ Việt Nam. Các giá trị tiền tệ tính bằng VND phải khớp với số liệu đối soát từ nguồn trong cùng kỳ.

3. **Kiểm soát chất lượng quy trình nạp dữ liệu.** Nạp khởi tạo phải bảo đảm dữ liệu khớp với nguồn, nạp tăng dần phải phản ánh đầy đủ thay đổi trong kỳ. Quy trình phải đồng bộ dữ liệu giữa các tầng, kiểm tra chất lượng trước khi công bố và cho phép phục hồi sau lỗi, chạy lại mà không tạo bản ghi trùng.

4. **Cung cấp báo cáo theo phạm vi được cấp quyền.** Người dùng phải xem được chỉ tiêu theo đúng ngày nghiệp vụ. Trong từng kịch bản kiểm thử, tài khoản chỉ mở được dashboard thuộc vai trò của mình và chỉ xem được các dòng dữ liệu thuộc chi nhánh được phép truy cập.

<a id="muc-1-3"></a>

## **1.3. Nhiệm vụ nghiên cứu**

1. **Phân tích nghiệp vụ** của hai kênh bán hàng, xác định nơi xuất kho, điều kiện chuyển trạng thái đơn, ghi nhận thanh toán, giao nhận, hủy đơn, kiểm định hàng trả và hoàn tiền.

2. **Nghiên cứu kiến trúc Lakehouse**, làm rõ vai trò của kho đối tượng, định dạng bảng mở, danh mục quản lý bảng và công cụ truy vấn SQL.

3. **Thiết kế hệ thống nguồn** gồm cơ sở dữ liệu quan hệ, dịch vụ giao dịch, quy tắc cập nhật tồn kho và quyền thao tác theo chủ đơn hoặc chi nhánh.

4. **Phân tích dữ liệu tham chiếu và xây dựng bộ sinh** dữ liệu mô phỏng theo các quy luật lựa chọn từ H&M và Olist.

5. **Xây dựng quy trình nạp và biến đổi dữ liệu** theo lô, gồm nạp khởi tạo, nạp tăng dần, đồng bộ cấu trúc và khóa, kiểm tra chất lượng và phục hồi khi gặp lỗi.

6. **Thiết kế mô hình chiều và xây dựng báo cáo**, xác định mức chi tiết của từng bảng sự kiện, các chiều dùng chung, công thức KPI và quyền khai thác.

7. **Kiểm thử và đối soát** giao dịch, dữ liệu qua các tầng, chỉ tiêu báo cáo và phạm vi truy cập của từng tài khoản thử nghiệm.

<a id="muc-1-4"></a>

## **1.4. Đối tượng và phạm vi nghiên cứu**

**Đối tượng nghiên cứu** là dữ liệu và quy trình xử lý giao dịch, biến đổi dữ liệu và tổng hợp chỉ tiêu trong hệ thống bán lẻ thời trang đa kênh mô phỏng tại Việt Nam. Đề tài xem xét mối liên hệ giữa từng giao dịch tại nguồn với số liệu trên báo cáo.

**Phạm vi nghiên cứu:**

- **Nghiệp vụ.** Đề tài xét sản phẩm có biến thể theo màu sắc và kích cỡ, đơn trực tuyến và tại quầy, thanh toán, giao nhận, hủy đơn, trả hàng, hoàn tiền và biến động tồn kho. VietQR chỉ được mô phỏng ở mức trạng thái. Với đơn thanh toán khi nhận hàng (COD), việc xác nhận đơn chưa đồng nghĩa với việc đã thu tiền. Hệ thống không kết nối cổng thanh toán hoặc đơn vị vận chuyển thật.

- **Dữ liệu.** Luồng phân tích chỉ lấy các bảng nghiệp vụ cần thiết từ nguồn PostgreSQL, loại trừ thông tin xác thực. Các phép thử sử dụng bộ dữ liệu mô phỏng theo cấu hình 1m. H&M và Olist chỉ cung cấp căn cứ lựa chọn quy luật sinh dữ liệu. Ngày chốt 30/06/2026 chỉ áp dụng cho dashboard phân tích lịch sử.

- **Ứng dụng.** API xử lý giao dịch. Platform Console phục vụ mô phỏng thao tác qua API và quản trị quyền. Apache Superset cung cấp biểu đồ và dashboard. Đề tài không xây dựng trang web bán hàng cho khách hoặc giao diện bán hàng tại quầy (POS) riêng.

- **Kỹ thuật.** Hệ thống được triển khai cục bộ trên một máy bằng Compose. Dữ liệu được nạp và biến đổi theo lô qua các tầng Staging, Bronze, Silver và Gold.

- **Đánh giá.** Kết quả nghiệm thu trên môi trường chính được xem xét riêng với kết quả thử nghiệm chủ động trên bản sao 1m. Phạm vi kiểm chứng quyền truy cập giới hạn ở các tổ hợp vai trò và chi nhánh được thử. Kết quả không được suy rộng cho thị trường thực tế, hiệu năng cụm đa nút hoặc khả năng chịu tải khi vận hành trong môi trường sản xuất.

<a id="muc-1-5"></a>

## **1.5. Tổng quan các công trình liên quan**

Armbrust và cộng sự đề xuất kiến trúc Lakehouse nhằm kết hợp khả năng lưu trữ dữ liệu bằng định dạng tệp mở với các chức năng quản lý và truy vấn thường có trong kho dữ liệu [1]. Đề tài kế thừa nguyên tắc tách lưu trữ khỏi tính toán, tổ chức dữ liệu trên kho đối tượng và sử dụng lớp quản lý bảng để phục vụ truy vấn. Phạm vi thử nghiệm trên một máy không bao gồm việc tái lập các phép đo hiệu năng của công trình.

Phương pháp mô hình hóa chiều của Kimball Group lấy việc xác định mức chi tiết của từng bảng sự kiện làm cơ sở lựa chọn các chiều và đại lượng đo. Phương pháp này phân biệt đại lượng cộng tính, bán cộng tính và phi cộng tính, đồng thời hướng dẫn tổ chức các chiều dùng chung giữa nhiều quy trình nghiệp vụ [2]. Đề tài áp dụng cách phân loại trên để tách sự kiện đơn hàng khỏi dòng hàng và xác định cách tổng hợp tồn kho. Chẳng hạn, cộng số dư cuối ngày qua nhiều ngày sẽ làm sai lượng tồn tại thời điểm cần báo cáo.

Đặc tả Apache Iceberg mô tả cách công cụ đọc dựa vào snapshot, manifest list và manifest để xác định tập tệp thuộc một trạng thái bảng. Mỗi lần xác nhận thay đổi chỉ có hiệu lực nguyên tử trong phạm vi một bảng [3]. Vì vậy, khi sử dụng Iceberg để quản lý các bảng trên kho đối tượng, đề tài vẫn cần kiểm tra tính nhất quán giữa các bảng trước khi công bố dữ liệu.

Tài liệu Apache Airflow hướng dẫn dùng Asset để biểu diễn quan hệ phụ thuộc giữa các tác vụ thông qua dữ liệu mà chúng tạo ra hoặc sử dụng [4]. Trong đề tài, khi lượt nạp tăng dần công bố thành công dữ liệu ở tầng Gold, tác vụ công bố phát sự kiện cập nhật Asset để kích hoạt luồng đồng bộ.

Tài liệu Apache Superset hướng dẫn xây dựng biểu đồ và dashboard từ tập dữ liệu phân tích [5]. Tài liệu về bảo mật phân biệt quyền truy cập tài nguyên theo vai trò (RBAC) với quyền xem dữ liệu ở cấp dòng (RLS) [6]. Đề tài áp dụng hai cơ chế này để kiểm tra riêng quyền mở dashboard và phạm vi chi nhánh hiển thị trên đó.

Đề tài tập trung tích hợp các phương pháp và công nghệ trên, không đề xuất kiến trúc mới. Do báo cáo được lập theo kỳ và không cần thu nhận liên tục các thay đổi từ nguồn, đề tài chọn nạp tăng dần theo lô. Đánh đổi của lựa chọn này là độ trễ từ khi dữ liệu thay đổi đến khi lô tương ứng được xử lý và kiểm tra xong.

<a id="muc-1-6"></a>

## **1.6. Kết quả dự kiến đạt được**

1. **Hồ sơ thiết kế** gồm đặc tả nghiệp vụ, ma trận chuyển trạng thái đơn hàng, mô hình dữ liệu nguồn, kiến trúc Lakehouse và công thức KPI.

2. **API giao dịch và Platform Console** phục vụ mô phỏng giao dịch, theo dõi trạng thái đơn, biến động tồn kho và quản trị quyền.

3. **Bộ sinh dữ liệu mô phỏng** theo cấu hình 1m cho hai kênh bán hàng.

4. **Hệ thống Lakehouse** hỗ trợ nạp khởi tạo, nạp tăng dần, kiểm tra chất lượng và phục hồi quy trình nạp.

5. **Mô hình chiều và Data Mart** phục vụ tổng hợp chỉ tiêu theo mức chi tiết và ngày nghiệp vụ đã xác định.

6. **Dashboard phân quyền** phục vụ theo dõi vận hành và phân tích lịch sử theo vai trò, chi nhánh.

7. **Hồ sơ kết quả kiểm thử và đối soát** giao dịch, dữ liệu qua các tầng, KPI và quyền truy cập trên từng môi trường thử nghiệm.

<a id="chuong-2"></a>

# **CHƯƠNG 2. CƠ SỞ LÝ THUYẾT VÀ CÔNG NGHỆ ÁP DỤNG**

<a id="muc-2-1"></a>

## **2.1. Tổng quan về thương mại điện tử và bán hàng đa kênh**

<a id="muc-2-1-1"></a>

### **2.1.1. Mô hình thương mại điện tử và bán hàng đa kênh**

Đề tài mô hình hóa và phân tích giao dịch trực tuyến và tại quầy (POS). Hai kênh dùng chung danh mục sản phẩm và biến thể nhưng có quy trình thực hiện đơn riêng. Phạm vi nghiên cứu chưa bao gồm tích hợp sàn thương mại điện tử hay nhận diện hành trình khách hàng xuyên kênh.

Mỗi tổ hợp màu sắc và kích cỡ của một mẫu thời trang có một mã biến thể (SKU) dùng chung để so sánh lượng bán giữa hai kênh. Tồn kho được quản lý riêng theo biến thể và vị trí. Mỗi đơn gắn với kênh bán và nơi xuất hàng ngay khi khởi tạo. Đơn trực tuyến trừ tồn ở kho trung tâm, còn đơn POS trừ tồn tại chi nhánh bán hàng.

<a id="muc-2-1-2"></a>

### **2.1.2. Quy trình quản lý bán hàng, đơn hàng và tồn kho**

Đơn trực tuyến trải qua các bước đặt hàng, xác nhận, giao nhận và hoàn tất, với các nhánh hủy hoặc trả hàng. Trạng thái đơn, thanh toán và biến động kho được theo dõi riêng. Với thanh toán khi nhận hàng (COD), xác nhận đơn chưa phát sinh khoản thu. VietQR chỉ mô phỏng thanh toán nội bộ, không có xác nhận từ ngân hàng.

Khi nhận đơn, hệ thống kiểm tra tồn khả dụng tại nơi xuất hàng, phân biệt với tồn vật lý. Hủy đơn hợp lệ sẽ khôi phục lượng tồn đã trừ. Chỉ đơn đã thu tiền mới được xét hoàn theo điều kiện. Khi khách yêu cầu trả hàng, hệ thống tiếp nhận và kiểm định hàng trước khi quyết định hoàn. Chỉ lượng đạt kiểm định được nhập lại kho và dùng để tính tiền hoàn. Sổ biến động giúp đối chiếu số dư từng biến thể tại từng vị trí.

<a id="muc-2-1-3"></a>

### **2.1.3. Vai trò của phân tích dữ liệu trong hoạt động kinh doanh**

Dữ liệu giao dịch sau chuẩn hóa cho phép so sánh doanh thu giữa các kênh, xác định biến thể có tỷ lệ trả cao và tính lãi gộp sau hoàn trả.

Kết hợp dữ liệu bán hàng và giao nhận giúp đối chiếu tỷ lệ giao trễ, hủy đơn và trả hàng theo khu vực. Các tỷ lệ cùng tăng chưa đủ chứng minh quan hệ nhân quả. Đề tài tách truy vấn lịch sử khỏi hệ thống giao dịch để tránh ảnh hưởng đến xử lý đơn.

<a id="muc-2-1-4"></a>

### **2.1.4. Hệ thống chỉ số KPI trong thương mại điện tử**

Mỗi chỉ số hiệu suất (KPI) có đối tượng đo, mức chi tiết và thời điểm ghi nhận riêng. Ngày nghiệp vụ tính theo giờ Việt Nam, tiền tệ tính bằng đồng Việt Nam (VND).

- **Số đơn hiệu lực và giá trị đặt hàng.** Số đơn hiệu lực tính theo ngày đặt, bao gồm cả đơn sau đó bị hủy, nhằm phản ánh số lượt đặt hàng. Giá trị đặt hàng bằng tiền hàng sau giảm giá cộng với phí giao hàng khách phải trả.
- **Doanh thu hàng hóa.** Doanh thu tính theo tiền hàng sau khi trừ giảm giá phân bổ cho từng dòng sản phẩm, loại trừ phí giao hàng. Ngày ghi nhận là ngày muộn hơn giữa ngày hoàn tất đơn và ngày thanh toán thành công.
- **Hoàn tiền thành công và doanh thu thuần.** Khoản hoàn chỉ được tính giảm trừ khi giao dịch hoàn thành công và đơn tương ứng đã từng được ghi nhận doanh thu. Khoản giảm trừ tính theo ngày hoàn tiền. Doanh thu thuần bằng doanh thu hàng hóa trừ số tiền hoàn thành công trong cùng kỳ.
- **Lãi gộp.** Lãi gộp bằng doanh thu thuần trừ giá vốn hàng bán sau khi điều chỉnh giảm giá vốn của phần hàng trả đạt kiểm định nhập kho. Chỉ số này chưa trừ chi phí vận hành, tiếp thị và nhân sự nên khác với lợi nhuận ròng.
- **Tồn chốt cuối kỳ.** Số dư được xác định theo ngày chốt, vị trí kho và biến thể. Đây là đại lượng bán cộng tính, có thể cộng giữa các kho hoặc biến thể tại cùng ngày chốt nhưng không cộng dồn số dư qua nhiều ngày.
- **Tỷ lệ giao hàng đúng hạn.** Tỷ lệ bằng số vận đơn giao đúng hạn chia cho tổng số vận đơn giao thành công trong kỳ. Khi tổng hợp nhiều ngày hoặc chi nhánh, cần cộng riêng tử số và mẫu số trước khi chia để giữ đúng trọng số theo số vận đơn.

Xét một đơn trực tuyến giả định đặt ngày 30/11, gồm một áo sơ mi và một quần tây. Mỗi sản phẩm có đơn giá 500.000 VND và giá vốn 300.000 VND. Tổng tiền hàng trước giảm giá là 1.000.000 VND. Mức giảm toàn đơn 100.000 VND tương ứng 10% giá trị hàng, phân bổ cho mỗi dòng 50.000 VND. Phí giao hàng là 30.000 VND. Khách chọn COD và đơn mới được xác nhận trong ngày đặt.

- **Ngày 30/11**, hệ thống ghi nhận một đơn hiệu lực với giá trị đặt hàng bằng 1.000.000 − 100.000 + 30.000 = 930.000 VND. Do đơn chưa giao và chưa thu tiền, doanh thu hàng hóa tháng 11 của đơn bằng 0 VND.
- **Ngày 02/12**, đơn được giao thành công, hoàn tất và thu đủ tiền COD. Doanh thu hàng hóa bằng 1.000.000 − 100.000 = 900.000 VND, tương ứng 450.000 VND mỗi dòng sau phân bổ giảm giá. Phí giao hàng 30.000 VND được loại khỏi doanh thu hàng hóa.
- **Ngày 05/12**, khách trả áo sơ mi. Áo đạt kiểm định nhập lại kho và khách được hoàn thành công 450.000 VND. Doanh thu thuần tháng 12 của đơn bằng 900.000 − 450.000 = 450.000 VND. Giá vốn sau điều chỉnh bằng 600.000 − 300.000 = 300.000 VND. Lãi gộp bằng 450.000 − 300.000 = 150.000 VND.

Nối một dòng đầu đơn với hai dòng sản phẩm trên sẽ lặp mã đơn và phí giao hàng. Nếu đếm dòng và cộng phí sau khi nối, kết quả sai là hai đơn và 60.000 VND phí giao hàng. Cần tính riêng ở cấp đơn hoặc tổng hợp chi tiết về một dòng mỗi đơn trước khi nối.

<a id="muc-2-2"></a>

## **2.2. Kiến trúc và công nghệ của lớp giao dịch nguồn**

<a id="muc-2-2-1"></a>

### **2.2.1. Dịch vụ giao dịch và giao diện REST API**

REST tổ chức giao diện dịch vụ theo tài nguyên như giỏ hàng, đơn hàng và thanh toán. Mỗi yêu cầu cung cấp thông tin cần thiết để xác định tài nguyên và thao tác.

Platform Console gọi API của FastAPI để mô phỏng bán hàng trực tuyến, bán tại quầy và quản trị quyền. FastAPI xác thực, kiểm tra quyền và áp dụng quy tắc nghiệp vụ. Bộ sinh lịch sử độc lập ghi trực tiếp dữ liệu mô phỏng vào PostgreSQL.

Giá và tồn tra cứu có thể thay đổi. Khi đặt hàng, dịch vụ tính lại tiền theo giá hiện hành và kiểm tra tồn khả dụng trước khi trừ kho. Tạo đơn, ghi thanh toán, lưu lịch sử trạng thái và ghi biến động kho thuộc cùng một giao dịch. Các lần gọi API riêng biệt không dùng chung giao dịch này.

Khi máy chủ đã ghi nhận đơn hàng nhưng phản hồi bị mất trên đường truyền, bên gọi có thể gửi lại yêu cầu và vô tình tạo đơn trùng. Để hạn chế rủi ro này, API đặt hàng yêu cầu một khóa chống lặp cho mỗi lần đặt hàng. Bên gọi dùng lại khóa khi gửi lại yêu cầu của cùng lần đặt và dùng khóa mới cho lần đặt tiếp theo.

Sau khi kiểm tra quyền và điều kiện áp dụng, dịch vụ tra khóa chống lặp. Nếu khóa đã gắn với đơn của cùng khách, dịch vụ trả về trạng thái hiện tại của đơn hàng và thanh toán. Nếu khóa thuộc khách khác, dịch vụ báo xung đột. Cơ chế này chỉ áp dụng khi đặt hàng, không so sánh nội dung yêu cầu hay bảo đảm phản hồi giống lần đầu.

<a id="muc-2-2-2"></a>

### **2.2.2. Cơ sở dữ liệu giao dịch OLTP**

PostgreSQL xử lý giao dịch trực tuyến (OLTP), dùng giao dịch và ràng buộc toàn vẹn tham chiếu để duy trì quan hệ giữa đơn, dòng hàng, thanh toán và tồn kho.

Bốn thuộc tính ACID chi phối việc ghi dữ liệu. Tính nguyên tử bảo đảm mọi thay đổi trong giao dịch cùng được ghi hoặc cùng hoàn tác. Tính nhất quán đòi hỏi dữ liệu sau giao dịch thỏa các ràng buộc. Tính cô lập kiểm soát ảnh hưởng giữa các giao dịch đồng thời. Tính bền vững bảo đảm thay đổi đã xác nhận vẫn được lưu sau sự cố.

Để tránh bán đơn vị hàng cuối cho hai đơn đồng thời, hệ thống khóa dòng tồn theo biến thể và vị trí, kiểm tra lượng khả dụng, trừ tồn và ghi sổ trong cùng giao dịch. Nếu ghi sổ thất bại, phần trừ tồn cũng được hoàn tác. Nhiều yêu cầu cùng khóa một dòng có thể làm tăng thời gian chờ.

<a id="muc-2-2-3"></a>

### **2.2.3. Xác thực, phân quyền và bảo mật hệ thống**

Xác thực xác định danh tính của người gửi yêu cầu, còn phân quyền xác định những thao tác người đó được phép thực hiện. Với các yêu cầu ghi được bảo vệ, dịch vụ kiểm tra mã chống giả mạo yêu cầu liên trang (CSRF) để ngăn trang khác lợi dụng phiên đăng nhập của người dùng để gửi yêu cầu ghi.

Quyền phụ thuộc vào vai trò, chủ sở hữu tài nguyên và phạm vi chi nhánh. Khách chỉ xem đơn của mình và yêu cầu hủy khi trạng thái cho phép. Với bán hàng POS và điều chỉnh tồn, dịch vụ kiểm tra cả quyền thao tác lẫn chi nhánh liên quan.

<a id="muc-2-3"></a>

## **2.3. Kiến trúc và công nghệ lưu trữ Data Lakehouse**

<a id="muc-2-3-1"></a>

### **2.3.1. Tổng quan về kiến trúc Data Lakehouse**

Data Lakehouse kết hợp khả năng lưu trữ dữ liệu theo định dạng mở với cơ chế quản lý bảng phục vụ truy vấn phân tích. Công trình của Armbrust và cộng sự trình bày cách tổ chức nhiều loại tải phân tích trên cùng nền lưu trữ, qua đó hạn chế việc duy trì các bản sao dữ liệu riêng cho từng công cụ [1].

Lớp lưu trữ chứa dữ liệu và siêu dữ liệu bảng. Việc tách lưu trữ khỏi tính toán cho phép các công cụ nạp, biến đổi và truy vấn dựa vào cùng siêu dữ liệu để xác định tập dữ liệu cần đọc hoặc công bố thay đổi.

PostgreSQL xử lý giao dịch, còn Lakehouse chỉ nhận các bảng và cột được chọn để phân tích kinh doanh (BI). Do công bố theo lô, báo cáo có thể chưa hiển thị đơn mới ghi ở nguồn. Đề tài không so sánh chi phí hay hiệu năng với kho dữ liệu truyền thống.

<a id="muc-2-3-2"></a>

### **2.3.2. Mô hình kiến trúc dữ liệu phân tầng Medallion**

Mô hình Medallion phân tầng dữ liệu theo mức độ chuẩn hóa và mục đích sử dụng. Đề tài bổ sung vùng đệm Staging trước ba tầng Bronze, Silver và Gold để tách dữ liệu từng lượt nạp.

- **Staging** tiếp nhận dữ liệu trích xuất từ PostgreSQL. Mỗi lượt nạp thay thế toàn bộ nội dung của từng bảng Staging có dữ liệu được trích xuất trong lượt đó.
- **Bronze** giữ cấu trúc gần với nguồn và lưu phiên bản hiện tại theo khóa chính. Khi quá trình đồng bộ phát hiện một khóa giao dịch không còn ở nguồn, Bronze giữ khóa và đánh dấu xóa mềm. Nếu bản ghi thay đổi nhiều lần giữa hai kỳ nạp, Bronze không thể tái tạo mọi trạng thái trung gian.
- **Silver** chuẩn hóa kiểu định danh và thời gian, giữ dấu thời gian theo UTC. Tầng này bảo toàn mức chi tiết, tập khóa và dấu xóa để đối chiếu từng bảng với Bronze.
- **Gold** xác định ngày nghiệp vụ theo giờ Việt Nam và tổ chức dữ liệu thành bảng sự kiện, bảng chiều cùng các bảng tổng hợp theo chủ đề (mart). Các quy tắc ghi nhận doanh thu, hoàn tiền và tồn cuối kỳ được áp dụng ở mức chi tiết phù hợp trước khi cung cấp dữ liệu cho báo cáo.

Việc giữ mức chi tiết ở Silver và chỉ tổng hợp theo nhu cầu tại Gold giúp đối chiếu chỉ số với các bản ghi cấu thành. Khả năng truy nguyên này vẫn phụ thuộc vào các trạng thái nguồn mà Bronze đã thu nhận.

<a id="muc-2-3-3"></a>

### **2.3.3. Lưu trữ Object Storage và định dạng bảng mở Apache Iceberg**

MinIO là kho lưu trữ đối tượng tương thích S3, chứa tệp dữ liệu Parquet và siêu dữ liệu bảng. Parquet hỗ trợ nén và đọc chọn lọc theo cột. Khi tổng hợp doanh thu theo biến thể, công cụ truy vấn chỉ cần đọc các cột dùng để lọc, nhóm và tính tiền.

Parquet quy định cách lưu dữ liệu trong từng tệp. Apache Iceberg dùng ảnh chụp trạng thái bảng (snapshot) để xác định tập tệp cần đọc. Mỗi snapshot tham chiếu đến một danh sách manifest (manifest list). Các manifest mô tả tệp dữ liệu thuộc snapshot, giúp công cụ truy vấn tìm tệp mà không cần quét toàn bộ thư mục.

Tác vụ có thể ghi tệp mới trước, nhưng chỉ công bố trạng thái bảng mới khi xác nhận thành công thay đổi siêu dữ liệu. Truy vấn đã chọn snapshot vẫn đọc tập tệp tương ứng. Tính nguyên tử chỉ áp dụng cho từng bảng Iceberg [3]. Nếu lượt cập nhật nhiều bảng gặp lỗi giữa chừng, các bảng có thể thuộc những kỳ khác nhau. Luồng xử lý cần kiểm soát thứ tự phụ thuộc và điều kiện công bố cho BI.

Polaris đóng vai trò REST Catalog, quản lý danh mục bảng Iceberg và kiểm tra quyền tập trung. Công cụ xử lý tra cứu bảng qua Polaris và nhận thông tin xác thực lưu trữ tạm thời giới hạn trong phạm vi bảng được phép truy cập.

<a id="muc-2-3-4"></a>

### **2.3.4. Mô hình dữ liệu phân tích Kimball**

Tại Gold, đề tài áp dụng mô hình chiều của Kimball [2]. Bảng sự kiện (fact) lưu sự kiện nghiệp vụ hoặc số dư cần đo lường. Bảng chiều (dimension) cung cấp thuộc tính để lọc, nhóm và diễn giải số liệu. Nguồn giao dịch vẫn dùng mô hình quan hệ để cập nhật từng đối tượng nghiệp vụ.

Khi thiết kế bảng sự kiện, cần xác định mức hạt dữ liệu (grain), tức ý nghĩa của một dòng, trước khi chọn khóa chiều và đại lượng đo lường [2]. Các bảng tại Gold có mức hạt như sau.

- **Đơn hàng.** Mỗi dòng biểu diễn một đơn, chứa trạng thái tổng thể và phí giao hàng. Đây là cấp tính số đơn hiệu lực và giá trị đặt hàng.
- **Dòng đơn hàng.** Mỗi dòng biểu diễn một dòng sản phẩm trong đơn, gắn với biến thể, số lượng, đơn giá, giảm giá phân bổ và giá vốn. Mức hạt này cho phép phân tích doanh thu và lãi gộp theo sản phẩm.
- **Vận đơn.** Mỗi dòng biểu diễn một vận đơn, kể cả khi có nhiều lần thử giao. Cách tổ chức này giữ đúng đơn vị đếm khi tính tỷ lệ giao đúng hạn.
- **Dòng trả hàng và đánh giá.** Hai bảng riêng lần lượt ghi nhận từng dòng sản phẩm trả kèm trạng thái kiểm định và từng đánh giá của khách hàng.
- **Ảnh chụp tồn kho.** Mỗi dòng biểu diễn số dư của một biến thể tại một vị trí vào ngày chốt, dùng để xác định tồn cuối kỳ.

Mức hạt và chiều phân tích quyết định cách tổng hợp. Tiền hàng sau giảm giá là đại lượng cộng tính, có thể cộng qua các dòng bán đủ điều kiện ghi nhận. Tồn kho là đại lượng bán cộng tính. Tổng tồn của hai chi nhánh cùng ngày phản ánh lượng hàng tại hai nơi, còn cộng số dư qua nhiều ngày có thể tính lặp cùng một đơn vị hàng. Tỷ lệ giao đúng hạn không có tính cộng tính, nên phải tính lại từ số vận đơn.

Các chiều dùng chung (conformed dimensions) như thời gian, biến thể, chi nhánh hoặc kho và khách hàng giúp các bảng sự kiện sử dụng cùng tiêu chí phân nhóm. Khi so sánh lượng bán với lượng trả theo biến thể, từng bảng được tổng hợp về cùng mức chi tiết trước khi kết hợp. Các mart lưu kết quả tổng hợp theo chủ đề để giảm số phép nối phải thực hiện mỗi lần truy vấn báo cáo.

<a id="muc-2-4"></a>

## **2.4. Công nghệ thu thập và xử lý dữ liệu lớn**

<a id="muc-2-4-1"></a>

### **2.4.1. Thu thập và xử lý dữ liệu theo lô với PyIceberg và dbt**

Mỗi lô có phạm vi dữ liệu xác định để đối soát với nguồn trước khi công bố báo cáo theo kỳ.

Tác vụ trích xuất đọc PostgreSQL bằng tài khoản chỉ đọc riêng. PyIceberg ghi vào Staging rồi cập nhật Bronze qua Polaris. Lần nạp đầu dùng một mốc chung để đối soát số dòng, tổng tiền và sổ kho trước khi ghi Bronze. Các lượt sau chụp lại toàn bộ danh mục và nạp tăng dần giao dịch.

dbt quản lý các mô hình SQL và quan hệ phụ thuộc từ bước chuẩn hóa tại Silver đến xây dựng bảng sự kiện, bảng chiều và mart tại Gold. dbt biên dịch mô hình thành SQL để Trino thực thi trên Iceberg. Việc quản lý phụ thuộc giúp kiểm thử và tái tạo bảng phân tích từ tầng trước.

<a id="muc-2-4-2"></a>

### **2.4.2. Đồng bộ thay đổi nguồn**

Mỗi kỳ nạp tăng dần chọn giao dịch theo thời điểm tạo hoặc cập nhật trong cửa sổ nửa mở `[đầu, cuối)`. Cửa sổ bao gồm mốc đầu. Bản ghi đúng mốc cuối được xét từ kỳ kế tiếp.

Một giao dịch có thể mang thời điểm cập nhật trước mốc cuối nhưng chỉ được PostgreSQL xác nhận sau khi tác vụ đã quét qua cửa sổ. Nếu kỳ sau đọc từ mốc cuối đó, bản ghi sẽ bị bỏ sót. Vì vậy, tác vụ sử dụng khoảng đọc lùi hữu hạn bao phủ dữ liệu kỳ trước và hợp nhất bản ghi theo khóa tại Bronze. Cơ chế này chỉ bù được những thay đổi còn nằm trong phạm vi đọc lại.

Truy vấn theo thời điểm cập nhật không phát hiện bản ghi đã bị xóa vật lý. Luồng đồng bộ so tập khóa giao dịch ở nguồn với Bronze, đánh dấu xóa mềm cho khóa mất và nạp lại bản ghi khi khóa xuất hiện trở lại. Với danh mục, lượt nạp toàn bộ phản ánh tập khóa hiện có.

Khi lược đồ nguồn thay đổi, hệ thống không tự động nạp cột mới chưa được phê duyệt để duy trì cấu trúc mà các mô hình phía sau sử dụng.

So với thu thập dữ liệu thay đổi (CDC) từ nhật ký giao dịch, nạp theo cửa sổ dễ kiểm soát phạm vi và không cần đọc liên tục nhật ký ghi trước (WAL) của PostgreSQL. Tuy nhiên, hệ thống phụ thuộc vào độ tin cậy của dấu thời gian và chỉ thấy trạng thái lúc trích xuất nên có thể bỏ qua phiên bản trung gian. Độ trễ báo cáo gồm thời gian chờ kỳ nạp, xử lý và công bố mart.

<a id="muc-2-4-3"></a>

### **2.4.3. Điều phối luồng dữ liệu tự động với Apache Airflow**

Apache Airflow biểu diễn quan hệ phụ thuộc giữa các tác vụ bằng đồ thị có hướng không chu trình (DAG). Việc chia tác vụ theo bảng hoặc mô hình giúp xác định bước gặp lỗi và những bước phụ thuộc chưa thể tiếp tục. Asset biểu diễn một đầu ra dữ liệu logic. Sự kiện cập nhật Asset có thể kích hoạt luồng xử lý tiếp theo mà không trực tiếp vận chuyển bản ghi [4].

Trong hai luồng nạp định kỳ, luồng giao dịch chỉ bắt đầu nạp dữ liệu sau khi luồng danh mục cùng kỳ thành công. Tác vụ chờ kiểm tra trực tiếp trạng thái lượt chạy cùng kỳ, không dựa vào sự kiện Asset.

Ngay khi thành công, tác vụ công bố Gold của luồng tăng dần phát sự kiện Asset để kích hoạt luồng đồng bộ lược đồ và khóa. Sự kiện được phát trước bước bảo trì, không đợi toàn bộ DAG tăng dần thành công. Luồng đồng bộ vẫn phải chờ quyền ghi để tránh ghi chồng lên Staging.

<a id="muc-2-4-4"></a>

### **2.4.4. Kiểm soát chất lượng dữ liệu và quản lý lỗi**

Lỗi toàn vẹn chặn các bước phụ thuộc. Cảnh báo được ghi nhận để xem xét mà không dừng toàn bộ luồng.

Sau mỗi lần xây dựng Silver, hệ thống bắt buộc đối chiếu tập khóa từng bảng với bảng Bronze tương ứng theo cả hai chiều, kể cả các khóa đã xóa mềm. Nếu hai tập khóa không khớp, các bước phụ thuộc phải dừng. Phép kiểm này phát hiện khóa thiếu hoặc thừa nhưng không chứng minh mọi thuộc tính đã chuyển đổi đúng.

Trước khi công bố Gold, hệ thống kiểm tra tính duy nhất của khóa tồn kho, tổng giảm giá phân bổ, đối chiếu đơn hàng với Silver, so sánh số liệu bán hàng giữa các mart và đối soát tồn với sổ biến động. Nếu các phép kiểm bắt buộc không đạt, BI tiếp tục sử dụng kỳ đã công bố trước đó. Phạm vi bảo đảm chất lượng vì thế phụ thuộc vào các quy tắc được kiểm tra và dữ liệu nguồn có thể đối chiếu.

<a id="muc-2-5"></a>

## **2.5. Công nghệ phân tích và trực quan hóa dữ liệu**

<a id="muc-2-5-1"></a>

### **2.5.1. Công cụ truy vấn dữ liệu phân tán Apache Trino**

Apache Trino là công cụ truy vấn SQL phân tán. Trino dùng siêu dữ liệu Iceberg để đọc trực tiếp các tệp Parquet cần thiết, thực hiện phép lọc, nối, tổng hợp và tính toán bằng hàm cửa sổ.

dbt dùng kết nối có quyền ghi để xây dựng và cập nhật Silver, Gold. Superset dùng kết nối chỉ đọc. Đề tài triển khai Trino trên một nút nên chưa thể suy rộng kết quả về hiệu năng cho cụm nhiều nút.

<a id="muc-2-5-2"></a>

### **2.5.2. Trực quan hóa dữ liệu và xây dựng Dashboard với Apache Superset**

Theo quy trình xây dựng bảng điều khiển (dashboard) của Apache Superset [5], đề tài tổ chức các tập dữ liệu (dataset) truy vấn mart Gold và nguồn vận hành qua Trino, rồi nhóm biểu đồ theo chủ đề.

Số đơn tính theo ngày đặt, doanh thu hàng hóa theo ngày đủ điều kiện ghi nhận, hoàn tiền theo ngày hoàn và tồn kho theo ngày chốt. Báo cáo nghiệp vụ có thể dừng ở cuối lịch sử mô phỏng, loại các giao dịch sau mốc này dù đã có ở Gold. Báo cáo vận hành theo dõi độ mới và sự hiện diện của bảng theo trạng thái hiện tại.

Superset kết hợp hai cơ chế kiểm soát truy cập [6].

- **Phân quyền theo vai trò (RBAC)** quy định quyền mở dashboard và sử dụng chức năng BI.
- **Bảo mật cấp dòng (RLS)** giới hạn các dòng truy vấn được phép trả về. Dashboard Cửa hàng của tôi xác định phạm vi chi nhánh theo ánh xạ vai trò người xem.

Bộ lọc chỉ thu hẹp dữ liệu đã được cấp quyền. Cần so sánh kết quả giữa các tài khoản khác phạm vi và thử truy cập ngoài quyền. Một tài khoản hiển thị đúng chi nhánh chưa đủ để kết luận cho mọi tổ hợp vai trò.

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

Mỗi tác vụ đọc một bảng trong giao dịch chỉ đọc có ảnh chụp nhất quán riêng. Nạp đầu giới hạn dòng tạo trước mốc chạy chung, không phải snapshot xuyên bảng. Nạp gia tăng đọc theo thời điểm tạo hoặc cập nhật, lùi thêm một kỳ ở biên đầu và giữ biên cuối mở. Có thể nạp bù một khoảng cũ nằm ngoài cửa sổ đọc lùi. Con trỏ phía máy chủ đọc từng đợt tối đa 10.000 dòng; tác vụ gom tới 200.000 dòng trước khi ghi một lô Staging và gắn thời điểm nạp. Chạy lại sẽ thay bản trích theo bảng. Bronze hợp nhất theo khóa, không cho cursor cũ hơn ghi đè phiên bản mới hơn.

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

Nạp đầu đối chiếu số dòng, tổng tiền đơn, thanh toán, hoàn tiền và số dư sổ kho với nguồn theo mốc. Nhóm Bronze chỉ chạy sau khi toàn bộ nhóm đối soát đạt; một phép kiểm lỗi sẽ chặn bước nạp Bronze của cả lượt đó, chứ không riêng bảng bị lỗi. Tiếp theo là kiểm tra khóa giữa Bronze và Silver. Các phép kiểm chéo ở Gold gồm bảo toàn phân bổ giảm giá, đối chiếu số đơn, số liệu bán hàng và tồn kho với sổ. Chỉ công bố kỳ mới cho BI sau khi các phép kiểm bắt buộc đạt. Người vận hành xác định bảng và tác vụ lỗi để chạy lại phần ảnh hưởng, không suy từ một tác vụ thành công rằng cả kỳ đã đồng nhất.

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

Luồng khởi tạo trích các dòng được tạo trước mốc chạy chung. Luồng nạp danh mục đọc toàn bộ bảy bảng tham chiếu theo cùng quy tắc cắt. Luồng nạp tăng dần đọc 12 bảng giao dịch theo thời điểm tạo hoặc cập nhật, lùi thêm một kỳ ở biên đầu và loại biên cuối. Khi cần nạp bù, hệ thống chỉ bổ sung phần khoảng thời gian nằm ngoài cửa sổ đọc thông thường. Mỗi bảng dùng một giao dịch đọc nhất quán riêng, đọc từng đợt 10.000 dòng, chuyển sang Arrow, gắn thời điểm nạp và ghi qua PyIceberg theo lô khoảng 200.000 dòng. Staging chỉ thay bản trích sau khi hoàn tất ghi của từng bảng, kể cả khi bản trích mới rỗng. Mốc cắt chung được áp dụng riêng cho từng giao dịch đọc nguồn.

<a id="muc-4-4-2"></a>

### **4.4.2. Đồng bộ dòng bị xoá và thay đổi cột ở nguồn**

Đọc theo timestamp không phát hiện được dòng đã biến mất. Với danh mục, lần chụp toàn bộ hằng ngày loại bỏ khóa không còn khỏi bảng hiện hành; khóa ngoại nguồn có thể chặn xóa danh mục đang được tham chiếu. Với giao dịch, sync đối chiếu tập khóa nguồn với khóa còn sống ở Bronze. Khóa mất được gắn `_is_deleted` và `_deleted_at` theo mốc phát hiện; các lần sync sau không đổi mốc của dòng đã đánh dấu. Khóa mới hoặc xuất hiện lại được đọc vào staging rồi ghi thành dòng sống. Silver và Gold nhận thay đổi qua `_ingested_at`; dimension và fact giữ dấu xóa, còn mart loại dòng đã đánh dấu khỏi phép tính. So khóa không phát hiện thay đổi nội dung đến muộn nếu khóa vẫn còn ở cả hai phía.

Luồng xóa cứng thủ công loại các dòng đã đánh dấu khỏi trạng thái hiện hành theo thứ tự bảng chiều và bảng fact ở Gold, Silver rồi Bronze. Airflow chỉ cho luồng này tiếp tục khi các luồng nạp đã dừng, lượt nạp gần nhất đã thành công và lượt đồng bộ sau đó đã hoàn tất. Các phiên bản Iceberg cũ có thể còn tham chiếu dữ liệu.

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

Người vận hành khởi tạo lịch sử theo trình tự tạo lược đồ, Staging, đối soát, Bronze, Silver, Gold và bảo trì. Hai luồng nạp danh mục và nạp tăng dần có lịch hằng ngày lúc 03:00 theo giờ Việt Nam, đồng thời hỗ trợ chạy bù theo kỳ. Airflow chỉ cho luồng tăng dần bắt đầu ghi khi lượt nạp danh mục cùng kỳ đã thành công. Tầng Gold xây dựng các mô hình theo quan hệ phụ thuộc rồi chạy nhóm kiểm tra bắt buộc trước khi công bố kỳ cho BI.

Khi công bố Gold thành công, luồng nạp tăng dần phát sự kiện để kích hoạt đồng bộ.[4] Cơ chế điều phối cấp lượt chạy bảo đảm luồng đồng bộ đợi đến khi luồng đang giữ quyền ghi kết thúc. Khâu bảo trì sau Gold gộp tệp nhỏ, hết hạn phiên bản và dọn tệp mồ côi. Bước gộp tệp bỏ qua Staging, còn hai bước sau dùng ngưỡng lưu giữ bảy ngày. [Mục 4.8.1](#muc-4-8-1) trình bày trạng thái các lượt nghiệm thu trên preset 1m.

<a id="muc-4-5-5"></a>

### **4.5.5. Kiểm soát chất lượng dữ liệu và khả năng chạy lại (idempotency)**

Cổng kiểm soát đầu tiên trong luồng init đặt sau bước staging và trước khi nạp dữ liệu vào Bronze. Hệ thống đối chiếu số dòng từng bản trích với nguồn tại cùng mốc cắt, so tổng tiền của đơn hàng, thanh toán và hoàn tiền, đồng thời kiểm tra sổ kho theo từng cặp vị trí–biến thể bằng cách so tổng biến động trước mốc với tồn hiện tại trừ tồn đầu và trừ biến động từ mốc cắt trở đi. Mọi chênh lệch được báo cáo chi tiết theo bảng và nếu có phép kiểm nào không đạt thì nhóm tác vụ nạp Bronze sẽ bị chặn; tuy nhiên, vì đây không phải snapshot chung cho toàn nguồn, các giao dịch phát sinh xen giữa hai lượt đọc vẫn có thể gây lệch đối soát và cần được điều tra.

Cổng kiểm soát kế tiếp đối chiếu tập khóa giữa Bronze và Silver, có vai trò chặn các mô hình Gold phụ thuộc khi phép kiểm thất bại. Gold kiểm tra tính duy nhất của khóa tồn, tổng giảm giá phân bổ, số đơn so với Silver, tính nhất quán giữa các bảng tổng hợp bán hàng và số dư tồn theo sổ. BI đọc kỳ Gold đã công bố và chỉ chuyển sang kỳ mới sau khi các phép kiểm bắt buộc đạt.

Khi lỗi cục bộ xảy ra, người vận hành xác định và xử lý nguyên nhân trước khi chạy lại tác vụ lỗi cùng các bước phụ thuộc. Cơ chế thay bản trích theo bảng, hợp nhất theo khóa và tính lại kết quả từ dữ liệu hiện hành giúp tránh đếm trùng. Khi phát hiện giao dịch đến ngoài khoảng đọc lùi, có thể nạp bù kỳ liên quan. Nếu cần khôi phục trên phạm vi rộng hơn, lượt khởi tạo dựng lại các tầng từ dữ liệu nguồn hiện có.

<a id="muc-4-6"></a>

## **4.6. Xây dựng hệ thống Business Intelligence và phục vụ phân tích**

Tầng BI dùng chung dữ liệu Gold nhưng không quy mọi biểu đồ về cùng một cơ sở ngày. Cụ thể, số đơn phản ánh lượng đơn đặt trong kỳ, còn doanh thu phản ánh số tiền được ghi nhận trong kỳ; hai chỉ tiêu này có thể lệch xu hướng khi đơn đặt cuối tháng sang tháng sau mới hoàn tất và thanh toán. Trong khi đó, tồn kho là số dư tại một ngày chứ không phải lượng phát sinh cộng dồn qua các ngày. Các màn hình giữ nguyên những khác biệt này trong tiêu đề, phạm vi lọc và công thức tính chỉ tiêu.

<a id="muc-4-6-1"></a>

### **4.6.1. Kết nối Apache Trino và phân quyền truy vấn phân tích**

Superset gửi truy vấn qua HTTPS tới Trino bằng tài khoản phân tích chỉ đọc kèm bước kiểm tra chứng chỉ của máy chủ. Luồng đọc nghiệp vụ đi qua catalog Lakehouse tới dữ liệu đã công bố từ các mart Gold, còn dashboard vận hành đọc thêm metadata Iceberg, danh mục bảng và thống kê Bronze. Do tài khoản kết nối BI không đảm nhiệm việc tạo bảng hay sửa dữ liệu, luồng ghi của công cụ biến đổi được tách biệt khỏi luồng phục vụ báo cáo; người xem cũng không cần biết địa chỉ object storage hay nắm giữ khóa truy cập MinIO.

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

Trong Hình 4.1, thẻ doanh thu thuần hiển thị 893.331 triệu VND sau khi làm tròn. Dù thẻ giá trị đặt hàng có số liệu cao hơn, không thể lấy phần chênh lệch giữa hai thẻ này làm tiền hoàn vì hai chỉ tiêu dùng tập giao dịch, khoản mục và mốc thời gian khác nhau.

<a id="hinh-4-1"></a>

![Ảnh Superset Doanh thu bán lẻ, tab Tổng quan](../assets/report/screenshots/superset/retail-sales.png)

*Hình 4.1. Doanh thu bán lẻ, tab Tổng quan: các thẻ KPI, xu hướng tuần và cơ cấu trạng thái đơn trên dữ liệu mô phỏng 1m đến hết 30/06/2026.*

#### 4.6.2.2. Tổng quan điều hành

Màn hình Tổng quan điều hành đặt bốn KPI trên cùng một hàng gồm doanh thu thuần, lãi gộp, đơn đặt và giao đúng hạn toàn chuỗi; mỗi thẻ so sánh tháng gần nhất với tháng liền trước kèm dải xu hướng, đồng thời giữ nguyên ngày tính riêng của từng nghiệp vụ doanh thu, đơn hàng và giao vận. Người xem có thể dựa vào đường doanh thu và lãi gộp để xác định tuần biến động rồi đối chiếu phân tổ theo kênh hoặc điểm bán để khoanh vùng. Bộ lọc kênh và điểm bán không chuyển KPI giao đúng hạn toàn chuỗi thành số liệu của riêng một cửa hàng, còn thẻ tồn tại cửa hàng chỉ phản ánh số dư tại một ngày chốt nên không dùng để suy ra luồng nhập/xuất trong tháng.

<a id="hinh-4-2"></a>

![Ảnh Superset Tổng quan điều hành](../assets/report/screenshots/superset/retail-executive.png)

*Hình 4.2. Tổng quan điều hành: bốn thẻ tháng gần nhất và phân tích theo tuần, kênh, điểm bán. Thẻ giao đúng hạn tính trên toàn chuỗi.*

#### 4.6.2.3. Vận hành đơn hàng

Tab Giao vận tách số vận đơn đúng hạn, trễ và thất bại theo tuần kết thúc giao, sau đó so sánh tỷ lệ đúng hạn giữa các thành phố; vì mẫu số là số vận đơn giao thành công chứ không phải tổng mọi vận đơn, người xem cần đọc thêm nhóm thất bại trước khi đánh giá chất lượng. Tab Đơn tồn đọng tách riêng trạng thái chờ xuất kho và đang giao theo các nhóm tuổi 0–4 ngày, 5–8 ngày và từ 9 ngày, trong đó mỗi giá trị tuần là số tồn bình quân mỗi ngày trong tập dữ liệu đã lọc chứ không phải số đơn duy nhất đi qua tuần đó. Tab Hủy & đổi trả phân tích lý do hủy và sản phẩm có yêu cầu trả/đổi bên cạnh tiền hoàn đã thành công, lưu ý rằng yêu cầu đổi/trả chưa xử lý không mặc nhiên trở thành tiền hoàn.

<a id="hinh-4-3"></a>

![Ảnh Superset Vận hành đơn hàng, tab Giao vận](../assets/report/screenshots/superset/retail-operations.png)

*Hình 4.3. Vận hành đơn hàng, tab Giao vận: số vận đơn theo kết quả từng tuần và tỷ lệ đúng hạn theo thành phố.*

#### 4.6.2.4. Tồn kho và bổ sung hàng

Tab Tồn hiện tại hiển thị giá trị tồn toàn mạng, phần tại cửa hàng, số SKU cần bổ sung và tỷ lệ hết hàng. Người dùng có thể lọc theo vị trí, danh mục, trạng thái; treemap phân bổ giá trị tồn theo vị trí và danh mục. Ở cấp vị trí × SKU, số ngày đủ bán bằng tồn cuối ngày chia mức bán bình quân mỗi ngày trong 28 ngày gần nhất. Tồn bằng 0 bị đánh dấu hết hàng; còn tồn với độ phủ không quá 14 ngày thuộc nhóm cần bổ sung. Nếu không có lượng bán trong cửa sổ, độ phủ để không xác định, không thay bằng 0 ngày. Tab Chi tiết tồn kho lưu lượng tồn, ngày chốt và độ phủ giúp xác định SKU và vị trí cần kiểm tra trước; đây chỉ là gợi ý ưu tiên theo dữ liệu hiện có, không tự phát lệnh nhập hàng.

<a id="hinh-4-4"></a>

![Ảnh Superset Tồn kho và bổ sung hàng, tab Tồn hiện tại](../assets/report/screenshots/superset/retail-inventory.png)

*Hình 4.4. Tồn kho và bổ sung hàng, tab Tồn hiện tại: giá trị tồn, cơ cấu theo vị trí × danh mục và danh sách vị trí cần xem xét bổ sung.*

#### 4.6.2.5. Cửa hàng của tôi

Trên màn hình Cửa hàng của tôi, quản lý chi nhánh xem được tên chi nhánh, ngày chốt, thẻ số đơn/doanh thu POS, giá trị tồn và tỷ lệ hết hàng. Biểu đồ nhiệt bố trí giờ bán và nhân viên trên hai trục với mã màu theo số đơn giúp phát hiện các khung giờ cần xem lại khi phân ca, nhưng số đơn chưa chuẩn hóa theo số giờ làm này không phải điểm năng suất cá nhân. Tab Cần bổ sung tổng hợp các SKU đủ điều kiện vào một bảng theo từng chi nhánh; phạm vi chi nhánh do RLS áp dụng ngay khi truy vấn chứ không phụ thuộc bộ lọc giao diện, còn ngày của biểu đồ POS và ngày chốt tồn được trình bày tách biệt.

<a id="hinh-4-5"></a>

![Ảnh Superset Cửa hàng của tôi, phạm vi một chi nhánh](../assets/report/screenshots/superset/retail-my_store.png)

*Hình 4.5. Cửa hàng của tôi, tab Bán hàng & Tổng quan: tài khoản thử được giới hạn ở D&K Hồ Chí Minh 1; ảnh dừng trước vùng biểu đồ hiện tên nhân viên.*

#### 4.6.2.6. Bán hàng tại cửa hàng (POS)

Màn hình Bán hàng tại cửa hàng (POS) phục vụ so sánh hoạt động POS giữa các điểm bán thông qua đường xu hướng doanh thu theo tháng, biểu đồ nhiệt số đơn theo giờ Việt Nam và chi nhánh, cùng bảng xếp hạng nhân viên theo doanh thu. Việc chọn trước một hoặc nhiều cửa hàng sẽ thu hẹp danh sách nhân viên ở bộ lọc phụ thuộc, giúp người xem đi từ tháng biến động doanh thu đến khung giờ và nhóm nhân viên tương ứng. Các chuỗi dữ liệu theo tháng không bao gồm đơn online, còn bảng xếp hạng chỉ đo tổng doanh thu POS trong tập đã lọc mà không hiệu chỉnh theo mặt bằng, thời lượng làm việc hay lưu lượng khách.

<a id="hinh-4-6"></a>

![Ảnh Superset Bán hàng tại cửa hàng POS](../assets/report/screenshots/superset/retail-pos.png)

*Hình 4.6. Bán hàng tại cửa hàng (POS): doanh thu theo tháng và điểm bán, số đơn theo giờ và cửa hàng. Khung chụp không hiện tên nhân viên.*

#### 4.6.2.7. Khách hàng và marketing

Tab Cohort phân nhóm khách hàng theo tháng mua đầu, trong đó ô tháng tương đối lấy số khách hoạt động tại tháng đó chia cho số khách tháng 0 của cùng nhóm, còn thẻ mua lặp lại thể hiện tỷ trọng khách có từ hai đơn ghi nhận trong nhóm ngày mua đầu đang xem; hai chỉ số này trả lời hai câu hỏi riêng biệt là khách có quay lại hay không và họ hoạt động vào tháng thứ mấy. Tab Coupon đối chiếu giá trị giảm trên đơn ghi nhận với phần gắn vào đơn đã hủy nhằm tránh đánh đồng coupon nhập lúc đặt với mức giảm thực hiện. Tab Đánh giá phân tổ theo số sao, sản phẩm và tình trạng giao, trong đó chênh lệch số sao giữa các nhóm giao hàng chỉ mang tính mô tả trên tập đánh giá chứ không chứng minh giao trễ là nguyên nhân duy nhất.

<a id="hinh-4-7"></a>

![Ảnh Superset Khách hàng và marketing, tab Cohort](../assets/report/screenshots/superset/retail-customers.png)

*Hình 4.7. Khách hàng và marketing, tab Cohort: tỷ lệ mua lặp lại và tỷ lệ hoạt động theo tháng kể từ lần mua đầu.*

#### 4.6.2.8. Vận hành nền tảng dữ liệu

Tab Tổng quan đối chiếu số lượng bảng tại bốn tầng Staging, Bronze, Silver, Gold cùng số dòng còn hiệu lực và số dòng xóa mềm ở tám bảng Bronze chính. Tab Danh sách mart Gold liệt kê các mart hiện có nên chỉ tiêu số mart chỉ đếm sự hiện diện chứ không chứng minh mart đã cập nhật đúng kỳ; để kiểm tra độ mới, tab độ mới Gold đọc thời điểm commit Iceberg gần nhất của từng mart còn tab Chi tiết Bronze hiển thị thời điểm nạp cuối theo từng bảng tính theo giờ Việt Nam. Khi điều tra tình trạng chậm cập nhật, người vận hành cần đối chiếu cả hai mốc thời gian này với lần chạy Airflow vì việc có snapshot mới không đồng nghĩa mọi dữ liệu nghiệp vụ đã qua đối soát, và số dòng đánh dấu xóa mềm cũng không phải số tệp đã xóa khỏi MinIO.

<a id="hinh-4-8"></a>

![Ảnh Superset Vận hành nền tảng dữ liệu, tab Tổng quan](../assets/report/screenshots/superset/retail-platform_ops.png)

*Hình 4.8. Vận hành nền tảng dữ liệu, tab Tổng quan: số bảng theo tầng, số dòng Bronze hiệu lực và số mart Gold hiện diện trong bản sao.*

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

**Kiểm chứng trên hai tài khoản.** Ngày 04/12/2026, hai tài khoản thử nghiệm được ánh xạ từ PostgreSQL và cấp vai trò qua quy trình đồng bộ của dự án, sau đó cùng đăng nhập vào dashboard **Cửa hàng của tôi** trên Superset 6.1.0 để truy vấn bản sao Gold của tập mô phỏng 1m chốt ngày 30/06/2026 qua Trino. Kết quả hiển thị cho thấy quản lý A chỉ thấy D&K Hồ Chí Minh 1 còn quản lý B chỉ thấy D&K Hồ Chí Minh 2; dù hai chi nhánh đều có 37.412 đơn POS khiến số đơn riêng lẻ chưa đủ phân biệt phạm vi, doanh thu POS lần lượt là 34.456.130.000 và 34.253.940.000 VND cùng giá trị tồn lần lượt là 2.188.577.560 và 2.140.871.398 VND. Số liệu trả về cho từng tài khoản khớp với kết quả truy vấn trực tiếp trên Trino, còn ảnh minh họa làm tròn số tiền theo triệu VND.

<a id="hinh-4-9"></a>

![Tài khoản quản lý A nhìn thấy D&K Hồ Chí Minh 1 trên dashboard Cửa hàng của tôi](../assets/report/screenshots/superset/retail-my-store-rls-a.png)

*Hình 4.9. Kiểm chứng RLS: tài khoản quản lý A chỉ thấy D&K Hồ Chí Minh 1.*

<a id="hinh-4-10"></a>

![Tài khoản quản lý B nhìn thấy D&K Hồ Chí Minh 2 trên cùng dashboard](../assets/report/screenshots/superset/retail-my-store-rls-b.png)

*Hình 4.10. Kiểm chứng RLS: tài khoản quản lý B mở cùng dashboard nhưng chỉ thấy D&K Hồ Chí Minh 2.*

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

### **4.7.2. Dữ liệu mô phỏng và các nguồn tham chiếu**

Thực nghiệm hệ thống dùng lịch sử mô phỏng preset 1m. Các nguồn dưới đây cung cấp căn cứ khảo sát cho bộ sinh.

**H&M, kênh online năm 2019.** Trong tập dữ liệu này, mỗi dòng biểu diễn một đơn vị hàng đã bán.[7] Do thiếu mã đơn, quá trình phân tích gom 11.397.400 dòng thành 2.682.063 nhóm khách–ngày, đồng thời gom các biến thể màu cùng gốc sản phẩm về cấp sản phẩm khi đo cơ cấu giỏ. Cách gom này giúp ước lượng tần suất mua và số sản phẩm trong giỏ, nhưng có thể gộp hai lần mua trong cùng một ngày thành một. Giá trong nguồn dùng thang chuẩn hóa nên không quy đổi sang VND để đặt giá cho cửa hàng mô phỏng.

**Olist, Brazil, năm 2017.** Tập dữ liệu có sẵn mã đơn và mốc thời gian, cho phép đối chiếu lịch đặt theo ngày và giờ mà không cần suy đơn từ nhóm khách–ngày.[8] Sau khi lọc năm phân tích, tập lịch đặt còn 45.101 đơn. Riêng phép phân tích số sao chỉ giữ lại các đơn đã giao và có đánh giá để so sánh thời điểm giao thực tế với ngày dự kiến; do hai phép đo có điều kiện lọc khác nhau, không được dùng số đơn của tập lịch làm mẫu số cho bảng điểm đánh giá. Ngoài ra, Olist là dữ liệu sàn tại Brazil, không phải mẫu cửa hàng thời trang một thương hiệu ở Việt Nam.

**Nguồn đối chiếu trong nước.** Khảo sát PwC về kênh mua sắm và báo cáo Ipsos về mua sắm trước Tết chỉ dùng để giải thích bối cảnh, không dùng để hiệu chỉnh xác suất đặt đơn.[9][10] Các khoảng thời gian giao theo vùng được chọn từ bảng GHTK Express mà tài liệu phân tích gốc ghi hiệu lực ngày 10/11/2026 (Hình 4.17). Bản hiện hiển thị trên trang GHTK có hiệu lực từ 12 giờ ngày 04/12/2026 và giữ cùng các khoảng ngày của những vùng được dùng trong mô phỏng.[11] Công bố của GHN chỉ dùng để đối chiếu, không dùng để đặt tham số. Đây đều là thời gian do hãng công bố, không phải phép đo trên vận đơn của đồ án.[12]

<a id="muc-4-7-3"></a>

### **4.7.3. Phân tích chi tiết các quy luật hành vi mua hàng OLTP (R01 – R07)**

Các Hình 4.11–4.16 trình bày kết quả EDA trên mẫu tham chiếu H&M và Olist, không phải kết quả đối soát dữ liệu sinh trên preset 1m. Hình 4.17 trình bày tham số thời gian giao dùng trong bộ sinh.

#### R01. Số đơn trên mỗi khách có mua

Phân tích đếm số nhóm khách–ngày cho từng khách đã mua và loại người chưa mua khỏi mẫu. Trên tập H&M 12 tháng, có 42,0% khách chỉ mua đúng một lần. Khi khớp trên cùng tập dữ liệu, phân phối log-series có sai lệch lớn nhất khoảng 1,1 điểm phần trăm giữa các nhóm số đơn, thấp hơn mức 30,7 điểm phần trăm của phân phối Poisson vốn giả định mọi khách có cùng cường độ mua. Vì vậy, bộ sinh chọn log-series để giữ đồng thời nhóm mua một lần chiếm tỷ trọng lớn và nhóm mua nhiều lần nhỏ hơn, thay vì ấn định trước tỷ trọng cho từng nhóm khách.

Tham số được biểu diễn theo công thức θ = T/(α + T), trong đó T là độ dài lịch sử tính theo năm và α = 0,1141 năm được ước lượng từ cửa sổ sáu tháng. Khi áp sang cửa sổ 12 tháng, mô hình dự báo tỷ lệ mua một lần là 39,4% so với mức quan sát 42,0%; phép so sánh này nhằm kiểm tra khả năng dùng chung tham số cho độ dài lịch sử khác nhau, không phải kiểm định trên một nhà bán lẻ độc lập. Với cơ chế này, tổng số đơn online là hệ quả từ số khách có mua và tần suất lấy mẫu, không phải chỉ tiêu ép tạo cho đủ.

<a id="hinh-4-11"></a>

![Tỷ lệ khách theo số lần mua trên kênh online H&M năm 2019, cùng hai đường Log-series và Poisson](../assets/report/eda-online-orders-per-customer.png)

*Hình 4.11. Phân phối số lần mua H&M kênh online năm 2019 so với Log-series và Poisson. Mẫu chỉ gồm khách có mua; do dữ liệu không có mã đơn hàng, mỗi nhóm khách–ngày được dùng để xấp xỉ một lần mua. Trục ngang là số lần mua trên mỗi khách, trục đứng là tỷ lệ phần trăm khách.*

Đường Log-series bám sát các cột quan sát H&M hơn đường Poisson đối chứng, đặc biệt ở nhóm khách chỉ mua một lần.

#### R02. Khoảng cách giữa hai lần mua liên tiếp

Ở nhóm khách có đúng hai đơn, khoảng cách trung bình quan sát được vào khoảng 90 ngày, ngắn hơn mức xấp xỉ 122 ngày nếu đặt hai mốc ngẫu nhiên trên cả năm; do đó, cách rải đều dễ khiến khách mua ít lần trông như hoạt động trải suốt kỳ. Để khắc phục, mô hình dùng phân phối mũ với giá trị trung bình T(1 − c/k)/(k + 1), trong đó T tính bằng ngày, k là số đơn của khách và c = 0,518. Thành phần hiệu chỉnh này làm giảm khoảng cách mạnh hơn khi k nhỏ và giảm dần tác động khi khách có nhiều đơn.

Bên cạnh giá trị trung bình, phân tích còn kiểm tra tỷ lệ khoảng cách không quá 30 ngày. Ở nhóm hai đơn, dữ liệu gốc đạt 33,7%, trong khi mô hình đạt 28,3% — gần với thực tế hơn mức 21,9% của cách rải đều. Tuy vậy, mô hình vẫn thấp hơn quan sát 5,4 điểm phần trăm ở nhóm này, nên không thể dùng dữ liệu sinh để kết luận về tỷ lệ quay lại sớm của khách thật. Khi sinh dữ liệu, các khoảng cách được đặt lên trục thời gian có trọng số theo R05 trước khi ánh xạ sang ngày lịch, nên khoảng cách theo ngày cuối cùng còn chịu tác động của lịch khuyến mại và giới hạn kỳ.

<a id="hinh-4-12"></a>

![Khoảng cách trung bình giữa hai lần mua liên tiếp trên dữ liệu H&M, so với cách rải đều và mô hình hiệu chỉnh.](../assets/report/eda-repeat-purchase-interval.png)

*Hình 4.12. Khoảng cách giữa hai lần mua trên dữ liệu H&M 2019. Với mỗi nhóm khách có cùng số lần mua, biểu đồ đối chiếu khoảng cách trung bình quan sát được với cách rải đều cả năm và mô hình hiệu chỉnh. Trục tung tính bằng ngày trên thang log.*

#### R03. Mức độ tập trung nhu cầu theo sản phẩm

Khi ước lượng độ lệch trên thang log, phân tích chỉ xét các sản phẩm có bán trong cả 12 tháng nhằm tránh đánh đồng hàng bày bán ngắn ngày với hàng ít người mua. Trọng số nhu cầu của từng sản phẩm được lấy từ phân phối log-normal với μ = 0, σ = 1,35 rồi nhân với hệ số nhóm hàng. Trong thiết kế này, tỷ trọng sản phẩm theo nhóm dùng để phân chia danh mục, còn hệ số nhu cầu dùng để điều chỉnh xác suất sản phẩm được chọn; hai tham số đảm nhiệm vai trò tách biệt.

Khi so sánh trên danh mục mẫu 200 sản phẩm, nhóm 10% bán chạy nhất chiếm 54,5% tổng lượng bán ở mẫu H&M và 51,6% trong mô hình. Kết quả cho thấy mô hình tái hiện được mức độ tập trung nhu cầu, dù vẫn phân tán hơn mẫu gốc. Việc ánh xạ nhóm hàng H&M sang danh mục cửa hàng là một giả định, nên không dùng các tỷ trọng này để dự báo doanh số theo danh mục tại Việt Nam.

<a id="hinh-4-13"></a>

![Hai biểu đồ lượng bán trên thang log: toàn bộ sản phẩm ở bên trái và nhóm có bán ở cả 12 tháng ở bên phải, kèm đường phân phối chuẩn.](../assets/report/eda-product-demand-distribution.png)

*Hình 4.13. Phân phối log lượng bán sản phẩm H&M 2019. Cả hai biểu đồ dùng log tự nhiên của lượng bán trên trục ngang. Biểu đồ trái đếm sản phẩm theo khoảng giá trị; biểu đồ phải biểu diễn mật độ của nhóm có bán ở cả 12 tháng, kèm đường phân phối chuẩn khớp với nhóm này.*

#### R04. Cấu trúc giỏ hàng

Bộ sinh tách giỏ hàng thành ba đại lượng: số sản phẩm phân biệt trong đơn, số biến thể chọn cho mỗi sản phẩm và số đơn vị mua trên mỗi biến thể. Mẫu H&M ghi nhận trung bình 3,37 sản phẩm trên mỗi nhóm khách–ngày, tương ứng xấp xỉ phân phối hình học với p = 0,296. Hai đại lượng còn lại sử dụng bảng tần suất theo các nhóm 1, 2 và từ 3 trở lên; trong mẫu, khoảng 92,1% trường hợp chỉ chọn một biến thể cho mỗi sản phẩm và 86,9% trường hợp ở cấp biến thể chỉ mua một đơn vị.

Việc chọn H&M thay cho Olist để mô phỏng giỏ hàng của một cửa hàng thời trang dùng chung danh mục là một giả định chuyển nguồn, trong đó cách gộp theo ngày có thể làm giỏ hàng lớn hơn một đơn thực tế. Khi lấy mẫu, bộ sinh chọn sản phẩm theo trọng số R03 và không lặp lại sản phẩm trong cùng một giỏ, sau đó mới chọn từ các biến thể hiện có của sản phẩm và gán số lượng. Nhờ vậy, nếu giỏ gồm một mẫu áo với hai biến thể màu, hệ thống vẫn tính là một sản phẩm nhưng tạo ra hai dòng hàng để đối soát.

<a id="hinh-4-14"></a>

![Tỷ lệ nhóm khách–ngày theo số sản phẩm phân biệt trên dữ liệu H&M, đối chiếu với phân phối hình học.](../assets/report/eda-basket-size-distribution.png)

*Hình 4.14. Số sản phẩm phân biệt mỗi nhóm khách–ngày H&M 2019. Các cột là tỷ lệ quan sát đối với nhóm có từ 1 đến 7 sản phẩm phân biệt; đường nối biểu diễn tỷ lệ tương ứng theo phân phối hình học. Hình không đếm số biến thể hay tổng số đơn vị hàng.*

#### R05. Lịch đặt hàng và đợt khuyến mại

Chỉ số đợt sale được tính bằng tỷ số giữa số đơn ngày sự kiện và trung vị số đơn ngày trong 28 ngày liền trước; riêng Black Friday đạt hệ số 5,55 ở H&M và 7,24 ở Olist. Cấu hình bộ sinh đặt hệ số ngày sale là 6,39 và giảm xuống 2,6 cho ba ngày kế tiếp. Do hai nguồn dữ liệu không thống nhất về mẫu hình theo thứ trong tuần, bộ sinh không áp hệ số riêng theo thứ; phân bố theo giờ được lấy từ Olist cho hai nhóm ngày thường và ngày sale, rồi áp dụng cho các dịp 11/11, Black Friday và 12/12 trong kịch bản như một quyết định chuyển nguồn.

Hệ số sale đóng vai trò là trọng số phân bổ đơn lên ngày lịch, chứ không phải phép nhân làm tăng số khách hay bảo đảm đúng số đơn ngày sale. Khi tổng lượng đơn đã được xác định từ R01, việc tăng trọng số ở một ngày chỉ dồn tỷ phần lớn hơn của tổng đó vào ngày tương ứng. Do ngày đặt còn bị ràng buộc đồng thời bởi lịch và khoảng cách mua lại, phép kiểm cần đo số đơn sinh thực tế thay vì giả định đầu ra luôn khớp đúng hệ số đầu vào.

<a id="hinh-4-15"></a>

![Hai đường tỷ lệ đơn theo giờ địa phương trên dữ liệu Olist: Black Friday và các ngày còn lại.](../assets/report/eda-hourly-order-pattern.png)

*Hình 4.15. Tỷ lệ đơn theo giờ địa phương trên dữ liệu Olist 2017. Mỗi đường dùng tổng số đơn của nhóm tương ứng làm mẫu số: nhóm Black Friday và nhóm các ngày còn lại (nhãn “ngày thường”). Hình thể hiện cách đơn phân bố theo giờ, không thể hiện số đơn tuyệt đối hay mức tăng của cả ngày.*

#### R06. Mức đánh giá theo tình trạng giao

Phép đo trên 43.098 đơn Olist đã giao và có đánh giá ghi nhận tỷ lệ trễ khoảng 5,5%. Tỷ lệ đạt 5 sao giảm dần theo độ trễ: 61,6% ở nhóm đúng hẹn, 32,8% ở nhóm trễ 1–3 ngày, 17,4% ở nhóm trễ 4–7 ngày và 8,4% ở nhóm trễ từ tám ngày. Vì vậy, bộ sinh dùng bảng xác suất 1–5 sao riêng cho từng nhóm thay vì gán một mức điểm cố định cho mọi đơn trễ.

Cần tách biệt xác suất khách viết đánh giá với phân bố số sao khi đã có đánh giá: xác suất viết đánh giá là giả định kịch bản, còn bảng điểm theo độ trễ được rút từ nhóm đơn đã giao và có phản hồi. Do mẫu không bao phủ mọi trường hợp mua, quan sát này không chứng minh giao trễ là nguyên nhân duy nhất gây điểm thấp; đồng thời, nhóm trễ do bộ sinh lấy mẫu cũng không thay thế phép tính SLA ở tầng Gold.

<a id="hinh-4-16"></a>

![Ảnh chụp bảng tỷ lệ đánh giá từ 1 đến 5 sao của các đơn đã giao và có đánh giá, chia theo bốn nhóm độ trễ.](../assets/report/eda-delivery-delay-ratings-notebook.png)

*Hình 4.16. Phân phối điểm đánh giá 1–5 sao theo nhóm trễ trên dữ liệu Olist 2017. Ảnh chụp phần hiển thị của bảng kết quả EDA đã lưu. Tỷ lệ được tính riêng theo từng nhóm, chỉ trên các đơn đã giao và có đánh giá.*

#### R07. Ngày lấy hàng và thời gian giao theo vùng

Mô hình không lấy số ngày giao quan sát ở Brazil để áp cho thời gian giao tại Việt Nam. Với kho trung tâm ở TP.HCM, bộ sinh xác định ngày lấy hàng theo giờ bàn giao nội bộ: trước 10 giờ 30 lấy trong ngày, từ 10 giờ 30 trở đi lấy vào ngày kế tiếp. Sau đó, số ngày giao được lấy đều trong khoảng theo vùng nhận: TP.HCM 1–2, Bình Dương/Cần Thơ 2–4, Hà Nội 3–4 và Đà Nẵng/Hải Phòng 4–6 ngày; riêng các đơn rơi vào nhóm trễ ở R06 được cộng thêm số ngày trễ mô phỏng. Các khoảng cơ sở dựa trên công bố dịch vụ, còn giả định phân bố đều trong từng khoảng là lựa chọn thiết kế của đề tài.[11]

Bộ sinh dùng mốc bàn giao và ngày lấy hàng để tạo thời gian giao, trong khi chỉ tiêu giao đúng hạn trên dashboard lại tính từ ngày đặt và SLA của thành phố nhận. Do đó, khi phân tích vận đơn, cần tính lại KPI từ các mốc ngày lưu ở nguồn thay vì dùng nhãn nhóm trễ của bộ sinh làm kết quả báo cáo.

<a id="hinh-4-17"></a>

![Ảnh chụp quy tắc xác định ngày lấy hàng theo mốc 10 giờ 30 và bảng bốn khoảng thời gian giao theo vùng, tính từ lúc lấy hàng.](../assets/report/eda-delivery-windows-notebook.png)

*Hình 4.17. Khoảng thời gian giao theo vùng dùng để cấu hình bộ sinh. Ảnh chụp phần thuyết minh tham số: thời gian giao tính từ lúc lấy hàng, không phải số đo trên vận đơn thực tế hay KPI giao đúng hạn. Số hiệu trích dẫn trong ảnh thuộc tài liệu phân tích gốc.*

<a id="muc-4-7-4"></a>

### **4.7.4. Tham số kịch bản và giới hạn chuyển nguồn**

Một số tham số phải tự thiết lập do các tập dữ liệu công khai không phản ánh đúng bối cảnh đồ án, gồm mức giá VND, cơ cấu phương thức thanh toán, xác suất COD thất bại, hủy đơn, trả hàng, dùng coupon và các tham số POS như giờ mở cửa hay tỷ lệ khách vãng lai. Các giá trị này nhằm tạo đủ tình huống kiểm thử nghiệp vụ chứ không phải tỷ lệ ước lượng từ khách hàng của đề tài; việc tách bạch chúng với R01–R07 giúp phân biệt chỉ tiêu đang kiểm chứng cơ chế xử lý với chỉ tiêu mô phỏng theo phân bố đo được từ nguồn khác.

Khi kiểm thử, cần thay đổi từng nhóm tham số trong khi giữ cố định các nhóm còn lại và seed: ví dụ, tăng trọng số ngày sale để kiểm tra mart theo ngày không đếm trùng, hoặc thay đổi tỷ lệ hủy để xác nhận tổng đơn đặt vẫn tính cả đơn hủy nhưng doanh thu không bị ghi nhận sai. Để áp dụng các quy luật này cho quyết định kinh doanh thực tế, cần hiệu chỉnh và đánh giá lại trên một tập giao dịch Việt Nam độc lập có quyền sử dụng hợp lệ.

<a id="muc-4-7-5"></a>

### **4.7.5. Hiện thực hóa các quy luật vào bộ sinh dữ liệu**

Preset 1m mô phỏng 12 tháng lịch sử và nhắm tới khoảng một triệu đơn online, chưa tính POS. Số đơn thực tế phụ thuộc vào tần suất mua được lấy mẫu. Khách hàng, đơn hàng và các bản ghi liên quan được sinh theo lô. Nhãn nguồn và định danh đợt sinh giúp phân biệt lịch sử tổng hợp với giao dịch tạo qua API.

**Ví dụ minh họa từ khách đến trạng thái đơn.** Giả sử R01 lấy mẫu được hai đơn online cho một khách; khi đó R02 đặt khoảng cách trên trục có trọng số, còn R05 ánh xạ sang hai ngày kèm khung giờ phù hợp và một đơn có thể rơi vào ngày sale. Với đơn hàng đó, R04 lấy hai sản phẩm phân biệt, trong đó R03 khiến mẫu phổ biến dễ được chọn hơn nhưng mỗi dòng vẫn phải xác định biến thể và số lượng cụ thể trước khi bộ sinh tính tiền hàng, giảm giá (nếu có) và phí giao. Nếu phương thức lấy mẫu là COD, đơn có thể ở trạng thái đã xác nhận nhưng chưa có mốc thu tiền. Trường hợp khách ở Hà Nội và thời điểm bàn giao là 11 giờ, ngày lấy sẽ là ngày kế tiếp; việc chọn ba ngày giao theo R07 đồng nghĩa cộng thêm ba ngày từ ngày lấy trước khi cộng độ trễ nếu có, và nếu đơn có đánh giá thì số sao được lấy theo nhóm tương ứng của R06. Nếu tại mốc chốt đơn mới ở bước xuất giao, bộ sinh chỉ giữ lại các sự kiện đã phát sinh mà không điền trước ngày giao, hoàn tất hay thu COD. Ví dụ này chỉ nhằm giải thích cơ chế, không phải một đơn được trích từ một lần chạy thực tế.

Ở cấp toàn bộ lịch sử, bộ sinh gom nhu cầu tồn kho theo kỳ để tạo phiếu nhập và điều chuyển trước khi phát sinh xuất dùng, còn giao dịch POS phát sinh theo kênh riêng và trừ tồn trực tiếp tại chi nhánh. Dữ liệu được nạp theo lô vào PostgreSQL trong một giao dịch duy nhất thay vì gọi từng API: hệ thống kiểm tra lược đồ, từ chối nếu đã tồn tại lịch sử mô phỏng hoặc đơn tạo qua API, tạm tháo khóa ngoại, ràng buộc duy nhất và chỉ mục phụ để nạp nhanh rồi dựng lại trước khi commit, đồng thời hoàn tác toàn bộ nếu quá trình nạp hoặc dựng lại thất bại. Cơ chế này bảo đảm tính tái lập khi giữ nguyên cấu hình, seed và trạng thái nguồn ban đầu, nhưng không dùng để nạp bổ sung dữ liệu hàng ngày vào cơ sở dữ liệu đang phục vụ giao dịch.

<a id="muc-4-7-6"></a>

### **4.7.6. Đối soát dữ liệu sinh và ý nghĩa đối với Lakehouse**

Quá trình đối soát sau nạp chỉ thực hiện thao tác đọc, không chỉnh sửa dữ liệu để ép khớp kỳ vọng. Nhóm kiểm tra hành vi đánh giá số đơn trên mỗi khách có mua, khoảng cách ở nhóm hai đơn, tỷ trọng lượng bán của nhóm sản phẩm dẫn đầu, số sản phẩm mỗi giỏ và tỷ lệ đơn ngày sale. Nhóm kiểm tra vòng đời chọn mẫu số theo đúng điều kiện phát sinh, chẳng hạn chỉ đo kết quả hậu mãi trên các đơn đã đủ thời gian phát sinh sự kiện thay vì xem đơn mới đặt gần ngày chốt là không bao giờ trả hàng. Trong khi đó, nhóm kiểm tra sổ kho đối chiếu số dư với tổng tồn đầu cộng biến động, rà soát tồn âm theo thời gian và xác nhận mọi biến động đều có chứng từ tham chiếu.

Bảng 4.3 tóm tắt quy mô ghi nhận trên PostgreSQL và kết quả đối soát hai bảng bán hàng với Silver khi dựng lại lịch sử preset 1m. Các phép kiểm phân bố hành vi và kiểm tra dữ liệu qua các tầng phục vụ những mục đích khác nhau.

<a id="bang-4-3"></a>

*Bảng 4.3. Quy mô và đối soát dữ liệu mô phỏng preset 1m*

| Chỉ tiêu | Kết quả | Bằng chứng |
|---|---:|---|
| Đơn online và đơn POS | 997.667 và 149.650 | Đếm theo kênh trên PostgreSQL trước phép thử bán hàng cô lập. |
| Tổng số đơn lịch sử | 1.147.317 | Khi dựng lại, PostgreSQL và Silver khớp số dòng và tổng giá trị. Số khóa duy nhất ở Silver bằng số dòng. |
| Dòng chi tiết đơn | 4.218.889 | PostgreSQL và Silver khớp số dòng và tổng giá trị. Số khóa duy nhất ở Silver bằng số dòng. |

Khi kiểm tra lại trực tiếp trên bản sao PostgreSQL của tập 1m, bộ sinh đạt 22/22 tiêu chí, gồm bốn phép kiểm sổ kho. Các kết quả này cho biết quy mô dữ liệu đầu vào và mức nhất quán của hai bảng được đối chiếu. Kiểm chứng theo kỳ nghiệp vụ và phạm vi công bố BI được trình bày tại [mục 4.8.1](#muc-4-8-1).

<a id="muc-4-8"></a>

## **4.8. Đánh giá kết quả, giới hạn hệ thống và hướng phát triển**

<a id="muc-4-8-1"></a>

### **4.8.1. Đánh giá kết quả đạt được của đề tài**

Trên tập dữ liệu mô phỏng 1m gồm 1.147.317 đơn hàng, hệ thống duy trì được tính nhất quán của các chỉ tiêu đã đối soát từ nguồn giao dịch đến báo cáo. Bảng 4.4 đối chiếu kết quả với bốn mục tiêu tại [mục 1.2](#muc-1-2) và bổ sung tiêu chí hiệu quả xử lý ở chặng nạp dữ liệu.

<a id="bang-4-4"></a>

*Bảng 4.4. Đối chiếu mục tiêu, kết quả và phạm vi kiểm chứng trên preset 1m*

| Tiêu chí | Kết quả | Phạm vi kiểm chứng |
|---|---|---|
| Toàn vẹn giao dịch | Khi hai khách cùng đặt sản phẩm cuối cùng, hệ thống chỉ tạo một đơn. Gửi lại yêu cầu không tạo đơn mới hoặc trừ kho lần nữa. | Hai yêu cầu đồng thời trên bản sao PostgreSQL. |
| Độ chính xác của dữ liệu | Silver khớp với nguồn về số đơn và giá trị đơn hàng. Sau đồng bộ, hai bảng tổng hợp BI khớp với PostgreSQL ở cả 360 nhóm tiền hoàn, tổng cộng 5.542.321.700 VND. | Môi trường chính; tiền hoàn được nhóm theo ngày hoàn, kênh và cửa hàng. |
| Vận hành và phục hồi | Cả 293 tác vụ thuộc bốn lượt chạy đều thành công ngay lần đầu. Khi Gold gặp lỗi trên bản sao, BI vẫn phục vụ kỳ trước; sau khi nạp bù và chạy lại, đơn đến muộn chỉ xuất hiện một lần. | Nghiệm thu trên môi trường chính; chủ động gây lỗi và phục hồi trên bản sao. |
| Hiệu quả xử lý | Với cùng mốc chốt, nạp tăng dần chỉ cần trích 4.569 đơn có cập nhật thay vì 1.097.264 đơn lịch sử. | Số đơn đủ điều kiện trích xuất trên bản sao 1m, không phải thời gian xử lý. |
| Trực quan hóa và phân quyền | Tám bảng điều khiển hiển thị dữ liệu. Hai quản lý cửa hàng chỉ xem được số liệu của chi nhánh được cấp quyền. | Bản sao 1m; kết quả phân quyền tại [mục 4.6.3](#muc-4-6-3). |

Ngày 13/12/2026, hệ thống hoàn thành bốn lượt chạy trên môi trường chính: dựng lại lịch sử, nạp danh mục, nạp tăng dần và đồng bộ (Hình 4.18). Kỳ nạp hằng ngày không phát sinh giao dịch mới nên kết quả này xác nhận khả năng điều phối, không phản ánh tốc độ xử lý khi có tải.

<a id="hinh-4-18"></a>

![Airflow hiển thị bốn lượt dựng lại lịch sử, nạp danh mục, nạp tăng dần và đồng bộ đều thành công.](../assets/report/verification-main-p0-runs.png)

*Hình 4.18. Bốn lượt chạy nghiệm thu trên Airflow với preset 1m. Ảnh chụp từ bản sao chỉ đọc của nhật ký điều phối trên môi trường chính.*

Trạng thái thành công trên Airflow cho biết luồng xử lý đã hoàn tất. Để xác định dữ liệu người dùng thực sự xem được, cần đối chiếu thêm kỳ công bố trên Superset. Sau đồng bộ, bảng điều khiển Doanh thu bán lẻ hiển thị kỳ ngày 13/12/2026 với trạng thái “Đã đối soát” (Hình 4.19).

<a id="hinh-4-19"></a>

![Thẻ Superset hiển thị kỳ Gold ngày 13/12/2026, công bố lúc 21:42 giờ Việt Nam, trạng thái Đã đối soát.](../assets/report/verification-main-p0-bi-publication.png)

*Hình 4.19. Kỳ Gold đã đối soát trên dashboard Doanh thu bán lẻ. Mốc công bố sau đồng bộ là 21:42 ngày 13/12/2026 theo giờ Việt Nam.*

Số liệu đối chiếu từ Airflow, PostgreSQL, Trino và Superset được tóm tắt trong [Phụ lục](#phu-luc).

<a id="muc-4-8-2"></a>

### **4.8.2. Các giới hạn hiện tại của hệ thống**

**Dữ liệu.** Tập 1m được tạo từ các phân bố tham khảo của H&M, Olist và các giả định nghiệp vụ. Kết quả cho phép kiểm tra cách tính chỉ tiêu, nhưng chưa đủ để kết luận về hành vi mua hàng thực tế tại Việt Nam.

**Hạ tầng.** Các dịch vụ chạy trên cùng một máy và dùng chung tài nguyên. Kết quả chưa cho biết hệ thống có thể mở rộng đến mức nào khi phân bổ công việc trên nhiều nút.

**Phạm vi thực nghiệm.** Đề tài chưa đo độ trễ từ giao dịch đến báo cáo khi nhiều người cùng truy vấn. Việc phục hồi một bảng tổng hợp Gold cũng chưa chứng minh khả năng khôi phục toàn hệ thống khi dịch vụ lưu trữ gặp sự cố.

<a id="muc-4-8-3"></a>

### **4.8.3. Hướng nghiên cứu và phát triển trong tương lai**

**Hiệu chỉnh dữ liệu mô phỏng.** Khi có dữ liệu bán lẻ trong nước được phép sử dụng, đối chiếu quy mô giỏ hàng, tỷ lệ hủy và tỷ lệ trả hàng với một mẫu độc lập để điều chỉnh bộ sinh.

**Đánh giá khả năng mở rộng.** Triển khai thử trên nhiều nút và so sánh với cấu hình một máy trên cùng tập 1m. Đo thời gian xử lý và mức sử dụng tài nguyên để xác định khâu cần mở rộng.

**Đánh giá trong điều kiện vận hành.** Đo thời gian từ lúc ghi nhận giao dịch đến khi số liệu xuất hiện trên báo cáo qua nhiều kỳ có người truy vấn đồng thời. Diễn tập khôi phục từ bản sao lưu và đối chiếu lại các chỉ tiêu trước khi mở quyền truy cập báo cáo.

---

<a id="ket-luan"></a>

## KẾT LUẬN

Đồ án kết nối hệ thống giao dịch FastAPI và PostgreSQL với Data Lakehouse xử lý theo lô và lớp báo cáo Superset. Các chỉ tiêu đơn đặt, doanh thu, hoàn tiền, giao đúng hạn và tồn kho được trình bày theo mốc nghiệp vụ và cấp dữ liệu tương ứng. Phép thử trên hai tài khoản quản lý xác nhận dữ liệu được giới hạn theo chi nhánh và thay đổi theo quyền đã đồng bộ.

Trên preset 1m, môi trường triển khai chính hoàn thành dựng lại lịch sử và điều phối một kỳ không phát sinh giao dịch mới. PostgreSQL, Silver và các bảng phục vụ BI khớp trong phạm vi đối soát của từng chỉ tiêu. Phép thử riêng trên bản sao xác nhận đơn đến muộn có thể được nạp bù một lần và BI tiếp tục phục vụ kỳ đã đối soát trong lúc sửa lỗi Gold. Các kết quả hỗ trợ đánh giá tính nhất quán và cơ chế công bố theo kỳ trong môi trường mô phỏng. Kiểm chứng dưới tải, mở rộng phạm vi phân quyền và diễn tập phục hồi toàn hệ thống là các bước đánh giá tiếp theo.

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

<a id="phu-luc"></a>

# **PHỤ LỤC. MINH CHỨNG NGHIỆM THU PRESET 1m**

- **Điều phối trên môi trường chính.** Nhật ký Airflow ghi 112 tác vụ dựng lại, 31 tác vụ nạp danh mục, 66 tác vụ nạp tăng dần và 84 tác vụ đồng bộ thành công. Bản ghi sự kiện xác nhận đồng bộ nhận tín hiệu công bố từ luồng nạp tăng dần. Cả năm phép kiểm Gold đều đạt ở từng lượt có công bố. Kết quả đọc lại Staging cho kỳ nghiệm thu cho thấy cả 12 bảng giao dịch đều có 0 dòng.
- **Đối soát lịch sử và công bố.** Truy vấn PostgreSQL và Trino khớp 1.147.317 đơn với tổng giá trị đặt 1.044.888.079.950 VND và 4.218.889 dòng chi tiết với tổng giá trị dòng 1.053.190.997.000 VND ở nguồn và Silver. Đối soát tiền hoàn ghi nhận 25.562 khoản đủ điều kiện. Kết quả đọc lại từ BI và thẻ Superset ghi kỳ đã công bố sau đồng bộ lúc 21:42 ngày 13/12/2026, giờ Việt Nam.
- **Checkout đồng thời trên bản sao 1m.** PostgreSQL ghi nhận cả hai yêu cầu cùng chờ khóa trước khi lần lượt nhận HTTP 200 và HTTP 409. Sau khi gửi lại yêu cầu thành công, đối chiếu cơ sở dữ liệu vẫn cho thấy một đơn, một dòng hàng, một khoản thanh toán COD và một biến động kho −1. Tồn kho giảm từ 1 xuống 0 và giữ nguyên sau khi gửi lại.
- **Kiểm tra biên trích xuất trên bản sao 1m.** Trong cửa sổ thử từ 07:00 đến trước 07:01 ngày 01/06/2026 theo giờ Việt Nam, PostgreSQL có một đơn cập nhật đúng cận đầu và hai đơn cập nhật đúng cận cuối. Đọc lại bảng Staging xác nhận chỉ có đơn ở cận đầu. Cửa sổ ngắn được chọn để kiểm điều kiện lọc của chặng trích xuất, không phải một lượt nạp hằng ngày.
- **Phạm vi nạp đơn hàng trên bản sao 1m.** Tại mốc chốt 03:00 ngày 15/06/2026 theo giờ Việt Nam, PostgreSQL có 1.097.264 đơn được tạo trước mốc này. Khi tính cả một kỳ đọc lùi, có 4.569 đơn cập nhật từ 03:00 ngày 13/06 đến trước mốc chốt. Cả hai số đều tính trên cùng bản sao; tổng 1.147.317 đơn ở Bảng 4.3 bao gồm cả những đơn được tạo sau mốc chốt.
- **Nạp bù và phục hồi Gold trên bản sao.** Nhật ký Airflow và truy vấn đối soát xác nhận đơn đến muộn trị giá 158.000 VND vắng mặt ở Gold sau kỳ nạp ban đầu. Khi nạp bù với lỗi có kiểm soát ở bảng tổng hợp doanh thu, BI vẫn trả kỳ đã công bố trước đó. Sau khi chạy lại tác vụ lỗi và các bước phụ thuộc, đơn thử xuất hiện đúng một lần ở Gold và BI ghi nhận 128.000 VND doanh thu thuần. Chạy lại toàn kỳ giữ nguyên số đơn và số tiền này.
- **Đọc lùi trên bản sao.** Trạng thái Airflow và truy vấn SQL xác nhận kỳ sau thu lại cập nhật đến muộn của một đơn đã có. Bảng tổng hợp doanh thu và bản công bố BI cùng phản ánh 672.000 VND doanh thu thuần của trường hợp thử.
- **Phép thử bán hàng ban đầu trên môi trường cô lập.** Truy vấn PostgreSQL và Gold cho ngày 04/12/2026 khớp 1.000 đơn online và 197.525.000 VND doanh thu thuần. Trình duyệt Superset hiển thị 1.000 đơn và làm tròn doanh thu thành 198 triệu VND. Nhật ký Airflow ghi lượt nạp tăng dần thất bại ở bước bảo trì sau Gold, với 61/64 tác vụ thành công và cảnh báo đối soát tồn kho trên 19 dòng.
