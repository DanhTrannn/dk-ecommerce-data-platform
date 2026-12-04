# **THIẾT KẾ VÀ TRIỂN KHAI DATA LAKEHOUSE PHỤC VỤ XỬ LÝ VÀ PHÂN TÍCH DỮ LIỆU CHO WEBSITE THƯƠNG MẠI ĐIỆN TỬ THỜI TRANG**

---

# **TÓM TẮT**

Đề tài xây dựng nền tảng Data Lakehouse cho nhà bán lẻ thời trang D&K, với hai kênh bán trực tuyến và tại cửa hàng. Bài toán là hợp nhất dữ liệu giao dịch và chuyển chúng thành các chỉ số doanh thu, đơn hàng, giao vận và tồn kho có thể đối soát, mà không để công cụ phân tích truy vấn trực tiếp cơ sở dữ liệu vận hành.

Hệ thống gồm nguồn FastAPI và PostgreSQL, bộ sinh dữ liệu giao dịch mô phỏng, pipeline nạp theo lô do Airflow điều phối, bảng Iceberg trên MinIO được quản lý bằng Polaris, và tầng mô hình phân tích do dbt dựng trên Trino. Superset đọc các mart Gold; quyền truy cập được tách giữa workload ghi dữ liệu, workload đọc phân tích và người xem dashboard. Pipeline nạp 19 bảng giao dịch và danh mục từ lược đồ nguồn 28 bảng, phục vụ 14 mart nghiệp vụ và tám dashboard.

Đánh giá phân biệt demo đầu cuối ở cấu hình `100k`, đối soát tám KPI trên dữ liệu `1m` và các bộ kiểm thử tại từng mốc mã. Các kết quả cho thấy đường đi từ nguồn đến chỉ số trong phạm vi đã thử; chúng không phải phép đo năng lực xử lý của cụm sản xuất. Nhật ký truy cập đã có đầu ra JSON và Parquet, nhưng luồng nạp log vào Lakehouse và phễu theo phiên chưa được triển khai.

**Từ khóa:** Data Lakehouse, Apache Iceberg, xử lý theo lô, Apache Airflow, đối soát KPI, thương mại điện tử đa kênh.

---

<a id="chuong-1"></a>

# **CHƯƠNG 1. TỔNG QUAN ĐỀ TÀI**

<a id="muc-1-1"></a>

## **1.1. Tính cấp thiết của đề tài**

Trong mô hình bán lẻ thời trang của đề tài, website và quầy POS dùng chung danh mục sản phẩm nhưng lấy hàng từ hai nơi khác nhau: kho trung tâm cho đơn trực tuyến, chi nhánh cho đơn tại quầy. Khi phát sinh thanh toán, giao nhận, hủy đơn và trả hàng, cơ sở dữ liệu nguồn phải giữ đúng trạng thái của từng giao dịch. Báo cáo lại cần đọc lịch sử và tổng hợp trên nhiều đơn. Nếu xử lý hai tải công việc trên cùng nguồn mà không tách phạm vi, truy vấn thống kê có thể cạnh tranh tài nguyên với luồng ghi đơn. Ngay cả khi nguồn hoạt động bình thường, báo cáo của hai bộ phận vẫn có thể lệch nhau nếu dùng ngày nghiệp vụ hoặc định nghĩa chỉ tiêu khác nhau.

Các sai lệch có thể xảy ra ngay cả khi dữ liệu nguồn đúng: đếm trùng đơn hàng khi nối bảng đầu đơn với bảng chi tiết dòng hàng, ghi nhận doanh thu sai kỳ báo cáo đối với đơn giao vắt qua cuối tháng, hoặc cộng dồn tồn kho qua nhiều ngày như một đại lượng cộng tính. Bên cạnh đó, yêu cầu phân tách quyền truy cập dữ liệu theo từng chi nhánh đặt ra bài toán vừa đảm bảo tính mở của nền tảng phân tích, vừa kiểm soát được phạm vi dữ liệu hiển thị cho từng nhóm người dùng.

Đề tài chọn xây dựng một luồng Data Lakehouse tách khỏi ứng dụng giao dịch. Hệ thống OLTP tiếp tục xử lý đơn, thanh toán và tồn kho; dữ liệu được nạp theo lô để phục vụ các truy vấn phân tích (OLAP). Nạp theo lô là cách nhận dữ liệu, không phải định nghĩa của OLAP. Để báo cáo có thể kiểm tra, mỗi chỉ tiêu giữ quy tắc tính, mức chi tiết và ngày nghiệp vụ từ lúc thiết kế mô hình đến lúc trình bày.

<a id="muc-1-2"></a>

## **1.2. Mục tiêu nghiên cứu**

Mục tiêu tổng quát của đề tài là xây dựng một mô hình tham chiếu cho hệ thống bán lẻ thời trang đa kênh mô phỏng tại Việt Nam, kết nối xuyên suốt từ lớp giao dịch nghiệp vụ đến lớp phân tích kinh doanh trên kiến trúc Data Lakehouse triển khai thử nghiệm cục bộ. Hệ thống không hướng tới mô phỏng thị trường thực tế hay đánh giá hiệu năng cụm phân tán, mà tập trung chứng minh tính đúng đắn về nghiệp vụ, tính nhất quán dữ liệu và khả năng kiểm soát chất lượng xuyên suốt đường ống dữ liệu.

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

- **Về dữ liệu:** Hệ thống sử dụng 12 tháng dữ liệu lịch sử tổng hợp và các kịch bản sinh dữ liệu qua API. Các kết quả phân tích chỉ phục vụ mục đích kiểm chứng mô hình kỹ thuật, không đại diện cho số liệu thị trường thực tế.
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
- **Về hệ thống nguồn:** Hoàn thiện API nghiệp vụ và giao diện mô phỏng gọi API. Kiểm tra đầu ra bằng mã đơn, trạng thái và biến động tồn; phép thử đồng thời và gửi lại checkout là tiêu chí nghiệm thu riêng.
- **Về mặt đường ống dữ liệu và phân tích:** Vận hành thông suốt chuỗi nạp khởi tạo và nạp gia tăng theo lô từ cơ sở dữ liệu nguồn qua các tầng Staging, Bronze, Silver, Gold trên kho đối tượng và danh mục quản lý bảng, phục vụ truy vấn SQL và hiển thị các chỉ số cốt lõi trên bảng điều khiển trực quan với cơ chế chặn lỗi khóa và cảnh báo chất lượng dữ liệu. Về BI, báo cáo cần cho phép đối soát KPI theo một kỳ đã xác định và kiểm tra riêng vai trò mở dashboard với phạm vi dữ liệu được xem.

<a id="chuong-2"></a>

# **CHƯƠNG 2. CƠ SỞ LÝ THUYẾT VÀ CÔNG NGHỆ ÁP DỤNG**

<a id="muc-2-1"></a>

## **2.1. Tổng quan về thương mại điện tử và bán hàng đa kênh**

<a id="muc-2-1-1"></a>

### **2.1.1. Mô hình thương mại điện tử và bán hàng đa kênh**

Trong phạm vi đề tài, bán hàng đa kênh nghĩa là nhận giao dịch từ website và quầy POS rồi theo dõi chúng trên cùng nền dữ liệu. Hai kênh dùng chung định danh sản phẩm và biến thể, nhưng không hợp nhất mọi quy trình giao hàng, hoàn tất đơn hay quan hệ khách hàng. Đề tài không tích hợp sàn hoặc nhận diện hành trình của một khách xuyên kênh.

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

## **2.2. Kiến trúc và công nghệ phát triển hệ thống thương mại điện tử**

<a id="muc-2-2-1"></a>

### **2.2.1. Kiến trúc Web Client–Server và REST API**

Hệ thống bán lẻ đa kênh được tổ chức theo mô hình Client–Server tách biệt hoàn toàn lớp giao diện người dùng với lớp xử lý nghiệp vụ thông qua giao diện lập trình ứng dụng REST API. Trong kiến trúc này, máy chủ ứng dụng đóng vai trò cổng kiểm soát duy nhất (single gatekeeper) tiếp nhận yêu cầu HTTP, xác thực danh tính, kiểm tra tính hợp lệ của dữ liệu đầu vào và thực thi các quy tắc chuyển trạng thái đơn hàng trước khi tương tác với cơ sở dữ liệu.

FastAPI kiểm tra lược đồ đầu vào, danh tính và điều kiện nghiệp vụ, sau đó trả dữ liệu hoặc lỗi cho Streamlit. Ví dụ, giá và tồn hiển thị trên giỏ chỉ giúp khách chọn; khi xác nhận, dịch vụ phải tính lại từ dữ liệu hiện tại trước khi ghi đơn. Kịch bản đi qua API vì cần kiểm chứng các quy tắc này, không sửa bảng nguồn trực tiếp để tạo kết quả mong muốn.

Một nguyên tắc quan trọng tại lớp API là xử lý tính chống lặp (idempotency) có chọn lọc. Đối với thao tác tạo đơn tại bước checkout, mạng không ổn định có thể khiến trình khách gửi lại cùng một yêu cầu hợp lệ nhiều lần. Bằng cách gắn một khóa chống lặp duy nhất cho mỗi yêu cầu tạo đơn, máy chủ có thể nhận diện yêu cầu gửi lại và trả về kết quả của giao dịch đã xử lý thành công thay vì tạo thêm đơn hàng mới. Tuy nhiên, cần lưu ý giới hạn kỹ thuật: cơ chế chống lặp chỉ áp dụng theo khóa cho những thao tác ghi được thiết kế hỗ trợ, không thể suy diễn rằng mọi thao tác trên API đều tự động chống lặp, và càng không thể coi một chuỗi nhiều yêu cầu API liên tiếp là một khối nguyên tử dùng chung một giao dịch cơ sở dữ liệu.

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

# **CHƯƠNG 3. PHÂN TÍCH VÀ THIẾT KẾ HỆ THỐNG**

## **3.1. Phân tích yêu cầu hệ thống**

### **3.1.1. Bối cảnh và phát biểu bài toán**

D&K kinh doanh thời trang qua website và các cửa hàng. Hệ thống giao dịch hỗ trợ xem sản phẩm, đặt hàng, thanh toán qua VietQR, giao hàng thu hộ (COD) và đổi trả. Máy chủ web ghi nhật ký tương tác của người dùng.

Ban giám đốc và các bộ phận của D&K cần một nơi phân tích dữ liệu tập trung. Việc tổng hợp báo cáo thủ công từ cơ sở dữ liệu giao dịch tốn thời gian, dễ phát sinh sai sót và làm chậm hệ thống bán hàng, trong khi dữ liệu nhật ký chưa được khai thác. Bài toán đặt ra là thiết kế nền tảng tự động thu thập, xử lý, đối soát và phân quyền truy cập dữ liệu phân tích, đồng thời hạn chế ảnh hưởng đến hệ thống vận hành.

### **3.1.2. Tác nhân và phạm vi hệ thống**

Ranh giới **Hệ thống thương mại điện tử và nền tảng dữ liệu D&K** bao gồm API bán hàng, Streamlit Console, pipeline dữ liệu, phân hệ quản trị quyền Lakehouse và BI. API xử lý nghiệp vụ mua hàng trực tuyến, còn Console cho phép trình diễn các thao tác qua API. Airflow điều phối tác vụ nội bộ của pipeline. Bảng dưới đây nêu trách nhiệm và nhu cầu khai thác của từng tác nhân.

| Tác nhân | Trách nhiệm và nhu cầu khai thác |
|---|---|
| **Khách hàng (Customer)** | Duyệt sản phẩm theo màu/size, quản lý giỏ hàng, đặt hàng, thanh toán VietQR/COD, theo dõi đơn, đánh giá và yêu cầu đổi trả. |
| **Quản lý cửa hàng** | Bán hàng tại quầy qua API POS, tra cứu và điều chỉnh tồn kho tại cửa hàng được phân công. |
| **Quản lý kho** | Quản lý sản phẩm và ghi nhận nhập hàng vào kho. |
| **Quản trị viên nghiệp vụ** | Xử lý đơn hàng, vận đơn và đổi trả, quản lý trạng thái tài khoản và quyền sử dụng COD. Có quyền thao tác POS, nhập hàng, điều chuyển hàng và điều chỉnh tồn kho cửa hàng. |
| **Kỹ sư dữ liệu** | Mô phỏng giao dịch qua Console để kiểm chứng luồng dữ liệu, vận hành DAG và xử lý thay đổi ở nguồn. |
| **Quản trị nền tảng** | Dùng tài khoản bootstrap để quản lý quyền trên Polaris và cấp credential cho workload qua Console. |
| **Người xem BI** | Xem báo cáo Superset theo vai trò, với phạm vi dữ liệu theo cửa hàng khi áp dụng RLS. |

Hệ thống lưu hồ sơ nhân viên giao nhận trong `delivery_staff`. Quản trị viên nghiệp vụ dùng API quản lý đơn hàng để ghi nhận các lần giao và khoản tiền COD đã thu hộ.

### **3.1.3. Yêu cầu chức năng**

* **Nhóm chức năng ứng dụng giao dịch**:
  * Quản lý danh mục, sản phẩm và biến thể SKU (màu, size, giá niêm yết, giá vốn).
  * Giỏ hàng và checkout bảo đảm tồn kho nhất quán bằng khóa dòng.
  * Bán hàng tại quầy POS. Mã giảm giá áp dụng trong checkout online.
  * Nhập hàng và sổ cái biến động kho.
  * Vận đơn, các lần giao, thu hộ COD và quy trình đổi trả – hoàn tiền nhiều bước.
  * Ghi nhật ký truy cập API tự động, ngoại trừ route health check.
* **Nhóm chức năng nền tảng dữ liệu và phân tích**:
  * Nạp và đối soát 19 bảng nguồn ở lần init. Hằng ngày ghi đè 7 bảng danh mục và nạp gia tăng 12 bảng giao dịch.
  * Phát hiện dòng bị xoá ở nguồn và giữ dấu vết (xoá mềm) qua mọi tầng; cho phép xoá cứng chủ động.
  * Phát hiện thay đổi cột ở nguồn: tự áp dụng thay đổi an toàn, dừng với thay đổi phá vỡ, không nạp cột chưa được duyệt.
  * Dựng 7 dimension, 6 fact và 14 mart phục vụ KPI.
  * Quản trị quyền Lakehouse: principal, role, quyền theo catalog/namespace/bảng và cấp credential cho workload.
  * Dashboard trực quan hóa trên Superset.

### **3.1.4. Yêu cầu phi chức năng**

* **Tính toàn vẹn và nhất quán**: giao dịch nguồn tuân thủ ACID. Mỗi truy vấn phân tích đọc một snapshot Iceberg hoàn chỉnh. Lần nạp toàn bộ phải khớp nguồn về số dòng, tổng tiền và số dư sổ kho tại cùng mốc thời gian.
* **Chạy lại an toàn (idempotency)**: phép ghi theo khóa và mốc tiến độ cho phép chạy lại khi đầu vào tương đương. Các DAG dùng chung staging cần chạy tuần tự.
* **Khả năng mở rộng**: tách tính toán (PyIceberg, Trino) và lưu trữ (MinIO). Kịch bản kiểm chứng đầu cuối dùng preset `100k`. Các preset lớn hơn phục vụ sinh dữ liệu và đo tải theo từng cấu hình.
* **Bảo mật**: dữ liệu cá nhân chỉ vào Lakehouse khi cột được duyệt; workload không giữ khóa lưu trữ; Trino tách quyền đọc và ghi; API xác thực JWT, chống CSRF và phân quyền RBAC.

## **3.2. Phân tích chức năng và quy trình nghiệp vụ**

Các sơ đồ use case mô tả phạm vi đã triển khai theo ký hiệu UML 2.5.1. Sơ đồ tổng quát xác định ranh giới toàn hệ thống, còn sơ đồ chi tiết xác định ranh giới từng phân hệ. Polaris và credential-exporter hỗ trợ Console quản trị quyền, gồm giao diện và API quản trị. Trino hỗ trợ Superset. ERD dùng ký hiệu crow's foot, với mã nguồn PlantUML tại `assets/report/uml/`. Sơ đồ kiến trúc hạ tầng dùng logo để nhận diện công nghệ, với mã nguồn tại `assets/report/arch/render.py`.

Mỗi use case trên sơ đồ phân hệ có mã riêng và một bảng đặc tả tương ứng. Bảng ở mục 3.2.1 dùng các mã này để dẫn từ mục tiêu nghiệp vụ tổng quát đến đặc tả chi tiết.

### **3.2.1. Sơ đồ use case tổng quát**

![Sơ đồ use case tổng quát](../assets/report/uc-overview.svg)

| Phân hệ | Use case tổng quát | Tác nhân chính | Đặc tả chi tiết |
|---|---|---|---|
| **Nguồn giao dịch** | Mua hàng trực tuyến | Khách hàng | UC-12, UC-13, UC-01, UC-14, UC-15, UC-03 |
| **Nguồn giao dịch** | Bán hàng tại quầy | Quản lý cửa hàng, quản trị viên nghiệp vụ | UC-02 |
| **Nguồn giao dịch** | Quản lý tồn kho | Quản lý cửa hàng, quản lý kho, quản trị viên nghiệp vụ | UC-16, UC-22 |
| **Nguồn giao dịch** | Xử lý đơn hàng và đổi trả | Quản trị viên nghiệp vụ | UC-17, UC-18 |
| **Nguồn giao dịch** | Quản lý tài khoản khách hàng | Quản trị viên nghiệp vụ | UC-20 |
| **Nguồn giao dịch** | Mô phỏng giao dịch nghiệp vụ | Kỹ sư dữ liệu | UC-04 |
| **Pipeline dữ liệu** | Nạp và xử lý dữ liệu | Kỹ sư dữ liệu | UC-05, UC-06, UC-07, UC-08, UC-23, UC-24 |
| **Quản trị quyền** | Quản lý quyền truy cập dữ liệu | Quản trị nền tảng | UC-09, UC-10, UC-25, UC-26, UC-27 |
| **BI** | Xem báo cáo phân tích | Người xem BI | UC-11 |

Quản lý sản phẩm (UC-19) và quản lý mã giảm giá (UC-21) được thể hiện ở sơ đồ chi tiết nguồn giao dịch, mục 3.2.2.

Phân hệ nguồn cung cấp cho Lakehouse dữ liệu giao dịch đã qua các kiểm tra nghiệp vụ. Kỹ sư dữ liệu chạy kịch bản trên Console để tạo giao dịch qua API và có dữ liệu đầu vào cho việc kiểm chứng luồng từ nguồn đến báo cáo. Đề tài tập trung vào các bước nạp, xử lý, phân quyền và khai thác dữ liệu.

### **3.2.2. Phân hệ nguồn giao dịch**

![Sơ đồ use case phân hệ nguồn giao dịch](../assets/report/uc-source.svg)

Phân hệ nguồn giao dịch gồm API nghiệp vụ và chức năng mô phỏng trên Streamlit Console. Quản lý cửa hàng bán hàng qua POS và điều chỉnh tồn kho tại cửa hàng được phân công. Quản lý kho phụ trách nhập hàng và quản lý sản phẩm. Quản trị viên nghiệp vụ tra cứu tài khoản khách hàng, đổi trạng thái tài khoản và khôi phục quyền COD. Khách hàng có thể xem đơn, hủy đơn hoặc xác nhận đã nhận hàng tùy trạng thái đơn.

Khi yêu cầu đặt hàng thiếu trường phương thức thanh toán, API mặc định chọn VietQR. Với VietQR, hệ thống ghi nhận thanh toán khi tạo đơn. Với COD, khoản thanh toán chờ được thu khi giao hàng. Nếu khách gửi mã giảm giá hợp lệ, API áp dụng mã trước khi tính tổng tiền. Bảng dưới đây đặc tả luồng đặt hàng trực tuyến.

**Bảng 3.1. Đặc tả UC-01 Đặt hàng trực tuyến**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-01, Đặt hàng trực tuyến |
| **Tác nhân** | Khách hàng |
| **Mô tả** | Khách chuyển giỏ hàng thành đơn, thanh toán VietQR hoặc chọn COD. |
| **Tiền điều kiện** | Khách đã đăng nhập; giỏ có ít nhất một biến thể. |
| **Kích hoạt** | `POST /api/v1/checkout` kèm header `Idempotency-Key`; có thể gọi `POST /api/v1/checkout/quote` trước để xem giá. |
| **Luồng chính** | 1. Kiểm tra phiên, CSRF và `Idempotency-Key`.<br>2. Đọc phương thức thanh toán, mặc định VietQR. Khóa dòng tồn kho của các biến thể (`FOR UPDATE`) và kiểm tra đủ hàng.<br>3. Tính tổng tiền đơn hàng.<br>4. Tạo `orders`, `order_items` (chụp giá bán và giá vốn), `payments`, `order_status_history`.<br>5. Trừ tồn, ghi `inventory_transactions`.<br>6. Commit một lần: VietQR tạo đơn `paid`, COD tạo đơn `confirmed` với thanh toán `pending`. |
| **Luồng thay thế, ngoại lệ** | 1a. Gửi lại cùng key: trả đơn đã tạo, không tạo đơn mới; key của khách khác trả 409.<br>2a. Khách bị khóa COD chọn COD: từ chối, gợi ý VietQR.<br>2b. Thiếu hàng: trả lỗi, không thay đổi dữ liệu.<br>3a. Khi yêu cầu có mã giảm giá, kiểm tra và áp dụng mã trước khi tính tổng tiền. Ghi `coupon_redemptions` khi tạo đơn.<br>3b. Mã không hợp lệ: trả lỗi, không thay đổi dữ liệu.<br>6a. Deadlock hoặc hết thời gian chờ khóa: chạy lại cả giao dịch, số lần có giới hạn. |
| **Hậu điều kiện** | Đơn, thanh toán và sổ cái kho nhất quán; các dòng mới có `created_at`, `updated_at` cho DAG incremental nạp. |

**Bảng 3.2. Đặc tả UC-02 Bán hàng tại quầy**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-02, Bán hàng tại quầy |
| **Tác nhân** | Quản lý cửa hàng, quản trị viên nghiệp vụ |
| **Mô tả** | Tác nhân tạo giao dịch bán hàng trực tiếp tại một cửa hàng đang hoạt động. |
| **Tiền điều kiện** | Tác nhân đã đăng nhập. Cửa hàng đang hoạt động, có tồn và thuộc phạm vi POS của tài khoản. |
| **Kích hoạt** | `POST /api/v1/pos/transactions` (tra cứu bằng `GET /api/v1/pos/products`). |
| **Luồng chính** | 1. Kiểm tra vai trò, CSRF và cửa hàng.<br>2. Khóa và kiểm tra tồn `store_inventory` của cửa hàng.<br>3. Tạo đơn kênh POS, dòng đơn, thanh toán và lịch sử trạng thái.<br>4. Trừ tồn cửa hàng, ghi sổ cái.<br>5. Đơn chuyển thẳng `completed`. |
| **Luồng thay thế, ngoại lệ** | 2a. Thiếu hàng hoặc biến thể không bán được: từ chối giao dịch.<br>3a. Số tiền khách trả bằng tiền mặt thấp hơn tổng tiền: từ chối giao dịch. |
| **Hậu điều kiện** | Đơn hoàn tất, doanh thu ghi nhận trong ngày; dữ liệu đi vào `mart_pos_hourly` và `mart_sales_daily`. |

**Bảng 3.3. Đặc tả UC-03 Yêu cầu đổi trả**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-03, Yêu cầu đổi trả |
| **Tác nhân** | Khách hàng |
| **Mô tả** | Gửi yêu cầu trả hàng và hoàn tiền cho các dòng hàng đã mua. |
| **Tiền điều kiện** | Khách đăng nhập, là chủ đơn và đơn đã giao hoặc hoàn tất trong thời hạn 7 ngày đổi trả. |
| **Kích hoạt** | Gọi `POST /api/v1/orders/{order_number}/returns` với `Idempotency-Key`. |
| **Luồng chính** | 1. Chọn dòng hàng, số lượng trả, lý do và thông tin nhận tiền.<br>2. Hệ thống kiểm tra đơn và số lượng có thể trả.<br>3. Tạo yêu cầu `refund` ở trạng thái `pending_review` cùng các dòng hàng trả. |
| **Luồng thay thế, ngoại lệ** | Yêu cầu quá hạn, thiếu điều kiện hoặc vượt số lượng được trả bị từ chối. Khách có thể hủy yêu cầu ở trạng thái `pending_review`. |
| **Hậu điều kiện** | Khách nhận mã yêu cầu và có thể theo dõi trạng thái. Yêu cầu được chuyển sang luồng xử lý UC-18. |

**Bảng 3.4. Đặc tả UC-04 Mô phỏng giao dịch nghiệp vụ**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-04, Mô phỏng giao dịch nghiệp vụ |
| **Tác nhân** | Kỹ sư dữ liệu |
| **Mô tả** | Tạo giao dịch qua API để kiểm chứng dữ liệu từ nguồn tới các mart tương ứng. |
| **Tiền điều kiện** | Stack đang chạy, có dữ liệu danh mục và tài khoản mô phỏng. |
| **Kích hoạt** | Màn hình **Mô phỏng API** của Streamlit Console. |
| **Luồng chính** | 1. Chọn một trong 8 kịch bản (mua hàng, giao thành công, giao thất bại, huỷ đơn, đánh giá, đổi trả, coupon, POS), số lượt, số lượng mỗi lượt và khoảng nghỉ.<br>2. Worker nền gọi API như khách và admin theo các bước của kịch bản.<br>3. Sau mỗi bước, đọc lại API để xác minh.<br>4. Hiển thị số lượt Đã xác minh, Thất bại, Chưa xác định. |
| **Luồng thay thế, ngoại lệ** | 2a. Lỗi mạng sau khi gửi: lượt được đánh dấu Chưa xác định, không tự gửi lại; journal giữ idempotency key để tra cứu. |
| **Hậu điều kiện** | Có giao dịch nguồn mới; mart liên quan đổi sau lần pipeline kế tiếp. |

**Bảng 3.5. Đặc tả UC-12 Đăng ký, đăng nhập**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-12, Đăng ký, đăng nhập |
| **Tác nhân** | Khách hàng |
| **Mô tả** | Tạo tài khoản khách hàng hoặc mở phiên truy cập. |
| **Tiền điều kiện** | Thông tin đăng ký hợp lệ hoặc tài khoản hiện có đang hoạt động. |
| **Kích hoạt** | Gọi `POST /api/v1/auth/register` hoặc `POST /api/v1/auth/login`. |
| **Luồng chính** | 1. Đăng ký bằng email, tên hiển thị và mật khẩu, hoặc gửi thông tin đăng nhập.<br>2. Hệ thống chuẩn hóa email, tạo tài khoản với mật khẩu đã băm hoặc kiểm tra thông tin đăng nhập.<br>3. API cấp cookie xác thực và CSRF. |
| **Luồng thay thế, ngoại lệ** | Email đã đăng ký, thông tin đăng nhập sai hoặc tài khoản đã vô hiệu hóa dẫn tới yêu cầu bị từ chối. |
| **Hậu điều kiện** | Khách có phiên xác thực để dùng giỏ hàng và đặt hàng. |

**Bảng 3.6. Đặc tả UC-13 Duyệt sản phẩm, quản lý giỏ hàng**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-13, Duyệt sản phẩm, quản lý giỏ hàng |
| **Tác nhân** | Khách hàng |
| **Mô tả** | Tìm sản phẩm và chuẩn bị các biến thể muốn mua trong giỏ hàng. |
| **Tiền điều kiện** | Khách có thể xem danh mục công khai. Các thao tác giỏ hàng cần phiên đăng nhập. |
| **Kích hoạt** | Tra cứu `/api/v1/products`; đọc `/api/v1/cart` hoặc cập nhật dòng giỏ qua `/api/v1/cart/items/{variant_public_id}`. |
| **Luồng chính** | 1. Duyệt danh mục và xem thông tin sản phẩm.<br>2. Chọn biến thể và số lượng.<br>3. Hệ thống tạo giỏ hoạt động khi thêm dòng đầu, lưu hoặc xóa dòng theo yêu cầu rồi trả giỏ hiện tại. |
| **Luồng thay thế, ngoại lệ** | Biến thể không khả dụng hoặc thông tin không hợp lệ dẫn tới yêu cầu cập nhật bị từ chối. |
| **Hậu điều kiện** | Giỏ phản ánh lựa chọn hiện tại. Tồn kho được kiểm tra lại khi đặt hàng theo UC-01. |

**Bảng 3.7. Đặc tả UC-14 Theo dõi và quản lý đơn đã đặt**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-14, Theo dõi và quản lý đơn đã đặt |
| **Tác nhân** | Khách hàng |
| **Mô tả** | Xem đơn của mình, hủy đơn hoặc xác nhận nhận hàng khi trạng thái cho phép. |
| **Tiền điều kiện** | Khách đã đăng nhập. Với thao tác trên một đơn, tài khoản phải là chủ đơn. |
| **Kích hoạt** | Gọi `GET /api/v1/orders` hoặc API chi tiết; dùng `/cancel` hay `/complete` trên đơn khi cần đổi trạng thái. |
| **Luồng chính** | 1. Xem danh sách hoặc mã đơn cụ thể.<br>2. API trả thông tin và trạng thái đơn của khách.<br>3. Với yêu cầu hủy hay xác nhận đã nhận hàng, hệ thống kiểm tra CSRF, khóa idempotency và trạng thái rồi ghi chuyển trạng thái. |
| **Luồng thay thế, ngoại lệ** | Đơn không thuộc khách dẫn tới từ chối tra cứu. Đơn chỉ hủy được khi `paid` và xác nhận nhận hàng khi `delivered`; API từ chối chuyển trạng thái sai. |
| **Hậu điều kiện** | Khách biết trạng thái hiện tại. Đơn đổi trạng thái có lịch sử tương ứng. |

**Bảng 3.8. Đặc tả UC-15 Đánh giá sản phẩm**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-15, Đánh giá sản phẩm |
| **Tác nhân** | Khách hàng |
| **Mô tả** | Gửi đánh giá cho một dòng hàng đã mua. |
| **Tiền điều kiện** | Khách là chủ đơn `completed`; dòng hàng thuộc đơn và chưa được đánh giá. |
| **Kích hoạt** | Gọi `POST /api/v1/orders/{order_number}/items/{order_item_public_id}/review`. |
| **Luồng chính** | 1. Gửi số sao từ 1 đến 5 và nội dung nếu có.<br>2. API kiểm tra chủ đơn, trạng thái và đánh giá trùng.<br>3. Lưu đánh giá ở trạng thái `approved`. |
| **Luồng thay thế, ngoại lệ** | Đơn chưa hoàn tất, dòng hàng sai hoặc đã có đánh giá dẫn tới từ chối. |
| **Hậu điều kiện** | Đánh giá được lưu và hiển thị trong danh sách đánh giá đã duyệt của sản phẩm. |

**Bảng 3.9. Đặc tả UC-16 Nhập hàng**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-16, Nhập hàng |
| **Tác nhân** | Quản lý kho; Quản trị viên nghiệp vụ |
| **Mô tả** | Ghi nhận lô hàng nhập kho tổng và cập nhật tồn kho, giá vốn. |
| **Tiền điều kiện** | Tài khoản có quyền nhập kho. Phiếu có ít nhất một dòng biến thể hợp lệ. |
| **Kích hoạt** | Gọi `POST /api/v1/admin/inbound/receipts` với `Idempotency-Key`. |
| **Luồng chính** | 1. Gửi lô, biến thể, số lượng và giá nhập.<br>2. Hệ thống tạo phiếu, khóa tồn liên quan và tính lại giá vốn bình quân.<br>3. Tăng tồn kho tổng, ghi dòng phiếu và bút toán nhập kho trong cùng giao dịch. |
| **Luồng thay thế, ngoại lệ** | Biến thể không tồn tại làm giao dịch bị hủy. Gửi lại khóa đã dùng trả phiếu đã ghi nhận. |
| **Hậu điều kiện** | Phiếu nhập hoàn tất, tồn và giá vốn phản ánh lô mới. |

**Bảng 3.10. Đặc tả UC-17 Xử lý đơn hàng và cập nhật vận đơn**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-17, Xử lý đơn hàng và cập nhật vận đơn |
| **Tác nhân** | Quản trị viên nghiệp vụ |
| **Mô tả** | Xác nhận hoặc hủy đơn, xuất giao và ghi nhận kết quả giao hàng. |
| **Tiền điều kiện** | Đã đăng nhập với quyền quản trị nghiệp vụ. Đơn tồn tại và có trạng thái phù hợp thao tác. |
| **Kích hoạt** | Dùng các route `confirm`, `cancel`, `dispatch`, `deliver` hoặc `failed-delivery` dưới `/api/v1/admin/orders/{order_number}`. |
| **Luồng chính** | 1. Tra cứu chi tiết và chọn thao tác theo trạng thái.<br>2. API kiểm tra quyền, CSRF và điều kiện chuyển trạng thái.<br>3. Khi xuất giao, hệ thống ghi vận đơn. Khi ghi nhận kết quả, cập nhật đơn, vận đơn và khoản thu COD nếu áp dụng. |
| **Luồng thay thế, ngoại lệ** | Chuyển trạng thái sai bị từ chối. Với lần giao thất bại, hệ thống ghi lần giao và xử lý theo quy tắc của đơn. |
| **Hậu điều kiện** | Trạng thái đơn, lịch sử và thông tin giao vận phản ánh kết quả đã ghi nhận. |

**Bảng 3.11. Đặc tả UC-18 Duyệt đổi trả, hoàn tiền**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-18, Duyệt đổi trả, hoàn tiền |
| **Tác nhân** | Quản trị viên nghiệp vụ |
| **Mô tả** | Duyệt yêu cầu, ghi nhận hàng trả và xác định số tiền hoàn. |
| **Tiền điều kiện** | Đã đăng nhập với quyền quản trị nghiệp vụ. Có yêu cầu đổi trả từ UC-03. |
| **Kích hoạt** | Dùng các route `review`, `receive` và `inspect-and-resolve` dưới `/api/v1/admin/returns/{return_code}`. |
| **Luồng chính** | 1. Duyệt yêu cầu để chuyển sang `approved`.<br>2. Ghi nhận kho nhận hàng, chuyển sang `goods_received`.<br>3. Ghi kết quả kiểm định. Hàng đạt được nhập lại kho và hệ thống ghi khoản hoàn nếu đủ điều kiện. |
| **Luồng thay thế, ngoại lệ** | Quản trị viên có thể từ chối yêu cầu khi duyệt. Hàng không đạt kiểm định không được nhập lại theo luồng hàng đạt. API từ chối thao tác sai trạng thái. |
| **Hậu điều kiện** | Yêu cầu hoàn tất hoặc bị từ chối. Mỗi yêu cầu có tối đa một bản ghi hoàn tiền. |

**Bảng 3.12. Đặc tả UC-19 Quản lý sản phẩm**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-19, Quản lý sản phẩm |
| **Tác nhân** | Quản lý kho; Quản trị viên nghiệp vụ |
| **Mô tả** | Tạo sản phẩm cùng biến thể, cập nhật thông tin hoặc lưu trữ sản phẩm. |
| **Tiền điều kiện** | Đã đăng nhập với quyền quản lý hàng hóa. Danh mục và biến thể phải hợp lệ. |
| **Kích hoạt** | Dùng API `/api/v1/admin/products` và `/api/v1/admin/variants/{public_id}`. |
| **Luồng chính** | 1. Tra cứu sản phẩm hoặc chọn tạo mới.<br>2. Hệ thống kiểm tra danh mục, thông tin biến thể và lưu thay đổi.<br>3. Với yêu cầu lưu trữ, hệ thống vô hiệu hóa sản phẩm và ghi lý do. |
| **Luồng thay thế, ngoại lệ** | Danh mục sai, mã trùng, đối tượng không tồn tại hoặc thao tác không hợp lệ bị từ chối. |
| **Hậu điều kiện** | Danh mục bán hàng và biến thể phản ánh thay đổi đã lưu. |

**Bảng 3.13. Đặc tả UC-20 Quản lý tài khoản khách hàng**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-20, Quản lý tài khoản khách hàng |
| **Tác nhân** | Quản trị viên nghiệp vụ |
| **Mô tả** | Tra cứu tài khoản, đổi trạng thái hoặc khôi phục quyền sử dụng COD. |
| **Tiền điều kiện** | Đã đăng nhập với quyền quản trị nghiệp vụ. Tài khoản đích tồn tại. |
| **Kích hoạt** | Dùng `/api/v1/admin/customers`; gọi `/{customer_id}/reinstate-cod` khi cần khôi phục COD. |
| **Luồng chính** | 1. Tìm tài khoản qua email.<br>2. Chọn cập nhật trạng thái hoặc gửi lý do khôi phục COD.<br>3. Hệ thống kiểm tra quyền và lưu thay đổi. |
| **Luồng thay thế, ngoại lệ** | Hệ thống từ chối vô hiệu hóa chính tài khoản đang thao tác hoặc tài khoản quản trị. |
| **Hậu điều kiện** | Trạng thái tài khoản hoặc quyền sử dụng COD đã được cập nhật. |

**Bảng 3.14. Đặc tả UC-21 Quản lý mã giảm giá**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-21, Quản lý mã giảm giá |
| **Tác nhân** | Quản trị viên nghiệp vụ |
| **Mô tả** | Tạo, cập nhật hoặc lưu trữ mã giảm giá. |
| **Tiền điều kiện** | Đã đăng nhập với quyền quản lý mã giảm giá. Quy tắc giảm giá và thời gian hiệu lực hợp lệ. |
| **Kích hoạt** | Dùng `POST`, `PATCH` hoặc `DELETE` tại nhóm route `/api/v1/admin/coupons`. |
| **Luồng chính** | 1. Nhập hoặc chọn mã cần sửa.<br>2. Hệ thống kiểm tra mã, loại giảm giá và các giới hạn.<br>3. Lưu thay đổi hoặc ghi lý do lưu trữ mã. |
| **Luồng thay thế, ngoại lệ** | Mã đã tồn tại, mã không tìm thấy hoặc yêu cầu không phù hợp quy tắc cập nhật bị từ chối. |
| **Hậu điều kiện** | Mã được quản lý theo cấu hình mới. Checkout chỉ áp dụng mã còn hợp lệ. |

**Bảng 3.15. Đặc tả UC-22 Điều chỉnh tồn kho cửa hàng**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-22, Điều chỉnh tồn kho cửa hàng |
| **Tác nhân** | Quản lý cửa hàng; Quản trị viên nghiệp vụ |
| **Mô tả** | Điều chỉnh tồn thực tế của một biến thể tại một cửa hàng. |
| **Tiền điều kiện** | Có bản ghi tồn tương ứng. Quản lý cửa hàng thao tác trong chi nhánh được phân công. |
| **Kích hoạt** | Gọi `PATCH /api/v1/admin/branch-inventory` với cửa hàng, biến thể và số lượng tồn mới. |
| **Luồng chính** | 1. Hệ thống kiểm tra phạm vi cửa hàng và khóa bản ghi tồn.<br>2. Tính chênh lệch giữa tồn mới và tồn hiện tại.<br>3. Cập nhật tồn và ghi bút toán `adjustment` khi có chênh lệch. |
| **Luồng thay thế, ngoại lệ** | Sai phạm vi hoặc thiếu bản ghi tồn dẫn tới từ chối. Tồn mới bằng tồn hiện tại thì không phát sinh bút toán. |
| **Hậu điều kiện** | Tồn cửa hàng và sổ cái phản ánh cùng một lần điều chỉnh. |

### **3.2.3. Phân hệ pipeline dữ liệu**

![Sơ đồ use case phân hệ pipeline dữ liệu](../assets/report/uc-pipeline.svg)

Kỹ sư dữ liệu khởi tạo Lakehouse, bật lịch nạp, phê duyệt cột nguồn mới trong cấu hình và theo dõi tác vụ. Airflow lập lịch nạp danh mục và giao dịch, sau đó dùng Asset phát từ luồng nạp gia tăng để kích hoạt đồng bộ thay đổi ở nguồn. Kỹ sư có thể kích hoạt đồng bộ thủ công hoặc chạy lại tác vụ lỗi. Các đặc tả và sơ đồ xử lý trình bày các bước đối soát, kiểm tra lược đồ và dựng Silver, Gold.

**Bảng 3.16. Đặc tả UC-05 Khởi tạo Lakehouse**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-05, Khởi tạo Lakehouse |
| **Tác nhân** | Kỹ sư dữ liệu |
| **Mô tả** | Tạo namespace, bảng và nạp toàn bộ 19 bảng nguồn qua bốn tầng. |
| **Tiền điều kiện** | Nguồn có dữ liệu; Polaris, MinIO, Trino sẵn sàng; full daily và incremental đang tạm dừng. |
| **Kích hoạt** | Kích hoạt DAG `lakehouse_oltp_init` trên Airflow. |
| **Luồng chính** | 1. Tạo namespace và bảng Iceberg.<br>2. Trích mọi dòng tạo trước mốc chạy vào staging.<br>3. Đối soát staging với nguồn.<br>4. Thay cả bảng Bronze trong một commit.<br>5. Dựng Silver và Gold bằng dbt, chạy data test.<br>6. Bảo trì Iceberg. |
| **Luồng thay thế, ngoại lệ** | 3a. Lệch số dòng, tổng tiền hoặc số dư sổ kho: task lỗi, Bronze giữ nguyên.<br>5a. Silver lệch khóa với Bronze: Gold không chạy. |
| **Hậu điều kiện** | Bốn namespace khớp nguồn tại mốc chạy; có thể bật lại các DAG hằng ngày. |

**Bảng 3.17. Đặc tả UC-06 Vận hành nạp dữ liệu định kỳ**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-06, Vận hành nạp dữ liệu định kỳ |
| **Tác nhân** | Kỹ sư dữ liệu |
| **Mô tả** | Duy trì dữ liệu phân tích theo kỳ. Airflow nạp lại 7 bảng danh mục qua `lakehouse_oltp_full_daily` và nạp gia tăng 12 bảng giao dịch qua `lakehouse_oltp_incremental_daily`. |
| **Tiền điều kiện** | UC-05 đã chạy xong. |
| **Kích hoạt** | Kỹ sư bật hai DAG sau khi khởi tạo. Lịch Airflow chạy lúc 03:00 hằng ngày (Asia/Ho_Chi_Minh), có catchup. |
| **Luồng chính** | 1. Full daily nạp lại danh mục. Incremental trích giao dịch theo data interval của lần chạy theo lịch.<br>2. Incremental upsert Bronze theo khóa rồi merge Silver.<br>3. Incremental chờ full daily cùng kỳ.<br>4. Merge fact, dựng lại dimension và mart, chạy data test.<br>5. Bảo trì Iceberg và phát Asset `lakehouse_oltp_loaded`. |
| **Luồng thay thế, ngoại lệ** | 3a. Full daily chưa xong: task `wait_full_daily` chờ.<br>*a. Task lỗi: Airflow tự retry hoặc kỹ sư chạy lại tác vụ theo UC-24.<br>4a. Data test Gold lỗi: chỉ cảnh báo. |
| **Hậu điều kiện** | Gold phản ánh giao dịch tới hết ngày; DAG sync được kích hoạt. |

**Bảng 3.18. Đặc tả UC-07 Đồng bộ thay đổi nguồn**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-07, Đồng bộ thay đổi nguồn |
| **Tác nhân** | Kỹ sư dữ liệu |
| **Mô tả** | Áp thay đổi cột an toàn và đánh dấu dòng bị xoá ở nguồn. |
| **Tiền điều kiện** | Bảng Bronze đã tồn tại. |
| **Kích hoạt** | DAG `lakehouse_oltp_sync` chạy khi nhận Asset `lakehouse_oltp_loaded` hoặc do kỹ sư kích hoạt. |
| **Luồng chính** | 1. Kiểm tra lược đồ 19 bảng: thêm cột đã duyệt, nới kiểu.<br>2. Phát hiện dòng bị xóa ở 12 bảng giao dịch: đánh dấu `_is_deleted`, khôi phục khóa có lại.<br>3. Cập nhật Bronze, Silver, Gold và bảo trì. |
| **Luồng thay thế, ngoại lệ** | 1a. Cột mới chưa duyệt: báo lỗi chờ kỹ sư duyệt (UC-23 Duyệt cột nguồn mới).<br>1b. Cột bị bỏ hoặc đổi kiểu không tương thích: dừng kèm hướng xử lý. |
| **Hậu điều kiện** | Bronze khớp lược đồ đã duyệt và tập khóa nguồn. |

**Bảng 3.19. Đặc tả UC-08 Xóa cứng dòng đã đánh dấu xóa**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-08, Xóa cứng dòng đã đánh dấu xóa |
| **Tác nhân** | Kỹ sư dữ liệu |
| **Mô tả** | Xóa khỏi snapshot hiện hành các dòng đã được đánh dấu xóa mềm. |
| **Tiền điều kiện** | Lần sync gần nhất đã thành công, incremental và sync đang rảnh. Nếu có dòng `_is_deleted = true`, purge sẽ xóa các dòng đó. |
| **Kích hoạt** | Kỹ sư kích hoạt DAG `lakehouse_oltp_purge`. |
| **Luồng chính** | Xóa theo thứ tự Gold → Silver → Bronze. Việc hết hạn snapshot và dọn tệp do các DAG có nhóm bảo trì xử lý. |
| **Luồng thay thế, ngoại lệ** | Task lỗi: chạy lại cho cùng kết quả vì phép xoá theo cờ. |
| **Hậu điều kiện** | Snapshot hiện hành của các bảng được purge không còn dòng đã xóa mềm. Các snapshot cũ tuân theo chính sách lưu giữ Iceberg. |

**Bảng 3.20. Đặc tả UC-23 Duyệt cột nguồn mới**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-23, Duyệt cột nguồn mới |
| **Tác nhân** | Kỹ sư dữ liệu |
| **Mô tả** | Quyết định đưa cột mới vào Lakehouse hay loại cột khỏi hợp đồng nạp. |
| **Tiền điều kiện** | Phát hiện cột mới chưa có trong cấu hình nguồn và đã xác định nhu cầu khai thác. |
| **Kích hoạt** | Xem lỗi schema và cập nhật hợp đồng trong `airflow/lakehouse/oltp/sources.py`. |
| **Luồng chính** | 1. Xem loại dữ liệu và mục đích sử dụng của cột.<br>2. Khi chấp thuận, thêm cột vào `columns` và model Silver liên quan. Khi loại, ghi vào `excluded`.<br>3. Áp cấu hình rồi chạy lại tác vụ schema bị lỗi. |
| **Luồng thay thế, ngoại lệ** | Cột chưa phân loại vẫn khiến kiểm tra dừng. Thay đổi kiểu phá vỡ cần xử lý theo quy trình lược đồ. |
| **Hậu điều kiện** | Lần đồng bộ kế tiếp dùng danh sách cột đã duyệt. |

**Bảng 3.21. Đặc tả UC-24 Theo dõi và chạy lại tác vụ**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-24, Theo dõi và chạy lại tác vụ |
| **Tác nhân** | Kỹ sư dữ liệu |
| **Mô tả** | Kiểm tra trạng thái pipeline và khôi phục công việc sau lỗi. |
| **Tiền điều kiện** | Có quyền vận hành Airflow và có lần chạy DAG để theo dõi. |
| **Kích hoạt** | Mở lần chạy DAG trong Airflow; dùng thao tác **Clear** khi cần chạy lại. |
| **Luồng chính** | 1. Xem trạng thái, log và các tác vụ phụ thuộc.<br>2. Xác định nguyên nhân và xử lý lỗi đầu vào hoặc cấu hình.<br>3. Clear tác vụ lỗi và các tác vụ downstream cần chạy lại, rồi theo dõi kết quả. |
| **Luồng thay thế, ngoại lệ** | Airflow có thể tự retry. Nếu đối soát trích xuất thất bại, chạy lại staging của bảng trước bước đối soát. |
| **Hậu điều kiện** | Airflow ghi lại trạng thái và log của lần thực hiện. Các tác vụ thành công tiếp tục theo phụ thuộc của DAG. |

### **3.2.4. Phân hệ quản trị quyền Lakehouse**

![Sơ đồ use case phân hệ quản trị quyền](../assets/report/uc-access.svg)

Quản trị nền tảng phải đăng nhập bằng tài khoản admin bootstrap để thực hiện các use case trong sơ đồ. Với thao tác có yêu cầu kiểm toán, hệ thống ghi nhật ký khi bắt đầu và khi có kết quả. Quản trị nền tảng có thể tra cứu nhật ký trên Console.

**Bảng 3.22. Đặc tả UC-09 Gán, gỡ quyền**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-09, Gán, gỡ quyền |
| **Tác nhân** | Quản trị nền tảng; Apache Polaris (hệ thống) |
| **Mô tả** | Gán hoặc gỡ liên kết principal → principal role → catalog role → quyền trên catalog, namespace hoặc bảng. |
| **Tiền điều kiện** | Đã đăng nhập quản trị; các đối tượng cần liên kết đã tồn tại. |
| **Kích hoạt** | Tab Gán/Gỡ quyền trên Console, gọi `POST /api/v1/access/polaris/bindings`. |
| **Luồng chính** | 1. Chọn loại liên kết, đối tượng và quyền.<br>2. API kiểm tra phiên, CSRF và danh tính được bảo vệ.<br>3. Ghi audit `started`.<br>4. Gọi REST quản trị của Polaris.<br>5. Ghi audit kết quả, Console tải lại danh sách. |
| **Luồng thay thế, ngoại lệ** | 2a. Phiên hết hạn hoặc không phải admin bootstrap: 401/403, xoá phiên.<br>2b. Đối tượng hệ thống được bảo vệ: từ chối.<br>4a. Polaris từ chối: audit ghi `rejected`, hiện lỗi.<br>3a. Không ghi được audit: dừng, không gọi Polaris. |
| **Hậu điều kiện** | Quyền mới có hiệu lực ở lần tải bảng kế tiếp của workload. |

**Bảng 3.23. Đặc tả UC-10 Cấp credential cho workload**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-10, Cấp credential cho workload |
| **Tác nhân** | Quản trị nền tảng; credential-exporter (hệ thống) |
| **Mô tả** | Gắn một principal cho workload (Airflow, Trino ETL, Trino phân tích) bằng cách ghi file credential vào volume của workload. |
| **Tiền điều kiện** | Đã đăng nhập quản trị; principal có credential đã lưu. |
| **Kích hoạt** | Tab Cấp cho workload, gọi `POST /api/v1/access/polaris/workload-credentials`. |
| **Luồng chính** | 1. Chọn workload và principal.<br>2. API lấy credential đã lưu, tính dấu vân tay, ghi audit `started`.<br>3. Gửi yêu cầu có JWT ký tới credential-exporter.<br>4. Exporter ghi file và xác minh.<br>5. Ghi audit `verified` hoặc `noop`. |
| **Luồng thay thế, ngoại lệ** | 2a. Không có credential đã lưu: dừng, không tự reset hay xoay vòng.<br>4a. Không xác minh được kết quả: audit `unknown`, yêu cầu tải lại trạng thái. |
| **Hậu điều kiện** | Workload dùng principal mới ở lần khởi động hoặc làm mới credential kế tiếp; xoá principal bị chặn khi còn gắn workload. |

**Bảng 3.24. Đặc tả UC-25 Tra cứu principal, role và quyền**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-25, Tra cứu principal, role và quyền |
| **Tác nhân** | Quản trị nền tảng; Apache Polaris (hệ thống) |
| **Mô tả** | Xem danh tính, vai trò và liên kết quyền hiện có của Lakehouse. |
| **Tiền điều kiện** | Có phiên quản trị bằng tài khoản bootstrap. Polaris truy cập được. |
| **Kích hoạt** | Mở phần quản trị quyền trên Console, gọi `GET /api/v1/access/polaris`. |
| **Luồng chính** | 1. API kiểm tra phiên quản trị.<br>2. Đọc trạng thái principal, role và quyền từ Polaris.<br>3. Trả thông tin để Console hiển thị. |
| **Luồng thay thế, ngoại lệ** | API từ chối phiên sai quyền hoặc trả lỗi nếu không đọc được trạng thái Polaris. |
| **Hậu điều kiện** | Quản trị viên thấy cấu hình quyền tại thời điểm truy vấn. |

**Bảng 3.25. Đặc tả UC-26 Quản lý principal và role**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-26, Quản lý principal và role |
| **Tác nhân** | Quản trị nền tảng; Apache Polaris (hệ thống) |
| **Mô tả** | Tạo, cập nhật thuộc tính hoặc xóa principal và role hợp lệ. |
| **Tiền điều kiện** | Có phiên quản trị bằng tài khoản bootstrap. Với sửa hoặc xóa, đối tượng cần thao tác đã tồn tại. |
| **Kích hoạt** | Gọi `POST` hoặc `PATCH /api/v1/access/polaris/resources` từ Console. |
| **Luồng chính** | 1. Chọn loại tài nguyên và thao tác.<br>2. API kiểm tra phiên, CSRF và đối tượng, ghi audit bắt đầu.<br>3. Thực hiện trên Polaris, ghi trạng thái kết quả và tải lại danh sách. |
| **Luồng thay thế, ngoại lệ** | API từ chối tên trùng hoặc thao tác trên danh tính được bảo vệ. Khi xóa phải nhập đúng tên để xác nhận. Hệ thống chặn xóa principal còn gắn workload. |
| **Hậu điều kiện** | Danh sách principal và role phản ánh kết quả thao tác, kèm nhật ký quản trị. |

**Bảng 3.26. Đặc tả UC-27 Xem nhật ký quản trị**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-27, Xem nhật ký quản trị |
| **Tác nhân** | Quản trị nền tảng |
| **Mô tả** | Xem các thao tác quản trị và trạng thái gần nhất. |
| **Tiền điều kiện** | Có phiên quản trị bằng tài khoản bootstrap. |
| **Kích hoạt** | Mở phần nhật ký trên Console, gọi `GET /api/v1/access/audit`. |
| **Luồng chính** | 1. API kiểm tra quyền quản trị.<br>2. Đọc tối đa 50 dòng nhật ký gần nhất, mới nhất trước.<br>3. Console hiển thị thao tác và trạng thái. |
| **Luồng thay thế, ngoại lệ** | Phiên sai quyền bị từ chối. Nếu chưa có tệp nhật ký, API trả danh sách rỗng. |
| **Hậu điều kiện** | Quản trị viên có thể đối chiếu thao tác đã thực hiện với trạng thái ghi nhận. |

### **3.2.5. Phân hệ BI**

![Sơ đồ use case phân hệ BI](../assets/report/uc-bi.svg)

Superset dùng vai trò để xác định người xem được mở những báo cáo nào. Với báo cáo cửa hàng, RLS giới hạn các dòng dữ liệu theo chi nhánh được phân công. Dashboard Vận hành nền tảng dữ liệu sử dụng cùng luồng xem báo cáo, với quyền truy cập do Superset cấu hình.

**Bảng 3.27. Đặc tả UC-11 Xem báo cáo phân tích**

| Mục | Nội dung |
|---|---|
| **Mã, tên** | UC-11, Xem báo cáo phân tích |
| **Tác nhân** | Người xem BI; Trino (hệ thống) |
| **Mô tả** | Người xem mở các dashboard được cấp cho vai trò của mình. |
| **Tiền điều kiện** | Tài khoản Superset có vai trò được cấp cho dashboard. Các dataset mà dashboard sử dụng đã sẵn sàng. |
| **Kích hoạt** | Mở dashboard trên Superset. |
| **Luồng chính** | 1. Superset kiểm tra vai trò và gắn điều kiện RLS nếu có.<br>2. Gửi SQL tới Trino bằng `analytics_reader`.<br>3. Trino đọc dữ liệu qua Polaris và MinIO.<br>4. Superset hiển thị biểu đồ. |
| **Luồng thay thế, ngoại lệ** | 1a. Với quản lý cửa hàng, RLS giới hạn các dataset cửa hàng theo chi nhánh được phân công.<br>1b. Tài khoản thiếu quyền truy cập: dashboard không hiển thị.<br>4a. Sau khi báo cáo hiển thị, người xem có thể áp dụng các bộ lọc được cấu hình cho dashboard. Superset cập nhật biểu đồ thuộc phạm vi bộ lọc. |
| **Hậu điều kiện** | Không ghi dữ liệu. |

### **3.2.6. Sơ đồ tuần tự các luồng chính**

Luồng đầu cuối, từ thao tác nghiệp vụ tới dashboard:

![Sơ đồ tuần tự đầu cuối](../assets/report/seq-end-to-end.svg)

Task Airflow ghi Bronze không giữ khóa lưu trữ; Polaris cấp credential tạm cho đúng bảng:

![Sơ đồ tuần tự ghi Bronze](../assets/report/seq-credential.svg)

Luồng phục vụ dashboard:

![Sơ đồ tuần tự phục vụ dashboard](../assets/report/seq-dashboard.svg)

## **3.3. Thiết kế kiến trúc tổng thể**

### **3.3.1. Kiến trúc tổng thể toàn hệ thống**

Sơ đồ tổng thể thể hiện hai tầng chạy trên cùng một máy chủ bằng Docker Compose. FastAPI và PostgreSQL phục vụ giao dịch. Pipeline dùng role chỉ có quyền `SELECT` để đọc dữ liệu nguồn và chuyển sang tầng phân tích gồm Airflow, Polaris, MinIO, Trino và Superset.

![Sơ đồ kiến trúc tổng thể](../assets/report/architecture-overview.svg)

### **3.3.2. Thiết kế API nguồn dữ liệu**

API tạo dữ liệu nguồn cho Lakehouse bằng cách thực thi các quy tắc nghiệp vụ như khóa tồn kho, chuyển trạng thái đơn theo máy trạng thái và ghi sổ cái kho. Dữ liệu nguồn phục vụ các trường hợp cập nhật, hủy đơn, đổi trả và xóa. Sơ đồ ứng dụng nguồn thể hiện cách bố trí FastAPI (cổng 8000) và Streamlit Console (cổng 8501) trong container `platform-app`.

![Sơ đồ kiến trúc ứng dụng nguồn](../assets/report/architecture-web.svg)

**Bảng 3.28. Nhóm API nghiệp vụ** (tiền tố `/api/v1`)

| Nhóm | Tiền tố | Tác nhân, quyền | Endpoint chính | Bảng nguồn được ghi | Gold liên quan |
|---|---|---|---|---|---|
| auth | `/auth` | Công khai; khách đã đăng nhập | register, login, logout, me | `customers`, `customer_credentials` | `dim_customer` |
| catalog, location | `/categories`, `/products`, `/locations` | Công khai | Danh mục, facet, sản phẩm, thành phố, cửa hàng | Chỉ đọc | — |
| cart, wishlist | `/cart`, `/wishlist` | Khách | Xem, đặt, xoá dòng | `carts`, `cart_items`, `wishlist_items` | Không nạp |
| checkout | `/checkout` | Khách | quote, checkout | `orders`, `order_items`, `order_status_history`, `payments`, `coupon_redemptions`, `inventory_transactions` | `fact_order`, `fact_order_item`, mart kinh doanh |
| orders | `/orders` | Khách | Xem, huỷ, xác nhận đã nhận | `order_status_history`, `refunds`, `shipments`, `inventory_transactions` | `fact_order`, `mart_cancellations_daily` |
| returns | `/orders/{n}/returns`, `/returns`, `/admin/returns` | Khách; admin | Tạo, huỷ; duyệt, nhận, kiểm định và xử lý | `return_requests`, `return_items`, `refunds`, `inventory_transactions` | `fact_return`, `mart_returns_daily` |
| reviews | `/products/{slug}/reviews`, `/orders/{n}/items/{id}/review`, `/admin/reviews` | Công khai; khách; marketing | Xem; đánh giá dòng đơn; duyệt | `product_reviews` | `fact_review`, `mart_reviews_daily` |
| coupons | `/coupons`, `/admin/coupons` | Khách; marketing | Mã khả dụng; tạo, sửa, xoá | `coupons` | `mart_coupon_daily` |
| pos | `/pos` | Nhân viên | Tra sản phẩm, tạo giao dịch | `orders`, `order_items`, `payments`, `order_status_history`, `inventory_transactions` | `mart_pos_hourly` |
| store | `/admin/store` | Nhân viên, giới hạn theo cửa hàng | Xem, xác nhận, huỷ đơn của cửa hàng | `order_status_history` | `fact_order` |
| inbound | `/admin/inbound` | Quản lý kho | Tạo, xem phiếu nhập | `inbound_receipts`, `inbound_receipt_items`, `inventory`, `inventory_transactions` | `mart_inventory_health_daily` |
| logistics | `/admin/delivery-staff` | Admin | Quản lý nhân viên giao | `delivery_staff` | `dim_staff` |
| admin | `/admin` | Admin | Sản phẩm, biến thể; đơn (xác nhận, giao, giao thất bại); khách; tồn cửa hàng; bổ sung kho | `products`, `product_variants`, `orders`, `shipments`, `inventory`, `store_inventory`, `inventory_transactions` | `fact_shipment`, `fact_inventory_daily`, mart giao vận và tồn kho |
| internal | `/internal/v1/orders/{n}/confirm` | Dịch vụ nội bộ, header secret | Xác nhận đơn | `order_status_history` | `fact_order` |

**Bảng 3.29. Thiết kế dùng chung của API**

| Vấn đề | Thiết kế |
|---|---|
| **Xác thực** | Mật khẩu băm Argon2id; JWT trong cookie HttpOnly; route ghi dùng phiên cookie đã xác thực kiểm tra `X-CSRF-Token` khớp cookie. Đăng nhập và đăng ký thiết lập phiên, còn route xác nhận nội bộ dùng `X-Internal-Secret`. |
| **Phân quyền** | Dependency của FastAPI theo nhóm vai trò: khách, nhân viên (7 vai trò), admin, marketing, kho; nhân viên cửa hàng bị giới hạn theo `store_id`. |
| **Chống ghi trùng** | Checkout nhận header `Idempotency-Key`; thanh toán, chuyển trạng thái và POS dùng khóa idempotency riêng có ràng buộc UNIQUE. |
| **Nhất quán giao dịch** | Mỗi nghiệp vụ là một giao dịch READ COMMITTED; khóa dòng tồn theo thứ tự cố định; thử lại có giới hạn khi deadlock hoặc hết thời gian chờ khóa. |
| **Dữ liệu cho Lakehouse** | Trigger đặt `updated_at`; sổ cái `inventory_transactions` chỉ ghi thêm; giá bán và giá vốn được chụp vào dòng đơn. |
| **Nhật ký truy cập** | Middleware ghi JSON theo hợp đồng `ecommerce.access` v1.0.0 ra stdout, che dữ liệu nhạy cảm, bỏ qua health check. |
| **Lỗi** | Phản hồi lỗi chung dạng mã lỗi, thông điệp và `request_id`. |

**Bảng 3.30. API quản trị quyền Lakehouse** (tiền tố `/api/v1/access`, chỉ admin bootstrap)

| Endpoint | Chức năng | Audit |
|---|---|---|
| `POST /login`, `GET /me`, `POST /logout` | Phiên quản trị | — |
| `GET /audit` | Xem nhật ký audit | — |
| `GET /polaris` | Đọc principal, role, catalog role và quyền | — |
| `POST /polaris/resources`, `PATCH /polaris/resources` | Tạo; sửa properties hoặc xoá đối tượng | Trước và sau |
| `POST /polaris/bindings` | Gán, gỡ liên kết và quyền | Trước và sau |
| `POST /polaris/credentials/{name}` | Đọc credential đã lưu của principal | Trước và sau |
| `GET`, `POST /polaris/workload-credentials` | Xem; gắn principal cho workload qua credential-exporter | Trước và sau |

### **3.3.3. Kiến trúc nền tảng Data Lakehouse và phục vụ phân tích**

Lakehouse lưu dữ liệu trong một bucket MinIO (`MINIO_LAKEHOUSE_BUCKET`, mặc định `lakehouse`) và tổ chức các bảng trong catalog Polaris `lakehouse` theo bốn namespace dưới đây.
* `staging`: bản trích xuất của lần chạy gần nhất cho mỗi bảng nguồn.
* `bronze`: dòng nguồn hiện tại theo khóa chính, kiểu dữ liệu nguồn, kèm cờ xoá mềm.
* `silver`: cùng dòng với Bronze, kiểu chuẩn hóa.
* `gold`: 7 dimension, 6 fact, 14 mart và 2 seed.

Superset gửi truy vấn đến Trino để đọc trực tiếp các bảng Gold hiện hành qua catalog Polaris. Dịch vụ `minio-init` tạo tài khoản lưu trữ duy nhất trên MinIO cho Polaris. Các workload nhận thông tin xác thực tạm thời theo từng bảng.

![Sơ đồ kiến trúc nền tảng Lakehouse](../assets/report/lakehouse.svg)

### **3.3.4. Mô hình tương tác giữa các luồng dữ liệu**

Các luồng tách việc nạp lần đầu, nạp hằng ngày và đồng bộ thay đổi ngoài cửa sổ nạp. Danh mục và giao dịch có thể được nạp song song, nhưng Gold của lần nạp giao dịch phải đợi danh mục cùng kỳ. Asset phát sau incremental thông báo để sync xử lý những thay đổi mà lần nạp theo timestamp không thấy.

| Luồng dữ liệu | Cơ chế thực thi | Tần suất | Đầu vào | Đầu ra |
|---|---|---|---|---|
| **1. Nạp toàn bộ (init)** | Tạo namespace và bảng → staging → đối soát → Bronze (thay cả bảng) → Silver → Gold → bảo trì | Chạy tay | Mọi dòng của 19 bảng tạo trước mốc chạy | Lakehouse dựng lại hoàn chỉnh |
| **2. Nạp danh mục (full daily)** | Staging → ghi đè Bronze → dựng Silver và phần Gold của danh mục → bảo trì | 03:00 hằng ngày (Asia/Ho_Chi_Minh), catchup | Toàn bộ bảng danh mục ở mốc chạy | Danh mục sẵn sàng cho Gold của incremental |
| **3. Nạp giao dịch gia tăng** | Staging theo data interval → Bronze upsert → Silver merge → chờ danh mục cùng ngày → cập nhật Gold → bảo trì | 03:00 hằng ngày (Asia/Ho_Chi_Minh), catchup | Dòng giao dịch có `updated_at` hoặc `created_at` trong khoảng | Gold cập nhật, sau đó phát Asset `lakehouse_oltp_loaded` |
| **4. Đồng bộ nguồn (sync)** | Kiểm tra lược đồ → phát hiện xoá/khôi phục → Bronze → Silver → Gold → bảo trì | Theo Asset từ incremental hoặc chạy tay | Danh sách cột và toàn bộ khóa chính nguồn | Cột đã duyệt được thêm; dòng bị xoá được đánh dấu |
| **5. Xoá cứng (purge)** | Xoá dòng `_is_deleted` ở Gold → Silver → Bronze | Chạy tay | Dòng đã xoá mềm | Lakehouse không còn dòng đã xoá |
| **6. Access log hiện tại** | Middleware ghi JSON, `datagen logs` ghi tệp Parquet riêng | Mỗi request hợp lệ hoặc chạy tay generator | Request API hoặc đơn online mô phỏng | Stdout v1.0.0 hoặc tệp Parquet v1.1.0 |

## **3.4. Thiết kế cơ sở dữ liệu giao dịch (OLTP)**

### **3.4.1. Phân tích các cụm thực thể nghiệp vụ**

Cơ sở dữ liệu PostgreSQL chuẩn hóa mức 3NF, gồm các cụm thực thể:
1. **Định danh và địa điểm**: `customers`, `customer_credentials`, `cities`, `stores`, `delivery_staff`.
2. **Sản phẩm**: `categories`, `products`, `product_variants`, `product_reviews`.
3. **Khám phá và mua**: `carts`, `cart_items`, `wishlist_items`.
4. **Khuyến mại**: `coupons`, `coupon_redemptions`.
5. **Đơn hàng và thanh toán**: `orders`, `order_items`, `order_status_history`, `payments`.
6. **Tồn kho và nhập hàng**: `inventory`, `store_inventory`, `inbound_receipts`, `inbound_receipt_items`, `inventory_transactions`.
7. **Giao vận và hậu mãi**: `shipments`, `shipment_attempts`, `return_requests`, `return_items`, `refunds`.

### **3.4.2. Thiết kế sơ đồ quan hệ thực thể (ERD)**

Mỗi ERD nguồn trình bày các bảng, khóa và trường cần thiết để đọc quan hệ trong một nhóm nghiệp vụ. Sơ đồ dùng ký hiệu crow's foot (Information Engineering), được giải thích trong bảng dưới đây. Cột **Khóa** ghi `PK` (khóa chính), `FK` (khóa ngoại) và `UQ` (duy nhất), còn cột **Cột** ghi tên trường. Số lượng bản ghi có thể tham gia mỗi quan hệ được xác định theo các ràng buộc khóa ngoại, NOT NULL và UNIQUE của PostgreSQL.

| Ký hiệu ở đầu đường nối | Ý nghĩa | Ví dụ |
|---|---|---|
| `\|\|` | Đúng một | Mỗi dòng đơn thuộc đúng một đơn |
| `\|o` | Không hoặc một | Đơn có thể không gắn khách (POS) |
| `\|{` | Một hoặc nhiều | Nếu mô hình có ràng buộc tối thiểu một dòng con |
| `o{` | Không hoặc nhiều | Một đơn có nhiều vận đơn |

Mỗi bản ghi thanh toán thuộc đúng một đơn. Ràng buộc UNIQUE trên `payments.order_id` giới hạn mỗi đơn ở tối đa một bản ghi thanh toán. Khóa ngoại của dòng chi tiết xác định bản ghi cha, còn ứng dụng kiểm tra yêu cầu có ít nhất một dòng khi tạo đơn, yêu cầu đổi trả hoặc phiếu nhập. Bảng tồn kho cửa hàng dùng khóa chính ghép `(store_id, variant_id)` và khóa duy nhất `store_inventory_id`.

![ERD nguồn: bán hàng và thanh toán](../assets/report/erd-conceptual-sales.svg)

![ERD nguồn: giao vận và hậu mãi](../assets/report/erd-conceptual-after-sales.svg)

![ERD nguồn: tồn kho và nhập hàng](../assets/report/erd-conceptual-stock.svg)

### **3.4.3. Thiết kế lớp miền nghiệp vụ (Class diagram)**

Hai sơ đồ lớp trình bày cấu trúc và quan hệ giữa các lớp ORM chính của ứng dụng nguồn. Các thuộc tính được chọn từ `api/models`, với `int?` biểu thị khóa có thể rỗng. Hình thoi đặc biểu thị quan hệ hợp thành giữa đối tượng cha và dòng chi tiết. `CartItem` nối giỏ hàng với biến thể sản phẩm. `Refund` có thể gắn với yêu cầu đổi trả hoặc phát sinh khi hủy đơn. Tầng service trong `api/modules/*/service.py` thực thi các thao tác giao dịch.

![Sơ đồ lớp bán hàng và thanh toán](../assets/report/class-domain.svg)

![Sơ đồ lớp giao vận, hậu mãi và tồn kho](../assets/report/class-domain-operations.svg)

| Lớp hoặc service | Trách nhiệm chính |
|---|---|
| `Cart`, `CartItem` | Lưu giỏ và từng biến thể đã chọn. Một biến thể có thể xuất hiện trong nhiều giỏ. |
| `checkout.service`, `pos.service` | Checkout tạo đơn online từ giỏ. POS kiểm tra tồn cửa hàng và tạo đơn đã hoàn tất. |
| `Order`, `OrderStatusHistory` | Lưu trạng thái hiện tại và lịch sử chuyển trạng thái của đơn. |
| `Payment`, `Refund` | Mỗi đơn có tối đa một thanh toán. Các khoản hoàn khi hủy hoặc đổi trả được lưu riêng. |
| `ReturnRequest`, `ReturnItem` | Lưu yêu cầu, trạng thái xử lý và từng dòng hàng được trả. |
| `InventoryTransaction` | Sổ cái chỉ ghi thêm; mọi thay đổi tồn đều có một dòng |

### **3.4.4. Thiết kế lược đồ cơ sở dữ liệu vật lý PostgreSQL (28 bảng)**

Lược đồ vật lý `database/schema.sql` được sinh từ ORM, gồm **28 bảng** với khóa ngoại, ràng buộc CHECK, UNIQUE và chỉ mục. Trong bảng dưới đây, cột “Nạp vào Lakehouse” cho biết bảng nào thuộc 19 bảng trong `SOURCE_TABLES` và chế độ nạp hằng ngày tương ứng. Với bảng giao dịch nạp gia tăng, `updated_at` và `created_at` là các trường mốc dùng để chọn dòng cần nạp.

| STT | Tên bảng | Khóa chính | Nạp vào Lakehouse | Mục đích lưu trữ |
|---|---|---|---|---|
| 1 | `customers` | `customer_id` | `updated_at` | Người dùng, khách hàng và vai trò |
| 2 | `customer_credentials` | `customer_id` | Không nạp | Mật khẩu băm Argon2id, chỉ dùng cho xác thực |
| 3 | `categories` | `category_id` | Full daily | Cây danh mục |
| 4 | `products` | `product_id` | Full daily | Sản phẩm |
| 5 | `product_variants` | `variant_id` | Full daily | Biến thể SKU: màu, size, giá niêm yết, giá vốn |
| 6 | `carts` | `cart_id` | Không nạp | Giỏ hàng |
| 7 | `cart_items` | `cart_item_id` | Không nạp | Dòng giỏ hàng |
| 8 | `wishlist_items` | `wishlist_item_id` | Không nạp | Sản phẩm yêu thích |
| 9 | `orders` | `order_id` | `updated_at` | Đơn hàng online và POS |
| 10 | `order_items` | `order_item_id` | `created_at` | Dòng đơn; chụp giá bán và giá vốn lúc mua |
| 11 | `order_status_history` | `order_status_history_id` | `created_at` | Lịch sử trạng thái đơn |
| 12 | `inventory` | `variant_id` | Chỉ để đối soát | Tồn tổng theo biến thể |
| 13 | `inventory_transactions` | `transaction_id` | `created_at` | Sổ cái biến động kho |
| 14 | `inbound_receipts` | `receipt_id` | Không nạp | Phiếu nhập hàng |
| 15 | `inbound_receipt_items` | `item_id` | `created_at` | Dòng phiếu nhập |
| 16 | `coupons` | `coupon_id` | Full daily | Mã giảm giá |
| 17 | `coupon_redemptions` | `coupon_redemption_id` | Không nạp | Lượt dùng mã giảm giá |
| 18 | `product_reviews` | `review_id` | `updated_at` | Đánh giá sản phẩm |
| 19 | `cities` | `city_id` | Full daily | Tỉnh/thành phố |
| 20 | `stores` | `store_id` | Full daily | Cửa hàng |
| 21 | `store_inventory` | `(store_id, variant_id)` | Chỉ để đối soát | Tồn theo cửa hàng và biến thể |
| 22 | `delivery_staff` | `staff_id` | Full daily | Nhân viên giao hàng |
| 23 | `shipments` | `shipment_id` | `updated_at` | Vận đơn và tiền COD |
| 24 | `shipment_attempts` | `attempt_id` | Không nạp | Các lần giao |
| 25 | `payments` | `payment_id` | `updated_at` | Thanh toán (VietQR, COD, thẻ, tiền mặt) |
| 26 | `return_requests` | `return_id` | `updated_at` | Yêu cầu đổi trả |
| 27 | `return_items` | `return_item_id` | `updated_at` | Dòng hàng đổi trả |
| 28 | `refunds` | `refund_id` | `updated_at` | Hoàn tiền |

Các bảng không nạp không được bảng Gold nào dùng; `customer_credentials` không được cấp quyền đọc cho pipeline.

### **3.4.5. Ràng buộc toàn vẹn và bảo đảm tính nhất quán giao dịch**

* **Toàn vẹn tham chiếu**: khóa ngoại ngăn xoá bản ghi cha khi đã có giao dịch con.
* **Bảo toàn giá lịch sử**: `order_items` lưu đơn giá bán, giảm giá và giá vốn tại thời điểm đặt; đổi giá trong `product_variants` sau đó không ảnh hưởng đơn cũ.
* **Idempotency key**: các thao tác nhạy cảm (tạo đơn, thanh toán, hoàn tiền) nhận `idempotency_key`, nên bấm đúp hay mạng gửi lại không tạo thao tác thứ hai.
* **Thời gian cập nhật**: trigger đặt `updated_at` khi dòng đổi, làm cơ sở cho nạp gia tăng.

## **3.5. Thiết kế nền tảng Data Lakehouse (OLAP)**

### **3.5.1. Xác định và phân loại nguồn dữ liệu**

1. **Nguồn giao dịch có cấu trúc (PostgreSQL)**: 19 bảng được khai báo tường minh trong `airflow/lakehouse/oltp/sources.py`. Bảng thay đổi trạng thái lọc theo `updated_at`; bảng chỉ ghi thêm lọc theo `created_at`. Mỗi bảng có danh sách cột được nạp (`columns`) và danh sách cột cố ý bỏ (`excluded`, gồm dữ liệu cá nhân như `receiver_phone`, `shipping_address_text`).
2. **Nguồn nhật ký truy cập bán cấu trúc**: sự kiện HTTP theo hợp đồng `ecommerce.access` (API phát v1.0.0; bộ sinh dữ liệu phát v1.1.0 có thêm `session.id`, `ecommerce.order_number`).

### **3.5.2. Thiết kế quy trình trích xuất Batch và đồng bộ nguồn**

* **Trích xuất theo lô**:
  * Lần nạp toàn bộ dùng chung điều kiện `created_at < run_after`. Mỗi bảng có giao dịch đọc riêng. Lần nạp gia tăng đọc các dòng có cursor trong `[data_interval_start, data_interval_end)`.
  * Mỗi bảng đọc trong một giao dịch repeatable-read bằng con trỏ phía server (10.000 dòng mỗi lần fetch), ghi vào staging mỗi lô 200.000 dòng.
  * Staging được xoá trắng trước khi ghi và trích xuất lại khi retry.

![Sơ đồ hoạt động trích xuất theo lô](../assets/report/activity-batch-extract.svg)

* **Đồng bộ nguồn** (DAG `lakehouse_oltp_sync`, theo Asset từ incremental hoặc chạy tay):
  1. **Thay đổi cột** (nhóm `schema`, chạy trước). So nguồn với danh sách cho phép và Bronze:
     * cột mới chưa duyệt: sync báo lỗi chờ người duyệt; incremental vẫn chạy;
     * cột đã duyệt: thêm vào staging và Bronze, đồng thời bật cờ `lakehouse.reload-pending`. Sync nạp lại bảng giao dịch, còn bảng danh mục nhận cột trong lần full daily kế tiếp;
     * kiểu được nới (int → long…): tự nới;
     * cột trong hợp đồng bị bỏ hoặc đổi sang kiểu không tương thích: bước kiểm tra lược đồ hoặc trích xuất dừng kèm thông báo.
  2. **Dòng bị xoá** (nhóm `detect`, chạy sau). So toàn bộ khóa chính nguồn với khóa còn sống ở Bronze:
     * khóa mất ở nguồn: xoá mềm (`_is_deleted`, `_deleted_at`) qua Bronze, Silver và Gold; mart không tính;
     * khóa có lại ở nguồn: dòng sống lại.
![Sơ đồ hoạt động đồng bộ thay đổi nguồn](../assets/report/flow-sync.svg)

* **Xoá cứng chủ động**: DAG chạy tay `lakehouse_oltp_purge` xoá hẳn các dòng đã xoá mềm, theo thứ tự Gold → Silver → Bronze.

### **3.5.3. Thiết kế các tầng dữ liệu Medallion**

![Sơ đồ hoạt động qua các tầng Medallion](../assets/report/medallion.svg)

* **Staging**: bản trích xuất của lần chạy, kèm `_ingested_at`.
* **Bronze**: lần nạp toàn bộ thay cả bảng trong một commit, giữ các dòng đã xoá mềm và đánh dấu xoá các dòng nguồn không còn; lần nạp gia tăng upsert theo khóa chính và không để dòng có cursor cũ hơn ghi đè bản mới.
* **Silver** dựng lại bảng danh mục từ Bronze và merge các dòng giao dịch mới hơn mốc `_ingested_at` của bảng. Test `matches_bronze` chặn khi hai tầng lệch khóa.
* **Gold** merge các fact theo khóa có đầu vào thay đổi, đồng thời dựng lại các dimension và mart thuộc phạm vi lần chạy.

### **3.5.4. Thiết kế mô hình dữ liệu Dimensional Model (Star Schema) và Data Marts**

* **7 bảng Dimension**:
  * `dim_date`: lịch, ngày lễ và ngày sale (seed `calendar_events`).
  * `dim_city`: thành phố, vùng giao và SLA giao hàng (seed `delivery_sla`).
  * `dim_store`: cửa hàng.
  * `dim_product`: sản phẩm và danh mục.
  * `dim_variant`: biến thể SKU.
  * `dim_customer`: khách hàng.
  * `dim_staff`: nhân viên giao hàng và nhân viên bán.

ERD Gold dùng `PK` và `FK` để biểu diễn khóa logic và các cột dùng để nối dữ liệu. Mô hình dbt xác định mỗi dòng đại diện cho đối tượng hoặc sự kiện nào. Trong sơ đồ bán hàng, `order_date` và `revenue_date` là hai vai trò của cùng bảng `dim_date`. `revenue_date` có thể rỗng khi thiếu thời điểm hoàn tất đơn hoặc thanh toán. Ký hiệu `|o` ở phía bảng được tham chiếu biểu thị liên kết tùy chọn.

![ERD star schema bán hàng](../assets/report/gold-sales.svg)

* **6 bảng Fact**:
  * `fact_order`: một dòng mỗi đơn.
  * `fact_order_item`: một dòng mỗi dòng đơn; giảm giá đơn được phân bổ theo tỷ lệ tiền dòng, làm tròn xuống tích lũy nên tổng phân bổ bằng đúng giảm giá đơn.
  * `fact_shipment`: một dòng mỗi vận đơn.
  * `fact_return`: một dòng mỗi dòng hàng trả.
  * `fact_inventory_daily`: một dòng mỗi ngày cho từng biến thể tại kho tổng hoặc cửa hàng, dựng từ sổ cái kho. Khóa logic ghép là `(position_key, inventory_date)`.
  * `fact_review`: một dòng mỗi đánh giá.

  `fact_order.status_group` gom trạng thái đơn để ghi nhận doanh thu:

  | `status_group` trong `fact_order` | Trạng thái nguồn | Cách dùng |
  |---|---|---|
  | `completed` | `completed`, `returned` | Ghi nhận doanh thu tại `revenue_date` = ngày muộn hơn giữa hoàn tất và thanh toán |
  | `cancelled` | `cancelled` | Đếm huỷ đơn, lý do huỷ |
  | `failed` | `failed_delivery`, `payment_failed` | Đếm giao, thanh toán thất bại |
  | `processing` | Các trạng thái còn lại | Tồn đọng xử lý |

  Các model giao dịch giữ cờ `_is_deleted` để mart loại các dòng đã xóa mềm. Mart được dựng lại từ dữ liệu hiện tại, bao gồm cả các ngày mà giao dịch từng thuộc về trước khi đổi ngày.

![ERD star schema vận hành](../assets/report/gold-operations.svg)

* **14 Data Mart theo nhóm người xem**:
  1. *Kinh doanh*: `mart_orders_daily`, `mart_sales_daily`, `mart_product_sales_daily`, `mart_cancellations_daily`.
  2. *Cửa hàng*: `mart_pos_hourly`.
  3. *Giao vận và đổi trả*: `mart_delivery_daily`, `mart_fulfilment_backlog_daily`, `mart_returns_daily`.
  4. *Tồn kho*: `mart_inventory_current`, `mart_inventory_health_daily`.
  5. *Khách hàng và marketing*: `mart_coupon_daily`, `mart_reviews_daily`, `mart_customer_value`, `mart_customer_cohort_monthly`.

  Mart chỉ đọc dòng còn sống qua macro `live()`. Grain của từng mart nằm trong [DATA.md](DATA.md).

### **3.5.5. Thiết kế quy trình kiểm soát chất lượng dữ liệu và bảo mật thông tin**

* **Chất lượng dữ liệu**:
  * Đối soát với nguồn khi nạp toàn bộ (số dòng, tổng tiền `orders`/`payments`/`refunds`, số dư sổ kho so với `inventory`/`store_inventory`), chặn trước khi Bronze đổi.
  * Test `matches_bronze` chặn khi Silver lệch khóa với Bronze.
  * Data test sau Gold (cảnh báo): khóa duy nhất, phân bổ giảm giá bảo toàn, đơn khớp Silver, các mart doanh thu khớp nhau, tồn khớp sổ cái, grain của tồn kho ngày.
  * Phân loại thay đổi lược đồ nguồn (mục 3.5.2).
* **Bảo mật và phân quyền hạ tầng**:
  * Pipeline đọc PostgreSQL bằng role chỉ `SELECT`, phiên read-only.
  * Chỉ cột trong danh sách cho phép được nạp; cột cá nhân mới không thể lọt vào trước khi được duyệt.
  * Mỗi workload có một principal Polaris riêng: `batch_airflow` cho Airflow, `trino_writer` cho Trino ETL và `trino_reader` cho Trino phân tích. Quyền gán theo chuỗi principal → principal role → catalog role → quyền trên catalog, namespace hoặc bảng.
  * Polaris cấp credential MinIO tạm cho đúng bảng được mở; MinIO chỉ có một tài khoản lưu trữ, của Polaris.
  * Trino xác thực bằng mật khẩu qua HTTPS: `analytics_reader` chỉ đọc catalog `lakehouse`, `dbt_writer` chỉ ghi schema `silver` và `gold` của `lakehouse_etl`.

Sơ đồ đối tượng thể hiện cấu hình phân quyền đang chạy, cho phép lần theo principal của từng workload qua principal role và catalog role đến quyền trên tài nguyên Lakehouse.

![Object diagram phân quyền Lakehouse theo workload](../assets/report/security-engines.svg)

## **3.6. Thiết kế giao diện người dùng và hệ thống Dashboard**

### **3.6.1. Thiết kế giao diện Console mô phỏng mua hàng**

Màn hình **Mô phỏng API** của Streamlit chạy kịch bản nghiệp vụ qua API thật, thay cho thao tác tay trên storefront:
* Người dùng chọn một trong 8 kịch bản (mua hàng, mua và giao thành công, giao thất bại, khách huỷ đơn, mua rồi đánh giá, đổi trả – hoàn tiền, mua có coupon, bán tại quầy), số lượt, số lượng mỗi lượt và khoảng nghỉ. Màn hình ghi rõ các bước và mart Gold sẽ đổi sau lần chạy pipeline kế tiếp.
* Worker chạy nền gọi API như khách và admin thật; mỗi bước được xác minh lại trên API. Kết quả hiện ba chỉ số Đã xác minh, Thất bại, Chưa xác định và chỉ liệt kê lượt cần xem.
* Lượt không xác định được kết quả (lỗi mạng sau khi gửi) được đánh dấu riêng và không tự gửi lại; journal giữ idempotency key để tra cứu.

![Ảnh chụp màn hình Mô phỏng API trên Platform Console](../assets/report/screenshots/console-scenarios.png)

### **3.6.2. Thiết kế giao diện quản trị quyền Lakehouse và nghiệp vụ Admin/POS**

* Nghiệp vụ Admin và POS (quản lý sản phẩm, đơn, kho, nhập hàng, bán tại quầy) được cung cấp qua API có phân quyền theo vai trò và cửa hàng.
* Màn hình **Quản trị quyền** của Streamlit chỉ dành cho admin bootstrap, gồm các tab: Danh sách, Tạo mới, Sửa, Xóa, Gán/Gỡ quyền, Credential và Cấp cho workload. Mọi thao tác ghi cần CSRF và được ghi audit trước và sau.

![Ảnh chụp tab Cấp cho workload trong Quản trị quyền Lakehouse](../assets/report/screenshots/console-access.png)

### **3.6.3. Thiết kế hệ thống Dashboard BI trên Superset**

![Ảnh chụp dashboard Doanh thu bán lẻ trên Superset với dữ liệu 1m, lọc đến hết 30/06/2026](../assets/report/screenshots/superset-sales.png)

| Dashboard | Biểu đồ | Chỉ số và góc nhìn |
|---|---:|---|
| **Doanh thu bán lẻ** | 17 | Đơn đặt, giá trị đặt hàng, doanh thu thuần, lợi nhuận, phân tích đa chiều theo điểm bán/danh mục/tháng và chi tiết sản phẩm |
| **Tổng quan điều hành** | 8 | Một màn hình: bốn thẻ KPI (doanh thu thuần, lãi gộp, đơn đặt, giao đúng hạn toàn chuỗi), mỗi thẻ là tháng gần nhất so với tháng trước kèm đường xu hướng; doanh thu theo tuần, theo kênh, theo tháng và điểm bán; tồn tại cửa hàng |
| **Vận hành đơn hàng** | 7 | Giao đúng hạn theo thành phố, vận đơn giao đúng hạn, giao trễ và giao thất bại theo tuần, tồn đọng bình quân mỗi ngày theo tuần, hủy đơn, đổi trả và tiền hoàn |
| **Tồn kho và bổ sung hàng** | 8 | Thẻ tổng tồn, tồn tại cửa hàng, SKU cần bổ sung và tỷ lệ hết hàng; treemap vị trí × danh mục; tồn và SKU cần bổ sung theo vị trí; bảng SKU theo ngày đủ bán |
| **Cửa hàng của tôi** | 10 | Chi nhánh đang xem, heatmap POS giờ × nhân viên, bar tồn theo danh mục/trạng thái và SKU cần bổ sung (RLS theo chi nhánh) |
| **Bán hàng tại cửa hàng (POS)** | 3 | Doanh thu POS theo cửa hàng/tháng, heatmap giờ × cửa hàng, doanh thu theo nhân viên POS và bộ lọc **Cửa hàng → Nhân viên** |
| **Khách hàng và marketing** | 6 | Khách mua lại, cohort, giảm giá coupon theo đợt sale/tháng (tách đơn ghi nhận/hủy) và chi tiết đánh giá |
| **Vận hành nền tảng dữ liệu** | 8 | Giám sát cho `bi_admin` và `bi_system_admin`: lớp Lakehouse, độ mới Bronze, mốc commit Iceberg gần nhất của các mart và danh sách mart Gold hiện có |

Tám dashboard sử dụng 24 định nghĩa dataset trong mã. Khi đếm theo từng phiên bản dataset gắn với dashboard, cấu hình hiện tại có 28 dataset phục vụ 67 biểu đồ. Các dashboard nghiệp vụ lấy dữ liệu từ 14 mart OLTP Gold, dùng giao diện D&K Preset Teal và áp dụng bộ lọc theo phạm vi cấu hình. Số tiền hiển thị theo đơn vị triệu VND.

Khi cấu hình `SUPERSET_HISTORY_END`, mỗi dataset nghiệp vụ áp dụng mốc lọc theo trường ngày tương ứng. Tồn kho và số ngày đủ bán tại mốc được tính lại từ `fact_inventory_daily`. Các biểu đồ chỉ lấy tuần đầy đủ sẽ bỏ tuần cuối nếu tuần đó chưa trọn. Dashboard Vận hành nền tảng dữ liệu theo dõi trạng thái hiện tại. Với KPI **Tỷ lệ khách mua lặp lại**, mốc lọc áp dụng cho ngày mua đầu tiên, còn cờ mua lặp lại lấy từ toàn bộ mart khách hàng. Vì vậy, đơn ghi nhận sau mốc có thể làm thay đổi cờ của khách đã mua trước mốc. Đối soát ở mục 4.6.2 cho thấy 38 khách chỉ có một đơn tính đến mốc vẫn được tính là khách mua lặp lại theo cờ hiện tại. [Hướng dẫn kiểm tra dashboard](SETUP.md#6-dashboard-superset).

---

# **CHƯƠNG 4. TRIỂN KHAI VÀ ĐÁNH GIÁ THỰC NGHIỆM**

## **4.1. Môi trường và kiến trúc triển khai**

### **4.1.1. Cấu trúc dự án Monorepo và môi trường phát triển**

Mã nguồn dự án được tổ chức theo phân hệ trong monorepo `dk-ecommerce-data-platform`. Bảng dưới đây trình bày trách nhiệm của từng phân hệ và đường dẫn tương đối từ thư mục gốc.

| Phân hệ | Vị trí trong repo | Trách nhiệm |
|---------------------|---------------------------|---------------------------------------------------|
| Ứng dụng nguồn | `services/platform-app/` | FastAPI, Streamlit Console, quản trị quyền Lakehouse và credential exporter. |
| Cơ sở dữ liệu nguồn | `database/` | Lược đồ PostgreSQL sinh từ ORM và mã seed danh mục. |
| Dữ liệu mô phỏng | `generator/` | CLI `datagen`, notebook EDA và preset sinh dữ liệu OLTP, access log. |
| Điều phối và nạp dữ liệu | `airflow/` | `dags/` định nghĩa năm DAG, `tasks/` chứa tác vụ Python và dbt, `lakehouse/` xử lý trích xuất, Staging, Bronze, đối soát và đồng bộ nguồn. |
| Mô hình phân tích | `dbt/` | Model Silver và Gold, macro, seed và kiểm tra dữ liệu. |
| Hạ tầng và triển khai | `infrastructure/`, `docker-compose.yml`, `Makefile` | Dockerfile và cấu hình dịch vụ, định nghĩa stack và các lệnh dựng, chạy, đồng bộ. |
| Tài liệu và hình minh họa | `docs/`, `assets/` | Báo cáo, hướng dẫn vận hành, sơ đồ và ảnh chụp hệ thống. |

**Môi trường phát triển.** Workspace dùng Python 3.11 và khóa phiên bản thư viện chung trong `uv.lock`. Ruff kiểm tra mã. Khi có các bộ unittest cục bộ, `make test` chạy test pipeline trong container `airflow-scheduler` và các bộ test còn lại qua `uv` trên máy host. Các kiểm tra dữ liệu trong `dbt/tests` được lưu trong repo và chạy trong pipeline.

### **4.1.2. Đóng gói và triển khai dịch vụ bằng Docker Compose**

| Nhóm | Dịch vụ chính | Mục đích |
|---|---|---|
| Nguồn và quản trị | `postgres`, `minio`, `minio-init`, `polaris`, `polaris-bootstrap`, `platform-app`, `platform-admin-init`, `credential-exporter` | API, Console, lưu trữ, catalog và cấp quyền |
| Xử lý và truy vấn | `airflow-init`, `airflow-api-server`, `airflow-scheduler`, `airflow-dag-processor`, `trino`, `trino-auth-init` | Điều phối, xử lý lô và truy vấn SQL |
| BI | `superset-db-init`, `superset-init`, `superset`, `superset-sync` | Database metadata, khởi tạo người dùng, giao diện và đồng bộ dashboard |

Khi triển khai lần đầu, dùng `make up SERVICES=platform-app` để khởi động ứng dụng nguồn, cấu hình quyền cho ba workload trong Console, thiết lập vai trò đọc nguồn bằng `make source-reader` rồi nạp dữ liệu nguồn. Sau đó, dùng `make up` để khởi động toàn bộ stack, chạy `lakehouse_oltp_init` để tạo dữ liệu Gold và chạy `make superset-sync` một lần để cài bộ dashboard. Trong Airflow, PythonOperator dùng môi trường Python sẵn có trong image và BashOperator gọi dbt. [Quy trình triển khai](SETUP.md).

### **4.1.3. Cấu hình mạng, kết nối và phân bổ tài nguyên**

Các dịch vụ trao đổi dữ liệu qua mạng nội bộ `lakehouse-network`. Theo cấu hình mặc định, phần lớn giao diện chỉ lắng nghe trên `127.0.0.1`. Cổng PostgreSQL trên máy chủ được cấu hình qua `POSTGRES_PORT`. Mật khẩu và khóa ký cần thiết được khai báo trong `.env` tạo từ `.env.example`.

Dữ liệu PostgreSQL, dữ liệu MinIO và nhật ký Airflow được lưu trên các volume có tên của Docker. `credential-exporter` ghi thông tin xác thực Polaris vào volume riêng của từng workload (`polaris-batch-airflow-credentials`, `polaris-trino-reader-credentials`, `polaris-trino-writer-credentials`). Mỗi volume chứa thông tin xác thực chỉ được gắn vào exporter và workload tương ứng.

## **4.2. Xây dựng Backend và cơ sở dữ liệu giao dịch**

### **4.2.1. Khởi tạo cơ sở dữ liệu và quản lý lược đồ**

Để khởi tạo cơ sở dữ liệu trống, dịch vụ `platform-admin-init` chạy một lần, áp dụng lược đồ `database/schema.sql` và tạo tài khoản quản trị ban đầu. Lược đồ được sinh từ ORM, với lệnh `python -m platform_app.api.db.schema --check` dùng để kiểm tra tính nhất quán. Các mốc thời gian được lưu theo UTC với kiểu `TIMESTAMPTZ`. Trigger cập nhật `updated_at` khi bản ghi thay đổi.

Lệnh `make seed` nạp dữ liệu danh mục ban đầu và ghi tồn kho đầu kỳ dưới dạng giao dịch `adjustment`. Nhờ đó, số dư tồn kho có thể được tính bằng cách cộng các phát sinh trong sổ cái.

### **4.2.2. Xây dựng dịch vụ xác thực, phân quyền và bảo mật API**

* Băm mật khẩu bằng Argon2id.
* Phiên đăng nhập bằng JWT trong cookie HttpOnly; yêu cầu ghi cần CSRF token.
* Quyền kiểm tra qua Dependency Injection của FastAPI theo vai trò và cửa hàng của từng route; riêng quản trị quyền Lakehouse chỉ chấp nhận đúng tài khoản admin bootstrap.

### **4.2.3. Triển khai các module nghiệp vụ**

Endpoint và bảng được ghi của từng nhóm nằm ở Bảng 3.28; bảng dưới chỉ ghi điểm triển khai chính.

| Module | Điểm triển khai |
|---|---|
| `catalog`, `cart`, `wishlist` | Nạp sản phẩm kèm biến thể bằng eager loading để tránh truy vấn N+1; giỏ hàng và yêu thích theo khách. |
| `checkout`, `coupons` | Một giao dịch: khóa tồn `FOR UPDATE`, kiểm tra coupon, tạo đơn, dòng đơn (chụp giá bán và giá vốn), thanh toán, lịch sử trạng thái, trừ tồn và ghi sổ cái; thử lại có giới hạn khi deadlock. |
| `inbound`, `admin` | Phiếu nhập và dòng phiếu ghi biến động vào `inventory_transactions`, khóa tồn theo thứ tự `variant_id`; tồn theo dõi theo kho tổng và từng cửa hàng. |
| `pos`, `store` | Kiểm tra tồn đúng cửa hàng, hoàn tất đơn ngay; nhân viên chỉ thao tác đơn của cửa hàng mình. |
| `orders`, `logistics` | VietQR, COD, thẻ và tiền mặt; COD chỉ ghi đã thu khi giao thành công; vận đơn ghi các lần giao và tiền thu hộ, giao thất bại hoàn tồn. |
| `returns`, `reviews` | Đổi trả theo các bước yêu cầu → duyệt → nhận → kiểm định và xử lý, một hoàn tiền mỗi yêu cầu; đánh giá gắn dòng của đơn đã hoàn tất. |

### **4.2.4. Triển khai middleware ghi access log có cấu trúc**

Middleware trong `api/core/access_logging.py` ghi mọi request (trừ health check):
* Theo hợp đồng `ecommerce.access` v1.0.0: `request.id` 32 ký tự hex do server tạo, thời gian UTC, method, route template (không dùng đường dẫn thô), mã trạng thái, thời gian xử lý, actor và hành động thương mại (ví dụ `product_detail`, `cart_item_set`, `checkout_submit`) kèm sản phẩm nếu route có.
* Không ghi request body, mật khẩu, header Authorization, cookie hay thông tin thanh toán; từ khóa tìm kiếm chứa dữ liệu cá nhân được che.
* Phát bản ghi JSON ra stdout của container `platform-app`, có thể xem từ Docker Compose logs.

## **4.3. Xây dựng giao diện người dùng**

### **4.3.1. Giao diện Console mô phỏng mua hàng (Streamlit)**

Màn hình **Mô phỏng API** (`ui/views/scenarios.py`, `ui/scenarios/`) dùng worker nền để chạy 8 kịch bản qua API của ứng dụng, bao gồm mua hàng, giao hàng, hủy đơn, đánh giá, đổi trả, coupon và bán tại quầy. Nhật ký ghi trạng thái từng lượt (`succeeded`, `failed`, `unknown`) và điều kiện cần kiểm tra sau mỗi bước. Giao dịch mô phỏng qua Console đi qua cùng luồng xử lý API với giao dịch thông thường, còn `datagen` ghi trực tiếp dữ liệu lịch sử.

### **4.3.2. Giao diện quản trị quyền Lakehouse (Streamlit)**

Màn hình **Quản trị quyền** (`ui/views/access*.py`) gọi router `/api/v1/access`:
* Tạo, sửa thuộc tính, xoá catalog, principal, principal role và catalog role Polaris; xoá bị chặn khi còn liên kết hoặc principal đang cấp cho workload.
* Gán/gỡ liên kết principal → principal role → catalog role → quyền ở cấp catalog, namespace hoặc bảng.
* Cấp credential cho workload: API đọc credential principal đã lưu, gửi yêu cầu ký JWT (kèm digest payload) tới `credential-exporter`; exporter ghi `clients.env` quyền `0600` với đúng chủ là UID/GID của workload.
* Mọi thao tác ghi được ghi audit (`started`, rồi `done`, `rejected` hoặc `failed`) trong `data/access-admin/audit.jsonl`.

## **4.4. Xây dựng hệ thống thu thập dữ liệu**

### **4.4.1. Thu thập dữ liệu giao dịch PostgreSQL theo lô bằng PyIceberg và Airflow**

Đơn vị trích xuất là từng bảng. Mỗi task ghi bản trích theo mốc của lần chạy vào staging, thay vì cập nhật trực tiếp bảng phân tích. Ở lần nạp toàn bộ, đối soát là điều kiện để bản trích được chuyển tiếp sang Bronze.

Thư viện `airflow/lakehouse/oltp/` và callable `airflow/tasks/oltp.py`:
* Kết nối PostgreSQL qua Airflow connection `oltp_postgres` (`PostgresHook`), phiên read-only.
* Mỗi bảng một task `staging.<bảng>`: một giao dịch repeatable-read, con trỏ phía server đọc 10.000 dòng mỗi lần, ghi vào staging mỗi lô 200.000 dòng kèm `_ingested_at`.
* Nạp gia tăng chỉ đọc các cột vừa được duyệt vừa có ở Bronze, và dừng với thông báo rõ khi nguồn bỏ cột hoặc đổi loại cột.
* Lần nạp toàn bộ có nhóm `reconcile.<bảng>` đối soát staging với nguồn tại cùng mốc trước khi Bronze đổi.

### **4.4.2. Đồng bộ dòng bị xoá và thay đổi cột ở nguồn**

DAG `lakehouse_oltp_sync` bổ sung cho nạp gia tăng bằng cách đọc nguồn để kiểm tra thay đổi lược đồ và đối chiếu tập khóa. DAG không đọc nhật ký giao dịch và không bảo đảm phát hiện mọi cập nhật như một luồng CDC:
* `schema.<bảng>`: thêm cột đã duyệt (cùng cờ `lakehouse.reload-pending` trong một commit Iceberg), nới kiểu, báo lỗi cột chưa duyệt. Khi bảng có tệp dữ liệu cũ thiếu cột, Bronze được ghi lại một lần, vì PyIceberg 0.12 không upsert được vào bảng như vậy.
* `detect.<bảng>`: đọc toàn bộ khóa chính nguồn và khóa sống ở Bronze, đánh dấu xoá mềm khóa đã mất, đưa dòng khôi phục vào staging; khi cờ nạp lại bật, đưa mọi dòng của bảng vào staging.
* `bronze.<bảng>`: khi cờ bật, thay cả bảng Bronze trong một commit (giữ dòng đã xoá mềm) rồi mới xoá cờ; nếu không, upsert như incremental. Silver và Gold nhận thay đổi qua `_ingested_at` như mọi dòng khác.

Khi chạy bù nhiều kỳ incremental theo lịch, tạm dừng DAG sync và kích hoạt lại một lần sau khi đợt chạy bù kết thúc. Hai DAG dùng chung staging, trong khi `max_active_runs` chỉ giới hạn số lượt chạy trong từng DAG. Để nạp lại dữ liệu lịch sử, chạy `lakehouse_oltp_init`.

### **4.4.3. Hiện trạng access log**

API phát nhật ký ở định dạng JSON theo hợp đồng v1.0.0. Lệnh `datagen logs` tạo tệp Parquet theo hợp đồng v1.1.0, tổ chức theo `session_date`, gồm `session.id` để nhận diện phiên và `ecommerce.order_number` để liên kết với đơn online mô phỏng. Cấu hình Compose hiện phục vụ pipeline OLTP và BI. DDL và các mô hình dbt của luồng log cũ đã được gỡ khỏi kho mã nguồn.

Tích hợp access log vào Lakehouse là hướng phát triển (mục 4.8.3). Hai đầu ra hiện có chưa tạo thành một pipeline log đầu cuối và chưa cung cấp số liệu phễu trên dashboard đang triển khai.

## **4.5. Xây dựng nền tảng Data Lakehouse**

### **4.5.1. Triển khai lớp lưu trữ MinIO S3, Iceberg và Polaris REST Catalog**

* Service `minio-init` (dùng `mc`) tạo bucket `lakehouse`, policy `lakehouse-polaris` và tài khoản lưu trữ của Polaris; chạy lại không đổi gì.
* Polaris quản lý catalog `lakehouse` với đường dẫn `s3://lakehouse/warehouse`, cấu hình MinIO STS để cấp credential tạm theo bảng.
* Principal, role và quyền được tạo trên Console. Exporter cấp credential cho `batch-airflow`, `trino-reader` và `trino-writer`.

### **4.5.2. Xử lý và chuyển đổi dữ liệu tại tầng Bronze và Silver**

* **Bronze** (`lakehouse/oltp/bronze.py`): lần nạp toàn bộ thay cả bảng trong một commit, giữ dấu xoá cũ và đánh dấu dòng nguồn không còn; lần nạp gia tăng upsert theo khóa chính, bỏ dòng có cursor cũ hơn bản hiện có. Mỗi dòng mới hoặc khôi phục có `_is_deleted = false`.
* **Silver** (`dbt/models/silver`): 19 model incremental merge các dòng Bronze mới hơn mốc `_ingested_at` của Silver, chuẩn hóa UUID và timestamp, chuyển nguyên cờ xoá mềm; test `matches_bronze` chặn khi lệch khóa.

### **4.5.3. Xây dựng tầng Gold và các Data Mart phục vụ phân tích**

Gold (`dbt/models/oltp`) áp dụng các quy tắc hạch toán:
* Doanh thu hàng hóa = dòng hàng trừ giảm giá phân bổ, ghi nhận vào ngày muộn hơn giữa `completed_at` và `paid_at`; không gồm phí vận chuyển.
* Hoàn tiền thành công của đơn đã ghi nhận giảm doanh thu vào ngày hoàn; hoàn tiền của đơn chưa từng ghi nhận (trả tiền rồi hủy) không trừ doanh thu.
* Giá vốn lấy từ giá vốn chụp trên dòng đơn; hàng trả đạt kiểm định được trừ lại giá vốn vào ngày hoàn tiền, nên đơn trả toàn bộ cho lãi 0.
* Giao đúng hạn khi ngày giao (giờ Việt Nam) không quá ngày đặt cộng SLA của thành phố nhận (TP.HCM 4 ngày; Bình Dương, Cần Thơ, Hà Nội 6; Đà Nẵng, Hải Phòng 8).
* Tồn kho cộng dồn từ sổ cái theo vị trí tới từng ngày; giá trị tồn = tồn × giá vốn hiện tại.

Ở tầng Gold, các fact hợp nhất dữ liệu theo chế độ incremental merge. Mỗi lần chạy, DAG dựng lại các dimension và mart thuộc phạm vi xử lý. DAG khởi tạo dùng `--full-refresh`. Ngày báo cáo được xác định bằng `DBT_AS_OF`, lấy từ `run_after` của DAG.

### **4.5.4. Điều phối toàn diện Pipeline bằng Apache Airflow**

| Tên DAG | Lịch thực thi | Cấu trúc |
|---|---|---|
| `lakehouse_oltp_init` | Chạy tay | `create_schema` → `staging` → `reconcile` → `bronze` → `silver` → `gold` → `maintenance` |
| `lakehouse_oltp_full_daily` | 03:00 hằng ngày (Asia/Ho_Chi_Minh), catchup | Danh mục: `staging` → `bronze` → `silver` → phần `gold` của danh mục → `maintenance` |
| `lakehouse_oltp_incremental_daily` | 03:00 hằng ngày (Asia/Ho_Chi_Minh), catchup | Giao dịch: `staging` → `bronze` → `silver`. `wait_full_daily` chờ danh mục cùng ngày trước `gold` → `maintenance`. Task cuối phát Asset `lakehouse_oltp_loaded` |
| `lakehouse_oltp_sync` | Theo Asset `lakehouse_oltp_loaded` hoặc chạy tay | `schema` → `detect` → `bronze` → `silver` → `gold` → `maintenance` |
| `lakehouse_oltp_purge` | Chạy tay | `silver_gold` → `bronze` |

Trong mỗi nhóm xử lý, Airflow bố trí một tác vụ cho từng bảng hoặc mô hình dbt. Thứ tự xử lý ở Gold được suy ra từ các quan hệ phụ thuộc khai báo qua `ref()` và `live()`. Các thủ tục Trino gộp tệp nhỏ ở Bronze, Silver và Gold, đồng thời áp dụng ngưỡng 7 ngày để hết hạn snapshot và xóa tệp mồ côi. Khi lược đồ thay đổi, bước kiểm tra tệp bỏ qua snapshot chưa có manifest. [Chi tiết vận hành](OPERATIONS.md).

![Ảnh chụp danh sách năm DAG OLTP và lịch sử lần chạy trên Airflow](../assets/report/screenshots/airflow-dags.png)

### **4.5.5. Kiểm soát chất lượng dữ liệu và khả năng chạy lại (idempotency)**

Nếu đối soát với nguồn ở lần nạp toàn bộ hoặc phép kiểm `matches_bronze` phát hiện sai lệch, pipeline chặn các tác vụ phụ thuộc. Năm phép kiểm SQL ở Gold kiểm tra các bất biến liên bảng ở mức cảnh báo. Các phép kiểm lược đồ áp dụng mức độ đã khai báo trong dbt.

Pipeline hỗ trợ retry theo các cơ chế sau:
* Staging ghi lại bản trích xuất. Bronze ghi đè bảng danh mục và upsert bảng giao dịch. Silver giao dịch và fact Gold merge theo mốc của bảng. Dimension và mart được dựng lại.
* Đồng bộ nguồn: chạy lại `detect` cho cùng hai tập khóa; `_deleted_at` giữ giá trị lần phát hiện đầu; cờ nạp lại chỉ bị xoá sau khi Bronze đã nạp đủ.

Tính nguyên tử được bảo đảm ở phạm vi từng commit của bảng Iceberg. Vì vậy, khi DAG dừng giữa chừng, một số bảng có thể đã cập nhật. Cần xác định lỗi ở tác vụ, khắc phục nguyên nhân rồi chạy lại với đầu vào phù hợp. Khi chạy bù nhiều kỳ incremental, cần tạm dừng sync vì hai DAG dùng chung staging. Mục 4.8.1 ghi nhận kết quả và phạm vi của các ca đã thử.

## **4.6. Xây dựng hệ thống Business Intelligence và phục vụ phân tích**

### **4.6.1. Kết nối Apache Trino và phân quyền truy vấn phân tích**

* Trino chạy HTTPS, xác thực bằng mật khẩu; SQL access rules giới hạn `analytics_reader` chỉ đọc catalog `lakehouse` và `dbt_writer` chỉ ghi schema `silver`, `gold` của catalog `lakehouse_etl`.
* Hai catalog Trino dùng hai principal Polaris khác nhau (`trino_reader`, `trino_writer`), nên quyền đọc và ghi được kiểm soát ở cả Trino lẫn Polaris.
* Mỗi truy vấn đọc snapshot Iceberg hiện tại hoàn chỉnh; không cần bảng công bố riêng để tránh đọc dữ liệu ghi dở.

### **4.6.2. Trực quan hóa dữ liệu với Apache Superset**

Cấu hình tám dashboard ở mục 3.6.3 nằm trong `infrastructure/superset/`. Dịch vụ `superset-db-init` chuẩn bị cơ sở dữ liệu metadata, sau đó `superset-init` chạy migration và tạo tài khoản quản trị. Khi Gold đã có dữ liệu, lệnh `make superset-sync` đồng bộ dataset, biểu đồ, bộ lọc, bố cục và quyền RBAC/RLS. Superset truy vấn Lakehouse qua Trino bằng HTTPS và xác thực chứng chỉ theo CA của stack. Logo và theme được đóng gói trong image Superset. Theme được chọn trong metadata có thể được ưu tiên khi hiển thị.

**Bảng 4.1. Đối soát KPI trên Trino ngày 02/12/2026**

Phép đối soát sử dụng dữ liệu từ preset `1m` với mã sinh `1m-fashion-v2:20260724`, mốc báo cáo **30/06/2026** và phạm vi toàn chuỗi. Các khoản tiền được cộng theo đơn vị VND, sau đó quy đổi sang triệu VND và làm tròn để trình bày trong bảng.

| Chỉ số | Kết quả | Nguồn và cách tính |
|---|---:|---|
| Số đơn đặt | 1.147.317 | `SUM(orders)` trên `mart_orders_daily` đến hết ngày mốc, gồm 997.667 đơn online và 149.650 đơn POS |
| Doanh thu thuần lũy kế (triệu VND) | 893.330,65 | `SUM(net_revenue_vnd)` trên `mart_sales_daily` theo `revenue_date` đến hết ngày mốc |
| Doanh thu thuần tháng 05/2026 (triệu VND) | 63.236,92 | Cùng công thức, giới hạn `revenue_date` trong tháng 05 |
| Doanh thu thuần tháng 06/2026 (triệu VND) | 55.376,90 | Cùng công thức, giới hạn `revenue_date` trong tháng 06 |
| Thay đổi doanh thu tháng 06 so với tháng 05 | −12,43% | Doanh thu tháng 06 chia tháng 05, trừ 1. Tính trước khi làm tròn |
| Tỷ lệ giao đúng hạn tháng 06/2026 | 94,69% | `SUM(on_time_shipments) / SUM(delivered_shipments)` trên `mart_delivery_daily`, theo `end_date` trong tháng 06. Có 47.738 vận đơn đúng hạn trong 50.416 vận đơn đã giao |
| Giá trị tồn tại ngày 30/06/2026 (triệu VND) | 84.464,63 | `SUM(closing_value_vnd)` trên các dòng còn hiệu lực của `fact_inventory_daily` tại ngày mốc |
| Số mart Gold hiện có | 14 | Đếm các bảng mart dbt của dự án trong `lakehouse.information_schema.tables` |

Hồ sơ ghi nhận lần chạy lại [SQL đối soát KPI](report-kpi-reconciliation.sql) lúc 22:15 ngày 02/12/2026 (Asia/Ho_Chi_Minh) trên Trino bằng tài khoản `analytics_reader`, tại mốc mã ứng dụng `70dff05`. Kết quả truy vấn khớp cả tám chỉ số trong Bảng 4.1. Giá trị gốc theo VND gồm doanh thu thuần lũy kế 893.330.652.300, doanh thu thuần tháng 05 là 63.236.922.900, tháng 06 là 55.376.903.200 và giá trị tồn kho là 84.464.629.850. Kết quả demo `100k` được trình bày tại mục 4.8.1.

### **4.6.3. Kiểm soát phân quyền truy cập dữ liệu phân tích**

* Superset kết nối Trino bằng tài khoản chỉ đọc `analytics_reader`; Superset có đăng nhập riêng.
* Catalog `lakehouse` cấp quyền đọc. dbt ghi vào Silver và Gold qua tài khoản `dbt_writer` và catalog `lakehouse_etl`.
* Sau khi Polaris thu hồi quyền trên bảng, yêu cầu mới được đánh giá theo quyền đã cập nhật. Credential MinIO đã phát có thời hạn riêng.
* Phân quyền xem dashboard theo vai trò (`DASHBOARD_RBAC`, gồm `bi_admin`, `bi_system_admin` và các role nghiệp vụ) cùng lọc dữ liệu theo cửa hàng (`store_key` RLS) được hiện thực trong mã qua `access_sync.py`, trong khi kết nối xuống Trino vẫn dùng chung tài khoản `analytics_reader`.

## **4.7. Xây dựng dữ liệu mô phỏng phục vụ trình diễn và kiểm thử**

### **4.7.1. Bối cảnh và tính tất yếu của việc phân tích dữ liệu khám phá (EDA)**

Do hạn chế về dữ liệu giao dịch thực tế ở quy mô lớn, đề tài sử dụng dữ liệu mô phỏng để kiểm thử Lakehouse. Nếu chỉ sinh ngẫu nhiên bằng Faker hoặc áp dụng các phân phối đơn giản như phân phối đều (Uniform) hay phân phối chuẩn, dữ liệu có thể thiếu các đặc điểm hành vi được liệt kê dưới đây.
* Không phản ánh được tính tập trung bất đối xứng (heavy-tailed, Pareto 80/20) vốn có của hành vi mua sắm.
* Bỏ qua mối liên hệ quan sát được giữa thời gian giao hàng trễ và điểm đánh giá.
* Triệt tiêu tính chất mùa vụ, sự bùng nổ lưu lượng trong các đợt khuyến mại lớn (Sale ngày đôi, Black Friday, Tết), cũng như nhịp sinh học tự nhiên theo khung giờ trong ngày của người tiêu dùng trực tuyến.

Khi dữ liệu mô phỏng thiếu các đặc điểm trên, kịch bản kiểm thử khó tái hiện biến động theo mùa, sự khác biệt giữa các nhóm khách hàng và chênh lệch nhu cầu tồn kho giữa các mặt hàng.

Đề tài dùng phân tích dữ liệu khám phá (Exploratory Data Analysis – EDA) để xây dựng bộ sinh. Các notebook ước lượng quy luật từ những mẫu thực nghiệm có sẵn. Với quy luật chuyển giao từ thị trường khác và tham số kịch bản, đề tài ghi rõ nguồn gốc, phạm vi áp dụng và giả định. Báo cáo thị trường và cam kết dịch vụ tại Việt Nam cung cấp bối cảnh đối chiếu.

Mỗi khối quy luật trong cấu hình sinh dữ liệu được gán nhãn xuất xứ rõ ràng (*provenance labels*):
1. **`measured` (Đo lường trực tiếp):** Quy luật và tham số được ước lượng, kiểm định độ khớp phân phối trực tiếp từ dữ liệu thực nghiệm thông qua các Jupyter Notebook EDA.
2. **`transfer` (Chuyển giao quy luật):** Quy luật kinh điển được đo lường trên các nguồn dữ liệu quốc tế lớn và được áp dụng cho doanh nghiệp bán lẻ thời trang Việt Nam như một giả định chuyển giao có cơ sở.
3. **`assumption` (Tham số kịch bản):** Các tham số chính sách vận hành (dải giá, tỷ lệ hủy đơn, tỷ trọng COD, chiết khấu coupon) không có dữ liệu giao dịch gốc công khai, được thiết lập dựa trên đối chiếu định tính với các báo cáo khảo sát tại Việt Nam.

### **4.7.2. Các tập dữ liệu thực nghiệm và nguồn khảo sát đối chiếu**

Đề tài phân tích hành vi mua hàng và duyệt web trên ba bộ dữ liệu thương mại điện tử công khai được trình bày dưới đây. Notebook [purchase_behavior_eda.ipynb](../generator/oltp/notebooks/purchase_behavior_eda.ipynb) xử lý dữ liệu giao dịch OLTP, còn notebook [browsing_behavior_eda.ipynb](../generator/logs/notebooks/browsing_behavior_eda.ipynb) phân tích sự kiện theo phiên truy cập.

**Các tập dữ liệu thực nghiệm**

* **H&M Personalized Fashion Recommendations.** Tệp giao dịch công khai có khoảng 31,8 triệu dòng. Notebook lọc kênh online năm 2019, thu được **11.397.400 dòng bán hàng**. Vì nguồn không có mã đơn, nghiên cứu quy ước mỗi cặp khách hàng và ngày mua là một lượt mua, thu được **2.682.063 lượt mua** của **751.398 khách hàng**. Mẫu này dùng để phân tích tần suất mua, khoảng cách giữa các lượt mua, kích thước giỏ và biến động theo ngày. Khi phân tích độ tập trung nhu cầu ở R03, notebook xét các nhóm sản phẩm `Ladieswear` và `Divided`. Phép ước lượng độ phân tán của lượng bán dùng các sản phẩm phát sinh giao dịch trong đủ 12 tháng. [Bộ dữ liệu H&M](https://www.kaggle.com/competitions/h-and-m-personalized-fashion-recommendations/data).
* **Brazilian E-Commerce Public Dataset by Olist.** Bộ dữ liệu công khai gồm khoảng 100.000 đơn hàng. Notebook chọn **45.101 đơn đặt năm 2017** để phân tích phân bố theo giờ và so sánh số đơn dịp Black Friday với giai đoạn trước đó. Phân tích điểm đánh giá theo mức giao trễ sử dụng **43.098 đơn đã giao có đánh giá**, thu được sau khi lọc và ghép dữ liệu đơn hàng với dữ liệu đánh giá. [Bộ dữ liệu Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).
* **eCommerce Behavior Data của REES46.** Để phân tích các quy luật L1–L3, notebook dùng sự kiện từ **02 đến 31/10/2019 theo giờ UTC**, sau khi loại các phiên chạm biên đầu và cuối tháng. Mẫu còn khoảng **41,2 triệu sự kiện** thuộc **8.974.352 phiên**, trong đó có **303.167 phiên `apparel`** theo tiêu chí phân loại của notebook. Phân tích tập trung vào tỷ lệ phiên không mua trên phiên có mua, số lượt xem sản phẩm và khoảng thời gian giữa các sự kiện trong một phiên. Dữ liệu tháng 11 được dùng để nhận diện phiên vắt qua cuối tháng 10 và để phân tích riêng biến động mua hàng trong ngày cao điểm **17/11/2019** cho L4. [Bộ dữ liệu REES46](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store).

**Nguồn đối chiếu tại Việt Nam**

Các nguồn dưới đây cung cấp số liệu khảo sát, thống kê thị trường và cam kết dịch vụ để đối chiếu mức độ phù hợp của các giả định mô phỏng với bối cảnh bán lẻ Việt Nam.

* **Khảo sát mức sống dân cư 2024** cung cấp bối cảnh về mức chi tiêu và sự khác biệt giữa các nhóm thu nhập. Chỉ tiêu được công bố là tổng chi tiêu của người dân, nên phạm vi rộng hơn chi tiêu cho thời trang. [Cục Thống kê](https://www.nso.gov.vn/tin-tuc-thong-ke/2025/05/thong-cao-bao-chi-ket-qua-khao-sat-muc-song-dan-cu-nam-2024/).
* **TGM Research và PwC** cung cấp thông tin về nhóm hàng mua trực tuyến, thiết bị mua sắm, hành vi đa kênh và phương thức thanh toán được ưa chuộng. Trong khảo sát PwC tại Việt Nam, **67%** người trả lời cho biết mua sắm trực tuyến qua điện thoại và **63%** mua sắm tại cửa hàng. Hai nhóm có thể trùng nhau. Tỷ lệ ưu tiên COD của TGM đo lựa chọn được người trả lời ưa chuộng. Tỷ trọng đơn online, POS và COD trong hệ thống mô phỏng được khai báo riêng trong preset. [TGM Research](https://tgmresearch.com/press-tgm-vietnam-ecommerce-insights-2025.html) · [Khảo sát COD](https://tgmresearch.vn/thanh-toan-thuong-mai-dien-tu-viet-nam-cod-bnpl.html) · [PwC Việt Nam](https://www.pwc.com/vn/vn/publications/vietnam-publications/voice-of-consumer-2024.html).
* **Báo cáo thương mại điện tử của Metric** cung cấp bối cảnh về doanh số và phân khúc giá trên các sàn. Dải giá sản phẩm của cửa hàng mô phỏng là tham số kịch bản trong preset. [Báo cáo Metric 2025](https://metric.vn/blog/cong-bo-bao-cao-thuong-mai-dien-tu-viet-nam-2025).
* **Bảng thời gian giao nhận của GHTK Express**, áp dụng từ ngày **10/11/2026**, là căn cứ để thiết lập khoảng ngày vận chuyển theo tuyến từ kho trung tâm TP.HCM trong R07. Đề tài đối chiếu với bảng dịch vụ GHN. Các khoảng thời gian này phản ánh cam kết công bố của hãng và được dùng làm giả định mô phỏng. [GHTK Express](https://ghtk.vn/dich-vu-giao-hang/bang-gia-dich-vu-ghtk/) · [GHN](https://ghn.vn/pages/dich-vu-giao-hang).

Hồ sơ [S01–S11](DATA.md#8-hồ-sơ-nguồn-nghiên-cứu-generator) mô tả phạm vi và giới hạn của từng nguồn đối chiếu. Các nguồn S09–S11 được lưu để tham khảo trong nghiên cứu tiếp theo. Giá, COD, hủy đơn, đổi trả, coupon và Tết được cấu hình dưới dạng giả định kịch bản.

### **4.7.3. Phân tích chi tiết các quy luật hành vi mua hàng OLTP (R01 – R07)**

Bảng dưới đây trình bày các quy luật R01–R07 của bộ sinh OLTP, kèm nguồn gốc của quy luật đo từ dữ liệu, tham số chuyển giao và giả định dựa trên cam kết dịch vụ. Các hệ số tương quan trong bảng mô tả mẫu được phân tích.

| Mã quy luật | Tên quy luật | Mô hình toán học & Tham số thực nghiệm | Kết quả kiểm định EDA & Mức sai lệch | Nguồn & Nhãn |
|---|---|---|---|---|
| **R01** | Số đơn mỗi khách hàng | Phân phối **Log-series (Zero-Truncated)**:<br>$P(K = k) = -\frac{1}{\ln(1-\theta)} \frac{\theta^k}{k}$ với $k \ge 1$<br>$\theta = \frac{T}{\alpha + T}$, với $\alpha = 0,1141$ năm (~41,6 ngày) | Giả định Poisson (mọi khách cùng tốc độ) lệch tới **30,7 điểm %** (dự báo đa số mua 3–4 lần). Phân phối Log-series khớp sát thực tế với sai lệch tối đa chỉ **1,1 điểm %** (42% khách chỉ mua 1 lần). Dự báo ngoại suy cửa sổ 3 tháng và 12 tháng từ dữ liệu 6 tháng chỉ lệch 1–3 điểm %. | H&M 2019<br>`measured` |
| **R02** | Khoảng cách giữa các lần mua | Phân phối **Hàm mũ (Exponential)** với trung bình co cụm:<br>$\mu = T \cdot \frac{1 - c/k}{k+1}$, hệ số $c = 0,518$ | Giả định rải đều cả năm ($T/(k+1)$) thất bại ở các khách mua ít lần ($k$ nhỏ). Khách mua 2 lần có khoảng cách trung bình thực tế là 90 ngày (thay vì 122 ngày). Mô hình hiệu chỉnh bù trừ co cụm cho sai số trung bình dưới **1,9%** với mọi $k$ từ 2 đến 30. | H&M 2019<br>`measured` |
| **R03** | Độ bán chạy của sản phẩm | Phân phối **Log-Normal** kết hợp hệ số danh mục:<br>$w \sim \text{LogNormal}(0; \sigma = 1,35) \times \text{Multiplier}$ | Trong nhóm sản phẩm bán đủ 12 tháng, $\ln(\text{số bán})$ có dạng gần đối xứng. Tỷ trọng bán của top 10% và top 20% sản phẩm lệch **2–3,5 điểm %** so với mẫu. Hệ số Spearman giữa giá và số bán là $0,012$, cho thấy tương quan thứ hạng thấp trong nhóm khảo sát. | H&M 2019<br>`measured` |
| **R04** | Kích thước giỏ hàng | Phân phối **Hình học (Geometric)**:<br>$P(X = x) = p(1-p)^{x-1}$ với $p = 0,296$ | Trung bình 3,38 mặt hàng/đơn. Sai lệch lớn nhất so với mẫu là **1,6 điểm %**. Hệ số tương quan giữa kích thước giỏ hàng và tổng số đơn của khách là $0,016$ trong mẫu. | H&M 2019<br>`transfer` |
| **R05** | Nhịp độ lịch & Mùa vụ | Hệ số ngày Sale: Black Friday $\times 6,39$, 3 ngày sau $\times 2,6$. Phân phối khung giờ theo Olist | Black Friday tăng gấp 5,55 lần ở H&M và 7,24 lần ở Olist so với ngày thường. Khung giờ đặt hàng có hai đỉnh rõ rệt: trưa (11h–13h) và tối (20h–22h). Các ngày trong tuần có lưu lượng tương đương. | H&M, Olist<br>`transfer` |
| **R06** | Đánh giá sao theo giao trễ | Bảng xác suất có điều kiện $P(\text{Sao} \mid \text{Mức trễ})$, tỷ lệ giao trễ tự nhiên 5,5% | Trên 43.098 đơn hàng Olist: Giao đúng hẹn có **62% chấm 5 sao** (chỉ 6,7% chấm 1 sao). Trễ 1–3 ngày tỷ lệ 5 sao giảm còn 33,6%. Trễ trên 8 ngày có tới **68,2% khách chấm 1 sao**. | Olist 2017<br>`measured` |
| **R07** | Thời gian giao hàng theo vùng | Ngày giao = Ngày lấy hàng + Thời gian hành trình theo vùng địa lý Việt Nam | Dựa trên cam kết công bố của GHTK Express từ kho TP.HCM: Nội thành TP.HCM (1–2 ngày); Nội miền Bình Dương, Cần Thơ (2–4 ngày); Hà Nội (3–4 ngày); Liên miền xa Đà Nẵng, Hải Phòng (4–6 ngày). Đơn trước 10h30 lấy trong ngày, sau 10h30 lấy ngày kế tiếp. | GHTK Express<br>`assumption có căn cứ` |

Bốn preset OLTP `100k`, `1m`, `10m`, `50m` áp dụng cùng các quy luật trên và cấu hình lần lượt 26.000, 260.000, 2.600.000 và 13.000.000 khách có mua. Các nhãn tương ứng biểu thị quy mô mục tiêu khoảng 0,1, 1, 10 và 50 triệu đơn online trong 12 tháng. Số đơn sinh ra cho từng khách do R01 xác định. Kịch bản pipeline đầu cuối dùng `100k`. Bộ sinh access log có ba preset `1m`, `10m` và `50m`. Notebook đối chiếu các giả định về giá, tỷ lệ hủy đơn, COD, trả hàng, coupon và Tết với một số số liệu công khai tại Việt Nam.

### **4.7.4. Phân tích chi tiết các quy luật duyệt web Access Log (L1 – L4)**

Để mô phỏng các phiên duyệt web có và không có đơn trực tuyến, bộ sinh nhật ký truy cập (Access Log) áp dụng 4 quy luật ước lượng từ nhóm thời trang `apparel` trong bộ dữ liệu eCommerce Behavior. Bảng dưới đây trình bày mô hình, tham số và kết quả đối chiếu với mẫu.

| Mã quy luật | Hành vi duyệt web | Mô hình & Tham số thực nghiệm | Ý nghĩa và Kết quả kiểm định EDA |
|---|---|---|---|
| **L1** | Tỷ lệ lưu lượng duyệt / mua | $r = \frac{\text{Phiên không mua}}{\text{Phiên có mua}} = 41,39$ | Trên toàn bộ sàn TMĐT tổng hợp $r = 13,6$; nhưng riêng phân khúc thời trang `apparel`, tỷ lệ này ổn định ở mức $r = 41,39$ (khoảng tin cậy 31–52). Điều này phản ánh đặc thù ngành thời trang: người dùng xem lướt nhiều lần trước khi quyết định mua. |
| **L2** | Số lượt xem mỗi phiên | Phiên có mua: Phân phối Hình học ($p = 0,1044$)<br>Phiên không mua: Phân phối Log-series ($\theta = 0,9239$) | Khách có mua hàng duyệt trung bình ~9,5 sản phẩm trước khi checkout. Ngược lại, khách không mua tuân theo Log-series với sai số chỉ **1,3 điểm %**, phần lớn chỉ xem 1–2 sản phẩm rồi thoát trang (bounce rate cao). |
| **L3** | Nhịp độ giữa các request | Phân phối **Log-Normal**:<br>Median $= 36,2$ giây, $\sigma = 0,938$ | Đo lường khoảng cách thời gian giữa hai sự kiện liên tiếp của cùng một phiên. Mô hình Log-Normal khớp sát thực nghiệm với sai lệch tối đa chỉ **4,4 điểm %**. |
| **L4** | Chuyển đổi trong ngày Sale | Hệ số chuyển đổi ngày hội mua sắm:<br>$r_{\text{sale}} = r \times 0,35 = 14,44$ | Vào ngày Sale lớn (đo trên ngày 17/11/2019), tỷ lệ $r$ giảm mạnh từ 45,9 ngày thường xuống 16,2. Khách hàng truy cập vào ngày sale có chủ đích mua hàng rõ rệt, thúc đẩy tỷ lệ chuyển đổi (*conversion rate*) tăng gấp **2,8 lần**. |

Phễu giỏ hàng được mô hình hóa theo giả định vì nguồn ghi thiếu sự kiện giỏ và kết quả hiệu chỉnh thiếu ổn định giữa các khối ngày. Phạm vi mô phỏng giới hạn ở từng phiên riêng lẻ. Lệnh `datagen logs` sinh log mùa khuyến mại 01/11–15/12/2025 theo hợp đồng v1.1.0, với quy mô dự kiến khoảng 45 triệu yêu cầu ở preset `1m`. Mỗi đơn online tương ứng với một phiên kết thúc bằng `checkout_submit` có `order_number`.

### **4.7.5. Hiện thực hóa các quy luật vào Bộ sinh dữ liệu `datagen`**

Các quy luật trên được hiện thực trong gói Python `data-generator`, có mã nguồn tại `generator/src/datagen/`. Phần dưới đây trình bày cấu trúc mô-đun và quy trình đối soát của bộ sinh qua giao diện dòng lệnh `datagen`.

1. **Kiến trúc module hóa chặt chẽ:**
   * `distributions.py`: Định nghĩa các hàm phân phối xác suất giải tích (Log-series, Log-Normal, Geometric, Exponential co cụm) và kỳ vọng toán học chia sẻ chung giữa quá trình sinh và quá trình kiểm chứng.
   * `randomness.py`: Quản lý các dòng số ngẫu nhiên độc lập được dẫn xuất từ hạt giống duy nhất (`seed: 20260724`), đảm bảo khả năng tái lập 100% kết quả giữa các lần chạy.
   * `presets.py`: Kiểm thực cấu hình YAML theo schema nghiêm ngặt (`schema_version: 3`), hỗ trợ 4 mức quy mô: `100k`, `1m`, `10m`, `50m` đơn hàng.
   * `postgres.py`: Tối ưu hóa I/O cơ sở dữ liệu. Để nạp hàng chục triệu bản ghi trong thời gian ngắn mà không làm nghẽn bộ nhớ, quy trình nạp thực hiện:
     - Tạm thời gỡ bỏ (*DROP*) các khóa ngoại, ràng buộc UNIQUE và chỉ mục thứ cấp của các bảng được nạp trước batch đầu tiên.
     - Sử dụng lệnh `COPY` truyền dữ liệu theo từng khối (batch) trực tiếp vào PostgreSQL trong một transaction duy nhất.
     - Tái tạo chỉ mục, ràng buộc và đồng bộ sequence trước khi commit. Chạy `ANALYZE` sau commit.
2. **Quy trình kiểm chứng đối soát 22 tiêu chí tự động (`datagen verify`):**
   Chạy `make generate-verify PRESET=100k` sau khi nạp preset `100k`. Lệnh kiểm tra 22 tiêu chí trong `generator/src/datagen/verify/report.py`. Dùng đúng preset đã nạp khi đối chiếu các ngưỡng:
   * *Sổ cái kho*: Số dư tại kho tổng và cửa hàng phải bằng chính xác tổng phát sinh trên sổ cái; không có vị trí nào bị âm tồn ở bất kỳ thời điểm nào; mọi dòng biến động phải gắn với chứng từ hợp lệ.
   * *Quy luật mua sắm*: Kiểm tra số đơn trung bình trên mỗi khách (R01), khoảng cách giữa 2 đơn (R02), tỷ trọng sản lượng của top 10% sản phẩm (R03), số mặt hàng mỗi đơn (R04), tỷ lệ đơn ngày sale so với ngày thường (R05), tỷ lệ đánh giá 5 sao khi giao đúng hạn (R06).
   * *Chính sách nghiệp vụ*: Kiểm tra tỷ lệ thanh toán COD, tỷ lệ hủy đơn, tỷ lệ giao hàng thất bại, tỷ lệ đổi hàng và tỷ lệ sử dụng mã giảm giá.
   * Các lần kiểm chứng đã ghi nhận với preset `1m` và `10m` đạt **22/22**. Lần demo `100k` ngày 22/11/2026 đạt **20/22**, gồm cả bốn kiểm tra sổ cái. R03 đo tỷ trọng nhóm sản phẩm bán chạy là 60,88% so với 52,73% (ngưỡng 8 điểm phần trăm). R05 đo hệ số Black Friday là 7,226 so với 6,390 (ngưỡng sai lệch tương đối 12%). Kết quả được ghi riêng theo từng lần chạy và từng preset.

### **4.7.6. Ý nghĩa đối với việc Phân tích và Quản trị trên Data Lakehouse**

Việc sinh dữ liệu dựa trên nền tảng EDA thực nghiệm mang lại giá trị cốt lõi cho nền tảng Lakehouse:
* **Tính chân thực của chỉ số phân tích:** Khi chạy dbt để xây dựng các mô hình tầng Gold, `mart_customer_value` tổng hợp doanh thu thuần tích lũy từ các đơn đã ghi nhận; `mart_customer_cohort_monthly` đo tỷ lệ khách hoạt động theo tháng mua đầu. Hai chỉ số mô tả lịch sử mua hàng trong dữ liệu mô phỏng.
* **Độ biến thiên doanh thu:** `mart_sales_daily` và `mart_orders_daily` thể hiện các đỉnh theo lịch mô phỏng như Black Friday, ngày đôi và Tết, tạo dữ liệu kiểm tra số liệu mart theo ngày sau khi dbt dựng lại.
* **Cơ sở phân tích tồn kho:** `fact_inventory_daily` và các mart tồn kho cung cấp lịch sử số lượng, giá trị tồn, cảnh báo hết hàng và số ngày đủ bán.
* **Phễu chuyển đổi tiếp thị:** Tệp log mô phỏng phân biệt phiên duyệt và phiên có đặt đơn. Đây là đầu vào dự kiến cho luồng phân tích access log ở mục 4.8.3.

## **4.8. Đánh giá kết quả, giới hạn hệ thống và hướng phát triển**

### **4.8.1. Đánh giá kết quả đạt được của đề tài**

Phần này tách sản phẩm đã triển khai khỏi bằng chứng kiểm chứng. Demo đầu cuối, đối soát KPI và kiểm thử từng phân hệ dùng các bộ dữ liệu hoặc mốc mã khác nhau; không cộng gộp chúng thành một kết quả kiểm thử duy nhất và không dùng kết quả trên dữ liệu mô phỏng để suy ra năng lực vận hành sản xuất.

* **Hệ thống nguồn**: API FastAPI đầy đủ nghiệp vụ mua online, POS, kho, giao vận, đổi trả trên PostgreSQL 28 bảng; Console Streamlit mô phỏng mua hàng qua API thật.
* **Lakehouse**: Medallion bốn tầng trên Iceberg, MinIO, Polaris; 19 bảng nguồn; Gold 7 dimension, 6 fact, 14 mart, 2 seed bằng dbt trên Trino.
* **Kịch bản chạy lại pipeline ở phiên bản thử nghiệm trước**, ghi nhận trên preset `100k` bằng số dòng và checksum các cột nghiệp vụ. Bản tổng hợp lịch sử chưa gắn mã phiên bản và log cho từng ca:
  * chạy lại init cho cùng kết quả;
  * Clear rồi chạy lại một lần incremental cho cùng kết quả;
  * một lần chạy hỏng (Trino dừng) rồi lần sau bằng dựng lại toàn bộ;
  * backfill ba ngày bằng dựng lại toàn bộ;
  * incremental cộng sync bằng init trên toàn bộ 67 bảng.
* **Đồng bộ nguồn**, kiểm chứng trên `100k`:
  * dòng bị xoá được đánh dấu qua mọi tầng; dòng khôi phục sống lại;
  * purge để lại 0 dòng đã đánh dấu, mart không đổi, chạy purge lần hai không làm gì;
  * cột chưa duyệt: incremental vẫn xanh, sync báo lỗi rõ, Lakehouse không đổi;
  * cột đã duyệt: nạp lại đủ 28.610 dòng khách hàng; kiểu `integer` → `bigint` được nới; cột bị bỏ làm incremental dừng rõ, sửa theo thông báo thì chạy tiếp.
* **Quản trị quyền tự vận hành**: principal Polaris riêng cho từng workload, credential lưu trữ tạm theo bảng, Trino tách đọc/ghi, Console quản trị có audit.
* **Lần demo đầu cuối ngày 22/11/2026**: preset `100k` có 116.990 đơn (101.730 online, 15.260 POS) từ ngày 02/07/2025 đến 30/06/2026. DAG init thành công, năm kiểm tra SQL xuyên bảng Gold đạt và dashboard doanh thu phiên bản tám biểu đồ đã hiển thị dữ liệu.
* **Bản BI hiện tại**: số liệu `1m` đối soát trên Trino ở mục 4.6.2. Repo định nghĩa 8 dashboard, 67 biểu đồ và 24 định nghĩa dataset (28 phiên bản dataset gắn với dashboard; 14 mart OLTP Gold cho dashboard nghiệp vụ cùng lớp Lakehouse/Bronze cho Platform Ops), giao diện D&K Preset Teal, bố cục theo tab và bộ lọc tích hợp, kèm phân quyền RBAC theo vai trò (bao gồm `bi_system_admin`) và RLS theo cửa hàng (`store_key`). Kết quả demo ngày 22/11 áp dụng cho dashboard doanh thu của phiên bản tại thời điểm đó.
* **Thử nghiệm retry có hồ sơ lưu**: lần thử ngày 20/11/2026 trên môi trường Compose cô lập so sánh `e4221ae` với `77c9046`. Bộ dữ liệu thử có 6.282 đơn ban đầu và 6.283 đơn sau cập nhật. Lần incremental hoàn tất sau hai lần thử. Lần nạp rỗng ghi nhận 0 dòng nguồn và 0 lần merge, với số đơn và doanh thu thuần giữ nguyên. Các kết quả này thuộc bộ dữ liệu thử của lần đo ngày 20/11.

**Bảng 4.2. Kết quả kiểm tra ngày 02/12/2026 trên mốc mã ứng dụng `70dff05`**

| Phạm vi | Cách kiểm tra | Kết quả |
|---|---|---|
| Airflow, staging và đồng bộ | Chạy bộ `unittest` trong image Airflow, gồm tuần tự DAG, thay staging khi chạy lại, đồng bộ xóa/khôi phục và thay đổi cột. | 122/122 đạt. |
| Quyền dashboard và cửa hàng | Chạy `test_role_access`, gồm cấu hình RBAC, khóa phạm vi cửa hàng, cấp/chuyển/thu hồi quyền trên dữ liệu kiểm thử. | 8/8 đạt. Phạm vi xác minh là logic phân quyền và dữ liệu kiểm thử. |
| Toàn bộ bộ kiểm thử Superset cục bộ | Chạy discovery trong `infrastructure/superset/tests`. | 23/26 đạt. Hai kiểm tra lệch kỳ vọng về phạm vi bộ lọc của dashboard điều hành, một kiểm tra lệch biểu thức nhãn điểm bán. |
| KPI trên dữ liệu Gold đang lưu | Chạy câu SQL ở mục 4.6.2 qua tài khoản `analytics_reader`. | Khớp 8 chỉ số trong Bảng 4.1. |

Data test dbt chạy trong nhóm Gold; các phép kiểm nghiệp vụ liên bảng tại đây ở mức cảnh báo như mô tả tại mục 4.5.5. CI kiểm tra cấu hình Compose, biên dịch mã Airflow và chạy Ruff. Kết quả trong Bảng 4.2 là kết quả kiểm thử đã ghi nhận tại mốc mã nêu trên, không phải kết quả của CI.

### **4.8.2. Các giới hạn hiện tại của hệ thống**

* Luồng access log vào Lakehouse (`bronze.web_events`, `silver.web_events`, `mart_web_funnel_daily`) mới có thiết kế, được để lại làm hướng phát triển. API phát v1.0.0 ra stdout và generator xuất tệp v1.1.0.
* Tám dashboard dùng chung tài khoản kết nối Trino `analytics_reader` ở tầng engine; phân quyền xem dashboard (`DASHBOARD_RBAC`) và lọc dòng theo cửa hàng (`store_key`) được thực thi ở tầng ứng dụng Superset (`access_sync.py`).
* Đồng bộ nguồn dựa trên đối chiếu khóa định kỳ: `_deleted_at` là lúc phát hiện chứ không phải lúc xoá thật; lần sửa dòng mà nạp gia tăng bỏ sót (giao dịch commit sau khi cửa sổ đã đóng) chưa được bắt.
* Duyệt một cột mới làm nạp lại cả bảng; một cột chưa duyệt ở một bảng làm hoãn đồng bộ xoá của mọi bảng cho tới khi được duyệt.
* Khi dùng mốc lịch sử `SUPERSET_HISTORY_END` cho demo, cần cập nhật ngày mốc nếu đổi khoảng sinh dữ liệu. Generator bổ sung hàng trước tháng để giữ số dư không âm. Preset hiện tại chưa chủ đích tạo tình huống hết hàng kéo dài để kiểm chứng cảnh báo tồn kho.
* Dữ liệu sinh dùng quy luật đo trên dữ liệu nước ngoài và các giả định có ghi rõ; chưa khẳng định đại diện cho thị trường Việt Nam.
* Hệ thống chạy trên một máy bằng Docker Compose; chưa có phân cụm, HA, sao lưu/khôi phục đồng bộ nhiều hệ thống.

### **4.8.3. Hướng nghiên cứu và phát triển trong tương lai**

* **Hướng phát triển chính: luồng access log streaming** ([thiết kế](ACCESS_LOG_DESIGN.md)):
  * nâng API lên hợp đồng v1.1.0, ghi mã phiên và gắn mã đơn vào sự kiện checkout thành công;
  * nạp sự kiện thô vào `bronze.web_events` bằng streaming (Kafka nhận sự kiện, Flink ghi theo checkpoint), song song với đường nạp file log lịch sử;
  * `silver.web_events` kiểm hợp đồng và bỏ trùng theo `request.id`; `mart_web_funnel_daily` đếm phiên ở mỗi bước phễu và khớp đơn với `fact_order`;
  * trình diễn bằng kịch bản truy cập liên tục trên Console.
* Bổ sung chỉ tiêu (target) và ngưỡng cảnh báo cho thẻ KPI; sinh thêm tình huống hết hàng và đứt hàng để kiểm chứng các chỉ số tồn kho.
* CDC theo WAL (Debezium) để bắt thay đổi và xoá gần thời gian thực khi quy mô hoặc yêu cầu độ trễ tăng.
* Triển khai trên Kubernetes với HA cho Trino và Polaris, cùng quy trình sao lưu và khôi phục.
* Ứng dụng học máy trên Lakehouse: gợi ý sản phẩm, dự báo nhu cầu tồn kho theo mùa, phát hiện gian lận thanh toán.

---

# **KẾT LUẬN**

Đề tài đã triển khai một luồng phân tích giao dịch từ PostgreSQL đến dashboard Superset. FastAPI và bộ sinh dữ liệu tạo nguồn đầu vào; Airflow nạp theo lô và điều phối kiểm tra; Iceberg lưu các tầng dữ liệu; dbt và Trino dựng, truy vấn các mô hình Silver và Gold. Việc tách nguồn giao dịch, lớp phân tích và quyền truy cập giúp truy lại chỉ số về quy tắc tính và dữ liệu nguồn thay vì chỉ đối chiếu bằng hình ảnh dashboard.

Bằng chứng được ghi theo phạm vi của từng lần chạy. Demo `100k` xác nhận đường đi đầu cuối ở phiên bản tại thời điểm demo. Phép đối soát trên dữ liệu `1m` xác nhận tám KPI đã chọn tại mốc báo cáo; các bộ kiểm thử ở mục 4.8.1 ghi cả ca đạt lẫn ca lệch kỳ vọng. Các kết quả này không chứng minh mọi biểu đồ, mọi cỡ dữ liệu hay mọi chế độ vận hành đều đã được kiểm chứng.

Trong phạm vi đề tài, nền tảng hiện phục vụ xử lý giao dịch theo lô và triển khai trên một máy. Hướng mở rộng trực tiếp là đưa access log vào Lakehouse và đối chiếu phễu theo phiên với đơn online. Khi cần giảm độ trễ đồng bộ hoặc nâng khả năng phục hồi, cần đánh giá cơ chế thu nhận thay đổi và quy trình sao lưu, khôi phục bằng các phép thử riêng.

---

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
[11] https://ghtk.vn/dich-vu-giao-hang/bang-gia-dich-vu-ghtk — Giao Hàng Tiết Kiệm. Bảng giá dịch vụ giao hàng.
