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

<a id="chuong-3"></a>

# **CHƯƠNG 3. PHÂN TÍCH VÀ THIẾT KẾ HỆ THỐNG**

<a id="muc-3-1"></a>

## **3.1. Phân tích yêu cầu hệ thống**

<a id="muc-3-1-1"></a>

### **3.1.1. Bối cảnh và phát biểu bài toán**

D&K mô phỏng một nhà bán lẻ thời trang tại Việt Nam, nhận đơn trực tuyến và bán tại quầy. Hai kênh dùng chung danh mục nhưng xuất hàng từ các vị trí khác nhau: đơn online trừ tồn kho trung tâm, giao dịch POS trừ tồn chi nhánh. Một sản phẩm có nhiều biến thể theo màu và kích cỡ; vì vậy, tồn của sản phẩm không đủ để kết luận còn hàng đúng SKU tại nơi bán. Tương tự, một đơn đặt chưa chắc tạo doanh thu: đơn có thể bị hủy, giao thất bại hoặc được hoàn tiền sau khi đã ghi nhận.

Bài toán có hai phần liên quan nhưng khác mục đích. Nguồn giao dịch phải ghi nhất quán đơn, thanh toán, trạng thái và biến động kho. Nền tảng phân tích phải chuyển các dữ kiện đó thành chỉ số theo thời gian, kênh, cửa hàng và sản phẩm mà không truy vấn báo cáo trực tiếp lên nguồn. Chẳng hạn, ngày đặt dùng để đo nhu cầu; ngày đơn vừa hoàn tất vừa thu tiền dùng để ghi nhận doanh thu; ngày hoàn tiền dùng để ghi nhận khoản giảm trừ. Thiết kế tách các mốc này để cùng một đơn được diễn giải đúng trong từng báo cáo.

<a id="muc-3-1-2"></a>

### **3.1.2. Tác nhân và phạm vi hệ thống**

<a id="bang-3-1"></a>

*Bảng 3.1. Tác nhân và phạm vi trách nhiệm*

| Tác nhân | Trách nhiệm và giới hạn |
|---|---|
| Khách mua online | Duyệt danh mục công khai; sau đăng nhập có thể quản lý giỏ, đặt hàng và thao tác trên đơn của mình. |
| Nhân sự điểm bán, quản lý cửa hàng | Bán tại quầy trong phạm vi được phép; quản lý cửa hàng có thể xem, điều chỉnh tồn và xử lý đơn thuộc chi nhánh được giao theo quyền API. |
| Quản lý kho, marketing, quản trị viên nghiệp vụ | Quản lý kho phụ trách hàng hóa và nhập kho; marketing quản lý coupon và kiểm duyệt đánh giá; quản trị viên nghiệp vụ xử lý giao vận, đổi trả và tài khoản theo chức năng được cấp. |
| Kỹ sư dữ liệu và quản trị nền tảng | Kỹ sư chạy mô phỏng, theo dõi lô và đồng bộ nguồn; quản trị nền tảng dùng tài khoản bootstrap để quản trị Polaris và cấp thông tin xác thực cho tiến trình dịch vụ. |
| Người xem BI | Xem báo cáo được cấp theo vai trò; quản lý cửa hàng chỉ đọc dữ liệu chi nhánh của mình trên báo cáo dành cho cửa hàng. |

Một người có thể đảm nhận nhiều nhiệm vụ, nhưng tài khoản ứng dụng, principal của dịch vụ và tài khoản BI không thay thế nhau. Nhân viên giao hàng là thực thể được gán cho vận đơn, không có kênh đăng nhập riêng. Phạm vi đồ án gồm API nghiệp vụ, Console mô phỏng và quản trị quyền, pipeline OLTP theo lô và BI. Thanh toán được ghi nhận nội bộ để mô phỏng; chưa có tích hợp xác nhận từ ngân hàng, cổng thanh toán hoặc hãng vận chuyển.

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

Giao dịch ghi nhiều bảng phải toàn vẹn: lỗi giữa khi tạo đơn và trừ tồn không được để lại nửa giao dịch. Với những thao tác quy định khóa chống lặp, yêu cầu gửi lại hợp lệ không được tạo thêm giao dịch. Sau khi kết quả ghi không xác định, cần đọc lại trạng thái trước khi gửi lại; không mặc định lần trước đã thất bại.

Luồng phân tích cần chạy lại theo bảng, model và kỳ; số liệu công bố phải có mốc ngày nghiệp vụ theo giờ Việt Nam và phân biệt với thời điểm nạp. Thiết kế dùng lịch hằng ngày, không cam kết nhìn thấy giao dịch tức thì. Mỗi dịch vụ chỉ được thực hiện thao tác thuộc trách nhiệm của nó; thông tin xác thực không đưa vào nhật ký, dữ liệu cá nhân không cần cho phân tích bị loại khỏi bản trích. Môi trường thiết kế là triển khai cục bộ bằng Docker Compose; tính sẵn sàng cao và khả năng chịu tải sản xuất không phải tiêu chí đã chứng minh.

<a id="muc-3-2"></a>

## **3.2. Phân tích chức năng và quy trình nghiệp vụ**

<a id="muc-3-2-1"></a>

### **3.2.1. Sơ đồ use case tổng quát**

Sơ đồ phân biệt người tạo giao dịch, người vận hành dữ liệu và người dùng báo cáo. Console thực thi kịch bản qua API như một client; nó không có đường ghi tắt vào cơ sở dữ liệu. Người xem BI đi qua một đường đọc khác và không làm thay đổi đơn hay tồn kho.

<a id="hinh-3-1"></a>

![Use case tổng quát](../assets/report/uc-overview.svg)

*Hình 3.1. Phạm vi chức năng theo nhóm tác nhân của hệ thống D&K.*

#### Đặc tả tổng quát theo mục tiêu

Hình 3.1 gom các ca sử dụng theo kết quả mà tác nhân cần đạt. Bảng dưới đây đặc tả ở mức toàn hệ thống; các mục sau trình bày luồng và ngoại lệ chi tiết ngay dưới sơ đồ phân hệ tương ứng.

<a id="bang-3-3"></a>

*Bảng 3.3. Đặc tả các ca sử dụng tổng quát*

| Ca sử dụng tổng quát | Tác nhân và tiền điều kiện | Luồng chính và kết quả | Ngoại lệ hoặc giới hạn | Ca chi tiết |
|---|---|---|---|---|
| Mua hàng trực tuyến | Khách có biến thể cần mua; phải đăng nhập trước khi dùng giỏ và đặt hàng. | Duyệt hàng → cập nhật giỏ → xác nhận đặt; nhận mã đơn và có thể theo dõi đơn. | Hết tồn, sai giá hoặc coupon không hợp lệ thì kiểm tra lại báo giá; không ghi đơn dở dang. | UC-01–UC-04 |
| Bán hàng tại quầy | Quản lý cửa hàng hoặc nhân sự có quyền tại điểm bán. | Chọn hàng, kiểm tồn ở quầy và ghi thanh toán; đơn POS hoàn tất tại chi nhánh. | Sai chi nhánh hoặc thiếu tồn thì từ chối ghi. | UC-07 |
| Quản lý tồn kho | Quản lý kho, quản lý cửa hàng hoặc quản trị viên, theo quyền của từng thao tác. | Nhập, điều chỉnh hoặc bổ sung hàng; số dư và sổ biến động thay đổi ở đúng vị trí. | Không điều chỉnh ngoài phạm vi, không chuyển quá số tồn ở kho nguồn. | UC-08, UC-15 |
| Xử lý đơn hàng và đổi trả | Quản trị viên nghiệp vụ; đơn hay yêu cầu trả ở trạng thái phù hợp. | Xử lý vận đơn hoặc tiếp nhận, kiểm định hàng trả; ghi trạng thái và khoản hoàn nếu đủ điều kiện. | Không bỏ qua bước nghiệp vụ; không hoàn theo lượng không đạt kiểm định. | UC-06, UC-09, UC-10 |
| Quản lý tài khoản khách hàng | Quản trị viên nghiệp vụ; tài khoản đích tồn tại. | Tra cứu, cập nhật trạng thái hoặc khôi phục quyền COD; đọc lại kết quả ở nguồn. | Thiếu quyền hoặc thao tác không hợp lệ thì không thay đổi tài khoản. | UC-13 |
| Mô phỏng giao dịch nghiệp vụ | Kỹ sư dữ liệu đã chuẩn bị dữ liệu và tài khoản thử. | Chạy kịch bản qua API; đọc kết quả và trạng thái nguồn theo từng bước. | Lỗi giữa chừng không tự hoàn tác các bước đã ghi. | UC-12 |
| Nạp và xử lý dữ liệu | Kỹ sư dữ liệu; kết nối nguồn và quyền Lakehouse sẵn sàng. | Khởi tạo, nạp định kỳ, đồng bộ; kiểm tra bảng hoặc kỳ trước khi xác nhận kết quả. | Xử lý sai lệch từ bước gặp lỗi; xóa cứng là thao tác riêng, không tự chạy theo lịch nạp. | UC-16–UC-21 |
| Quản lý quyền truy cập dữ liệu | Quản trị nền tảng có phiên bootstrap. | Tra cứu và thay đổi quyền hoặc cấp thông tin xác thực; đọc lại trạng thái và nhật ký. | Gán quyền ở catalog và cấp thông tin xác thực cho workload là hai việc riêng. | UC-22–UC-26 |
| Xem báo cáo phân tích | Người xem có tài khoản BI và vai trò phù hợp. | Mở dashboard, chọn phạm vi báo cáo và đọc chỉ tiêu trên dữ liệu đã công bố. | Bộ lọc không mở rộng quyền; truy vấn lỗi không phải giá trị 0. | UC-27 |

<a id="muc-3-2-2"></a>

### **3.2.2. Phân hệ nguồn giao dịch**

Khách chọn biến thể, đưa vào giỏ và xem báo giá. Khi đặt, API kiểm tra lại giỏ, tồn, khả năng bán, điều kiện coupon và phương thức thanh toán. Luồng COD tạo đơn đã xác nhận nhưng chưa thu tiền; thu COD được ghi khi hoàn tất đơn đã giao. VietQR mô phỏng ghi thành công ngay trong hệ thống. Khi không đủ tồn hoặc coupon không hợp lệ, API từ chối đặt thay vì tạo một đơn thiếu dữ kiện. Đơn POS đủ điều kiện hoàn tất tại quầy, gắn cửa hàng và nhân sự bán; khách vãng lai không bắt buộc có tài khoản thành viên.

Quản trị viên điều phối giao hàng và ghi kết quả từng lần thử. Hai lần giao thất bại đầu chưa đóng đơn; lần thứ ba kết thúc luồng thất bại và hoàn tồn theo nghiệp vụ. Hủy ở trạng thái cho phép trả hàng về tồn, giải phóng lượt coupon nếu có và chỉ hoàn tiền nếu đã thu. Khách chỉ yêu cầu trả hàng trên đơn của mình đã giao hoặc hoàn tất, trong cửa sổ bảy ngày và không vượt số lượng còn có thể trả. Sau khi duyệt và nhận hàng, quản trị viên kiểm định; chỉ lượng đạt mới được hoàn kho và làm căn cứ tính tiền hoàn. Lược đồ chứa loại đổi, nhưng luồng khách tự tạo hiện xử lý trả hàng hoàn tiền, không có thao tác đổi màu hoặc kích cỡ trọn vẹn.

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
| **Luồng chính** | 1) Khách gửi thông tin đăng ký hoặc thông tin đăng nhập.<br>2) Hệ thống chuẩn hóa email, kiểm tra dữ liệu rồi tạo tài khoản khách mới hoặc xác thực tài khoản hiện có.<br>3) Hệ thống thiết lập phiên đăng nhập. |
| **Luồng thay thế, ngoại lệ** | Email trùng thì không tạo tài khoản mới; thông tin xác thực sai hoặc tài khoản không còn hoạt động thì không cấp phiên. |
| **Hậu điều kiện** | Khách có phiên hợp lệ để thao tác trên tài nguyên thuộc mình. |

##### UC-02. Duyệt sản phẩm, quản lý giỏ hàng

<a id="bang-3-5"></a>

*Bảng 3.5. Đặc tả UC-02. Duyệt sản phẩm, quản lý giỏ hàng*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách hàng. Có thể duyệt danh mục khi chưa đăng nhập; đọc hoặc đổi giỏ cần đăng nhập. |
| **Luồng chính** | 1) Khách tìm hoặc lọc sản phẩm rồi mở chi tiết.<br>2) Khách chọn biến thể và số lượng cần thêm, đổi hoặc xóa.<br>3) Hệ thống kiểm tra biến thể và trả giỏ đã cập nhật. |
| **Luồng thay thế, ngoại lệ** | Biến thể không hợp lệ hoặc số lượng không đáp ứng điều kiện thì không cập nhật dòng giỏ. Thêm vào giỏ không giữ chỗ tồn kho. |
| **Hậu điều kiện** | Giỏ lưu các lựa chọn hiện tại, chưa phát sinh đơn hay thanh toán. |

##### UC-03. Đặt hàng trực tuyến

<a id="bang-3-6"></a>

*Bảng 3.6. Đặc tả UC-03. Đặt hàng trực tuyến*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách đã đăng nhập, có giỏ không rỗng và cung cấp thông tin giao hàng, phương thức thanh toán. |
| **Luồng chính** | 1) Khách xem báo giá và chọn coupon nếu có.<br>2) Khi xác nhận, hệ thống kiểm tra lại biến thể, tồn, giá, coupon và điều kiện thanh toán.<br>3) Hệ thống ghi đơn, dòng hàng, thanh toán, lịch sử trạng thái và biến động tồn rồi trả mã đơn. |
| **Luồng thay thế, ngoại lệ** | COD ghi thanh toán chờ; VietQR mô phỏng ghi nhận thanh toán nội bộ. Thiếu tồn, coupon hết hiệu lực hoặc yêu cầu không hợp lệ thì không tạo đơn dở dang. Gửi lại hợp lệ với cùng khóa chống lặp không tạo đơn thứ hai. |
| **Hậu điều kiện** | Đơn tra cứu được theo mã; số lượng và tiền có bản ghi đối chiếu ở nguồn. |

##### UC-04. Theo dõi và quản lý đơn đã đặt

<a id="bang-3-7"></a>

*Bảng 3.7. Đặc tả UC-04. Theo dõi và quản lý đơn đã đặt*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách đã đăng nhập và là chủ đơn. |
| **Luồng chính** | 1) Khách mở danh sách rồi chọn một đơn.<br>2) Hệ thống trả chi tiết và trạng thái hiện tại.<br>3) Nếu cần, khách gửi yêu cầu hủy hoặc xác nhận hoàn tất; hệ thống chỉ chấp nhận nếu trạng thái cho phép và ghi chuyển trạng thái. |
| **Luồng thay thế, ngoại lệ** | Không trả chi tiết đơn của người khác. Không hủy hoặc hoàn tất bằng cách bỏ qua bước nghiệp vụ. Với đơn được hủy, xử lý hoàn tồn, lượt coupon và khoản tiền đã thu theo dữ kiện của đơn. |
| **Hậu điều kiện** | Chi tiết phản ánh trạng thái đã lưu; chỉ thao tác chuyển trạng thái thành công mới thay đổi dữ liệu. |

##### UC-05. Đánh giá sản phẩm

<a id="bang-3-8"></a>

*Bảng 3.8. Đặc tả UC-05. Đánh giá sản phẩm*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách sở hữu đơn đã hoàn tất; dòng hàng chưa được đánh giá. |
| **Luồng chính** | 1) Khách chọn dòng hàng, nhập số sao và nội dung nếu có.<br>2) Hệ thống kiểm tra quyền sở hữu, trạng thái đơn và dòng hàng.<br>3) Hệ thống ghi đánh giá gắn với dòng hàng và sản phẩm. |
| **Luồng thay thế, ngoại lệ** | Đơn chưa hoàn tất, dòng không thuộc đơn hoặc đã có đánh giá thì không tạo đánh giá mới. |
| **Hậu điều kiện** | Có một đánh giá cho dòng hàng; đánh giá được công khai theo trạng thái duyệt hiện tại. |

##### UC-06. Yêu cầu đổi trả

<a id="bang-3-9"></a>

*Bảng 3.9. Đặc tả UC-06. Yêu cầu đổi trả*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Khách sở hữu đơn đã giao hoặc hoàn tất, còn trong thời hạn bảy ngày và còn lượng hàng đủ điều kiện trả. |
| **Luồng chính** | 1) Khách chọn dòng, số lượng và lý do.<br>2) Hệ thống đối chiếu thời hạn và lượng có thể trả.<br>3) Hệ thống ghi yêu cầu và trả mã để khách theo dõi. |
| **Luồng thay thế, ngoại lệ** | Quá hạn hoặc vượt lượng được trả thì từ chối. Khách chỉ hủy yêu cầu ở trạng thái còn cho phép. Chức năng khách tự gửi hiện là trả hàng hoàn tiền, chưa bao gồm một quy trình đổi màu hoặc kích cỡ. |
| **Hậu điều kiện** | Có yêu cầu chờ xử lý; chưa phát sinh hoàn tồn hoặc hoàn tiền khi mới gửi. |

##### UC-07. Bán hàng tại quầy

<a id="bang-3-10"></a>

*Bảng 3.10. Đặc tả UC-07. Bán hàng tại quầy*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản lý cửa hàng hoặc nhân sự có quyền POS tại điểm bán. Phạm vi cửa hàng được kiểm tra riêng bên cạnh quyền truy cập POS. |
| **Luồng chính** | 1) Chọn cửa hàng và dò sản phẩm còn bán tại đó.<br>2) Nhập biến thể, số lượng, thông tin thanh toán và khách hàng nếu có.<br>3) Hệ thống kiểm tra tồn tại cửa hàng, ghi giao dịch hoàn tất và các biến động tồn tại quầy. |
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
| **Luồng chính** | 1) Quản trị viên mở chi tiết đơn.<br>2) Xác nhận nếu đơn còn chờ, xuất giao và gán thông tin giao phù hợp.<br>3) Ghi kết quả giao; hệ thống cập nhật vận đơn, lần giao và lịch sử đơn. |
| **Luồng thay thế, ngoại lệ** | Với lần giao thất bại thứ nhất hoặc thứ hai, đơn còn có thể được giao tiếp; lần thứ ba kết thúc luồng thất bại và hoàn tồn. Lệnh trái trạng thái bị từ chối; việc hủy đơn tuân theo điều kiện hủy. |
| **Hậu điều kiện** | Trạng thái và lịch sử vận đơn truy xuất được. Giao thành công không đồng nghĩa COD đã được ghi thu trước bước hoàn tất đơn. |

##### UC-10. Duyệt đổi trả, hoàn tiền

<a id="bang-3-13"></a>

*Bảng 3.13. Đặc tả UC-10. Duyệt đổi trả, hoàn tiền*

| Thành phần | Đặc tả |
|---|---|
| **Tác nhân và tiền điều kiện** | Quản trị viên nghiệp vụ; có yêu cầu trả hàng ở trạng thái phù hợp. |
| **Luồng chính** | 1) Xem các dòng và duyệt yêu cầu.<br>2) Xác nhận đã nhận hàng.<br>3) Kiểm định từng dòng; hệ thống dùng lượng đạt để hoàn kho và tính phần tiền hoàn. |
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

Kỹ sư nạp ban đầu khi chưa có Lakehouse hoặc khi cần dựng lại từ nguồn. Hai luồng hằng ngày bắt đầu lúc 03:00 theo giờ Việt Nam: chụp lại danh mục và đọc giao dịch theo cửa sổ gia tăng. Khâu Gold của luồng gia tăng đợi luồng danh mục cùng kỳ hoàn thành; sau khi luồng gia tăng thành công, sự kiện Asset kích hoạt đồng bộ lược đồ và khóa nguồn theo cơ chế điều phối của Airflow [4]. Khi chạy bù nhiều kỳ, tạm dừng đồng bộ để tránh tiến trình khác thay staging trong lúc đang đọc; đồng bộ sau khi bắt kịp. Xóa cứng là thao tác riêng do người vận hành chủ động chạy khi các luồng ghi liên quan đã dừng.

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

Quản trị viên bootstrap tra cứu, tạo và quản lý principal, role, catalog; gán hoặc gỡ liên kết rồi cấp principal riêng cho Airflow, Trino đọc và Trino ghi. Một principal còn được cấp cho dịch vụ không thể bị xóa qua Console. Nếu có lỗi hoặc thay đổi đồng thời, người vận hành tải lại trạng thái trước khi thử tiếp. Gỡ cấp trên Console chỉ gỡ thông tin xác thực đã xuất cho dịch vụ; nếu muốn thu hồi quyền tại catalog, phải xử lý cả liên kết và thông tin xác thực đang có hiệu lực bên Polaris.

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

Người dùng đăng nhập Superset, mở dashboard được cấp, chọn khoảng ngày hoặc bộ lọc phù hợp rồi xem kết quả truy vấn Trino. Quyền xem dashboard khác với phạm vi dòng: điều kiện giới hạn chi nhánh đến từ vai trò, không đến từ giá trị người dùng tự chọn trên bộ lọc. Dashboard nghiệp vụ đọc dữ liệu Gold; báo cáo kỹ thuật theo dõi độ mới Bronze và sự hiện diện của bảng phân tích. Kết quả trống cần được phân biệt với bị từ chối truy cập, kỳ chưa nạp hoặc kỳ nằm ngoài mốc báo cáo.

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

Luồng thứ nhất nối một lượt mô phỏng với lần nạp tiếp theo. Console gọi API để tạo giao dịch, sau đó đọc lại mã đơn, giỏ hoặc trạng thái để đối chiếu. Airflow lấy dữ liệu theo lịch, không do nút chạy kịch bản gọi trực tiếp. Giao dịch có thể đã tồn tại ở PostgreSQL nhưng chưa có ở Gold, hoặc đã có ở Gold nhưng nằm ngoài kỳ hiển thị BI.

<a id="hinh-3-6"></a>

![Tuần tự từ giao dịch đến BI](../assets/report/seq-end-to-end.svg)

*Hình 3.6. Trình tự xác nhận giao dịch ở nguồn và công bố dữ liệu sau kỳ nạp.*

Luồng thứ hai mô tả lúc tác vụ PyIceberg mở bảng Bronze. Polaris xác thực principal, kiểm tra quyền và cấp thông tin truy cập lưu trữ tạm theo bảng qua MinIO STS. Tác vụ ghi tệp rồi xác nhận snapshot mới. Ghi được tệp chưa đồng nghĩa bảng đã công bố phiên bản mới; điểm xác nhận là commit snapshot của bảng Iceberg [3].

<a id="hinh-3-7"></a>

![Tuần tự xác thực và ghi Bronze](../assets/report/seq-credential.svg)

*Hình 3.7. Từ xác thực principal đến commit snapshot của một bảng Bronze.*

Luồng thứ ba bắt đầu từ phiên BI. Superset kiểm tra quyền đối với dashboard và áp điều kiện dòng khi dataset yêu cầu. Trino kết nối bằng danh tính đọc, lấy metadata qua Polaris, đọc các tệp thuộc snapshot của bảng rồi trả kết quả cho biểu đồ. Quyền đọc bảng của Trino không thay cho quyền của người dùng trên Superset.

<a id="hinh-3-8"></a>

![Tuần tự phục vụ dashboard](../assets/report/seq-dashboard.svg)

*Hình 3.8. Trình tự kiểm tra quyền và đọc dữ liệu khi mở dashboard.*

<a id="muc-3-3"></a>

## **3.3. Thiết kế kiến trúc tổng thể**

<a id="muc-3-3-1"></a>

### **3.3.1. Kiến trúc tổng thể toàn hệ thống**

Kiến trúc tách nguồn giao dịch, xử lý dữ liệu, quản trị quyền và phục vụ BI. FastAPI ghi PostgreSQL; bộ sinh dữ liệu cũng nạp lịch sử mô phỏng vào nguồn nhưng không đi qua các thao tác của từng lượt Console. Airflow trích dữ liệu qua phiên chỉ đọc, dùng PyIceberg để ghi Staging và Bronze. dbt định nghĩa biến đổi Silver và Gold, Trino thực thi biến đổi và phục vụ truy vấn Superset. Sự phân tách này giữ truy vấn phân tích khỏi PostgreSQL nguồn, đồng thời cho phép dò nguyên nhân chênh lệch theo từng lớp.

<a id="hinh-3-9"></a>

![Kiến trúc tổng thể](../assets/report/architecture-overview.svg)

*Hình 3.9. Ranh giới giữa ứng dụng giao dịch, Lakehouse và lớp tiêu thụ dữ liệu.*

<a id="muc-3-3-2"></a>

### **3.3.2. Thiết kế API nguồn dữ liệu**

API chia thao tác theo tài nguyên và nghiệp vụ: danh mục, giỏ, đơn, thanh toán liên quan, kho, giao vận, hậu mãi và POS. Các lệnh như hủy hay hoàn tất thể hiện chuyển trạng thái có điều kiện, thay vì cho sửa trực tiếp trạng thái. Các tài nguyên công khai sử dụng mã công khai như UUID, slug hoặc mã đơn tùy nghiệp vụ. Khi xác thực, API dùng JWT qua cookie HttpOnly; thao tác ghi trong phiên được bảo vệ bằng CSRF theo tuyến. Ngoài kiểm tra vai trò, dịch vụ kiểm tra quyền sở hữu đơn hoặc chi nhánh; một mã đơn hợp lệ không trao quyền truy cập. API quản trị Polaris dùng chung ứng dụng nhưng yêu cầu đúng danh tính bootstrap.

<a id="hinh-3-10"></a>

![Kiến trúc API nguồn](../assets/report/architecture-web.svg)

*Hình 3.10. Console gọi các nhóm API nghiệp vụ và quản trị qua cùng ứng dụng nguồn.*

<a id="muc-3-3-3"></a>

### **3.3.3. Kiến trúc nền tảng Data Lakehouse và phục vụ phân tích**

MinIO giữ tệp dữ liệu và metadata bảng; Iceberg mô tả lược đồ, snapshot và tập tệp của từng phiên bản [3]. Polaris cung cấp REST Catalog và quản lý quyền theo principal, giúp PyIceberg và Trino mở cùng các bảng mà không phát khóa lưu trữ dài hạn cho từng dịch vụ. Trino có hai catalog kết nối cùng Lakehouse: `lakehouse` dùng để đọc phân tích và `lakehouse_etl` dùng cho dbt và bảo trì. Việc bật quyền ghi trên đường ETL không cấp quyền ghi cho Superset. Airflow theo dõi thứ tự thực thi và lỗi tác vụ; Superset quản lý dataset, biểu đồ và dashboard, không lưu bản sao dữ liệu báo cáo làm nguồn riêng [5].

<a id="hinh-3-11"></a>

![Kiến trúc Lakehouse](../assets/report/lakehouse.svg)

*Hình 3.11. Phân công giữa lưu trữ đối tượng, catalog, công cụ xử lý và công cụ truy vấn.*

<a id="muc-3-3-4"></a>

### **3.3.4. Mô hình tương tác giữa các luồng dữ liệu**

Luồng ghi nguồn chạy độc lập với luồng nạp. Luồng đọc BI truy vấn các bảng đã commit, không chờ từng yêu cầu đặt hàng. Cần phân biệt thời gian sự kiện nguồn, cửa sổ trích xuất và mốc chốt báo cáo: một giao dịch có thể đổi sau ngày đặt, một lần trích có thể chạy lại, còn số dư kho là trạng thái tại ngày chốt. Commit Iceberg theo bảng, không có commit chung cho tất cả bảng và dashboard; vì vậy khi đối soát phải ghi rõ kỳ và trạng thái tác vụ liên quan.

<a id="muc-3-4"></a>

## **3.4. Thiết kế cơ sở dữ liệu giao dịch (OLTP)**

<a id="muc-3-4-1"></a>

### **3.4.1. Phân tích các cụm thực thể nghiệp vụ**

Tài khoản, phân công cửa hàng và xác thực xác định ai được thao tác. Danh mục mô tả sản phẩm; biến thể là đơn vị định giá, kiểm tồn và ghi dòng đơn. Giỏ và danh sách yêu thích phản ánh ý định, còn đơn, thanh toán và hoàn tiền lưu giao dịch. Nhóm giao vận và hậu mãi ghi một vòng đời sau đặt hàng: lần thử giao thuộc vận đơn, yêu cầu trả tham chiếu đơn, từng món trả tham chiếu dòng mua. Nhóm tồn kho tách số dư phục vụ kiểm tra nhanh ở quầy và kho trung tâm khỏi sổ biến động dùng để đối soát. Phiếu nhập cũng cần tách đầu phiếu và dòng để cùng một lần nhập có nhiều SKU và giá nhập riêng.

<a id="muc-3-4-2"></a>

### **3.4.2. Thiết kế sơ đồ quan hệ thực thể (ERD)**

Cụm bán hàng lấy đơn làm điểm nối khách, kênh, cửa hàng và coupon nếu có. Một đơn có nhiều dòng nhưng chỉ một dòng cho mỗi biến thể và tối đa một bản ghi thanh toán; đơn POS có thể không có khách thành viên hay giỏ. Dòng đơn giữ số lượng, giá bán và giá vốn tại thời điểm bán để thay đổi danh mục sau đó không sửa lại giá giao dịch.

<a id="hinh-3-12"></a>

![ERD cụm bán hàng](../assets/report/erd-conceptual-sales.svg)

*Hình 3.12. Quan hệ giữa đơn, dòng hàng và các thực thể tham chiếu của giao dịch bán.*

Ở cụm hậu mãi, một vận đơn có các lần thử giao được đánh số. Một đơn có thể phát sinh nhiều yêu cầu trả theo thời gian; một yêu cầu có nhiều dòng và tối đa một khoản hoàn riêng. Khoản hoàn tham chiếu thanh toán gốc. Đánh giá tham chiếu dòng mua, không chỉ sản phẩm, để xác định người đánh giá đã mua và chặn đánh giá lặp trên cùng dòng.

<a id="hinh-3-13"></a>

![ERD cụm hậu mãi](../assets/report/erd-conceptual-after-sales.svg)

*Hình 3.13. Liên kết từ dòng mua và thanh toán đến vận đơn, trả hàng, hoàn tiền và đánh giá.*

Ở cụm kho, khóa tồn trung tâm là biến thể; kho cửa hàng dùng cặp cửa hàng–biến thể. Sổ kho lưu lượng thay đổi có dấu theo vị trí, kèm tham chiếu đơn, phiếu nhập hoặc yêu cầu trả khi phù hợp. Điều chuyển tạo hai biến động trái dấu ở hai vị trí, thay vì sửa một số tồn dùng chung.

<a id="hinh-3-14"></a>

![ERD cụm kho](../assets/report/erd-conceptual-stock.svg)

*Hình 3.14. Khóa của số dư tồn và các tham chiếu nghiệp vụ trong sổ kho.*

<a id="muc-3-4-3"></a>

### **3.4.3. Thiết kế lớp miền nghiệp vụ (Class diagram)**

Trong miền bán hàng, Giỏ tập hợp các dòng theo biến thể; Đơn chứa dòng mua đã chốt và có vòng đời riêng sau checkout. Khách hàng, sản phẩm và cửa hàng là các đối tượng được tham chiếu; thay đổi chúng không được dùng để thay giá hay giá vốn trên dòng đã bán. Sơ đồ lớp chọn các thuộc tính cần hiểu quan hệ miền, không thay lược đồ vật lý.

<a id="hinh-3-15"></a>

![Lớp miền bán hàng](../assets/report/class-domain.svg)

*Hình 3.15. Ranh giới giữa danh mục, giỏ tạm và dữ liệu đã chốt trên đơn.*

Ở miền vận hành, Vận đơn quản lý quá trình giao và các lần thử; Yêu cầu trả tập hợp dòng trả và kết quả kiểm định; Thanh toán và Hoàn tiền mô tả hai dòng tiền khác nhau. Các thao tác phối hợp nhiều đối tượng nằm ở nghiệp vụ: khi xử lý trả hàng, hệ thống kiểm tra yêu cầu, ghi kiểm định, ghi nhập lại kho và ghi hoàn tiền nếu đủ điều kiện.

<a id="hinh-3-16"></a>

![Lớp miền vận hành](../assets/report/class-domain-operations.svg)

*Hình 3.16. Các lớp nghiệp vụ phối hợp xử lý giao vận, đổi trả và biến động tồn.*

<a id="muc-3-4-4"></a>

### **3.4.4. Thiết kế lược đồ cơ sở dữ liệu vật lý PostgreSQL (28 bảng)**

Thống kê dưới đây đếm các bảng thực sự được khai báo trong lược đồ nguồn. Mỗi bảng nằm trong một cụm theo trách nhiệm chính; liên kết chéo giữa các cụm được thể hiện bằng khóa ngoại.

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

Lược đồ dùng khóa nội bộ kiểu số cho phần lớn quan hệ, UUID gốc cho các định danh công khai có khai báo, số tiền nguyên theo VND và timestamp có múi giờ. Chỉ mục duy nhất kiểm soát mã đơn, khóa chống lặp và các tổ hợp nghiệp vụ như giỏ–biến thể. Chỉ mục theo thời điểm và khóa hỗ trợ tra cứu theo kỳ; chỉ mục theo khách và ngày tạo phục vụ tra lịch sử đơn. Bảng xác thực tách khỏi hồ sơ khách và không cấp quyền đọc cho batch.

<a id="muc-3-4-5"></a>

### **3.4.5. Ràng buộc toàn vẹn và bảo đảm tính nhất quán giao dịch**

Khóa ngoại bảo vệ tham chiếu; các ràng buộc kiểm tra chặn tồn âm, số lượng mua không dương, điểm đánh giá ngoài 1–5 và trạng thái không hợp lệ. Mỗi khách có tối đa một giỏ hoạt động; số lần thử giao và lượt hoàn theo từng yêu cầu có ràng buộc riêng. Kiểm tra một dòng không đủ cho quy tắc nhiều bảng. Checkout khóa dữ liệu cần cập nhật và ghi đơn, dòng đơn, thanh toán, lịch sử, coupon cùng trừ tồn trong một giao dịch. Điều chỉnh và bổ sung hàng cập nhật số dư cùng sổ kho. Khi dùng cơ chế thử lại giao dịch, chỉ lỗi đã làm giao dịch hủy như xung đột tuần tự hóa hoặc deadlock mới thử lại có giới hạn; mất kết nối không được coi là bằng chứng chưa commit.

Tồn OLTP bằng tồn đầu cộng biến động của từng biến thể và vị trí. Trong dữ liệu demo, tồn đầu được biểu diễn bằng biến động sổ kho, nên cột tồn đầu bằng 0 và Gold có thể tính từ sổ. Trigger cập nhật thời điểm sửa hỗ trợ trích gia tăng nhưng không tự sinh dòng lịch sử đơn hoặc giao dịch kho; nhập dữ liệu trực tiếp phải bảo toàn các quan hệ đó.

<a id="muc-3-5"></a>

## **3.5. Thiết kế nền tảng Data Lakehouse (OLAP)**

<a id="muc-3-5-1"></a>

### **3.5.1. Xác định và phân loại nguồn dữ liệu**

Pipeline chọn 19 trong 28 bảng PostgreSQL: danh mục tham chiếu, khách, đơn, thanh toán, hoàn tiền, vận đơn, hậu mãi, đánh giá, sổ kho và dòng nhập. Hai bảng số dư tồn đọc để đối soát lúc nạp đầu, không nạp thành bảng phân tích. Bảy bảng tham chiếu chụp toàn bộ, 12 bảng giao dịch nạp theo thời điểm tạo hoặc sửa. Lịch sử do bộ sinh nạp có nhãn `synthetic` và định danh đợt sinh; giao dịch do API tạo, kể cả qua Console, mang nhãn `manual`. Các nhãn này không biến mô phỏng thành quan sát thị trường.

<a id="muc-3-5-2"></a>

### **3.5.2. Thiết kế quy trình trích xuất Batch và đồng bộ nguồn**

Mỗi tác vụ đọc một bảng trong giao dịch chỉ đọc có ảnh chụp nhất quán riêng. Nạp đầu giới hạn dòng tạo trước mốc chạy chung, không phải snapshot xuyên bảng. Nạp gia tăng lấy cửa sổ nửa mở `[bắt đầu, kết thúc)` theo cột thời gian đã chọn, không nhìn lùi. Con trỏ phía máy chủ đọc từng nhóm tối đa 10.000 dòng; tác vụ gom tới 200.000 dòng trước khi ghi một lô Staging và gắn thời điểm nạp. Chạy lại thay bản trích theo bảng. Bronze hợp nhất theo khóa và không cho cursor cũ hơn ghi đè phiên bản mới hơn.

<a id="hinh-3-17"></a>

![Hoạt động trích xuất batch](../assets/report/activity-batch-extract.svg)

*Hình 3.17. Chọn cửa sổ, đọc theo lô và ghi bản trích của từng bảng vào Staging.*

Đồng bộ so lược đồ với danh sách cột được duyệt. Cột mới chưa duyệt không vào gia tăng và làm bước đồng bộ báo lỗi; cột được duyệt có thể thêm và nạp lại, còn kiểu nới tương thích được áp dụng theo quy tắc. Cột đã dùng nhưng bị bỏ hoặc đổi kiểu không tương thích làm tác vụ lỗi. Với bảng giao dịch, so khóa phát hiện dòng đã mất để đánh dấu xóa mềm hoặc nạp lại dòng xuất hiện trở lại. Danh mục ghi đè, nên dòng đã mất không được giữ như lịch sử xóa mềm của giao dịch. So khóa không phát hiện mọi thay đổi nội dung trên khóa cũ: nếu một cập nhật commit muộn và lọt khỏi cửa sổ, cần trích lại kỳ liên quan hoặc nạp lại toàn bộ.

<a id="hinh-3-18"></a>

![Hoạt động đồng bộ nguồn](../assets/report/flow-sync.svg)

*Hình 3.18. Đồng bộ qua hai bước: xét thay đổi cột, sau đó đối chiếu khóa giao dịch.*

<a id="muc-3-5-3"></a>

### **3.5.3. Thiết kế các tầng dữ liệu Medallion**

Staging giữ bản trích của lần gần nhất; Bronze giữ bản chiếu nguồn theo khóa, UUID ở dạng chuỗi và cờ xóa đối với giao dịch đã mất ở nguồn. Bronze không phải nhật ký mọi phiên bản dòng. Silver chuẩn hóa UUID sang 16 byte và timestamp có múi giờ; danh mục dựng lại, giao dịch hợp nhất theo thời điểm nạp. Kiểm tra tập khóa Silver–Bronze chặn bước phụ thuộc khi hai tầng lệch. Gold dùng fact, dimension và mart để tách phép đo khỏi cách trình bày. Fact cập nhật các khóa ảnh hưởng, dimension và mart được dựng lại khi tác vụ tương ứng chạy. Các mart tính trên dòng còn hiệu lực; cờ xóa vẫn được giữ ở những dimension và fact liên quan cho việc truy vết.

<a id="hinh-3-19"></a>

![Phân tầng Medallion](../assets/report/medallion.svg)

*Hình 3.19. Dữ liệu đi từ bản trích theo bảng đến dữ liệu chuẩn hóa và mô hình phân tích.*

<a id="muc-3-5-4"></a>

### **3.5.4. Thiết kế mô hình dữ liệu Dimensional Model (Star Schema) và Data Marts**

Thiết kế xác định một dòng đại diện cho gì (grain) trước khi chọn chỉ số và chiều phân tích [2]. Gold có 7 dimension dùng chung: ngày, thành phố, cửa hàng, khách, nhân viên, sản phẩm và biến thể; hai bảng tham chiếu nạp sẵn bổ sung lịch sự kiện và SLA giao. Sáu fact có grain riêng: một đơn, một dòng đơn, một vận đơn, một dòng trả, một đánh giá và một ngày cho mỗi vị trí–biến thể đã quan sát. Đơn và dòng đơn không thể nối rồi đếm số dòng như số đơn; số dư tồn cuối ngày cũng không được cộng qua nhiều ngày như lượng nhập hay xuất.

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

Giá trị đặt hàng gồm phí giao và không đồng nghĩa doanh thu. Doanh thu hàng hóa trừ giảm giá phân bổ, không gồm phí giao; ghi vào ngày muộn hơn giữa hoàn tất và thu tiền. Phân bổ giảm giá theo giá trị dòng, làm tròn lũy kế để không mất chênh lệch khi cộng về đơn. Khoản hoàn thành công của đơn đã ghi nhận giảm doanh thu thuần vào ngày hoàn; hoàn cho đơn chưa ghi nhận không giảm doanh thu. Lãi gộp bằng doanh thu thuần trừ giá vốn đã ghi nhận, có cộng lại giá vốn của hàng trả đạt kiểm định vào ngày hoàn tiền thành công. Giá vốn bán dùng mức đã lưu trên dòng đơn.

Tồn cuối ngày cộng dồn lượng biến động theo vị trí; độ phủ chia tồn cuối kỳ cho lượng bán trung bình trong 28 ngày, để trống khi không có lượng bán. Giao đúng hạn so ngày giao thực tế với ngày đặt cộng SLA thành phố, theo giờ Việt Nam. Tỷ lệ và thời gian bình quân tính từ tổng tử số, mẫu số tương ứng, không lấy trung bình của các bình quân. Một yêu cầu trả nhiều biến thể được tính ở từng biến thể liên quan; không cộng số yêu cầu qua các biến thể rồi diễn giải là số yêu cầu duy nhất.

<a id="muc-3-5-5"></a>

### **3.5.5. Thiết kế quy trình kiểm soát chất lượng dữ liệu và bảo mật thông tin**

Nạp đầu đối chiếu số dòng, tổng tiền đơn, thanh toán, hoàn tiền và số dư sổ kho với nguồn theo mốc. Nhóm Bronze chỉ bắt đầu sau khi toàn bộ nhóm đối soát đạt; một phép kiểm lỗi chặn bước nạp Bronze của lượt đó, không chỉ bảng được báo lỗi. Sau đó kiểm tra khóa giữa Bronze và Silver; kiểm tra chất lượng chéo ở Gold như bảo toàn phân bổ giảm giá, khớp số đơn, doanh thu giữa mart và tồn theo sổ được ghi cảnh báo. Lỗi cảnh báo không đồng nghĩa lần chạy bị chặn. Người vận hành xác định bảng và tác vụ lỗi rồi chạy lại phần ảnh hưởng; không suy từ một tác vụ thành công rằng cả kỳ đã đồng nhất.

Bản trích theo danh sách cột cho phép, không mang mật khẩu, số điện thoại và địa chỉ nhận hàng, hoặc nội dung đính kèm có thông tin ngân hàng. Polaris kiểm tra principal và role trước khi cấp quyền lưu trữ tạm theo bảng. Quy tắc SQL Trino cho danh tính BI đọc, dbt ghi Silver/Gold và danh tính bảo trì thực hiện thủ tục được cấu hình mà không có quyền sửa dòng.

Ở lớp BI, RBAC quyết định dashboard được mở, RLS giới hạn dòng trên dataset chi nhánh [6]. Quản lý cửa hàng cần cả vai trò nghiệp vụ và vai trò phạm vi; chỉ các dòng có khóa cửa hàng khớp với chi nhánh được giao mới hiện diện trong dữ liệu POS, tồn và tình trạng hàng. Nếu truy vấn không có vai trò phạm vi, quy tắc mặc định không trả dòng, ngoại trừ vai trò quản trị đã được miễn để xem toàn chuỗi. Vai trò nghiệp vụ được quản lý chỉ phục vụ xem và lọc, không cấp quyền truy vấn SQL tùy ý hoặc xuất dữ liệu. Ánh xạ tài khoản dựa trên tài khoản nguồn đang hoạt động; đổi chi nhánh hoặc vô hiệu hóa có hiệu lực trên quyền BI do hệ thống quản lý sau lần đồng bộ kế tiếp.

<a id="hinh-3-22"></a>

![Phân quyền theo workload](../assets/report/security-engines.svg)

*Hình 3.22. Chuỗi cấp quyền Polaris theo danh tính dịch vụ; không thay thế phân quyền người dùng BI.*

<a id="muc-3-6"></a>

## **3.6. Thiết kế giao diện người dùng và hệ thống Dashboard**

<a id="muc-3-6-1"></a>

### **3.6.1. Thiết kế giao diện Console mô phỏng mua hàng**

Màn hình mô phỏng cho chọn kịch bản, số lượt, lượng của một SKU mỗi lượt, khoảng nghỉ và thông tin người nhận giả lập. Trước khi bắt đầu, giao diện cho biết các bước sẽ ghi vào API. Các kịch bản gồm mua, giao thành công, giao thất bại, hủy, đánh giá, trả hoàn tiền, coupon và POS. Kết quả hiển thị theo lượt, không dùng làm số liệu BI. Nút dừng chờ lượt đang thực thi hoàn thành, không hoàn tác dữ liệu đã ghi. Khi lỗi mạng hoặc lỗi ghi khiến kết quả chưa xác định, hệ thống dừng các lượt còn lại và giữ mã tra cứu; người vận hành đối chiếu nguồn thay vì bấm chạy mới để gửi lại.

<a id="hinh-3-23"></a>

![Console mô phỏng nghiệp vụ](../assets/report/screenshots/console-scenarios.png)

*Hình 3.23. Biểu mẫu kịch bản mua hàng, với đầu vào và cảnh báo trước khi ghi giao dịch.*

<a id="muc-3-6-2"></a>

### **3.6.2. Thiết kế giao diện quản trị quyền Lakehouse và nghiệp vụ Admin/POS**

Màn hình quyền tách danh sách, tạo/sửa/xóa, gán quyền và cấp cho dịch vụ. Bảng trạng thái cho biết principal được cấp và quyền đọc thông tin xác thực của tiến trình; việc cấp lại không tự khởi động dịch vụ. Thao tác quản trị có nhật ký theo người thực hiện và kết quả, không ghi giá trị bí mật. Admin/POS là nhóm chức năng nghiệp vụ của API; Console hiện dùng chúng trong kịch bản, không cung cấp một trang vận hành POS hoặc một bộ giao diện quản trị cửa hàng độc lập. Quyền của nhân sự quầy vẫn được kiểm ở API, không dựa trên việc ẩn trường trên Console.

<a id="hinh-3-24"></a>

![Console quản trị quyền Lakehouse](../assets/report/screenshots/console-access.png)

*Hình 3.24. Tab cấp thông tin xác thực và bảng trạng thái của từng tiến trình nhận.*

<a id="muc-3-6-3"></a>

### **3.6.3. Thiết kế hệ thống Dashboard BI trên Superset**

Thiết kế thông tin chia báo cáo theo câu hỏi người dùng. Thẻ KPI mở đầu cho biết quy mô; xu hướng theo thời gian cho thấy kỳ biến động; phân nhóm hoặc bảng chi tiết giúp truy nguyên theo điểm bán, nhóm hàng hay trạng thái. Các trang nhiều nội dung chia tab; bộ lọc khoảng ngày, kênh, điểm bán hoặc danh mục có phạm vi áp dụng theo biểu đồ. Nhãn ghi đơn vị, chẳng hạn triệu VND, và phân biệt ngày đặt, ngày ghi nhận và ngày hoàn. Bộ lọc giúp phân tích, không thay cho kiểm soát truy cập. Báo cáo kỹ thuật đọc trạng thái dữ liệu hiện có; khi cấu hình mốc lịch sử, báo cáo nghiệp vụ chỉ lấy kỳ đến hết ngày đó, kể cả khi Gold đã có giao dịch mới hơn. Tồn ở báo cáo lịch sử được chốt theo ngày mốc thay vì dùng tồn hôm nay.

<a id="hinh-3-25"></a>

![Tư liệu lịch sử dashboard doanh thu bán lẻ](../assets/report/screenshots/superset-sales.png)

*Hình 3.25. Tư liệu giao diện doanh thu bán lẻ từ bản trước: bộ lọc bên trái, thẻ KPI và biểu đồ xu hướng ở tab tổng quan. Ảnh minh họa cách tổ chức thông tin, không dùng số trên ảnh làm kết quả của phiên bản hiện tại.*

Chương 4 trình bày chi tiết từng dashboard, bộ lọc và kết quả triển khai. Ở mức thiết kế, nguyên tắc chung là giữ đúng grain, ngày và phạm vi quyền từ dataset đến biểu đồ để người xem biết những gì có thể so sánh.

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
