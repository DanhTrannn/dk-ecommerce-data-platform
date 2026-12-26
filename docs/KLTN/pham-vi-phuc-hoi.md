# Xác định phạm vi phục hồi dữ liệu

[← Kiến trúc và phạm vi](README.md#lineage) · [Điều tra nguyên nhân](phan-tich-nguyen-nhan.md#ca-dieu-tra) · [Kiểm chứng sau phục hồi](README.md#doi-chung)

**Nếu tiền hoàn của hai cửa hàng bị ghi sai, có cần nạp lại toàn bộ đơn hàng không?** Nếu sai từ lúc trích xuất, chỉ dựng lại báo cáo sẽ không lấy được giao dịch thiếu. Nếu dữ liệu đầu vào đã đúng và chỉ một bảng tổng hợp dùng sai khóa cửa hàng, nạp lại từ PostgreSQL vừa tốn công vừa không sửa được lỗi đó.

Vì vậy, sau khi xác định điểm sai, nhóm cần trả lời ba câu hỏi: **đầu ra nào bị ảnh hưởng, phải đọc lại dữ liệu nào và thực tế phải ghi lại những gì?** Tài liệu này đặc tả cách lập kế hoạch cho nhánh đơn hàng, doanh thu và hoàn tiền. Đây là thiết kế dự kiến, chưa phải kết quả chạy thử.

## 1. Từ tên bảng đến nhóm giao dịch

**Data lineage** cho biết dữ liệu đi qua những bảng nào để tới báo cáo. **Data provenance** giúp giải thích một kết quả cụ thể được tạo từ những đầu vào nào. Với bài toán bán lẻ, nhóm dùng cả hai mức:

| Câu hỏi | Thông tin cần dùng | Ví dụ |
|---|---|---|
| Khoản hoàn đi tới báo cáo nào? | Quan hệ đọc và ghi giữa bảng, model và view | Từ `refunds` tới các mart doanh thu và báo cáo sử dụng chúng |
| Khoản hoàn thuộc nhóm nào? | Khóa giao dịch, thời điểm hoàn, kênh và cửa hàng | Nối khoản hoàn với thanh toán rồi tới đơn để xác định cửa hàng |
| Báo cáo đã dùng phiên bản nào? | Snapshot từng bảng và mã công bố | Phân biệt Gold vừa ghi với bản người dùng thực sự nhìn thấy |

Điểm kế thừa từ [Ikeda, Salihoglu và Widom](README.md#ikeda) là lưu **điều kiện để tìm lại đầu vào** thay vì mặc định phải lưu danh sách mọi dòng từng đi qua hệ thống. Ví dụ, muốn kiểm tra tiền hoàn của cửa hàng A ngày 8, chọn các khoản hoàn thành công trong ngày 8 theo giờ Việt Nam, nối tới đơn đủ điều kiện ghi nhận doanh thu, rồi lọc theo kênh và cửa hàng. Không lấy ngày đặt đơn làm ngày hoàn.

Điều kiện này phải đi cùng phiên bản dữ liệu. Muốn giải thích báo cáo cũ, đọc phiên bản cũ. Muốn tính lại số đúng, đọc đầu vào đã xác nhận ở mốc mới. Nếu trộn hai mốc, một giao dịch đến muộn có thể bị hiểu nhầm thành lỗi tính toán.

<a id="cac-buoc"></a>

## 2. Ba bước lập kế hoạch

### Bước 1. Đi xuôi để tìm nơi có thể bị ảnh hưởng

Bắt đầu tại điểm sai có bằng chứng, theo các quan hệ sử dụng dữ liệu tới bảng tổng hợp, view và biểu đồ. Nếu lỗi bắt đầu ở khoản hoàn, kiểm tra các mart cùng sử dụng khoản hoàn đó. Nếu đã xác nhận lỗi chỉ nằm trong một mart, mart còn lại có thể dùng làm đối chứng thay vì dựng lại.

Một task chạy sau task lỗi chưa chắc đọc dữ liệu từ nó. Ví dụ, bảo trì chạy sau công bố không có nghĩa phải bảo trì lại để tính đúng tiền hoàn. [Đồ thị thực thi và đồ thị dữ liệu](README.md#lineage) phục vụ hai câu hỏi khác nhau.

### Bước 2. Đi ngược để tìm đủ dữ liệu cần đọc

Từ mỗi kết quả cần sửa, xác định đầu vào theo đúng phép tính. Nếu tính lại tổng tiền hoàn của A, phải lấy **tất cả khoản hoàn đủ điều kiện của A trong nhóm đó**, không chỉ khoản vừa phát hiện sai. Một khoản có thể là lý do phải tính lại, nhưng riêng nó không tạo nên tổng mới.

Nếu dựng lại cả dòng doanh thu, còn phải đọc các giao dịch bán, giảm giá và phần giá vốn liên quan. `mart_sales_daily` chia nhóm theo ngày, kênh, cửa hàng và thành phố. Phép đối soát tiền hoàn có thể gộp qua thành phố, nhưng không được dùng mức gộp đó để thay thế tùy ý một dòng của mart.

### Bước 3. Chọn điểm bắt đầu ghi và thứ tự xử lý lại

Dừng truy ngược ở tầng đã chứng minh đủ và đúng tại mốc cần phục hồi. Từ đó xử lý xuôi theo quan hệ phụ thuộc. Không mặc định đọc bảng nào thì phải ghi lại bảng đó.

| Khả năng hiện tại hoặc điều kiện cần xét | Hệ quả đối với kế hoạch |
|---|---|
| Nạp tăng dần có thể đọc bù một khoảng thời gian | Xác định cột thời gian và biên đầu lấy, biên cuối không lấy. Không suy ra chỉ một đơn sẽ được đọc |
| Silver dùng `merge` theo khóa | Phải chắc chắn phiên bản cần sửa nằm trong tập đầu vào được xử lý. Chạy lại trên lô rỗng không sửa được đơn còn thiếu |
| `mart_sales_daily` được dựng lại theo bảng | Có thể chọn đúng mart nhưng vẫn phải tính lại toàn bảng. Chưa coi ghi riêng từng cửa hàng là khả năng có sẵn |
| Công bố thay đổi các view và có thể kích hoạt đồng bộ | Liệt kê cả tác động ngoài model vừa chạy. Nếu vượt phạm vi duyệt, dừng trước khi công bố |

Ở bước đầu, nhóm chỉ cần đặc tả các khả năng trên cho những model trong ca thử. Không cần tự động phân tích mọi câu SQL hoặc xây thêm dịch vụ quản lý metadata.

<a id="an-toan"></a>

## 3. Khi nào không được thu hẹp phạm vi?

Giả sử lần chạy trước, cửa hàng A có hai đơn O001 và O002. Sau đó O003 được commit muộn nhưng vẫn thuộc ngày đang đối soát. Nếu truy ngược từ báo cáo cũ, hệ thống chỉ tìm lại O001 và O002. Tính lại hai đơn này bao nhiêu lần cũng không bổ sung được O003.

Đây là giới hạn của việc chỉ dựa vào những dòng từng tham gia tạo kết quả cũ. Nhóm cần đối soát độc lập với nguồn, cập nhật đủ tầng trung gian trước rồi mới thu hẹp ở phía sau. Một nhóm hoàn toàn mới chưa xuất hiện trong báo cáo cũ cũng phải được tìm từ dữ liệu thay đổi.

| Dấu hiệu | Quyết định đề xuất |
|---|---|
| Đầu vào đủ, logic đúng, xác định được model và quyền ghi | Chạy lại phần liên quan, giữ nguyên phần không cần ghi |
| Tầng trung gian thiếu bản ghi | Nạp bù hoặc đồng bộ tầng thiếu, đối soát lại rồi mới chọn phần Gold cần dựng |
| Khoản hoàn chuyển từ A sang B, hoặc đổi ngày | Xét cả nhóm cũ và mới. Nếu nhóm cũ không còn giao dịch, kiểm tra không còn giá trị cũ treo lại |
| Không xác định được đầy đủ khóa nhưng có thể dựng lại cả bảng từ nguồn đúng | Đề xuất phạm vi rộng hơn, nêu chi phí và xin duyệt lại. Không tự mở rộng quyền ghi |
| Nguồn mâu thuẫn, logic chưa sửa hoặc không xác nhận được mốc đọc | Dừng và chuyển kỹ sư. Chạy lại toàn bộ cũng không giải quyết được các điều kiện này |

<a id="vi-du"></a>

## 4. Hai ca cần làm trọn vẹn

### F08 — Đơn đến muộn

1. Dùng [bằng chứng về cửa sổ đọc và thời điểm commit](phan-tich-nguyen-nhan.md#ca-dieu-tra) để xác định đơn thiếu ở bước nào. Đối chiếu theo kỳ nghiệp vụ, không lặp lại đúng bộ lọc đã bỏ sót đơn.
2. Kiểm tra sau đồng bộ. Nếu đơn đã xuất hiện đúng một lần và các chỉ tiêu khớp, không phát lệnh bù. Ghi nhận cơ chế kế thừa đã xử lý được ca này.
3. Nếu vẫn thiếu, đề xuất khoảng đọc bù theo cột thời gian trích xuất. Xác nhận đơn cùng các dữ liệu phụ thuộc đã đủ ở Bronze và Silver trước khi dựng lại Gold. Ngày cần kiểm doanh thu có thể khác ngày nạp bù.
4. Đối soát đơn, nhóm doanh thu và BI. Trên bản sao, lặp yêu cầu để kiểm tra không sinh thêm đơn hoặc làm tăng doanh thu lần nữa.

### F09 — Tổng tiền hoàn đúng nhưng sai cửa hàng

Tiếp tục [ví dụ A và B](chat-luong-du-lieu.md#f09). Giả sử đã xác nhận đầu vào đúng, chỉ `mart_sales_daily` bị sai và kỹ sư đã sửa logic. Kế hoạch dưới đây minh họa cách điền [bốn tập phạm vi](README.md#lineage), chưa phải lệnh thực thi.

| Phạm vi | Nội dung kế hoạch |
|---|---|
| Có thể bị ảnh hưởng | Tiền hoàn và doanh thu thuần của cả A và B trong ngày liên quan, view và biểu đồ đọc mart lỗi |
| Cần xử lý lại | Dựng lại `mart_sales_daily` theo khả năng ghi toàn bảng. Chỉ công bố sau khi đủ phép kiểm và đã duyệt mọi view bị tác động |
| Cần kiểm chứng | Tính tiền hoàn độc lập từ nguồn, so cả hai mart, kiểm nhóm A và B, so các nhóm còn lại với lượt chuẩn, đọc lại BI theo quyền |
| Không cho phép ghi | Giao dịch nguồn, Bronze, Silver, bảng mart đối chứng và các bảng không liên quan. Không loại bỏ phiên bản tốt cần giữ để đối chiếu |

**Điểm dễ nhầm:** nhóm ngoài A và B nằm trong bảng được dựng lại nên có thể bị ghi vật lý. Điều phải chứng minh là giá trị của chúng không đổi. Với bảng thuộc tập cấm ghi, ngoài đối chiếu giá trị còn phải kiểm tra không có thao tác ghi từ lượt phục hồi.

<a id="do-lai-chi-so"></a>

### Đo lại chất lượng theo phạm vi sau khi ghi

Kế hoạch phục hồi cần chỉ ra **chỉ số nào không còn phản ánh dữ liệu hiện tại**. Một bảng được dựng lại toàn bộ có snapshot mới, dù chỉ hai cửa hàng sai. Không dùng kết quả đạt của snapshot cũ để mở cổng cho bản mới.

| Thay đổi | Phải đo lại | Sai lầm cần tránh |
|---|---|---|
| F08: đọc bù đơn thiếu | Tập khóa theo mốc nguồn, số lần xuất hiện sau hợp nhất và KPI theo ngày ghi nhận | Cộng số dòng đọc bù vào số đơn hiện có, kể cả dòng đọc lùi |
| F09: sửa phân bổ hoàn tiền | Cả nhóm cũ và mới, tổng tiền, các nhóm không được thay đổi và bộ kiểm bắt buộc của bản dựng lại | Chỉ kiểm nhóm nhận tiền hoặc chỉ so tổng toàn chuỗi |
| Chạy lại cùng yêu cầu | So tập khóa, KPI và các chỉ số phản ánh trạng thái cuối với lượt phục hồi trước | Yêu cầu số dòng trích xuất của hai lượt phải giống nhau dù trạng thái nguồn đã được xử lý |

Lưu số đo mới trong `dq_rule_results` cùng phạm vi, phiên bản quy tắc, mốc nguồn và snapshot. Giữ liên kết tới kết quả lỗi để điều tra. Khi hiển thị chất lượng bản đang phục vụ, chọn kết quả gắn đúng `publication_id` và snapshot tương ứng, không lấy lượt đo mới nhất theo đồng hồ vì đó có thể là bản đang chờ duyệt.

Việc nhận lại cùng sự kiện không tạo thêm một số đo. Một lần chạy lại thực sự có kết quả riêng nhưng không cộng dồn vào kỳ cũ. Nếu phạm vi đã kiểm không đủ để kết luận cho toàn bảng, ghi đúng giới hạn và thực hiện [đối soát bổ sung](chat-luong-du-lieu.md#kiem-tra-tang-dan) trước khi kết luận.

## 5. Đánh giá có thực sự giảm công xử lý không?

Dùng lại [phép so sánh toàn kỳ và theo phạm vi](README.md#thuc-nghiem). Trên hai bản sao cùng trạng thái ban đầu, giữ nguyên nguyên nhân, phiên bản logic đã sửa và mốc dữ liệu. Chỉ thay cách chọn phần chạy lại. Với F08, cả hai phương án phải đọc được giao dịch thiếu; lặp một cửa sổ chắc chắn bỏ sót đơn không phải đối chứng hợp lệ.

| Câu hỏi | Bằng chứng cần giữ |
|---|---|
| Đầu ra có đúng như lượt chuẩn không? | Tập khóa, số lần xuất hiện, KPI từng nhóm và bản BI. Kiểm thêm các nhóm không được thay đổi |
| Có thực sự làm ít việc hơn không? | Task và bảng thực tế đã ghi, dòng hoặc byte đã đọc và ghi nếu đo được. Tách phạm vi dự kiến với phạm vi thực tế |
| Có tiết kiệm thời gian không? | Thời gian truy vết, xử lý lại và kiểm chứng. Ghi riêng thời gian chờ duyệt |
| Lúc không có lỗi phải trả thêm chi phí gì? | So thời gian lượt bình thường có và không thu thêm bằng chứng truy vết, cùng dung lượng metadata phát sinh |

Chỉ kết luận tiết kiệm khi hai phương án đều cho đầu ra đúng và không vi phạm giới hạn ghi. Nếu chỉ giảm số task mà lượng dữ liệu quét không giảm, báo đúng kết quả đó. Không lấy tỷ lệ của bài báo làm ngưỡng tự động chọn cách phục hồi.

**Giới hạn khóa luận:** ưu tiên F08 và F09. F07 chỉ dùng để kiểm tra thêm nếu còn thời gian: một biến động kho bị thiếu có thể làm sai số dư nhiều ngày sau, nên không mặc định chỉ tính lại ngày phát sinh. Không mở rộng sang truy vết từng ô dữ liệu, tối ưu mọi tổ hợp hay huấn luyện mô hình chọn phạm vi.
