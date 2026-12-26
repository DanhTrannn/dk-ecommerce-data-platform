# Phân tích nguyên nhân sự cố dữ liệu

[← Kiến trúc tổng thể](README.md#kien-truc) · [Chất lượng dữ liệu](chat-luong-du-lieu.md#quy-tac-chat-luong) · [Chuyển sang lập kế hoạch phục hồi](README.md#lineage)

## 1. Cùng thiếu một đơn, vì sao không thể dùng cùng một cách sửa?

Giả sử quản lý cửa hàng không thấy một đơn đã được ghi nhận doanh thu. Airflow báo thành công. Có ít nhất ba cách giải thích, mỗi cách dẫn tới một quyết định khác nhau:

| Điều quan sát được ở cùng mốc dữ liệu | Câu hỏi cần kiểm tra tiếp | Vì sao chưa nên chạy lại toàn bộ DAG? |
|---|---|---|
| Đơn có ở nguồn nhưng không có trong lô trích xuất | Khi truy vấn chạy, đơn đã được commit và nằm trong khoảng đọc chưa? | Chạy lại đúng khoảng cũ vẫn có thể bỏ sót đơn |
| Đơn có ở Bronze nhưng không có ở Silver | Đơn bị lọc theo quy tắc hợp lệ, bị đánh dấu xóa hay mất trong biến đổi? | Đọc lại nguồn không sửa được điều kiện lọc sai |
| Đơn có ở Gold nhưng không thấy trên biểu đồ | View đang trỏ tới bản nào? Vai trò và bộ lọc có cho phép thấy đơn này không? | Ghi lại Gold không thay đổi quyền hoặc bộ lọc của người xem |

Đây là ví dụ giả định. **Thiếu đơn trên báo cáo là triệu chứng. Điểm đầu tiên quan sát thấy đơn bị thiếu là vị trí cần điều tra. Nguyên nhân là điều kiện giải thích được vì sao sai lệch xuất hiện tại đó.** Ba thông tin này phải được ghi riêng.

Mục tiêu của nhóm là tìm lời giải thích đủ căn cứ để chọn bước tiếp theo. Nếu chỉ biết vị trí sai, báo đúng mức đó. Không yêu cầu tìm mọi nguyên nhân có thể có và không suy ra quyền sửa từ kết quả chẩn đoán.

<a id="phan-loai-su-co"></a>

### Ghi riêng nơi phát hiện, nơi phát sinh và nguyên nhân

Theo cách phân biệt nguyên nhân và giai đoạn biểu hiện trong [Foidl và cộng sự](README.md#foidl), nhóm ghi riêng các thông tin dưới đây trong hồ sơ sự cố. Ví dụ minh họa là [F09a](README.md#bien-the-du-lieu) sau khi đã tái hiện được lỗi trên bản sao.

| Thông tin | Ví dụ | Căn cứ |
|---|---|---|
| Triệu chứng | Doanh thu cao hơn nguồn dù số đơn đúng | Đối soát số tiền và khóa đơn |
| Nơi phát hiện | Cổng trước công bố Gold | Kết quả phép kiểm đúng lượt |
| Nơi phát sinh | Bước tổng hợp sau khi nối đơn với các khoản hoàn | Giá trị đơn khớp trước phép nối nhưng bị cộng lặp khi tổng hợp |
| Nguyên nhân | Dùng giá trị cấp đơn để cộng trên các dòng cấp khoản hoàn | Cùng đơn có nhiều khoản hoàn; đối chứng giữ mỗi đóng góp bán hàng đúng một lần thì hết lệch |
| Chiều bị ảnh hưởng | Độ chính xác của doanh thu | Không kết luận bảng đơn có khóa trùng chỉ vì kết quả nối có nhiều dòng |

Khi mới nhận cảnh báo, có thể chỉ biết hai dòng đầu. Ghi **chưa xác định** cho những phần còn lại. Nếu phát hiện lỗi ở Gold nhưng đơn đã vắng trong lô trích xuất, phải điều tra từ lần đọc nguồn. Không mặc định Gold là nơi gây lỗi hoặc là nơi cần chạy lại.

Nhóm dùng các nhãn dưới đây để tìm sự cố tương tự. Đây là cách phân loại đề xuất cho Lakehouse bán lẻ, không phải mã nguyên bản của bài báo. Chọn nhãn chính theo cơ chế đã xác nhận; nhãn không thay cho [quyết định phục hồi](README.md#chinh-sach).

| Nhãn | Phân biệt bằng chứng |
|---|---|
| `SRC` · Dữ liệu nguồn | Sai lệch đã có ở nguồn tại đúng mốc, không phải chỉ thiếu tại đích |
| `SCH` · Cấu trúc và kiểu | Kiểu không tương thích hoặc phép chuyển đổi làm mất thông tin |
| `ING` · Trích xuất | Dữ liệu nguồn đủ điều kiện nhưng quá trình đọc bỏ sót |
| `INT` · Tích hợp | Nối sai khóa, mất liên kết hoặc tính lặp do hai bảng có mức chi tiết khác nhau |
| `TRF` · Biến đổi | Đầu vào và liên kết đúng nhưng công thức hoặc điều kiện ghi nhận sai |
| `ORC` · Điều phối | Sai thứ tự hoặc sai kỳ phụ thuộc làm tác vụ đọc đầu vào chưa sẵn sàng |
| `PUB` · Công bố | Đầu ra đã kiểm đúng nhưng bản phục vụ không khớp phiên bản được duyệt |
| `OPS` · Vận hành | Có bằng chứng dịch vụ hoặc tác vụ không thực thi được; chưa suy ra dữ liệu hỏng |
| `VAL` · Phép kiểm | Bằng chứng đánh giá bị thiếu, sai lượt hoặc chính phép đo sai |

Trong thử nghiệm, lưu nguyên nhân đã cài ở phiếu đáp án riêng. Người điều tra chỉ nhận dấu hiệu quan sát được. Khi chấm, phân biệt nhận diện đúng nhóm lỗi với giải thích đúng cơ chế: trả lời `INT` chưa đủ nếu chưa chỉ ra giá trị nào bị tính lặp ở bước nào.

## 2. Phần kế thừa từ BugDoc

[BugDoc](README.md#bugdoc) mô tả một lượt chạy bằng tập giá trị tham số và một phép đánh giá đầu ra. Tác giả dùng cả lượt đạt lẫn lượt lỗi để đề xuất điều kiện nghi ngờ, sau đó tìm những lượt có thể bác bỏ điều kiện đó. Nhóm áp dụng tư tưởng này trong worker quản lý sự cố, không triển khai lại toàn bộ thuật toán.

| Khái niệm trong bài | Áp dụng cho Lakehouse |
|---|---|
| Lượt thực thi, tr. 4 | Một lần chạy có đầu vào, mã biến đổi, kỳ và lần thử xác định |
| Hàm đánh giá, tr. 4 | Chọn phép kiểm sát với sự cố. Với F08 là sự hiện diện của đơn đủ điều kiện; với F09 là tiền hoàn theo nhóm. Trạng thái DAG không thay thế hai phép kiểm này |
| Giả thuyết và phản ví dụ, tr. 4–5 | Một lượt đạt trong cùng điều kiện nghi ngờ có thể bác bỏ phát biểu rằng điều kiện ấy luôn đủ gây lỗi |
| Thu hẹp điều kiện, tr. 5–8 | Giữ cố định đầu vào, thay một yếu tố có thể kiểm soát trên bản sao, xem lỗi còn tái hiện không |
| Ngân sách thử nghiệm, tr. 9–10 | Cho phương án có AI và không AI cùng giới hạn truy vấn, thời gian và số lượt chạy bổ sung |

**Giới hạn suy luận.** Chưa tìm thấy phản ví dụ không có nghĩa đã chứng minh quan hệ nhân quả. Một điều kiện có thể xuất hiện trong mọi ca lỗi đã lưu vì các ca đó đều dùng chung một phiên bản dữ liệu. Với lỗi chập chờn, cùng cấu hình có thể vừa đạt vừa thất bại. Ghi số lần tái hiện và những yếu tố không cố định được, thay vì gán nguyên nhân chắc chắn sau một lần retry.

Trong phạm vi khóa luận, “tối thiểu” là mục tiêu loại bỏ chi tiết thừa khỏi lời giải thích. Không tuyên bố tìm được tập điều kiện tối thiểu trên toàn bộ không gian tham số. Không huấn luyện cây quyết định, tối ưu tham số hay xây dựng dịch vụ chẩn đoán hạ tầng riêng.

<a id="lich-su-chay"></a>

## 3. Cần lưu gì khi pipeline chạy bình thường?

Nếu chỉ thu thập log khi có lỗi, nhóm sẽ thiếu mốc so sánh. Một lượt đạt cần trả lời được **đã đọc gì, biến đổi bằng gì và căn cứ nào cho thấy đầu ra đạt**. Tận dụng metadata của Airflow, dbt, Iceberg và [kết quả đo chất lượng](chat-luong-du-lieu.md#cong-chat-luong), không sao chép toàn bộ giao dịch sang kho sự cố.

| Nhóm bằng chứng | Thông tin cần giữ | Dùng để phân biệt |
|---|---|---|
| Định danh | Môi trường, DAG, `run_id`, task, lần thử, lần gọi dbt | Retry của cùng task với một lượt nạp bù khác |
| Đầu vào | Bảng, khoảng đọc thực tế gồm phần đọc lùi, múi giờ, thời điểm quan sát nguồn, snapshot đầu vào nếu có | Dữ liệu chưa nhìn thấy với dữ liệu nằm ngoài khoảng đọc |
| Biến đổi | Phiên bản mã, schema, model, điều kiện lọc và khóa nối liên quan | Thay đổi logic với thay đổi dữ liệu |
| Đầu ra | Snapshot trước và sau ghi, số khóa phân biệt, nhóm KPI, `publication_id` và view | Bảng đã thay đổi với dữ liệu đã được công bố |
| Đánh giá | Mã và phiên bản quy tắc, phạm vi đo, kết quả, tham chiếu bằng chứng | Đầu ra thực sự đạt với đầu ra chưa được kiểm |

Thu ngay các thông tin dễ mất khi lần thử kết thúc, nhất là phạm vi trích xuất và kết quả Staging trước khi bị thay thế. Nếu không lưu được thời điểm commit, ghi **không biết**. `updated_at` là giá trị trên bản ghi, không chứng minh transaction đã commit lúc đó. Dữ liệu đọc được hôm nay cũng không chứng minh nó đã hiện diện lúc truy vấn hôm qua.

[Lịch sử thực thi](README.md#lich-su) chứa cả lượt bình thường. Kho sự cố chỉ giữ những vụ việc cần điều tra cùng giả thuyết, kết luận và kết quả xử lý. Liên kết chúng bằng mã lượt và tham chiếu bằng chứng. Không cần tạo sự cố giả cho mỗi lượt chạy tốt.

## 4. Chọn lượt đối chứng và tìm phản ví dụ

### 4.1. Khi nào hai lượt có thể so sánh?

1. Chọn câu hỏi cụ thể, chẳng hạn “đơn đủ điều kiện có mặt ở Silver sau bước tăng dần hay chưa?”. Không lấy kết quả sau đồng bộ so với kết quả trước đồng bộ.
2. Lọc lượt có cùng loại nạp, cùng định nghĩa nghiệp vụ, cùng mức chi tiết và bằng chứng đo hợp lệ. Một DAG xanh nhưng thiếu phép kiểm không phải mẫu đạt.
3. Chọn yếu tố muốn điều tra. Nếu nghi logic mới, ưu tiên cùng dữ liệu đầu vào nhưng khác phiên bản logic. Nếu nghi dữ liệu, giữ nguyên logic. Liệt kê mọi yếu tố khác còn thay đổi.
4. Nếu không có lượt tương đương, ghi thiếu đối chứng. Có thể đề nghị tái hiện trên bản sao; không tự chọn lượt gần nhất rồi xem như hai lượt giống nhau.

### 4.2. Ví dụ loại trừ một kết luận quá rộng

Giả sử các lượt sau dùng cùng định nghĩa tiền hoàn, cùng ngày nghiệp vụ và cùng phép kiểm DQ-A01. Bảng chỉ minh họa cách suy luận.

| Lượt | Phiên bản tổng hợp | Loại giao dịch trong tập thử | Kết quả theo nhóm cửa hàng |
|---|---|---|---|
| A | V1 | Có hoàn POS | Đạt |
| B | V2 | Có hoàn online, không có hoàn POS | Đạt |
| C | V2 | Có hoàn POS | Không đạt |

Lượt B bác bỏ phát biểu “dùng V2 thì mọi lượt đều sai”. Lượt A cho thấy có hoàn POS cũng chưa đủ gây lỗi. Tổ hợp V2 và hoàn POS đáng kiểm tra tiếp, nhưng ba lượt này chưa chứng minh lỗi nằm ở phép nối cửa hàng. Có thể chỉ tập C chứa thanh toán liên kết sai.

Phép thử hữu ích tiếp theo là giữ nguyên đầu vào của C và đối soát khóa trước và sau phép nối ở từng phiên bản trên bản sao. Nếu cùng V2 có lượt hoàn POS vẫn đúng, cần thu hẹp giả thuyết tiếp. Nếu V1 cũng sai trên chính tập C, không nên đề xuất quay về V1 chỉ dựa vào lượt A.

<a id="kiem-chung-gia-thuyet"></a>

## 5. Từ giả thuyết đến quyết định điều tra

Mỗi giả thuyết phải nói rõ **nếu đúng thì sẽ quan sát thấy gì và kết quả nào khiến nhóm đổi ý**. Ưu tiên phép kiểm phân biệt được nhiều cách giải thích mà không ghi dữ liệu.

| Giả thuyết | Dấu hiệu ủng hộ | Bằng chứng phản bác hoặc giới hạn |
|---|---|---|
| Lô trích xuất bỏ sót đơn | Đơn đủ điều kiện và đã nhìn thấy tại nguồn nhưng vắng trong lô tương ứng | Đúng phiên bản đơn đã có trong lô đó. Nếu chỉ có Staging của lượt sau thì chưa kết luận được |
| Silver làm mất đơn | Khóa có ở Bronze, đủ điều kiện giữ nhưng vắng ở Silver cùng lượt | Khóa vẫn có ở Silver; cần kiểm tiếp giá trị và điều kiện ghi nhận doanh thu |
| Mart phân bổ nhầm cửa hàng | Khóa đúng trước tổng hợp, lệch ngay sau phép nối hoặc nhóm | Khóa đã sai từ đầu vào, nên không thể quy lỗi riêng cho mart |
| BI đọc bản cũ | Bản mới đã được kiểm và công bố nhưng view thực tế đọc snapshot khác | View đọc đúng snapshot. Nếu biểu đồ vẫn sai, xét bộ lọc, quyền và thời điểm đọc |

Ghi kết quả vào hồ sơ sự cố: phát biểu đang xét, phạm vi, mã bằng chứng ủng hộ và phản bác, phép kiểm đã dùng, điều chưa biết và bước tiếp theo. Dùng các kết luận sau cho từng giả thuyết:

- **Bị bác bỏ:** có phản ví dụ hợp lệ cho đúng phát biểu đang xét. Không xóa dấu vết đã kiểm.
- **Có bằng chứng ủng hộ:** quan sát phù hợp nhưng chưa phân biệt được với cách giải thích khác. Nêu phép kiểm tiếp theo.
- **Đã xác nhận trong phạm vi thử:** có bằng chứng trực tiếp về cơ chế sai hoặc phép thử cô lập phân biệt được yếu tố nghi ngờ, với đầu vào và phép đo đã kiểm soát. Ghi rõ phạm vi hiệu lực.
- **Chưa đủ bằng chứng:** thiếu phiên bản, phép đo lỗi hoặc hết ngân sách điều tra. Chuyển kỹ sư thay vì tự mở rộng quyền truy cập.

### Vai trò của tác tử AI

Tác tử sắp xếp giả thuyết và đề nghị [công cụ chỉ đọc](README.md#agent). Worker kiểm tra tham số, quyền, kỳ và phiên bản của kết quả. Khi một giả thuyết bị bác bỏ, giữ phản ví dụ trong ngữ cảnh để tránh đề nghị lặp lại cùng phép kiểm. Nếu AI không phản hồi, các quy tắc và phép đối soát định sẵn vẫn chạy được.

Tác tử không được đổi ngưỡng để biến lỗi thành đạt, tự tạo SQL ghi, tự chạy lại DAG hoặc phê duyệt kế hoạch. Độ tự tin do mô hình tự báo không thay thế bằng chứng.

<a id="ca-dieu-tra"></a>

## 6. Ba ca điều tra trên hệ thống bán lẻ

### F08 — Thiếu giao dịch ngoài cửa sổ đọc lùi

**Câu hỏi:** đơn bị bỏ sót do thời điểm commit hay do một bước xử lý phía sau?

1. Kiểm tra đơn đủ điều kiện tại mốc đối soát. Đọc lại khoảng trích xuất thực tế của hai lượt liên tiếp, không chỉ đọc lịch DAG.
2. Trên bản sao thử nghiệm, giữ transaction chưa commit khi lượt đầu trích xuất. Sau đó commit và kiểm tra liệu `updated_at` đã nằm trước cận dưới của lượt kế tiếp hay chưa. Lưu mốc của từng bước. Đối chứng bằng một lượt có cùng dữ liệu nhưng commit trước khi trích xuất.
3. So khóa và phiên bản từ nguồn đến Staging, Bronze và Silver. Nếu đơn có ở Staging của đúng lượt thì giả thuyết bỏ sót tại bước trích không giải thích được lỗi đó.
4. Kiểm tra trạng thái sau đồng bộ. Nếu đơn đã xuất hiện đúng một lần và KPI khớp, ghi nhận cơ chế sẵn có đã khắc phục. Không phát lệnh bù và không tính đây là thành tích của AI.
5. Nếu vẫn thiếu và đã xác nhận nguồn đúng, chuyển khoảng cần bù cho bộ lập kế hoạch. Sau khi được phép xử lý, đối soát lại và kiểm tra chạy lặp không tăng KPI.

**Điểm cần nhớ:** mở rộng khoảng đọc rồi thấy đơn chỉ chứng minh phép đọc mới lấy được đơn. Muốn giải thích vì sao lượt cũ bỏ sót, cần biết cả thời điểm nhìn thấy giao dịch và biên của từng lần đọc.

### F09 — Tổng tiền hoàn đúng nhưng sai cửa hàng

Tiếp tục [ví dụ hai cửa hàng](chat-luong-du-lieu.md#f09). Chênh lệch trái dấu ở A và B là dấu hiệu để điều tra, chưa phải bằng chứng một khoản hoàn bị chuyển nhầm. Lần ngược từng khoản qua thanh toán, đơn và khóa cửa hàng; kiểm tra một khoản có bị nhân dòng khi nối không. So cả ngày hoàn và kênh trước khi kết luận sai cửa hàng.

Nếu đầu vào của hai mart đúng nhưng một mart bắt đầu sai tại bước tổng hợp, đề xuất kiểm tra logic của mart đó. Giữ mart còn lại làm đối chứng. Nếu logic sai, kỹ sư phải sửa trước khi dựng lại. Nếu cả hai cùng sai từ nguồn, chuyển người phụ trách nghiệp vụ, không cộng bù vào Gold.

**Điều kiện gây lỗi không phải phạm vi ghi.** Một phép nối sai có thể làm lệch hai nhóm nhưng model chỉ hỗ trợ dựng lại toàn bảng. Báo riêng nhóm bị ảnh hưởng, bảng thực sự phải ghi, dữ liệu phải bảo vệ và phạm vi cần kiểm chứng theo [mục 5.3](README.md#lineage).

### F10 — DAG lỗi sau công bố

Tách câu hỏi “bảo trì có hoàn tất không?” khỏi “BI đang phục vụ dữ liệu đúng không?”. Đối chiếu thứ tự `gold.publish`, sự kiện đồng bộ và task bảo trì. Xác minh các snapshot còn đọc được và BI trả đúng kỳ. Nếu các phép kiểm đạt, không dựng lại Gold chỉ để đổi trạng thái DAG. Nếu snapshot không đọc được, giữ mở sự cố dữ liệu và chuyển điều tra; không mặc định lỗi chỉ thuộc bảo trì.

<a id="danh-gia-rca"></a>

## 7. Thực nghiệm vừa đủ để đánh giá chẩn đoán

Giữ nguyên [các phương án A–D và bộ ca thử](README.md#ca-thu). Không tạo thêm một bộ thực nghiệm Machine Learning. B và D cùng có quy tắc, lịch sử lượt chạy, đồ thị và phép kiểm. Khác biệt cần đo là tác tử có giúp chọn giả thuyết và phép kiểm tốt hơn không.

| Thứ tự | Phép điều tra | Điều kiện dừng hoặc chuyển bước |
|---|---|---|
| 1. Đọc lịch sử | Metadata, kết quả quy tắc, phiên bản và phản ví dụ sẵn có | Dừng nếu đủ căn cứ; nếu chưa, chỉ rõ thông tin còn thiếu |
| 2. Đối soát chỉ đọc | Truy vấn định sẵn theo khóa và kỳ, giới hạn tài nguyên | Không dùng một truy vấn lỗi để kết luận dữ liệu sai |
| 3. Tái hiện cô lập | Thay một yếu tố trên bản sao, khôi phục trạng thái giữa các lượt | Chỉ thực hiện trong thực nghiệm được phép; nếu không cô lập được thì báo giới hạn |

Trước khi chạy, chốt cùng giới hạn thời gian, số truy vấn và số lần tái hiện cho B và D. Giữ đáp án cài lỗi ngoài lịch sử mà hai bên được đọc. Lưu cả các ca hết hạn, không kết luận và chẩn đoán sai. So riêng số lượt đọc metadata, truy vấn SQL và lần chạy pipeline vì chi phí khác nhau.

- **Đúng nguyên nhân:** chấm giả thuyết xếp đầu theo đáp án đã chốt. Báo riêng trường hợp tìm đúng tầng nhưng chưa giải thích được cơ chế. Ca có đáp án mà không kết luận vẫn nằm trong mẫu số.
- **Chất lượng bằng chứng:** kiểm người đọc có lần lại được từ kết luận đến phép đo đúng lượt không và có phản ví dụ hợp lệ nào bị bỏ qua không. Với ca cố ý thiếu chứng cứ, chấm khả năng dừng đúng thay vì buộc đoán.
- **Chi phí:** báo thời gian tới kết luận đúng, số phép thử từng loại và chi phí AI nếu đo được. Ghi riêng ca chưa có kết luận đúng khi hết ngân sách.
- **Phục hồi:** chấm độc lập theo [kiểm chứng nghiệp vụ](README.md#doi-chung). Một ca được chẩn đoán đúng nhưng chưa sửa vẫn là chưa phục hồi; một ca tự hết sau retry chưa chứng minh chẩn đoán đúng.

Ưu tiên tái hiện F08 và F09. Dùng F10 để kiểm tra hệ thống không đề xuất ghi ngoài nhu cầu và F14 để kiểm tra khả năng dừng khi thiếu bằng chứng. Đây là kế hoạch đánh giá, chưa phải kết quả thực nghiệm.
