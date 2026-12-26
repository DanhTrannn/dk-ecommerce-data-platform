# Giám sát và chất lượng dữ liệu

[← Data Quality trong kiến trúc tổng thể](README.md#data-quality) · [Tiếp: quản lý sự cố](README.md#su-co)

Tài liệu này đặc tả cách quyết định cho nạp, chặn công bố và phát hiện sai lệch sau công bố. Kế thừa hai cổng kiểm soát từ [Data Quality Engineering](README.md#tham-khao) và nguyên tắc tách phát hiện, quyết định, xác minh của [Kumar](README.md#kumar).

**Tình huống mở đầu: vì sao báo cáo toàn chuỗi đúng mà quản lý cửa hàng vẫn khiếu nại?** Giả sử cùng ngày, cùng kênh POS, một khoản hoàn 30.000 VND của cửa hàng A bị tính sang B. Bảng dưới là ví dụ minh họa cho F09, không phải kết quả chạy trên dữ liệu `1m`.

| Phạm vi | Nguồn đối chứng | Báo cáo | Báo cáo trừ nguồn |
|---|---:|---:|---:|
| Cửa hàng A | 120.000 | 90.000 | −30.000 |
| Cửa hàng B | 80.000 | 110.000 | +30.000 |
| Toàn chuỗi | 200.000 | 200.000 | 0 |

Nếu báo cáo trừ tiền hoàn khỏi doanh thu, A thấy doanh thu thuần cao hơn thực tế, B thấy thấp hơn. Tổng toàn chuỗi che mất cả hai sai lệch. Vì thế, trước khi viết SQL cần hỏi **ai dùng số liệu để quyết định việc gì và cần đúng đến mức nào?** Với quản lý cửa hàng, kiểm tra tổng toàn chuỗi chưa đủ.

Trong khóa luận, **Data Quality** xác định dữ liệu cần thỏa điều kiện nào và đo xem điều kiện đó có đạt không. **Data Observability** cung cấp dấu vết để tìm lần chạy, bảng và phiên bản bắt đầu sai. **Self-Healing** dùng bằng chứng đó để chọn cách phục hồi được phép, rồi yêu cầu đo lại. Biết hai cửa hàng lệch tiền chưa đủ để kết luận một khoản hoàn bị gán sai, càng chưa đủ để tự chuyển tiền giữa hai nhóm.

Đọc theo câu hỏi: [Đo cái gì?](#quy-tac-chat-luong) · [Khi nào chặn?](#cong-chat-luong) · [Bất thường có phải lỗi?](#mo-rong-chat-luong) · [Theo một ca từ phát hiện đến đóng sự cố](#f09) · [Cách nghiệm thu](#nghiem-thu-dq).

<a id="giam-sat"></a>

## 3. Giám sát và phát hiện sự cố

### 3.1. Tín hiệu đầu vào

| Nguồn | Dữ liệu cần thu thập | Câu hỏi cần trả lời |
|---|---|---|
| Airflow | `dag_id`, `run_id`, `task_id`, lần thử, trạng thái, thời gian, kỳ dữ liệu, log đã lọc | Tác vụ nào thực sự thất bại? Tác vụ nào chỉ bị chặn do phụ thuộc? |
| dbt | Phiên bản dự án, model, test, trạng thái, thời lượng, số vi phạm khi có | Lỗi thực thi SQL hay dữ liệu không đạt quy tắc? |
| Iceberg | Bảng, schema, snapshot, thời điểm ghi, trạng thái đọc | Có dữ liệu đã ghi trước khi tác vụ báo lỗi không? |
| PostgreSQL và Trino | Số dòng, tập khóa, tổng tiền, sổ kho theo phạm vi đối soát | Sai lệch xuất hiện đầu tiên ở tầng nào? |
| Lớp công bố và Superset | `publication_id`, ngày nghiệp vụ, view, dataset, biểu đồ và kết quả truy vấn theo vai trò | BI đang đọc đúng kỳ và đúng phạm vi quyền không? |

Mỗi quan sát giữ thời điểm thu thập, môi trường, phiên bản mã, mã lượt chạy và tham chiếu bằng chứng. Không đồng nhất kỳ Airflow với ngày ghi nhận doanh thu hay ngày hoàn tiền.

**Ba mốc thời gian cần phân biệt.** Ví dụ một đơn được ghi nhận doanh thu ngày 5, hoàn tiền ngày 8 và được nạp bù ngày 10. Ngày 10 cho biết hệ thống xử lý lúc nào; ngày 8 mới là ngày cần đối soát khoản hoàn. Nếu kiểm tra mỗi báo cáo ngày 10 sau nạp bù, hệ thống có thể bỏ qua đúng nhóm bị ảnh hưởng. Quy tắc phải ghi rõ ngày nghiệp vụ theo giờ Việt Nam và mốc dữ liệu nguồn mà lượt chạy được phép nhìn thấy.

Tương tự, **snapshot** xác định phiên bản của một bảng, còn `publication_id` xác định đợt công bố. Cần ghi ánh xạ từ đợt công bố tới snapshot của từng bảng. Chỉ ghi tên bảng thì khi kiểm tra lại sau lần ghi kế tiếp, người điều tra có thể đọc nhầm phiên bản đã được sửa.

### 3.2. Phương pháp phát hiện

1. **Theo sự kiện:** đề xuất callback gửi sự kiện ngắn tới API khi tác vụ thất bại. Không chạy chẩn đoán AI hoặc điều khiển phục hồi ngay trong callback.
2. **Theo lịch:** worker đọc lại trạng thái Airflow để bù sự kiện bị bỏ sót và phát hiện kỳ chưa chạy. Một lịch riêng kiểm tra độ mới của BI và đối soát dữ liệu, kể cả khi DAG thành công.
3. **Chống nhiễu:** ghi nhận từng lần thử nhưng không phát lệnh mới khi Airflow còn retry. Gắn các tác vụ `upstream_failed` với sự cố liên quan nếu có đường phụ thuộc phù hợp. Giữ riêng các lỗi độc lập trong cùng lượt chạy.

| Phép kiểm | Tần suất khởi điểm đề xuất |
|---|---|
| Trạng thái DAG và task | 30 giây |
| Tác vụ quá hạn và khả năng kết nối dịch vụ | 1 phút |
| Độ mới của kỳ công bố | 5 phút, xét lịch và hạn công bố đã cấu hình |
| Kiểm tra dữ liệu vừa xử lý | Sau mỗi kỳ, trước công bố và đọc lại sau công bố |
| Đối soát sâu lịch sử | Theo lịch riêng hoặc khi nghi ngờ thiếu dữ liệu |

Các khoảng trên là tham số thử nghiệm, không phải cam kết độ trễ. Không quét toàn bộ lịch sử ở mỗi lần đọc trạng thái. Không báo thiếu dữ liệu chỉ vì một kỳ không có giao dịch mới.

### 3.3. Lưu bằng chứng trước khi mất ngữ cảnh

Hiện `dbt_env()` đặt thư mục kết quả theo `run_id` và tên tác vụ. Khi thu thập, cần gắn thêm DAG, lần thử và mã lần gọi dbt để phân biệt các lần chạy lại. Trích những trường cần thiết ngay sau khi tác vụ kết thúc; không giả định worker bên ngoài đọc được thư mục tạm của Airflow. Nếu không có kết quả do tiến trình dừng sớm, ghi nhận là **thiếu bằng chứng**, không mặc định phép kiểm đã đạt.

<a id="quy-tac-chat-luong"></a>

### 3.4. Quy tắc và phép đo chất lượng dữ liệu

#### Từ yêu cầu nghiệp vụ đến phép kiểm

Lấy yêu cầu “mọi đơn thuộc kỳ phải xuất hiện đúng một lần ở Silver”. Câu này chứa hai điều kiện độc lập: không bỏ sót đơn và không nhân bản đơn. Tách chúng ra giúp người vận hành biết phải điều tra cửa sổ trích xuất hay bước ghi lặp.

| Khái niệm | Ý nghĩa | Áp dụng cho đơn hàng |
|---|---|---|
| Chiều chất lượng | Khía cạnh cần đánh giá | Đầy đủ và duy nhất |
| Quy tắc | Điều phải đúng trong phạm vi xác định | Mỗi khóa đủ điều kiện có đúng một dòng ở bảng đơn đang hiệu lực |
| Chỉ số | Đại lượng quan sát được | Số khóa thiếu, số khóa thừa, số nhóm trùng |
| Ngưỡng | Ranh giới đạt hoặc không đạt | Từng số đếm phải bằng 0 |
| Chính sách | Hành động có thẩm quyền khi không đạt | Chặn công bố, lưu khóa sai và chuyển điều tra |

**Mức chi tiết của một dòng**, hay grain, quyết định khóa dùng để kiểm. Một đơn có nhiều sản phẩm nên `order_id` lặp ở bảng chi tiết có thể hoàn toàn đúng. Áp dụng quy tắc duy nhất của bảng đơn sang bảng chi tiết sẽ chặn nhầm giao dịch hợp lệ. Tương tự, không lấy số dòng của mart theo sản phẩm so trực tiếp với mart theo cửa hàng.

<a id="tu-quy-tac-den-ket-qua"></a>

#### Từ quy tắc đến kết quả kiểm tra

Theo [Schelter và cộng sự](README.md#schelter), có thể khai báo **điều phải đúng** riêng với **cách tính số liệu**. Chẳng hạn, khi kiểm tra lô đơn hàng đã nạp đủ chưa, nhóm tổ chức công việc như sau:

| Thành phần | Trách nhiệm | Ví dụ cho DQ-C01 |
|---|---|---|
| Quy tắc | Nêu yêu cầu, phạm vi và phiên bản áp dụng | Mỗi đơn nguồn đủ điều kiện phải có mặt ở Silver tại mốc đối soát |
| Phép tính (Analyzer) | Đọc dữ liệu và tính đại lượng cần kiểm | Tìm các khóa nguồn không có ở đích trong phạm vi đã chốt |
| Chỉ số (Metric) | Ghi giá trị thực tế, đơn vị và tham chiếu bằng chứng | Số khóa thiếu và tập khóa tương ứng |
| Ràng buộc (Constraint) | So giá trị đo với điều kiện đạt | Số khóa thiếu phải bằng 0. Đánh giá riêng khóa thừa |
| Nhóm kiểm tra (Check) | Tập hợp các ràng buộc cùng phục vụ một quyết định | Kiểm đủ đơn, không thừa khóa và không trùng đơn |
| Cổng chất lượng | Xác nhận đủ bằng chứng và áp dụng chính sách | Chặn nếu thiếu đơn hoặc không đọc được nguồn, nhưng ghi hai lý do khác nhau |

Kỹ sư khai báo chỉ số, điều kiện và mức chặn trong `dq_rules`. Các phép tính dùng SQL, dbt hoặc Python đã được duyệt. Một lần đo có thể phục vụ nhiều quy tắc **trong cùng lần đánh giá** nếu định nghĩa, tập dữ liệu, bộ lọc và phiên bản trùng khớp. Mỗi quy tắc vẫn có kết quả riêng. Nếu truy vấn lỗi, không được thay số khóa chưa đo được bằng 0.

**Đầy đủ ở cột khác đầy đủ giữa hai bảng.** Nguồn có `A, B, C, D`, Silver chỉ có `A, B, D`. Cột `order_id` ở Silver không có giá trị thiếu, nhưng DQ-C01 phải báo mất đơn `C`. Vì vậy nhóm ghi riêng số giá trị có mặt trên số dòng cần điền và số khóa nguồn tìm thấy trên số khóa nguồn đủ điều kiện. Phép đo thứ nhất không thay thế phép đo thứ hai.

**Phân biệt không có nghĩa là chỉ xuất hiện một lần.** Với `A, B, B, C, D`, tập giá trị phân biệt gồm `A, B, C, D` (Distinctness: 4/5). Theo định nghĩa ở trang 4 của bài báo, Uniqueness lấy số giá trị xuất hiện đúng một lần chia cho số giá trị phân biệt. Chỉ `A, C, D` xuất hiện đúng một lần nên tỷ lệ này là 3/4. DQ-U01 vẫn chặn vì `B` bị trùng. Khi điều tra, trả lại khóa `B` và số lần xuất hiện thay vì chỉ báo một tỷ lệ.

#### Danh mục quy tắc dùng chung

**Phần bắt buộc (P0).** Dùng danh mục quy tắc để trả lời hai câu hỏi: dữ liệu có đủ điều kiện đi tiếp không và sau phục hồi còn sai ở đâu? Tái sử dụng các phép kiểm SQL, dbt và Python hiện có. Mỗi quy tắc có mã, phiên bản, yêu cầu nghiệp vụ, người phụ trách, bảng và khóa đo, điều kiện chọn dữ liệu, kỳ và múi giờ, nguồn đối chứng, công thức, ngưỡng, mức độ ảnh hưởng và chính sách chặn hoặc cảnh báo. Quy định rõ cách xử lý `NULL`, chuỗi rỗng, khóa trùng và mẫu số bằng 0.

Các mã dưới đây là đề xuất cho dữ liệu bán lẻ, không phải mã kiểm tra đã triển khai. Phạm vi đầu tiên là đơn hàng và doanh thu; dùng tồn kho để thử khả năng áp dụng sang nghiệp vụ khác.

| Mã và khía cạnh | Phép đo theo phạm vi đã chốt | Quyết định đề xuất |
|---|---|---|
| DQ-C01 · Đầy đủ | So tập `order_id` đủ điều kiện tại nguồn với tập đã nạp; liệt kê riêng khóa thiếu và thừa | Chặn nếu có chênh lệch trong phạm vi kiểm tra; đối soát lịch sử riêng cho F08 |
| DQ-V01 · Hợp lệ | Đếm đơn có trạng thái rỗng hoặc ngoài danh mục nghiệp vụ có hiệu lực | Chặn nếu có đơn vi phạm |
| DQ-U01 · Duy nhất | Đếm nhóm `order_id` xuất hiện nhiều lần trong cùng phiên bản bảng đơn hàng | Chặn nếu có nhóm trùng, kể cả khi tổng số dòng khớp nguồn |
| DQ-S01 · Nhất quán | So tồn cuối ngày với sổ kho theo địa điểm và biến thể, cùng ngày chốt (F07) | Chặn nếu có nhóm lệch khi quy tắc áp dụng |
| DQ-A01 · Chính xác so với nguồn | So tiền hoàn thành công của đơn đã ghi nhận doanh thu ở PostgreSQL với từng mart theo ngày hoàn giờ Việt Nam, kênh và cửa hàng (F09) | Chặn nếu bất kỳ nhóm nào lệch dù tổng tiền khớp |
| DQ-T01 · Kịp thời | So thời điểm BI đọc được đúng kỳ với hạn công bố đã cấu hình | Cảnh báo khi quá hạn; không chặn bản hợp lệ chỉ vì đến muộn |

Với DQ-C01, tỷ lệ đầy đủ là số khóa nguồn khác nhau có mặt ở đích chia cho số khóa nguồn khác nhau đủ điều kiện. Nếu nguồn được xác nhận rỗng, không tính tỷ lệ; vẫn kiểm tra đích có khóa thừa hay không. Không đọc được nguồn khác với nguồn rỗng. `matches_bronze` kiểm tra tập khóa hai chiều (F06), không thay thế kiểm tra trùng hoặc đối chiếu với PostgreSQL.

Lưu số đo, đơn vị, tử số và mẫu số nếu có, số vi phạm, khóa hoặc nhóm lệch và tham chiếu bằng chứng. Khi một đơn vi phạm nhiều quy tắc, báo riêng số lượt vi phạm và số đơn bị ảnh hưởng theo khóa phân biệt. Không cộng số đơn với số nhóm hoàn tiền. Tác tử chỉ nhận số liệu tổng hợp và bằng chứng đã lọc, không nhận bản ghi giao dịch thô.

#### Cách tính và đọc kết quả của sáu chiều

**1. Đầy đủ — có bỏ sót đối tượng nào không?** Giả sử cùng mốc đọc, nguồn có các đơn `A, B, C, D`, đích có `A, B, B, D`. Hai bên đều có bốn dòng. Tuy nhiên, giao của hai tập khóa chỉ có `A, B, D`, nên tỷ lệ đầy đủ là 3/4 = 75%. Phép trừ tập nguồn cho tập đích chỉ ra `C` bị thiếu. Phép trừ ngược tìm khóa thừa, không tìm được bản sao thứ hai của `B`.

Khi nạp tăng dần, chỉ so các khóa và phiên bản cần phản ánh từ cửa sổ đọc với trạng thái tương ứng ở đích. Không lấy toàn bộ Silver trừ một lô thay đổi rồi gọi mọi đơn cũ là khóa thừa. Một đơn đã có ở đích nhưng chưa nhận cập nhật vẫn có thể vượt kiểm tra tập khóa. Phải đối chiếu thêm nội dung thay đổi hoặc chỉ tiêu bị tác động.

**2. Hợp lệ — giá trị có được phép không?** Với trạng thái đơn, tách lý do thiếu giá trị, chuỗi chỉ có khoảng trắng và giá trị ngoài danh mục. Đếm số đơn không hợp lệ trên số đơn cần kiểm. Không thay giá trị thiếu bằng trạng thái phổ biến nhất. Một trạng thái nằm trong danh mục vẫn có thể sai với giao dịch thật; phép kiểm này chỉ chứng minh giá trị được phép.

**3. Duy nhất — một đối tượng có bị ghi nhiều lần không?** Nhóm theo khóa trong cùng phiên bản bảng. Ở ví dụ trên, `B` tạo một nhóm trùng, gồm hai dòng và một dòng dư. Ba cách đếm trả lời ba câu hỏi khác nhau. Khóa rỗng phải được báo riêng, không để phép đếm khóa phân biệt bỏ qua. Nếu hai bản sao khác tiền, không tự lấy bản có thời gian mới nhất khi chưa có quy tắc xác định bản đúng.

**4. Nhất quán — hai cách biểu diễn có khớp nhau không?** Với F07, cộng biến động có dấu `quantity_delta` từ đầu sổ tới hết ngày chốt của báo cáo, theo loại địa điểm, cửa hàng và biến thể. So với `closing_qty` của đúng ngày đó. Chỉ cộng phát sinh trong ngày sẽ thiếu số dư từ trước. Giữ cả nhóm chỉ có ở một phía và so khóa cửa hàng có thể rỗng theo cùng quy ước. Sổ và bảng tồn khớp nhau chưa chứng minh hàng thực trong kho khớp sổ.

**5. Chính xác — có khớp căn cứ độc lập không?** Với F09, tính chênh lệch VND của từng mart so với nguồn theo từng nhóm. Quy tắc đạt khi không còn nhóm lệch, không phải khi tổng các chênh lệch bằng 0. Nếu cả hai mart cùng lấy dữ liệu từ một bảng thiếu đơn, chúng có thể khớp nhau nhưng cùng sai. Đó là lý do cần [đường đối chứng độc lập](README.md#doi-chung). Nếu chính nguồn có tranh chấp, chỉ được kết luận kết quả có khớp nguồn hay không.

**6. Kịp thời — người dùng đọc được đúng kỳ lúc nào?** Đo từ hạn công bố đã cấu hình đến lần đầu xác nhận BI đọc đúng kỳ. Ghi riêng độ trễ dương nếu quá hạn. Khi chưa đọc được, ghi đang chờ hoặc đã quá hạn tại thời điểm quan sát, chưa có thời gian hoàn tất. Nếu thăm dò theo lịch, đây là thời điểm quan sát đầu tiên, không phải thời điểm chính xác view được thay. Dashboard mở nhanh nhưng vẫn hiện kỳ cũ không đạt yêu cầu về độ mới.

Không gộp sáu chiều thành điểm trung bình để quyết định công bố. Đúng hạn không bù được việc thiếu đơn; ngược lại, chặn một bản đã đúng chỉ vì đến muộn sẽ kéo dài thời gian người dùng phải đọc kỳ cũ.

#### Ví dụ một mục trong danh mục quy tắc

Danh mục lưu **định nghĩa**, không lưu số tiền đo được của từng ngày. Dưới đây là mẫu đề xuất cho DQ-A01. Khi thay đổi điều kiện ghi nhận, cần tạo phiên bản mới và ghi ngày hiệu lực để giải thích được các quyết định cũ.

| Thuộc tính | Đặc tả DQ-A01 |
|---|---|
| Người chịu trách nhiệm | Nghiệp vụ tài chính xác nhận cách ghi nhận; kỹ sư dữ liệu duy trì phép đo |
| Tập nguồn | Khoản hoàn thành công có thời điểm hoàn, liên kết được với thanh toán và đơn đủ điều kiện ghi nhận doanh thu; kiểm tra riêng liên kết thiếu hoặc nhân dòng |
| Khóa so sánh | Ngày hoàn theo `Asia/Ho_Chi_Minh`, kênh, cửa hàng. Không biến nhóm không gắn cửa hàng thành một cửa hàng thật |
| Đích | `mart_sales_daily` và `mart_product_sales_daily`, cộng gộp riêng từng mart về cùng khóa trước khi so |
| Đại lượng | Tiền hoàn theo nhóm tính bằng VND chưa làm tròn, chênh lệch có dấu, số nhóm sai và các khóa không ghép được |
| Điều kiện đạt | Không chênh lệch tiền và không thiếu nhóm có khoản hoàn phải ghi nhận. Dòng doanh thu không có khoản hoàn không mặc nhiên là khoản hoàn thừa |
| Thiếu bằng chứng | Không truy cập được nguồn hoặc không xác nhận được mốc đọc: không kết luận số tiền đúng, không thay giá trị chưa biết bằng 0 |
| Phản ứng | Chặn bản chờ công bố khi vi phạm. Nếu phát hiện sau công bố, xác định bản đang phục vụ và chuyển xử lý sự cố; không tự ghi ngược vào nguồn |

<a id="kiem-tra-bien-doi"></a>

#### Kiểm tra trước và sau phép biến đổi

**Chất lượng dữ liệu** trả lời “ngày hoàn trên báo cáo có đúng không?”. **Chất lượng pipeline** trả lời “quy trình chuyển đổi có giữ đúng ngày hoàn khi giao dịch sát nửa đêm, kể cả lúc chạy lại không?”. Một ngày báo cáo đúng chưa chứng minh cách chuyển đổi đúng nếu hôm đó không có giao dịch gần biên ngày. Vì vậy, nhóm chọn [các biến thể có chủ đích](README.md#bien-the-du-lieu) theo gợi ý từ [Foidl và cộng sự](README.md#foidl). Các phép kiểm này cung cấp bằng chứng cho hai cổng hiện có trong thiết kế, không tạo thêm cổng.

**F05a và F05b — đọc được chưa chắc giữ đúng ý nghĩa.** Trước khi ghi Bronze, so tên cột và kiểu nguồn với kiểu đích được phép. Nếu dữ liệu không thể chuyển sang kiểu đích, ghi rõ cột lỗi và chặn lô liên quan. Nếu chuyển được, vẫn cần đối soát giá trị mà nghiệp vụ sử dụng.

Ví dụ F05b: một khoản hoàn hoàn tất lúc 18:30 UTC ngày 8/6, tức 01:30 ngày 9/6 theo giờ Việt Nam. Nếu chỉ lấy phần ngày ở UTC, kết quả là 8/6. Cột vẫn đúng kiểu ngày, không rỗng và tổng tiền cả hai ngày vẫn khớp. DQ-A01 phải tính ngày từ thời điểm gốc theo `Asia/Ho_Chi_Minh` bằng đường đối chứng độc lập rồi so cả ngày 8 và 9. Thử thêm giao dịch không đổi ngày giữa hai múi giờ để xác nhận quy tắc không báo sai mọi giao dịch.

**F06a — số dòng bằng nhau chưa chắc đủ đơn.** Dùng lại ví dụ `A, B, C, D` và `A, B, B, D` ở trên. DQ-C01 phải chỉ ra `C` bị thiếu, DQ-U01 phải chỉ ra `B` bị trùng. Giữ hai kết quả riêng để điều tra, không bù trừ số dòng thiếu với số dòng dư.

**F09a — kiểm tra số lần mỗi giao dịch được tính sau phép nối.** Một đơn có hai khoản hoàn hợp lệ thì sau khi nối có thể có hai dòng. Điều đó không sai nếu mỗi dòng biểu diễn một khoản hoàn. Lỗi xảy ra khi mỗi dòng mang theo toàn bộ giá trị đơn và bước sau cộng giá trị đó hai lần.

| Điểm kiểm | Cần xác nhận |
|---|---|
| Trước khi nối | Xác định một dòng biểu diễn đơn, thanh toán hay khoản hoàn. Chốt tập đơn và khoản hoàn đủ điều kiện tại cùng mốc |
| Sau khi nối | Mỗi khoản hoàn phải liên kết đúng một lần với đơn tương ứng. Tìm riêng khóa mất liên kết và khóa xuất hiện nhiều lần |
| Sau tổng hợp | Đối soát riêng doanh thu trước hoàn theo ngày ghi nhận và tiền hoàn theo ngày hoàn. Không chỉ so doanh thu thuần vì các sai lệch có thể triệt tiêu nhau |

Trong mart doanh thu hiện tại, bán hàng và hoàn tiền được tính ở các nhánh riêng rồi hợp nhất. F09a là lỗi chủ động tạo trên bản sao để thử khả năng phát hiện, không phải kết luận model hiện tại có lỗi. Không dùng `DISTINCT` trên số tiền để sửa vì hai khoản hoàn khác nhau có thể bằng tiền nhau.

Sau khi sửa logic, chạy lại trên cùng đầu vào và so với đáp án độc lập. Lặp yêu cầu phục hồi để xác nhận không sinh thêm đóng góp vào KPI. **Tái lập** giúp kiểm tra cùng điều kiện có cho kết quả tương đương; **chạy lặp an toàn** yêu cầu áp dụng lại thao tác không làm dữ liệu bị tính thêm lần nữa.

<a id="kiem-tra-tang-dan"></a>

#### Kiểm tra lô mới, dữ liệu đã hợp nhất và lịch sử (P0)

Giả sử một cột cần theo dõi có số liệu minh họa sau. Lô này chỉ thêm dòng mới, không ghi đè dòng cũ.

| Phạm vi | Số dòng có giá trị | Số dòng cần điền | Tỷ lệ đầy đủ |
|---|---:|---:|---:|
| Trước khi nạp | 990 | 1.000 | 99% |
| Riêng lô mới | 5 | 10 | 50% |
| Sau khi nạp | 995 | 1.010 | 98,51% |

Nếu chỉ nhìn tỷ lệ sau nạp thì khó nhận ra một nửa lô mới đang thiếu giá trị. Ngược lại, số đo của lô mới không nói được dữ liệu cũ đã đúng chưa. Không lấy trung bình hai tỷ lệ vì hai mẫu có kích thước khác nhau.

- **Lô vừa đọc:** đo trước khi hợp nhất, giữ giới hạn cửa sổ, lần thử và số dòng nhận được. Lô có thể chứa lại những đơn đã nạp do đọc lùi.
- **Dữ liệu sau hợp nhất:** kiểm trạng thái cuối của các khóa bị tác động trên snapshot mới. Nếu chỉ đo một nhóm, ghi rõ nhóm đó; không gắn nhãn toàn bảng. Với khóa mới, cần xét cả bản ghi đã tồn tại để phát hiện trùng qua hai lô.
- **Lịch sử:** `dq_metric_history` cho biết kết quả của từng kỳ và từng lần đánh giá. Khi so xu hướng, chọn các kỳ cùng định nghĩa, mức chi tiết và phiên bản quy tắc. Không tính lượt thử lại thành một kỳ nghiệp vụ mới.

**Khi nào được cộng dồn?** Chỉ cộng tử số và mẫu số nếu các phần dữ liệu không giao nhau, dùng cùng định nghĩa và không có sửa, xóa hoặc phát lại phần đã tính. Đây là cách lưu trạng thái phục vụ tính toán, khác với lưu lịch sử để giải thích kết quả. Bản thử nghiệm không cần bộ lưu trạng thái riêng.

Silver dùng `merge` theo khóa. Khi đơn chuyển trạng thái, lô mới chứa một phiên bản khác của cùng đơn chứ không phải một đơn mới. Khi nạp bù, phạm vi có thể chồng lên kỳ đã kiểm. Trong cả hai trường hợp, [tính lại phần chịu ảnh hưởng](pham-vi-phuc-hoi.md#do-lai-chi-so). Nếu không biết đầy đủ phạm vi thay đổi, đo lại rộng hơn hoặc ghi chưa đủ bằng chứng. Vẫn duy trì đối soát lịch sử độc lập để tìm giao dịch ngoài cửa sổ đọc.

<a id="gom-phep-do"></a>

#### Gom các phép đo tương thích (P1)

Trên cùng bảng đơn, cùng snapshot và bộ lọc, có thể tính số dòng, số trạng thái thiếu và thời điểm cập nhật nhỏ nhất, lớn nhất bằng một truy vấn tổng hợp. Cách này tạo cơ hội dùng chung lần đọc dữ liệu. Đo số byte Trino thực sự đọc để kiểm tra hiệu quả, không suy từ số câu SQL.

Giữ riêng việc tìm nhóm khóa trùng và đối soát liên bảng nếu phép nối làm thay đổi số dòng. Không gom đường tính KPI độc lập vào chính truy vấn tạo mart. Kết quả khảo sát chỉ gợi ý quy tắc cho người phụ trách duyệt, không thay đổi điều kiện chặn đang áp dụng.

<a id="cong-chat-luong"></a>

### 3.5. Kiểm soát trước khi nạp và công bố

Hai cổng kiểm soát chất lượng (Quality Gate) nằm trong luồng Airflow, không chờ AI hay lượt quét định kỳ của worker. Cổng quyết định **dữ liệu có được đi tiếp**; [chính sách phục hồi](README.md#chinh-sach) quyết định **ai được làm gì khi bị chặn**.

| Điểm kiểm soát | Đã có tại `dd7ab5c` | Phần P0 cần bổ sung |
|---|---|---|
| Trước Bronze | DAG khởi tạo có `reconcile` sau Staging, kiểm tra số dòng, tổng tiền theo bảng và sổ kho. Các DAG hằng ngày và đồng bộ không có cùng bước này | Chọn phép kiểm theo cách nạp: tập danh mục được thay, cửa sổ tăng dần gồm phần đọc lùi và nạp bù, hoặc tập khóa thay đổi khi đồng bộ. Chặn trước khi ghi nếu bằng chứng bắt buộc không đạt |
| Trước công bố | Khởi tạo, tăng dần và đồng bộ có `gold.tests` trước `gold.publish`. DAG danh mục `full_daily` không tự công bố | Kiểm đủ kết quả Silver và Gold áp dụng cho bản sắp công bố, kể cả đầu vào danh mục liên quan. So lại snapshot ngay trước khi thay view; nếu đã đổi, phải kiểm tra lại |

Riêng luồng đồng bộ, `detect_deletes` hiện đánh dấu xóa ngay trên Bronze. Phải kiểm tra tập khóa nguồn trước khi đánh dấu, không đợi đến bước nạp Bronze. Nếu chưa xác nhận đọc đủ khóa, không được diễn giải khóa vắng mặt là giao dịch đã bị xóa.

Chốt trước danh sách phép kiểm theo phiên bản quy tắc, DAG và phạm vi. Đối chiếu từng mã với đúng lượt, lần thử, lần gọi dbt nếu có, kỳ và phiên bản đầu vào. Không suy ra danh sách dự kiến từ chính kết quả nhận được. Lưu mọi lần thử nhưng chỉ xét một kết quả hợp lệ cho mỗi phép kiểm trong lần đánh giá đã chọn. Thiếu, trùng, sai lượt hoặc dùng lại kết quả cũ đều làm bộ bằng chứng không hợp lệ và chặn chuyển bước.

- `PASS`: đạt. Mọi quy tắc bắt buộc phải đạt mới được đi tiếp.
- `WARN`: có vi phạm nhưng chính sách đã chỉ định là cảnh báo. Lưu lý do và thông báo cho người phụ trách; không hạ mức lỗi bắt buộc theo đề nghị của AI.
- `FAIL`: đã đo và phát hiện vi phạm chặn. Giữ bằng chứng và mở hoặc cập nhật sự cố.
- `ERROR` hoặc `NOT_EVALUATED`: phép đo lỗi hoặc chưa thực hiện. Chặn nếu thiếu bằng chứng bắt buộc, điều tra phép đo trước khi kết luận dữ liệu sai.

Khi bị chặn trước công bố, không thay view và phải đọc lại kỳ tốt gần nhất nếu đã có. Nếu lỗi xảy ra trong lúc thay view, xử lý theo [mục 10.3](README.md#cong-bo-gold); không giả định nhiều bảng Iceberg được công bố trong cùng một transaction. Sau công bố, đối soát định kỳ độc lập với cửa sổ nạp để phát hiện giao dịch nằm ngoài khoảng đọc lùi, kể cả khi các phép kiểm trong kỳ đều đạt.

#### Vì sao cần hai cổng và một lần đọc lại?

- **Đầu vào:** ngăn một lần trích xuất thiếu làm thay đổi trạng thái được dùng để xử lý tiếp. Nếu mất kết nối giữa chừng khi đọc danh sách khóa, việc đánh dấu xóa theo phần đã đọc có thể biến sự cố mạng thành mất dữ liệu phân tích.
- **Trước công bố:** đầu vào đúng vẫn có thể bị nhân dòng khi nối hoặc sai nhóm khi tổng hợp. Bản Gold mới có thể đã ghi xong nhưng chưa được phép phục vụ. Chặn tại đây không có nghĩa các bảng đã ghi được hoàn tác.
- **Sau công bố:** chỉ lúc này mới quan sát được view và biểu đồ thật dưới quyền người dùng. Kiểm tra ở đây có thể phát hiện sự cố đã ảnh hưởng người dùng, không thể thay thế cổng phòng ngừa trước đó.

**Cách đọc quyết định.** Giả sử một lượt bắt buộc kiểm đủ khóa, khóa trùng và tiền hoàn. Nếu nhận ba kết quả “đủ khóa, đủ khóa, tiền hoàn” đều đạt, đếm số kết quả sẽ cho qua nhầm. So danh sách có cả số lần xuất hiện sẽ chỉ ra kiểm trùng khóa chưa chạy. Vì vậy cổng phải kiểm cả tính đầy đủ của bằng chứng trước khi xét dữ liệu.

| Tình huống | Quyết định | Việc cần làm tiếp |
|---|---|---|
| Đủ kết quả đúng phiên bản, mọi kiểm tra bắt buộc đạt | Cho qua | Ghi quyết định gắn với bản được kiểm |
| Có thêm cảnh báo thuộc danh sách được phép | Cho qua kèm cảnh báo | Gửi người phụ trách; không đổi cảnh báo thành đạt |
| Vừa có cảnh báo vừa có nhóm lệch tiền | Chặn | Giữ cả hai kết quả, điều tra nhóm tiền sai |
| Truy vấn bị ngắt hoặc nhận kết quả của lần thử trước | Chặn vì chưa có bằng chứng | Đo lại đúng phạm vi, không dựng lại dữ liệu chỉ vì truy vấn lỗi |
| Bảng thay snapshot trong lúc chờ công bố | Không dùng lại quyết định cũ | Xác định đầu vào đã đổi và đánh giá lại các phép kiểm phụ thuộc |

**Ca F08 cho thấy giới hạn của cả hai cổng.** Một đơn được xác nhận muộn, có thời điểm cập nhật nằm trước cửa sổ đọc lùi. Cả nguồn truy vấn theo cửa sổ lẫn Staging đều không có đơn đó. So hai bên trong chính cửa sổ ấy vẫn đạt. Đường kiểm tra lịch sử phải chọn tập đơn theo kỳ nghiệp vụ cần xác minh, không dùng lại bộ lọc trích xuất đã bỏ sót đơn. Sau khi xác nhận nguồn đúng, đề xuất nạp bù đúng khoảng. Đo lại số lần xuất hiện của đơn và mức thay đổi KPI, sau đó lặp cùng yêu cầu để kiểm tra KPI không tăng lần nữa.

<a id="mo-rong-chat-luong"></a>

### 3.6. Cách ly và phát hiện bất thường

**Phần mở rộng (P1), sau khi hoàn tất vòng phục hồi P0:**

- **Cách ly:** lưu tham chiếu đến nhóm khóa có vấn đề, phiên bản nguồn, lý do, quy tắc, người phụ trách và trạng thái xử lý. Khi các bản ghi mâu thuẫn, giữ cả nhóm để điều tra. Không tự chọn bản đúng, xóa dòng khỏi Bronze hoặc loại giao dịch để ép doanh thu khớp. Nếu chưa xác định được giá trị đúng, chặn công bố liên quan và chuyển người phụ trách.
- **Khảo sát dữ liệu và phát hiện bất thường:** lưu số dòng, số khóa phân biệt, tỷ lệ thiếu, tỷ lệ trùng và phân bố đơn theo kênh cho từng kỳ. So với các kỳ đã chốt có cùng thứ trong tuần, xét khuyến mãi và ngày lễ. Nếu lịch sử chưa đủ, ghi rõ chưa có cơ sở so sánh. Biến động bất thường chỉ yêu cầu điều tra, không tự kích hoạt ghi; số liệu ổn định theo lịch sử không miễn kiểm tra nghiệp vụ.

#### Khảo sát dữ liệu trước khi đặt ngưỡng

Khảo sát dữ liệu trả lời “dữ liệu thường trông như thế nào?”, còn quy tắc bắt buộc trả lời “điều gì tuyệt đối không được vi phạm?”. Không lấy tỷ lệ lỗi từng xảy ra làm tỷ lệ lỗi được phép. Nếu khóa đơn phải duy nhất thì việc bảng thường xuyên có khóa trùng là lý do điều tra, không phải lý do nới ngưỡng.

1. **Chọn tập so sánh.** Chỉ dùng kỳ đã đóng và đã xác minh. Tách online khỏi POS; với POS chỉ so cửa hàng có hoạt động trong kỳ. Không so một ngày mới chạy một phần với một ngày đã kết thúc.
2. **Mô tả từng nhóm.** Lưu số dòng, số khóa khác nhau, số giá trị thiếu trên các dòng bắt buộc có giá trị, số nhóm trùng và phân bố trạng thái. Ghi cả mẫu số: tỷ lệ thiếu như nhau trên hai tập rất khác quy mô không tạo cùng khối lượng điều tra.
3. **Lập đường cơ sở.** Với số đơn, có thể dùng trung vị các kỳ tương đồng và khoảng biến động quan sát được trên tập hiệu chỉnh. Chốt cách chọn kỳ, số kỳ tối thiểu và ngưỡng trước đánh giá. Không chia cho trung vị bằng 0. Với cửa hàng mới, ghi chưa đủ lịch sử và vẫn chạy kiểm tra bắt buộc.
4. **Xác nhận dấu hiệu.** Nếu POS giảm mạnh, kiểm tra lịch mở cửa, độ đầy đủ của lần đọc và tập khóa nguồn. Nếu nguồn cũng giảm và khớp đích, chưa có bằng chứng pipeline mất đơn. Nếu nguồn có đơn nhưng đích thiếu, chuyển sang DQ-C01. Nếu không đọc được nguồn, điều tra đường đọc trước.
5. **Theo dõi thay đổi dài hạn.** Nếu cảnh báo liên tục trên các kỳ đã xác nhận hợp lệ, xem lại tập tham chiếu. Lưu phiên bản mới khi người phụ trách phê duyệt. Không cho tác tử tự học từ một sự cố rồi nới ngưỡng cho chính sự cố đó.

#### Cách ly dữ liệu khác gì chặn một kỳ?

Cách ly giúp người phụ trách tìm lại đúng nhóm cần điều tra. Chặn là quyết định về luồng xử lý. Hai việc có thể cùng xảy ra. Ví dụ, hai dòng cùng mã đơn nhưng khác số tiền phải được giữ cùng nhau kèm phiên bản và lý do. Chỉ bỏ dòng bị nghi rồi cộng doanh thu các dòng còn lại sẽ biến lỗi trùng thành rủi ro thiếu doanh thu.

Người xử lý xác nhận căn cứ tại nguồn, ghi lý do, sau đó yêu cầu tái xử lý nếu được phép. Chỉ kết thúc cách ly khi phép kiểm liên quan đạt trên phiên bản mới và có liên kết tới bằng chứng cũ. Khi nguồn chưa xác định được bản đúng, giữ trạng thái chờ xử lý và báo rõ ảnh hưởng đến kỳ BI. Không gửi thông tin khách hàng hoặc bản ghi thanh toán thô vào ngữ cảnh AI.

<a id="f09"></a>

### 3.7. Theo dấu F09 từ lúc phát hiện đến khi đóng sự cố

Quay lại hai cửa hàng ở đầu tài liệu. Phép kiểm `sales_marts_agree` hiện có đã đối chiếu tiền hoàn theo nhóm giữa các mart và dữ liệu trong Lakehouse. Điểm nhóm cần bổ sung là đối chiếu độc lập với PostgreSQL, giữ bằng chứng theo phiên bản và dùng kết quả để giới hạn hành động phục hồi.

| Bước | Công việc | Kết luận được phép rút ra |
|---|---|---|
| 1. Chốt đầu vào | Ghi ngày hoàn, mốc nguồn, hai snapshot mart, phiên bản quy tắc và lượt chạy | Hai phía có thể so sánh được hay cần chụp lại bằng chứng |
| 2. Tính độc lập | Đọc nguồn ở chế độ chỉ đọc. Nối khoản hoàn với thanh toán và đơn. Xác nhận điều kiện ghi nhận từ dữ liệu nguồn, không dùng `fact_order` làm đáp án | Mỗi khoản hoàn đủ điều kiện được cộng đúng một lần vào nhóm mong đợi |
| 3. So từng mart | Gộp các chiều phụ trước khi nối. Giữ khóa xuất hiện ở một phía và đối chiếu cả nhóm không gắn cửa hàng | Mart nào lệch, ở nhóm nào, số tiền bao nhiêu. Chưa biết nguyên nhân chỉ từ dấu của chênh lệch |
| 4. Chặn và điều tra | Giữ bản BI cũ nếu đang ở trước công bố. So khóa cửa hàng từ nguồn qua từng tầng tới mart | Nếu chỉ một mart sai, giữ mart đúng làm đối chứng. Nếu cả hai sai, kiểm tra đầu vào chung thay vì mặc định chạy lại cả hai |
| 5. Phục hồi có duyệt | Nếu lỗi do logic nhóm, kỹ sư sửa và kiểm tra logic trước. Chính sách xác nhận phạm vi ghi thực tế và yêu cầu duyệt | Chạy lại nguyên logic sai không phải biện pháp sửa lỗi. Nếu model phải dựng toàn bảng, ghi rõ phạm vi này |
| 6. Đo lại và công bố | Kiểm tra cả hai cửa hàng, cả hai mart và nhóm ngoài phạm vi; sau khi đạt mới công bố và đọc lại BI | Với số minh họa, A phải là 120.000 và B là 80.000 VND. Tổng 200.000 VND một mình không đủ để đóng sự cố |

Nếu phát hiện sau công bố, ghi rõ bản nào đã phục vụ sai và từ khi nào có bằng chứng. Không tuyên bố người dùng vẫn đang xem bản cũ khi chưa kiểm từng view. Xem [xử lý công bố dở dang](README.md#cong-bo-gold) và [đánh giá lại sau phục hồi](README.md#danh-gia-lai).

#### Bằng chứng cần lưu để giải thích quyết định

Trong ví dụ này, giả sử chỉ mart doanh thu theo ngày sai. Một kết quả kiểm tra có thể dẫn tới hai nhóm vi phạm nhưng chỉ một sự cố chung. Phân biệt các đơn vị này để không tạo hai lệnh phục hồi cùng một bảng.

| Thành phần dự kiến trong `operations` | Câu hỏi khi mở lại F09 |
|---|---|
| `dq_rules` | DQ-A01 phiên bản nào quy định ngày hoàn và cách xử lý nhóm thiếu cửa hàng? |
| `dq_rule_results` | Lần đánh giá nào thất bại, lần nào đạt sau khi dựng lại? Mỗi lần đọc snapshot nào? |
| `dq_violations` | A thiếu và B thừa bao nhiêu? Đối tượng nào cần điều tra? |
| `dq_gate_decisions` | Vì sao lượt đầu bị chặn? Bộ kiểm nào cho phép bản sau đi tiếp? |
| `dq_metric_history` | Sai lệch đã xuất hiện ở các kỳ trước chưa? Những kỳ nào dùng cùng định nghĩa? |

Giữ kết quả trước và sau thành hai lần đánh giá liên kết với cùng sự cố. Khi worker nhận lại đúng sự kiện, nhận diện theo định danh lần đánh giá và phép kiểm, không đếm lại vi phạm. Khi Airflow thực sự chạy lại, lưu lần thử mới. Nếu quy tắc thay đổi giữa hai lần thì phải chỉ ra khác biệt; không kết luận dữ liệu đã được sửa chỉ vì tiêu chí mới dễ hơn.

<a id="nghiem-thu-dq"></a>

### 3.8. Nhóm cần chứng minh điều gì?

Các ca dưới đây là tiêu chí thử trên bản sao cô lập, chưa phải kết quả thực nghiệm. Mỗi ca cần lưu đầu vào, kết quả đo, quyết định và bằng chứng về thao tác đã hoặc chưa xảy ra. Mã ca dùng chung với [kế hoạch thực nghiệm](README.md#ca-thu).

| Ca | Điều cần phân biệt | Bằng chứng để nghiệm thu |
|---|---|---|
| F06–F07 | Thiếu khóa khác lệch số dư | Chỉ đúng khóa thiếu hoặc nhóm tồn lệch và ngày chốt; không sửa nguồn |
| F08 | Kiểm trong cửa sổ đạt nhưng thiếu dữ liệu lịch sử | Đơn bị bỏ sót được tìm bằng đường độc lập, xuất hiện đúng một lần sau nạp bù và chạy lặp |
| F09 | Tổng đúng nhưng nhóm sai | Bằng chứng hai chiều trước và sau phục hồi, gồm cả nhóm không được thay đổi |
| F15 | Đủ số kết quả nhưng thiếu đúng phép kiểm | Chặn khi tráo lượt, trùng kết quả hoặc sai snapshot, không thay view |
| F16 | Cảnh báo được phép khác lỗi bắt buộc | Hai lượt cho hai quyết định khác nhau khi thêm lỗi chặn |
| F17 | Nguồn rỗng khác không đọc được nguồn | Không chia cho 0, không đánh dấu xóa khi chưa đọc đủ khóa |
| F18 | Nhiều vi phạm khác nhiều đơn; sự kiện lặp khác lần chạy mới | Đối chiếu số vi phạm, số khóa phân biệt, số hồ sơ và số lệnh thực thi |

Ưu tiên hoàn thành F09 từ đầu đến cuối cùng các ca kiểm tra độ tin cậy của cổng trước khi mở rộng phát hiện thống kê. Khi báo cáo, tách số lỗi mà dbt đã bắt được khỏi số lỗi chỉ phát hiện nhờ phép kiểm mới. Với lỗi cả hai bên đều bắt được, đánh giá thêm khả năng truy vết, khoanh vùng và kiểm chứng thay vì tính lại thành lỗi phát hiện mới.
