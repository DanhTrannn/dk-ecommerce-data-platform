# Quy chuẩn vẽ và kiểm tra sơ đồ Use Case — D&K

- **Đối tượng** — Coding Agent (OpenCode hoặc công cụ tương đương), người phân tích nghiệp vụ và người review tài liệu dự án D&K.
- **Chuẩn tham chiếu** — OMG UML 2.5.1, Chương 18 — Use Cases.
- **Phiên bản** — 1.0, tổng hợp ngày 02/12/2026.

## 0. Chỉ thị bắt buộc dành cho Coding Agent

Khi được yêu cầu tạo, kiểm tra hoặc chỉnh sửa Use Case Diagram của D&K, hãy đọc toàn bộ tài liệu này trước khi thay đổi. Mục tiêu là tạo sơ đồ đúng ngữ nghĩa UML, phản ánh phạm vi và nghiệp vụ có căn cứ, nhất quán với tài liệu dự án, dễ đọc khi đưa vào báo cáo.

Không tự suy diễn nghiệp vụ. Không tạo Actor, Use Case, quyền hạn, quan hệ hoặc chức năng chỉ vì chúng phổ biến ở các hệ thống thương mại điện tử hoặc nền tảng dữ liệu. Các ví dụ trong tài liệu này chỉ minh họa lý thuyết; không xác nhận D&K đã triển khai chúng.

### 0.1. Phân loại quy tắc

| Nhãn | Ý nghĩa | Cách áp dụng |
| --- | --- | --- |
| UML | Ràng buộc ngữ nghĩa hoặc ký pháp UML 2.x, áp dụng theo phiên bản 2.5.1 được chọn | Phải tuân thủ khi sử dụng phần tử/quan hệ tương ứng. |
| BP | Best practice: quy ước phân tích, đặt tên, bố cục, quản lý mô hình | Nên áp dụng; có thể ngoại lệ nếu có lý do rõ ràng. |
| DK | Quy ước làm việc đề xuất cho agent khi áp dụng tài liệu này vào D&K | Phải thực hiện trong tác vụ sử dụng guideline này, trừ khi yêu cầu có thẩm quyền của dự án quy định khác. Không phải quy định chính thức của OMG. |

Các mã ACT, UC, SYS, AS, INC, EXT, GEN, LVL, UI, DK được đặt riêng để review và truy vết; không phải mã quy tắc do OMG ban hành. UML không có nghĩa mọi sơ đồ đều phải sử dụng phần tử đó. Ví dụ, hình chữ nhật ranh giới và các quan hệ include/extend/generalization có thể không xuất hiện nếu không cần.

### 0.2. Quy tắc làm việc với repository

| Mã | Loại | Yêu cầu |
| --- | --- | --- |
| DK-01 | DK | Đọc hướng dẫn repository (AGENTS.md, README, tài liệu phạm vi, yêu cầu, đặc tả, ADR) nếu tồn tại; tôn trọng quy định theo thư mục. |
| DK-02 | DK | Tìm nguồn sơ đồ hiện có (.puml, .plantuml, .drawio, .mmd, SVG, tài liệu tham chiếu) và quy trình sinh hình. Không giả định đường dẫn hoặc công cụ. |
| DK-03 | DK | Xác định sơ đồ đang mô tả toàn hệ thống, một ứng dụng, một phân hệ hay nền tảng dữ liệu. Không tự mở rộng phạm vi. |
| DK-04 | DK | Đối chiếu Actor và Use Case với yêu cầu, luồng nghiệp vụ, giao diện, route/API, kiểm tra quyền, cấu hình triển khai, pipeline và test có liên quan. Không biến mọi route hoặc job thành Use Case. |
| DK-05 | DK | Mỗi kết luận nghiệp vụ quan trọng phải có bằng chứng: đường dẫn tệp, dòng/ký hiệu hoặc mục tài liệu; ghi rõ đang mô tả hiện trạng (as-is) hay thiết kế dự kiến (to-be). |
| DK-06 | DK | Không suy ra quyền của Actor từ tên vai trò, cấp bậc, một menu hoặc một route đơn lẻ. Kiểm tra cơ chế phân quyền thực tế và các hạn chế phạm vi dữ liệu. |
| DK-07 | DK | Nếu thiếu bằng chứng hoặc nguồn mâu thuẫn, đánh dấu NEEDS_VERIFICATION; giữ nội dung chưa xác minh hoặc đề xuất phương án có điều kiện, không tự thay đổi ngữ nghĩa. |
| DK-08 | DK | Sửa ký pháp/bố cục chắc chắn sai trước. Chỉ sửa chức năng, Actor, boundary và quan hệ nghiệp vụ khi có căn cứ. |
| DK-09 | DK | Ưu tiên sửa nguồn sơ đồ và sinh lại artifact bằng tool hiện có. Không chỉnh riêng PNG/SVG rồi để source không nhất quán. Không tự chuyển đổi toàn bộ sang công cụ khác. |
| DK-10 | DK | Không chỉnh code nghiệp vụ, RBAC, API, DAG hoặc hạ tầng để ép cho khớp sơ đồ nếu tác vụ chỉ yêu cầu sửa tài liệu. Không ghi đè thay đổi không liên quan. |
| DK-11 | DK | Render và kiểm tra trực quan sơ đồ sau khi sửa; chạy kiểm tra cú pháp/build tài liệu sẵn có nếu môi trường cho phép. Ghi rõ phần không thể kiểm tra. |
| DK-12 | DK | Kết thúc bằng báo cáo thay đổi, bằng chứng, quy tắc đã kiểm tra, điểm chưa xác minh và đường dẫn artifact; không tuyên bố đã xác minh nếu chưa làm. |

### 0.3. Cách xử lý bằng chứng

- Thiết kế to-be: yêu cầu/đặc tả được phê duyệt là căn cứ về mục tiêu thiết kế; mã nguồn chưa có không tự động chứng minh chức năng không thuộc thiết kế.
- Hiện trạng as-is: hành vi có thể truy vết đến code, cấu hình hiệu lực, test và bằng chứng thực thi là căn cứ về chức năng đang có; tài liệu cũ có thể không còn đúng.
- Nếu tài liệu, source, test và cấu hình không thống nhất, không chọn tùy tiện một nguồn là chân lý. Ghi nhận mâu thuẫn, phiên bản/phạm vi, ảnh hưởng và nội dung cần xác nhận.
- Một screenshot, tên role, tên API, thư viện cài đặt, tên bảng hoặc tên DAG đơn lẻ không đủ để kết luận mục tiêu nghiệp vụ, quyền truy cập hoặc ranh giới hệ thống.
- Khi không có repository hoặc không thể kiểm tra runtime, chỉ nhận xét từ tài liệu được cung cấp; ghi rõ giới hạn đó.

Mẫu bảng truy vết (điền bằng dữ liệu thực tế, không để ví dụ giả như bằng chứng).

| ID phần tử | Actor / Use Case / Quan hệ | Subject và as-is/to-be | Nguồn (path:line hoặc mục tài liệu) | Kết luận | Trạng thái |
| --- | --- | --- | --- | --- | --- |
| `<id>` | `<tên>` | `<phạm vi>` | `<nguồn thực tế>` | `<nhận xét>` | VERIFIED / NEEDS_VERIFICATION / CONFLICT |

## 1. Nguyên tắc chung

Use Case Diagram mô tả hành vi có giá trị mà một subject (hệ thống hoặc thành phần được xét) cung cấp khi tương tác với môi trường bên ngoài. Nó trả lời: ai tương tác, hệ thống cung cấp chức năng gì, và tác nhân tham gia chức năng nào. Nó tập trung vào What, không phải chi tiết triển khai How. [R1, R2, R8]

| Mã | Loại | Quy tắc |
| --- | --- | --- |
| CORE-01 | UML | Use Case mô tả hành vi của subject tạo kết quả quan sát được, có giá trị cho Actor hoặc bên liên quan. |
| CORE-02 | BP | Vẽ từ góc nhìn yêu cầu và mục tiêu của tác nhân, không từ danh sách lớp, hàm, API hay bảng dữ liệu. |
| CORE-03 | BP | Chọn phạm vi và mức trừu tượng phù hợp với mục đích sơ đồ. |
| CORE-04 | DK | Phân biệt mô hình nghiệp vụ, mô hình yêu cầu phần mềm và kiến trúc triển khai; không trộn chúng vào cùng sơ đồ chỉ để thể hiện đầy đủ công nghệ. |

## 2. Actor (tác nhân)

Actor là một vai trò tương tác với subject từ bên ngoài phạm vi đang xét. Actor có thể đại diện cho con người, tổ chức, thiết bị hoặc một hệ thống khác. Một cá nhân có thể đảm nhiệm nhiều vai trò, và nhiều cá nhân có thể đảm nhiệm cùng một vai trò. [R1, R2, R3, R9]

| Mã | Loại | Quy tắc |
| --- | --- | --- |
| ACT-01 | UML | Actor là vai trò bên ngoài subject; nếu vẽ boundary, đặt Actor ở ngoài boundary tương ứng. |
| ACT-02 | UML | Actor đại diện cho vai trò tương tác, không phải một instance/cá nhân cụ thể. |
| ACT-03 | BP | Đặt tên bằng danh từ hoặc cụm danh từ thể hiện vai trò; tên rõ nghĩa. |
| ACT-04 | UML | Actor có thể là người, tổ chức, thiết bị hoặc hệ thống bên ngoài. |
| ACT-05 | UML | Một Actor có thể tham gia nhiều Use Case. |
| ACT-06 | UML | Một Use Case có thể có nhiều Actor tham gia. |
| ACT-07 | UML | Một người hoặc thực thể ngoài hệ thống có thể đảm nhiệm nhiều vai trò Actor. |
| ACT-08 | UML | Không biểu diễn thành phần nội bộ của chính subject như một vai trò bên ngoài subject đó. |
| ACT-09 | BP | Không tạo Actor trùng vai trò; chỉ tách khi mục tiêu, hành vi, quyền hoặc ngữ cảnh khác nhau có ý nghĩa. |
| ACT-10 | BP | Tránh Actor đứng riêng không có liên kết hoặc không có ý nghĩa trong sơ đồ; xét cả quan hệ kế thừa và liên kết ở mô hình rộng hơn trước khi xóa. |
| ACT-11 | UML | Actor phải có tên; ký pháp thường dùng là hình người, hoặc ký pháp classifier với từ khóa «actor». |
| ACT-12 | BP | Actor chính/hỗ trợ là cách phân tích hữu ích; vị trí trái/phải hoặc đường Association không tự xác định Actor nào khởi tạo. |
| ACT-13 | DK | Không dùng tên công nghệ như bằng chứng Actor; kiểm tra phạm vi và giao diện tương tác thực tế. |

**Ví dụ đúng/sai**

| Nên dùng | Không nên dùng | Lý do |
| --- | --- | --- |
| Khách hàng | Nguyễn Văn A, user001 | Vai trò thay vì instance. |
| Quản trị viên | Admin01 | Vai trò thay vì tài khoản. |
| Kỹ sư dữ liệu | User 1 | Mô tả vai trò cụ thể. |
| Hệ thống thanh toán bên ngoài | Hàm `processPayment()` | Hệ thống tương tác khác với hàm triển khai. |
| Hệ thống lập lịch bên ngoài | Cron nội bộ của subject | Xét ranh giới, không xét tên công nghệ. |

Airflow, Kafka, MinIO, Spark, PostgreSQL, storefront hoặc công cụ BI có thể là thành phần nội bộ hoặc hệ thống bên ngoài tùy subject đang mô hình hóa. Không mặc định loại bỏ hoặc thêm chúng chỉ vì là phần mềm. Không dùng «system» như từ khóa Actor chuẩn mặc định; nếu sử dụng stereotype tùy chỉnh, phải có profile/quy ước được định nghĩa rõ. Với hệ thống bên ngoài, hình người có nhãn tên hoặc ký pháp «actor» là đủ.

## 3. Use Case (ca sử dụng)

Use Case là đơn vị hành vi của subject có kết quả quan sát được. Use Case cấp người dùng thường thể hiện mục tiêu nghiệp vụ; hành vi dùng chung được include hoặc phần mở rộng có thể không phải mục tiêu độc lập của một Actor. [R1, R2, R8, R9, R10]

| Mã | Loại | Quy tắc |
| --- | --- | --- |
| UC-01 | UML | Ký pháp thông dụng là ellipse; UML cũng cho phép ký pháp classifier phù hợp với ký hiệu Use Case. D&K ưu tiên ellipse trong báo cáo. |
| UC-02 | UML | Mỗi Use Case phải có tên không rỗng. |
| UC-03 | BP | Tên nên là cụm động từ + đối tượng/kết quả, cụ thể và dễ hiểu. |
| UC-04 | BP | Mỗi Use Case nên có một mục tiêu hoặc hành vi có ý nghĩa ở mức trừu tượng đã chọn. |
| UC-05 | BP | Đặt tên phân biệt rõ ràng trong phạm vi mô hình; không tạo tên mơ hồ hay khó truy vết. |
| UC-06 | BP | Không trình bày thuật toán, câu SQL hoặc chi tiết gọi hàm nếu chúng chỉ là cách triển khai. |
| UC-07 | BP | Không biến mỗi thao tác UI thành một Use Case. |
| UC-08 | BP | Không ánh xạ máy móc mỗi API, hàm, job hay phương thức thành một Use Case. |
| UC-09 | BP | Use Case trong cùng sơ đồ tổng quát nên có mức trừu tượng tương đương, trừ hành vi hỗ trợ có lý do. |
| UC-10 | BP | Không tạo Use Case trùng nghĩa; hợp nhất hành vi trùng nếu phù hợp yêu cầu và phạm vi. |
| UC-11 | BP | Không dùng Use Case Diagram để biểu diễn trình tự xử lý. Dùng Activity/Sequence Diagram hoặc đặc tả luồng. |
| UC-12 | UML | Không bắt buộc mọi Use Case có Association trực tiếp với Actor; có thể tham gia qua include/extend/generalization hoặc quan hệ đã thể hiện ở mô hình khác. |
| UC-13 | DK | Các Use Case cấp tổng quát phải truy vết được tới yêu cầu hoặc hành vi thực tế tương ứng; không tạo ellipse chỉ để cân đối bố cục. |

**Ví dụ đặt tên**

| Không nên | Nên | Điều kiện/nhận xét |
| --- | --- | --- |
| Sản phẩm | Quản lý sản phẩm | Nếu phạm vi có chức năng quản lý sản phẩm. |
| Dashboard | Xem báo cáo phân tích | Nếu mục tiêu là xem kết quả phân tích. |
| `POST /api/orders` | Tạo đơn hàng | Route chỉ là một bằng chứng triển khai. |
| `INSERT INTO database` | Ghi nhận đơn hàng | Chỉ là Use Case nếu đây là hành vi có giá trị ở phạm vi được xét; không tách thao tác lưu DB thông thường. |
| Spark ETL Job | Nạp và xử lý dữ liệu | Nếu đây là hành vi mà nền tảng cung cấp và có căn cứ. |
| Click nút xuất file | Xuất báo cáo | Mô tả mục tiêu thay cho thao tác UI. |
| RBAC | Quản lý quyền truy cập | Nếu Actor thực sự quản lý quyền. |
| Authentication | Xác thực người dùng | Cụm động từ, thống nhất ngôn ngữ. |

Thuật ngữ kỹ thuật không bị cấm. Ví dụ Quản lý pipeline, Thực thi truy vấn SQL, Mô phỏng giao dịch qua API có thể hợp lệ đối với nền tảng kỹ thuật nếu là khả năng người dùng/hệ thống bên ngoài thực sự sử dụng. Không bỏ mất thông tin phân biệt nghiệp vụ chỉ để tránh thuật ngữ kỹ thuật.

## 4. System Boundary (ranh giới hệ thống / subject)

Subject có thể là toàn bộ hệ thống, ứng dụng hoặc một thành phần được xét. Hình chữ nhật boundary là ký pháp trực quan tùy chọn; nó không phải điều kiện bắt buộc để mô hình UML hợp lệ. Trong tài liệu D&K, ưu tiên hiển thị để tránh nhầm phạm vi. [R1, R3, R9]

| Mã | Loại | Quy tắc |
| --- | --- | --- |
| SYS-01 | DK | Xác định rõ subject và phạm vi trước khi tạo hoặc sửa sơ đồ. |
| SYS-02 | UML | Nếu sử dụng ký pháp boundary, dùng hình chữ nhật bao quanh các Use Case áp dụng cho subject. |
| SYS-03 | BP | Ghi tên subject rõ ràng ở phần trên boundary; ưu tiên góc trên theo ký pháp chuẩn. Tên căn giữa do công cụ render không tự nó làm sai ngữ nghĩa. |
| SYS-04 | UML | Các Use Case trong boundary biểu thị hành vi áp dụng cho subject đó; không nhất thiết chúng là phần tử do subject sở hữu trong metamodel. |
| SYS-05 | UML | Actor bên ngoài subject phải nằm ngoài boundary tương ứng khi vẽ. |
| SYS-06 | UML | Không gán hành vi ngoài trách nhiệm subject như Use Case do subject cung cấp. |
| SYS-07 | BP | Có thể chia hệ thống lớn thành nhiều sơ đồ theo nhóm nghiệp vụ/phân hệ. |
| SYS-08 | DK | Phạm vi, tên subject và định nghĩa Actor nhất quán giữa sơ đồ, đặc tả và báo cáo. |
| SYS-09 | DK | Thể hiện boundary trên sơ đồ báo cáo D&K trừ khi có quy ước khác hoặc lý do được ghi nhận. |

## 5. Các loại quan hệ UML

### 5.1. Association — Quan hệ tương tác

Association thể hiện Actor tham gia hoặc giao tiếp với Use Case, không tự biểu thị ai khởi tạo, thứ tự hay chiều truyền dữ liệu. [R1, R4, R9, R10]

| Mã | Loại | Quy tắc |
| --- | --- | --- |
| AS-01 | UML | Association được biểu diễn bằng đường liền. |
| AS-02 | BP | Với Actor–Use Case, ưu tiên đường liền không mũi tên; không dùng đầu mũi tên để biểu diễn bước tiếp theo hay Actor khởi tạo. Ký pháp Association UML có thể có thông tin hướng điều hướng nếu thực sự cần. |
| AS-03 | BP | Không dùng Association như mũi tên luồng dữ liệu. |
| AS-04 | BP | Không dùng Association để chỉ trình tự thực hiện nghiệp vụ. |
| AS-05 | UML | Không tạo Association giữa hai Use Case cùng chỉ định một subject. Không biến chúng thành liên kết phân rã chức năng. |
| AS-06 | BP | Đường nối phải gắn rõ ràng vào phần tử liên quan, không để nhìn như bị đứt hoặc kết nối nhầm. |
| AS-07 | UML | Association có Use Case là Association nhị phân (hai đầu); không vẽ một Association n-ngôi cho nhiều Actor và Use Case. |
| AS-08 | DK | Chỉ thêm liên kết Actor–Use Case khi có bằng chứng tác nhân tham gia hành vi; quyền truy cập đơn thuần không luôn đủ chứng minh vai trò trong nghiệp vụ. |

```plantuml
@startuml
left to right direction
actor "Khách hàng" as Customer
rectangle "Hệ thống minh họa" {
  usecase "Đặt hàng" as Order
}
Customer -- Order
@enduml
```

Sai: `Đặt hàng -- Thanh toán` chỉ để nói rằng thanh toán diễn ra sau đặt hàng. Thay bằng đặc tả luồng hoặc Activity/Sequence Diagram; chỉ dùng include/extend nếu ngữ nghĩa thực sự phù hợp.

### 5.2. Include — «include»

Include là quan hệ có hướng biểu diễn hành vi của Use Case được bao gồm được chèn vào hành vi của Use Case bao gồm. Hành vi này là phần cần thiết tại vị trí include khi được thực hiện; không phải một chức năng bổ sung tùy chọn. Không suy ra mọi nhánh lỗi hoặc nhánh thay thế đều phải đi qua điểm include. [R1, R5, R9, R10]

| Mã | Loại | Quy tắc |
| --- | --- | --- |
| INC-01 | UML | Hai đầu của Include là Use Case. |
| INC-02 | UML | Vẽ đường nét đứt. |
| INC-03 | UML | Đầu mũi tên dạng mở. |
| INC-04 | UML | Ghi từ khóa «include» (không dùng includes hay nhãn tùy ý). |
| INC-05 | UML | Hướng từ Use Case bao gồm (including/base) đến Use Case được bao gồm (included/addition). |
| INC-06 | UML | Hành vi được bao gồm là phần của hành vi Use Case bao gồm, không chỉ là chức năng có liên quan hoặc tùy chọn độc lập. |
| INC-07 | UML | Không include chính nó hoặc tạo chu trình include trực tiếp/gián tiếp. |
| INC-08 | BP | Không dùng include để biểu diễn A xảy ra trước B, sự phụ thuộc API hoặc phân cấp module. |
| INC-09 | BP | Dùng để tái sử dụng hành vi chung hoặc tách một phần hành vi cần thiết có ý nghĩa mô hình hóa. Không bắt buộc có nhiều Use Case cùng tái sử dụng mới được include. |
| INC-10 | DK | Trước khi thêm include, xác minh hành vi được chèn, điều kiện áp dụng và đặc tả luồng tương ứng. |

Ví dụ đúng nếu nghiệp vụ xác nhận hai chức năng đều phải tính tổng tiền tại vị trí tương ứng.

```plantuml
@startuml
left to right direction
rectangle "Hệ thống minh họa" {
  usecase "Bán hàng tại quầy" as POS
  usecase "Đặt hàng trực tuyến" as Order
  usecase "Tính tổng tiền" as Total
  POS ..> Total : <<include>>
  Order ..> Total : <<include>>
}
@enduml
```

**Ví dụ sai hoặc cần xác minh**

- `Tính tổng tiền ..> Đặt hàng : <<include>>` khi ý định thực sự là Đặt hàng bao gồm Tính tổng tiền: ngược hướng.
- `Đặt hàng ..> Áp dụng mã giảm giá : <<include>>` nếu mã giảm giá là tùy chọn.
- `A ..> B : <<include>>` và `B ..> A : <<include>>`: chu trình không hợp lệ.
- `Xem báo cáo ..> Đăng nhập : <<include>>` chỉ vì báo cáo cần phiên xác thực: có thể đăng nhập đã diễn ra trước đó, khi đó nên ghi precondition. Include chỉ phù hợp nếu thực sự chèn hành vi đăng nhập/xác thực như đặc tả.

### 5.3. Extend — «extend»

Extend bổ sung hành vi vào một Use Case cơ sở tại một hoặc nhiều extension point đã được xác định trong Use Case cơ sở. Use Case cơ sở được định nghĩa độc lập và có ý nghĩa khi không có phần mở rộng. Điều kiện mở rộng có thể có hoặc không; không phải mọi Extend đều bắt buộc có một điều kiện riêng. [R1, R6, R9, R11]

| Mã | Loại | Quy tắc |
| --- | --- | --- |
| EXT-01 | UML | Hai đầu của Extend là Use Case. |
| EXT-02 | UML | Vẽ đường nét đứt. |
| EXT-03 | UML | Đầu mũi tên dạng mở. |
| EXT-04 | UML | Ghi từ khóa «extend» (không dùng extends). |
| EXT-05 | UML | Hướng từ Use Case mở rộng (extension) về Use Case cơ sở (extended/base). |
| EXT-06 | UML | Use Case cơ sở phải có ý nghĩa độc lập với phần mở rộng. |
| EXT-07 | UML | Extend tham chiếu ít nhất một extension point thuộc Use Case cơ sở; extension point có tên. |
| EXT-08 | UML | Nếu Extend có điều kiện, chỉ thực hiện phần mở rộng theo điều kiện đó khi đến điểm mở rộng phù hợp. Không bắt buộc có điều kiện nếu ngữ nghĩa không cần. |
| EXT-09 | BP | Có thể hiển thị extension point/điều kiện bằng compartment hoặc note gắn với quan hệ. Nếu ẩn trên sơ đồ tổng quát, vẫn ghi trong đặc tả/mô hình. |
| EXT-10 | BP | Không dùng extend chỉ vì hai chức năng có liên quan, một chức năng tùy chọn trên menu, hoặc để thay thế mọi luồng ngoại lệ. |
| EXT-11 | DK | Xác minh base có thể hoàn thành độc lập, hành vi bổ sung, vị trí chèn và điều kiện (nếu có). |

Ví dụ đúng có điều kiện, giả định nghiệp vụ cho phép đặt hàng không cần mã giảm giá.

```plantuml
@startuml
left to right direction
actor "Khách hàng" as Customer
rectangle "Hệ thống minh họa" {
  usecase "Đặt hàng" as Order
  usecase "Áp dụng mã giảm giá" as Coupon
  Coupon ..> Order : <<extend>>
  note on link
    Extension point: Trước khi xác nhận tổng tiền
    Condition: Khách hàng yêu cầu dùng mã
  end note
}
Customer -- Order
@enduml
```

Note trong PlantUML chỉ là cách ghi chú trực quan; đặc tả Use Case Đặt hàng vẫn phải xác định extension point tương ứng nếu mô hình thực sự sử dụng Extend. Mã không hợp lệ có thể được xử lý trong luồng ngoại lệ; không mặc định tạo Use Case riêng.

**Ví dụ sai hoặc cần xác minh**

- `Đặt hàng ..> Áp dụng mã giảm giá : <<extend>>` khi áp dụng mã là phần mở rộng của đặt hàng: ngược hướng.
- `Thanh toán ..> Đặt hàng : <<extend>>` nếu đặt hàng không thể hoàn tất nếu chưa thực hiện hành vi thanh toán đang xét: không thỏa tính độc lập. Kiểm tra riêng COD, thanh toán sau, tạo đơn chờ thanh toán; không mặc định quy trình.
- Thêm extend cho mọi lỗi validation, mọi thao tác lựa chọn UI: ưu tiên đặc tả luồng thay thế/ngoại lệ nếu không cần mô hình riêng.

### 5.4. Generalization — Tổng quát hóa / chuyên biệt hóa

Generalization thể hiện quan hệ chuyên biệt hóa giữa các classifier. Phần tử con có tính chất của phần tử cha và có thể bổ sung hoặc chuyên biệt hóa hành vi phù hợp. Với Actor, vai trò con phải có thể đảm nhiệm vai trò cha ở phạm vi đang xét. [R1, R7, R9]

| Mã | Loại | Quy tắc |
| --- | --- | --- |
| GEN-01 | UML | Có thể dùng Generalization giữa Actor và Actor. |
| GEN-02 | UML | Có thể dùng Generalization giữa Use Case và Use Case. |
| GEN-03 | UML | Không dùng Generalization giữa Actor và Use Case. |
| GEN-04 | UML | Đường liền. |
| GEN-05 | UML | Đầu mũi tên hình tam giác rỗng. |
| GEN-06 | UML | Hướng từ phần tử chuyên biệt (con) về phần tử tổng quát (cha). |
| GEN-07 | UML | Phần tử chuyên biệt kế thừa các đặc điểm và quan hệ có liên quan của phần tử tổng quát. |
| GEN-08 | BP | Không sử dụng Generalization để biểu thị cấp bậc tổ chức, vai trò phê duyệt, quan hệ phụ thuộc hoặc thứ tự công việc đơn thuần. |
| GEN-09 | UML | Không tạo chu trình tổng quát hóa trực tiếp hoặc gián tiếp theo phiên bản UML đang áp dụng. |
| GEN-10 | BP | Chỉ dùng khi có quan hệ chuyên biệt hóa thực sự (is-a), không chỉ vì hai phần tử có vài chức năng giống nhau. |
| GEN-11 | DK | Đối với Actor liên quan phân quyền, kiểm tra quyền và giới hạn phạm vi của vai trò cha/con trước khi kết luận; không suy ra từ tên role. |

Ví dụ minh họa Actor và Use Case generalization (chỉ đúng nếu yêu cầu xác nhận các vai trò/hành vi tương ứng).

```plantuml
@startuml
left to right direction
actor "Người dùng" as User
actor "Khách hàng" as Customer
Customer --|> User
rectangle "Hệ thống minh họa" {
  usecase "Thanh toán" as Payment
  usecase "Thanh toán bằng thẻ" as CardPayment
  CardPayment --|> Payment
}
User -- Payment
@enduml
```

Lưu ý: ví dụ trên minh họa ký pháp trong ngữ cảnh giả định rằng Người dùng trong subject này được tham gia Thanh toán. Không sao chép quyền này vào D&K. Quan hệ `Quản trị viên --|> Nhân viên cửa hàng` chỉ hợp lý nếu Quản trị viên thực sự chuyên biệt hóa vai trò Nhân viên cửa hàng và có khả năng tương tác tương ứng, không phải vì chức vụ cao hơn. Nếu hai vai trò độc lập, dùng các Association phù hợp hoặc mô hình vai trò chung có căn cứ.

### 5.5. Bảng so sánh quan hệ

| Tiêu chí | Association | Include | Extend | Generalization |
| --- | --- | --- | --- | --- |
| Mục đích | Tương tác | Chèn/tái sử dụng hành vi | Bổ sung hành vi tại điểm mở rộng | Chuyên biệt hóa |
| Hai đầu thông dụng | Actor – Use Case | Use Case – Use Case | Use Case – Use Case | Actor – Actor hoặc Use Case – Use Case |
| Đường | Liền | Nét đứt | Nét đứt | Liền |
| Đầu mũi tên | Thường không có | Mở | Mở | Tam giác rỗng |
| Hướng | Không biểu diễn trình tự | Đến Use Case được bao gồm | Đến Use Case cơ sở | Đến phần tử cha |
| PlantUML | `Actor -- UC` | `Base ..> Included : <<include>>` | `Extension ..> Base : <<extend>>` | `Child --\|> Parent` |
| Bắt buộc phải có | Khi cần biểu diễn sự tham gia trực tiếp | Không | Không | Không |

### 5.6. Cách chọn quan hệ

1. Nếu một Actor thực sự tương tác với Use Case, dùng Association.
2. Nếu X là phiên bản chuyên biệt của Y và thỏa ngữ nghĩa kế thừa, xem xét Generalization.
3. Nếu hành vi X chèn hành vi Y như một phần cần thiết của X, xem xét `X ..> Y : <<include>>`.
4. Nếu Y bổ sung vào X tại extension point, và X có ý nghĩa độc lập, xem xét `Y ..> X : <<extend>>`.
5. Nếu chỉ là hai mục tiêu riêng biệt, thứ tự thao tác, chức năng cùng module hoặc dữ liệu phụ thuộc nhau, không thêm quan hệ Use Case giả tạo.
6. Nếu chưa biết các điều kiện trên có đúng nghiệp vụ không, ghi NEEDS_VERIFICATION thay vì đoán.

## 6. Mức độ chi tiết và phân chia sơ đồ

Một mô hình Use Case có thể gồm nhiều sơ đồ và tài liệu đặc tả. Mỗi sơ đồ là một góc nhìn; không bắt buộc hiển thị toàn bộ phần tử hoặc toàn bộ quan hệ trong mọi hình. [R2, R3, R8]

| Mã | Loại | Quy tắc |
| --- | --- | --- |
| LVL-01 | BP | Sơ đồ tổng quát tập trung vào mục tiêu và nhóm chức năng chính. |
| LVL-02 | BP | Sơ đồ chi tiết tập trung vào một nhóm nghiệp vụ hoặc một subject có phạm vi rõ ràng. |
| LVL-03 | BP | Hạn chế trộn chức năng cấp cao với từng thao tác cấp thấp. |
| LVL-04 | DK | Giữ nhất quán tên, ID và định nghĩa Actor/Use Case khi cùng phần tử xuất hiện trong nhiều hình. |
| LVL-05 | DK | Truy vết chức năng chi tiết về yêu cầu và phạm vi đã xác nhận; duy trì bảng ánh xạ tổng quát–chi tiết nếu cần. |
| LVL-06 | BP | Không dùng include/extend như đường phân cấp chức năng hoặc để liên kết sơ đồ tổng quát với sơ đồ chi tiết. |
| LVL-07 | BP | UML không quy định số lượng Use Case tối thiểu/tối đa trên mỗi hình; chia sơ đồ theo khả năng đọc và mục đích truyền đạt. |
| LVL-08 | DK | Nếu một ellipse ở sơ đồ tổng quát là nhóm chức năng chứ chưa phải hành vi có nghĩa, ghi nhận mức trừu tượng và cân nhắc dùng package/nhóm tài liệu thay vì tạo quan hệ UML giả. |

Ví dụ tổ chức tài liệu, không phải cây quan hệ UML và không phải danh sách phân hệ đã xác nhận của D&K.

```text
Use Case tổng quát của hệ thống
├── Sơ đồ chi tiết nhóm thương mại điện tử (nếu trong phạm vi)
├── Sơ đồ chi tiết nhóm nền tảng dữ liệu (nếu trong phạm vi)
└── Sơ đồ chi tiết nhóm quản trị (nếu trong phạm vi)
```

Không tự sinh sơ đồ cho các nhóm này khi chưa xác minh yêu cầu và cấu trúc tài liệu hiện có.

## 7. Bố cục, ký pháp và chất lượng hình ảnh

Các quy tắc UI-* chủ yếu là best practices trình bày. Vi phạm không nhất thiết làm mô hình sai UML, nhưng có thể làm tài liệu khó hiểu hoặc không đạt chuẩn báo cáo. [R3, R8, R12]

| Mã | Loại | Quy tắc |
| --- | --- | --- |
| UI-01 | BP | Ưu tiên Actor chính bên trái nếu phù hợp hướng đọc. |
| UI-02 | BP | Ưu tiên Actor hỗ trợ bên phải nếu bố cục dễ đọc hơn. |
| UI-03 | BP | Đặt các Use Case liên quan gần nhau. |
| UI-04 | BP | Giảm số đường nối cắt nhau và đoạn nối quá dài. |
| UI-05 | BP | Không để đường nối đè lên chữ hoặc che nhãn quan hệ. |
| UI-06 | BP | Tránh đường nối đi xuyên qua phần tử không liên quan. |
| UI-07 | BP | Không để các Actor, ellipse, note, boundary và nhãn chồng lên nhau. |
| UI-08 | BP | Dùng font và cỡ chữ nhất quán, hỗ trợ đầy đủ tiếng Việt. |
| UI-09 | DK | Thống nhất ngôn ngữ hiển thị; giữ thuật ngữ nghiệp vụ chính thức, không dịch máy móc tên riêng. |
| UI-10 | BP | Kiểm tra khả năng đọc tại kích thước chèn vào báo cáo hoặc in thực tế. |
| UI-11 | BP | Hạn chế màu trang trí; duy trì tương phản đủ tốt, kể cả khi in đen trắng. |
| UI-12 | UML | Màu sắc không thay thế đường liền/nét đứt, đầu mũi tên hoặc từ khóa quan hệ chuẩn. |
| UI-13 | DK | Tuân thủ quy cách tên hình, caption, số thứ tự và tham chiếu chéo của báo cáo hiện tại. |
| UI-14 | BP | Ưu tiên SVG hoặc định dạng vector tương thích với tài liệu; nếu xuất PNG, dùng kích thước đủ nét. |
| UI-15 | DK | Kiểm tra kết quả render thực tế: không chỉ đọc source; tránh lặp tiêu đề trong ảnh nếu caption bên ngoài đã đủ. |

Không ép mọi Actor sang một bên hoặc mọi đường nối nằm ngang. Sử dụng ràng buộc bố cục để làm rõ mô hình, nhưng không thêm Association/Include/Extend giả chỉ để điều khiển vị trí. Nếu cần link ẩn trong PlantUML, ghi chú đó chỉ là layout constraint, không phải quan hệ nghiệp vụ.

## 8. Chọn đúng loại sơ đồ

| Nội dung cần thể hiện | Artifact phù hợp hơn |
| --- | --- |
| Thứ tự thực hiện nghiệp vụ, điều kiện rẽ nhánh | Activity Diagram, đặc tả Use Case |
| Trình tự gọi API và tương tác theo thời gian | Sequence Diagram |
| Luồng xử lý ETL/ELT, nguồn và đích dữ liệu | Data Flow Diagram, Data Lineage, Activity Diagram |
| Kiến trúc Lakehouse, vùng dữ liệu và công nghệ | Architecture Diagram |
| Quan hệ thành phần phần mềm | Component Diagram |
| Node, container, triển khai Docker/Kubernetes | Deployment Diagram |
| Cấu trúc cơ sở dữ liệu và quan hệ bảng | ER Diagram |
| Trạng thái và chuyển trạng thái đơn hàng | State Machine Diagram |
| Cấu trúc lớp, kiểu và đối tượng | Class Diagram |
| Ma trận quyền và phạm vi quyền RBAC | Permission Matrix |

Use Case Diagram không thay thế các artifact trên. Ví dụ, không dùng Association để mô tả luồng Kafka → Spark → MinIO; cũng không dùng Generalization để mô phỏng quan hệ cấp quyền nội bộ chưa được xác nhận.

## 9. Quy trình vẽ và review cho Coding Agent

### Bước 1 — Khảo sát và xác định phạm vi

- Đọc hướng dẫn trong repository và nguồn sơ đồ hiện có.
- Xác định mục đích hình: tổng quát/chi tiết, as-is/to-be, subject, phạm vi thuộc/không thuộc hệ thống.
- Ghi nhận phiên bản hoặc commit nếu có thể; không khẳng định repo đã được kiểm tra khi chưa truy cập được.

### Bước 2 — Xác định Actor

- Liệt kê các vai trò và hệ thống bên ngoài có tương tác đã được xác nhận.
- So sánh yêu cầu, UI, cơ chế xác thực/phân quyền, API và tích hợp liên hệ với phạm vi.
- Xác định vai trò chính/hỗ trợ nếu hữu ích, không suy ra chỉ từ vị trí trên sơ đồ.

### Bước 3 — Xác định mục tiêu và Use Case

- Từ mỗi mục tiêu, xác định hành vi hệ thống cung cấp và kết quả quan sát được.
- Kiểm tra mức trừu tượng; gom thao tác UI/triển khai vào đặc tả nếu cần.
- Chuẩn hóa tên động từ + đối tượng, ID và thuật ngữ theo tài liệu dự án.

### Bước 4 — Xác định quan hệ và ranh giới

- Đối chiếu từng Association với bằng chứng tương tác.
- Kiểm tra ngữ nghĩa và hướng mũi tên của mọi include, extend và generalization.
- Kiểm tra chu trình include và generalization.
- Chỉ thêm/sửa quan hệ nghiệp vụ khi có bằng chứng; lưu vấn đề còn mở.

### Bước 5 — Phân chia và chỉnh bố cục

- Tách hình quá tải theo nhóm nghiệp vụ/phân hệ nếu phù hợp yêu cầu.
- Đặt Actor ngoài boundary; nhóm Use Case và giảm đường giao nhau.
- Giữ nhất quán source, tên phần tử, chú giải và tham chiếu trong báo cáo.

### Bước 6 — Kiểm chứng, render và nghiệm thu

- Chạy lệnh render/build có sẵn trong repository nếu môi trường hỗ trợ.
- Mở artifact đã sinh để kiểm tra mũi tên, nhãn, chữ tiếng Việt, phần tử bị cắt, tương phản, đường nối và độ đọc.
- Đối chiếu lại bảng truy vết nghiệp vụ và checklist mục 13.
- Ghi rõ lỗi, thay đổi, điểm chưa xác minh và giới hạn của quá trình kiểm tra. Không báo PASS cho nội dung chưa có căn cứ.

## 10. Đặc tả Use Case đi kèm

Sơ đồ chỉ thể hiện phần tóm tắt của mô hình yêu cầu. Với Use Case quan trọng, nên có đặc tả giúp làm rõ điều kiện, kết quả và các luồng nghiệp vụ. UML không bắt buộc một biểu mẫu văn bản duy nhất. [R2, R8]

| Trường | Nội dung |
| --- | --- |
| Use Case ID | Mã định danh ổn định |
| Use Case Name | Tên thống nhất với sơ đồ |
| Subject / Scope | Hệ thống/phân hệ chịu trách nhiệm |
| Description / Goal | Mục tiêu, kết quả có giá trị |
| Primary Actor | Tác nhân chính, nếu xác định được |
| Supporting Actors | Tác nhân hỗ trợ, nếu có |
| Trigger | Sự kiện khởi tạo |
| Preconditions | Điều kiện tiên quyết |
| Postconditions | Trạng thái/kết quả sau khi thực hiện |
| Main Flow | Luồng thành công chính |
| Alternative Flows | Các luồng thay thế hợp lệ |
| Exception Flows | Các tình huống lỗi/ngoại lệ |
| Business Rules | Quy tắc nghiệp vụ đã xác minh |
| Extension Points | Các điểm mở rộng nếu Use Case là base của Extend |
| Related Use Cases | Include/Extend/Generalization và ngữ nghĩa |
| Evidence | Nguồn yêu cầu, code, test, cấu hình có liên quan |
| Status | VERIFIED, NEEDS_VERIFICATION, CONFLICT |

Mẫu sao chép (chỉ điền từ bằng chứng thực tế).

```markdown
### UC-<ID> — <Tên Use Case>

- Subject / Scope:
- Model: as-is / to-be
- Goal:
- Primary Actor:
- Supporting Actors:
- Trigger:
- Preconditions:
- Postconditions:

#### Main Flow
1. <Bước có căn cứ>

#### Alternative Flows
- <Luồng và điều kiện>

#### Exception Flows
- <Tình huống và cách xử lý>

#### Business Rules
- <Quy tắc và nguồn>

#### Extension Points / Related Use Cases
- <Điểm mở rộng, điều kiện, quan hệ nếu có>

#### Evidence and Status
- Evidence: <path:line hoặc mục tài liệu>
- Status: <VERIFIED / NEEDS_VERIFICATION / CONFLICT>
```

Đừng điền các bước, precondition, postcondition hoặc business rule theo kinh nghiệm cá nhân nếu không có căn cứ. Đăng nhập đã hoàn thành trước khi bắt đầu nghiệp vụ có thể là precondition; không nhất thiết là include.

## 11. Áp dụng cụ thể cho sơ đồ tổng quát D&K đã được cung cấp

Mục này chỉ dựa trên sơ đồ hình ảnh đã được thảo luận: các Actor Khách hàng, Kỹ sư dữ liệu, Quản trị nền tảng, Người xem BI, Nhân viên cửa hàng, Quản trị viên và Bộ lập lịch Airflow; boundary Nền tảng dữ liệu D&K; năm Use Case cấp tổng quát. Chưa kiểm tra repository, tài liệu nghiệp vụ hoặc cấu hình runtime. Vì vậy các phương án bên dưới là đề xuất có điều kiện, không phải kết luận về triển khai thật của D&K.

| Vấn đề | Việc agent cần kiểm tra | Phương án nếu có bằng chứng | Trạng thái ban đầu |
| --- | --- | --- | --- |
| Boundary Nền tảng dữ liệu D&K có cả mua hàng và vận hành cửa hàng | Tài liệu phạm vi, quan hệ giữa ứng dụng thương mại điện tử và nền tảng dữ liệu; subject của hình | Nếu subject là hệ thống tích hợp, cân nhắc tên Hệ thống thương mại điện tử và nền tảng dữ liệu D&K. Nếu chỉ là nền tảng dữ liệu, xem xét chuyển hệ thống bán hàng ra vai trò bên ngoài hoặc sơ đồ riêng theo giao diện thực tế. Không tự thêm Actor cho mọi service. | NEEDS_VERIFICATION |
| Actor Bộ lập lịch Airflow | Airflow nằm trong subject hay bên ngoài? Ai kích hoạt pipeline? Cấu hình DAG và tích hợp có ý nghĩa gì với subject? | Nếu là bộ phận nội bộ, không biểu diễn như Actor ngoài subject; nếu là hệ thống bên ngoài có tương tác, giữ Actor với tên phù hợp. Không xóa chỉ vì Airflow là công nghệ. | NEEDS_VERIFICATION |
| «system» trên Actor Airflow | Kiểm tra profile/stereotype và quy ước dự án | Nếu không được định nghĩa, dùng Actor thông thường hoặc ký pháp «actor» thay cho stereotype tùy chỉnh không rõ nghĩa. | Ký pháp cần review |
| Generalization từ Quản trị viên về Nhân viên cửa hàng | Kiểm tra role hierarchy, permission, phạm vi cửa hàng/kho, các nghiệp vụ thực tế | Chỉ giữ nếu Quản trị viên thật sự chuyên biệt hóa vai trò Nhân viên cửa hàng. Nếu độc lập, bỏ quan hệ sai và vẽ các Association có căn cứ. Mũi tên hiện tại hướng về Nhân viên cửa hàng là đúng ký pháp nếu đúng ý định chuyên biệt hóa. | NEEDS_VERIFICATION |
| Quản trị viên chưa có Association riêng trực tiếp | Xem quyền, UI, nghiệp vụ quản trị thực tế; kiểm tra cả liên kết kế thừa | Chỉ bổ sung quản lý người dùng/quyền hạn nếu xác nhận có nghiệp vụ. Không tự tạo chức năng riêng chỉ vì tên Actor là Quản trị viên. | NEEDS_VERIFICATION |
| Tên Use Case thiên về thuật ngữ triển khai | Xác định mục tiêu của Actor, tên nghiệp vụ chính thức và khác biệt cần giữ | Xem bảng đề xuất đổi tên bên dưới, không thay tên máy móc. | NEEDS_VERIFICATION |
| Đường nối trong hình có khoảng hở, khó đọc | Đọc source và render ở kích thước báo cáo | Sửa đầu nối, căn chỉnh, vị trí và giao nhau; không thay đổi ngữ nghĩa. | Có thể sửa bố cục sau khi kiểm tra source |
| Không có include/extend | Xem đặc tả hành vi và các quan hệ thực tế | Giữ nguyên nếu không cần include/extend. Không thêm để đủ bốn loại quan hệ. | Không tự coi là lỗi |

### 11.1. Bảng gợi ý chuẩn hóa tên hiện tại

| Tên trên sơ đồ đã cung cấp | Tên đề xuất để xem xét | Điều cần xác minh |
| --- | --- | --- |
| Mua hàng online | Mua hàng trực tuyến | Giữ phạm vi mua hàng thực tế; không tự thu hẹp thành tạo đơn nếu mục tiêu rộng hơn. |
| Mô phỏng nghiệp vụ qua API | Mô phỏng giao dịch nghiệp vụ | Kiểm tra API có phải phần quan trọng của mục tiêu tác nhân không; giữ qua API nếu giúp phân biệt chức năng. |
| Nạp và xử lý dữ liệu Lakehouse | Nạp và xử lý dữ liệu | Giữ Lakehouse nếu cần phân biệt subject hoặc nghiệp vụ. |
| Quản trị quyền Lakehouse | Quản lý quyền truy cập dữ liệu | Kiểm tra đây là quyền dữ liệu, quyền catalog, quyền bảng hay quyền nền tảng; không thay đổi phạm vi quyền. |
| Xem dashboard phân tích | Xem báo cáo phân tích | Xác minh dashboard và báo cáo có cùng nghĩa trong dự án không; có thể giữ Xem dashboard phân tích. |
| Bán hàng, vận hành cửa hàng và kho | Quản lý bán hàng và tồn kho | Tên hiện tại có thể rộng hơn tồn kho. Chỉ rút gọn hoặc tách thành nhiều Use Case nếu không làm mất nghiệp vụ. |

### 11.2. Câu hỏi kiểm tra nghiệp vụ, không phải giả định

- Khách hàng tương tác với subject nào? Storefront có thuộc boundary của sơ đồ đang xét không?
- Kỹ sư dữ liệu mô phỏng nghiệp vụ, kích hoạt pipeline, giám sát xử lý dữ liệu hay đảm nhiệm những hành vi nào khác đã được đặc tả?
- Quản trị nền tảng và Quản trị viên là hai vai trò riêng biệt hay trùng vai trò? Phạm vi quyền cụ thể là gì?
- Người xem BI sử dụng dashboard của hệ thống hay công cụ BI ngoài subject?
- Nhân viên cửa hàng có nghiệp vụ bán hàng, vận hành kho và vận hành cửa hàng cùng một vai trò không? Có giới hạn theo cửa hàng/kho không?
- Airflow là thành phần nội bộ, dịch vụ ngoài hệ thống hay bên thực hiện một giao diện đã xác định?

Nếu không tìm được bằng chứng, giữ vấn đề ở NEEDS_VERIFICATION và báo lại. Không tự trả lời bằng cách suy diễn từ tên Actor hoặc kiến trúc phổ biến.

## 12. Quan niệm sai thường gặp

| Quan niệm | Kết luận | Quy tắc |
| --- | --- | --- |
| Mọi sơ đồ phải có include, extend và generalization. | Sai; chỉ dùng khi đúng ngữ nghĩa. | INC, EXT, GEN |
| Mọi Use Case phải có Actor nối trực tiếp. | Sai; xét mô hình và hành vi được include/extend hoặc kế thừa. | UC-12 |
| Actor chỉ có thể là người. | Sai; có thể là vai trò của hệ thống/thiết bị bên ngoài. | ACT-04 |
| Actor chính bắt buộc nằm bên trái. | Sai; đây là quy ước bố cục. | ACT-12, UI-01 |
| Quản trị viên luôn kế thừa người dùng hoặc nhân viên. | Sai; cần quan hệ chuyên biệt hóa có căn cứ. | GEN-07–11 |
| Mỗi API phải là một Use Case. | Sai; API là bằng chứng/chi tiết triển khai, trừ khi mô tả một mục tiêu phù hợp. | UC-08 |
| Mọi chức năng được bảo vệ đều phải include Đăng nhập. | Sai; phiên đăng nhập có thể là precondition. | INC-06, INC-10 |
| Include thể hiện thứ tự thực hiện. | Sai; nó thể hiện chèn hành vi. | INC-08 |
| Sơ đồ càng nhiều chức năng càng tốt. | Sai; ưu tiên mức trừu tượng, phạm vi và khả năng đọc. | LVL-01–07 |
| UML bắt buộc phải vẽ khung hệ thống. | Sai; boundary hiển thị là tùy chọn trong UML, được ưu tiên cho báo cáo D&K. | SYS-02, SYS-09 |
| Include có thể tạo chu trình. | Sai. | INC-07 |
| Extend hướng từ base sang extension. | Sai; phải hướng từ extension về base. | EXT-05 |
| Mọi Extend bắt buộc có điều kiện riêng hiển thị trên hình. | Sai; điều kiện là tùy chọn, điểm mở rộng phải được xác định trong mô hình. | EXT-07–09 |
| Không được phép dùng thuật ngữ kỹ thuật trong tên Use Case. | Sai; dùng khi thể hiện mục tiêu thực tế trong phạm vi kỹ thuật. | UC-03, UC-06–08 |
| Dùng đường nối không nhãn giữa các Use Case cùng subject để phân rã. | Sai. | AS-05, LVL-06 |
| Sơ đồ Use Case mô tả chi tiết thuật toán hoặc kiến trúc. | Sai mục đích; chọn artifact phù hợp. | CORE-02, mục 8 |

## 13. Checklist nghiệm thu

Khi kiểm tra, gán từng mục một trong các trạng thái PASS, FAIL, NEEDS_VERIFICATION, N/A. Chỉ dùng N/A khi quy tắc không áp dụng và ghi lý do (ví dụ sơ đồ không có Extend). Checkbox được đánh dấu khi đã hoàn thành việc kiểm tra, không đồng nghĩa mục đó mặc nhiên PASS. Không bỏ qua lỗi UML bằng cách đánh giá điểm trung bình.

### A. Phạm vi và nghiệp vụ

- [ ] A01 — Subject và mục đích sơ đồ đã xác định rõ; as-is/to-be không bị trộn. (SYS-01, DK-03)
- [ ] A02 — Các Use Case thuộc phạm vi có bằng chứng; không gán chức năng của hệ thống khác. (SYS-04, SYS-06)
- [ ] A03 — Actor nằm ngoài subject; phân biệt đúng hệ thống bên ngoài với thành phần nội bộ. (ACT-01, ACT-08, SYS-05)
- [ ] A04 — Actor đại diện vai trò, có tên và không trùng lặp không cần thiết. (ACT-02, ACT-03, ACT-09–11)
- [ ] A05 — Mỗi Use Case có tên và mục tiêu/hành vi có ý nghĩa. (UC-02–05)
- [ ] A06 — Không đưa chi tiết triển khai, API, SQL, UI không cần thiết thành Use Case độc lập. (UC-06–08)
- [ ] A07 — Mức độ trừu tượng phù hợp và không có phần tử dư thừa không có lý do. (UC-09–10, ACT-10, LVL-01–03)
- [ ] A08 — Các Actor/Use Case/quan hệ nghiệp vụ có nguồn truy vết; chưa xác minh thì ghi rõ. (DK-04–07, UC-13)
- [ ] A09 — Không tự thêm chức năng hoặc quyền hạn không có bằng chứng. (DK-05–08)

### B. Ký pháp và ngữ nghĩa UML

- [ ] B01 — Actor và Use Case sử dụng ký pháp hợp lệ, tên đọc được. (ACT-11, UC-01–02)
- [ ] B02 — Boundary nếu có được vẽ đúng, tên và vị trí phần tử rõ ràng. (SYS-02–05)
- [ ] B03 — Association sử dụng đường liền và phản ánh đúng tương tác. (AS-01–02, AS-08)
- [ ] B04 — Không có Association giữa hai Use Case cùng subject, không có Association n-ngôi chứa Use Case. (AS-05, AS-07)
- [ ] B05 — Include có đường nét đứt, đầu mũi tên mở, nhãn đúng và hướng đến Use Case được bao gồm. (INC-01–05)
- [ ] B06 — Include thực sự chèn hành vi cần thiết; không có chu trình trực tiếp/gián tiếp. (INC-06–07)
- [ ] B07 — Extend có đường nét đứt, đầu mũi tên mở, nhãn đúng và hướng về base. (EXT-01–05)
- [ ] B08 — Base của Extend có ý nghĩa độc lập; extension point và điều kiện nếu có được xác định trong mô hình/đặc tả. (EXT-06–09)
- [ ] B09 — Generalization nối đúng loại phần tử, đường liền và tam giác rỗng hướng về phần tử cha. (GEN-01–06)
- [ ] B10 — Generalization đúng ngữ nghĩa chuyên biệt hóa, không có chu trình; quyền của Actor được kiểm tra khi liên quan. (GEN-07–11)
- [ ] B11 — Không sử dụng quan hệ Use Case thay cho thứ tự, luồng dữ liệu hoặc phân rã chức năng. (AS-03–04, INC-08, EXT-10, LVL-06)
- [ ] B12 — Không ép dùng include, extend, generalization hoặc liên kết trực tiếp Actor nếu không cần. (UC-12, mục 5)

### C. Chất lượng trình bày và tài liệu

- [ ] C01 — Đường nối gắn đúng phần tử, hạn chế giao nhau và không đè lên chữ/hình. (AS-06, UI-03–07)
- [ ] C02 — Actor chính/hỗ trợ và các nhóm chức năng được bố trí dễ đọc; không ép layout làm sai ngữ nghĩa. (UI-01–04)
- [ ] C03 — Font, tiếng Việt, thuật ngữ, màu sắc và độ tương phản phù hợp tài liệu. (UI-08–12)
- [ ] C04 — Hình đọc được khi chèn báo cáo; tên hình, caption, số thứ tự phù hợp quy cách. (UI-10, UI-13–15)
- [ ] C05 — Sơ đồ tổng quát, sơ đồ chi tiết, Actor/Use Case ID và đặc tả nhất quán. (SYS-08, LVL-04–05)
- [ ] C06 — Use Case quan trọng có đặc tả hoặc vấn đề thiếu đặc tả được ghi nhận; không bịa nội dung để điền. (mục 10)
- [ ] C07 — Source sơ đồ và artifact sinh ra đồng bộ; đã render và kiểm tra trực quan nếu môi trường hỗ trợ. (DK-09, DK-11)
- [ ] C08 — Không thay đổi code nghiệp vụ hoặc tệp không liên quan ngoài phạm vi yêu cầu. (DK-10)
- [ ] C09 — Báo cáo nghiệm thu có bằng chứng, quy tắc vi phạm, cách sửa, giới hạn và vấn đề chưa xác minh. (DK-12)

### Tiêu chí hoàn thành

| Mức | Điều kiện |
| --- | --- |
| PASS | Không còn lỗi UML hoặc lỗi nghiệp vụ đã xác định; các quy ước DK áp dụng được đáp ứng; ngoại lệ BP có lý do; đã kiểm tra artifact hoặc có bằng chứng kiểm tra được chấp nhận. |
| NEEDS_VERIFICATION | Chưa đủ căn cứ về phạm vi, vai trò, chức năng, quan hệ hoặc chưa thể thực hiện kiểm tra cần thiết. Không tuyên bố đã nghiệm thu toàn bộ. |
| FAIL | Còn lỗi ký pháp/ngữ nghĩa UML, nghiệp vụ sai có bằng chứng, hoặc thiếu yêu cầu nghiệm thu bắt buộc. |

Có thể tách kết quả UML syntax, Business semantics, Layout/render và Traceability để chỉ ra phần nào đã đạt; không dùng phần layout tốt để bù cho sai nghiệp vụ.

## 14. Hướng dẫn PlantUML và đầu ra dành cho Agent

Nếu repository sử dụng PlantUML, ưu tiên giữ source `.puml` hoặc định dạng nguồn hiện có. Nếu dùng Draw.io hoặc công cụ khác, áp dụng cùng ngữ nghĩa UML và sử dụng pipeline hiện có; không bắt buộc chuyển sang PlantUML. [R13]

### 14.1. Mẫu ký pháp tối giản

Đây là ví dụ tổng hợp bằng các tên giả định, không phải sơ đồ chính thức của D&K.

```plantuml
@startuml
left to right direction
actor "Vai trò tổng quát" as ParentActor
actor "Vai trò chuyên biệt" as ChildActor
actor "Hệ thống bên ngoài" as ExternalActor

ChildActor --|> ParentActor

rectangle "Subject minh họa" {
  usecase "Thực hiện mục tiêu" as BaseUC
  usecase "Thực hiện hành vi chung" as IncludedUC
  usecase "Bổ sung hành vi tùy điều kiện" as ExtensionUC

  BaseUC ..> IncludedUC : <<include>>
  ExtensionUC ..> BaseUC : <<extend>>
  note on link
    Extension point: Điểm mở rộng minh họa
    Condition: Điều kiện đã xác định
  end note
}
ParentActor -- BaseUC
ExternalActor -- IncludedUC
@enduml
```

- `--` là Association liền không đầu mũi tên.
- `..>` là đường nét đứt với đầu mũi tên mở; nhãn `<<include>>` và `<<extend>>` được dùng theo cú pháp PlantUML để hiển thị từ khóa UML.
- `--|>` là Generalization hướng về phần tử cha với đầu tam giác rỗng.
- Dùng alias ổn định, không có khoảng trắng; dùng tên hiển thị tiếng Việt nhất quán.
- `note on link` là minh họa trực quan, không thay thế bằng chứng nghiệp vụ hoặc đặc tả extension point.
- Ví dụ PlantUML trong tài liệu này minh họa cú pháp; cần render bằng phiên bản/cấu hình thực tế trong repo trước khi dùng làm artifact.

### 14.2. Prompt mẫu giao nhiệm vụ cho Coding Agent

```text
Đọc docs/standards/use-case-diagram-guidelines.md (hoặc đường dẫn thật của file)
và toàn bộ hướng dẫn repository áp dụng cho các tệp cần sửa.

Mục tiêu: review/chỉnh sửa các sơ đồ Use Case D&K theo UML 2.5.1 và guideline,
không tự suy diễn hoặc mở rộng nghiệp vụ.

1. Tìm source sơ đồ, artifact đã sinh, tài liệu phạm vi và đặc tả liên quan.
2. Xác định subject của từng hình và mô hình as-is/to-be.
3. Đối chiếu Actor, Use Case, Association, Include, Extend, Generalization với
   tài liệu yêu cầu, source, phân quyền, API, UI, pipeline, cấu hình và test liên quan.
4. Lập bảng vấn đề gồm: file/vị trí, quy tắc, bằng chứng, mức độ, cách xử lý.
5. Sửa các lỗi UML/bố cục chắc chắn; chỉ thay đổi nghiệp vụ khi có bằng chứng.
   Thiếu căn cứ hoặc có mâu thuẫn: NEEDS_VERIFICATION; không tự thêm chức năng.
6. Dùng source và công cụ render hiện có; không thay đổi code nghiệp vụ/hạ tầng.
7. Render và kiểm tra hình thực tế; chạy build/check hiện có nếu khả thi.
8. Đánh giá checklist mục 13, giải thích N/A và các giới hạn kiểm tra.
9. Báo cáo tệp đã thay đổi, vấn đề đã sửa, bằng chứng, vấn đề còn mở và artifact.

Không thêm include/extend/generalization để trang trí. Không mặc định Airflow là
Actor hay thành phần nội bộ. Không mặc định quản trị viên kế thừa nhân viên.
Không khẳng định PASS cho nội dung chưa được kiểm chứng.
```

### 14.3. Mẫu báo cáo review cuối cùng

```markdown
## Use Case review

- Subject và phạm vi:
- As-is / to-be:
- Nguồn đã kiểm tra:
- Tệp đã thay đổi:
- Artifact đã sinh:

| ID | Vị trí | Quy tắc | Mức độ | Bằng chứng | Cách xử lý | Trạng thái |
| --- | --- | --- | --- | --- | --- | --- |
| <issue> | <file:line> | <rule ID> | <UML / BUSINESS / PRESENTATION> | <nguồn> | <thay đổi> | <PASS / FAIL / NEEDS_VERIFICATION / N/A> |

### Kiểm chứng
- UML syntax:
- Business semantics:
- Traceability:
- Layout/render:
- Build/check đã chạy và kết quả:
- Build/check chưa chạy và lý do:

### Vấn đề cần xác minh
- <Câu hỏi cụ thể, nguồn còn thiếu, tác động>

### Kết luận
- <PASS / FAIL / NEEDS_VERIFICATION>
```

## 15. Tài liệu tham khảo

Các nguồn sau là căn cứ cho phần lý thuyết, không phải bằng chứng nghiệp vụ D&K. Nội dung trong guideline được diễn giải và hệ thống hóa, không sao chép nguyên văn tài liệu tham khảo.

| Mã | Nguồn | Vai trò |
| --- | --- | --- |
| R1 | OMG — Unified Modeling Language 2.5.1 — normative document formal/17-12-05, Chương 18: Use Cases | Chuẩn UML chính thức được chọn; ưu tiên khi nguồn khác không thống nhất. |
| R2 | IBM — Use-case diagrams | Mục tiêu, phạm vi, Actor, Use Case và mô hình yêu cầu. |
| R3 | IBM — Creating use-case diagrams | Subject, boundary là tùy chọn, cách xây dựng và tổ chức sơ đồ. |
| R4 | IBM — Relationships in use-case diagrams | Các loại quan hệ UML. |
| R5 | IBM — Include relationships | Ngữ nghĩa, ký pháp và chiều mũi tên Include. |
| R6 | IBM — Extend relationships | Hành vi bổ sung, base độc lập và ký pháp Extend. |
| R7 | IBM — Generalization relationships | Generalization, loại phần tử, kế thừa. |
| R8 | Scott W. Ambler — The Elements of UML 2.0 Style, Chapter 4: UML Use-Case Diagrams | Best practices về góc nhìn stakeholder, đặt tên và tài liệu đặc tả. |
| R9 | UML-Diagrams.org — Use Case Diagrams Reference | Tham khảo minh họa ký pháp UML 2.x, không phải nguồn chuẩn chính thức. Xem thêm Use Case, Subject, Association, Include, Extend. |
| R10 | Eclipse UML2 — UseCase API and validation constraints | Đối chiếu các ràng buộc tên Use Case, Association nhị phân, không Association giữa Use Case cùng subject, không include vòng. |
| R11 | IBM — Adding extend relationships to UML diagrams | Xác định extension point khi tạo Extend. |
| R12 | Scott W. Ambler — General Diagramming Guidelines | Tham khảo quy ước trình bày; các quy tắc UI cụ thể là đề xuất thực hành của guideline. |
| R13 | PlantUML — Use Case Diagram syntax and features | Cú pháp công cụ render, không thay thế ngữ nghĩa UML. |

### Giới hạn xác minh nguồn và phạm vi

- Đã kiểm tra trang công bố chuẩn UML 2.5.1 của OMG và các tài liệu trực tuyến liên quan của IBM, Cambridge, UML-Diagrams.org, Eclipse và PlantUML. Tệp PDF normative của OMG không truy cập được qua công cụ tra cứu trong lần tổng hợp này, nên không tuyên bố đã đọc toàn văn Chương 18 của PDF. Các nội dung phân loại UML được đối chiếu với các nguồn diễn giải và ràng buộc UML2 có thể truy cập; khi cần giải quyết tranh chấp ký pháp hoặc ngữ nghĩa chính xác, phải tra văn bản normative của OMG.
- Các nhãn DK là quy ước đề xuất dành cho agent, không phải quy định đã được dự án phê duyệt hoặc một phần của UML.
- Chưa đọc repository D&K, chưa xác minh nghiệp vụ hoặc render các ví dụ PlantUML trong môi trường dự án. Không dùng ví dụ như bằng chứng triển khai.

**Nguyên tắc cuối cùng** — Đúng UML, đúng subject, đúng nghiệp vụ có bằng chứng và dễ đọc. Khi thiếu bằng chứng, ghi nhận điều chưa biết thay vì tạo mô hình giả định rồi trình bày như sự thật.
