# Theo dõi lỗi, khó khăn và cách xử lý — D&K Data Lakehouse

Mốc tổng hợp: **06/12/2026**, giờ Việt Nam, đối chiếu với bản báo cáo V2 tại `97fcb00`. Phạm vi gồm các vấn đề có dấu vết trong đợt hoàn thiện đồ án, triển khai BI, kiểm thử pipeline, benchmark và bàn giao báo cáo. Các sửa đổi cũ được nhóm riêng theo lịch sử Git; vấn đề của công cụ hỗ trợ không được tính là lỗi của Lakehouse. Tài liệu này dùng để theo dõi nội bộ, không thay thế [Báo cáo V2](FINAL_REPORT_V2.md) hoặc [hướng dẫn vận hành](OPERATIONS.md).

## Cách đọc và cập nhật

- **Đã xử lý**: đã có cách xử lý và kiểm chứng trong phạm vi ghi ở dòng đó.
- **Khắc phục một phần**: đã phục hồi hoặc đã xác nhận một phần đầu ra; chưa đủ bằng chứng đóng vấn đề.
- **Mở**: lỗi hoặc sai lệch còn tồn tại, hoặc chưa tìm được nguyên nhân gốc.
- **Giới hạn**: điều kiện hoặc phạm vi chưa kiểm chứng; không tự coi là lỗi triển khai.
- Khi cập nhật, giữ nguyên mã, thêm lần quan sát mới, mã lượt chạy hoặc query ID và bằng chứng. Chỉ đổi sang **Đã xử lý** khi đạt tiêu chí đóng; không thay log, mã thoát hoặc kết quả cũ bằng kết quả của lần chạy lại. Không lưu thông tin xác thực, cookie, URL có chữ ký hoặc log thô có thể chứa bí mật.

## 1. Việc còn mở nên xử lý trước

| Thứ tự đề xuất | Mã | Việc tiếp theo và tiêu chí đóng |
|---|---|---|
| 1 | RUN-05 | Khoanh `maintenance.optimize` đến bảng, snapshot và tầng I/O lỗi bằng query ID. Giữ log gốc; kiểm đọc độc lập trên sandbox. Xác minh biện pháp xử lý bằng một lượt có đối soát, cả ba bước bảo trì đạt và DAG tăng dần đạt 64/64. Không mặc định đây là tệp lỗi cũ. |
| 2 | PIPE-04, PIPE-05 | Trích 19 dòng cảnh báo và xác định tập khóa liên quan; đối chiếu biến động tồn, trạng thái xóa, cutoff danh mục và số dư đầu kỳ giữa PostgreSQL, Silver và Gold. Đóng khi giải thích được toàn bộ sai lệch và phép kiểm sổ kho chạy lại không còn cảnh báo trên dữ liệu đối chứng. |
| 3 | PIPE-01, PIPE-02 | Thử phát hiện hoặc nạp bù giao dịch commit muộn và kiểm tính nhất quán khi chỉ một mart lỗi. Xác nhận ca tái hiện không còn thiếu hoặc đếm trùng, và người dùng BI biết kỳ nào chưa được nghiệm thu. |
| 4 | DATA-02, DATA-03, RUN-01, RUN-02, RUN-03, RUN-04 | Kiểm riêng tệp Parquet cũ: chỉ xác nhận khôi phục khi đọc đủ, xác minh nội dung và truy vấn lại bảng liên quan. Tách lỗi tệp, lỗi trang PostgreSQL và crash; đối chiếu ở volume/host sạch. Chỉ kết luận cùng nguyên nhân khi có tái hiện hoặc bằng chứng trực tiếp. |
| 5 | BENCH-01, BENCH-02 | Sau khi đầu vào và đầu ra đã đạt, đo lặp hai chiến lược 1m cùng snapshot, cutoff và kiểu tải. Tách thời gian tới Gold, bảo trì và thời gian phục hồi; không dùng số từ lượt lỗi hoặc retry làm lượt đo sạch. |

## 2. Dữ liệu, pipeline và chất lượng

| Mã | Lỗi hoặc khó khăn — căn cứ | Đã xử lý / cách xử lý tiếp | Trạng thái |
|---|---|---|---|
| DATA-01 | Dễ nhầm `1m` là một triệu đơn tổng hoặc mọi phép thử dùng một snapshot. Tập lịch sử đã chốt có 997.667 online + 149.650 POS = 1.147.317 đơn; benchmark và ca nạp dùng dữ liệu phát sinh riêng. | Chốt preset 1m làm tập chính cho KPI/BI/RLS đến hết 30/06/2026; dán nhãn riêng cho ca 1m nạp mới, ca nhỏ và benchmark 100k. H&M/Olist chỉ tham chiếu quy luật sinh. Xem báo cáo §1.4, §4.7 và §4.8.1. | Đã xử lý |
| DATA-02 | Một tệp Parquet trong sandbox 1m cũ không đọc hết; đọc thẳng qua MinIO cũng dừng tại cùng offset. Lượt đọc đủ dự kiến 77.971.642 byte, thực nhận 37.748.736 byte. | Cô lập tệp và lượt đo; đối chứng multipart mới đọc đủ, kiểm SHA-256 và giải mã Parquet. Tệp cũ chưa khôi phục; không xóa object hoặc sửa snapshot theo suy đoán. `pipeline-retest-1m.json`. | Mở |
| DATA-03 | Lượt dựng nguồn 1m mới báo `invalid page` / sai checksum ở `public.order_status_history`, tái hiện độc lập ở block 33484. | Dừng trước pipeline, không bỏ kiểm checksum; dựng volume mới. Lượt đối chứng quét 2.105 tệp, 883.192 block, không có checksum sai. Không chữa volume cũ và chưa chứng minh cùng nguyên nhân với DATA-02. `pipeline-retest-1m.json`, `pipeline-rebuild-1m.json`. | Khắc phục một phần |
| DATA-04 | Preset 100k vượt dung sai ở độ tập trung sản phẩm bán chạy và tỷ lệ đơn ngày sale; 50m chỉ có cấu hình. | Giữ kết quả 20/22 ở 100k, 22/22 ở 1m và 10m; không coi sai lệch hành vi là sai sổ kho. Chưa tinh chỉnh để đạt hai ngưỡng 100k hoặc xác nhận chạy 50m. Bảng 4.3. | Giới hạn |
| PIPE-01 | Đơn `920002` commit sau khi trích xong, dù `updated_at` nằm trong kỳ cũ; hai kỳ vẫn xanh nhưng Gold không có đơn. | Khởi tạo lại từ nguồn trong ca thử: đạt 110/110, đơn vào đúng một lần, đơn đối chứng không đổi. Chưa có cơ chế tự phát hiện hoặc nạp bù giao dịch muộn. Bảng 4.11; `pipeline-resilience.json`. | Khắc phục một phần |
| PIPE-02 | Thử chủ động làm lỗi SQL ở mart doanh thu: fact và mart đơn hàng đã commit, mart doanh thu chưa có dòng; 59/64 tác vụ thành công. | Bỏ lỗi, preview rồi Clear đúng mart lỗi và bốn tác vụ phụ thuộc; cùng lượt lên 64/64, không nạp trùng. Đây là thử phục hồi, không phải lỗi cú pháp trong mã gốc. Khả năng xuất bản dở dang giữa các bảng vẫn tồn tại. Bảng 4.10; `pipeline-resilience.json`. | Khắc phục một phần |
| PIPE-03 | Nhầm ngày logic với thời điểm trong mã lượt chạy bù; kích hoạt sai cách có thể thiếu cửa sổ hoặc sensor chờ nhầm kỳ. | Chạy cặp danh mục/tăng dần cùng ngày logic và đọc `data_interval_start/end` từ metadata. Ca biên xác nhận `910002` ở đầu vào đúng một lần, `910003` ở cận cuối không vào; 33 dòng đối soát khớp. `incremental-evidence.json`. | Đã xử lý |
| PIPE-04 | `fact_inventory_daily` vượt giới hạn 1 GB; truy vấn tái hiện ghi `HashBuilderOperator` dùng 752,75 MB. | Tách tập khóa/ngày tính lại khỏi phép nối số dư đầu kỳ (`05e559a`), không nâng giới hạn. Truy vấn đối chứng hoàn tất khoảng 8,58 giây, fixture 11 dòng khớp trước/sau. Phép ghi tăng dần sau đó xác nhận ca +7 (151 → 158) và kiểm grain đạt; chưa xác minh mọi vị trí hay tải. `pipeline-retest-1m.json`, `e2e-1m-verification.json`. | Khắc phục một phần |
| PIPE-05 | Trong phép thử 1m sau sửa, `inventory_matches_ledger` cảnh báo 19 dòng; bộ kiểm cuối Gold có 4 đạt, 1 cảnh báo, 0 lỗi. | Giữ cảnh báo trong báo cáo; không suy ra do bản sửa bộ nhớ. Ca +7 và kiểm grain chỉ chứng minh đúng trong phạm vi đã kiểm. Cần truy vết sai lệch theo khóa/ngày trước khi nghiệm thu tồn kho. `e2e-1m-verification.json`. | Mở |
| PIPE-06 | So rebuild với nightly có thể dùng cutoff danh mục khác dù cùng ngày nghiệp vụ; đã quan sát 2.000 và 2.019 biến thể ở một cặp đối chứng. | Tách thời điểm tham chiếu khỏi ngày nghiệp vụ, yêu cầu hai nhánh dùng cùng snapshot/cutoff và kiểm tập khóa. Không lấy init thành công thay bằng chứng ghi incremental. Ghi nhận rà soát cặp chạy 1m; đây chưa phải một phép so sánh toàn tuyến hợp lệ. | Giới hạn |
| PIPE-07 | Snapshot mới, DAG xanh hoặc `gold.tests` hoàn tất không đồng nghĩa dữ liệu của kỳ đầy đủ. Bảo trì cũng có thể tạo snapshot mới mà số liệu không đổi. | Tách mốc kỹ thuật khỏi kỳ nghiệp vụ đã đối soát; dùng tập khóa, số tiền và chỉ tiêu theo đúng ngày. Bảng 4.9 mô tả các điểm chặn và tiêu chí nghiệm thu. Chưa có chỉ tiêu tự động đánh dấu kỳ đã đối soát trên dashboard. | Giới hạn |

## 3. Môi trường và benchmark

| Mã | Lỗi hoặc khó khăn — căn cứ | Đã xử lý / cách xử lý tiếp | Trạng thái |
|---|---|---|---|
| RUN-01 | Lượt khởi tạo 1m dừng ở mart khách hàng; Trino ghi `SIGSEGV` trong luồng GC HotSpot và bộ ghi crash cũng lỗi. | Lưu báo cáo JVM, khởi động lại riêng Trino và phục hồi các mart bị ảnh hưởng; đối soát 897.403 đơn và 797.806.074.700 VND. Chưa xác định nguyên nhân sâu; kiểm RAM 256 MB không khóa không loại trừ lỗi máy. `pipeline-rebuild-1m.json`. | Khắc phục một phần |
| RUN-02 | Sau khi khởi động lại Trino, đọc S3 ở sandbox trả HTTP 403. | Khởi động lại riêng Polaris và xác nhận đọc bảng thực sự được; không khởi động lại MinIO dùng vùng lưu trữ tạm. Chưa chứng minh do vòng đời thông tin xác thực hoặc liên quan đến SIGSEGV. Hồ sơ phục hồi 1m. | Khắc phục một phần |
| RUN-03 | Scheduler thoát mã 139 trong bước bảo trì sau phục hồi; không ghi nhận OOM kill. | Lưu trạng thái độc lập với thời hạn của script theo dõi, không dùng lượt này để benchmark. Chưa có chẩn đoán gốc. `pipeline-rebuild-1m.json`. | Mở |
| RUN-04 | Ca 1m đến Superset: tiến trình dbt của `gold.mart_customer_cohort_monthly` thoát `-11` ở lần thử đầu. | Airflow tự thử lại và tác vụ thành công; giữ mã thoát và số attempt. Không gộp với lỗi JVM hoặc scheduler khi chưa có bằng chứng. `e2e-1m-verification.json`. | Khắc phục một phần |
| RUN-05 | Ca 1m đến Superset: `maintenance.optimize` lỗi `GENERIC_INTERNAL_ERROR` / `java.io.IOException` cả ba lần; `expire` và `orphan` không chạy. | Ghi 30/30 danh mục, 61/64 tăng dần và DAG `failed`, dù đối soát bán hàng đến trình duyệt đạt. Ba query ID lưu trong `e2e-1m-verification.json`. Chưa xác định tầng I/O gốc hoặc đóng lỗi. | Mở |
| RUN-06 | Trino 100k khởi động lỗi `VerifyError: Bad instruction: d7`, exit 100; restart hoặc tắt chia sẻ lớp JVM không giải quyết. JAR Jetty sai CRC tại lớp `HttpField` và khác bản đối chứng một byte. | Lần mount đầu bị chặn vì đối chiếu nhầm checksum; sửa checksum tham chiếu, kiểm JAR cùng phiên bản rồi mount chỉ đọc vào sandbox. Chờ đường xác thực sẵn sàng sau một lượt HTTP 500; xác nhận Trino đọc 117.990 đơn Staging, đúng 1.000 đơn mới. Không sửa image/stack chính; chưa biết vì sao byte gốc thay đổi. `pipeline-staging-benchmark-100k.json`. | Đã xử lý |
| RUN-07 | Gate checksum bị chặn hai lần: PostgreSQL chưa shutdown sạch (`pg_checksums` từ chối), sau đó bộ lọc nhầm thông báo `amcheck ... skipping` với việc bỏ kiểm. | Thêm `CHECKPOINT`, chờ shutdown sạch và exit 0, mount volume chỉ đọc khi quét. Tạo extension riêng trước khi chạy kiểm; vẫn chặn warning/error/skip thật. `pipeline-rebuild-1m.json`, nhật ký gate sandbox. | Đã xử lý |
| RUN-08 | Compose chờ nhầm container khởi tạo MinIO dùng một lần; container exit 0 nhưng lệnh chờ chung thất bại. | Tách lệnh chạy init khỏi việc đợi dịch vụ, xác nhận MinIO healthy và đối chứng multipart đọc lại đủ. Không coi exit 0 của init là bằng chứng toàn hệ thống sẵn sàng. Nhật ký gate sandbox. | Đã xử lý |
| RUN-09 | Một số đầu ra khởi tạo sandbox có thể chứa thông tin xác thực; không dùng log thô làm minh chứng bàn giao. | Chỉ trích trường được phép như mã lỗi, số dòng, query ID và trạng thái; lọc trước khi chia sẻ hoặc đóng gói. Không có kết luận về lộ thông tin xác thực của stack chính; nếu xác nhận thông tin dùng thật đã lộ thì phải thu hồi hoặc đổi. | Khắc phục một phần |
| BENCH-01 | Một lượt mỗi cách trên 1m, không reset cache và có tải dùng chung; cả hai nhánh có lỗi ngoài mốc bán hàng. | Công bố đúng mốc ba bảng bán hàng đã đối soát (314,49 so với 332,02 giây; chênh 17,53 giây). Không dùng số này để suy độ trễ toàn tuyến, mức cải thiện ổn định hoặc SLA. Bảng 4.12; `pipeline-strategy-1m.json`. | Giới hạn |
| BENCH-02 | Không có cặp nạp tăng dần/dựng lại 1m hoàn chỉnh và sạch. Script thu thập ban đầu dừng ở assertion vì một nhánh không đạt cổng thành công. | Không hạ cổng toàn tuyến. Báo riêng benchmark Staging 100k: cùng nguồn, ba lượt/mỗi cách, 2,61 so với 31,09 giây, đối soát theo phạm vi chung. Số đo không gồm Airflow, Gold, Trino, phục hồi hay kiểm đọc lại. Bảng 4.13. | Giới hạn |
| BENCH-03 | Harness 100k gọi trích xuất ngoài ngữ cảnh task Airflow nên không lấy được connection `oltp_postgres`. | Sửa cách lấy connection trong sandbox rồi chạy lại ba cặp đo; không tính lượt lỗi. Đọc lại độc lập 19 bảng và kiểm tra tổng tiền, khóa đơn, điều chỉnh kho. `pipeline-staging-benchmark-100k.json`. | Đã xử lý |

## 4. Kiểm thử, giao diện và phân quyền

| Mã | Lỗi hoặc khó khăn — căn cứ | Đã xử lý / cách xử lý tiếp | Trạng thái |
|---|---|---|---|
| QA-01 | Môi trường thử có thể đụng cổng, volume hoặc mạng của stack chính; giai đoạn boot gặp scheduler chưa chạy. | Dùng project/volume riêng, mount checkout chỉ đọc, không publish cổng; kiểm nhãn và readiness trước khi trigger. Sau đó chạy được cặp DAG thử và thu metadata độc lập. | Đã xử lý |
| QA-02 | Ca Console chọn số lượng vượt tồn fixture, và giao dịch tạo ở giờ thực không tự rơi vào kỳ đã đóng. | Dùng số lượng 8 khi tồn đầu là 10, gọi API thật; chỉ dịch dấu thời gian của fixture, gồm bản ghi vận đơn liên quan. Sau nạp đối soát một đơn COD / 1.000.000 VND. Không gọi đây là thao tác UI Console. `console-superset-e2e.json`. | Đã xử lý |
| QA-03 | Replay sớm báo `AlreadyRunningBackfill`; đếm `dag_run` không đủ để biết lần chạy mới vì mã lượt có thể được dùng lại. | Chờ `completed_at`, đọc backfill ID và attempt; đối soát trước/sau replay, số đơn và tiền không tăng. `console-superset-e2e.json`. | Đã xử lý |
| QA-04 | Preview Airflow `--task-regex` với biểu thức neo không chọn task mong muốn; lệnh vẫn có thể thoát 0. | Dùng tên khớp thực tế, preview đúng năm task trước Clear và kiểm `clear_number`, attempt sau chạy. Không chỉnh trực tiếp metadata để tạo trạng thái đạt. `pipeline-resilience.json`. | Đã xử lý |
| QA-05 | Script giám sát hết thời gian khi DAG vẫn chạy (mốc đã thấy 107/110); timeout lệnh không phải kết luận DAG thất bại. Một lượt unittest cũng hết hạn 40 giây. | Đọc metadata song song với kết quả script; chạy suite với cửa sổ phù hợp. Lượt xác minh trước commit `05e559a` chạy 122 test Airflow, đạt. | Đã xử lý |
| QA-06 | Lỗi harness phụ: `iter_chunks` không có trên response stream; truy vấn metadata dùng sai khóa hoặc tên cột chưa định danh; verifier gặp `KeyError: 'stock'` khi artifact thiếu trường. | Đọc/đóng stream bằng API có sẵn; ghép metadata theo khóa đúng; sửa hợp đồng dữ liệu của bộ thu và chạy xác minh lại. Không tính những lỗi công cụ này là lỗi logic Lakehouse. Hồ sơ đối chứng multipart và E2E. | Đã xử lý |
| QA-07 | Thử bộ nhớ lần đầu gọi nhầm đường dẫn `memtester`; khi chạy đúng lại không được khóa RAM. | Chạy đúng binary, 18 phép kiểm trên 256 MB không khóa đạt. Kết quả chỉ áp dụng vùng đã thử; không đủ loại trừ RAM hoặc phần cứng. Xem RUN-01. | Giới hạn |
| BI-01 | Dashboard lịch sử dùng ngày chốt có thể không hiện đơn mới dù Gold đã cập nhật; `No data` ở kỳ không có giao dịch là đúng. | Dùng bản sao lịch sử cho ảnh gốc; demo live dùng dashboard vận hành với ngày/kênh xác định. Trên ca 1m, trước là `No data`, sau là 1.000 đơn và thẻ 198 triệu VND (làm tròn từ 197.525.000 VND). Không đổi ảnh lịch sử để khớp ca thử. Bảng 4.8. | Đã xử lý |
| BI-02 | Hai chi nhánh có cùng 37.412 đơn POS, nên KPI đếm đơn không đủ chứng minh RLS. Tài khoản thiếu phạm vi không được đọc chéo. | So khóa chi nhánh, doanh thu và tồn bằng Trino; kiểm ca lọc chéo trả rỗng, đổi chi nhánh có tác dụng với truy vấn mới và vô hiệu hóa trả 403 ở API thử. Không suy ra thu hồi được dữ liệu đã tải xuống hoặc mọi role đều đạt. `superset-rls-1m.json`. | Đã xử lý |
| BI-03 | SQL Lab có nguy cơ cấp phạm vi toàn chuỗi cho quản lý có `store_id` nếu chỉ kiểm vai trò. | Bắt buộc active, opt-in, vai trò đủ điều kiện và `store_id IS NULL`. Kết nối chỉ đọc đúng hai mart bán hàng, đọc `fact_order` bị chặn. `3bcb542`; không suy ra cho phép truy vấn mọi mart. | Đã xử lý |
| BI-04 | Các lượt dựng BI phụ gặp lỗi cú pháp cấu hình mount, tạo metadata quyền trùng; SQL Lab sandbox thiếu bucket hoặc gặp lệnh trước `COMMIT` thiếu dấu kết thúc. | Chỉnh cấu hình/test sandbox và câu lệnh, dựng đúng phụ thuộc, chạy lại kiểm đọc/deny và đồng bộ quyền. Không đưa lỗi bootstrap vào kết quả phân quyền. Hồ sơ kiểm RLS và triển khai SQL Lab. | Đã xử lý |
| BI-05 | Kết quả API biểu đồ chưa chứng minh trình duyệt hiển thị đúng; có lần chụp khi bộ lọc còn tải. | Dùng trình duyệt thật, chờ bộ lọc cùng hai KPI; đối soát truy vấn mạng, giá trị trên giao diện và ảnh trước–sau. Phạm vi chỉ hai KPI của dashboard Doanh thu bán lẻ, không phải toàn bộ biểu đồ. `e2e-1m-verification.json`, `e2e-1m-before.png`, `e2e-1m-after.png`. | Đã xử lý |

## 5. Viết và bàn giao báo cáo

| Mã | Lỗi hoặc khó khăn — căn cứ | Đã xử lý / cách xử lý tiếp | Trạng thái |
|---|---|---|---|
| DOC-01 | V1, bản mới và tài liệu hỗ trợ dễ trộn phạm vi; số lịch sử, bảng/mart hiện tại và phần chưa báo cáo không đồng nhất. | Giữ V1 làm lịch sử; viết lại V2 theo phạm vi đã chốt, không dùng tên file code thay mô tả cách hoạt động. Đồng bộ tám dashboard và đặc tả use case với sơ đồ; dọn hướng dẫn cũ tại `951070a`. | Đã xử lý |
| DOC-02 | Markdown từng không render một bảng khi dòng dẫn chen giữa tiêu đề và vạch phân cách; bảng ca 1m ban đầu chưa được đánh số và chưa có trong danh mục. | Chuyển lời dẫn ra ngoài bảng; thêm Bảng 4.8, đánh số lại tới 4.13 và sửa mọi dẫn chiếu. Kiểm parser, neo, ảnh, mục lục và danh mục. `97fcb00`. | Đã xử lý |
| DOC-03 | Số KPI, ca 1m, benchmark và trạng thái Airflow có thể bị tóm lược rộng hơn bằng chứng. | Đồng bộ Tóm tắt, bảng mục tiêu, kết luận và giới hạn; nêu rõ 61/64, cảnh báo 19 dòng, 100k chỉ đo Staging. Không đánh đồng số dashboard lịch sử với số phát sinh ca nạp. `97fcb00`. | Đã xử lý |
| DOC-04 | Minh chứng bị ignore trong Git, nên tải repo không có bộ đối soát đầy đủ; gom cả thư mục có thể đưa nhầm hiện vật ngoài phạm vi. | Đóng gói theo danh sách tệp được tham chiếu: Markdown, 36 hình và 17 tệp minh chứng. Kiểm kết cấu, CRC và checksum ZIP; không đưa ZIP hoặc `docs/evidence/` vào Git. Bản ZIP khớp bản Markdown đã commit. | Đã xử lý |

## 6. Nhóm sự cố đã có sửa đổi trong lịch sử dự án

Các mục dưới đây chỉ tóm tắt những nhóm liên quan đến kiến trúc hiện tại và dẫn mốc sửa trong Git; không phải tuyên bố đã chạy lại các phiên bản cũ. Các cấu hình streaming/CDC lịch sử không thuộc nghiệm thu OLTP theo lô ở V2.

| Nhóm | Triệu chứng và thay đổi đã ghi trong lịch sử Git | Commit đối chiếu |
|---|---|---|
| Khởi tạo và runtime | Dựng DB từ đầu, dependency/lock của image và runtime Python Airflow từng làm khởi tạo hoặc test không chạy; sửa bootstrap và các dependency của image. | `2a7718a`, `cab5053`, `5564e15` |
| Bộ sinh OLTP | Giờ đơn vượt mốc lịch sử, đọc sai cấu hình mùa vụ, batch không có người mua hoặc giỏ hoạt động, nạp tốn RAM, có rủi ro ghi đè dữ liệu đã tạo qua API. Sửa cận ngày, schema/batch rỗng và luồng COPY; từ chối khi nguồn đã có đơn API. | `d079d86`, `d09c64c`, `36a8a18`, `834badd`, `b629329`, `f6cae1b` |
| Bronze/Silver/Iceberg | Tải lại cột chưa nguyên tử hoặc không tiếp tục được, cờ reload chưa xóa, snapshot không có manifest. Sửa cơ chế reload, xử lý trạng thái và trường hợp manifest rỗng. | `b08b6e1`, `d349b66`, `3f3796b` |
| Gold và điều phối dbt | Sai thứ tự mart, xung đột incremental, mốc tiến trước khi ghi, cutoff đổi khi Clear, bộ kiểm sai phạm vi hoặc chạy sai bước. Sửa phụ thuộc, chỉ tiến mốc sau ghi, giữ cutoff và gom kiểm chéo về tác vụ cuối. | `cd06993`, `510ec5a`, `63686f2`, `8d07766`, `c639b82`, `9ca5f4e` |
| Logic nghiệp vụ và KPI | Tính tuổi backlog chưa dùng SLA theo thành phố, lợi nhuận gộp chưa phản ánh hoàn tiền/giá vốn hàng trả, cờ tồn sai sau xóa hoặc purge. Sửa công thức và phép kiểm theo trạng thái dữ liệu. | `e16b3f6`, `5a313d7`, `f030a8e`, `a0b4804` |
| Lưu trữ và quyền | Init MinIO/Polaris từng lỗi readiness, có nguy cơ làm mất quyền Console khi chạy lại hoặc xử lý danh tính bằng dọn prefix. Sửa preflight, cập nhật tại chỗ và giữ RBAC. | `b2b5fb0`, `b483bc7`, `2406390`, `51f8177` |
| Console và Superset | Role grant render `[object Object]`, trạng thái tab/kịch bản không giữ qua rerun, cookie xung đột, dashboard vận hành phụ thuộc mart state cũ và bộ lọc/hiển thị mobile cần chỉnh. Sửa hiển thị, scope trạng thái, tách cookie và đọc snapshot metadata thay thế. | `eedf083`, `722119d`, `819ae7c`, `df8f6a5`, `92f7498`, `716e886` |

Tra thêm các lần sửa trước mốc tổng hợp bằng `git log --no-merges --oneline --grep='^fix' 97fcb00`. [Vận hành](OPERATIONS.md) có thêm bảng triệu chứng/hướng xử lý cho schema drift, purge, kết nối, đồng bộ Superset và bộ lọc; đó là hướng dẫn ứng phó, không tự coi mọi dòng trong runbook là sự cố đã tái hiện.

## 7. Công cụ hỗ trợ — không phải lỗi đồ án

| Mã | Khó khăn | Cách đã xử lý hoặc kết luận | Trạng thái |
|---|---|---|---|
| TOOL-01 | Dùng nhầm đường dẫn interpreter Hermes; `agy` dạng stream từ chối envelope không đúng. | Dùng interpreter thực tế và chế độ xuất đúng định dạng; bản nháp của worker được kiểm trước khi ghép vào V2. | Đã xử lý |
| TOOL-02 | Orca báo `runtime_unavailable`, không có bằng chứng về account Codex thứ hai; không thể suy quota theo thư mục hoặc tên model. | Ưu tiên đọc bằng giao diện tài khoản/quota hỗ trợ, không tạo tài khoản mới hoặc trích thông tin xác thực. Không kết luận đã có account thứ hai. | Giới hạn |
| TOOL-03 | Cache quota có thể lẫn profile/home; OpenCode không có chỉ số quota còn lại qua giao diện đã thử. | Tách cache theo home/profile và `CODEX_HOME`, giữ giá trị thiếu là `null` hoặc `unsupported`; không suy remaining quota từ số liệu sử dụng nội bộ. | Đã xử lý |

## Nguồn đối chiếu

- [Báo cáo V2](FINAL_REPORT_V2.md): §4.6 về quyền BI; §4.7 về dữ liệu; §4.8.1–4.8.3 về kiểm thử, benchmark và giới hạn.
- Minh chứng ở `docs/evidence/` trên máy hoặc trong ZIP báo cáo: các tên JSON/CSV/PNG trong bảng. Thư mục này được ignore; clone Git riêng không có các tệp đó.
- Git: `05e559a` sửa truy vấn tồn kho, `97fcb00` chốt báo cáo, và các commit nêu ở mục lịch sử. Nhật ký phiên làm việc bổ sung bối cảnh cho lỗi harness và công cụ, không thay thế artifact nghiệm thu.
