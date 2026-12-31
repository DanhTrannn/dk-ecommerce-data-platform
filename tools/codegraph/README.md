# Code Atlas

Mở `tools/codegraph/artifacts/codegraph.html` bằng trình duyệt. Chọn một hàm rồi bấm vào một bước trong **Các bước xử lý chính** để tô sáng cả đoạn mã liên quan. Bấm số dòng trong **Tham chiếu theo dòng** cũng mở cả bước chứa dòng đó. Lời giải thích nằm ngay trên đoạn mã.

Sau khi sửa mã nguồn, chạy từ thư mục gốc của repo rồi tải lại trang.

```bash
python3 -B tools/codegraph/build.py
python3 -B tools/codegraph/check.py
```

| Thành phần | Chức năng |
|---|---|
| `build.py` | Quét repo, nối các lời gọi và dựng HTML ngoại tuyến. |
| `explain.py` | Ghép thông tin từ mã Python với phần giải thích nghiệp vụ. |
| `check.py` | Kiểm tra tệp nguồn, nội dung giải thích và các đường đi mẫu. |
| `content/` | Sửa mục đích hàm trong `purposes.json`, nghĩa tham số trong `parameters.json` và các bước nghiệp vụ trong `guides.json`. |
| `template.html` | Mẫu giao diện để trình dựng chèn dữ liệu. |
| `artifacts/codegraph.html` | Trang ngoại tuyến được lưu cùng mã nguồn trên Git. |

## Viết lời giải thích trong `content/guides.json`

- Dùng `summary` nếu cả hàm thực hiện một việc. Với hàm có nhiều bước, dùng `steps`. Mỗi khóa là một đoạn mã ngắn để tìm dòng bắt đầu, mỗi giá trị giải thích việc cần làm và lý do hoặc kết quả. Có thể bổ sung `output` để mô tả đầu ra.
- Gom các dòng cùng thực hiện một việc vào một bước. Ví dụ trong `extract_table`, kiểm tra có cần đọc bù, đọc phần cũ và ghép với kỳ chính cùng thuộc một bước. Atlas tô từ mốc này đến trước mốc kế tiếp hoặc hết hàm.
- Atlas tự suy ra các bước khi chưa có hướng dẫn riêng. Khi thay đổi nghiệp vụ, kiểm tra lại lời giải thích và các mốc trong những hàm liên quan.

Để mang Atlas sang repo mới, sao chép `tools/codegraph/` vào cùng vị trí và dựng lại. Nếu chỉ cần xem ngoại tuyến, sao chép riêng `codegraph.html`. Tệp HTML chứa mã nguồn, chỉ chia sẻ trong phạm vi dự án.
