# CTDMH — fixture, không phải schema thực tế
```json
{"data":[{"F_MAMH":"CT101","F_TENMHVN":"Lập trình căn bản","record_id":1001,"updated_at":"2026-12-01T08:30:00+07:00"},{"F_MAMH":"CT102","F_TENMHVN":"Cấu trúc dữ liệu","record_id":1002,"updated_at":"2026-12-02T09:00:00+07:00"}]}
```
Mapping minh họa: F_MAMH → ma_mon_hoc (string); F_TENMHVN → ten_mon_hoc (string); record_id → record_id (integer); updated_at → updated_at (datetime logic; JSON Schema string/date-time nếu hợp contract). Không suy khóa hoặc incremental từ mẫu. Version v1.0.0/v1.1.0, bronze/ctdmh/, silver.ctdmh chỉ fixture; không dùng làm cấu hình production.
Test bổ sung: mảng rỗng; nhiều mảng; null-only; mixed type; thiếu F_TENMHVN; thêm F_TENMHE; record_id đổi string (MH-1005, 001); khóa trùng/null; sai xác thực; phân trang lặp; timeout; revision đổi sau test; publish lỗi; thiếu mẫu Gold; xung đột chỉnh sửa; quyền trái phép; redaction credential; test không ghi production; apply lỗi giữ binding cũ; Sync accepted khác completed.
