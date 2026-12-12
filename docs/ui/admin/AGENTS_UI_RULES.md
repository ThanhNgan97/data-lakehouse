# Quy tắc dành cho Codex khi redesign /admin

Đọc `ADMIN_UI_SPEC.md` cùng thư mục này trước khi lập kế hoạch hoặc sửa code. Đây là tài liệu hướng dẫn được yêu cầu đọc tường minh, không phải file AGENTS.md tự động của Codex. Tuân thủ AGENTS.md có sẵn trong repo và hướng dẫn theo thư mục.

- Dùng stack, routing, data fetching, component library và conventions hiện có. Không thay framework, thêm dependency lớn hoặc viết lại hệ thống chỉ để đổi UI. Giải thích trước khi đề xuất phụ thuộc mới.
- Chỉ sửa phạm vi admin và shared component cần thiết; tránh tác động giao diện public. Dùng design tokens tập trung, tái sử dụng component. Palette cuối cùng là Pastel Blue, không dùng lavender của mockup.
- Ảnh tham chiếu chỉ hướng dẫn layout. Không copy logo giả, tên bảng/cột giả, nút tải xuống hoặc dữ liệu minh họa vào production. Giữ nhận diện CUSC hiện tại; logo CTU là nguồn màu.
- Không tự phát minh endpoint, field, role, status, KPI, thời gian, link, health check, search toàn hệ thống hoặc DAG action. Đối chiếu source/API trước. Tính năng thiếu API ghi vào gap list, không render button giả.
- Không đổi nghiệp vụ, quyền, validation, auth, session hoặc schema database ngoài phạm vi đã duyệt. Không vô hiệu hóa guard, CSP hoặc kiểm tra bảo mật để làm giao diện chạy.
- Hiển thị dữ liệu thật; fixture chỉ trong test/demo có đánh dấu rõ; bảo vệ dữ liệu giáo dục, tài khoản và secret.
- Responsive, a11y, keyboard, focus, tooltip, reduced motion, text contrast; giữ các trạng thái loading/empty/error/success riêng biệt. Không dùng màu đơn độc để truyền đạt trạng thái.
- Thao tác nhạy cảm cần xác nhận; lỗi giữ form; không optimistic success cho thao tác chưa được server xác nhận. Backend mới là nơi thực thi authorization.
- Trước khi triển khai: kiểm kê code/API, mapping yêu cầu, gap list, kế hoạch theo phase. Sau khi được duyệt: triển khai nhỏ, chạy kiểm thử thật, báo file đổi và blocker. Không tự commit/push nếu chưa được yêu cầu.
