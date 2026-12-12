# Prompt giao việc cho Codex

## Bước 1 — Audit và lập kế hoạch (gửi trước, chưa sửa code)

Bạn là senior frontend engineer kiêm UI/UX engineer. Tôi muốn redesign `/admin` của CUSC Analysis Platform theo concept Pastel Blue — Academic Lakehouse.

Đọc toàn bộ `docs/ui/admin/ADMIN_UI_SPEC.md`, `docs/ui/admin/AGENTS_UI_RULES.md`, các AGENTS.md áp dụng và tham chiếu hình ảnh trong `docs/ui/admin/assets/`. Logo CTU cung cấp bảng màu, giữ nhận diện CUSC hiện tại. Ảnh Pipeline là tham chiếu bố cục cũ màu tím; áp dụng bảng màu xanh trong đặc tả, không dùng dữ liệu minh họa từ ảnh làm thật.

Hãy kiểm tra repository và xác định stack frontend, layout, route, shared components, auth, API và trường dữ liệu thực tế cho năm module. Lập bảng mapping yêu cầu -> file/component -> endpoint/field -> mức hỗ trợ. Ghi rõ tính năng UI-only, cần backend, chưa xác minh; dẫn vị trí file và dòng khi có thể. Không tự tạo API, KPI, trạng thái hay dữ liệu giả.

Đề xuất kế hoạch triển khai theo thứ tự: (1) design tokens và app shell; (2) Pipeline; (3) Quản lý người dùng; (4) Báo cáo Superset, Branch/Merge, Upload; (5) responsive, accessibility, kiểm thử hồi quy. Nêu file dự kiến thay đổi, rủi ro, cách test, tiêu chí nghiệm thu. Chỉ phân tích và lập kế hoạch ở bước này, không chỉnh sửa source code. Dừng sau khi trình bày để tôi duyệt.

## Bước 2 — Triển khai sau khi tôi duyệt kế hoạch

Triển khai kế hoạch redesign /admin đã được duyệt theo `docs/ui/admin/ADMIN_UI_SPEC.md` và `docs/ui/admin/AGENTS_UI_RULES.md`. Giữ nguyên nghiệp vụ, API, quyền và framework. Thực hiện từng phase, tái sử dụng component, ưu tiên diện tích bảng và Superset. Chỉ làm tính năng có nguồn dữ liệu được xác minh; ghi riêng gap, không thêm backend ngoài phạm vi. Hoàn thành các chức năng thực sự, không để nút giả hoặc dữ liệu hardcode.

Chạy lint, typecheck, build và test phù hợp repo. Nếu có browser/test tooling, kiểm tra screenshot desktop/mobile, sidebar collapse, trạng thái tải/rỗng/lỗi và các thao tác user trong môi trường test an toàn. Đối chiếu với acceptance criteria. Báo cáo file đã sửa, lệnh đã chạy và kết quả, giới hạn, quyết định phát sinh, tính năng hoãn do API. Không commit/push nếu chưa được yêu cầu.
