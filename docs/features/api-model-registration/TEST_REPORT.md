# Báo cáo kiểm tra · Phase 0

| Lệnh hoặc kiểm tra | Kết quả thực tế |
|---|---|
| `Get-Content` và `rg --files` trên thư mục đặc tả | Đọc hướng dẫn Phase 0, các phase sau, yêu cầu, fixture và quy tắc UI. Đã xem hai ảnh tham chiếu. |
| `git rev-list --left-right --count HEAD...feat/api-models` | Trả `2 23`, xác nhận hai nhánh đã phân kỳ. |
| `git grep` và `git show feat/api-models:<path>` | Đối chiếu route nguồn, loader, Spark, cấu hình Compose/ConfigMap, migration hiện có và điểm tích hợp test. |
| `git diff --check` | Kiểm tra whitespace trên diff Git. Kiểm tra riêng ba tài liệu mới vì chúng đang untracked. |
| Unit, integration, E2E và kết nối server | Chưa chạy trong Phase 0. Readiness của runtime, quyền deploy và môi trường staging chưa được xác minh. |
