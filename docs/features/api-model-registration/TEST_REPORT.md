# Báo cáo kiểm tra · Phase 0

| Lệnh hoặc kiểm tra | Kết quả thực tế |
|---|---|
| `Get-Content` và `rg --files` trên thư mục đặc tả | Đọc hướng dẫn Phase 0, các phase sau, yêu cầu, fixture và quy tắc UI. Đã xem hai ảnh tham chiếu. |
| `git rev-list --left-right --count HEAD...feat/api-models` | Trả `2 23`, xác nhận hai nhánh đã phân kỳ. |
| `git grep` và `git show feat/api-models:<path>` | Đối chiếu route nguồn, loader, Spark, cấu hình Compose/ConfigMap, migration hiện có và điểm tích hợp test. |
| `git diff --check` | Kiểm tra whitespace trên diff Git. Kiểm tra riêng ba tài liệu mới vì chúng đang untracked. |
| Unit, integration, E2E và kết nối server | Chưa chạy trong Phase 0. Readiness của runtime, quyền deploy và môi trường staging chưa được xác minh. |

## Phase 1 · Registry và điều hướng

| Kiểm tra | Kết quả |
|---|---|
| `npm --prefix frontend run build` | Pass. Vite cảnh báo dữ liệu Browserslist cũ. |
| `python -m pytest -p no:cacheprovider tests/test_api_source_metadata.py -q` | 11 pass. Dùng dependency cài riêng ở Temp và giá trị Airflow fixture. Test registry dùng YAML/JSON Schema thật, FastAPI TestClient và SQLite cô lập để kiểm tra 403, 404, đa phiên bản và ownership. Có hai cảnh báo deprecation từ thư viện test. |
| Fixture hồi quy cũ | Ban đầu lỗi vì thiếu cấu hình fixture và dataset mẫu không có trong registry. Cập nhật test lưu lại URL sang `education.stdsv@1.0.0` và trỏ vào thư mục registry của checkout. |
| Playwright Chrome với API fixture | Pass. Kiểm tra guard khách/cán bộ, đa phiên bản, bộ lọc, link hai chiều, YAML/JSON, lỗi/empty/làm mới, 7 mục ở 1440/1280/1024/768/390 px, `/user/api` và drawer mobile. |
| `git diff --check`, `git diff --cached --check` | Pass. Git vẫn có cảnh báo chuyển LF/CRLF. |
| Server và pipeline | Chưa deploy, chưa kiểm tra PostgreSQL/Airflow production. Kiểm tra browser dùng fixture HTTP. |
