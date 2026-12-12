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

## Phase 2 · Kiểm thử builder

| Kiểm tra | Kết quả |
|---|---|
| `npm --prefix frontend run build` | Pass. Wizard tách thành chunk tải riêng. Vite báo dữ liệu Browserslist cũ. |
| `python -m pytest -p no:cacheprovider tests/test_api_model_drafts.py tests/test_api_source_metadata.py -q` | 21 pass. FastAPI và SQLite cô lập kiểm tra admin, sở hữu source/draft, lưu nháp, revision cũ trả 409, request bị từ chối không phản chiếu credential. |
| Preview và artifact | Fixture kiểm tra nhiều mảng, mảng rỗng, mixed/null-only, che giá trị, lặp phân trang, origin/IP được duyệt, từ chối redirect, giới hạn response, Bronze không khóa và Gold CTDMH dùng lại template thật. |
| Playwright Chrome với fixture HTTP | Pass. Vào wizard từ registry, chọn mảng, cấu hình mapping/drawer, kiểm tra Bronze, lưu/mở nháp, lỗi 409 và cuộn ở 390 px. |
| PostgreSQL, Docker và Airflow trên server | Chưa deploy hoặc kiểm tra trực tiếp. SQLite kiểm tra logic ORM và route, chưa thay cho xác minh migration trên PostgreSQL staging. |

## Phase 3–5 · Kiểm thử và nghiệm thu

| Kiểm tra | Kết quả |
|---|---|
| `npm --prefix frontend run build` | Pass. Có chunk riêng cho builder và so sánh schema. |
| `python -m pytest -p no:cacheprovider tests/test_api_model_drafts.py tests/test_api_source_metadata.py -q` | 25 pass. Kiểm tra revision, quyền, redaction, sample, lỗi rollout, retry cùng release, apply lỗi giữ binding, diff và tạo nháp. Có hai cảnh báo deprecation từ thư viện test. |
| Git worker với bare remote cục bộ | Pass. Một lần commit qua hai lần gọi, lần đầu hook chưa xác nhận. Retry dùng lại commit, khác checksum trả 409. Không dùng remote thật. |
| Chrome với fixture HTTP | Pass. Từ nguồn qua diff, draft, kiểm tra mẫu, phát hành, apply và chỉ gửi Sync sau thao tác riêng. Chạy trên viewport 390 px. |
| Staging và quyền triển khai | Blocked chưa có cấu hình hook/worker xác nhận runtime thực. Chưa chạy DB migration thật, Spark/GX/dbt hoặc Airflow. Áp dụng nguồn xác thực cần cơ chế credential runtime. |
