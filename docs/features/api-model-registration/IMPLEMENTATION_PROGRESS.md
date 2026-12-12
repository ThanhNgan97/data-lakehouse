# Tiến độ đăng ký mô hình API

## Phase 0 · Hoàn tất hồ sơ audit

- Đã đọc đặc tả, prompt Phase 0–5, quy tắc repository, fixture và ảnh tham chiếu. Đã đối chiếu hai cây Git cho shell admin và luồng API.
- Hồ sơ được lưu trong [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md). Kiểm tra đã thực hiện nằm trong [TEST_REPORT.md](TEST_REPORT.md).
- Thay đổi trong lượt này gồm ba tài liệu Phase 0. Chưa sửa source ứng dụng, tích hợp nhánh, deploy hay chạy pipeline.
- Phase 1 chờ lệnh triển khai riêng theo `IMPLEMENTATION_PROMPT.md`. Trước Phase 3 cần xác minh hạ tầng staging và cấp quyền cho job phát hành.

## Phase 1 · Registry và điều hướng

- Worktree `codex/api-model-registry` dùng `feat/api-models` làm baseline, tích hợp UI admin, chỉnh URL Superset và tài liệu Phase 0.
- Admin có hai mục Nguồn API và Mô hình API, liên kết qua source ID và dataset/version. Registry có danh sách, phiên bản, nguồn sử dụng theo tài khoản, YAML và JSON Schema. Màn hình nguồn dùng lại luồng hiện có.
- Thay đổi Phase 1 ở `backend/api/routes/api_sources.py`, `frontend/src/pages/AdminDashboard.jsx`, `AdminApiModels.jsx`, `ApiConnection.jsx`, `admin.css` và `tests/test_api_source_metadata.py`.
- Chờ review Phase 1 trước khi triển khai draft và builder. Chưa deploy server hay chạy Airflow.

## Phase 2 · Builder và bản nháp

- Admin mở Mô hình API → Đăng ký mô hình để chọn nguồn đã lưu, lấy mẫu GET, chọn đường dẫn JSON, xác nhận mapping và xem đích xử lý. Nguồn mới được lưu qua màn Nguồn API rồi tải lại trong wizard.
- Draft được lưu trong PostgreSQL qua bảng `api_model_drafts`, tạo bằng ORM `create_all` trên startup. Draft thuộc người tạo và cập nhật bằng điều kiện revision. Mẫu JSON và credential không được lưu trong draft.
- Bronze thô dùng luồng nguồn chưa gắn model. Silver snapshot theo hợp đồng hiện có, gồm cột vật lý lấy tên nguồn viết thường. Gold chỉ hiện template khớp fields, mapping và khóa đã triển khai, dùng lại JSON Schema của template. Cấu hình Phase 2 chỉ là bản xem trước.
- Để lấy mẫu trên server, khai báo `API_MODEL_PREVIEW_ORIGINS` trong `.env` Compose dạng JSON ánh xạ origin đã duyệt sang IP đích cố định. Ví dụ cho mock API đã có trên server: `API_MODEL_PREVIEW_ORIGINS='{"http://172.16.20.144:8091":"172.16.20.144"}'`. Backend dùng origin của URL nguồn đã lưu, giữ xác minh TLS với HTTPS và giới hạn 2 trang, 512 KiB/trang, 20 dòng dùng để quan sát. Giá trị mẫu được che phía server. Tên trường xuất hiện trong UI để người dùng ánh xạ.
- Backend mới gồm `api/model_sampling.py`, route `api/routes/api_model_drafts.py`, model DB, đăng ký router, Dockerfile và biến môi trường Compose. Frontend thêm `AdminApiModelBuilder.jsx` và liên kết trong admin. Test mới nằm ở `tests/test_api_model_drafts.py`.
- Dừng trước Phase 3 để review. Cần PostgreSQL staging và endpoint thật đã được cấp phép để xác minh deploy và preview qua mạng.

## Phase 3–5 · Mã triển khai và xác minh địa phương

- Phase 3 bổ sung kiểm tra mẫu theo revision, release bất biến theo checksum, Git worker độc lập, thao tác apply riêng và kiểm tra checksum khi tải model trong pipeline. Registry và trạng thái run dùng quyền tài khoản. Release cần receipt của hook triển khai môi trường.
- Phase 4 bổ sung so sánh schema từ nguồn đang gắn model và tạo draft từ phiên bản hiện tại. Nguồn giữ nguyên binding trong lúc so sánh hoặc tạo bản nháp.
- Phase 5 bổ sung test tích hợp với SQLite, Git remote cục bộ và test Chrome giả lập. Hướng dẫn người dùng và cấu hình worker nằm trong [OPERATIONS.md](OPERATIONS.md).
- Chưa đạt nghiệm thu staging cho deploy, migration PostgreSQL, Spark/GX/dbt thật và hai hành trình trên Airflow thật. Luồng wizard chưa cho apply nguồn dùng credential hoặc query URL, do chưa tích hợp cơ chế tham chiếu credential runtime.
