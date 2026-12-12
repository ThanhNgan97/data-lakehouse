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
