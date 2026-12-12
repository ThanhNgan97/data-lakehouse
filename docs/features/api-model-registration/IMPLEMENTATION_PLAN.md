# Đăng ký mô hình API từ giao diện quản trị

## Phase 0 · Phạm vi và baseline

Admin đăng ký nguồn mới qua Kết nối → Mẫu JSON → Schema & Mapping → Xử lý → Chạy thử → Phát hành. Với nguồn đã có model, admin so sánh mẫu mới với schema đang dùng rồi tạo nháp từ phiên bản cũ. Phát hành, áp dụng phiên bản và Sync là ba thao tác riêng. Một nguồn chưa gắn model vẫn có thể Sync vào Bronze.

Audit dựa trên `ui(update-admin-ui)` tại `d1cab61` cho shell và `feat/api-models` tại `0a6f7d1` cho luồng API. `git rev-list --left-right --count HEAD...feat/api-models` trả `2 23`. Khi bắt đầu Phase 1, tạo nhánh triển khai từ `feat/api-models` và tích hợp `d72cd1c`, rồi `d1cab61`. Kiểm tra route, cấu hình Compose và registry trên nhánh tích hợp trước khi thêm chức năng.

## Bằng chứng từ source và hướng xử lý

Các đường dẫn backend và pipeline trong bảng tham chiếu cây `feat/api-models`. Có thể đọc trực tiếp bằng `git show feat/api-models:<đường-dẫn>`.

| Yêu cầu | Hành vi đã xác minh qua source | Tái sử dụng hoặc bổ sung |
|---|---|---|
| Shell, danh mục, điều hướng | `frontend/src/App.jsx` bảo vệ `/admin`. `AdminDashboard.jsx` điều hướng bằng `?view=`, hỗ trợ sidebar 232/64px và drawer mobile. `admin.css` có token Pastel Blue. | Dùng lại shell CUSC, bảng, dialog, focus và token. Thêm Nguồn API và Mô hình API cạnh nhau trong nhóm Tích hợp dữ liệu. Giữ route `/user/api`. |
| Nguồn và credential | `frontend/src/pages/ApiConnection.jsx` có chọn nguồn, cấu hình credential, preview, lưu và polling. `backend/api/routes/api_sources.py::save_api_source` cập nhật nguồn theo user và URL, lưu cặp dataset/version và xác nhận mapping. `sync_api_source_profile` kiểm tra ownership. `get_api_dataset_pipeline_status` chưa kiểm tra ownership của run tại route. | Dùng lại form và API nguồn, giữ ID của nguồn khi cập nhật. Dùng `get_current_active_admin` từ `backend/api/dependencies.py` cho API quản trị. Xác thực quyền sở hữu khi đọc run. |
| Mẫu JSON, đường dẫn và phân trang | `inspect_api_source` đọc GET và dùng `extract_records`. Tối đa 20 dòng trả về sau khi đọc JSON. `lakehouse/spark/api_source_ingestion.py::fetch_source` xử lý chế độ phân trang qua source options. | Tái sử dụng parser và quy ước phân trang. Bổ sung giới hạn upstream, redaction, kiểm tra nhiều trang, lựa chọn record path khi có nhiều mảng và suy luận kiểu có xác nhận. |
| Registry và usage | `lakehouse/api_models/__init__.py::load_models` nạp YAML, kiểm tra định danh và sự tồn tại của JSON Schema. `get_model` cần version rõ ràng khi có nhiều version. `GET /api/api-sources/models` trả danh sách cặp định danh. | Đọc cùng registry, nối usage từ `backend/db/models.py::ApiSource`, thêm chi tiết đọc YAML/JSON Schema và dữ liệu test khi có. Tạo draft store và lịch sử phát hành riêng. |
| Mapping và tầng xử lý | `ingest_unregistered` ghi Parquet Bronze theo source ID. `api_dataset_registry.py::ApiDatasetConfig` yêu cầu mapping đủ trường runtime, record ID, timestamp và business key. Gold yêu cầu Silver processor, dbt selector và bảng đích. | Dùng Bronze không model cho nguồn thiếu khóa. Silver v1 dùng contract đã xác minh. Gold chỉ chọn template đã triển khai. Dùng `education.ctdmh.yaml`, `fct_ctdmh.sql` và GX contract CTDMH để kiểm tra khả năng tái sử dụng. Fixture CTDMH dùng ID integer, model hiện tại dùng string. |
| Sync và phân phối artifact | `_start_api_run` truyền model version và checkpoint vào DAG. `api_dataset_registry.py::get_dataset_config` đọc version. Compose mount registry vào `/opt/api-models`, Spark lấy ConfigMap `lakehouse-api-models` qua `k8s/k3s/spark/templates/spark-api-dataset-airflow.yaml`. | Giữ DAG và bổ sung pin checksum. Chỉ xác nhận release sau khi những runtime cần thiết đọc được bundle. Quyền và trạng thái deploy trên server cần xác minh riêng. |

## Phase 1 · Registry và điều hướng

- Dùng `/admin?view=api-sources` và `/admin?view=api-models`, với query param `dataset` và `version` cho deep link. Tách phần dùng chung của `ApiConnection.jsx` khỏi shell người dùng. Giữ các trang admin hiện hữu và dùng `admin.css` cho table, panel, filter và drawer.
- Thêm `GET /api/admin/api-models` và `GET /api/admin/api-models/{dataset_id}/versions/{version}`. Trả cặp dataset/version, tầng có cấu hình, tài liệu kỹ thuật chỉ đọc và usage theo nguồn được phép xem. Thể hiện nhiều phiên bản đang dùng khi usage khác nhau. Giữ contract route models hiện có.
- Hiện tab Phiên bản, Nguồn sử dụng và Cấu hình kỹ thuật trên dữ liệu registry thật. Tab Lịch sử kiểm thử xuất hiện khi backend cung cấp lịch sử. Kiểm tra lỗi tải, empty state, guard, deep link, lọc và trạng thái nhiều nguồn dùng nhiều version.

## Phase 2 · Builder và draft

- Thêm draft trong PostgreSQL qua `backend/db/models.py` và cơ chế migration trong `backend/db/schema_migrations.py::apply_additive_migrations`. Lưu ID, dataset, version gốc và đề xuất, JSONB cấu hình, revision, người tạo và timestamps. Giữ cấu hình nguồn và credential trong cơ chế hiện hữu. Thêm POST/GET/PATCH dưới `/api/admin/api-models/drafts`. PATCH yêu cầu revision kỳ vọng và trả 409 nếu đã có cập nhật khác.
- Wizard sáu bước dùng layout Pastel Blue. Phase này hiện bốn bước đầu, hỗ trợ lưu nháp thiếu trường và tiếp tục từ URL. JSON viewer cho chọn path khi có nhiều mảng. Mapping tách field quan sát, đề xuất và xác nhận. Cho chỉnh tên, kiểu, nullable/required và xử lý thiếu trong phạm vi runtime hỗ trợ. Bỏ mapping vẫn giữ thông tin field quan sát. Giữ form khi lỗi và cảnh báo rời trang còn sửa đổi.
- Dùng validator chung để sinh preview YAML/JSON Schema, phát hiện đích trùng và chặn cấu hình vượt contract. Bronze thô giữ nguồn không gắn model. Danh sách template Gold và bảng đích do server quyết định dựa vào artifact processor, dbt và GX đã triển khai. Với trường thiếu hoặc kiểu mơ hồ, cho lưu draft và nêu điều kiện phải xử lý trước phát hành.
- Preview dùng quản lý credential hiện có. Kiểm tra ownership và ràng buộc credential với đích của nguồn. Dùng policy mạng theo môi trường cho hostname, DNS và redirect, giới hạn thời gian, bytes, pages và request rate. Che giá trị nhạy cảm ở phía server, cả mẫu và lỗi. Xác minh cùng policy cho login, preview và Sync trước rollout.

## Phase 3 · Chạy thử, phát hành và áp dụng

- Thêm `POST /api/admin/api-models/drafts/{id}/tests` và API đọc kết quả theo test ID. Lưu revision, checksum cấu hình, trạng thái, số dòng và các lỗi đã làm sạch. Bước sửa draft làm kết quả cũ hết hiệu lực. Dùng validator và transform hiện hữu. Kiểm tra cần Spark/dbt/GX chạy trong staging với DB, bucket, catalog, namespace, service account và credential riêng.
- Thêm yêu cầu release idempotent theo draft ID, revision và checksum. Job có quyền hạn chế kiểm tra version duy nhất, lưu commit Git và checksum, phân phối bản phát hành qua cơ chế mount/ConfigMap, kiểm tra readiness của backend, Airflow, dbt, GX và Spark theo tầng. Báo thành công sau khi kiểm tra xong. Khi triển khai một phần, giữ trạng thái chưa sẵn sàng và retry cùng release ID. Bundle version đã phát hành bất biến. Git là nguồn chuẩn của cấu hình đã phát hành.
- Thêm API apply trên source với version hiện tại kỳ vọng và version đích. Kiểm tra quyền, release readiness, tương thích checkpoint và run đang hoạt động. Serialize apply và Sync theo source. Lỗi apply giữ binding cũ. Sau apply, UI hiện phiên bản mới và dữ liệu chưa Sync.
- Sync tiếp tục dùng DAG hiện có. Pin version và checksum của bundle khi khởi tạo run. Polling dùng quyền trên source và phân biệt đã tiếp nhận, đang chạy, thành công và thất bại. Thay bearer trong `dag_run.conf` bằng tham chiếu được runtime phân giải trước rollout. Kiểm tra riêng log, XCom, Pod spec và phản hồi UI.

## Phase 4 · Schema evolution

- Từ chi tiết nguồn, lấy mẫu mới và so với artifact của version đang gắn. Đánh dấu thêm field, chưa quan sát thấy field và khác kiểu. UI cho lọc khác biệt, lấy mẫu lại, chọn thêm/bỏ mapping hoặc thử chuyển về kiểu cũ theo contract.
- Sao chép cấu hình version hiện hành thành draft và sử dụng lại builder, test, publish, apply. Khóa, timestamp, mapping và bảng đích có ảnh hưởng đến checkpoint phải qua kiểm tra tương thích. Chặn apply khi cần backfill/migration chưa duyệt. Giữ source binding nếu apply lỗi. Các quyết định xóa cột và drift monitoring nằm ngoài v1.

## Phase 5 · Nghiệm thu và bàn giao

| Kiểm tra | Kết quả cần có |
|---|---|
| Hai hành trình | Nguồn mới chạy từ mẫu đến Sync, nguồn đã có model đi qua diff và version mới. Bronze thô chạy được khi thiếu khóa và Gold chỉ dùng template hợp lệ. |
| Fixture | Mẫu rỗng, nhiều mảng, null-only, mixed type, ID dạng `001` và `MH-1005`, khóa trùng/null, thiếu hoặc thêm trường, timeout và phân trang lặp có phản hồi rõ. |
| Vòng đời | Sửa revision làm test hết hiệu lực, version bất biến, publish retry idempotent, lỗi phân phối giữ release chưa sẵn sàng, lỗi apply giữ binding, run cũ vẫn dùng artifact đã pin. |
| Bảo mật và cô lập | Kiểm tra quyền chéo user, SSRF, credential/PII trong response và log, không ghi production từ test run. |
| Regression và giao diện | `/user/api` và năm mục admin hiện tại hoạt động. Kiểm tra 1440, 1280, 1024, 768 và 390 px, overflow cục bộ, label, keyboard, focus, contrast và reduced motion. |

Mở rộng `tests/test_api_source_metadata.py`, `lakehouse/spark/tests/test_portable_api_models.py`, `test_api_dataset_registry.py` và test DAG hiện hữu. Chạy build bằng `npm --prefix frontend run build` trên nhánh tích hợp. E2E chạy trên staging với fixture đã đánh dấu. Ghi pass/fail/blocked vào báo cáo và bàn giao tài liệu vận hành tiếng Việt.

## Quyết định và phụ thuộc cần xác nhận

- Dùng quyền admin hiện có và ownership nguồn hiện tại. V1 chọn phát hành trực tiếp sau test đạt. Quy trình duyệt bằng một tài khoản khác cần quyết định nghiệp vụ riêng.
- Trước Phase 3 cần xác nhận staging cô lập, job phát hành, quyền Git/cluster, cách xác nhận runtime nhận bundle và phương thức phân giải credential. `k8s/spark/README.md` ghi hướng dẫn deploy model thủ công. Các quyền và dịch vụ thật chưa được kiểm chứng trong Phase 0.
- Mỗi phase cập nhật `IMPLEMENTATION_PROGRESS.md` và `TEST_REPORT.md`, rồi dừng để review.
