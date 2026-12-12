# Vận hành đăng ký và phát hành mô hình API

## Luồng dành cho admin

1. Mở **Nguồn API** để lưu endpoint. Vào **Mô hình API → Đăng ký mô hình**, chọn nguồn, lấy mẫu, xác nhận đường dẫn, mapping và tầng xử lý. Lưu bản nháp.
2. Mở **Chạy thử**. Backend chỉ đọc tối đa hai trang qua bộ lấy mẫu được giới hạn và che dữ liệu. Báo cáo chỉ phản ánh mẫu và revision đang kiểm tra. Kiểm tra Spark, dbt và GX thật vẫn phải chạy ở staging.
3. Mở **Phát hành**. Admin gửi cùng một release khi cần thử lại. Backend chỉ hiển thị đã phát hành nếu worker xác nhận Git commit và các runtime đọc được đúng checksum, đồng thời backend kiểm tra lại registry mình đang mount.
4. Bấm **Áp dụng phiên bản** và xác nhận nguồn. Bước này có thể bị chặn nếu còn run, nguồn đã đổi, hoặc thay đổi cần xử lý checkpoint. Sau khi áp dụng, vào **Nguồn API** để Sync và đọc trạng thái Airflow.
5. Khi API đổi schema, bắt đầu từ **Nguồn API → Kiểm tra schema mới**. Chọn mảng khi cần, xem trường mới, trường chưa quan sát thấy và khác kiểu. Tạo bản nháp từ version đang gắn, chỉnh và chạy lại các bước trên.

Bronze thô tiếp tục dùng Sync nguồn chưa gắn model. Silver mới cần hoàn thiện và kiểm chứng GX/đích trước khi phát hành. Gold dùng template phù hợp với model đã triển khai. Luồng apply của wizard hiện hỗ trợ nguồn không có credential và URL không chứa query. Luồng nguồn cũ vẫn dùng cơ chế credential hiện hành. Nguồn có xác thực cần cơ chế tham chiếu credential cho runtime trước khi mở luồng phát hành mới.

## Hạ tầng và hợp đồng triển khai

- Thêm origin được duyệt vào `API_MODEL_PREVIEW_ORIGINS` theo hướng dẫn Phase 2. PostgreSQL tạo bảng draft, check và release qua `create_all` khi backend khởi động. Kiểm thử quyền DB và migration trên staging trước khi nạp backend trên server.
- Portal gọi `API_MODEL_DEPLOY_URL` qua HTTPS với `API_MODEL_DEPLOY_TOKEN`. Tách worker khỏi backend bằng entrypoint `uvicorn api.model_deploy_worker:app` chạy với `PYTHONPATH=<repo>/backend:<repo>`, sau reverse proxy dùng TLS và giới hạn mạng. Endpoint worker là `POST /deploy`.
- Worker dùng `API_MODEL_DEPLOY_CHECKOUT` cho Git checkout riêng, sạch, có Git identity và quyền ghi duy nhất vào nhánh `API_MODEL_DEPLOY_BRANCH`. Giữ `API_MODEL_DEPLOY_TOKEN` trong secret của service. Worker tạo cặp YAML/JSON dưới `lakehouse/api_models/definitions`, không ghi đè version khác checksum. Commit và push chỉ diễn ra khi endpoint worker đã được triển khai và nhận yêu cầu hợp lệ.
- `API_MODEL_DEPLOY_HOOK` là mảng JSON argv của lệnh staging được vận hành cấp quyền. Worker truyền qua stdin JSON gồm `commit`, `dataset_id`, `model_version`, `checksum`, `artifact_paths` và danh sách `runtimes`. Hook cần phân phối artifact vào mount Compose và ConfigMap Spark, kiểm tra processor, GX, dbt khi áp dụng và trả qua stdout một JSON ánh xạ từng runtime yêu cầu sang checksum thực đã xác minh. Thiếu runtime hoặc sai checksum để release ở trạng thái chờ xác nhận. Không in credential trong hook. Cơ chế phân phối hiện tại nằm ở `k8s/spark/README.md`.
- Chạy staging với DB, bucket, Nessie catalog, Airflow và service account tách riêng. Hook riêng cho môi trường chưa cấu hình trong checkout này. Trước khi sử dụng thật, xác nhận DAG, image Spark và cả hai template K8s nhận `API_MODEL_CHECKSUM`, rồi chạy hai hành trình với fixture để kiểm chứng end-to-end. Giữ nguyên bundle đã phát hành để run cũ tiếp tục phân giải đúng nội dung.

## Xử lý lỗi

- **403 khi lấy mẫu**: kiểm tra origin và IP trong cấu hình server, và kiểm tra quyền sở hữu nguồn.
- **409 khi lưu hoặc apply**: tải lại revision hay phiên bản nguồn, xử lý job đang chạy hoặc điều kiện tương thích rồi thử lại. Bước apply không tự gọi Sync.
- **Git đã có commit nhưng phát hành chưa xác nhận**: sửa mount, ConfigMap hoặc hook, rồi gửi lại cùng release. Worker sử dụng lại artifact có đúng checksum.
- **API worker chưa được cấu hình**: wizard vẫn lưu và kiểm thử bản nháp. UI hiện rõ phát hành chưa khả dụng.
