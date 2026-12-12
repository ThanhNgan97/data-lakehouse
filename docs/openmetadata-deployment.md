# OpenMetadata cho Lakehouse

Stack `lakehouse-openmetadata` chạy riêng trên máy `172.16.20.144`. Phạm vi
ban đầu là catalog Trino, metadata Superset và lineage cấp bảng cho
`education.student_course_results@0.2.0`.

## Khởi động

Trên server, kiểm tra dung lượng ổ đĩa, CPU, RAM khả dụng và cổng
`8585` trước khi chạy. OpenMetadata công bố yêu cầu tối thiểu **6 GiB RAM và
4 vCPU cho Docker**. Tính thêm phần tài nguyên mà Lakehouse và k3s đang dùng.
Cần Docker Compose **2.24.4 trở lên** để áp dụng giới hạn cổng trong file override.

```bash
cd /opt/lakehouse
nproc
free -h
df -h /opt
ss -ltn 'sport = :8585'
bash scripts/openmetadata-compose.sh up
bash scripts/openmetadata-compose.sh ps
```

Script lấy Compose PostgreSQL từ bản phát hành `2.1.1-release`. File upstream
và dữ liệu bind mount lưu mặc định ở
`$HOME/.local/share/lakehouse-openmetadata`. Giữ thư mục đó khi nâng cấp.
Chỉ UI `127.0.0.1:8585` được publish. PostgreSQL, Elasticsearch và ingestion
runner giao tiếp trong mạng Compose riêng.

Từ máy làm việc, mở tunnel rồi truy cập `http://127.0.0.1:8585`:

```bash
ssh -N -L 8585:127.0.0.1:8585 datalakehouse@172.16.20.144
```

Chờ OpenMetadata server healthy và migration hoàn tất. Đăng nhập bằng tài
khoản bootstrap theo tài liệu chính thức và đổi mật khẩu ngay sau lần đầu.
[OpenMetadata Docker quickstart](https://docs.open-metadata.org/v2.1.x/quick-start/local-docker-deployment)

## Import catalog và dashboard

Trong OpenMetadata, thêm lần lượt hai service sau và dùng **Test Connection**.

| Service | Thiết lập |
|---|---|
| `lakehouse-trino` | Database → Trino. Host và port `172.16.20.144:8081`, catalog `lakehouse`, username kết nối `openmetadata`. Dùng xác thực theo cấu hình Trino đang chạy. |
| `lakehouse-superset` | Dashboard → Superset. Chọn API, URL `http://172.16.20.144:8088`, provider `db`, tài khoản có quyền đọc chart và dashboard cùng dữ liệu BI cần thiết. |

- Với Trino, bỏ trống trường Database Schema và đặt Schema Include Filter
  `^(silver|gold)$` theo tên schema. Nếu bật tùy chọn match theo FQN, dùng
  `^lakehouse-trino\.lakehouse\.(silver|gold)$` tương ứng.
- Chạy Metadata Agent Trino trước. Khi thấy hai bảng `student_course_results`
  ở Silver và Gold, chạy Metadata Agent Superset. Liên kết `lakehouse-trino`
  trong cấu hình Superset để connector nhận diện bảng nguồn của dashboard.
- Sau khi cả hai import thành công, đặt lịch hằng ngày trong OpenMetadata.
  Dùng `0 18 * * *` cho Trino và `30 18 * * *` cho Superset nếu lịch dùng UTC
  (01:00 và 01:30 giờ Việt Nam). Chỉ bật Metadata Agent. Tắt profiler, sample
  data và các agent thu thập kết quả GX.
- Nếu chưa thấy hai bảng hoặc dashboard `auto-student-course-results`, chạy
  full flow 10.000 dòng với model `0.2.0` rồi chạy lại hai Metadata Agent.

[Trino connector](https://docs.open-metadata.org/v2.1.x/connectors/database/trino) · [Superset connector](https://docs.open-metadata.org/v2.1.x/connectors/dashboard/superset)

## Đăng ký lineage và kiểm tra

Mở dashboard đã import trong OpenMetadata và lấy **Fully Qualified Name**.
Tên đó bắt đầu bằng `lakehouse-superset.`, phần cuối có thể là ID dashboard
của Superset. Dùng FQN thật để chọn đúng dashboard `auto-student-course-results`.
Tạo bot token có quyền đọc asset, tạo hoặc cập nhật API và storage asset,
và sửa lineage. Trong phiên SSH trên server, chạy:

```bash
cd /opt/lakehouse
read -rsp 'OpenMetadata bot token: ' OPENMETADATA_JWT_TOKEN
echo
export OPENMETADATA_JWT_TOKEN
read -rp 'Dashboard FQN: ' DASHBOARD_FQN
python3 scripts/register_openmetadata_lineage.py --dashboard-fqn "$DASHBOARD_FQN"
unset OPENMETADATA_JWT_TOKEN
```

Nếu Lakehouse dùng bucket khác `university-lakehouse`, truyền
`S3_BUCKET_NAME` vào môi trường của script. Script chỉ đăng ký địa chỉ nguồn
và các quan hệ metadata. Nó không đọc CSV, Parquet hay kết quả GX.

Trong **Lineage** của bảng Gold, xác nhận chuỗi
**API → Ozone Bronze → Silver → Gold → Superset**. Chạy lại script để xác nhận
cùng asset và cạnh được dùng lại. Nếu báo 404, chạy lại agent của asset còn thiếu
rồi thử lại. File cấu hình và credentials của OpenMetadata được quản lý riêng
khỏi repo Lakehouse. [Lineage API](https://docs.open-metadata.org/v2.1.x/api-reference/lineage/add)

Để tạm dừng riêng OpenMetadata và giữ dữ liệu:

```bash
bash scripts/openmetadata-compose.sh stop
```
