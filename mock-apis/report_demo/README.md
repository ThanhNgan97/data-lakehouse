# Demo báo cáo cơ cấu sinh viên

Web app mẫu chạy truy vấn tổng hợp trực tiếp trên PostgreSQL. Trang **Báo cáo**
trong portal Lakehouse đọc kết quả đã tính từ bảng Gold. Cả hai xuất cùng bảng
Excel, theo nhóm mã ngành và mã khóa.

## Chuẩn bị snapshot

1. Giữ dữ liệu `STDSV` và `CTDNG` trên PostgreSQL cố định. Xác nhận bảng Gold
   `lakehouse.gold.ctdng` là bản tương ứng với nguồn dùng để demo.
2. Triển khai model `education.stdsv@1.1.0` và dbt project mới vào các thư mục
   đang mount. Cập nhật ConfigMap `lakehouse-api-models` của Spark từ cùng thư mục.
   Giữ URL nguồn `STDSV`, chọn version mới rồi Sync với
   `UNI_MOCK_STDSV_SNAPSHOT_AT` mới hơn checkpoint. Chờ `api_gold.publish` thành công.
3. Kiểm tra snapshot Gold trong Trino:

   ```sql
   SELECT sum(so_ban_ghi), sum(so_dong_chua_khop)
   FROM lakehouse.gold.stdsv_co_cau_sinh_vien;
   ```

   Snapshot demo đã đối chiếu trước đó có 360.536 dòng, trong đó 15.107 chưa
   khớp danh mục. Ghi lại thời gian chuẩn bị Gold từ run Airflow.

## Mở hai màn hình

Trong `.env` trên server, đặt `UNI_MOCK_DATABASE_URL` trỏ tới `uni_mock_db`
bằng tài khoản PostgreSQL chỉ đọc hai bảng nguồn. Chạy từ root, với tên project
đang dùng trên server:

```bash
docker compose -p lakehouse -f docker-compose.yml -f docker-compose.dbt.yml \
  -f docker-compose.mock-api.yml up -d --build --no-deps backend frontend postgres-report-demo
```

- **Lakehouse** → **Báo cáo** hoặc `/user/reports`.
- **PostgreSQL** chỉ bind vào localhost của server. Tạo tunnel từ máy làm việc
  bằng `ssh -N -L 8092:127.0.0.1:8092 datalakehouse@172.16.20.144`, sau đó mở
  `http://127.0.0.1:8092`.

## Đo thời gian

Xuất thử toàn bộ, một ngành và khóa, rồi một cặp mã không có kết quả. Để đo năm
lượt xen kẽ và xác minh nội dung Excel tự động, chạy trên server:

```bash
python3 mock-apis/report_demo/benchmark.py
# Thay K1 bằng mã khóa có dữ liệu trong snapshot.
python3 mock-apis/report_demo/benchmark.py --ma-nganh 32 --ma-khoa K1
```

Script dùng tài khoản portal và in thời gian truy vấn, tạo Excel, tổng phía
server, tải đủ file, trung vị và tỷ lệ thực đo. Thời gian tải trong script đo
từ server, còn hai màn hình đo từ máy chạy trình duyệt. Báo cáo thời gian chuẩn
bị Gold riêng với thời gian xuất.
