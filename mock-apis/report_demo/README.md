# Demo xuất báo cáo Excel

Web app mẫu chạy truy vấn tổng hợp trực tiếp trên PostgreSQL. Trang **Báo cáo**
trong portal Lakehouse đọc kết quả đã tính từ Gold. Báo cáo mặc định là **Kết
quả học phần**. Dùng bộ chọn để mở báo cáo **Cơ cấu sinh viên**.

## Chuẩn bị báo cáo kết quả học phần

1. Giữ PostgreSQL `DIEMNOHP_TONGHOP` và `CTDMH` cố định. Xác nhận
   `lakehouse.gold.ctdmh` là bản sao danh mục dùng chung cho demo. Tài khoản
   PostgreSQL của app demo cần quyền SELECT hai bảng này.
2. Đồng bộ dbt project và API Model `education.diemnohp_tonghop@1.1.0` vào
   các thư mục mount. Cập nhật ConfigMap `lakehouse-api-models` từ cùng thư mục
   model. Model mới dùng processor Spark hiện có.
3. Thêm `UNI_MOCK_DIEMNOHP_SNAPSHOT_AT` vào `.env` với timestamp có múi giờ mới
   hơn checkpoint của nguồn điểm. Rebuild và tạo lại riêng `uni-mock-api` từ
   Compose overlay để áp dụng biến này. Các bảng khác giữ mốc cũ.
4. Giữ URL của profile `DIEMNOHP_TONGHOP`, chọn model `1.1.0` và Sync. Sau khi
   `api_gold.publish` thành công, đối chiếu các số đếm và tổng điểm trong Trino:

   ```sql
   SELECT sum(so_ban_ghi), sum(so_diem_hop_le),
          sum(so_diem_khong_hop_le), sum(tong_diem)
   FROM lakehouse.gold.diemnohp_ket_qua_hoc_phan;
   ```

Điểm lấy từ `F_DIEM4` và hợp lệ trong khoảng 0–4. Tổng và trung bình để trống nếu nhóm không có
điểm hợp lệ. Điểm trung bình trên Excel làm tròn hai chữ số. Khi đối chiếu nhiều
nhóm, tính trung bình chung từ tổng điểm chia tổng số điểm hợp lệ.

## Chuẩn bị báo cáo cơ cấu sinh viên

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
bằng tài khoản PostgreSQL chỉ đọc các bảng nguồn cần cho báo cáo. Chạy từ root,
với tên project đang dùng trên server:

```bash
docker compose -p lakehouse -f docker-compose.yml -f docker-compose.dbt.yml \
  -f docker-compose.mock-api.yml up -d --build --no-deps backend postgres-report-demo
```

- **Lakehouse** → **Báo cáo** hoặc `/user/reports`. Với frontend dev, chạy trong
  thư mục `frontend` bằng
  `API_PROXY_TARGET=http://127.0.0.1:8001/api npm start -- --host 0.0.0.0 --port 5173`.
  Với frontend Docker, build và khởi động service `frontend` để nhận UI mới.
- **PostgreSQL** chỉ bind vào localhost của server. Tạo tunnel từ máy làm việc
  bằng `ssh -N -L 8092:127.0.0.1:8092 datalakehouse@172.16.20.144`, sau đó mở
  `http://127.0.0.1:8092`.

## Đo thời gian

Xuất thử toàn bộ, một kỳ, rồi một mã học phần không có kết quả. Để đo năm lượt
xen kẽ và xác minh nội dung Excel tự động, chạy trên server:

```bash
python3 mock-apis/report_demo/benchmark.py
python3 mock-apis/report_demo/benchmark.py --save-dir ~/lakehouse-benchmark
# Thay năm học và học kỳ theo dữ liệu thực tế.
python3 mock-apis/report_demo/benchmark.py --nam-hoc 2025 --hoc-ky 1
python3 mock-apis/report_demo/benchmark.py --report student-composition --ma-nganh 32
```

Script dùng tài khoản portal và in thời gian truy vấn, tạo Excel, tổng phía
server, tải đủ file, trung vị và tỷ lệ thực đo. Thời gian tải trong script đo
từ server, còn hai màn hình đo từ máy chạy trình duyệt. Báo cáo thời gian chuẩn
bị Gold riêng với thời gian xuất.

Script in số dòng dữ liệu trong Excel và dừng nếu kết quả chỉ có tiêu đề. Dùng
`--save-dir` để giữ cặp file của lượt cuối trên máy chạy benchmark.
