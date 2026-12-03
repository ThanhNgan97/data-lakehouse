# Báo cáo benchmark đồng bộ API đến Bronze

**Kết luận.** Pipeline đã ghi và đọc lại thành công **10.000**, **100.000**, **500.000** và **625.000** bản ghi. Ở mốc **750.000** và **1.000.000**, API trả đủ dữ liệu nhưng `ingest_bronze` hết Java heap khi gọi `toPandas()`, trước khi ghi Parquet vào Ozone. **625.000 dòng là mốc cao nhất đã chạy thành công và 750.000 là mốc thất bại thấp nhất đã quan sát**. Giới hạn thực tế trong khoảng này chưa được xác định.

## Phạm vi và cách đo

- DAG `universal_lakehouse_pipeline`, model `education.student_course_results@0.1.0`, nguồn JSON phân trang từ snapshot CSV 46 cột.
- Sáu lần chạy thực hiện ngày 01 và 03/12/2026. Mỗi mốc có một run. Cả sáu lần preflight đều báo `UPDATED_AFTER=NONE`.
- Đo hai task `api_flow.api_preflight` và `api_flow.ingest_bronze`. Hai task đều đọc API. Model thử nghiệm chỉ chạy đến Bronze.
- Thời lượng task lấy từ `start_date` và `end_date` trong log Airflow, với độ phân giải một giây. Thời gian qua hai bước tính từ lúc preflight bắt đầu đến lúc ingest kết thúc, gồm cả khoảng chờ giữa hai task.

## Kết quả

| Mốc | Trang mỗi lượt đọc | Preflight | Ingest Bronze | Qua hai bước | Số dòng đọc lại từ Bronze | Kết quả |
|---:|---:|---:|---:|---:|---:|---|
| 10.000 | 20 | 7 giây | 27 giây | 35 giây | 10.000 | Thành công |
| 100.000 | 200 | 46 giây | 1 phút 54 giây | 2 phút 42 giây | 100.000 | Thành công |
| 500.000 | 1.000 | 3 phút 37 giây | 8 phút 31 giây | 12 phút 09 giây | 500.000 | Thành công |
| 625.000 | 1.250 | 4 phút 35 giây | 10 phút 33 giây | 15 phút 10 giây | 625.000 | Thành công |
| 750.000 | 1.500 | 5 phút 31 giây | 11 phút 20 giây | 16 phút 51 giây | — | Preflight thành công, ingest thất bại |
| 1.000.000 | 2.000 | 7 phút 07 giây | 15 phút 20 giây | 22 phút 29 giây | — | Preflight thành công, ingest thất bại |

| Mốc | Thông lượng theo thời gian ingest | Thông lượng qua hai bước |
|---:|---:|---:|
| 10.000 | ≈370 dòng/giây | ≈286 dòng/giây |
| 100.000 | ≈877 dòng/giây | ≈617 dòng/giây |
| 500.000 | ≈978 dòng/giây | ≈686 dòng/giây |
| 625.000 | ≈987 dòng/giây | ≈687 dòng/giây |
| 750.000 | — | — |
| 1.000.000 | — | — |

Thông lượng dùng số dòng đọc lại từ Bronze chia cho thời lượng tương ứng. Các số này bao gồm xử lý và kiểm tra đọc lại. Từ 100.000 lên 500.000 dòng, số dòng tăng 5 lần và thời lượng ingest tăng khoảng 4,5 lần. Mỗi mốc mới chạy một lần, nên tỷ lệ này chỉ mô tả các lần chạy quan sát được.

Ở mốc 500.000, log xác nhận `BRONZE_WRITTEN=True` và `BRONZE_READBACK_COUNT=500000`. Khoảng từ trang đầu tới dòng báo tổng trong ingest là **7 phút 20 giây**, tương đương khoảng **1.137 dòng/giây** theo timestamp log. Spark cảnh báo task có kích thước **16.614 KiB**, và lần chạy vẫn hoàn tất.

Ở mốc 625.000, log xác nhận `BRONZE_WRITTEN=True` và `BRONZE_READBACK_COUNT=625000`. Spark cảnh báo task có kích thước **20.762 KiB**. So với mốc 500.000, số dòng tăng **25%** và thời gian qua hai bước cũng tăng khoảng **25%**. Dòng `HTTP_FETCH_TOTAL` xuất hiện sau khi các stage Spark đã bắt đầu, nên timestamp đó không đủ tin cậy để tính thời gian tải API riêng trong ingest.

## Phân tích hai mốc thất bại

**750.000 dòng.** Preflight và ingest đều báo `HTTP_FETCH_TOTAL=750000|pages=1500`. Spark cảnh báo task có kích thước **24.916 KiB** và báo `java.lang.OutOfMemoryError: Java heap space` tại stage 3. Traceback đi qua `toPandas() → collectToPython`, trước khi writer ghi object lên Ozone. Một phần log HTTP được in muộn, với dòng tổng xuất hiện sau lỗi JVM, nên không dùng các timestamp này để tính tốc độ tải API riêng của ingest.

**1.000.000 dòng.**

1. `api_preflight` và `ingest_bronze` đều báo `HTTP_FETCH_TOTAL=1000000|pages=2000`. Quá trình đọc API hoàn thành ở cả hai bước.
2. Trong `ingest_bronze`, khoảng từ dòng log trang đầu tới dòng báo tổng là **14 phút 51 giây**, tương đương khoảng **1.123 dòng/giây** tính trên toàn bộ lượt đọc. Đây là ước tính từ timestamp log. Log 10k và 100k phát các dòng trang dồn trong một khoảng rất ngắn, nên không đủ tin cậy để tính cùng chỉ số cho hai mốc đó.
3. Spark báo task có kích thước **33.344 KiB**, cao hơn mức khuyến nghị **1.000 KiB**. Stage 3 bắt đầu với 8 task đang chạy. Lỗi `java.lang.OutOfMemoryError: Java heap space` xảy ra trong đường gọi `toPandas() → collectToPython`. Sau đó Python mất kết nối với JVM và Airflow đánh dấu task thất bại.
4. Writer hiện gom DataFrame về Python, tạo Parquet trong bộ nhớ rồi mới gọi `put_object`. Traceback dừng ở bước gom dữ liệu. Log không có `BRONZE_WRITTEN=True` hay `BRONZE_READBACK_COUNT` cho run 1 triệu.

[Mã Bronze writer](../lakehouse/spark/bronze_writer.py) · [DAG điều phối API](../lakehouse/dags/universal_lakehouse_pipeline.py)

## Giới hạn của phép đo và lần kiểm chứng tiếp theo

- CPU, RAM đỉnh, giới hạn bộ nhớ container và cấu hình heap JVM thực tế chưa được đo trong các log đã cung cấp. Báo cáo xác định được lỗi hết heap ở hai mốc thất bại. Lượng RAM cần để hoàn thành từng mốc vẫn chưa được đo.
- Phạm vi hiện tại là một lần đồng bộ API đến Bronze. Các phép đo tải đồng thời, kiểm tra Silver/Gold và truy vấn Trino nằm ngoài phạm vi 12 log này.
- Nếu cần khoanh vùng giới hạn hiện tại, thử mốc **687.500** với checkpoint riêng và giữ nguyên cấu hình. Để kiểm chứng cải tiến ở mốc **1.000.000**, thử ghi và đọc lại Parquet trực tiếp bằng Spark để loại bước `toPandas()`. Khi đổi bố cục ghi, cần kiểm tra các bước downstream đang kỳ vọng một file `data.parquet`. Đo lại thời gian từng task và RAM đỉnh trước khi so sánh.

## Log đối chiếu

| Mốc | Run ID | Log đầu vào |
|---:|---|---|
| 10.000 | `portal_api__3__3dcbae29a53a` | `10k preflithgt.log`, `10k ingest.log` |
| 100.000 | `portal_api__4__8fc38f03979d` | `100k preflight.log`, `100k ingest.log` |
| 500.000 | `portal_api__8__5b40f5091e84` | `500k preflight.log`, `500k ingest.log` |
| 625.000 | `portal_api__10__61d3c52a5bdd` | `625k preflight.log`, `625k ingest.log` |
| 750.000 | `portal_api__9__fd71c4e49441` | `750k preflight.log`, `750k ingest.log` |
| 1.000.000 | `portal_api__7__941ceebc01dc` | `1m preflight.log`, `1m ingest.log` |
