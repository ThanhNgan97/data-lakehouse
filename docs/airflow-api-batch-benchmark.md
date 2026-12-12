# Benchmark Airflow cho lô 40 nguồn API

**19 trong 40 run đã publish Gold.** Với 19 run này, thời gian trung vị từ lúc DAG bắt đầu đến khi Gold sẵn sàng là **7 phút 06 giây**. Lượt chậm nhất mất **39 phút 09 giây**. Các run publish thành công đã đọc tổng cộng **1.416.390 dòng nguồn** ở bước Bronze.

## Phạm vi và kết quả

Benchmark lấy lịch sử của DAG `universal_lakehouse_pipeline` cho đúng lô `source_id` **19–58**, từ `portal_api__19__0c761911d198` đến `portal_api__58__692e5e6b3a12`. Cả 40 run dùng API Model phiên bản `1.0.0`.

Run đầu được gửi lúc **20:59:41 ngày 08/12/2026**. Gold cuối cùng được publish lúc **02:07:40 ngày 09/12/2026** và run cuối cùng kết thúc lúc **02:08:01**. Tổng thời gian từ lúc gửi run đầu đến khi mọi run có trạng thái kết thúc là **5 giờ 08 phút 20 giây**. Mốc giờ theo UTC+7. DAG giới hạn một run hoạt động tại một thời điểm.

| Kết quả | Số run | Tỷ lệ trên 40 run |
|---|---:|---:|
| Publish Gold thành công | 19 | 47,5% |
| Đã bắt đầu, sau đó thất bại | 6 | 15,0% |
| Có trạng thái `failed` và thiếu mốc bắt đầu | 15 | 37,5% |
| **Tổng** | **40** | **100,0%** |

Trong **25 run có mốc bắt đầu**, 19 run publish thành công, tương đương **76,0%**. Sáu run đã bắt đầu có `ingest_bronze=upstream_failed`: `cdr_dtb_plo_tonghop`, `danhsachxemhocphi_tonghop`, `dgrl_ket_qua_danh_gia_tonghop`, `dgrl_kq_cap_th_tonghop`, `diemnh` và `diemth`. CSV chưa đủ để xác định nguyên nhân của từng run hoặc lý do 15 run còn lại mang trạng thái `failed`.

## Thời gian xử lý

| Chỉ số | Số run | Trung vị | P95 | Nhanh nhất |
|---|---:|---:|---:|---:|
| Từ lúc gửi đến khi bắt đầu | 25 | 2 giờ 27 phút 51 giây | 4 giờ 53 phút 17 giây | 0,31 giây |
| Từ lúc bắt đầu đến Gold publish | 19 | 7 phút 06 giây | 39 phút 09 giây | 6 phút 57 giây |
| Toàn bộ DAG thành công | 19 | 7 phút 29 giây | 39 phút 31 giây | 7 phút 19 giây |

Thời gian chờ áp dụng cho toàn bộ 25 run có mốc bắt đầu. Các số đo xử lý và bảng dưới chỉ tính 19 run đã publish Gold. P95 dùng phương pháp *nearest rank* và bằng giá trị lớn nhất khi mẫu có 19 run. Thời gian toàn lô bao gồm thời gian chờ, xử lý và cả những run kết thúc ở trạng thái lỗi.

| Bước | Trung vị (giây) | P95 (giây) |
|---|---:|---:|
| API preflight | 22,10 | 902,38 |
| Đọc API và ghi Bronze | 32,67 | 1.059,45 |
| GX Bronze | 20,57 | 21,74 |
| Tạo Silver candidate | 50,27 | 54,79 |
| GX Silver | 19,93 | 21,50 |
| Publish Silver | 1,07 | 1,31 |
| Build Gold bằng dbt | 33,65 | 40,04 |
| Xác thực Gold candidate | 27,24 | 27,94 |
| GX Gold | 21,85 | 23,22 |
| GX đối soát Silver–Gold | 22,22 | 24,54 |
| Publish Gold | 21,77 | 22,27 |

Tổng thời gian task Bronze của 19 run là **2.656,70 giây**, tương ứng **533,14 dòng/giây** khi lấy tổng số dòng chia tổng thời gian task. Kích thước từng bảng dao động từ **8 đến 573.231 dòng**, nên thông lượng này mô tả cả lô. Thời gian từ đầu DAG đến Gold publish còn bao gồm các task điều phối và khoảng chờ giữa các bước.

## Năm run chậm nhất đến Gold

| Dataset | Dòng nguồn | Preflight (giây) | Bronze (giây) | dbt build (giây) | Đến Gold (giây) |
|---|---:|---:|---:|---:|---:|
| `dgrl_kq_tong_hop_tonghop` | 573.231 | 902,38 | 1.059,45 | 40,04 | 2.349,16 |
| `cthdthn` | 486.630 | 476,56 | 590,70 | 37,94 | 1.459,24 |
| `diemnohp_tonghop` | 81.373 | 187,35 | 243,40 | 33,31 | 802,11 |
| `dkhungtctn` | 202.210 | 183,41 | 237,17 | 35,53 | 796,74 |
| `dloptn` | 60.533 | 45,17 | 66,11 | 33,46 | 482,25 |

Ở hai run lâu nhất, **preflight và Bronze chiếm khoảng 84% và 73% thời gian đến Gold**. dbt chỉ chiếm khoảng **40 giây** mỗi run. Vì vậy, phần có ảnh hưởng lớn nhất đến các run dài trong lô này là đọc dữ liệu qua API và ghi Bronze. CSV chưa có lần chạy đối chứng cùng snapshot với preflight chỉ đọc mẫu, nên chưa định lượng được mức cải thiện của thay đổi đó.

Benchmark này đo **thời gian chuẩn bị dữ liệu đến Gold**. Kết quả benchmark xuất Excel được đo riêng sau khi Gold đã sẵn sàng.
