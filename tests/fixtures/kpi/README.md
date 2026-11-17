# Fixture KPI CUSC Q1/2026

Dataset `kpi.cusc`, dùng cho kiểm chứng Silver → Gold trong sandbox K1.
Đây là bản chép dữ liệu từ tài liệu người dùng cung cấp, không phải lịch sử giả lập.
Không chứa chữ ký, không sao chép PDF hoặc thông tin người ký vào repository.

## Nguồn và truy vết

- Tài liệu: `BM08.09.L-Tong hop danh gia MT CL&ATTT CUSC_quy 1 nam 2026 sign.pdf`.
- Biểu mẫu BM08.09.L, 4 trang, quý 1/2026, ngày lập 06/05/2026.
- SHA256: `14103ef8c9a2e2506b217f9c96412197e6e3f35bf6ac9ba93caf7605ff5c2651`.
- Đã đối chiếu văn bản trích xuất và ảnh của cả 4 trang.
- Chỉ chuẩn hóa xuống dòng/khoảng trắng trong nội dung dài; giữ ý nghĩa, số, trạng thái.
- Mỗi dòng giữ `source_page`, `ma_chi_tieu_goc`, `ket_qua_goc`, `muc_dang_ky_goc`.
- `minh_chung_path` là định danh `source-sha256:...#page=N`, **không phải URL truy cập**.
  Không dùng đường dẫn cá nhân trên máy người dùng làm đường dẫn runtime trong Docker.

## Quy tắc chuẩn hóa

| Trường | Quy tắc |
|---|---|
| `quy_danh_gia` | `Q1/2026` cho mọi dòng |
| `nhom_don_vi` | Tiền tố mã gốc: QTCL, VP, ĐT, PM, RD, HT |
| `muc_dang_ky`, `muc_dat` | Chuỗi giá trị gốc, giữ dấu phẩy hoặc dấu chấm và `%` |
| Các trường `_numeric` | Bỏ `%`, thay dấu phẩy bằng dấu chấm; không chia 100 |
| `ket_qua_he_thong` | Viết hoa kết quả gốc, không tự đánh giá theo ngưỡng |
| `nguyen_nhan`, `hanh_dong_khac_phuc` | Giữ nội dung có trong tài liệu; ô trống là NULL |
| `file_nguon`, `minh_chung_type` | Tên tài liệu và `pdf` |

Ví dụ: `86,17%` → `86.17`; `3,69` → `3.69`; `9.5` → `9.5`.
`Chưa đến kỳ đánh giá` và `Không phát sinh sự cố` không phải số → NULL.
HT-MT03 vẫn ĐẠT theo tài liệu dù mức đạt numeric là NULL. AVG hiện tại thay NULL
bằng 0 trước tính; fixture giữ hành vi này để kiểm chứng, không diễn giải đó là một
thang đo KPI hợp lệ chung. SUM/AVG cũng đang cộng lẫn điểm, phần trăm và số lượng
theo công thức PySpark hiện có; K1 không sửa ý nghĩa nghiệp vụ của công thức đó.

Tỷ lệ bỏ học ĐT-MT03: đăng ký 15%, thực tế 18%, **KHÔNG ĐẠT** theo tài liệu.
Không tự áp quy tắc càng lớn càng tốt. RD-MT04 có chu kỳ Năm nhưng kết quả quý
đã là ĐẠT trong PDF; giữ nguyên, không đổi thành Chưa đến kỳ đánh giá.

## PM-MT11 — hai phép đo dưới một ô mã gộp

| Mã kỹ thuật | Mã gốc | Phép đo | Đăng ký | Đạt | Kết quả |
|---|---|---|---|---|---|
| `PM-MT11-DEFECT` | `PM-MT11` | Tổng lỗi phát hiện được sửa | 70% | 99,5% | ĐẠT |
| `PM-MT11-CRASH` | `PM-MT11` | Tổng lỗi crash được sửa | 90% | 100% | ĐẠT |

Đây là cách tách đã được người dùng duyệt cho fixture, không phải thay mã định danh
nguồn production. `source_submetric` giữ nhãn phép đo. Nhờ mã kỹ thuật khác nhau,
khóa `(ma_chi_tieu, quy_danh_gia)` không làm mất một dòng khi loại trùng.
Vì vậy số chỉ tiêu kỹ thuật được đánh giá là **24**, với PM có **6** phép đo được
đánh giá. Không gọi đó là số lượng mã gốc đã được đánh giá.

## Kết quả mong đợi tính độc lập

- 35 dòng kỹ thuật, 34 mã gốc.
- 24 dòng được đánh giá: 22 ĐẠT, 2 KHÔNG ĐẠT.
- 11 dòng CHƯA ĐẾN KỲ ĐÁNH GIÁ.
- Detail, comparison, dictionary: mỗi bảng 35 dòng.
- Summary: 5 dòng; QTCL không có dòng vì cả 3 chỉ tiêu chưa đến kỳ.

| Đơn vị | Đánh giá | Đạt | Không đạt | Tỷ lệ % | Tổng numeric | Trung bình numeric |
|---|---:|---:|---:|---:|---:|---:|
| VP | 2 | 2 | 0 | 100 | 103,69 | 51,85 |
| ĐT | 10 | 8 | 2 | 80 | 749,94 | 74,99 |
| PM | 6 | 6 | 0 | 100 | 599,50 | 99,92 |
| RD | 2 | 2 | 0 | 100 | 104,00 | 52,00 |
| HT | 4 | 4 | 0 | 100 | 209,50 | 52,38 |

Global percent_rank: bốn đơn vị tỷ lệ 100% có rank 0; ĐT rank 1.
ĐT: TIER_B, AT_RISK, risk_score 0.65. Các đơn vị còn lại: TIER_A, HEALTHY,
risk_score 0.05. Fixture lưu các kỳ vọng này trong `expected`.

## Giới hạn kiểm chứng

Chỉ có Q1/2026, nên mọi giá trị kỳ trước và tăng trưởng phải NULL.
Không chứng minh LAG với lịch sử thật, mẫu số 0 hoặc thứ tự qua nhiều năm đã đúng.
Không tạo Q2/Q3 giả dưới danh nghĩa dữ liệu PDF. Cần bộ nhiều kỳ riêng để mở rộng
độ phủ trước nghiệm thu đầy đủ; chưa chuyển dự báo hoặc kiểm chứng OCR/Bronze/Silver.

## Cách dùng

Xem `docs/kpi-dbt-integration.md`. `--prepare --source fixture` chỉ kiểm tra JSON và
tạo plan cùng bản fixture nhỏ đã ghim hash. Không cần cài thư viện đọc PDF để chạy.
`--run` mới tạo nguồn Iceberg trên nhánh riêng, fork cùng snapshot cho hai engine;
không tạo/ghi đè Silver hoặc Gold trên `main`.

## Fixture giả lập nhiều kỳ — K1 mở rộng

File riêng: `cusc_multiperiod_synthetic.json`, `fixture_version=2`,
`fixture_type=synthetic`. **Không trích từ PDF, không phải dữ liệu thực tế CUSC**.
Mọi mã có `SYN`; `source_page` là NULL, loại minh chứng là `synthetic`. Không bổ sung
lịch sử giả vào `cusc_q1_2026.json` hoặc dùng SHA256 PDF để chứng thực số liệu giả lập.

24 dòng, 9 mã, 5 kỳ: Q3/2025, Q4/2025, Q1/2026, Q2/2026, Q4/2026.
Thứ tự dòng trong JSON cố ý không theo thời gian. Có 16 ĐẠT, 6 KHÔNG ĐẠT,
2 CHƯA ĐẾN KỲ; 22 dòng được đánh giá. Trạng thái được đặt phục vụ tình huống,
không tính lại bằng so sánh mức đạt với mức đăng ký.

| Mã | Dữ liệu chính | Trường hợp kiểm chứng |
|---|---|---|
| `VP-SYN-GROW` | 80 → 100 → 50 → 50 → 75 | tăng 25%, giảm 50%, không đổi, tăng 50%; chuyển năm và thiếu Q3/2026 |
| `VP-SYN-TIE` | 80 → 100 → 50 → 50 | cùng giá trị với GROW, tạo nhóm summary bằng tỷ lệ |
| `PM-SYN-ZERO` | 0 → 10 → 0 → 20 | kỳ trước 0 cho tăng trưởng NULL; 10 → 0 cho −100% |
| `PM-SYN-MIX01/02/03` | 10, 20, 30 chỉ ở Q1/2026, cả ba ĐẠT | cùng ZERO không đạt tạo summary PM 3/4 = 75% |
| `HT-SYN-NULL` | 40 → NULL → 60 → 90 | hiện tại NULL, kỳ trước NULL; sau đó tăng 50% |
| `HT-SYN-NOTDUE` | 100 → NULL chưa đến kỳ → 80 | dòng chưa đến kỳ vẫn thuộc lịch sử LAG; không tự bỏ qua NULL |
| `QTCL-SYN-NOTDUE` | một dòng chưa đến kỳ | giữ detail/dictionary/comparison nhưng không tạo summary |

Với GROW, dòng Q1/2026 phải lấy Q4/2025, không lấy Q3/2025 do sắp chuỗi sai.
Dòng Q4/2026 lấy Q2/2026 là kỳ có sẵn trước, không tự tạo Q3 hoặc gọi đó là tăng
trưởng đã quy đổi theo thời gian. Tăng trưởng là phép tính tương đối giữa hai bản ghi.

Golden values được lưu rõ trong `expected.summary`, `expected.comparison` và
`expected.dictionary`, có đủ khóa và các cột nghiệp vụ cần đối chiếu. Script
kiểm tra tính nhất quán bằng reference Decimal độc lập với Spark/SQL. Khi chạy,
**cả PySpark và dbt** phải khớp golden values, ngoài việc khớp nhau.

Kết quả mong đợi:

| Bảng | Số dòng |
|---|---:|
| `kpi_tong_hop_don_vi` | 13 |
| `kpi_chi_tiet_dashboard` | 24 |
| `kpi_so_sanh_ky` | 24 |
| `dm_chi_tieu` | 9 |

Summary có 9 dòng tỷ lệ 100%, 1 dòng 75% và 3 dòng 0%. Global percent_rank lần lượt
là 0, 9/12 và 10/12. PM Q1/2026 phải có risk_score **0.59**, VP Q1/2026 là **0.95**;
cách partition rank theo quý sẽ không giữ được các kết quả này. HT Q4/2025 có
numeric NULL nhưng ĐẠT: summary AVG bằng 0 do quy tắc COALESCE trước AVG hiện tại.

Chuẩn bị bằng `--prepare --source fixture --fixture multiperiod`.
`--fixture pdf_q1_2026` là lựa chọn mặc định, giữ hỗ trợ fixture cũ.
`--fixture` chỉ chọn nguồn khi prepare; check/run/cleanup đọc lựa chọn đã ghim trong plan.
Không có chế độ tự sinh lại golden values lúc chạy để biến kết quả sai thành PASS.

Phạm vi này chưa bao gồm WMA dự báo, KPI DAG chính thức, UI/dashboard hoặc đánh giá
CPU/RAM. Chỉ sau parity và cleanup nhiều kỳ đạt mới xem xét bước tích hợp tiếp theo.


## WMA K2 fixture

`cusc_wma_forecast_synthetic.json`: 28 synthetic Silver rows, 11 indicators,
five available quarters across 2025/2026. It extends the multi-period scenarios
with explicit latest-NULL and above-100 forecasts; neither earlier fixture changed.
`forecast_expected` stores explicit forecast rows, checked against the independent
Decimal oracle in `lakehouse/spark/tests/kpi_forecast_reference.py`.
Tests also contain hand-calculated WMA 12.5 / forecast 84.38 and null-gap WMA 40 /
forecast 210, so the oracle is not its own sole specification.
The sandbox compares all four original tables with Spark, and compares the fifth
with chronological reference/goldens; it does not copy legacy string-order errors.
Use `--prepare --source fixture --fixture wma`. These rows are test data, not new
measurements from the signed PDF. Source provenance remains synthetic.
