# Bản đồ Data Mart trong dbt

Project: `lakehouse/dbt/api_gold`, profile `api_gold`. Giữ tên project để không đổi
unique ID trong manifest và result gate. Thư mục phân tầng SQL, nghiệp vụ phân nhóm
bên trong từng tầng. Một Data Mart có thể có nhiều bảng Gold.

## Cấu trúc

```text
models/
├── sources.yml
├── staging/
│   ├── learning_outcomes/   stg_learning_outcomes.sql + schema.yml
│   ├── teaching_progress/  stg_teaching_progress.sql + schema.yml
│   └── kpi/                stg_kpi.sql + schema.yml
├── intermediate/
│   ├── learning_outcomes/   int_learning_outcomes_metrics.sql
│   │                       int_learning_outcomes_periods.sql + schema.yml
│   └── kpi/                int_kpi_summary_metrics.sql + schema.yml
└── marts/
    ├── learning_outcomes/   fct_learning_outcomes.sql
    │                       agg_learning_outcomes_by_period.sql + schema.yml
    ├── teaching_progress/  fct_teaching_progress.sql + schema.yml
    └── kpi/                kpi_tong_hop_don_vi.sql
                            kpi_chi_tiet_dashboard.sql
                            kpi_so_sanh_ky.sql
                            dm_chi_tieu.sql + schema.yml
```

13 SQL models: 3 staging, 3 intermediate, 7 marts. Staging/intermediate là ephemeral;
marts là table/Parquet. Không có bảng staging/intermediate riêng chỉ vì có file SQL.
`schema.yml` cạnh mỗi nhóm mô tả cột và grain, không tạo thêm bảng.

## Nghiệp vụ, nguồn và đầu ra

Tất cả tên dưới đây là bảng công bố logic trong catalog `lakehouse`, schema `gold`.
Runtime ghi alias candidate riêng theo run trước khi công bố qua Nessie.

| Data Mart | Source Silver | Model cuối → tên bảng công bố | Grain |
|---|---|---|---|
| Learning Outcomes | `silver.learning_outcomes` | `fct_learning_outcomes` → `learning_outcomes_metrics` | chương trình, năm học, học kỳ |
| Learning Outcomes | cùng nguồn, qua Fact | `agg_learning_outcomes_by_period` → `learning_outcomes_by_period` | năm học, học kỳ |
| Teaching Progress | `silver.teaching_progress` | `fct_teaching_progress` → `teaching_progress_metrics` | lớp học phần, năm học, học kỳ |
| KPI CUSC | `silver.kpi_cusc_master` | `kpi_tong_hop_don_vi` | quý, đơn vị |
| KPI CUSC | cùng nguồn | `kpi_chi_tiet_dashboard` | mã chỉ tiêu, quý |
| KPI CUSC | cùng nguồn | `kpi_so_sanh_ky` | mã chỉ tiêu, quý |
| KPI CUSC | cùng nguồn | `dm_chi_tieu` | mã chỉ tiêu, đơn vị |

API đã tích hợp dbt Gold vào luồng vận hành. KPI mới đạt parity trên fixture Q1/2026
trong sandbox; chưa chuyển DAG KPI chính thức, dự báo hoặc nghiệm thu dashboard KPI.
Không suy ra trạng thái triển khai từ việc model nằm trong thư mục `marts`.

## Đồ thị phụ thuộc

```text
Silver learning_outcomes
 → stg_learning_outcomes
 → int_learning_outcomes_metrics
 → int_learning_outcomes_periods
 → fct_learning_outcomes
 → agg_learning_outcomes_by_period

Silver teaching_progress
 → stg_teaching_progress
 → fct_teaching_progress

Silver kpi_cusc_master
 → stg_kpi
   ├→ int_kpi_summary_metrics → kpi_tong_hop_don_vi
   ├→ kpi_chi_tiet_dashboard
   ├→ kpi_so_sanh_ky
   └→ dm_chi_tieu
```

dbt dùng `source()` và `ref()` để xác định phụ thuộc, không dùng vị trí thư mục để
đoán thứ tự. Di chuyển file giữ nguyên basename không đòi sửa `ref()` hiện tại.

## Tìm thông tin trong metadata

Mỗi model có `config.meta`:

- `data_mart`: `education.learning_outcomes`, `education.teaching_progress` hoặc `kpi.cusc`.
- `layer`: staging, intermediate hoặc marts.
- `grain`: khóa nghiệp vụ kỳ vọng của một dòng; là mô tả, không tự thực thi ràng buộc.
- `domain_sql_tests`: các kiểm tra của nghiệp vụ để tra cứu. Đây là metadata, không
  phải khai báo test mới và không có nghĩa mọi test đều phụ thuộc trực tiếp vào model đó.

`columns.description` mô tả đầu vào, công thức, đơn vị và cách xử lý NULL khi thích hợp.
Danh sách mô tả cột không tự tạo/ép kiểu cột, cũng không phải enforced contract.
Teaching Progress giữ nguyên 9 `tests: [not_null]` tại YAML của Fact.
Các SQL tests vẫn nằm trong `api_gold/tests`, giữ tên và nội dung:

| Nghiệp vụ | Nhóm SQL tests | Nội dung chính |
|---|---|---|
| Learning Outcomes | `learning_outcomes_*`, `learning_period_*` | grain, kỳ, schema, row checks, lineage và reconciliation |
| Teaching Progress | `teaching_progress_*`, 9 not_null YAML | grain, range, monitor count, lineage, schema, reconciliation |
| KPI CUSC | `kpi_grain`, `kpi_reconciliation`, `kpi_business_rules`, `kpi_output_schema` | khóa, tính tay/đối soát, phân hạng và schema |

## Chọn nhóm để kiểm tra

Các marts mang tag `learning_outcomes`, `teaching_progress`, `kpi`. Dấu `+` phía trước
lấy cả các models cha. Các selectors runtime hiện có giữ nguyên:

| Runtime | Selector |
|---|---|
| Learning Outcomes | `+agg_learning_outcomes_by_period` |
| Teaching Progress | `+fct_teaching_progress` |
| KPI | `+tag:kpi` |

Muốn xem danh sách bằng tag, có thể dùng `dbt ls --select +tag:learning_outcomes
--resource-type model --output name` trong môi trường worker với target/log path
writable riêng. `dbt ls`/`dbt parse` không thay thế `dbt build`, DQ hoặc parity.
Không chạy `dbt build` trực tiếp vào catalog `lakehouse` chỉ để xem đồ thị.

## Quy trình thêm công thức hoặc trường

1. Chọn nghiệp vụ, xác định grain và công thức/đơn vị. Chốt tử số, mẫu số, NULL,
   trường hợp 0 và ý nghĩa thời gian trước khi sửa.
2. Kiểm tra Silver có cột đầu vào chưa. Nếu chưa, cần kế hoạch thay đổi nguồn/Silver
   riêng; không tự giả định staging tạo được dữ liệu còn thiếu.
3. Staging: đưa cột vào và chuẩn hóa tên. Intermediate: tính công thức dùng lại,
   Window/JOIN. Marts: đưa cột ra bảng Gold và tổng hợp ở grain phù hợp.
4. Nếu thêm tỷ lệ vào aggregate, tổng hợp tử/mẫu rồi tính lại; không mặc nhiên AVG
   tỷ lệ cấp chi tiết. Nếu thay grain, rà lại JOIN, LAG và điều kiện duy nhất.
5. Sửa YAML cạnh models, cập nhật SQL tests/schema expectations và đối soát.
   Thêm/bớt test hoặc model bắt buộc cần cập nhật contract result gate tương ứng;
   không bỏ gate để chấp nhận artifact thiếu.
6. Rà ảnh hưởng xuống dashboard, dự báo và ứng dụng đọc bảng; chạy sandbox trên
   cùng snapshot với baseline khi thay công thức. Công bố production là bước riêng.

## Quy tắc duy trì cấu trúc

- Dùng tên model duy nhất toàn project; `ref()` tham chiếu tên model, không phải thư mục.
- Một model chỉ được khai báo metadata một lần; không tạo lại YAML chung trùng tên.
- Hook Learning Fact nằm tại `models.api_gold.marts.learning_outcomes.fct_learning_outcomes`
  trong `dbt_project.yml`; giữ disable/reset extended statistics như trước.
- Macros dùng chung vẫn ở `macros/`; sources vẫn khai báo tập trung trong `sources.yml`.
- Không sửa artifacts `.runtime` hoặc tài liệu evidence lịch sử để giả lập cấu trúc mới.
  Di chuyển file làm đổi project fingerprint: lượt sandbox mới cần plan mới, không
  replay plan cũ hoặc coi đó là bằng chứng runtime sau tái cấu trúc.

## Kiểm tra sau sắp xếp — 02/11/2026

Kiểm tra ngoại tuyến đạt: SHA256 cả 13 SQL models giữ nguyên, YAML/Jinja hợp lệ,
13 khai báo metadata không trùng, 23 SQL tests giữ nội dung (chuẩn hóa xuống dòng),
9 not-null YAML giữ nguyên. Quan hệ ref/source, materialization, properties và hooks
được đối chiếu với manifest của lượt sandbox KPI đã đạt trước khi sắp xếp.

Sau khi Docker hoạt động, `dbt parse --no-partial-parse` đã thành công trong worker,
với target/log path riêng dưới `/tmp/dbt-reorganize-models-20261102/`. Manifest mới
có đúng 13 models, 32 tests; node/source IDs, dependencies, aliases, materialization,
properties, hooks, severity và enabled giữ nguyên so với manifest đối chứng.
`dbt ls` xác nhận selectors thực tế chọn đúng 5 models Learning Outcomes,
2 Teaching Progress và 6 KPI. Không chạy build, pipeline hoặc benchmark ở bước này;
kết quả này xác nhận cấu trúc sau sắp xếp, không phải lượt parity dữ liệu mới.

Evidence cục bộ tại `.runtime/dbt-integration/reorganize-models/`:
`structure-report.json`, `after-manifest.json`, `manifest-comparison.json`,
`actual-selectors.json`. Các artifacts kiểm tra không ghi đè target của job cũ.


## KPI forecast extension (K2)

`kpi.cusc` also contains `models/intermediate/kpi/int_kpi_forecast_wma.sql`
(ephemeral) and `models/marts/kpi/kpi_du_doan_tuong_lai.sql` (table).
Dependency: `stg_kpi -> kpi_so_sanh_ky -> int_kpi_forecast_wma -> kpi_du_doan_tuong_lai`.
Grain: one latest forecast per indicator. Add forecast formulas to the intermediate
model and presentation/output fields to the mart; update both schema.yml files,
forecast SQL tests, independent reference/goldens, output contract and sandbox
checks when changing behavior. Dashboard consumption/cutover is a separate step.
The forecast mart is published with the other four KPI tables in one bundle.
