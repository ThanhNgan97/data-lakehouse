# K1 — KPI Gold trên dbt + Trino

Trạng thái: K1 fixture PDF Q1/2026 đã đạt parity trong sandbox. Phần mở rộng
nhiều kỳ hiện mới được chuẩn bị và kiểm tra offline; **chưa có runtime PASS nhiều kỳ**.
Không thay DAG, không chuyển dự báo và không công bố Gold lên `main` trong K1.

## Phạm vi và cấu trúc

Nguồn logic: `lakehouse.silver.kpi_cusc_master`. Mặc định sandbox nạp fixture PDF
Q1/2026 lên nhánh riêng, không yêu cầu bảng Silver có sẵn trên `main`.
Dùng cùng dbt project `api_gold`,
worker, metadata guard và cơ chế công bố một bundle bằng Nessie CAS đang có.
KPI hiện có contract riêng `kpi.cusc` / `dbt_sql_ozone_v2_kpi5_wma`; API giữ contract cũ. Contract K1 trước K2 là `dbt_sql_ozone_v1_kpi4`.
Không thêm KPI vào Registry nguồn API, không thêm image hay Compose service.

| Đầu ra | Grain | Model |
|---|---|---|
| `kpi_tong_hop_don_vi` | quý, đơn vị | tổng hợp, tỷ lệ, global percent_rank, phân hạng, rủi ro |
| `kpi_chi_tiet_dashboard` | mã chỉ tiêu, quý | chi tiết Silver và tên phòng ban |
| `kpi_so_sanh_ky` | mã chỉ tiêu, quý | LAG theo mã chỉ tiêu và khóa năm × 10 + quý |
| `dm_chi_tieu` | mã chỉ tiêu, đơn vị | nội dung, kỳ đầu/cuối, các tên bảng liên kết |

Staging và intermediate là ephemeral. Bốn models cuối là table; chưa incremental.
Các model KPI có tag `kpi`, worker chọn `+tag:kpi` và yêu cầu đủ bốn models,
bốn singular tests PASS trong artifact `dbt build`. Worker truyền alias theo run
cho tất cả bảng; tên Gold chính thức chỉ được công bố vào nhánh sandbox ở K1.

## Ngữ nghĩa phải giữ

- Chỉ summary loại `CHƯA ĐẾN KỲ ĐÁNH GIÁ`; phép so sánh cũng loại trạng thái NULL.
- SUM và AVG thay `muc_dat_numeric` NULL bằng 0 **trước** khi tính.
- Tỷ lệ đạt = số ĐẠT / tổng được đánh giá × 100, làm tròn hai chữ số.
- `PERCENT_RANK` dùng toàn bộ các dòng quý–đơn vị, không partition theo quý.
- TIER_A: rank ≤ 0.2 hoặc tỷ lệ ≥ 90; tiếp theo TIER_B: rank ≤ 0.5 hoặc tỷ lệ ≥ 75.
- HEALTHY ≥ 85; AT_RISK ≥ 60; còn lại CRITICAL. Target = 100; aging_days = 0.
- So sánh lấy kỳ có sẵn trước đó; không tự bổ sung quý thiếu. Mẫu số 0/NULL → NULL.
- Dictionary giữ tên bảng liên kết chính thức, kể cả khi đang kiểm chứng trên alias.
- Thời gian sinh là timestamp mới mỗi lượt. Kiểm tra kiểu và non-null, loại khỏi
  đối chiếu giá trị giữa hai engine. Sai số số thực: abs 1e-9, rel 1e-12.

Các trường hợp **chặn kiểm chứng**, chưa tự sửa dữ liệu/nghiệp vụ:

1. Trùng hoặc NULL khóa `(ma_chi_tieu, quy_danh_gia)`.
2. Kỳ không đúng `Q[1-4]/YYYY`.
3. Cùng `(ma_chi_tieu, nhom_don_vi)` có nhiều nội dung mục tiêu non-null khác nhau.
   Spark `first` không có thứ tự không xác định; SQL chỉ dùng MIN khi nội dung duy nhất.
4. Silver rỗng, hoặc không có dòng được đánh giá để tạo summary.

## Các gate

- `kpi_grain`: khóa nguồn/đầu ra, kỳ, mô tả dictionary không mơ hồ.
- `kpi_reconciliation`: số dòng, tổng chỉ tiêu đạt/không đạt và số khóa dictionary.
- `kpi_business_rules`: tỷ lệ, target, phân hạng, sức khỏe, ưu tiên, risk, alert, tăng trưởng.
- `kpi_output_schema`: thứ tự cột và kiểu dữ liệu của đủ bốn bảng.
- Sandbox đối chiếu mọi giá trị nghiệp vụ của đủ bốn bảng với PySpark hiện tại.
- Runtime giữ kiểm tra source pointer, SHA256 artifact, candidate hash, metadata GC guard
  và công bố đủ bundle trong một CAS commit. Không thay gate của API.

## Trước khi chạy

Người dùng tự chạy các lệnh bên dưới. Không chạy lại toàn bộ bootstrap.
Scheduler cần mount mã Spark hiện tại, có Spark/Java và bộ Iceberg dependencies
đang dùng. Worker phải thấy models/service/contract mới qua các bind mount có sẵn
trong `docker-compose.dbt.yml`. Sau cập nhật mã, restart riêng worker để nạp lại
Python contract; không cần build image vì không đổi dependencies/Dockerfile.
Thực hiện lúc không có job worker hoặc pipeline khác đang chạy.

```powershell
cd D:\lakehouse
docker restart lakehouse-dbt-worker-1
docker exec lakehouse-dbt-worker-1 python /runtime/preflight.py
```

Tên trên dành cho Compose project `lakehouse`; nếu project khác, xác định tên
worker thực tế trước. Không sửa cấu hình tài nguyên hay Trino writer trong K1.

## Kiểm tra đơn vị — người dùng chạy

Scheduler đã mount `lakehouse/spark`, nhưng cần bản result_gate mới trong PYTHONPATH:

```powershell
docker exec demo-airflow-scheduler mkdir -p /tmp/kpi-k1-tests
docker cp lakehouse/dbt/service/result_gate.py demo-airflow-scheduler:/tmp/kpi-k1-tests/result_gate.py
docker exec -e PYTHONDONTWRITEBYTECODE=1 -e PYTHONPATH=/tmp/kpi-k1-tests:/opt/airflow/spark:/opt/airflow/spark/tests demo-airflow-scheduler python -m unittest test_kpi_gold_runtime test_dbt_gold_runtime test_dbt_result_gate
```

## Chuẩn bị và chạy sandbox

```powershell
python scripts/verify_kpi_dbt_sandbox.py --prepare --source fixture
```

`fixture` là mặc định. Lệnh kiểm tra 35 dòng, mã, giá trị numeric và kỳ vọng tính tay
trong `tests/fixtures/kpi/cusc_q1_2026.json`; chỉ ghi plan nhỏ và bản fixture đã ghim
SHA256 vào `.runtime/kpi-dbt/<tag>/`, không gọi Docker. Không cần PDF trên máy chạy.
Nguồn và cách tách PM-MT11 được ghi ở `tests/fixtures/kpi/README.md`.

Plan v1 cũ (ví dụ `f010822582`) không dùng lại. Tạo plan v2 mới sau thay đổi này.
Muốn dùng nguồn thật đang có trên `main`, tạo plan với `--prepare --source main`;
nếu thiếu nguồn thì dừng trước tạo nhánh, không tự nạp fixture thay dữ liệu thật.

Thay `<tag>` bằng giá trị được in ra:

```powershell
python scripts/verify_kpi_dbt_sandbox.py --check --plan .runtime/kpi-dbt/<tag>/plan.json
python scripts/verify_kpi_dbt_sandbox.py --run --plan .runtime/kpi-dbt/<tag>/plan.json
```

`--check` kiểm tra plan, fingerprint mã và nội dung/hash fixture,
**không chứng minh runtime sẵn sàng**.
`--run` thực thi trong scheduler hiện có, không trigger DAG và không khởi tạo Compose.
Giới hạn Silver mặc định 10.000 dòng; không lấy mẫu cắt bớt lịch sử.

Quy trình:

1. Ghim hash `main`; với fixture, tạo nhánh nguồn riêng `_source`, ghi một bảng
   Iceberg vật lý mới theo tag, có GC guard. Đặt pointer Silver chuẩn chỉ trên nhánh
   nguồn, không thay bảng/file kế thừa của `main`. Giữ cả mã gốc và trang nguồn.
2. Fork nhánh đối chứng và nhánh đích từ **cùng hash đã nạp nguồn**. Hai engine đọc
   đúng cùng metadataLocation/snapshotId; không tạo hai bản dữ liệu Silver riêng.
3. Chạy đúng công thức PySpark hiện tại trên nhánh đối chứng. Chỉ thay routing,
   ghi ra tên bảng mới theo tag; vô hiệu merge main, dọn orphan và lineage bên ngoài.
4. Chạy prepare/build/validate/publish dbt vào nhánh `dbt_gold_test_kpi_<tag>`.
5. Kiểm tra worker project fingerprint khớp plan, đối chiếu schema/keys/values;
   kiểm tra riêng kết quả của **cả hai engine** với số liệu tính tay trong fixture.
6. Kiểm tra Silver nguyên vẹn và `main` không đổi. Nếu `main` thay đổi do tác vụ
   khác, kết quả cần kiểm tra lại; script không hoàn tác thay đổi của tác vụ đó.

Evidence: `plan.json`, `run.log`, `report.json`; worker giữ build log, run_results,
project SHA256, artifact SHA256, source/candidate receipts. `PARITY_PASS` chỉ xác nhận
parity trong phạm vi nguồn đã chọn, không xác nhận dashboard hay hiệu năng production.
Với fixture, cần `baseline_fixture_expectations.status` và
`dbt_fixture_expectations.status` đều PASS, đủ 4 bảng PASS và `main_unchanged=true`.
Fixture chỉ có Q1/2026: mọi giá trị kỳ trước/tăng trưởng đều NULL. Đây chưa phải
bằng chứng cho trường hợp tăng trưởng khác NULL, chia cho 0, nhiều năm hoặc dự báo.
Không dùng lượt kiểm chứng này làm benchmark; CPU/RAM và dashboard nghiệm thu riêng
trước khi thay task chính thức. Dự báo vẫn chưa được chuyển trong K1.

## Cleanup có kiểm soát

```powershell
python scripts/verify_kpi_dbt_sandbox.py --cleanup --plan .runtime/kpi-dbt/<tag>/plan.json
```

Chỉ xóa nhánh nằm trong danh sách sở hữu của report và đúng tag, bằng expectedHash.
Fixture có tối đa bốn nhánh sở hữu: nguồn, đối chứng, đích và candidate của worker.
Từ chối khi worker còn queued/running. Giữ S3 data files, trạng thái runtime và artifact
để điều tra; không drop bảng/file, không prune volume và không xóa dữ liệu dùng chung.
Run lỗi không được replay: đọc report/log, cleanup sau khi worker dừng rồi tạo plan mới.
Nếu tiến trình bị ngắt giữa tạo nhánh và lưu receipt, cần kiểm tra ownership thủ công;
không tự nhận nhánh có sẵn là tài nguyên được phép xóa.

## Bước sau K1

Chỉ sau unit tests, parity, DQ và cleanup đạt mới đề xuất sửa DAG `kpi_flow` riêng.
Dự báo WMA K2 phải chốt vấn đề sắp xếp chuỗi quý qua nhiều năm trước khi chuyển.

## K1 mở rộng — kiểm chứng nhiều kỳ

Bổ sung fixture riêng `tests/fixtures/kpi/cusc_multiperiod_synthetic.json`.
24 dòng giả lập, 9 mã, 5 quý từ Q3/2025 đến Q4/2026; không coi là dữ liệu trong PDF.
Nguồn PDF Q1/2026 giữ nguyên. Xem chi tiết tình huống và golden values ở
`tests/fixtures/kpi/README.md`.

Các trường hợp: kỳ đầu, tăng/giảm/không đổi, mẫu số 0, hiện tại NULL, kỳ trước NULL,
thiếu quý, chuyển Q4→Q1 và nhiều nhóm bằng tỷ lệ. Script đối chiếu summary theo
`(quy_danh_gia, nhom_don_vi)`, comparison theo `(ma_chi_tieu, quy_danh_gia)` và
dictionary theo `(ma_chi_tieu, nhom_don_vi)`. Kiểm tra cả LAG và tăng trưởng cụ thể,
không còn yêu cầu mọi tăng trưởng đều NULL như fixture một quý.

### Kiểm tra offline trước khi dùng Docker

Unit tests mới không cần Spark, dbt hay kết nối dịch vụ:

```powershell
cd D:\lakehouse
$env:PYTHONDONTWRITEBYTECODE = '1'
python -m unittest discover -s lakehouse/spark/tests -p test_kpi_sandbox_fixtures.py -v
```

Tests kiểm tra cả fixture PDF cũ và fixture mới, các mốc tính tay, dữ liệu đảo thứ
tự, từ chối provenance giả, sửa số liệu/golden values, thiếu bảng/dòng và trùng khóa
đầu ra. Dữ liệu được dựng bằng đối tượng giả trong bộ nhớ, không tạo bảng thật.
Nếu chạy tests trong container, chỉ định `KPI_SANDBOX_SCRIPT` tới bản script được
copy vào container và `KPI_FIXTURE_DIR` tới thư mục chứa cả hai JSON fixtures.

### Chuẩn bị plan mới

```powershell
python scripts/verify_kpi_dbt_sandbox.py --prepare --source fixture --fixture multiperiod
```

Lệnh chỉ tạo plan và bản fixture nhỏ có SHA256 trong `.runtime/kpi-dbt/<tag>/`.
Không tái dùng các plan cũ, vì script và nội dung kiểm tra đã thay đổi.

```powershell
$plan = '.runtime/kpi-dbt/<tag>/plan.json'
python scripts/verify_kpi_dbt_sandbox.py --check --plan $plan
python scripts/verify_kpi_dbt_sandbox.py --run --plan $plan
```

Thay `<tag>` bằng mã mới in ra. `--check` vẫn là kiểm tra plan/mã/fixture offline,
không xác nhận Docker hoặc runtime sẵn sàng. `--run` mới tạo các nhánh và thực thi.
Giữ nguyên cơ chế source snapshot chung, metadata guard, artifacts, CAS và giới
hạn tài nguyên hiện có; không ghi lên `main`, không đổi SQL hoặc DAG.

### Điều kiện đạt

- `status=PARITY_PASS`, `main_unchanged=true`, đủ 4 bảng PASS.
- `baseline_fixture_expectations.status` và `dbt_fixture_expectations.status` cùng PASS.
- Mỗi bảng khớp schema/khóa/giá trị nghiệp vụ theo parity, timestamp kiểm tra riêng.
- Summary 13 dòng, detail 24, comparison 24 và dictionary 9.
- Cả hai engine khớp golden values cho summary, mọi dòng lịch sử và kỳ đầu/cuối.
- `coverage` trong từng receipt có đủ 10 tình huống và danh sách khóa thực sự bao phủ.
- SQL quality gate và metadata guard đạt; cleanup sau đó phải PASS.

```powershell
python scripts/verify_kpi_dbt_sandbox.py --cleanup --plan $plan
```

Giữ nguyên quy tắc cleanup theo ownership và giữ evidence/S3. Nếu lỗi, không chạy
lại plan đã dùng; đọc report trước khi cleanup và chuẩn bị plan khác.
Kết quả này chưa thay thế kiểm chứng dự báo WMA, UI, hiệu năng hoặc phê duyệt chuyển DAG.


## K2 ? Chronological WMA (implementation; sandbox acceptance pending)

Dependency: `kpi_so_sanh_ky -> int_kpi_forecast_wma -> kpi_du_doan_tuong_lai`.
The intermediate model is ephemeral; the forecast mart is an Iceberg table.
Its grain is one row per `ma_chi_tieu`, with nine columns matching the legacy
forecast output. Current value and unit come from the latest chronological quarter.

Only non-null growth values receive weights 1..N in year-quarter order.
WMA = SUM(growth * weight) / SUM(weight), without rounding WMA itself.
Forecast = ROUND(latest_value * (1 + WMA / 100), 2), for the next calendar quarter.
No valid growth gives WMA 0. Latest NULL stays NULL. Values are not capped at 100.
Missing quarters are not filled; weights describe available valid observations.
This is a heuristic forecast, not an accuracy guarantee or an assessment of whether
higher/lower values are desirable for a particular indicator.

Legacy Spark orders quarter labels as strings. K2 intentionally corrects this to
chronological order. Four existing tables still require Spark parity; the fifth
requires independent Decimal reference and synthetic golden checks. For example,
80,100,50,50,75 over Q3/2025,Q4/2025,Q1/2026,Q2/2026,Q4/2026 gives WMA 12.5
and Q1/2027 forecast 84.38; legacy string weighting would give 91.88.

The runtime publishes all five tables atomically. The strict result gate requires
five models and six singular tests. Old four-model receipts cannot authorize the
new bundle. API contracts remain unchanged. No KPI DAG or dashboard cutover occurs
in K2; official Spark forecasting remains in place until a later approved step.

### Run K2 acceptance yourself

Restart the existing worker to load the changed contract/gate (do not rebuild):

```powershell
cd D:\lakehouse
docker restart lakehouse-dbt-worker-1
docker exec lakehouse-dbt-worker-1 python /runtime/preflight.py
python scripts/verify_kpi_dbt_sandbox.py --prepare --source fixture --fixture wma
```

Use the NEW plan path printed by prepare; do not replay a K1 plan:

```powershell
$plan = '.runtime/kpi-dbt/<new-tag>/plan.json'
python scripts/verify_kpi_dbt_sandbox.py --check --plan $plan
python scripts/verify_kpi_dbt_sandbox.py --run --plan $plan
```

Require `PARITY_PASS`, four legacy table parity results, `forecast.status=PASS`,
`forecast.full_wma_fixture=true`, five models/six tests, and `main_unchanged=true`
in report.json. Then clean up only the owned refs:

```powershell
python scripts/verify_kpi_dbt_sandbox.py --cleanup --plan $plan
```

S3 files, worker artifacts and state remain as evidence. This sandbox does not
trigger a DAG or write Gold to main. A passing K1 report alone is not K2 acceptance.


### K2 code verification ? 2026-11-02

- 19 offline forecast/fixture tests: PASS.
- 35 scheduler runtime/result-gate/real-Java-argument-guard tests: PASS.
- Actual Trino 435 SELECT VALUES: 11 forecasts matched the Decimal reference;
  SQL forecast rules returned zero violations and detected a deliberately corrupted
  prediction. No business table was created.
- dbt 1.9.8 / dbt-trino 1.9.3 parse and actual `+tag:kpi` selection: PASS;
  five table models, three ephemeral ancestors, six singular tests.
- Prepared plan `.runtime/kpi-dbt/b4b7b46004/plan.json`: offline config check PASS.
  Full sandbox run and cleanup are NOT_RUN; user executes acceptance next.
- Read-only SQL diagnostic payload/check script are retained under
  `.runtime/kpi-dbt/k2-code-check/`; dbt parse artifacts are in worker
  `/tmp/kpi-k2-parse`. No DAG, main publication or dashboard change was performed.

K2 fixture correction: summary risk uses binary-double arithmetic before rounding,
matching both existing engines. At rank 11/12, 0.70+0.30*rank evaluates to
0.9749999999999999 and rounds to 0.97 (verified against persisted Spark sandbox
and Trino SELECT). The original exact-Decimal golden 0.98 was incorrect.
Only the reference and WMA fixture golden changed; business SQL/Spark did not.


## K3 ? Universal KPI lifecycle (implementation; execution acceptance pending)

The current code replaces only the Gold and predictive tasks inside `kpi_flow`:

```
branch_router -> kpi_flow.ingest_bronze -> kpi_flow.bronze_to_silver
  -> kpi_flow.dbt_prepare_gold -> kpi_flow.dbt_process_gold
  -> kpi_flow.dbt_validate_gold -> kpi_flow.dbt_publish_gold
  -> join_and_smoke_test -> auto_provision_superset
```

Bronze/Silver remain Spark. The old Spark Gold/forecast files remain available for
baseline comparison but are no longer called by this KPI task chain. No outer
routing task was added. API/Generic/Relational routes retain their own chains.
Every KPI lifecycle task requires ALL_SUCCESS; the shared join retains
NONE_FAILED_MIN_ONE_SUCCESS for unselected branches. Failures within the selected
KPI chain must prevent smoke and dashboard provisioning.

KPI run identity is `universal_lakehouse_pipeline::<Airflow run_id>`.
The subprocess CLI explicitly selects `--mode universal` for target main. The
shared runtime rejects main KPI publication without this mode AND the namespaced
identity. Its default remains sandbox-only. This is an application guard, not an
authorization substitute for Nessie access control. A sandbox target retains
sandbox mode; the isolated Universal suite uses main in its PRIVATE Nessie.

After publication, completion verifies all five current metadata pointers against
the run's published candidate bundle. The shared smoke compares this completion
with the publish task XCom, queries Silver and ALL FIVE Gold tables, and returns
a run-bound smoke result. Dashboard provisioning requires that smoke result.
The existing dashboard generator/import behavior itself is unchanged.

Worker, SQL formulas and API contracts are reused. The five outputs are published
in one CAS commit; an altered source/candidate/target causes refusal rather than
overwrite. Retry uses the same run identity and state. Provisioning failure after
publication does not roll back valid Gold; inspect/retry the failed task.

### K3 scope and operational limits

- No image build is required. The scripts/project are bind-mounted in the existing
  runtime. Unit tests and import checks do not constitute end-to-end acceptance.
- Existing Bronze ingestion scans shared staging prefixes and archives documents;
  Silver also manages its own Bronze archive. K3 does NOT make these steps
  transactional or bind all their source files to one run.
- `max_active_runs=1` serializes this Universal DAG only. It does not prevent a
  different DAG, manual Spark process or external publisher from writing KPI.
  Do not concurrently invoke legacy KPI writers during cutover/testing.
- The pre-existing Bronze/Silver process exit/error behavior is unchanged. K3
  cannot claim fresh source ingestion solely from a green Bash task. Sandbox
  acceptance must also validate expected Silver rows and resulting Gold values.
- Main must already contain the Silver KPI table and Gold namespace. K3 fails
  closed if either is absent; it does not bootstrap application namespaces.
- Production dashboard import/UI, cache behavior and forecast presentation remain
  K4 acceptance. No production DAG trigger or Gold main write was run for K3 here.

### K3 checks and sandbox procedure

Code checks: 73 unit tests PASS, C1 report
`.runtime/universal-api/regression/a91528980d/report.json` reports
C1_PASS_WITH_KNOWN_GAPS, and Airflow list-import-errors returned no entries.
The isolated file suite now permits exactly the KPI run's one dbt worker job;
non-KPI file branches must not create worker jobs. It compares four KPI tables to
pinned Spark baseline functions and forecasts to the chronological K2 reference.
Dashboard validation is metadata-package-only; production state is audited.

Prepare a NEW plan after the code changes; do not reuse a previous file-suite plan:

```powershell
cd D:\lakehouse
python scripts/verify_universal_api_sandbox.py --prepare --suite files
```

Use the printed plan path:

```powershell
$plan = '.runtime/universal-api/sandbox/<new-tag>/plan.json'
python scripts/verify_universal_api_sandbox.py --check --plan $plan
python scripts/verify_universal_api_sandbox.py --run --plan $plan
```

Review report.json, acceptance.json and audit.json: every required case/task must
pass, KPI must use the four dbt lifecycle tasks, forecast reference/parity must
pass, the production main/checkpoints audit must be unchanged. Only then:

```powershell
python scripts/verify_universal_api_sandbox.py --cleanup --plan $plan
```

The suite starts its owned sandbox services only and retains its dedicated bucket
and evidence. It does not import dashboards into production Superset. A passing
K2 fixture report is not a substitute for this K3 DAG-level execution check.


## API-KPI.2 ? API ingestion lifecycle (sandbox only)

The approved input for this integration is the explicit registered API dataset
`kpi.cusc` at `/api/v1/kpi/cusc`, NOT an upload through the document KPI branch.
Registry now declares the endpoint, KPI Silver processor, `tag:kpi` selector and
primary Gold table. API preflight, ingestion, Silver and Gold commands enforce
`kpi_api_scope.require_api_scope` before accessing writable resources.

The scope guard requires `/sandbox/plan.json` with `api_kpi=true`, API suite,
matching project/tag/bucket, private Nessie/Trino/worker endpoints and a matching
remote S3 ownership marker. No production enablement switch was added. Sandbox
main is in PRIVATE Nessie; it is not the application's main. Existing document
KPI mode and standalone K2 refs retain their separate policy.

The API Silver processor accepts `merge_to_main=True` only inside this verified
private scope, as required by the existing API orchestration interface. It reads
one committed Bronze batch; source lineage and business keys are checked. It does
not migrate an incompatible document Silver table. These checks are application
safeguards and do not replace Nessie/S3 access control.

Universal API graph is unchanged: receipt-based COMMITTED / NO_CHANGE branching,
prepare/build/validate/publish and shared smoke. KPI returns dashboard_slug=null,
dashboard_status=NOT_CONFIGURED and dashboard_action=NOT_CONFIGURED; pipeline
success is not a claim that a KPI dashboard exists. Backend/UI remain unchanged
and continue to reject KPI profiles until a separately approved UI integration.

### Build only a sandbox Mock image

The running Mock API image predates the new endpoint. Build a separate tag from
the repository root; this does not restart or replace the application container:

```powershell
cd D:\lakehouse
docker build -f ctu_ioc_mock_api/Dockerfile -t lakehouse-ctu-ioc-mock-api:api-kpi2 ./ctu_ioc_mock_api
```

Do not rebuild Airflow or Trino for this step. The sandbox worker uses mounted
service/contract/project code. No application Compose up/down is required.

### Execute acceptance yourself

Prepared plan: `.runtime/universal-api/sandbox/091f8e2d6f/plan.json`.
It pins the API KPI fixture, independent persisted goldens/reference, current code
and generated Mock mount override. No services were started by preparation.
After building the Mock image:

```powershell
$plan = '.runtime/universal-api/sandbox/091f8e2d6f/plan.json'
python scripts/verify_universal_api_sandbox.py --check --plan $plan
python scripts/verify_universal_api_sandbox.py --run --plan $plan
```

A fresh plan can instead be created after any code changes:

```powershell
python scripts/verify_universal_api_sandbox.py --prepare --suite api --mock-image lakehouse-ctu-ioc-mock-api:api-kpi2
```

The API suite now runs three datasets twice: six DAG runs total. KPI initial run
must use api_flow, produce 28 Silver rows and five Gold tables: summary 13, detail
28, comparison 28, dictionary 11, forecast 11. Require five models/six SQL tests,
all golden/reference comparisons PASS, both education API regressions PASS.
KPI source fidelity is checked against the actual API fixture; forecasts use
chronological WMA. Each second run must take NO_CHANGE with no new worker job,
commit or checkpoint change. Production audit includes KPI and both education
checkpoints as well as production Nessie main. Dashboard import/UI are NOT_TESTED.

Only after reviewing successful report/acceptance/audit:

```powershell
python scripts/verify_universal_api_sandbox.py --cleanup --plan $plan
```

Cleanup removes owned containers/network; dedicated bucket, S3 files and evidence
remain. Full API-KPI sandbox execution is pending the user's run. Code checks:
99 scope/lifecycle/graph/runtime unit tests PASS, 7 local Spark Silver tests PASS,
and no Airflow DAG import errors. No production pipeline or main write was run.


## API-KPI.3 ? UI and owned Superset dashboard (activation pending)

API KPI is the proposed application source owner. Default `KPI_API_ENABLED=false`
keeps the backend profile feature and application write path disabled. No env,
Compose configuration, ownership marker or production table was changed by this
implementation. No application workflow or live dashboard import was executed.

### Policy before activation

Backend and Airflow must agree on `KPI_API_ENABLED=true` and `KPI_SOURCE_OWNER=api`.
Only Universal may trigger the KPI API. Airflow additionally requires exact
endpoint pins: `KPI_API_BUCKET`, `KPI_API_NESSIE_URL`, `KPI_API_WORKER_URL`,
`KPI_API_TRINO_URL` matching S3_BUCKET_NAME, NESSIE_API_URL, DBT_GOLD_WORKER_URL,
TRINO_HTTP_URL respectively. GOLD_TARGET_REF must be main.

Application S3 must contain the separately approved owner marker at
`orchestration/kpi_source_owner.json`, with exactly:

```json
{"dataset":"kpi.cusc","owner":"api","bucket":"<actual application bucket>"}
```

Do not create this marker or enable flags until readiness/schema review. No marker
creation command is supplied in this step. These are application guards, not an
S3/Nessie permission boundary. Drain existing document KPI runs before activation;
manual legacy Spark jobs and other publishers must also be stopped operationally.
Universal rejects KPI document routing before ingestion and rejects document Gold
tasks while API owns KPI. It does not remove legacy scripts or historical data.

The schema check reads both KPI Silver and API quarantine through Trino. Missing
API tables may be created by the processor only after activation; an existing
incompatible document table causes refusal BEFORE API ingestion. There is no
automatic DROP, ALTER, replacement, migration or historical-data deletion. Bring
its exact readiness.json column list back for an explicit preservation/migration
choice. Gold namespace must already exist as required by the shared runtime.

### Read-only readiness first

```powershell
cd D:\lakehouse
python scripts/verify_kpi_api_readiness.py
```

This probes the existing scheduler, uses SELECT only for schema discovery and
checks Superset/worker health. It writes local evidence only under
`.runtime/kpi-dbt/api-kpi3/readiness.json`. BLOCKED is expected while flags or owner
marker are absent. The report preserves incompatible column names/types for
review. Do not treat healthy services alone as permission to activate.

### Dashboard behavior

Dedicated slug: `kpi-cusc-api`. Dedicated deterministic UUIDs namespace all five
Superset datasets, six charts, dashboard and its Trino connection separately from
legacy dashboards. The dashboard includes a DISTINCT indicator count, unit/quarter
summary, indicator detail, period growth, dictionary and WMA forecast tables.
Quarter is single-select, defaults to the latest available quarter, and is required;
unit selection applies across datasets. Dictionary is independent of quarter.
The count never sums repeated indicator rows across periods. Raw values with mixed
units are not averaged into a universal KPI score. Forecast is clearly described
as heuristic and latest-per-indicator, not a validated accuracy promise.

Provisioning runs only after this run's completed API receipt and shared five-table
smoke match. It checks nonempty Gold tables, packages artifacts, imports with
`overwrite=true` by owned UUID and verifies dashboard/dataset/chart identities.
An existing foreign dashboard at the slug is refused. No DELETE, old cleanup
helper or Docker CLI fallback is used. Explicit SUPERSET_ADMIN_USERNAME and
SUPERSET_ADMIN_PASSWORD are required, along with SUPERSET_URL reachable from
Airflow. SUPERSET_KPI_TRINO_URI defaults to
`trino://superset@trino:8080/lakehouse/gold`; review it for the application network.

Backend polling exposes the KPI dashboard URL only after the provisioning XCom
reports imported=true, dashboard_verified=true, matching dataset and slug. UI
hides both embedded and related KPI dashboard links until that run is verified.
A successful Gold phase alone is not reported as a ready dashboard. NO_CHANGE
retains Gold and can retry/repair dashboard provisioning without another dbt build.
A provisioning failure leaves already-valid Gold published; retry the failed task,
not source ingestion, after diagnosis.

### Validation and remaining checks

Local backend tests: 29 PASS. JSX transform/parse: PASS. Six dashboard unit checks
passed in a local AST extraction harness using the actual chart-helper function
source; this is narrower than the full scheduler suite. Python syntax and
whitespace checks passed. Full frontend build hit environment `spawn EPERM`.
Scheduler tests were NOT_RUN: automatic approval review could not complete because
of a service usage limit; no rejected Docker action executed.

Run these pending checks yourself (no business DAG trigger):

```powershell
docker exec -e PYTHONDONTWRITEBYTECODE=1 -e PYTHONPATH=/opt/airflow/spark:/opt/airflow/spark/tests demo-airflow-scheduler python -m unittest test_superset_kpi_api test_kpi_api_orchestration test_universal_api_flow -q
docker exec demo-airflow-scheduler airflow dags list-import-errors
cd D:\lakehouse\frontend
npm run build -- --outDir ../.runtime/kpi-dbt/api-kpi3/frontend-build
cd D:\lakehouse
python scripts/verify_kpi_api_readiness.py
```

Readiness review and an explicit activation configuration are the next step. After
activation, the current app Mock image must include the KPI endpoint; the separate
api-kpi2 sandbox tag alone does not update the application container. Plan that
container/config change separately. UI acceptance then connects the API profile,
runs through api_flow, verifies five Gold outputs and actual Superset chart queries,
and repeats with NO_CHANGE. Browser sessions, permissions, chart data, quarter/unit
filter behavior and forecast presentation remain NOT_TESTED until that live check.

## Dashboard KPI theo nghiệp vụ — cập nhật 2026-11-06

Dashboard `kpi-cusc-api` mang tên **Theo dõi kết quả thực hiện KPI CUSC**.
Phạm vi thay đổi: `superset_kpi_api.py`, `test_superset_kpi_api.py` và tài liệu này.

### Bố cục và cách đọc

- Bốn ô tổng quan nằm cùng hàng: chỉ tiêu được đánh giá, đạt, không đạt và tỷ lệ đạt.
- Hai biểu đồ so sánh phòng ban: tỷ lệ đạt (%) và số chỉ tiêu đạt/không đạt.
- Bảng cần xử lý chỉ lấy kết quả `KHÔNG ĐẠT`, kèm mục tiêu, mức đăng ký,
  kết quả thực tế, nguyên nhân và hành động khắc phục.
- Bảng tra cứu đầy đủ gồm cả các chỉ tiêu chưa đến kỳ đánh giá.
- Lịch sử, WMA và danh mục được đặt sau phần kết quả hiện tại, có chú thích riêng.
- Nhãn trường và tiêu đề dùng tiếng Việt; mã phòng ban có bảng giải thích.
  Nền sáng, navy/teal chủ đạo, xanh lá cho đạt và đỏ cho không đạt.

### Định nghĩa và phạm vi bộ lọc

Các ô tổng quan dùng bảng tổng hợp đã loại `CHƯA ĐẾN KỲ ĐÁNH GIÁ`:

```sql
SUM(tong_chi_tieu_danh_gia)
SUM(so_chi_tieu_dat)
SUM(so_chi_tieu_khong_dat)
100.0 * SUM(so_chi_tieu_dat) / NULLIF(SUM(tong_chi_tieu_danh_gia), 0)
```

Tỷ lệ tổng thể không lấy trung bình tỷ lệ phòng ban. Mẫu số bằng 0 hoặc không có
dữ liệu cho kết quả NULL; không biến thành 0%. Không cộng giá trị thực tế của các
chỉ tiêu khác đơn vị đo. Tăng/giảm chưa tự động được coi là tốt/xấu.

| Bộ lọc | Phạm vi |
| --- | --- |
| Kỳ đánh giá | 4 ô tổng quan, 2 biểu đồ phòng ban, bảng không đạt và bảng kết quả |
| Phòng ban | Toàn bộ 11 biểu đồ/bảng |
| Mã chỉ tiêu | 5 bảng tra cứu; không thay đổi các tổng quan phòng ban |

Kỳ mặc định là kỳ mới nhất có trong Gold, có thể chỉ có một phần phòng ban/chỉ tiêu.
Lịch sử bỏ lọc kỳ để giữ các kỳ đối chiếu; WMA lấy kỳ quan sát gần nhất riêng của
từng chỉ tiêu, hiển thị rõ kỳ quan sát và kỳ dự báo; danh mục không lọc kỳ.
Các ngoại lệ này được ghi ngay trong dashboard. WMA là ước tính theo lịch sử,
không phải cam kết kết quả. Giá trị N/A khác số 0. WMA tăng trưởng bằng 0 có thể
do không đủ lịch sử hợp lệ. Dữ liệu hiện tại là mô phỏng kiểm thử, chưa phải
bộ dữ liệu để đánh giá hiệu suất thực tế.

### Cập nhật Superset và kiểm chứng

Superset 3.1 giữ các liên kết biểu đồ cũ khi import overwrite. Provisioning cập
nhật lại bố cục bằng API dashboard, ánh xạ UUID sang ID thực tế, và cập nhật phạm vi
bộ lọc. Các biểu đồ cũ được bỏ khỏi dashboard nhưng vẫn được giữ trong Superset;
không xóa đối tượng biểu đồ, dashboard hay dữ liệu Gold.

Metadata cột vật lý được refresh khi thiếu cột cần dùng, sau đó cập nhật nhãn
tiếng Việt; giữ các cột khác, bao gồm trường minh chứng. Kiểm tra tên bảng,
schema và kết nối KPI trước khi cập nhật metadata. Toàn bộ bước này không chạy
lại ingestion hay dbt.

Kết quả kiểm chứng trên dịch vụ thực tế:

- 13 kiểm thử dashboard PASS, gồm ánh xạ ID, phạm vi bộ lọc và bảo toàn cột.
- Dashboard ID 3 đã cập nhật và export/readback đủ 5 dataset, đúng 11 biểu đồ.
- 11 truy vấn qua API chart/data thành công; 4 ô tổng quan khớp truy vấn trực tiếp Gold.
- Q4/2026: 1 chỉ tiêu được đánh giá, 1 đạt, 0 không đạt, tỷ lệ 100%; bảng cần xử lý
  rỗng đúng dữ liệu. Lịch sử 28 dòng, WMA và danh mục mỗi bảng 11 dòng.
- Q1/2026 + PM: cả 11 truy vấn thành công; 4 chỉ tiêu được đánh giá, 3 đạt,
  1 không đạt và 75%, khớp Gold; bảng cần xử lý có 1 dòng, bảng kết quả 4 dòng.
- Việc xem ảnh render trong trình duyệt chưa được xác nhận vì browser access host
  không khả dụng và cửa sổ Chrome đang thu nhỏ; cần kiểm tra trực quan lần cuối trên UI (bố cục, chữ, màu và tương tác
  bộ lọc). Các kiểm tra API không thay thế kiểm tra render trình duyệt.

## Tên task dbt trên Graph — 2026-11-06

Universal hiển thị bốn task `dbt_prepare_gold`, `dbt_process_gold`,
`dbt_validate_gold`, `dbt_publish_gold` trong cả `api_flow` và `kpi_flow`.
Chúng lần lượt chuẩn bị môi trường, build models, kiểm tra kết quả và công bố Gold.
Tiền tố dùng để nhận diện vòng đời dbt; các bước Bronze/Silver và dashboard giữ tên
hiện tại. XCom kiểm tra công bố KPI tham chiếu `kpi_flow.dbt_publish_gold`.

Đây là thay đổi task ID cho lượt mới, không thay đổi công thức hay dữ liệu.
Backend/UI vẫn hiểu tên không có tiền tố của lượt lịch sử. Không clear lượt cũ để
kiểm chứng tên mới; dùng lượt mới sau khi kết thúc triển khai. Chuẩn bị plan mới
nếu chạy sandbox, vì plan cũ chứa fingerprint/snapshot task ID cũ.
