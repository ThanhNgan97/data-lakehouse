# Đặc tả tính năng Mô hình API — CUSC Analysis Platform

## Mục tiêu và phạm vi
Admin tự đăng ký nguồn API, cấu hình schema/mapping, kiểm thử, phát hành và cập nhật phiên bản từ UI. Tích hợp thực tế với backend và Airflow, không chỉ dựng UI. Hiện theo mô tả nghiệp vụ: lưu nguồn, gắn dataset_id và model_version có sẵn, Sync qua Airflow, nạp thô Bronze không model; model YAML và JSON Schema trong Git; Silver/Gold cần cấu hình xử lý. Mọi nhận định phải kiểm chứng trong repo. Chưa xác nhận contract hoặc endpoint cụ thể.

## Điều hướng
Giữ shell admin hiện tại, sidebar trắng collapse 232/64px (ưu tiên kích thước hiện hữu), nhóm Phân tích dữ liệu (Báo cáo, Pipeline), Tích hợp dữ liệu (Nguồn API, Mô hình API, Branch/Merge, Upload), Hệ thống (Người dùng). Đặt Mô hình API cạnh Nguồn API, không tạo route trùng. Chi tiết nguồn hiển thị dataset_id, model/version đang gắn, trạng thái, Xem mô hình, Kiểm tra schema mới, Đăng ký mô hình hoặc Áp dụng phiên bản. Sync vẫn ở trang nguồn.

## Hai hành trình
A: Khai báo/chọn nguồn → kết nối → lấy mẫu JSON → xác nhận đường dẫn bản ghi → schema/mapping → phạm vi xử lý → lưu nháp → chạy thử → sửa lỗi nếu có → duyệt nếu áp dụng → phát hành → áp dụng phiên bản cho nguồn → Sync. Có nhánh rút gọn nạp thô Bronze không model; không ép khóa hay mapping không cần thiết.
B: Nguồn đang dùng phiên bản cũ → lấy mẫu mới → schema diff → chọn hướng xử lý → tạo bản nháp sao chép phiên bản cũ → chỉnh sửa → kiểm thử → duyệt/phát hành → xác nhận chuyển phiên bản → Sync. Không tự ghi đè model đang dùng. Nếu lỗi, giữ phiên bản nguồn hiện tại; không khẳng định dữ liệu cũ vẫn tương thích với API đã thay đổi.

## Màn danh sách và chi tiết
Table-first; tìm theo tên/dataset, lọc trạng thái, tầng nếu có, làm mới; cột mô hình/dataset, phiên bản đang dùng, phiên bản mới nhất, trạng thái, tầng, menu. Nếu nhiều nguồn dùng nhiều phiên bản, hiển thị danh sách hoặc tổng hợp có drill-down, không đánh đồng. Chi tiết có tab Phiên bản, Nguồn sử dụng, Lịch sử kiểm thử, Cấu hình kỹ thuật (YAML/JSON Schema chỉ đọc nếu được cung cấp). Phiên bản đã phát hành bất biến. Menu xem, chỉnh nháp, tạo phiên bản, so sánh, xem nguồn.

## Wizard toàn trang — sáu bước
Stepper ngang, thanh thao tác cuối trang: Quay lại, Lưu bản nháp, Tiếp tục; bước cuối có Chạy thử/Gửi duyệt/Phát hành tùy ngữ cảnh. Cho lưu nháp chưa đầy đủ, cảnh báo rời trang khi chưa lưu; sửa cấu hình ảnh hưởng kiểm thử phải làm mất hiệu lực kết quả cũ.

1. Kết nối: chọn nguồn cũ hoặc khai báo nguồn mới theo contract hiện có; endpoint, xác thực, phân trang; kiểm tra kết nối, response, phân trang. Không giả định GET hoặc Bearer là lựa chọn duy nhất. Không hiện secret đã lưu. Không báo đạt trước khi server xác nhận.
2. Mẫu JSON: viewer có expand/collapse, panel đường dẫn bản ghi, số bản ghi/trường thực tế, lấy mẫu lại; nếu nhiều mảng thì admin chọn, không mặc định mảng đầu. Giới hạn mẫu và che dữ liệu nhạy cảm phía server. Mảng rỗng không đủ suy ra schema. Ghi rõ mẫu không đại diện toàn bộ nguồn.
3. Schema & Mapping: editable table cột Sử dụng | Trường nguồn/path | Giá trị mẫu đã che | Kiểu quan sát | Cột đích | Kiểu đích | Xác nhận/lỗi | Chi tiết. Tìm/lọc trường chưa xác nhận. Drawer cho required, nullable, quy tắc chuyển kiểu/xử lý thiếu nếu contract hỗ trợ. Xem JSON Schema/YAML sinh ra. Phân biệt quan sát, đề xuất, xác nhận. Không suy required, khóa duy nhất, incremental từ tên hoặc ít mẫu; null/mixed type cần xác nhận, không tự mặc định string. Bỏ mapping không xóa trường khỏi schema nguồn. Kiểm tra tên đích trùng, kiểu, ràng buộc và khóa. Chỉ sinh artifact đúng contract hiện tại.
4. Phạm vi xử lý: minh họa API → Bronze → Silver → Gold; chọn tầng cao nhất. Bronze nạp thô không cần khóa nghiệp vụ. Silver yêu cầu mapping và cấu hình chế độ thực tế; chỉ bắt buộc khóa khi chế độ cần (vd upsert), không áp đặt cho append/snapshot. Gold chỉ liệt kê mẫu tương thích, không cho nhập bảng tùy ý; nếu không có mẫu, giải thích và cho chọn Bronze/Silver. Bảng tầng, đích lưu trữ thực tế, cấu hình có/thiếu, cảnh báo. Không hardcode bảng đích.
5. Chạy thử: cô lập validation/transform trên mẫu hoặc staging, không ghi production. Hiển thị kiểm tra kết nối, phân trang, schema, nullable/required, mapping, chuyển kiểu, khóa (nếu áp dụng), đầu ra, tương thích; tab Kiểm tra / Dữ liệu đầu ra / Nhật ký đã làm sạch; lỗi liên kết về trường/bước. Số liệu từ kết quả thật, không tiến độ giả. Gắn kết quả với revision chính xác; sửa nháp thì vô hiệu hóa. Chỉ đạt trong phạm vi test, không khẳng định toàn bộ production hợp lệ.
6. Review: model, dataset, phiên bản hiện tại/mới, schema/mapping, tầng, đích, điều kiện thiếu, kết quả kiểm thử đúng revision, ảnh hưởng và ghi chú. Chặn phát hành nếu lỗi bắt buộc. Nếu có quy trình duyệt: gửi duyệt, người có quyền duyệt/từ chối có lý do, trả nháp; nếu không, xác nhận trực tiếp bởi người có quyền. Không tự thêm role Reviewer. Phát hành không tự áp dụng hoặc Sync.

## Schema Evolution
Bảng diff: Trường | Schema hiện tại | Quan sát mới | Khác biệt | Hướng xử lý. Lọc tất cả/chỉ thay đổi/thêm/thiếu/đổi kiểu/ràng buộc nếu hỗ trợ. Trường mới: thêm mapping hoặc bỏ qua. Thiếu: lấy thêm mẫu, xác nhận optional/null hoặc bỏ mapping; không suy trường đã bị xóa. Đổi kiểu: thử chuyển về kiểu cũ hoặc đổi đích nếu hỗ trợ; kiểm tra ảnh hưởng migration. Khóa/incremental thay đổi phải xác nhận lại, tránh trùng/bỏ sót. Sao chép cấu hình không đổi vào nháp. Không tự xóa cột production. Cho lưu nháp còn vấn đề, nhưng chặn publish nếu chưa xử lý điều kiện bắt buộc.

## Vòng đời và thao tác
Tách lifecycle (nháp, chờ duyệt nếu có, đã phát hành), test (chưa chạy, đang chạy, lỗi, đạt, hết hiệu lực) và usage (nguồn đang tham chiếu hay không). Màu kèm chữ/icon; có thể có bản phát hành đang dùng đồng thời bản nháp lỗi.
- Lưu bản nháp: không ảnh hưởng production.
- Chạy thử: không ghi production.
- Gửi duyệt: không tự phát hành.
- Phát hành: tạo version bất biến, chỉ báo thành công khi pipeline có thể truy cập artifact; không tự đổi nguồn.
- Áp dụng phiên bản: xác nhận nguồn, version cũ/mới, tầng, bảng đích, tương thích và job đang chạy. Chỉ áp dụng bản phát hành phù hợp; kiểm tra quyền, concurrency. Sau thành công: “Đã áp dụng phiên bản. Dữ liệu chưa được đồng bộ.”
- Sync: dùng Airflow hiện tại, xác nhận dataset/version/tầng. Phân biệt đã gửi yêu cầu, đang chạy, thành công, thất bại. Kiểm tra cơ chế pin phiên bản theo run, không để đổi version ảnh hưởng job đang chạy.

## Trạng thái UX
Loading skeleton giữ layout; khóa thao tác trùng khi request đang chạy. Empty model: Đăng ký mô hình đầu tiên. Empty mẫu: Kiểm tra đường dẫn / Lấy mẫu lại. Sai xác thực: Cập nhật xác thực / Thử lại, chỉ hiện 401/403 nếu có thật. Phân trang lỗi: Chỉnh cấu hình / Kiểm thử lại, không báo đạt khi lấy thiếu. Kiểu không rõ: Chọn thủ công / Lấy thêm mẫu. Drift: Xem khác biệt / Tạo bản nháp, không đổi production. Thiếu khóa: Bronze hoặc cấu hình khóa. Không có Gold: giải thích thiếu điều kiện. Timeout, lỗi mapping, lỗi publish, xung đột revision: thông báo nguyên nhân an toàn, giữ nháp, cho sửa/thử lại. Toast chỉ sau xác nhận backend. Không stack trace/secret.

## Backend cần audit/bổ sung
Hiện có theo mô tả: lưu nguồn, dataset, model_version có sẵn, Sync, Bronze raw. Cần kiểm tra: đọc registry từ Git, danh sách version/nguồn, cập nhật nguồn đã có, khả năng Silver/Gold. Chức năng mới dự kiến: preview/connection, schema inference/diff, nháp/revision, mapping validation, catalog mẫu Gold, test runner cô lập, publish, approval nếu có, audit trail. Drift tự động là mở rộng, không mặc định phạm vi.
Giữ Git làm nguồn cấu hình phát hành nếu phù hợp. Portal → Draft Store → Validation/Test → Publish → Git Registry → Airflow. Đây là hướng đề xuất, không ép tạo service/database mới. Không tạo hai nguồn production độc lập. Kiểm tra contract YAML/JSON Schema, cơ chế commit/PR/CI, khả năng pipeline đọc bản phát hành, atomicity/idempotency, lỗi giữa Git và DB, audit người tạo/duyệt/thời gian/revision. Không migration production hoặc sửa DAG tùy ý. Bảo toàn dữ liệu cũ.

## Security
Tuân thủ auth/authz backend. Credential quản lý riêng, không plaintext secret đã lưu trong response, preview, log, artifact hoặc commit. Redaction server-side cả header, query, payload, error; dữ liệu giáo dục nhạy cảm cần quyền truy cập và che phù hợp. SSRF: chính sách hostname/mạng/redirect theo môi trường được phép; tránh endpoint nội bộ ngoài phạm vi, kiểm tra DNS và redirect, giới hạn timeout/size/pages/sample/rate. Không thực hiện request có tác dụng thay đổi nguồn nếu chưa được hỗ trợ và phê duyệt. Audit thao tác nhạy cảm. Không test trên production hoặc push/phát hành thật khi chưa được phép.

## Nghiệm thu
Hai journey chạy thực tế trong môi trường test được phép; không mock/hardcode production; hỗ trợ Bronze không khóa và Gold chỉ mẫu hợp lệ; kiểm thử cô lập, revision invalidation, version bất biến, publish/apply/Sync độc lập; không lộ credential; backend kiểm tra quyền; lỗi và xung đột không làm sai binding; regression admin/pipeline; UI responsive và accessible. Nếu chưa có hạ tầng test hoặc API cần thiết, ghi rõ blocked, không báo hoàn thành giả.
