# CUSC Analysis Platform — Đặc tả redesign /admin

## 1. Mục tiêu và phạm vi đã chốt
- Concept: **Pastel Blue — Academic Lakehouse**, thay thế Lavender Data Workspace về màu sắc, giữ bố cục Data Workspace.
- Portal Data Lakehouse dữ liệu giáo dục; người dùng chính là quản trị viên.
- Giữ nguyên năm module: Báo cáo tổng hợp, Dữ liệu Pipeline, Lịch sử Branch/Merge, Lịch sử Upload, Quản lý người dùng. Giữ nguyên quyền truy cập, route, hợp đồng API, nghiệp vụ, xác thực và dữ liệu thật.
- Desktop-first, responsive; tiếng Việt nhất quán, thuật ngữ Bronze/Silver/Gold, Admin/User, Nessie, Airflow, Superset giữ nguyên.
- Không thêm trang tổng quan KPI, điều phối DAG, global search, số liệu giả, chức năng export hoặc health check khi chưa xác minh API và được duyệt.
- Ưu tiên bảng và dashboard hơn các card trang trí; không thêm biểu đồ không phục vụ nghiệp vụ.

## 2. Tài liệu tham chiếu và thứ tự ưu tiên
1. Nghiệp vụ, schema và API thực sự có trong repository; nếu mâu thuẫn với đặc tả, ghi nhận và đề xuất xử lý trước khi đổi nghiệp vụ.
2. Đặc tả này và AGENTS_UI_RULES.md cho quyết định thiết kế.
3. assets/ctu-logo.png: logo Đại học Cần Thơ do người dùng cung cấp, nguồn bảng màu. Giữ nguyên tỷ lệ, màu và nội dung; giữ chữ/nhận diện CUSC Analysis Platform. Không tự thay logo CUSC hiện hữu bằng logo CTU; logo CTU là nguồn màu và chỉ dùng trong thương hiệu nếu được phép.
4. assets/pipeline-layout-reference.png: mockup Lavender cũ, chỉ tham chiếu bố cục, khoảng trắng, phân cấp chữ. **Không sao chép màu tím, logo giả, tên bảng/cột minh họa, nút tải xuống hay các chức năng chưa được xác minh trong ảnh.**
5. Video cảm hứng: https://cdn.dribbble.com/userupload/18139113/file/original-db99aec841a779164a2aa6784b91ef9b.mp4 — chưa xem trực tiếp được; dựa vào mô tả của người dùng: nhẹ, thoáng, sidebar trắng, icon nét mảnh, viền mềm và chuyển động ngắn.

## 3. Design system
Màu chủ đạo của logo trích từ ảnh: xanh #017BC1, navy #273E87, vàng #FBF013, đỏ #EA3137. Màu giao diện đề xuất là các biến thể dịu hơn, không chỉnh sửa logo.

| Token | Hex | Vai trò |
|---|---|---|
| primary | #176AA5 | CTA, liên kết, focus |
| primary-hover | #125888 | Hover CTA |
| on-primary | #FFFFFF | Chữ trên CTA |
| brand-navy | #273E87 | Tiêu đề, thương hiệu |
| primary-soft | #DCEBFA | Nền icon, điểm nhấn nhẹ |
| primary-selected | #E8F1FC | Menu, tab, dòng được chọn |
| canvas | #F4F7FB | Nền workspace |
| surface | #FFFFFF | Sidebar, panel, bảng |
| surface-subtle | #F8FAFC | Nền hover, header bảng |
| border | #DFE6EF | Viền, divider |
| text | #1E293B | Nội dung chính |
| text-muted | #64748B | Mô tả, metadata |
| success-bg / fg | #E4F4EB / #23704D | Thành công |
| warning-bg / fg | #FFF5D6 / #8A6217 | Đang xử lý / cảnh báo theo ngữ nghĩa |
| danger-bg / fg | #FDE8E8 / #B23838 | Lỗi / thao tác nguy hiểm |
| neutral-bg / fg | #EEF2F6 / #475569 | Vô hiệu, chưa có dữ liệu |
| bronze-bg / fg | #F7EADF / #9A6038 | Tầng Bronze |
| silver-bg / fg | #EAF0F7 / #526D87 | Tầng Silver |
| gold-bg / fg | #FFF5D6 / #94701A | Tầng Gold |

- Tái sử dụng theme/token hiện có hoặc tạo token tập trung; không hardcode màu rải rác. Không giữ màu tím cũ làm accent. Màu semantic không dùng cho trang trí. Màu Gold foreground nên dùng icon/nhãn lớn hoặc điều chỉnh đậm hơn nếu không đạt tương phản chữ nhỏ.
- Font: ưu tiên Be Vietnam Pro hoặc Inter có hỗ trợ tiếng Việt; giữ font sẵn có nếu đáp ứng tốt; không bắt buộc thêm CDN/font ngoài.
- Body 14px, metadata 12–13px, tiêu đề trang 24–28px semibold; line-height thoáng. ID/hash dùng monospace khi hữu ích.
- Spacing 4/8/12/16/24/32px; padding workspace 24px desktop, 16px màn nhỏ; radius 8–12px; shadow rất nhẹ, không glassmorphism, không gradient đậm.
- Sidebar mở 232px, thu gọn 64px; topbar 56–64px. Dòng bảng khoảng 44–48px, sticky header khi phù hợp.
- Icon outline 18–20px, dùng thư viện sẵn có; Lucide là gợi ý nếu phù hợp stack. Transition 150–220ms, hỗ trợ prefers-reduced-motion. Focus nhìn thấy rõ; không dùng màu làm dấu hiệu duy nhất. Kiểm tra WCAG AA tương phản chữ thường >=4.5:1, chữ lớn >=3:1; các control cần đường biên/focus đủ rõ.

## 4. App shell /admin
```text
┌──────────────────┬─────────────────────────────────────────────┐
│ Logo CUSC    [«] │ [toggle] Admin / Tên trang      [tiện ích]   │
│                  ├─────────────────────────────────────────────┤
│ Báo cáo tổng hợp │ Tiêu đề trang                [CTA nếu có]   │
│ Dữ liệu Pipeline │ Mô tả ngắn                                   │
│ Branch/Merge     │                                               │
│ Lịch sử Upload   │ Nội dung chính theo module                    │
│ Người dùng       │ (bảng, iframe, explorer hoặc detail drawer)   │
│                  │                                               │
│ [admin ▾]        │                                               │
└──────────────────┴─────────────────────────────────────────────┘
```
- Sidebar trắng, mục active nền primary-selected, icon và chữ primary. Có toggle rõ ràng, tooltip khi collapsed, lưu trạng thái local theo cơ chế hiện có; không lưu token hoặc dữ liệu nhạy cảm.
- Tài khoản dưới sidebar, giữ thao tác đăng xuất hiện hữu; breadcrumb không lặp tiêu đề vô ích. Không thêm search toàn hệ thống hay chuông giả.
- Khi màn hẹp, sidebar thành drawer có nút đóng, focus trap/ESC, trả focus về trigger. Bảng cuộn ngang trong panel; không tràn cả trang. Các bộ lọc có thể wrap. Đề xuất breakpoint 1024px/768px, điều chỉnh theo framework và kiểm thử thực tế.
- Duy trì đường dẫn trực tiếp, back/forward, active nav và route guard. Tận dụng layout sẵn có.

## 5. Báo cáo tổng hợp
- Trang ưu tiên diện tích cho Superset iframe/embedded dashboard, không bọc trong nhiều lớp card. Header gọn: tên trang, nút mở trong Superset; chế độ mở rộng nếu khả thi phía UI.
- Giữ cơ chế nhúng, URL và xác thực hiện hữu. Không thay guest token, CSP, cấu hình bảo mật hoặc vượt quyền. Không tự tạo KPI ngoài Superset.
- Khung nhúng lấp đầy vùng làm việc khả dụng; không ép chiều cao cố định thấp. Xử lý lỗi nhúng theo khả năng phát hiện thực tế, không coi iframe load là bằng chứng dashboard đã thành công. Không có dashboard: thông báo cấu hình thiếu nếu xác định được. Nút mở ngoài chỉ khi URL hợp lệ có sẵn.

## 6. Dữ liệu Pipeline — ưu tiên 1
Data Explorer thay cho 3 card lớn. Không điều phối DAG tại đây.
```text
Dữ liệu Pipeline                              [Mở Airflow]*
Khám phá dữ liệu theo tầng Lakehouse
[ Bronze ] [ Silver • ] [ Gold ]
┌───────────────────────┬───────────────────────────────────────┐
│ Danh mục dữ liệu [«]  │ Silver / <dataset thật>                │
│ [Tìm bảng...]         │ <tên bảng>          [Tải lại] [Mở rộng]│
│ ▾ namespace (nếu có)  │ [Xem trước] [Cấu trúc bảng]*           │
│   Bảng được chọn      │ [Tìm/Lọc]*                             │
│   ...                 │ ┌──────┬──────┬──────┬───────────┐     │
│                       │ │ Cột thật và giá trị từ API    │     │
│                       │ └──────┴──────┴──────┴───────────┘     │
│                       │ [Phân trang nếu hỗ trợ]               │
└───────────────────────┴───────────────────────────────────────┘
```
- Tab tầng nằm ngang, màu tầng nhận diện nhỏ, trạng thái chọn bằng nền primary-selected/underline; không thể hiện trạng thái chạy DAG dựa trên sự tồn tại của bảng.
- Bronze: file/dataset thô, Silver: dữ liệu đã chuẩn hóa, Gold: dataset báo cáo. Hiển thị đúng loại tài nguyên API cung cấp. Không tự giả định namespace, tên bảng hoặc schema. `kpi_cusc_master` xuất hiện trong giao diện cũ, phải kiểm tra nguồn thật trước khi dùng.
- Danh mục 240–280px, thu gọn độc lập; chọn tầng -> tải danh mục -> chọn dataset -> tải preview; không tự gọi truy vấn toàn bảng. Tìm kiếm danh mục phía client chỉ nếu danh sách đã tải đầy đủ, nếu không phải có API phù hợp hoặc ghi rõ phạm vi.
- Giữ tên tầng, đối tượng đã chọn rõ ở breadcrumb. Khi đổi tầng, bỏ lựa chọn không còn hợp lệ; hủy/bỏ qua phản hồi cũ để tránh hiển thị dữ liệu sai tầng. Nếu API hỗ trợ deep-link, tận dụng route/query params theo convention.
- Preview hiển thị tên cột và dữ liệu thật; null khác chuỗi rỗng/0; bảng rộng cuộn ngang, header sticky; giá trị dài truncate có cách xem đầy đủ, không làm lộ dữ liệu ngoài quyền. Không dùng dữ liệu giáo dục thật trong fixture hoặc screenshot công khai.
- Cấu trúc bảng*, lọc/tìm trong bảng*, phân trang server*, link Airflow* chỉ bật nếu có API/URL thật; không lọc một trang rồi gọi là tìm toàn bộ. Không tự thêm export, count, storage, thời điểm chạy.
- Chưa chọn bảng: hướng dẫn chọn dataset; danh mục rỗng: thông báo chưa có dữ liệu ở tầng đó; preview rỗng: bảng không có bản ghi; lỗi: thử lại đúng request. Không trộn skeleton loading với empty state như mockup cũ.

## 7. Lịch sử Branch/Merge
- Header gọn; bảng theo thời gian là mặc định. Filter nhánh, thời gian hoặc tìm hash/message chỉ khi dữ liệu có và phạm vi tìm kiếm được xác định.
- Cột đề xuất: thời gian, nhánh, commit hash rút gọn, message, tác giả, loại sự kiện; **chỉ hiển thị trường có thật trong API Nessie hiện dùng**. Không suy diễn merge từ message hoặc gắn nhánh hiện tại lên mọi commit nếu thiếu quan hệ.
- Click dòng mở drawer chi tiết, có copy full hash nếu API cung cấp. Timeline/graph là tùy chọn sau khi xác minh parent/reference/merge metadata; bảng vẫn là phương án an toàn.
- Read-only, không thêm create branch, merge, rollback.

## 8. Lịch sử Upload
- Bảng ưu tiên quét nhanh: tên file, thời điểm, người upload, trạng thái, thao tác xem chi tiết nếu các trường tồn tại. Không tự tạo trạng thái hoặc map trạng thái không rõ ngữ nghĩa thành thành công.
- Filter theo status, thời gian, tên file nếu hỗ trợ. Lỗi dùng màu đỏ nhẹ kèm icon/chữ; đang xử lý dùng màu phù hợp; thành công xanh lá; unknown trung tính.
- Drawer chi tiết lỗi chỉ hiển thị thông tin được phép, không phơi stack trace, secret, đường dẫn nội bộ hoặc dữ liệu nhạy cảm. Không tự thêm retry/reupload.

## 9. Quản lý người dùng — ưu tiên 2
```text
Quản lý người dùng                              [+ Tạo tài khoản]
Quản lý tài khoản và quyền truy cập hệ thống
┌───────────────────────────────────────────────────────────────┐
│ [Tìm tài khoản...] [Vai trò ▾] [Trạng thái ▾]                 │
│ Tài khoản              Vai trò       Trạng thái       Thao tác│
│ <username thật>        Admin/User    <trạng thái>         […] │
│ ...                                                           │
│ [Phân trang nếu hỗ trợ]                                       │
└───────────────────────────────────────────────────────────────┘
```
- Table-first; không thêm KPI số lượng tài khoản nếu chưa có số liệu toàn bộ. Cột theo response thật; Admin dùng nhãn xanh navy, User trung tính. Trạng thái hoạt động/vô hiệu ghi chữ rõ ràng. Menu dấu ba chấm chứa đổi vai trò, bật/tắt, xóa tùy quyền và trạng thái.
- Tạo tài khoản: drawer phải (gợi ý 400–440px, màn nhỏ full width); form chỉ dùng trường API hiện hữu, label và validation rõ, mặc định User nếu nghiệp vụ cho phép. Không tự thêm email/password nếu luồng hiện tại khác. Không log mật khẩu.
- Đổi vai trò: hiển thị username và vai trò hiện tại -> vai trò mới, giải thích tác động dựa trên quyền thật, yêu cầu xác nhận trước khi gửi. Bật/tắt: xác nhận với đối tượng và trạng thái mới, nêu ảnh hưởng đã xác minh.
- Xóa: dialog cảnh báo, tên tài khoản, mô tả tác động đúng nghiệp vụ; yêu cầu nhập đúng username trước khi bật nút xóa (UX). Hủy là hành động an toàn mặc định. Không khẳng định xóa vĩnh viễn nếu backend dùng soft delete. Sau thành công tải lại danh sách/đồng bộ state.
- Đề xuất backend ngăn tự xóa/vô hiệu, hạ quyền Admin cuối cùng nếu nghiệp vụ yêu cầu; xác minh guard hiện tại. UI không thay thế authorization server; nếu thiếu guard, báo lỗ hổng/đề xuất riêng, không tự đổi backend ngoài phạm vi.

## 10. Trạng thái chung
| Trạng thái | Hành vi |
|---|---|
| Loading | Skeleton đúng kích thước; aria-busy; giữ layout; không biểu diễn số giả |
| Empty | Icon trung tính, mô tả đúng ngữ cảnh, CTA hợp lệ nếu có; phân biệt không khớp filter |
| Error | Hiện lỗi khu vực bị ảnh hưởng, thử lại, xử lý 401/403 theo auth sẵn có; không giả thành công |
| Success | Toast sau phản hồi xác nhận; cập nhật state thật; không dùng thông báo thành công trước server |
| Pending mutation | Disable nút gửi, spinner, chống double submit; giữ form nếu thất bại |
| Confirmation | Modal có title, username/đối tượng, hậu quả, nút Hủy/Xác nhận; destructive màu đỏ; ESC/focus trap |

## 11. Kiểm kê API và giới hạn
Codex phải lập bảng bằng chứng từ source: module, route/component, endpoint/method, request/response field thực tế, auth, pagination/filter, trạng thái, vị trí file. Phân loại: có sẵn; có thể làm UI-only; thiếu API; chưa xác minh.

| Hạng mục có thể thiếu | Điều kiện để triển khai |
|---|---|
| Dataset search / schema | danh mục đầy đủ hoặc search endpoint; metadata cột/type |
| Preview filters/pagination | query params hoặc endpoint có semantics rõ ràng, giới hạn dữ liệu |
| Nessie graph | commit hash, parent/reference/merge metadata |
| Upload filters/detail | trạng thái, timestamp, uploader, thông tin lỗi được phép |
| User filters | danh sách đầy đủ hoặc filter/pagination server |
| User safety guard | authorization/validation backend |
| External link | URL Airflow/Superset được cấu hình và kiểm tra quyền |
| KPI/health/global search | API thống kê, health check, index/search và quyền; không thuộc scope hiện tại |

## 12. Acceptance criteria
- Năm module hoạt động như trước, không đổi API/route/auth ngoài yêu cầu; không tạo data thật giả hoặc UI action vô tác dụng.
- Palette blue/navy nhất quán; CUSC hiện diện, giữ logo gốc đúng tỷ lệ; không còn accent lavender cũ trong shell admin.
- Sidebar collapse, tooltip, lưu preference; drawer mobile, keyboard/focus/reduced motion; desktop bảng/Superset được ưu tiên.
- Pipeline điều hướng tầng và preview đúng dữ liệu, xử lý stale responses/loading/empty/error; không có DAG controls.
- User CRUD theo chức năng hiện hữu, xác nhận đổi quyền/bật tắt/xóa, không double submit; thông báo theo API.
- Test các kích thước gợi ý 1440x900, 1280x800, 1024px, 768px, 390px. Không overflow toàn trang; bảng cuộn nội bộ. Kiểm tra contrast, tiếng Việt, keyboard, route guard, lỗi API và thao tác CRUD trên môi trường test với fixture an toàn.
- Chạy lint/typecheck/build/test phù hợp repository; ghi lệnh và kết quả thực tế, lỗi có sẵn, blocker và phần chưa kiểm thử; không tuyên bố đã test nếu chưa chạy.
