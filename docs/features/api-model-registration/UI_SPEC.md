# UI specification — Pastel Blue Academic Lakehouse

Dùng shell, shared components và logo CUSC hiện tại. Logo CTU là tham chiếu màu sắc, không tự thay thương hiệu. Ảnh admin-layout-reference.png là mockup Lavender của layout Pipeline trước đây, chỉ tham chiếu bố cục, không lấy màu tím hay tên bảng trong ảnh làm dữ liệu thật. Không có ảnh mockup riêng module này; wireframe text dưới đây là đặc tả.

## Tokens
Primary #176AA5; hover #125888; Navy #273E87; Pastel #DCEBFA; Active #E8F1FC; Canvas #F4F7FB; Surface #FFFFFF; Border #DFE6EF; Text #1E293B; Secondary #64748B; Success bg #E4F4EB / fg #23704D; Warning bg #FFF5D6 / fg #94701A; Error bg #FDE8E8 / fg #B23838. Dùng theme/token sẵn có; không hardcode rải rác. Inter hoặc Be Vietnam Pro theo project, icon nét mảnh, radius 8–12px, padding 24px, header 56–64px, rows 44–48px, transition 150–220ms. Ít shadow, không gradient không cần thiết. Chữ tiếng Việt rõ, giữ tên kỹ thuật.

## Wireframe desktop (fixture)
```text
┌ Sidebar CUSC ──────┬ Admin / Tích hợp dữ liệu / Mô hình API ──────────────┐
│ Báo cáo            │ Mô hình API                       [+ Đăng ký mô hình]│
│ Pipeline           │ [Tìm kiếm] [Trạng thái] [Tầng] [Làm mới]             │
│ Nguồn API          │ Model | Dataset | Đang dùng | Mới nhất | Tầng | ⋯   │
│ Mô hình API (active)│ CTDMH | ctdmh   | v1.0.0    | v1.1.0   | Silver | ⋯ │
│ Branch/Merge       │                  Đang dùng     Nháp                 │
│ Upload             │ [Phân trang]                                       │
│ Người dùng         │                                                     │
│ admin / Collapse   │                                                     │
└────────────────────┴─────────────────────────────────────────────────────┘
```
Chi tiết model: header CTDMH + Tạo phiên bản; tabs Phiên bản | Nguồn sử dụng | Lịch sử kiểm thử | Cấu hình kỹ thuật. Bảng phiên bản với lifecycle/test/usage riêng.

```text
Wizard / CTDMH                                      [Nháp]
Kết nối → Mẫu JSON → Schema & Mapping → Xử lý → Chạy thử → Phát hành
┌──────────────────────────────────────────────────────────────┐
│ Kết nối: Form nguồn/xác thực/phân trang | Checklist kết nối   │
│ Mẫu: JSON viewer                        | Record path, cảnh báo│
│ Mapping: [Tìm trường] [Chưa xác nhận] [JSON Schema]           │
│ Dùng | Nguồn | Mẫu | Kiểu nguồn | Cột đích | Kiểu đích | XN  │
│ ✓ | F_MAMH | CT101 | string | ma_mon_hoc | string | ✓       │
│ ✓ | record_id | 1001 | integer | record_id | integer | ?     │
│ Khóa: ( ) Chưa xác định  ( ) Ứng viên khóa                   │
│ Drawer theo trường: required, nullable, transform nếu có    │
│ Xử lý: API → Bronze → Silver → Gold                         │
│ Tầng | Bảng/đích dự kiến | Cấu hình thiếu | Cảnh báo          │
└──────────────────────────────────────────────────────────────┘
[Quay lại]                             [Lưu bản nháp] [Tiếp tục]
```
```text
So sánh schema CTDMH                     [Lấy mẫu lại]
[v1.0.0 đang dùng]  ↔  [Mẫu API mới]
Cảnh báo: chưa thay đổi production         [Chỉ trường thay đổi]
Trường       | Hiện tại | Quan sát mới | Hướng xử lý
F_TENMHVN    | string   | Không thấy   | [Lấy thêm mẫu ▾]
record_id    | integer  | string       | [Thử chuyển kiểu ▾]
F_TENMHE     | —        | string       | [Thêm mapping ▾]
[Quay lại]                             [Tạo phiên bản nháp]
```
```text
Kết quả chạy thử CTDMH / v1.1.0             [Chạy lại]
Kiểm thử lỗi — fixture, không ghi production
Bản ghi kiểm thử 5 | Hợp lệ 4 | Lỗi 1 (chỉ fixture)
[Kiểm tra] [Dữ liệu đầu ra] [Nhật ký]
✓ Kết nối     ✓ Schema    × Chuyển kiểu    — Đích chưa chạy
record_id: MH-1005 không chuyển thành integer
[Quay lại cấu hình trường]
[Quay lại] [Lưu bản nháp] [Phát hành — disabled]
```
Review phát hành: thông tin version/đích, checklist, ghi chú, nút Phát hành hoặc Gửi duyệt. Dialog áp dụng version: cũ → mới, nguồn, đích, cảnh báo job, Hủy / Áp dụng phiên bản. Sync ở trang nguồn.

## Responsive và accessibility
>=1280 sidebar đầy đủ, bảng rộng, panel cạnh nhau; 1024–1279 rail collapse/drawer; 768–1023 panel xếp dọc, bảng cuộn riêng; dưới 768 sidebar drawer, stepper rút gọn, mapping/diff card theo trường, footer dễ tiếp cận. Không tràn ngang toàn trang. Keyboard navigation, label, focus rõ, tooltip icon-only, dialog focus trap/return, contrast và reduced motion. Một CTA chính mỗi màn. Nút disabled có lý do dễ hiểu. Dùng text/icon ngoài màu.
