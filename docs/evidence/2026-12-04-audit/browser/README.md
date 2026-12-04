# Nghiệm thu trình duyệt — 04/12/2026

Trang thật: https://thht27.dangpham.id.vn. Backend dữ liệu mẫu `50d5446`; frontend ứng dụng `cd16ec8` (các commit sau chỉ tài liệu). Không chạy bằng UI fixture. Đăng ký và học phí là dữ liệu demo; ba tên hiển thị được cập nhật theo yêu cầu nhóm.

## Kết quả quan sát

- Catalog đúng 3 sinh viên: Phạm Hải Đăng (SV001), Nguyễn Việt Hùng (SV002), Phạm Minh Đức (SV003). 12 dòng CSV = 3 sinh viên × 4 học phần.
- Message Queue run `d280d9627dfcfb70`: 12 tiếp nhận, 12 xác nhận publish, 12 xử lý, CSDL Finance 12/12 event đúng một hóa đơn. JSON đính kèm xuất từ nút tải trên web; bỏ trường danh sách các run khác, giữ nguyên bằng chứng của run này.
- Pub/Sub run `f072ab274d501e27`: 6 sự kiện, cả Finance/Notification/Analytics/Audit đều 6/6, tổng 24 lượt xử lý.
- Trước cập nhật tên: đăng ký run `1780bb2ec0d2cbec` có đủ 4 subscriber; hủy run `429a54f4d0be5092` chỉ ba subscriber gốc, Audit 0/0. Phát hiện Finance/Analytics từng suy diễn trạng thái từ riêng lần hủy; đã sửa thành hoạt động/biến động theo lần thử và bổ sung regression test.
- Sau điều hướng sang Bằng chứng vẫn giữ run `d280d9627dfcfb70`. Đã thử tạm dừng/tiếp tục, tải JSON, xem event ID, lọc log theo event/trạng thái; tab dùng mũi tên và End.
- Desktop 1366 px; mobile 390 px; cả 4 trang kiểm tra ở 320 px không tràn ngang toàn trang. Sơ đồ và bảng rộng có vùng cuộn riêng. Đã sửa nút chuyển trang để xuống dòng ở màn hình hẹp.
- Chế độ trình chiếu ở desktop không tràn ngang. Console không có lỗi trong phiên nghiệm thu cuối.

## Ảnh

[Message Queue, 12 hóa đơn](message-queue-final.jpg) · [Pub/Sub, 4 ứng dụng](pubsub-team-desktop.jpg) · [Pub/Sub trên điện thoại](pubsub-team-mobile.jpg) · [Giới thiệu trên điện thoại](home-team-mobile.jpg).

Ảnh chụp nguyên trang nên xem phóng to để đọc chi tiết. Đây là nghiệm thu thao tác có chọn lọc, không phải chứng nhận WCAG hay thay thế bộ E2E RabbitMQ riêng.

## Bản hiển thị cuối

Frontend `bfb7529`, backend checkout `d57fce2` đã triển khai lên VPS. Nghiệm thu lại run `d280d9627dfcfb70` vẫn đạt 12/12 hóa đơn; bảng ghi rõ đang xem trước 8/12 dòng và hướng dẫn xem toàn bộ event ID/JSON. [Ảnh bản đã phát hành](message-queue-shipped.jpg).
