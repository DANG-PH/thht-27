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

## Rà lại UI và cách trình bày

Phản hồi của người dùng: run ID dài trong ô “Lần thử” gây khó hiểu. Đây là mã gom một lô, không phải nội dung đề yêu cầu người xem phải ghi nhớ.

| Điểm cần sửa | Bản điều chỉnh |
|---|---|
| Mã nội bộ chiếm vị trí chính | Ô “Kết quả đang xem” dùng số tin + thời gian; chỉ mở mã trong Chi tiết đối chiếu. Nếu cùng số tin và giây gửi, hiện thêm phần mili giây để phân biệt. URL/JSON vẫn giữ ID gốc. |
| Toast hiện dãy mã dài | Chỉ báo đã tiếp nhận bao nhiêu tin và chỉ nơi theo dõi kết quả. Event ID đầy đủ còn ở phần theo dõi, ma trận và nhật ký. |
| “Đạt” dễ bị hiểu thành đã đủ mọi yêu cầu đề | Lô thường dùng “Hoàn tất”; tin sai dùng “Đã từ chối”. Trang Bằng chứng mới kết luận từng yêu cầu. |
| Cùng một chữ “chưa có” cho đang tải và chưa gửi | Khi đã chọn kết quả thì chờ nguồn, không hiện các số 0/0 và checklist chưa thử như kết quả thật. |
| Nội dung chính bị trộn với kiểm thử lỗi | Checklist tách T1 hoặc T4/T6/T10 thành nhóm nội dung chính, T2/T3 thành nhóm bổ sung. |
| Bước thêm Audit chỉ có ở tài liệu | Ngay trong Audit có giải thích ba bước, link commit chỉ thêm subscriber và T6 trước/sau. |
| Chữ “gần nhất” khi đang xem lịch sử | Dùng “đang chọn” xuyên suốt bảng, chú thích và hướng dẫn. |
| Trạng thái tiếng Anh khó đọc | Theo dõi event tự chọn sự kiện đầu và diễn giải nhận tin/xử lý/từ chối/chặn trùng bằng tiếng Việt. |

Đã giữ phong cách gọn, chữ rõ và sơ đồ ở giữa luồng gửi–broker–nhận. Phạm vi nên giữ ở hai mô hình và minh chứng; chức năng đăng nhập, thanh toán, quản trị sinh viên chưa giúp chứng minh yêu cầu Chủ đề 07. Việc cần ưu tiên trước bảo vệ: điền MSSV thật, tập cả ba người giải thích hai luồng và trình diễn thêm subscription mới trong môi trường riêng.

Tham khảo: [Recognition rather than recall](https://www.nngroup.com/articles/recognition-and-recall/), [Progressive disclosure](https://www.nngroup.com/articles/progressive-disclosure/), [RabbitMQ confirms/acks](https://www.rabbitmq.com/docs/confirms). Việc lựa chọn sửa ở trên là đánh giá của nhóm theo bối cảnh demo; không phải kết quả nghiên cứu usability với người dùng độc lập.


### Nghiệm thu bản đơn giản hóa

Frontend `92611a2` đã triển khai. 13 test FE, TypeScript/build production và CI đạt. Quan sát lô `5a3664af900e0019`: đủ 12 tin và CSDL 12/12 sự kiện có một hóa đơn; ô chọn chỉ hiển thị “12 tin · 13:21:46 04-12”. Đổi trang sang Bằng chứng vẫn giữ kết quả, các mục chính hiển thị T1 đạt và lỗi bổ sung chưa thử.

Trực tiếp gửi một tin lỗi, run `e310806f0f979f4f`: tiếp nhận 1, publisher confirm 1/1, từ chối 1. Màn hình dùng “Tin lỗi đã bị từ chối”; phần bằng chứng giải thích đây là ca chỉ có tin lỗi. Đã mở theo dõi Event ID với diễn giải tiếng Việt và phần giải thích thêm Audit, có link code/minh chứng.

Message Queue, Pub/Sub và Bằng chứng kiểm tra ở 320 px: rộng nội dung 305 px (phần còn lại là thanh cuộn), không tràn ngang toàn trang. Console phiên nghiệm thu cuối không có lỗi. [Ảnh ô chọn kết quả mới](result-picker-simple.jpg). Ảnh này là viewport thực, giữ cả đầu trang và ngữ cảnh xung quanh.
