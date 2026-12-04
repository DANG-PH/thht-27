# Nguồn và phiên bản minh chứng

## Bản Enrollment Audit ngày 04/12/2026

**14/14 ca tích hợp đạt với RabbitMQ 4.1.8 thật** trong môi trường thử nghiệm riêng trên VPS. Xem [kết quả tổng hợp](2026-12-04-audit/summary.txt), [nguồn và cách chạy](2026-12-04-audit/README.md), [toàn bộ output](2026-12-04-audit/qa-output.txt).

Bộ ca gồm chia tải, worker chết/giao lại, dead-letter, lưu bền qua restart broker, tăng worker, lập trùng khi tắt idempotency và chặn trùng khi bật, tự kết nối lại, transactional outbox, đủ ba subscriber gốc, nhận bù, thêm Enrollment Audit không sửa publisher và lọc `student.enrolled`.

Kiểm tra bổ sung:

- `make test`: go vet và test Go, gồm API manifest, phân biệt chưa publish, hóa đơn trùng/thiếu, không tạo CSDL khi đọc và subscriber bắt buộc.
- Repo FE: `npm test` (13 ca hồi quy), TypeScript và build production đạt. Bao gồm lần thử chỉ có hủy đăng ký: Finance hiển thị hoạt động hủy; Analytics hiển thị biến động, không suy ra tổng sinh viên từ một lần thử.
- HTTP smoke bằng CSDL riêng: bốn trang, FE proxy → Dashboard → Academic/Finance; sự kiện còn trong outbox và số hóa đơn thực tế.

Script E2E xóa dữ liệu demo; chạy trong môi trường riêng. Lần chạy này dùng checkout, container, volume và cổng riêng; không dừng hoặc xóa dữ liệu demo production. Tài nguyên RabbitMQ thử nghiệm đã được dọn sau khi thu minh chứng.

Đã nghiệm thu trình duyệt desktop/mobile, gửi lô với tên ba thành viên, giữ run ID và tải JSON: [kết quả và ảnh](2026-12-04-audit/browser/README.md).

## Bản lịch sử ngày 30/11/2026

Các file T1–T13 và `summary.txt` ngay trong thư mục này được giữ nguyên từ lần chạy RabbitMQ thật ngày 30/11. Subscriber thứ tư trong bản đó là Game. Không đổi tên hoặc sửa kết quả trong log lịch sử thành Audit; dùng thư mục ngày 04/12 để đánh giá bản hiện tại.
