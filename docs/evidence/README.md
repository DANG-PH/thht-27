# Nguồn và phiên bản minh chứng

Các file T1–T13 và summary.txt được giữ nguyên từ lần chạy RabbitMQ thật ngày 30/11/2026. Subscriber thứ tư trong bản đó là Game. Không đổi tên hoặc sửa kết quả trong các log lịch sử thành Audit.

Bản cập nhật ngày 04/12/2026 thay Game bằng Enrollment Audit, bổ sung API đối chiếu CSDL chỉ đọc và giao diện giữ từng lần thử. Kiểm tra của bản mới:

- `make test`: go vet và bộ test Go, gồm API manifest, phân biệt chưa publish, hóa đơn trùng/thiếu, không tạo CSDL khi đọc và kiểm tra subscriber bắt buộc.
- Repo FE: `npm test` (11 ca hồi quy), kiểm tra TypeScript và build production.
- HTTP smoke bằng CSDL giả lập riêng: bốn trang, FE proxy → Dashboard → Academic/Finance; kiểm tra sự kiện còn trong outbox và số hóa đơn thực tế.

Máy kiểm tra hiện không có Docker daemon hoạt động và công cụ trình duyệt không kết nối được. Vì vậy chưa xác nhận E2E RabbitMQ và thao tác/hiển thị desktop-mobile của bản mới. Cần chạy lại `scripts/e2e.sh` trong môi trường demo riêng và chụp ảnh mới trước khi nộp. Script E2E xóa dữ liệu demo; không chạy trên môi trường dùng chung đang sử dụng.
