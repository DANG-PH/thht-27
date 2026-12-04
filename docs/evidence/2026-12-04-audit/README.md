# Kiểm thử bản Enrollment Audit — 04/12/2026

**14/14 ca tích hợp đạt**, RabbitMQ 4.1.8 thật. Backend được build từ commit `b21b4c05291522b0eae177de831e468c3ffcf6c7`; thêm Audit được tách riêng trong commit `90720a8` không sửa publisher. Thời điểm/mã lần gửi giữ nguyên trong từng file.

Bộ test chạy trong checkout, container, project Compose, volume và ba cổng localhost riêng trên VPS. Giữ nguyên logic kiểm thử; harness chỉ đổi tên container/hostname, cổng, dùng đúng bin release dựng sẵn và bỏ kiểm tra pm2 của ứng dụng production vì toàn bộ tài nguyên thử nghiệm đã được tách riêng. Giới hạn RAM container 512 MiB, Erlang 2 scheduler. Không dừng RabbitMQ production, không xóa log/CSDL/queue demo production. Container và volume thử nghiệm đã được dọn sau khi lấy minh chứng.

- `summary.txt`: kết quả tổng hợp.
- `T6-them-subscriber.txt`: tạo subscription Audit mới, không nhận tin cũ và commit chỉ thêm subscriber.
- `T10-theo-dang-ky.txt`: Audit nhận đăng ký mới và không nhận hủy.
- `T11a-*`, `T11b-*`: đối chiếu CSDL để phân biệt lập trùng và chặn trùng.
- `qa-output.txt`: toàn bộ output của lần chạy.

Kiểm thử đơn vị được chạy ở máy dev và CI; máy VPS dùng binary Go 1.25.0 đã build sẵn. Dữ liệu hoàn toàn giả lập.
