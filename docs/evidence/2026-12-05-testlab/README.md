# Nghiệm thu bộ kiểm thử tập trung - 05/12/2026

Đã bấm **Chạy toàn bộ 14 ca** từ trang web thật. Job `f6e1eb220b3f1b6a`, backend source `a1003da19181dc402f83b16c12221b61dad24835`; bắt đầu 09:56:49, kết thúc 10:00:39, UTC+7. **14/14 ca đạt**, 230 giây. Đây là lần chạy mới, không phải nhãn lấy lại từ bộ 04/12.

- `status.json`: trạng thái máy chủ gốc, thời gian, source commit và từng verdict.
- `output.txt`: toàn bộ log harness, gồm thông tin các tài nguyên lab.
- `T1.txt` ... `T13.txt`, `T11a.txt`, `T11b.txt`: nhật ký từng ca, tải từ API đã chạy.
- T6: lượt trước queue Audit chưa có, Audit 0/0; lượt mới Audit 3/3; log queue mới và hai SHA256 Academic giống nhau. Dòng dẫn “Commit thêm...” được giữ từ harness gốc; adapter trong lab xuất hash binary thay cho `git show`, vì sandbox không sao chép `.git`. Không có giả định rằng hash là commit mới.
- T9: 1 worker 6,3 giây; 3 worker 2,4 giây, cùng 12 việc x 500 ms. Chỉ là workload mô phỏng của lần chạy này.
- T11a đạt vì **phát hiện đúng lỗi lập trùng** khi cố ý tắt idempotency; T11b mới là nhánh chặn trùng.

Môi trường thử riêng: copy đầu vào/binary, container và hostname `thht27-testlab-<job>`, Compose project/volume riêng, cổng localhost 25673/25674/28199, DB/log trong thư mục tạm. Không kế thừa `.env`, AMQP_URL hoặc DB production. RabbitMQ lab giới hạn 512 MiB, 1 CPU; một job, timeout 20 phút. Kết thúc đã dọn container/volume lab. Broker demo vẫn chạy từ 04/12 01:59:02 UTC, không restart do bộ test này. Không xóa log, DLQ hoặc DB demo.

Frontend cuối được ghi cùng ảnh nghiệm thu trình duyệt. Build/typecheck và 14 test FE đạt; Go test/vet đạt, gồm kiểm tra tắt lab, chặn truy đường dẫn lạ và chặn job chạy chồng. Có kiểm tra adapter không kế thừa cấu hình production. Không coi các kiểm thử hữu hạn này là chứng nhận HA, hiệu năng tải lớn hay điểm số.


## Giao diện nghiệm thu cuối

Frontend `61400d071228e0e539520b3207a3ee1a7cdea09c` đã triển khai. [Điểm chạy chung](browser/tests-desktop.jpg), [danh sách đầy đủ](browser/tests-full.jpg). Cả bốn trang ở 320×740 có clientWidth = scrollWidth = 305: [số đo](browser/mobile-check.json), [Giới thiệu](browser/home-mobile.jpg), [Chia việc](browser/work-mobile.jpg), [Gửi bản sao](browser/pubsub-mobile.jpg), [Kiểm thử](browser/tests-mobile.jpg). Không có nút Gửi tin lỗi trong DOM của hai trang demo. Bộ test và kết quả từng lần gửi ở hai tab riêng. Reload/rời trang/quay lại giữ kết quả job từ máy chủ; mở T6 đọc được log thật. Console production không có lỗi ở phiên chốt. Mục hướng dẫn T3/T6 cũ và faultMode đã bỏ; hash cũ chuyển tới lab.

Nút chạy ở trang Kiểm thử được đưa sớm hơn trên mobile (y≈722 ở khổ cực hẹp 320px; cần cuộn nhẹ để thấy trọn nút). Không tuyên bố kiểm định WCAG toàn diện hoặc nghiên cứu usability độc lập. [Broker vẫn chạy, lab đã dọn](browser/resource-check.txt).

Báo cáo cuối 37 trang, đã bổ sung ảnh nghiệm thu; dùng mẫu bìa Hanni do người dùng chỉ định, chỉ giữ hoa văn/logo. Mục lục có số trang; sơ đồ vector; 13 nguồn tài liệu gồm DDIA 2017 và tài liệu chính thức các công nghệ. Đã bổ sung MSSV do người dùng cung cấp: Đức B24DCCC070, Hùng B24DCCC136; Đăng B24DCCC047.

Dashboard cuối `e0d3935` bổ sung chống lấy nhầm kết quả xanh của job trước khi Python không khởi động được. Kiểm thử API mô phỏng thiếu Python đạt; Go test/vet đạt. Đây là sửa đường lỗi khởi động, không thay logic E2E hoặc diễn giải lại source commit của lần chạy 14 ca đã lưu.
