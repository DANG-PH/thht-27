# Phân công nhóm – Chủ đề 07

Nguyên tắc: **ai cũng phải kể lại được toàn bộ luồng** (mục 1). Phần sâu thì chia theo người. Thầy chấm 15% ở vấn đáp và "mức độ hiểu của từng thành viên", nên mỗi người phải tự trả lời được các câu hỏi trong phần của mình ([van-dap.md](van-dap.md)).

Tài liệu học riêng: [hoc-tap/](hoc-tap/) – `dang.pdf`, `duc.pdf`, `hung.pdf`.

---

## 1. Cả nhóm phải nói được (≈ 2 phút, không cần nhìn code)

1. **Bài toán:** sinh viên đăng ký học phần ở Academic; Finance, Notification, Analytics, Game cần biết. Gọi trực tiếp từng bên thì Academic phụ thuộc vào tất cả → dùng RabbitMQ làm trung gian.
2. **Kịch bản (i) – Message Queue:** một queue `finance.work`, 3 worker cùng đọc. Mỗi thông điệp chỉ tới **một** worker → chia tải.
3. **Kịch bản (ii) – Pub/Sub:** Academic gửi lên exchange `academic.events`. Mỗi ứng dụng có **queue riêng**, tự đăng ký mẫu sự kiện nó cần → mỗi bên nhận **một bản sao** những sự kiện khớp đăng ký. Game chỉ đăng ký `student.enrolled` nên không nhận sự kiện hủy.
4. **Thêm ứng dụng mới không sửa Academic:** ứng dụng mới tự tạo queue và tự bind (Game).
5. **Khi có sự cố:** worker chết → thông điệp chưa ack được giao lại; thông điệp sai → dead-letter; subscriber tắt → queue giữ hộ; RabbitMQ ngừng → Academic vẫn nhận đăng ký nhờ outbox, gửi bù sau.

---

## 2. Đăng – Backend Go, độ tin cậy, DevOps (phần khó nhất)

| Phụ trách | File chính |
|---|---|
| Kiến trúc, topology RabbitMQ, hợp đồng thông điệp | `internal/infra/rabbitmq`, `internal/event` |
| Vòng lặp consumer: ack/nack, prefetch, DLQ, tự kết nối lại | `internal/transport/consumer/consumer.go` |
| Idempotent consumer (Finance) | `internal/finance`, `internal/finance/sqlite` |
| Transactional Outbox (Academic) | `internal/academic` (outbox.go, relay.go), `internal/academic/sqlite` |
| Công cụ đối chiếu | `cmd/verify` |
| VPS, pm2, nginx, HTTPS, CI/CD | `deploy/`, `scripts/deploy-remote.sh`, `.github/workflows`, repo nginx-service |

**Khi bảo vệ:** trình bày kiến trúc (mục 3 báo cáo), trả lời câu hỏi về ack/at-least-once/idempotent/outbox, chạy T11 và T13 trực tiếp nếu thầy yêu cầu.

**Việc còn lại:**

- [ ] Khai báo secrets `VPS_HOST`, `VPS_SSH_KEY` cho repo `thht-27` để CI/CD tự deploy.
- [ ] Chuyển quyền sở hữu `thht-27-fe` cho Đức (Settings → Danger Zone → Transfer); giao diện chỉ nằm ở `thht-27-fe`; `make deploy` tự lấy bản mới nhất của nhánh `main`.
- [ ] Điền họ tên, MSSV vào báo cáo.
- [ ] Đọc kỹ `consumer.go`, `relay.go`, `finance/sqlite/repository.go` – mỗi file trả lời được "dòng này để làm gì".

---

## 3. Đức – Frontend Next.js, Vercel, trình diễn

| Phụ trách | File chính |
|---|---|
| Trang web demo | `app/dashboard.tsx`, `components/*` (repo `thht-27-fe`) |
| Kết nối dữ liệu thời gian thực (SSE) | `lib/useEventStream.ts` |
| Quy tắc đối chiếu trên web (giống `verify`) | `lib/derive.ts`, `lib/topic.ts` |
| Repo FE riêng + deploy Vercel (tài khoản của Đức) | <https://github.com/DANG-PH/thht-27-fe>, biến `NEXT_PUBLIC_API_URL=https://thht27.dangpham.id.vn` |
| Kịch bản trình diễn | [kich-ban-demo.md](kich-ban-demo.md) |

**Không cần hiểu sâu Go.** Cần nói được: trình duyệt **không** nối RabbitMQ; web lấy dữ liệu từ Dashboard API qua SSE; mỗi "gói tin" trên sơ đồ là một dòng nhật ký thật; số Ready/Unacked lấy từ trang quản trị RabbitMQ.

**Khi bảo vệ:** điều khiển trang web trong lúc trình diễn (bấm Đăng ký, Hủy, Gửi 12 lượt, mở Phụ lục → topology), giải thích từng phần trên màn hình.

**Việc còn lại:**

- [ ] Nhận quyền sở hữu repo `thht-27-fe` (Đăng chuyển sang tài khoản GitHub của Đức) hoặc fork về, rồi deploy lên Vercel theo README của repo đó; gửi link cho nhóm.
- [ ] Sửa giao diện ở `thht-27-fe`; Vercel tự deploy, còn bản trên VPS cập nhật khi Đăng chạy `make deploy`.
- [ ] Tập trình diễn theo kịch bản 2 lần.
- [ ] Chụp thêm ảnh nếu muốn đưa vào slide.

---

## 4. Hùng – Kiểm thử, minh chứng, lý thuyết

| Phụ trách | File chính |
|---|---|
| Hiểu và giải thích 14 ca kiểm thử T1–T13 | `scripts/e2e.sh`, `docs/evidence/*.txt` |
| Đọc kết quả `verify` (bảng ✓ / – / · / ✗) | `docs/evidence/T*.txt` |
| Trang quản trị RabbitMQ: queue, Ready/Unacked, binding, xem thông điệp trong DLQ | http://localhost:15672 hoặc qua đường hầm SSH |
| Gọi API bằng Postman / curl | `POST /api/enroll`, `GET /api/outbox`, `GET /api/catalog` |
| Phần lý thuyết báo cáo (mục 2): MQ vs Pub/Sub, exchange, binding, ack, so sánh Kafka/Redis/NATS | `docs/bao-cao.md` |

**Không cần sửa code.** Cần nói được: mỗi ca kiểm thử kiểm tra yêu cầu nào của đề, làm thế nào, kết quả ra sao (đọc từ file minh chứng).

**Khi bảo vệ:** trình bày lý thuyết (mục 2), mở file minh chứng khi thầy hỏi "chứng minh ở đâu", mở trang quản trị RabbitMQ cho thầy xem binding và DLQ.

**Việc còn lại:**

- [ ] Tự chạy `scripts/e2e.sh` một lần trên máy (cần Docker, Go) hoặc nhờ Đăng chạy trên VPS và xem cùng.
- [ ] Import `docs/postman/thht27.postman_collection.json` vào Postman, *Run collection* (13 request phải đạt), chụp ảnh kết quả.
- [ ] Học thuộc bảng ở mục 5.2 báo cáo.

---

## 4b. Việc TỰ TAY làm – để có đóng góp thật khi vấn đáp

Thầy chấm điểm cá nhân theo **mức độ tham gia** và **khả năng giải thích**. Mỗi người cần ít nhất một phần do chính mình làm, commit bằng tài khoản GitHub của mình, và kể lại được "em đã làm gì, vì sao".

**Đức** (chi tiết trong `duc.pdf` mục 8):

- [ ] Nhận repo `thht-27-fe`, deploy lên Vercel tài khoản của mình.
- [ ] Tự làm tính năng **lọc nhật ký** (Phụ lục → nhật ký): ô nhập lọc theo event ID hoặc tên tiến trình. Commit vào `thht-27-fe`; Đăng chạy `make deploy` để bản trên VPS có tính năng mới.

**Hùng** (chi tiết trong `hung.pdf` mục 6):

- [ ] Chạy collection Postman (13 request), chụp ảnh kết quả.
- [ ] Tự viết thêm 2 kiểm thử Postman: `finance.work` có đúng 3 consumer; mọi queue `*.events` đều có consumer.
- [ ] Tự viết mục **5.4 Kiểm thử thủ công bằng Postman và trang quản trị RabbitMQ** trong báo cáo, bằng ảnh và lời của mình.

**Đăng:** thêm Hùng làm collaborator của `thht-27` (Settings → Collaborators) để Hùng tự commit; khi vấn đáp, **không trả lời thay** câu hỏi dành cho Đức và Hùng.

## 5. Lịch đề xuất

| Mốc | Việc |
|---|---|
| Ngày 1 | Cả nhóm đọc mục 1 ở trên + tài liệu học của mình; xem trang demo |
| Ngày 2 | Đức deploy Vercel; Hùng chạy e2e và Postman; Đăng giải thích code cho cả nhóm (1 buổi online) |
| Ngày 3 | Tập trình diễn theo kịch bản; hỏi chéo câu hỏi vấn đáp |
| Trước hạn | Điền họ tên/MSSV, xuất báo cáo PDF, nộp |
