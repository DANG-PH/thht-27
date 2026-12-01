# Kịch bản trình diễn – khoảng 12 phút

**Chuẩn bị:**

- **30 phút trước:** Đăng reset dữ liệu demo để mọi số liệu bắt đầu từ 0 (dễ theo dõi hơn hàng trăm sự kiện cũ):
  `ssh root@<ip VPS>` → `cd /root/thht-27 && bash scripts/reset-demo.sh --pm2`.
- **10 phút trước:** Đức mở <https://thht27.dangpham.id.vn> (hoặc bản Vercel), tab (i), bấm nút **Trình chiếu** ở thanh trên (phóng to 125% cho máy chiếu), rồi F11.
- Đăng mở terminal SSH vào VPS, gõ sẵn `pm2 ls` để kiểm tra 10 tiến trình `thht27-*` đều *online*.
- Hùng mở sẵn `docs/evidence/summary.txt` và trang quản trị RabbitMQ (`ssh -L 15672:127.0.0.1:15672 root@<ip>` → http://localhost:15672).
- Nếu mạng phòng thi yếu: chạy bản trên máy (`scripts/start-all.sh` + `npm run dev` trong repo `thht-27-fe`).

---

## 1. Mở đầu – Hùng (1,5 phút)

> "Đề 07 yêu cầu Academic phát sự kiện `student.enrolled` và làm hai kịch bản độc lập: một queue chia tải cho nhiều Finance Worker, và Pub/Sub phân phối bản sao tới Finance, Notification, Analytics. Nhóm dùng RabbitMQ, backend Go, web Next.js."

Chỉ vào hai thẻ kịch bản ở đầu trang: **"mỗi thông điệp → đúng một worker"** và **"mỗi subscriber đăng ký → một bản sao"**.

## 2. Kịch bản (i) – Message Queue – Đức thao tác, Đăng giải thích (3 phút)

1. Đức bấm **"Gửi 12 lượt"**.
   > Đăng: "12 chấm xanh dương từ Academic vào queue `finance.work`, rồi mỗi gói chỉ chạy tới **một** worker. Prefetch = 1 nên mỗi worker giữ tối đa một thông điệp – Unacked không vượt 3."
2. Cuộn xuống **Phía nhận → Finance**: cột "Lập bởi" ghi worker nào lập hóa đơn.
3. Đức bấm **"Gửi 12 lượt"** lần nữa; **ngay lập tức** Đăng chạy `pm2 sendSignal SIGKILL thht27-W1`.
   > Đăng: "W1 chết khi đang giữ một thông điệp chưa ack. Broker trả thông điệp về queue và giao cho worker khác – chấm vàng, chỉ số 'Giao lại' tăng. pm2 tự bật lại W1 sau 3 giây."
4. Ở **Phụ lục: bằng chứng** cuối trang, tab **đối chiếu**: ô của W1 bị gạch, cùng số đó hiện ở làn khác với dấu ↻; kết luận **ĐẠT – 12/12 xử lý đúng một lần**.

## 3. Kịch bản (ii) – Publish/Subscribe – Đức thao tác, Hùng giải thích (3 phút)

1. Đức chuyển sang tab **(ii)**, bấm **"6 lượt"**.
   > Hùng: "Mỗi sự kiện tới exchange rồi tách thành 4 gói – mỗi queue riêng nhận một bản sao. Hóa đơn, hộp thư, thống kê, bản đồ cùng cập nhật."
2. Chỉ vào **nhãn binding** trên từng queue: `student.*`, `#`, `student.enrolled`.
3. Đức chọn sinh viên SV001, bấm **"Hủy"** ở học phần TH301.
   > Hùng: "Sự kiện `student.dropped` – chấm tím – tới Finance, Notification, Analytics nhưng **không tới Game**, vì Game chỉ đăng ký `student.enrolled`. Đây là 'nhận sự kiện theo đăng ký của mình'."
4. Mở **Phụ lục → topology**: bảng binding đọc thẳng từ broker × loại sự kiện.
5. **Tắt một subscriber:** Đăng chạy `pm2 stop thht27-notification`; Đức bấm "6 lượt".
   > "Ô Notification chuyển “đang tắt”, Ready của `notification.events` tăng – queue giữ hộ. Các ứng dụng khác vẫn chạy."

   Đăng chạy `pm2 start thht27-notification` → hộp thư nhận đủ.
6. **Thêm subscriber không sửa Academic:**
   > "Game được thêm ở một commit riêng, chỉ tự tạo queue `game.events` và bind. Academic không đổi dòng nào." (Mở `cmd/game-sub/main.go` nếu thầy hỏi.)

## 4. Tình huống lỗi nâng cao – Đăng (2,5 phút)

1. **Thông điệp sai hợp đồng:** Đức bấm "Thông điệp lỗi" → chấm đỏ vào `academic.dead-letter`. Hùng mở trang quản trị RabbitMQ → queue `academic.dead-letter` → *Get messages* → header `x-death`.
2. **RabbitMQ ngừng hẳn:** Đăng chạy `docker stop nmtht-rabbitmq`. Đức bấm **Đăng ký** 2–3 lần.
   > Đăng: "Broker ngừng nhưng đăng ký vẫn được nhận – Academic ghi lượt đăng ký và thông điệp vào outbox trong cùng một transaction. Ô 'Outbox chờ gửi' tăng."

   Đăng chạy `docker start nmtht-rabbitmq` → sau vài giây outbox về 0, worker tự kết nối lại, hóa đơn xuất hiện.
3. **Xử lý trùng:** mở `docs/evidence/T11a-…txt` và `T11b-…txt`.
   > "Worker chết **sau** khi lập hóa đơn nhưng **trước** khi ack: không idempotent thì CSDL có 2 hóa đơn dù nhật ký báo đúng một lần (T11a); có idempotent thì lần giao lại bị nhận ra theo `event_id` (T11b)."

## 4b. (Nếu còn thời gian) Viết subscriber mới ngay trước mặt thầy – Đăng (2 phút)

Chứng minh trực tiếp yêu cầu "bổ sung một subscriber mà không sửa mã publisher". Cần máy có Go 1.25 và bản clone repo.

```bash
# 1. Đường hầm tới RabbitMQ trên VPS (broker chỉ nghe 127.0.0.1 trên VPS)
ssh -N -L 5673:127.0.0.1:5672 root@<ip VPS> &

# 2. Chép mẫu subscriber, sửa 3 dòng có ghi "ĐỔI"
cp -r cmd/finance-sub cmd/audit-sub
#    Service: "audit"   Queue: "audit.events"   BindingKey: "student.dropped"
#    và dòng log thành: "  [kiểm toán] ghi nhận %s hủy %s"

# 3. Chạy, trỏ vào broker trên VPS (mật khẩu: RABBITMQ_PASS trong /root/thht-27/.env)
AMQP_URL="amqp://thht27:<mật khẩu>@localhost:5673/" LOG_DIR=/tmp/audit-logs go run ./cmd/audit-sub
```

> Đăng: "Một ứng dụng hoàn toàn mới, chạy trên máy em, tự tạo queue `audit.events` và đăng ký nhận sự kiện hủy. `git status` chỉ có thư mục `cmd/audit-sub` – Academic không đổi dòng nào."

Đức mở **Phụ lục → topology** trên web: có thêm queue `audit.events`, binding `student.dropped`, 1 consumer; chỉ số "Subscriber online" thành 5/5. Đức bấm **Hủy** một học phần → terminal của audit in ra sự kiện; bấm **Đăng ký** → audit không nhận gì.

Dọn sau buổi demo: Ctrl+C, `rm -rf cmd/audit-sub`, và trên VPS `docker exec nmtht-rabbitmq rabbitmqctl delete_queue audit.events` (queue durable vẫn còn sau khi audit tắt).

## 5. Kết – Hùng (1 phút)

Mở `docs/evidence/summary.txt`: **14/14 ca đạt** với RabbitMQ thật, chạy lại bằng `scripts/e2e.sh`. Nhắc hạn chế: một broker, SQLite một máy, DLQ xử lý thủ công (báo cáo mục 7).

---

## Nếu có sự cố khi trình diễn

| Sự cố | Xử lý |
|---|---|
| Trang báo "Mất kết nối" | Tải lại trang; kiểm tra `pm2 ls`, `pm2 restart thht27-dashboard` |
| Không thấy chấm chạy trên sơ đồ | Tab trình duyệt bị ẩn quá lâu – tải lại trang |
| Worker không nhận việc | `pm2 restart thht27-W1 thht27-W2 thht27-W3` |
| Mạng chậm | Chuyển sang Cách 2 (terminal) trong README – chạy `go run ./cmd/verify` |
