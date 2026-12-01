# Tài liệu học – Đăng
## Backend Go, độ tin cậy, triển khai

Bạn là người trả lời những câu hỏi sâu nhất khi bảo vệ: *"worker chết giữa chừng thì sao?"*, *"RabbitMQ sập thì sao?"*, *"làm sao chắc không lập trùng hóa đơn?"*, *"deploy thế nào?"*. Tài liệu này đi từ bức tranh tổng thể xuống từng dòng code quan trọng, kèm lý do của từng quyết định.

Đọc kèm: [báo cáo](../bao-cao.md) mục 3 và 6, [câu hỏi vấn đáp](../van-dap.md), [kịch bản demo](../kich-ban-demo.md).

---

## 0. Cách dùng tài liệu này

**Không cần thuộc hết 4.000 dòng Go.** Code được chia ba mức:

| Mức | Nghĩa | Bao nhiêu |
|---|---|---|
| ★ Bắt buộc | Giải thích được **từng nhánh if/switch**, vì thầy hỏi sâu ở đây | 4 phần, khoảng 750 dòng |
| ○ Nên đọc | Nói được file làm gì và vì sao thiết kế như vậy | 5 phần |
| · Lướt | Biết file tồn tại và vai trò của nó | phần còn lại |

**Lộ trình 3 buổi, mỗi buổi khoảng 2 giờ:**

| Buổi | Đọc | Làm |
|---|---|---|
| 1 | Mục 1, 2 và 3.1–3.2 (`rabbitmq.go`, `consumer.go`) | Mở trang demo, bấm "Gửi 12 lượt", xem log `pm2 logs thht27-W1` chạy song song |
| 2 | Mục 3.3–3.4 (chống trùng, outbox), mục 4 | Trên VPS: dừng RabbitMQ, bấm Đăng ký, xem outbox tăng rồi về 0; đọc `docs/evidence/T11a`, `T11b`, `T13` |
| 3 | Mục 5–7 (DevOps, sự cố, chuyện đã gặp) | Tự làm mục 8 **không nhìn** mục 9; reset demo, chạy e2e trên VPS một lần |

**Trước buổi bảo vệ phải làm được:**

- [ ] Vẽ lại sơ đồ mục 1.3 trên giấy, không nhìn tài liệu.
- [ ] Giải thích 5 nhánh của `process()` trong `consumer.go` và mỗi nhánh ứng với ca kiểm thử nào.
- [ ] Giải thích vì sao T11a ghi "KHÔNG ĐẠT" mà tổng kết vẫn là ĐẠT.
- [ ] Kể lại luồng outbox khi RabbitMQ ngừng, từ lúc bấm nút tới lúc hóa đơn xuất hiện.
- [ ] Reset dữ liệu demo, xem log, khởi động lại một tiến trình trên VPS.
- [ ] Trả lời 12 câu ở mục 8.

---

## 1. Bức tranh tổng thể

### 1.1. Các tiến trình

Mỗi ô dưới đây là **một chương trình riêng** (một file `main.go`, một tiến trình hệ điều hành). Chúng không gọi hàm của nhau; chỉ nói chuyện qua RabbitMQ hoặc HTTP.

| Tiến trình | Mã nguồn | Việc | Trên VPS (pm2) |
|---|---|---|---|
| Academic | `cmd/academic` | Nhận đăng ký qua HTTP, ghi CSDL + outbox, relay gửi lên RabbitMQ | `thht27-academic`, cổng 18027 |
| Finance Worker ×3 | `cmd/finance-worker` | Kịch bản (i): đọc chung `finance.work`, lập hóa đơn | `thht27-W1`, `W2`, `W3` |
| Finance | `cmd/finance-sub` | Kịch bản (ii): subscriber `student.*` | `thht27-finance` |
| Notification | `cmd/notification-sub` | Kịch bản (ii): subscriber `student.*` | `thht27-notification` |
| Analytics | `cmd/analytics-sub` | Kịch bản (ii): subscriber `#` | `thht27-analytics` |
| Game | `cmd/game-sub` | Kịch bản (ii): subscriber `student.enrolled`, **thêm sau** | `thht27-game` |
| Dashboard | `cmd/dashboard` | API **chỉ đọc** cho web: đọc log, hỏi RabbitMQ, chuyển tiếp lệnh gửi sang Academic | `thht27-dashboard`, cổng 18028 |
| Giao diện | **repo riêng** `thht-27-fe` (Next.js) | Trang web demo | `thht27-web`, cổng 3027 |
| RabbitMQ | `docker-compose.yml` | Broker | container `nmtht-rabbitmq` |
| Verify | `cmd/verify` | Công cụ dòng lệnh đối chiếu log + CSDL, in ĐẠT/KHÔNG ĐẠT | chạy tay |

### 1.2. Topology RabbitMQ

| Đối tượng | Loại | Ai khai báo | Ghi chú |
|---|---|---|---|
| `finance.work` | queue durable | Academic **và** Finance Worker (ai chạy trước cũng được) | Gửi qua *default exchange*, routing key = tên queue |
| `academic.events` | exchange **topic** durable | Academic và mọi subscriber | Academic chỉ biết exchange này |
| `finance.events` ← `student.*` | queue + binding | Finance tự tạo | |
| `notification.events` ← `student.*` | queue + binding | Notification tự tạo | |
| `analytics.events` ← `#` | queue + binding | Analytics tự tạo | |
| `game.events` ← `student.enrolled` | queue + binding | Game tự tạo | Không nhận sự kiện hủy |
| `academic.dlx` → `academic.dead-letter` | exchange fanout + queue | Mọi bên (qua `DeclareQueue`) | Mọi queue nghiệp vụ có `x-dead-letter-exchange = academic.dlx` |

### 1.3. Hành trình của một sự kiện

```
Trình duyệt ─ POST /api/send ─► nginx ─► Dashboard ─ POST /api/enroll ─► Academic (HTTP)
                                                                            │
 ① Sender.Send          BEGIN; INSERT registrations; INSERT outbox; COMMIT  │  (state/academic.db)
                        ghi log "queued"; relay.Notify(); trả HTTP 202  ◄───┘
 ② Relay.flush          ClaimPending (thuê ≤50 dòng, 30 s) → khai báo đích
                        → Publish (persistent, CHỜ broker xác nhận) → MarkPublished → log "published"
                                      │
          ┌───────────────────────────┴─────────────────────────────┐
  (i) default exchange, key finance.work           (ii) exchange academic.events, key = event_type
          │                                                │  chép vào MỌI queue có binding khớp
  queue finance.work                              finance.events, notification.events,
          │  prefetch 1: mỗi thông điệp → 1 worker  analytics.events, game.events
 ③ consumer.process     Decode (sai hợp đồng → Nack không requeue → dead-letter)
                        log "received" → handler(ev)
                           nil            → Ack                 → log "processed"
                           ErrDuplicate   → Ack                 → log "duplicate"
                           lỗi, lần đầu   → Nack requeue=true   → log "requeued"
                           lỗi, giao lại  → Nack requeue=false  → log "dead-lettered"
 ④ finance-worker       Service.CreateInvoice → sqlite.InsertInvoiceOnce   (state/finance.db)
```

Đọc sơ đồ theo 4 bước đánh số:

1. **Academic không nói chuyện với RabbitMQ khi nhận yêu cầu.** Nó chỉ ghi vào CSDL của mình (lượt đăng ký + một dòng outbox) trong **một** transaction, rồi trả `202 Accepted`. Vì vậy RabbitMQ ngừng thì Academic vẫn nhận đăng ký.
2. **Relay** (một goroutine trong Academic) đọc outbox và gửi lên RabbitMQ, **chờ broker xác nhận** đã ghi xong rồi mới đánh dấu "đã gửi".
3. **Consumer** nhận thông điệp. Chỉ khi xử lý xong mới **ack**. Ack là lúc RabbitMQ xóa thông điệp.
4. **Finance** lập hóa đơn và đánh dấu `event_id` đã xử lý trong **cùng** một transaction, nên nhận trùng cũng không lập hai hóa đơn.

### 1.4. Bốn nguồn dữ liệu, và ai đọc chúng

| Nguồn | Nội dung | Ai đọc |
|---|---|---|
| `state/academic.db` | `registrations`, `outbox` | Relay; Dashboard (đếm outbox chờ gửi) |
| `state/finance.db` | `invoices`, `processed_events` | `cmd/verify` (đếm hóa đơn mỗi sự kiện) |
| `logs/*.jsonl` | Mỗi tiến trình một file, mỗi dòng một bản ghi trạng thái | `cmd/verify`, Dashboard → web |
| RabbitMQ Management API | Ready, Unacked, Consumers, binding | Dashboard → web, `scripts/e2e.sh` |

Mỗi dòng log là một JSON, ví dụ:

```json
{"ts":"…","service":"finance-worker","instance":"W2","scenario":"work","queue":"finance.work",
 "event_id":"ev-6eb0-003","event_type":"student.enrolled","status":"processed","redelivered":true}
```

`status` có 9 giá trị (`internal/evidence/evidence.go`): `queued`, `published`, `received`, `processed`, `duplicate`, `requeued`, `rejected`, `dead-lettered`, `subscribed`.

---

## 2. Bản đồ code và thứ tự đọc

### 2.0. Bản đồ repo – đọc gì, bỏ qua gì

Repo backend nhiều thư mục hơn game-service-go vì nó chứa **cả hệ thống demo** (9 chương trình) cùng phần chạy thử và báo cáo để nộp. Chia ba nhóm; **chỉ nhóm 1 là code cần đọc kỹ**:

| Nhóm | Thư mục | Đọc thế nào |
|---|---|---|
| 1. Code Go – giống game-service-go | `go.mod`, `cmd/`, `internal/` | Đọc chính, theo bảng 2.2 |
| 2. Chạy và triển khai | `Makefile`, `docker-compose.yml`, `rabbitmq/demo.conf`, `scripts/`, `deploy/`, `.github/workflows/` | Đọc khi cần: `make help` liệt kê mọi lệnh; mục 6 tài liệu này giải thích deploy |
| 3. Không phải code | `docs/` (báo cáo, minh chứng, tài liệu học, Postman, ảnh), `data/enrollments.csv` (dữ liệu giả lập) | Đọc khi ôn vấn đáp |

Giao diện ở **repo riêng** `thht-27-fe` (phần của Đức) – bạn chỉ cần biết nó nhận dữ liệu từ `cmd/dashboard` qua SSE. `bin/`, `logs/`, `state/`, `.fe/`, `release.tar.gz` sinh ra khi chạy/build, không có trên git.

So với game-service-go: game-service-go có **một** `cmd/api/main.go` và các gói nghiệp vụ của một service; repo này có **9** `cmd/*/main.go` (mỗi cái một tiến trình riêng khi chạy) dùng chung `internal/`. Từng `main.go` chỉ vài chục dòng nối các tầng; phần đáng đọc nằm trong `internal/`.

### 2.1. Các tầng (theo khuôn game-service-go)

```
cmd/<app>/main.go            main mỏng: đọc config → mở CSDL → tạo service → gọi consumer.Run / Serve
   │
internal/transport/consumer  AMQP → lời gọi nghiệp vụ (ack/nack, prefetch, kết nối lại)
internal/academic/http.go    HTTP → lời gọi nghiệp vụ
   │
internal/finance             nghiệp vụ Finance (Service, Repository interface)
internal/academic            nghiệp vụ Academic (Sender, Relay, Store interface)
   │
internal/finance/sqlite      cài đặt Repository bằng SQLite
internal/academic/sqlite     cài đặt Store bằng SQLite
internal/infra/rabbitmq      kết nối, khai báo topology, publish có xác nhận
internal/infra/sqlitedb      mở SQLite với cấu hình chung
internal/event, evidence     hợp đồng thông điệp, ghi log bằng chứng
```

Quy tắc: tầng trên gọi tầng dưới qua **interface khai báo ở tầng trên** (`finance.Repository`, `academic.Store`). Nghiệp vụ không import `amqp091-go`.

### 2.2. Thứ tự đọc

| # | Mức | File | Đọc xong phải trả lời được |
|---|---|---|---|
| 1 | · | `internal/config/config.go` | Vì sao lỗi cấu hình phải dừng ngay lúc khởi động (fail fast)? `AMQP_URL` được ghép thế nào khi không khai báo? |
| 2 | ○ | `internal/event/event.go` | Trường nào bắt buộc? Tolerant reader là gì? Khi nào tăng `schema_version`? |
| 3 | ★ | `internal/infra/rabbitmq/rabbitmq.go` | Vì sao mọi khai báo đi qua một chỗ? `QueueExists` dùng channel tạm vì sao? `Publisher.Do` thử lại khi nào? |
| 4 | ★ | `internal/transport/consumer/consumer.go` | 5 nhánh của `process`; `Run` kết nối lại thế nào; lỗi nào thì dừng hẳn |
| 5 | ○ | `internal/finance/*.go` | Vì sao `Repository` là interface đặt ở `finance`? Lỗi `ErrAlreadyProcessed` đi đâu? |
| 6 | ★ | `internal/finance/sqlite/repository.go` | `InsertInvoiceOnce` làm gì trong một transaction? Vì sao `invoices.event_id` **không** unique? |
| 7 | ○ | `internal/infra/sqlitedb/sqlitedb.go` | WAL, `busy_timeout`, `_txlock=immediate` để làm gì? Vì sao vẫn phải thử lại khi `SQLITE_BUSY`? |
| 8 | ★ | `internal/academic/academic.go` (`Send`), `outbox.go`, `relay.go`, `sqlite/store.go` | Dual write là gì? Lease giải quyết gì? Vì sao gửi tuần tự và dừng lô khi lỗi? |
| 9 | ○ | `cmd/verify/main.go` | Vì sao phải đếm hóa đơn trong CSDL, không tin mỗi nhật ký ack? |
| 10 | · | `cmd/*/main.go`, `cmd/dashboard/*`, `scripts/e2e.sh` | Mỗi `main` nối các tầng thế nào; Dashboard vì sao chỉ đọc |

**Cách đọc một file ★:** (1) đọc chú thích đầu file – đã viết để giải thích *vì sao*; (2) đọc các hàm public; (3) theo một sự kiện đi qua file đó, ví dụ `ev-dfdf-006` trong `docs/evidence/T2-worker-chet.txt`; (4) trả lời câu hỏi ở cột cuối, thành tiếng.

---

## 3. Bốn phần ★ – đọc từng dòng

### 3.1. `internal/infra/rabbitmq/rabbitmq.go` – hạ tầng nhắn tin

**a) Mọi khai báo đi qua một chỗ.**

```go
func queueArgs() amqp.Table {
	return amqp.Table{"x-dead-letter-exchange": DeadLetterExchange}
}
```

Khai báo queue trong RabbitMQ là *idempotent*: khai báo lại queue đã có thì không sao – **với điều kiện tham số giống hệt**. Nếu Academic khai báo `finance.work` không có `x-dead-letter-exchange` còn worker khai báo có, broker trả lỗi `406 PRECONDITION_FAILED` và đóng channel. Gom mọi khai báo về `DeclareQueue`, `DeclareEventsExchange`, `DeclareSubscription` để không bao giờ lệch.

**b) Ai chạy trước cũng được.** `DeclareQueue` được cả Academic (trong `declareFor`) và worker gọi. Gửi khi chưa có worker → thông điệp nằm chờ trong queue (T7).

**c) Subscriber tự tạo queue và tự bind.**

```go
func DeclareSubscription(ch *amqp.Channel, queue, bindingKey string) error {
	DeclareEventsExchange(ch)   // exchange topic academic.events
	DeclareQueue(ch, queue)     // queue riêng, durable, có dead-letter
	ch.QueueBind(queue, bindingKey, EventsExchange, false, nil)
```

Đây là lý do **thêm subscriber không sửa Academic** (T6): Academic chỉ publish lên exchange; ai muốn nhận thì tự gọi hàm này với mẫu của mình.

**d) `QueueExists` dùng channel tạm.** Hàm hỏi broker "queue đã có chưa?" bằng khai báo *passive*. Nếu queue chưa có, broker trả `404 NOT_FOUND` **và đóng channel đó**. Dùng channel riêng để channel chính không bị đóng. Kết quả dùng để ghi `new_queue` vào bản ghi `subscribed`: subscriber mới chỉ nhận sự kiện từ lúc nó tạo queue, nên `verify` đánh dấu các lần gửi trước là "· chưa tham gia" thay vì lỗi.

**e) `TopicMatch` – quy tắc so khớp.** Broker tự so khớp khi định tuyến; hàm này để `verify` và web biết subscriber nào **lẽ ra** phải nhận. Các từ cách nhau bởi dấu chấm; `*` khớp **đúng một** từ; `#` khớp **không hoặc nhiều** từ.

| Mẫu | `student.enrolled` | `student.dropped` | `student.enrolled.late` | `payment.done` |
|---|---|---|---|---|
| `student.enrolled` | ✓ | ✗ | ✗ | ✗ |
| `student.*` | ✓ | ✓ | ✗ (3 từ) | ✗ |
| `student.#` | ✓ | ✓ | ✓ | ✗ |
| `#` | ✓ | ✓ | ✓ | ✓ |

**f) Publisher – gửi có xác nhận và tự kết nối lại.**

```go
func (p *Publisher) Publish(ctx, exchange, routingKey, msgType, messageID string, body []byte) error {
	return p.Do(func(ch *amqp.Channel) error {
		dc, err := ch.PublishWithDeferredConfirmWithContext(ctx, exchange, routingKey, false, false,
			amqp.Publishing{DeliveryMode: amqp.Persistent, MessageId: messageID, ...})
		if err != nil { return err }
		if !dc.Wait() { return fmt.Errorf("broker không xác nhận thông điệp %s", messageID) }
		return nil
	})
}
```

- `ch.Confirm(false)` (trong `channelLocked`) bật **publisher confirm**: broker báo ack cho từng thông điệp sau khi đã nhận (và ghi đĩa với thông điệp persistent vào queue durable).
- `dc.Wait()` chặn tới khi có xác nhận. Relay chỉ `MarkPublished` sau khi `Publish` trả `nil` → không bao giờ đánh dấu "đã gửi" một thông điệp broker chưa nhận.
- `DeliveryMode: Persistent` + queue durable → thông điệp còn sau khi broker khởi động lại (T8).
- `MessageId` gắn ở header AMQP → consumer biết ID kể cả khi body hỏng (để ghi log thông điệp bị từ chối).
- `Do` giữ mutex, lấy channel còn sống (`channelLocked` mở lại connection/channel nếu đã đóng) và **thử thêm đúng một lần** nếu lỗi do kết nối đã đóng. Lỗi khác trả về luôn để relay xử lý.

**Cửa sổ gửi trùng:** nếu kết nối đứt *sau* khi broker đã nhận nhưng *trước* khi xác nhận về tới Academic, Academic coi như chưa gửi và gửi lại → bên nhận thấy hai bản. Không tránh được ở phía gửi; xử lý ở phía nhận bằng idempotent (mục 3.3).

### 3.2. `internal/transport/consumer/consumer.go` – vòng lặp nhận

File quan trọng nhất cho câu hỏi *"khi nào thông điệp bị xóa khỏi queue?"* – trả lời: **chỉ khi handler trả `nil` hoặc `ErrDuplicate` thì mới ack.**

**a) `Run` – vòng kết nối lại.**

```go
for session := 1; ; session++ {
	started, err := w.session(ctx, session == 1)
	if ctx.Err() != nil { return nil }                              // Ctrl+C / SIGTERM: dừng êm
	if errors.As(err, &amqpErr) && isFatal(amqpErr) { return err }  // lỗi cấu hình: thử lại vô ích
	if started { backoff = time.Second }                            // phiên trước chạy được: đặt lại
	log.Printf("mất kết nối tới RabbitMQ (%v) – thử kết nối lại sau %s", err, backoff)
	<-time.After(backoff)                                           // (có select với ctx.Done)
	backoff = min(backoff*2, maxBackoff)                            // 1, 2, 4, 8, 10, 10… giây
}
```

- `isFatal`: `403 ACCESS_REFUSED` (sai mật khẩu), `406 PRECONDITION_FAILED` (khai báo lệch tham số), `405 NOT_ALLOWED`. Đây là lỗi **cấu hình** – thử lại mãi cũng không khỏi, nên dừng hẳn để người vận hành thấy ngay.
- Mọi lỗi khác (broker khởi động lại, mạng chập chờn) → chờ rồi kết nối lại. T12: restart RabbitMQ, worker in "ĐÃ KẾT NỐI LẠI" mà không cần khởi động lại tiến trình.

**b) `session` – một phiên kết nối.** Theo thứ tự:

1. Kết nối. Lần đầu dùng `rabbitmq.Dial` (thử 15 lần × 2 giây, vì container RabbitMQ cần vài giây mới nhận kết nối); các lần sau `amqp.Dial` một phát, vòng `Run` lo việc chờ.
2. Kịch bản (ii): `QueueExists` để biết queue riêng có mới không.
3. Khai báo: (i) `DeclareQueue`; (ii) `DeclareSubscription`.
4. `ch.Qos(1, 0, false)` – **prefetch = 1**: broker chỉ giao thông điệp tiếp theo khi tiến trình đã ack thông điệp trước. Worker bận không bị dồn, worker rảnh nhận việc tiếp (*fair dispatch*).
5. `ch.Consume(queue, instance, autoAck=false, …)` – **ack thủ công**. Thông điệp đã giao nằm ở trạng thái *Unacked* tới khi tiến trình ack. Tiến trình chết (kết nối đóng) khi còn Unacked → broker đưa thông điệp về queue, lần giao sau có `Redelivered = true`.
6. Ghi bản ghi `subscribed` (kèm binding, `new_queue`) – web và `verify` dùng để biết ai đang đăng ký gì, từ lúc nào.
7. Vòng `for/select` nhận từng thông điệp và gọi `process`.

**c) `process` – 5 nhánh.**

```go
ev, decodeErr := event.Decode(d.Body)
if decodeErr != nil {                       // ① sai hợp đồng
	record(evidence.Rejected, ...); d.Nack(false, false); return
}
record(evidence.Received, "")
err := w.handle(ev)
switch {
case err == nil:                            // ② thành công
	d.Ack(false); record(evidence.Processed, "")
case errors.Is(err, ErrDuplicate):          // ③ nhận trùng
	d.Ack(false); record(evidence.Duplicate, err.Error())
case !d.Redelivered:                        // ④ lỗi, lần đầu
	record(evidence.Requeued, ...); d.Nack(false, true)
default:                                    // ⑤ lỗi, đã là lần giao lại
	record(evidence.DeadLettered, ...); d.Nack(false, false)
}
```

| Nhánh | Khi nào | Lệnh AMQP | Kết quả | Ca kiểm thử |
|---|---|---|---|---|
| ① | JSON hỏng / thiếu trường / `credits ≤ 0` / `event_type` lạ | `Nack(requeue=false)` | Broker chuyển sang `academic.dlx` → `academic.dead-letter`, gắn header `x-death` | T3 |
| ② | Handler trả `nil` | `Ack` | Broker xóa thông điệp | T1, T4… |
| ③ | Handler báo đã xử lý `event_id` này | `Ack` | Không làm lại nghiệp vụ, chỉ xóa thông điệp | T11b |
| ④ | Lỗi xử lý, `Redelivered = false` | `Nack(requeue=true)` | Thông điệp về lại queue, thử lại một lần | (lỗi tạm thời) |
| ⑤ | Lỗi xử lý, `Redelivered = true` | `Nack(requeue=false)` | Vào dead-letter, tránh vòng lặp giao mãi | |

**Vì sao sai hợp đồng không thử lại?** Thông điệp hỏng thì giao lại bao nhiêu lần cũng hỏng; thử lại chỉ làm nghẽn queue (*poison message*).

**Hạn chế cần nói thật nếu bị hỏi:** nhánh ④/⑤ dùng cờ `Redelivered` làm bộ đếm. Cờ này cũng bật khi thông điệp được giao lại vì **worker trước chết** (không phải vì lỗi). Khi đó nếu xử lý lỗi lần đầu, thông điệp vào dead-letter luôn mà không được thử thêm. Cách chính xác hơn: đếm số lần thử bằng header riêng, hoặc dùng *retry queue* có TTL (thử lại sau 5 s, 30 s…).

**Sơ đồ at-least-once – hai thời điểm chết khác nhau:**

```mermaid
sequenceDiagram
    participant Q as finance.work
    participant W1
    participant DB as finance.db
    participant W2
    Q->>W1: giao ev-004 (Unacked)
    Note over W1: chết A: trước khi ghi CSDL (T2)
    W1->>DB: INSERT hóa đơn, COMMIT
    Note over W1: chết B: sau COMMIT, trước ack (T11)
    W1--xQ: kết nối đóng, không có ack
    Q->>W2: giao lại ev-004 (Redelivered = true)
    W2->>DB: đã có event_id? Có thì bỏ qua, ack
```

- **Chết A** (`-crash-on`, T2): chưa ghi gì; giao lại → xử lý đúng một lần. Không cần làm gì thêm.
- **Chết B** (`-crash-after`, T11): đã ghi hóa đơn mà chưa ack → giao lại → **ghi lần hai** nếu Finance không chống trùng (T11a: 2 hóa đơn), có chống trùng thì nhánh ③ (T11b).

RabbitMQ chỉ bảo đảm **giao ít nhất một lần** (*at-least-once*). "Xử lý đúng một lần" là việc của bên nhận.

### 3.3. `internal/finance/sqlite/repository.go` – chống trùng

**Schema:**

```sql
CREATE TABLE invoices (
	id INTEGER PRIMARY KEY AUTOINCREMENT, invoice_no TEXT, event_id TEXT NOT NULL, ...
);                                 -- event_id KHÔNG unique: để trình diễn được lỗi lập trùng (T11a)
CREATE TABLE processed_events (
	event_id TEXT PRIMARY KEY,     -- mỗi event_id đúng một dòng
	invoice_id INTEGER REFERENCES invoices(id), processed_by TEXT, processed_at TEXT
);
```

Nếu đặt `invoices.event_id` unique thì T11a không thể lập trùng, tức là không trình diễn được *vì sao* cần idempotent. Bảng `processed_events` là nơi chống trùng thật (mẫu *Idempotent Receiver*).

**`InsertInvoiceOnce`:**

```go
tx, err := r.db.BeginTx(ctx, nil)       // BEGIN IMMEDIATE (do _txlock=immediate): giữ khóa ghi ngay
defer tx.Rollback()                      // không làm gì nếu đã Commit
existing, err := scanInvoice(tx.QueryRowContext(ctx,
	`SELECT i.* FROM processed_events p JOIN invoices i ON i.id = p.invoice_id WHERE p.event_id = ?`, ...))
switch {
case err == nil:  return existing, finance.ErrAlreadyProcessed   // 1. đã xử lý: trả hóa đơn cũ
case !errors.Is(err, sql.ErrNoRows): return nil, err
}
insert(ctx, tx, inv)                                              // 2. chưa: ghi hóa đơn
tx.ExecContext(ctx, `INSERT INTO processed_events ...`, inv.EventID, inv.ID, ...)  //    và đánh dấu
return nil, tx.Commit()                                           //    cùng commit hoặc cùng hủy
```

Ba điểm phải nói được:

1. **Cùng một transaction.** Hóa đơn và dấu "đã xử lý" cùng thành công hoặc cùng mất. Không có trạng thái "có hóa đơn mà chưa đánh dấu" (sẽ lập trùng) hay "đã đánh dấu mà không có hóa đơn" (sẽ mất hóa đơn).
2. **`BEGIN IMMEDIATE` chống *check-then-act race*.** Hai tiến trình cùng xử lý một `event_id` (ví dụ relay gửi trùng và hai worker nhận cùng lúc): với `IMMEDIATE`, tiến trình thứ hai **chờ** khóa ghi ở ngay `BEGIN`, tới lượt thì `SELECT` đã thấy dòng của tiến trình thứ nhất → trả `ErrAlreadyProcessed`. Test `TestIdempotentUnderConcurrency`: 8 kết nối cùng xử lý một sự kiện → đúng 1 hóa đơn.
3. **Lỗi đi qua các tầng:** repository trả `finance.ErrAlreadyProcessed` (lỗi nghiệp vụ) → `cmd/finance-worker` đổi thành `consumer.ErrDuplicate` (tín hiệu cho tầng transport) → `consumer` ack và ghi `duplicate`. Nghiệp vụ không biết gì về AMQP – giống handler gRPC của item-service-go đổi `ErrNotFound` sang `codes.NotFound`.

### 3.4. Transactional Outbox – `academic.go`, `outbox.go`, `relay.go`, `sqlite/store.go`

**a) Vấn đề *dual write*.** Đăng ký phải làm hai việc: lưu CSDL Academic và gửi lên RabbitMQ. Hai hệ thống không có transaction chung:

| Thứ tự | Sự cố | Hậu quả |
|---|---|---|
| Lưu CSDL rồi publish | Broker ngừng / tiến trình chết sau khi lưu | Có lượt đăng ký mà Finance không bao giờ biết → **mất hóa đơn** |
| Publish rồi lưu CSDL | Lưu CSDL lỗi sau khi đã publish | Finance lập hóa đơn cho lượt đăng ký **không tồn tại** |

**Giải pháp:** chỉ ghi vào **một** hệ thống trong transaction – CSDL của chính Academic – gồm cả lượt đăng ký và thông điệp cần gửi (bảng `outbox`). Một tiến trình nền (relay) gửi dần các dòng outbox lên broker.

**b) `Sender.Send` – nhận yêu cầu.**

1. Khóa `s.mu`: một yêu cầu một lúc, giữ thứ tự sự kiện.
2. Chọn đích: (i) exchange `""`, routing key `finance.work`; (ii) exchange `academic.events`, routing key = `student.enrolled` hoặc `student.dropped`.
3. Tạo `event_id` dạng `ev-<mã lần gửi 4 ký tự>-<số thứ tự>`, ví dụ `ev-dfdf-006`.
4. `store.SaveWithOutbox`: `INSERT registrations` + `INSERT outbox` trong **một** transaction.
5. Ghi log `queued`, gọi `relay.Notify()` (đánh thức relay, không chặn), trả `Result{Queued: true}` → HTTP **202 Accepted** ("đã nhận, sẽ xử lý").

**c) `ClaimPending` – thuê dòng outbox (lease).**

```sql
UPDATE outbox SET lease_owner = ?, lease_until = ?          -- now + 30 s
WHERE id IN (SELECT id FROM outbox
             WHERE published_at IS NULL AND (lease_until IS NULL OR lease_until < ?)   -- chưa ai thuê, hoặc hết hạn
             ORDER BY id LIMIT ?)                                                       -- 50 dòng cũ nhất
```

Có thể có hai tiến trình Academic cùng chạy (bản HTTP và bản dòng lệnh `-n 12`). Lease bảo đảm mỗi dòng chỉ một relay gửi trong 30 giây. Relay chết giữa chừng → lease hết hạn → relay khác (hoặc chính nó sau khi bật lại) nhận tiếp. **Không mất sự kiện, chỉ chậm tối đa 30 giây.**

**d) `flush` – gửi một lô.**

```go
msgs, _ := r.store.ClaimPending(ctx, r.owner, relayBatch, relayLease)   // ≤ 50 dòng, 30 s
defer r.store.Release(context.Background(), r.owner)                    // trả lại phần chưa gửi
for _, m := range msgs {
	r.pub.Do(declareFor(m.Mode))                    // khai báo đích (một lần mỗi kịch bản)
	if err := r.pub.Publish(...); err != nil {
		r.store.MarkFailed(ctx, m.ID, err.Error())  // attempts+1, ghi last_error
		return sent, err                            // DỪNG LÔ: giữ thứ tự
	}
	r.store.MarkPublished(ctx, m.ID)                // published_at = now
	r.evlog.Write(... Status: evidence.Published ...)
}
```

- **Gửi tuần tự, dừng ở lỗi đầu tiên:** nếu bỏ qua dòng lỗi và gửi dòng sau, sự kiện sau tới trước sự kiện trước. Dừng lô thì lần sau thử lại từ chính dòng đó.
- **`MarkPublished` lỗi sau khi đã gửi:** lần sau gửi lại → trùng → bên nhận idempotent lo.

**e) `Run` – vòng lặp của relay.**

- `flush` gửi đủ 50 dòng (lô đầy) → gửi lô tiếp **ngay**, không nghỉ.
- Không còn gì → chờ tín hiệu `wake` (từ `Notify`) hoặc tối đa 1 giây (quét định kỳ phòng khi lỡ tín hiệu).
- Lỗi (broker ngừng) → log "outbox: chưa gửi được … N sự kiện chờ", chờ 1, 2, 4, 8, 10 giây rồi thử lại.

**f) Kết nối lười.** Publisher của Academic chỉ kết nối khi relay cần gửi; Academic **khởi động được cả khi RabbitMQ chưa chạy**.

```mermaid
sequenceDiagram
    participant B as Trình duyệt
    participant A as Academic
    participant DB as academic.db
    participant R as Relay
    participant MQ as RabbitMQ
    Note over MQ: đang ngừng (docker stop)
    B->>A: POST đăng ký
    A->>DB: INSERT registrations + outbox (1 transaction)
    A-->>B: 202 Accepted
    R->>MQ: Publish
    MQ--xR: lỗi kết nối
    R->>DB: MarkFailed (attempts+1), chờ 1, 2, 4… giây
    Note over MQ: docker start
    R->>MQ: Publish lại
    MQ-->>R: confirm
    R->>DB: MarkPublished
```

**Đảm bảo cuối cùng (T13):** dừng broker, gọi API 4 lần → cả 4 lần trả 202, outbox giữ 4 dòng; bật broker → relay gửi bù, W1 xử lý 4/4.

---

## 4. Các phần ○ – đủ để giải thích thiết kế

### 4.1. `internal/event/event.go` – hợp đồng thông điệp

- Thứ duy nhất các service dùng chung là **cấu trúc JSON** này. Đổi code bên trong một service không ảnh hưởng service khác, miễn giữ hợp đồng.
- `Validate` từ chối: thiếu `event_id`; `event_type` không thuộc `student.enrolled` / `student.dropped`; `schema_version` mới hơn bản consumer hỗ trợ; thiếu `student_id` / `course_id`; `credits ≤ 0`.
- **Tolerant reader:** `Decode` **không** từ chối trường lạ. Academic thêm trường mới → consumer cũ vẫn chạy.
- **`schema_version`:** chỉ tăng khi đổi không tương thích (đổi tên, xóa trường, đổi kiểu). Consumer gặp phiên bản mới hơn thì từ chối (vào dead-letter) thay vì hiểu sai dữ liệu.

### 4.2. `internal/finance` – nghiệp vụ

- `Repository` là **interface khai báo ở `finance`** (nơi dùng), cài đặt ở `finance/sqlite`. Đổi sang PostgreSQL chỉ cần viết `finance/postgres` và sửa một dòng trong `cmd/finance-worker/main.go`.
- `Service.CreateInvoice` tính học phí (`tuition.Fee`: 450.000 đ × số tín chỉ) và gọi `InsertInvoiceOnce` (hoặc `InsertInvoice` khi chạy `-idempotent=false`).

### 4.3. `internal/infra/sqlitedb/sqlitedb.go` – mở SQLite

| Cấu hình | Để làm gì |
|---|---|
| `journal_mode(WAL)` | Người đọc không chặn người ghi: `verify` đọc trong lúc worker ghi |
| `busy_timeout(10000)` | Tiến trình đến sau **chờ** khóa ghi tối đa 10 s thay vì báo lỗi ngay |
| `_txlock=immediate` | Mọi transaction lấy khóa ghi ngay từ `BEGIN` (mục 3.3) |
| `SetMaxOpenConns(1)` | SQLite chỉ một bên ghi tại một thời điểm; nhiều kết nối trong một tiến trình chỉ tăng tranh chấp |
| Thử lại khi `SQLITE_BUSY` lúc mở | Xem mục 7.1 – lỗi đã gặp thật |

Thư viện `modernc.org/sqlite` viết thuần Go → build tĩnh `CGO_ENABLED=0`, chép sang VPS chạy luôn.

### 4.4. `cmd/verify` – đối chiếu

Đọc log của một lần gửi (`-run <mã>`) và CSDL Finance, in bảng từng sự kiện:

- Kịch bản (i): mỗi sự kiện đúng một `processed` **và** đúng một hóa đơn trong CSDL.
- Kịch bản (ii): mỗi subscriber có bản sao của **đúng** những sự kiện khớp binding (dùng `TopicMatch`); `–` không đăng ký, `·` tham gia sau lần gửi.

**Vì sao đếm CSDL?** T11a: nhật ký ack báo 6/6 "đúng một lần" (mỗi sự kiện chỉ một lần ack), nhưng CSDL có 2 hóa đơn cho `ev-7f68-004` vì W1 đã ghi rồi mới chết. Chỉ nhìn nhật ký thì không thấy lỗi.

### 4.5. `cmd/finance-worker/main.go` – nối các tầng

```go
repo, _ := sqlite.Open(cfg.FinanceDB)                 // CSDL
svc := finance.NewService(repo, *idempotent)          // nghiệp vụ
consumer.Run(ctx, consumer.Options{Queue: rabbitmq.WorkQueue, Prefetch: 1, ...},
	func(ev event.Event) error {                       // handler
		inv, err := svc.CreateInvoice(ctx, ev, *id)
		if errors.Is(err, finance.ErrAlreadyProcessed) {
			return fmt.Errorf("%w: ...", consumer.ErrDuplicate)
		}
		return err
	})
```

Cờ giả lập sự cố: `-crash-on N` chết **trước** khi lập hóa đơn của thông điệp thứ N; `-crash-after N` chết **sau** khi lập, trước khi ack; `-idempotent=false` tắt chống trùng. `signal.NotifyContext` hủy `ctx` khi Ctrl+C / SIGTERM → `consumer.Run` trả về êm.

---

## 5. Cấu trúc code theo khuôn game-service-go

| game-service-go | Dự án này | Vai trò |
|---|---|---|
| `cmd/api/main.go` | `cmd/*/main.go` | main mỏng: config → nối tầng → chạy → dừng êm |
| `internal/config` | `internal/config` | struct cấu hình, fail fast |
| `internal/infra/bus` (Redis/NATS) | `internal/infra/rabbitmq` | hạ tầng nhắn tin |
| `internal/transport/ws` | `internal/transport/consumer` | biến dữ liệu vào thành lời gọi nghiệp vụ |
| `internal/game/player` (Service struct) | `internal/finance`, `internal/academic` | nghiệp vụ, không biết transport |
| `var _ BusInterface = (*Bus)(nil)` | `var _ finance.Repository = (*Repository)(nil)` | kiểm tra lúc biên dịch |

Khác biệt có chủ ý: truyền `ctx` từ `signal.NotifyContext` xuống `consumer.Run` (giải quyết TODO "anti pattern `context.Background()`" trong `app.Run` của game-service-go); log dạng chữ `log.Printf` vì log terminal là thứ trình chiếu, còn bản ghi cho máy đọc đã có ở `logs/*.jsonl`.

---

## 6. Vận hành trên VPS

### 6.1. Bố trí

```
VPS (dùng chung nhiều dự án – chỉ đụng tới thht27-* và nmtht-rabbitmq)
├─ docker: nmtht-rabbitmq (chỉ nghe 127.0.0.1:5672 và 15672), volume dữ liệu
├─ pm2 namespace thht27: academic(18027) dashboard(18028) W1 W2 W3
│                        finance notification analytics game web(3027)
├─ /root/thht-27: mã nguồn (git) + bin/ + web-dist/ + .env + logs/ + state/
│     .env chứa RABBITMQ_USER, RABBITMQ_PASS – KHÔNG có trên git
└─ nginx (repo nginx-service, CI tự deploy khi push master)
     thht27.dangpham.id.vn :80  → xác thực Let's Encrypt + chuyển sang https
     thht27.dangpham.id.vn :443 → "/" : 3027 ; "/api/*" : 18028 ("/api/stream" không đệm – SSE)
   chứng chỉ: /etc/letsencrypt/thht27 (cấu hình riêng), gia hạn bằng /etc/cron.d/thht27-cert-renew
```

### 6.2. Lệnh hay dùng (SSH vào VPS, `cd /root/thht-27`)

| Việc | Lệnh |
|---|---|
| Xem 10 tiến trình | `pm2 ls` |
| Xem log một tiến trình | `pm2 logs thht27-W1 --lines 50` |
| Giết worker (demo T2) | `pm2 sendSignal SIGKILL thht27-W1` (pm2 tự bật lại sau 3 s) |
| Tắt / bật subscriber (demo T5) | `pm2 stop thht27-notification` / `pm2 start thht27-notification` |
| Dừng / bật RabbitMQ (demo T13) | `docker stop nmtht-rabbitmq` / `docker start nmtht-rabbitmq` |
| Xem queue | `docker exec nmtht-rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers` |
| Xem binding | `docker exec nmtht-rabbitmq rabbitmqctl list_bindings source_name destination_name routing_key` |
| Reset dữ liệu demo về 0 | `bash scripts/reset-demo.sh --pm2` |
| Chạy 14 ca kiểm thử | `pm2 stop deploy/ecosystem.config.js && bash scripts/e2e.sh; pm2 startOrReload deploy/ecosystem.config.js`, rồi reset demo |
| Mở trang quản trị RabbitMQ | Trên máy mình: `ssh -L 15672:127.0.0.1:15672 root@<ip VPS>` → <http://localhost:15672>, tài khoản trong `.env` |

### 6.3. Deploy

1. Máy mình cần Go 1.25 và Node 20. Giao diện lấy từ nhánh `main` của repo `thht-27-fe` – Đức push xong là đủ.
2. `git push` lên `main` (VPS sẽ `git reset --hard origin/main`).
3. `make deploy VPS=root@<ip VPS>`: tải giao diện từ `thht-27-fe` về `.fe/`, build Go bản Linux tĩnh và giao diện (`make release` → `release.tar.gz`), chép sang VPS, chạy `scripts/deploy-remote.sh` (giải nén, thay `bin/` và `web-dist/`, `docker compose up -d --wait`, `pm2 startOrReload`, kiểm tra sống). Khóa SSH mặc định `~/.ssh/id_ed25519_vps`.

Build trên máy mình chứ không build trên VPS vì VPS dùng chung, ít RAM. GitHub Actions đã có job deploy nhưng **cần thêm secrets** `VPS_HOST`, `VPS_SSH_KEY` (khóa `~/.ssh/id_ed25519_cicd`, đã được VPS chấp nhận) thì job mới chạy.

Hai repo: backend `thht-27` và giao diện `thht-27-fe`. Giao diện **không** nằm trong repo backend; `make fe` tải nó về `.fe/` khi build. Build từ bản giao diện đang sửa trên máy: `make release FE_DIR=../thht-27-fe`. Sau khi chuyển quyền `thht-27-fe` cho Đức, link cũ vẫn được GitHub chuyển hướng; nên sửa `FE_REPO` trong `Makefile` sang link mới cho rõ ràng.

### 6.4. Sự cố khi trình diễn

| Hiện tượng | Kiểm tra | Xử lý |
|---|---|---|
| Web "Mất kết nối" | `pm2 ls` – dashboard có online? | `pm2 restart thht27-dashboard`, tải lại trang |
| Bấm gửi mà không có chấm chạy | `pm2 logs thht27-academic` | `pm2 restart thht27-academic` |
| Worker không nhận việc | `rabbitmqctl list_queues` – consumers của `finance.work` | `pm2 restart thht27-W1 thht27-W2 thht27-W3` |
| Quên bật lại broker | `docker ps` | `docker start nmtht-rabbitmq`, chờ 15 s: worker tự kết nối lại, outbox tự gửi bù |
| Số liệu quá nhiều, khó nhìn | – | `bash scripts/reset-demo.sh --pm2` |

---

## 7. "Em đã gặp khó khăn gì?" – chuyện thật để kể

### 7.1. `SQLITE_BUSY` khi ba worker khởi động cùng lúc

Lần chạy e2e đầu tiên trên VPS, T1 chỉ có W1, W2 nhận việc. Đọc log W3: chết lúc mở CSDL với `SQLITE_BUSY`. Nguyên nhân: W1–W3 cùng bật WAL và tạo bảng trên **một file mới**. Khi hai kết nối cùng muốn nâng khóa đọc lên khóa ghi, SQLite trả `SQLITE_BUSY` **ngay lập tức** (không chờ `busy_timeout`) để tránh deadlock. Sửa: `sqlitedb.Open` thử lại phần khởi tạo tối đa 15 s; thêm test `TestConcurrentOpenOnFreshDB` trong `internal/finance/sqlite` (6 kết nối × 20 vòng); siết T1 bắt buộc đủ 3 worker.

### 7.2. Healthcheck báo sống quá sớm

T8 (restart broker rồi đếm thông điệp) thỉnh thoảng đọc số liệu khi broker chưa sẵn sàng. Nguyên nhân: healthcheck `rabbitmq-diagnostics ping` trả lời khi máy ảo Erlang sống, **trước** khi ứng dụng RabbitMQ chạy xong. Đổi sang `check_running` và thêm hàm `wait_broker` trong `e2e.sh`.

### 7.3. Nhật ký nói "đúng", CSDL nói "sai"

Ban đầu `verify` chỉ đọc nhật ký ack. Khi làm T11a (chết sau khi ghi, trước khi ack), nhật ký vẫn báo mỗi sự kiện một lần ack, trông như ĐẠT. Phải đếm hóa đơn trong CSDL mới thấy trùng. Bài học: kiểm chứng ở **nơi dữ liệu cuối cùng nằm**, không ở tín hiệu trung gian.

---

## 8. Tự kiểm tra (trả lời thành tiếng, rồi mới xem mục 9)

1. Vẽ lại sơ đồ mục 1.3.
2. Thông điệp bị xóa khỏi queue vào lúc nào? Kể 5 nhánh của `process`.
3. Vì sao T11a "KHÔNG ĐẠT" lại là kết quả đúng mong đợi?
4. Nếu bỏ `_txlock=immediate` thì có lập trùng hóa đơn không?
5. Relay chết khi đang giữ lease thì sự kiện có mất không? Bao lâu thì được gửi?
6. Vì sao relay dừng cả lô khi một thông điệp gửi lỗi?
7. Publisher confirm khác ack của consumer thế nào?
8. Prefetch = 1 để làm gì? Đặt prefetch = 100 thì T1 và T2 thay đổi thế nào?
9. Thêm sự kiện `payment.completed`: subscriber nào tự động nhận? Phải sửa những file nào?
10. Đổi Finance sang PostgreSQL: sửa những file nào, không phải sửa file nào?
11. Subscriber mới bật hôm nay có nhận được sự kiện hôm qua không? Vì sao?
12. Có đảm bảo thứ tự sự kiện không?
13. Vì sao giao diện là repo riêng, còn 9 chương trình Go lại chung một repo?

---

## 9. Đáp án gợi ý

1. Xem mục 1.3. Tối thiểu phải có: Academic ghi CSDL + outbox → relay publish có confirm → (i) một queue, nhiều worker / (ii) exchange topic chép vào queue riêng theo binding → consumer ack sau khi xử lý → Finance ghi hóa đơn + `processed_events` cùng transaction.
2. Chỉ khi consumer **ack** (handler trả `nil` hoặc `ErrDuplicate`). Năm nhánh: sai hợp đồng → dead-letter; thành công → ack; trùng → ack; lỗi lần đầu → requeue; lỗi lần giao lại → dead-letter.
3. T11a cố ý tắt chống trùng để **chứng minh vấn đề tồn tại**: worker chết sau khi ghi, trước khi ack → giao lại → hóa đơn thứ hai. `verify` phát hiện được (KHÔNG ĐẠT) nghĩa là công cụ kiểm chứng hoạt động; ca kiểm thử đạt khi kết quả đúng như dự đoán. T11b bật chống trùng và cho kết quả ĐẠT.
4. Vẫn không lập trùng, nhưng kém sạch. Hai transaction cùng đọc "chưa có" rồi cùng muốn ghi; SQLite chỉ cho một bên ghi, bên kia nhận lỗi (`SQLITE_BUSY`, vì ảnh chụp dữ liệu nó đọc đã cũ) và rollback; `PRIMARY KEY` của `processed_events` cũng chặn dòng thứ hai. Bên thua đi nhánh ④ (requeue), lần giao lại mới thành `duplicate`. Với `IMMEDIATE`, bên thứ hai chờ ở `BEGIN` và thấy ngay dòng đã có. Bài học: chốt chặn thật là **ràng buộc duy nhất + transaction**; trên CSDL khác mà thiếu ràng buộc duy nhất thì sẽ trùng thật.
5. Không mất: dòng outbox vẫn `published_at IS NULL`. Sau tối đa 30 giây lease hết hạn, relay khác (hoặc relay vừa bật lại) thuê và gửi. Nếu relay đã gửi mà chưa kịp `MarkPublished` thì sẽ gửi lại → bên nhận idempotent.
6. Để giữ thứ tự: nếu bỏ qua dòng lỗi, sự kiện sau sẽ tới trước sự kiện trước. Dừng lô thì lần sau thử lại từ chính dòng lỗi.
7. **Publisher confirm**: broker → producer, "tôi đã nhận và lưu thông điệp" (Academic mới được `MarkPublished`). **Consumer ack**: consumer → broker, "tôi xử lý xong, xóa đi". Hai chiều khác nhau, bảo vệ hai đoạn khác nhau của đường đi.
8. Mỗi worker giữ tối đa một thông điệp chưa ack → chỉ worker **rảnh** mới nhận việc tiếp (*fair dispatch*). Prefetch = 100: broker đẩy thông điệp cho các worker xoay vòng **bất kể** worker đó đang bận hay rảnh. Ba worker cùng tốc độ thì T1 vẫn ra 4/4/4, nhưng một worker chậm sẽ bị dồn phần của nó trong khi worker nhanh ngồi không; nếu thông điệp đã nằm sẵn trong queue khi worker đầu tiên kết nối (như T7–T8), worker đó ôm hết. Khi một worker chết (T2), **toàn bộ** thông điệp nó đang giữ chưa ack đều được giao lại, không chỉ một.
9. Analytics (`#`) tự nhận. Finance, Notification (`student.*`) **không** nhận vì `payment.completed` không bắt đầu bằng `student`. Game không. Sửa: thêm hằng số và kiểu dữ liệu trong `internal/event/event.go` (`Types`), phía phát sự kiện, và handler của subscriber nào muốn xử lý (bind thêm `payment.*`). Topology broker không phải sửa tay.
10. Viết `internal/finance/postgres` cài đặt `finance.Repository` (bảng `processed_events` vẫn có `PRIMARY KEY`, transaction dùng `SELECT … FOR UPDATE` hoặc `INSERT … ON CONFLICT DO NOTHING` thay cho `BEGIN IMMEDIATE`); sửa dòng mở CSDL trong `cmd/finance-worker/main.go` và `cmd/verify/main.go` (đếm hóa đơn). Không sửa: `internal/finance` (nghiệp vụ), `consumer`, `rabbitmq`, Academic, các subscriber (chúng không dùng CSDL Finance).
11. Không. Exchange không lưu thông điệp; nó chỉ chép vào những queue **đang tồn tại** lúc publish. Queue của subscriber mới được tạo khi nó bật lần đầu. `verify` đánh dấu "· chưa tham gia" (T6). Muốn đọc lại quá khứ thì phải dùng log bền như Kafka hoặc RabbitMQ Streams.
12. Relay gửi theo đúng thứ tự ghi. Nhưng khi nhiều worker cùng xử lý và có giao lại, thứ tự **hoàn thành** có thể đảo: T2 có `ev-dfdf-006` được giao lại nên xong sau `007`. Muốn giữ thứ tự theo từng sinh viên: chia queue theo khóa (consistent hash exchange), mỗi queue một consumer (báo cáo mục 6.3).
13. Giao diện do Đức sở hữu, deploy độc lập (Vercel) và chỉ nói chuyện với backend qua HTTP – tách repo theo ranh giới sở hữu và deploy. 9 chương trình Go là tiến trình riêng khi chạy (chỉ giao tiếp qua RabbitMQ – điều đề yêu cầu) nhưng dùng chung `internal/event`, `internal/infra/rabbitmq`, `internal/transport/consumer`; tách repo thì phải phát hành các gói đó thành module có phiên bản. Tách repo khi mỗi service do một nhóm riêng phát triển và deploy độc lập, như Backend_NRO.

---

## Phụ lục – Đọc thêm cho bản thân (không cần cho bảo vệ)

Nếu muốn hiểu sâu hơn các lựa chọn ở trên, cuốn *Designing Data-Intensive Applications* (bản PDF trên máy) có chương 11 *Stream Processing*: các mục *Messaging systems* (chia việc và phát bản sao, ack và giao lại), *Keeping systems in sync* (dual writes), *Fault tolerance* (idempotence); và chương 4 *Modes of Data Flow*. Phần này chỉ để tự học, không đưa vào báo cáo.
