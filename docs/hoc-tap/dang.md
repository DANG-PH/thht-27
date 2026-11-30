# Tài liệu học – Đăng
## Backend Go, độ tin cậy, triển khai

Mục tiêu: hiểu sâu từng dòng của luồng tích hợp, tự trả lời được mọi câu hỏi "nếu … thì sao?", và vận hành được hệ thống trên VPS. Đọc kèm [báo cáo](../bao-cao.md) mục 3 và 6, [câu hỏi vấn đáp](../van-dap.md).

---

## 1. Một sự kiện đi từ đầu tới cuối

```
Trình duyệt ── POST /api/send ──► nginx ──► Dashboard (Go) ── POST /api/enroll ──► Academic
                                                                                    │
  internal/academic/academic.go  Sender.Send:                                       │
    BEGIN; INSERT registrations; INSERT outbox; COMMIT   (state/academic.db)  ◄─────┘
    ghi nhật ký "queued"; relay.Notify(); trả 202
  internal/academic/relay.go     Relay.flush:
    ClaimPending (lease 30s) → Do(declare) → Publish (persistent, chờ confirm)
    → MarkPublished → ghi nhật ký "published"
                         │
        ┌────────────────┴──────────────────┐
  (i) default exchange, key finance.work    (ii) exchange academic.events, key = event_type
        │                                         │ chép vào MỌI queue có binding khớp
  queue finance.work                        finance.events / notification.events /
        │ prefetch 1, mỗi msg → 1 worker    analytics.events / game.events
  internal/transport/consumer/consumer.go  worker.process:
    Decode (sai hợp đồng → Nack(false,false) → DLQ)
    ghi "received" → handler(ev)
       nil              → Ack → ghi "processed"
       ErrDuplicate     → Ack → ghi "duplicate"
       lỗi, lần đầu     → Nack(requeue=true) → ghi "requeued"
       lỗi, đã giao lại → Nack(requeue=false) → DLQ → ghi "dead-lettered"
  cmd/finance-worker → finance.Service.CreateInvoice → sqlite.InsertInvoiceOnce (state/finance.db)
```

Nhật ký `logs/*.jsonl` (mỗi tiến trình một file) là nguồn dữ liệu cho cả `cmd/verify` và trang web.

---

## 2. Thứ tự đọc code (khoảng 3.400 dòng Go không tính test, trong đó nhiều chú thích)

Không cần thuộc từng dòng. **Bắt buộc** (★): giải thích được từng nhánh if/switch, vì thầy hỏi sâu ở đây. **Nên** (○): nói được file làm gì và vì sao thiết kế vậy. **Lướt** (·): biết file tồn tại và vai trò.

| # | Mức | File | Câu hỏi phải trả lời được sau khi đọc |
|---|---|---|---|
| 1 | · | `internal/config/config.go` | Vì sao "fail fast"? Thứ tự ưu tiên biến môi trường / `.env` / mặc định? |
| 2 | ○ | `internal/event/event.go` | Trường nào bắt buộc? Tolerant reader là gì? Khi nào tăng `schema_version`? |
| 3 | ★ | `internal/infra/rabbitmq/rabbitmq.go` | Vì sao mọi khai báo qua một chỗ (`PRECONDITION_FAILED`)? `QueueExists` dùng channel tạm vì sao? `Publisher.Do` thử lại khi nào? `TopicMatch` đúng quy tắc `*`/`#` thế nào? |
| 4 | ★ | `internal/transport/consumer/consumer.go` | Khi nào ack, nack requeue, nack không requeue? `Run` kết nối lại thế nào, lỗi nào thì dừng hẳn (`isFatal`)? Bản ghi `subscribed` để làm gì? |
| 5 | ○ | `internal/finance/*` | Vì sao `Repository` là interface đặt ở `finance` mà không ở `sqlite`? Vì sao `Service` là struct? |
| 6 | ★ | `internal/finance/sqlite/repository.go` | `InsertInvoiceOnce` làm gì trong một transaction? Vì sao `invoices.event_id` **không** unique? |
| 7 | ○ | `internal/infra/sqlitedb/sqlitedb.go` | WAL, `busy_timeout`, `_txlock=immediate` để làm gì? Vì sao vẫn phải thử lại khi `SQLITE_BUSY`? |
| 8 | ★ | `internal/academic/outbox.go`, `relay.go`, `sqlite/store.go` | Dual write là gì? Lease giải quyết gì? Vì sao gửi tuần tự và dừng lô khi lỗi? |
| 9 | ○ | `cmd/verify/main.go` | Vì sao phải đối chiếu CSDL, không chỉ nhật ký ack? "– (không đăng ký)" và "· (chưa tham gia)" tính thế nào? |
| 10 | · | `cmd/dashboard/*` | Vì sao chỉ đọc? Trình duyệt chậm thì sao (bỏ khung, không treo)? |

Sau đó đọc các `cmd/*/main.go` (·, mỗi file vài chục dòng – nối các tầng lại), `scripts/e2e.sh` (·) và `web/` (· – phần của Đức).

**Đọc thêm DDIA** (bản PDF trên máy): chương 11 *Stream Processing* – các mục *Messaging systems*, *Keeping systems in sync* (dual writes), *Fault tolerance* (idempotence); chương 4 *Modes of Data Flow*. Đối chiếu với báo cáo mục 2.11. Bản trên máy là bản phát hành sớm, chưa có chương 12 (*end-to-end argument*, *operation identifiers*).

---

## 3. Các cơ chế – giải thích để nói khi bảo vệ

### 3.1. Ack, giao lại, prefetch

- `ch.Consume(..., autoAck=false)`: thông điệp giao xong ở trạng thái **Unacked** tới khi `d.Ack`.
- Kết nối của consumer đóng khi còn Unacked → broker đưa lại vào queue, lần giao sau `Redelivered = true` (T2).
- `ch.Qos(1, 0, false)`: mỗi consumer giữ tối đa 1 thông điệp chưa ack → worker chậm không bị dồn (T1 chia đều 4/4/4).

### 3.2. Dead-letter và thử lại

- Mọi queue nghiệp vụ khai báo `x-dead-letter-exchange = academic.dlx` (`queueArgs`).
- `Nack(false, false)` → broker chuyển thông điệp sang `academic.dlx` (fanout) → `academic.dead-letter`, gắn header `x-death` (queue gốc, lý do, số lần).
- Chính sách: sai hợp đồng → DLQ ngay (thử lại vô ích); lỗi xử lý → thử lại **một lần** nhờ `requeue=true`, lần giao lại vẫn lỗi → DLQ. Hạn chế: worker chết rồi thông điệp được giao lại (Redelivered) mà lỗi thì vào DLQ luôn, không được thử thêm – muốn chính xác hơn thì đếm số lần thử bằng header riêng hoặc delayed retry queue.

### 3.3. At-least-once và idempotent consumer

Hai thời điểm chết khác nhau:

```
nhận ──► [chết A] ──► lập hóa đơn (COMMIT) ──► [chết B] ──► ack
```

- Chết A (T2, `-crash-on`): chưa ghi gì, giao lại → xử lý một lần. Không cần làm gì thêm.
- Chết B (T11, `-crash-after`): đã ghi hóa đơn, chưa ack → giao lại → **ghi lần hai** nếu không idempotent.

`InsertInvoiceOnce` (BEGIN IMMEDIATE):

1. `SELECT … FROM processed_events JOIN invoices WHERE event_id = ?` → có rồi: trả hóa đơn cũ + `ErrAlreadyProcessed` (rollback).
2. Chưa có: `INSERT invoices`, `INSERT processed_events(event_id PK, invoice_id)`, `COMMIT`.

`_txlock=immediate` giữ khóa ghi từ bước 1 tới commit, nên hai worker không thể cùng thấy "chưa có" rồi cùng ghi (check-then-act race). Test: 8 kết nối cùng xử lý một sự kiện → đúng 1 hóa đơn.

Service đổi `finance.ErrAlreadyProcessed` → `consumer.ErrDuplicate` ở `cmd/finance-worker` – nghiệp vụ không biết gì về AMQP (giống handler bên item-service-go đổi `ErrNotFound` sang `codes.NotFound`).

### 3.4. Transactional Outbox

Vấn đề dual write: lưu CSDL và publish là hai hệ thống, không có transaction chung. Giải pháp:

- `Sender.Send` chỉ ghi CSDL (registrations + outbox, một transaction) → trả **202**.
- `Relay`: `ClaimPending` đặt `lease_owner/lease_until` cho tối đa 50 dòng chưa gửi (theo `id`) → publish từng dòng → `MarkPublished`. Lỗi → `MarkFailed` (attempts+1) và dừng lô → `Release` phần còn lại → chờ 1, 2, 4… tối đa 10 giây.
- Lease: hai tiến trình Academic (HTTP và dòng lệnh) không gửi trùng; tiến trình chết thì lease hết hạn, tiến trình khác nhận lại.
- Gửi trùng vẫn có thể (chết sau publish, trước `MarkPublished`) → bên nhận idempotent.
- Publisher kết nối **lười**: Academic khởi động được khi broker chưa chạy.

### 3.5. Tự kết nối lại

`consumer.Run` lặp `session()`: lỗi kết nối → chờ 1, 2, 4, 8, 10 giây rồi `amqp.Dial` lại, khai báo lại queue/binding, consume lại. Lỗi cấu hình (`ACCESS_REFUSED`, `PRECONDITION_FAILED`, `NOT_ALLOWED`) thì dừng hẳn. Publisher: `channelLocked` mở lại connection/channel khi đã đóng, `Do` thử thêm một lần. T12: broker restart → "ĐÃ KẾT NỐI LẠI" sau ~15 giây.

### 3.6. Lỗi thật đã gặp và sửa: SQLITE_BUSY khi khởi động đồng thời

Lần chạy e2e đầu trên VPS: T1 chỉ có W1, W2 nhận việc. Nguyên nhân: W1–W3 cùng bật WAL và tạo bảng trên file mới; SQLite trả `SQLITE_BUSY` **ngay** (không chờ `busy_timeout`) khi hai kết nối cùng muốn nâng khóa đọc lên khóa ghi, để tránh deadlock → W3 chết. Sửa: `sqlitedb.Open` thử lại phần khởi tạo; thêm test 6 kết nối × 20 vòng; T1 bắt buộc đủ 3 worker. Câu chuyện này đáng kể khi thầy hỏi "gặp khó khăn gì".

---

## 4. Cấu trúc code theo khuôn game-service-go

| game-service-go | Dự án này | Vai trò |
|---|---|---|
| `cmd/api/main.go` | `cmd/*/main.go` | main mỏng: config → nối tầng → chạy → dừng êm |
| `internal/config` | `internal/config` | config struct, fail fast |
| `internal/infra/bus` (Redis/NATS) | `internal/infra/rabbitmq` | hạ tầng nhắn tin |
| `internal/transport/ws` | `internal/transport/consumer` | biến dữ liệu vào thành lời gọi nghiệp vụ |
| `internal/game/player` (Service struct) | `internal/finance`, `internal/academic` | nghiệp vụ, không biết transport |
| `var _ BusInterface = (*Bus)(nil)` | `var _ finance.Repository = (*Repository)(nil)` | kiểm tra lúc biên dịch |

Khác biệt có chủ ý: dùng `signal.NotifyContext` truyền `ctx` xuống `consumer.Run` (giải quyết TODO "anti pattern `context.Background()`" trong `app.Run` của game-service-go); giữ `log.Printf` dạng chữ thay vì slog JSON vì log terminal là thứ trình chiếu – bản ghi máy đọc đã có ở `logs/*.jsonl`.

---

## 5. DevOps

```
VPS <ip VPS> (dùng chung nhiều dự án)
├─ docker: nmtht-rabbitmq (127.0.0.1:5672, 15672), volume rabbitmq-data
├─ pm2 namespace thht27: academic(18027) dashboard(18028) W1 W2 W3 finance notification analytics game web(3027)
├─ /root/thht-27: git checkout + bin/ + web-dist/ + .env (mật khẩu RabbitMQ, không có trên git) + logs/ + state/
└─ nginx (repo nginx-service, CI tự deploy khi push master)
     thht27.dangpham.id.vn :80  → ACME webroot + chuyển https
     thht27.dangpham.id.vn :443 → / : 3027 ; /api/stream, /api/* : 18028 (SSE không đệm)
   cert: /etc/letsencrypt/thht27 (config riêng), cron /etc/cron.d/thht27-cert-renew (webroot, chỉ reload)
```

- Deploy: `make release` (máy dev hoặc GitHub Actions) → chép `release.tar.gz` → `scripts/deploy-remote.sh` (giải nén vào thư mục tạm, thay `bin/` và `web-dist/`, `docker compose up -d --wait`, `pm2 startOrReload`, kiểm tra sống).
- CI/CD: workflow đã có; **cần thêm secrets** `VPS_HOST`, `VPS_SSH_KEY` thì job deploy mới chạy (khóa `~/.ssh/id_ed25519_cicd`, nhãn `ci-cd-deploy`, đã được VPS chấp nhận).
- Repo FE riêng `thht-27-fe` (cho Đức deploy Vercel) tách từ `web/` bằng `git subtree`: `make fe-push` (web/ → thht-27-fe), `make fe-pull` (thht-27-fe → web/). Chạy `fe-pull` trước `make release` nếu Đức vừa sửa giao diện.
- Chạy e2e trên VPS: `pm2 stop deploy/ecosystem.config.js && bash scripts/e2e.sh; pm2 startOrReload deploy/ecosystem.config.js`.
- Healthcheck RabbitMQ dùng `rabbitmq-diagnostics check_running` (không dùng `ping`: ping trả lời trước khi app sẵn sàng – từng làm T8 đọc số liệu quá sớm).
- Cert tách riêng vì `certbot renew` chung dùng standalone + hook dừng nginx; webroot của thht27 cần nginx đang chạy.

---

## 6. Tự kiểm tra

1. Vẽ lại sơ đồ mục 1 không nhìn tài liệu.
2. Giải thích vì sao T11a "KHÔNG ĐẠT" lại là kết quả **đúng mong đợi**.
3. Nếu bỏ `_txlock=immediate` thì T11b còn đúng không? Trường hợp nào sai?
4. Relay chết khi đang giữ lease 30 giây thì sự kiện có mất không? Bao lâu thì được gửi?
5. Thêm sự kiện `payment.completed`: những subscriber nào tự động nhận? Cần sửa file nào?
6. Đổi Finance sang PostgreSQL: sửa những file nào, không phải sửa file nào?
