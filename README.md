# Chủ đề 07 – Tích hợp theo mô hình Message Queue và Publish/Subscribe

Academic phát sự kiện `student.enrolled` / `student.dropped` qua **RabbitMQ** theo **hai kịch bản độc lập**:

- **(i) Message Queue:** một queue `finance.work`, ba Finance Worker cùng đọc để chia tải – mỗi thông điệp tới **đúng một** worker.
- **(ii) Publish/Subscribe:** exchange topic `academic.events`; Finance, Notification, Analytics và Enrollment Audit (thêm sau) mỗi bên một queue riêng, **nhận theo đăng ký của mình** (`student.*`, `#`, `student.enrolled`).

Thêm các cơ chế độ tin cậy, mỗi cơ chế có ca kiểm thử chạy thật: ack thủ công + giao lại, dead-letter queue, **idempotent consumer** (chống lập trùng hóa đơn), **Transactional Outbox** (RabbitMQ ngừng vẫn nhận đăng ký), tự kết nối lại.

- **Demo trực tuyến:** <https://thht27.dangpham.id.vn>
- Báo cáo: [docs/bao-cao.md](docs/bao-cao.md) · Minh chứng (RabbitMQ thật): [docs/evidence/](docs/evidence/) – tóm tắt [summary.txt](docs/evidence/summary.txt)
- Báo cáo PDF: [docs/bao-cao.pdf](docs/bao-cao.pdf) (xuất lại: `make pdf`) · Collection Postman: [docs/postman/](docs/postman/thht27.postman_collection.json)

Hai repo:

- **Repo này – backend** (Go 1.25, RabbitMQ), triển khai, kiểm thử, báo cáo.
- **Giao diện** (Next.js 16): <https://github.com/DANG-PH/thht-27-fe> – chỉ đọc dữ liệu qua Dashboard API của repo này.

Mọi dữ liệu trong `data/enrollments.csv` là **dữ liệu giả lập**.

![Trang web demo](docs/images/web-pubsub.png)

## Đối chiếu với yêu cầu của đề

| Yêu cầu | Cách đáp ứng | Minh chứng |
|---|---|---|
| (i) Một queue, nhiều Finance Worker chia tải | Queue `finance.work`; 3 worker; prefetch = 1; ack thủ công | [T1](docs/evidence/T1-chia-tai.txt), [T9](docs/evidence/T9-mo-rong.txt) |
| (ii) Pub/Sub tới Finance, Notification, Analytics, mỗi bên queue riêng | Exchange topic `academic.events`; mỗi subscriber tự tạo queue `<tên>.events` và tự bind | [T4](docs/evidence/T4-pubsub.txt), [T5](docs/evidence/T5-subscriber-tam-tat.txt) |
| ID sự kiện và nhật ký nhận tin | `event_id` trong body + thuộc tính `message_id`; log terminal, `logs/*.jsonl`, trang web | Mọi file minh chứng |
| Một thông điệp chỉ một worker xử lý (khi thành công) | Ack thủ công; `cmd/verify` đối chiếu nhật ký **và** CSDL hóa đơn | [T1](docs/evidence/T1-chia-tai.txt), [T2](docs/evidence/T2-worker-chet.txt), [T11b](docs/evidence/T11b-xu-ly-lap-idempotent.txt) |
| Subscriber nhận sự kiện **theo đăng ký của mình** | Binding khác nhau; `student.dropped` không tới Enrollment Audit | [T10](docs/evidence/T10-theo-dang-ky.txt) |
| Thêm subscriber không sửa publisher | `cmd/audit-sub` thêm sau, chỉ tự khai báo queue và binding | [T6](docs/evidence/T6-them-subscriber.txt) |
| Ít nhất một tình huống lỗi | Worker chết trước/sau khi xử lý, sai hợp đồng → DLQ, subscriber tắt, broker khởi động lại, broker ngừng hẳn | T2, T3, T5, T8, T11, T12, T13 |

## Kiến trúc

```
                         ┌──────────── Academic ────────────┐
 Web / dòng lệnh ──HTTP──► Sender ─(1 transaction)─► academic.db (registrations + outbox)
                         │                              │ Relay (publish + confirm, thử lại khi broker ngừng)
                         └──────────────────────────────┼───┘
                                                        ▼
        (i)  default exchange ──► queue finance.work ──┬─► W1 ┐
                                                       ├─► W2 ├─► finance.db (invoices + processed_events: chống trùng)
                                                       └─► W3 ┘
        (ii) exchange academic.events (topic) ─ student.*        ─► finance.events      ─► Finance
                                              ─ student.*        ─► notification.events ─► Notification
                                              ─ #                ─► analytics.events    ─► Analytics
                                              ─ student.enrolled ─► audit.events         ─► Enrollment Audit (thêm sau)

        Thông điệp bị từ chối ──► exchange academic.dlx (fanout) ──► queue academic.dead-letter

 Trình duyệt ──HTTPS──► nginx ──► Next.js (giao diện)   và   /api/* ──► Dashboard API (Go)
                                                                      ├─ đọc logs/*.jsonl
                                                                      ├─ RabbitMQ Management API (queue, binding)
                                                                      └─ Academic (outbox, chuyển tiếp lệnh gửi)
```

| Thiết lập độ tin cậy | Ở đâu | Tác dụng |
|---|---|---|
| Queue durable, message persistent | `internal/infra/rabbitmq` | Còn nguyên khi RabbitMQ khởi động lại |
| Publisher confirm | `rabbitmq.Publisher` | Chỉ coi là "đã gửi" khi broker xác nhận |
| Ack thủ công, prefetch = 1 | `internal/transport/consumer` | Consumer chết trước khi ack thì broker giao lại; worker bận không bị dồn việc |
| Dead-letter queue | `internal/infra/rabbitmq` | Thông điệp sai hợp đồng không mất, chờ kiểm tra |
| Idempotent consumer | `internal/finance` + `finance/sqlite` | Thông điệp giao lại sau khi đã lập hóa đơn không bị lập trùng |
| Transactional Outbox | `internal/academic` + `academic/sqlite` | RabbitMQ ngừng vẫn nhận đăng ký, gửi bù khi broker sống |
| Tự kết nối lại | consumer + publisher | Broker khởi động lại không phải bật lại tiến trình |

## Cấu trúc thư mục – đọc repo này thế nào

Repo có ba nhóm thư mục. Chỉ nhóm 1 là code; hai nhóm còn lại đọc khi cần.

| Nhóm | Thư mục | Là gì | Khi nào đọc |
|---|---|---|---|
| **1. Code Go** – giống game-service-go | `go.mod`, `cmd/`, `internal/` | 9 chương trình (`cmd/*`) dùng chung các package trong `internal/` | Đọc chính, theo luồng một sự kiện: `internal/event` → `internal/infra/rabbitmq` → `internal/transport/consumer` → `internal/finance` (+ `sqlite`) → `internal/academic` (outbox, relay) → các `cmd/*/main.go` |
| **2. Chạy và triển khai** | `docker-compose.yml`, `rabbitmq/`, `scripts/`, `deploy/`, `Makefile`, `.github/workflows/` | RabbitMQ, bật/tắt demo trên máy, kiểm thử tích hợp `e2e.sh`, deploy VPS (pm2), CI | Khi chạy demo, chạy kiểm thử, deploy |
| **3. Không phải code** | `docs/`, `data/` | Báo cáo, minh chứng kiểm thử, ảnh, Postman; dữ liệu giả lập CSV | Khi đọc báo cáo, kiểm tra minh chứng |

`bin/`, `logs/`, `state/`, `.fe/`, `release.tar.gz` sinh ra khi chạy/build, không có trên git.

**Vì sao nhiều hơn game-service-go:** game-service-go là **một** service; repo này là **cả một hệ thống demo** (một producer, ba worker, bốn subscriber, công cụ đối chiếu, API cho web) cùng phần chạy thử và báo cáo để nộp. Các chương trình dùng chung hợp đồng thông điệp (`internal/event`) và tầng RabbitMQ (`internal/infra/rabbitmq`, `internal/transport/consumer`), nên để chung một module Go. Phần dùng chung cho nhiều dự án (nginx) nằm ở repo nginx-service riêng; giao diện nằm ở repo `thht-27-fe`.

Nhóm 1 theo khuôn của nhóm (golang-base / game-service-go): `cmd/` mỏng, nghiệp vụ trong `internal/<nghiệp vụ>`, hạ tầng trong `internal/infra`, tầng nhận thông điệp trong `internal/transport`.

```
cmd/academic              Producer: dòng lệnh, hoặc HTTP với -serve
cmd/finance-worker        Consumer kịch bản (i); cờ -crash-on, -crash-after, -idempotent để giả lập sự cố
cmd/finance-sub           Subscriber (ii), binding student.* – MẪU để viết subscriber mới
cmd/notification-sub      Subscriber (ii), binding student.*
cmd/analytics-sub         Subscriber (ii), binding #
cmd/audit-sub              Subscriber thứ tư, thêm sau, binding student.enrolled
cmd/verify                Đối chiếu nhật ký + CSDL, kết luận đạt/không đạt
cmd/dashboard             API chỉ đọc cho web: SSE, số liệu queue, binding, outbox, xem hộp lỗi
internal/config           Cấu hình (biến môi trường / .env), fail fast
internal/event            Hợp đồng thông điệp (student.enrolled, student.dropped, schema_version)
internal/academic         Sender, Store (interface), Relay (outbox), HTTP handler
internal/academic/sqlite  CSDL Academic: registrations + outbox
internal/finance          Invoice, Repository (interface), Service (chống trùng)
internal/finance/sqlite   CSDL Finance: invoices + processed_events
internal/infra/rabbitmq   Kết nối, topology, publisher, so khớp topic
internal/infra/sqlitedb   Mở SQLite dùng chung (WAL, khóa, thử lại khi BUSY)
internal/transport/consumer  Vòng lặp nhận: ack/nack, prefetch, DLQ, tự kết nối lại   ← file quan trọng nhất
internal/evidence         Nhật ký bằng chứng logs/*.jsonl
internal/tuition          Học phí: 450.000 đ / tín chỉ

scripts/start-all.sh, stop.sh   Bật / tắt demo trên máy (từng tiến trình)
scripts/reset-demo.sh           Xóa dữ liệu demo về 0
scripts/e2e.sh                  Kiểm thử tích hợp T1–T13, ghi minh chứng vào docs/evidence/
scripts/deploy-remote.sh        Chạy trên VPS khi deploy
scripts/reportpdf.py           Xuất báo cáo có bìa mẫu, mục lục số trang và sơ đồ vector
deploy/ecosystem.config.js      Cấu hình pm2 trên VPS
docs/bao-cao.md, evidence/, postman/, images/
```

## Cài đặt (máy cá nhân)

Cần Docker, Go ≥ 1.25, Node.js ≥ 20.9. **Mọi lệnh chạy từ thư mục gốc dự án.**

```bash
docker compose up -d --wait        # RabbitMQ, trang quản trị http://localhost:15672 (demo / demo)
go test ./...                      # kiểm thử đơn vị
git clone https://github.com/DANG-PH/thht-27-fe ../thht-27-fe && (cd ../thht-27-fe && npm install)   # giao diện (một lần)
```

Cấu hình qua biến môi trường hoặc file `.env` ở thư mục gốc: `AMQP_URL` (hoặc `RABBITMQ_USER`/`RABBITMQ_PASS`/`AMQP_PORT`), `LOG_DIR` (mặc định `logs`), `FINANCE_DB`, `ACADEMIC_DB` (mặc định trong `state/`).

## Cách 1 – Demo bằng trang web (Linux/macOS/Git Bash)

```bash
scripts/start-all.sh               # RabbitMQ, Academic (HTTP), Dashboard API, 3 worker, 4 subscriber
cd ../thht-27-fe && npm run dev    # giao diện: http://localhost:3000 (tự nối Dashboard 127.0.0.1:8080)
```

| Muốn cho thấy | Thao tác | Quan sát |
|---|---|---|
| Chia tải | Trang Message Queue, bấm "Gửi 12 lượt" | Ô đặc (tin chờ) và ô viền (đang xử lý) trong `finance.work`; mỗi hóa đơn ghi worker nào lập |
| Worker chết khi chưa ack | Trang Message Queue, "Gửi 12 lượt", ngay sau đó `scripts/stop.sh -9 W1` | "Vừa xảy ra" ghi tin được giao lại (■); Bằng chứng → Kiểm tra yêu cầu: T2 ĐẠT, ô của W1 bị gạch |
| Bản sao cho mọi subscriber | Trang Publish/Subscribe, "Gửi 6 lượt" | Mỗi tin thành 4 bản sao; hóa đơn, hộp thư, thống kê, bản đồ cùng cập nhật |
| **Nhận theo đăng ký** | Trang Publish/Subscribe, bấm "Hủy" một học phần | Tin hủy (○) tới Finance, Notification, Analytics – **không tới Enrollment Audit**; Bằng chứng → Cấu hình RabbitMQ |
| Subscriber tạm tắt | `scripts/stop.sh notification`, rồi gửi | Ô Notification "đang tắt", ô đặc trong `notification.events` tăng; `scripts/start-all.sh` → nhận đủ |
| Thông điệp sai hợp đồng | Trang Kiểm thử → Chạy toàn bộ 14 ca → T3 | ✕ vào `academic.dead-letter`; Bằng chứng → Hộp lỗi: nội dung tin, queue đã từ chối, lý do |
| **RabbitMQ ngừng hẳn** | `docker compose stop rabbitmq`, bấm Đăng ký, rồi `docker compose start rabbitmq` | Đăng ký vẫn được nhận; ô Academic "outbox: N chờ gửi bù" rồi về 0; worker tự kết nối lại |

Dừng tất cả: `scripts/stop.sh`. Xóa dữ liệu demo để bắt đầu lại từ 0: `make reset` (VPS: `bash scripts/reset-demo.sh --pm2`). Khi chiếu lên máy chiếu, bấm **Trình chiếu** ở thanh trên để phóng to trang 125%.

## Cách 2 – Demo bằng terminal (mọi hệ điều hành)

```bash
# Kịch bản (i): 3 terminal chạy worker, 1 terminal gửi rồi đối chiếu
go run ./cmd/finance-worker -id W1          # tương tự W2, W3
go run ./cmd/academic -mode work
go run ./cmd/verify -scenario work

# Kịch bản (ii): mỗi subscriber một terminal
go run ./cmd/finance-sub
go run ./cmd/notification-sub
go run ./cmd/analytics-sub
go run ./cmd/audit-sub
go run ./cmd/academic -mode pubsub -n 5
go run ./cmd/academic -mode pubsub -type dropped -n 2   # sự kiện hủy: Enrollment Audit không nhận
go run ./cmd/verify -scenario pubsub
```

Sự cố giả lập: `finance-worker -crash-on 2` (chết trước khi lập hóa đơn), `-crash-after 2` (chết sau khi lập, trước khi ack), thêm `-idempotent=false` để thấy lỗi lập trùng; `academic -bad` gửi thêm thông điệp sai hợp đồng.

## Kiểm thử tự động (T1–T13)

```bash
scripts/stop.sh        # nếu đang chạy demo
scripts/e2e.sh         # khoảng 3 phút; XÓA dữ liệu RabbitMQ của demo, logs/ và state/
```

Kết quả lần chạy gần nhất (VPS, RabbitMQ 4.1.8): [docs/evidence/summary.txt](docs/evidence/summary.txt) – **14/14 đạt**.

Trên VPS (không có Go, dùng bản build sẵn): `pm2 stop deploy/ecosystem.config.js && bash scripts/e2e.sh; pm2 startOrReload deploy/ecosystem.config.js`.

## Triển khai

### VPS (backend + web), domain và HTTPS

RabbitMQ chạy bằng Docker; 9 chương trình Go và web Next.js chạy bằng **pm2** (namespace `thht27`). Mọi cổng chỉ nghe `127.0.0.1`; ra Internet qua **nginx** (cấu hình ở repo nginx-service của nhóm) với chứng chỉ Let's Encrypt:

```
https://thht27.dangpham.id.vn  ──► nginx ──┬─ /        ─► 127.0.0.1:3027  Next.js
                                           └─ /api/*   ─► 127.0.0.1:18028 Dashboard API ─► 127.0.0.1:18027 Academic
                                                                                          RabbitMQ 127.0.0.1:5672
```

**Không build trên VPS** (VPS dùng chung RAM): `make release` build Go cho linux/amd64 và web dạng tự chứa, rồi chép sang.

| Cách | Lệnh |
|---|---|
| Deploy thủ công | `make deploy VPS=root@<ip>` (khóa `~/.ssh/id_ed25519_vps`) |
| CI/CD | Push lên `main` → GitHub Actions `make test`, `make release`, chép sang VPS, chạy `scripts/deploy-remote.sh`. Cần secrets `VPS_HOST`, `VPS_SSH_KEY` (tùy chọn `VPS_USER`, `VPS_PORT`, `VPS_APP_PATH`); chưa có secrets thì bước deploy tự bỏ qua |

Chứng chỉ: certbot `--webroot` với cấu hình riêng `/etc/letsencrypt/thht27`, gia hạn bằng `/etc/cron.d/thht27-cert-renew` (chỉ reload nginx).

| Thao tác trình diễn trên VPS | Lệnh |
|---|---|
| Trạng thái | `pm2 ls` |
| Subscriber tạm tắt / bật lại | `pm2 stop thht27-notification` … `pm2 start thht27-notification` |
| Worker chết khi đang xử lý | Gửi 12 sự kiện (i) rồi `pm2 sendSignal SIGKILL thht27-W1` |
| RabbitMQ ngừng hẳn | `docker stop nmtht-rabbitmq` … `docker start nmtht-rabbitmq` |
| Trang quản trị RabbitMQ | `ssh -L 15672:127.0.0.1:15672 root@<ip>` rồi mở http://localhost:15672 (tài khoản trong `/root/thht-27/.env`) |

### Giao diện – repo `thht-27-fe`

Giao diện nằm ở repo riêng <https://github.com/DANG-PH/thht-27-fe> (người làm FE sở hữu). Repo này không chứa mã giao diện:

- **Trên VPS:** `make release` / `make deploy` tự tải nhánh `main` của `thht-27-fe` về `.fe/`, build rồi đóng gói cùng backend. FE vừa sửa xong muốn lên VPS: chạy lại `make deploy` (hoặc *Run workflow* ở tab Actions). Build từ bản đang sửa trên máy: `make release FE_DIR=../thht-27-fe`.
- **Trên Vercel:** import `thht-27-fe` (Root Directory `./`), biến `NEXT_PUBLIC_API_URL = https://thht27.dangpham.id.vn`. Trình duyệt gọi thẳng `https://thht27.dangpham.id.vn/api/*` (Dashboard có CORS). Đây là phương án tùy chọn; bản demo chính đang chạy trên VPS. Tài khoản Vercel cần quyền truy cập repo FE. Chi tiết: README của `thht-27-fe`.

## Viết một subscriber mới

Chép `cmd/finance-sub` sang `cmd/<tên>` rồi sửa:

```go
err = consumer.Run(ctx, consumer.Options{
    URL: cfg.AMQPURL, LogDir: cfg.LogDir,
    Service:    "audit",
    Queue:      "audit.events",   // queue riêng
    BindingKey: "student.*",      // đăng ký nhận những sự kiện nào
}, func(ev event.Event) error {
    log.Printf("  ghi sổ: %s %s %s", ev.EventType, ev.StudentID, ev.CourseID)
    return nil // nil = xử lý xong → ack
})
```

Không sửa Academic. Ack, nack, prefetch, dead-letter, kết nối lại và ghi nhật ký nằm trong `internal/transport/consumer/consumer.go`.

## Chạy lại từ đầu

`scripts/stop.sh && docker compose down -v && rm -rf logs state`

## Công cụ hỗ trợ

Mã nguồn, kiểm thử và bản nháp tài liệu được tạo với sự hỗ trợ của Claude Code (Anthropic). Nhóm tự chạy kiểm thử, đọc hiểu và chỉnh sửa toàn bộ mã nộp.

## Đối chiếu đáng tin cậy theo từng lần thử

Frontend giữ lần thử do người dùng chọn; HTTP 202 chỉ xác nhận Academic đã lưu vào outbox. Sơ đồ tách tiếp nhận, publisher confirm và xử lý/ack. `GET /api/runs?scenario=work|pubsub&run=<id>` đọc manifest từ Academic và số hóa đơn thật từ Finance bằng kết nối SQLite chỉ đọc, kèm log đầy đủ của lần thử. Không có dữ liệu đối chiếu thì không kết luận ĐẠT.

Subscriber thứ tư là **Enrollment Audit**: ghi nhật ký đăng ký mới, binding `student.enrolled`; sự kiện hủy không thuộc phạm vi này. Chạy `scripts/start-all.sh --core-only` để chỉ khởi động ba subscriber gốc, sau đó `bin/audit-sub` để trình diễn mở rộng. Dùng queue chưa tồn tại mới chứng minh thêm subscription; bật lại queue cũ là thử nhận bù.

Các minh chứng và ảnh ngày 30/11–04/12 trong `docs/evidence/` / `docs/images/` thuộc bản lịch sử sử dụng Game. Giữ nguyên chứng cứ đó; `scripts/e2e.sh` bản hiện tại chạy với Enrollment Audit để tạo bộ minh chứng mới. Bộ kiểm thử FE: `npm test` ở repo frontend.


### Đọc đúng số liệu của demo

- Sơ đồ ở cả hai kịch bản: tổng đã gửi/đã xử lý cộng dồn từ toàn bộ nhật ký server; không bị cắt theo 3.000 dòng SSE và không đổi về 0 khi gửi lô mới. Tổng cập nhật khoảng 2 giây; Ready/Unacked/Consumers lấy từ broker là số hiện tại.
- Khung Kết quả xử lý và các bảng nghiệp vụ: lọc đúng lần gửi đang chọn, để đối chiếu không trùng/không thiếu. Chọn lô mới chỉ đổi phạm vi bằng chứng, không xóa dữ liệu.
- DLQ chung cho hai kịch bản: giữ tin bị từ chối, kể cả ca chủ động gửi sai. API trả lý do từ log gốc và cờ tin thử từ Academic; không suy đoán chỉ theo đuôi ID. Tin thiếu mã sinh viên/học phần và tín chỉ âm không tạo hóa đơn.
- Hướng dẫn chung của đề yêu cầu ít nhất một tình huống lỗi/ngoại lệ. Bản demo có ca Gửi tin lỗi → từ chối → DLQ và các ca lỗi khác trong bộ kiểm thử.


Giao diện ưu tiên gửi thử → quan sát → đọc kết quả. Chọn lịch sử và truy từng Event ID ở trang Bằng chứng; lịch sử phân biệt đăng ký, hủy và ca tin lỗi theo dữ liệu outbox. Các nút đóng băng hiển thị và tải JSON đã bỏ; minh chứng vẫn xem trực tiếp qua web, API và bộ kiểm thử trong repo.

<a id="thu-t6"></a>
### T6 — thử thêm ứng dụng ở đâu và cần thấy gì?

T6 do nhóm thực hiện trên **môi trường local/VM riêng mới**, khi Audit chưa chạy và queue `audit.events` chưa tồn tại. Giữ Academic và ba subscriber gốc chạy xuyên suốt phép thử. Trang web chung hiện đã có Audit, nên một lượt gửi bình thường ở đó không tái hiện bước thêm ứng dụng.

1. Khởi động ba subscriber gốc trên môi trường riêng:

   ```bash
   scripts/start-all.sh --core-only
   ```

   Mở frontend local nối đúng Dashboard của môi trường này (xem mục chạy demo). Gửi một lượt ở **Gửi bản sao / Publish/Subscribe**. Cần thấy Finance, Notification và Analytics nhận tin.

2. Mở terminal thứ hai, thêm Audit và giữ terminal này chạy:

   ```bash
   bin/audit-sub -queue audit.events
   ```

   Log phải báo queue mới tạo. Queue cũ được bật lại chỉ là nhận bù, chưa chứng minh bước thêm subscription mới.

3. Gửi một lượt đăng ký khác trong cùng môi trường. Lần này Audit cũng nhận cùng Event ID với ba ứng dụng gốc. Queue mới nhận sự kiện phát từ lúc nó được tạo; không có bản sao của sự kiện đã phát trước đó.

4. Đối chiếu mã nguồn: Academic vẫn chỉ publish vào exchange, không thêm lời gọi Audit. Commit [90720a8](https://github.com/DANG-PH/thht-27/commit/90720a8) chỉ thêm file subscriber. [Minh chứng T6 trước/sau và log queue mới](docs/evidence/2026-12-04-audit/T6-them-subscriber.txt) đã được lưu từ lần chạy kiểm thử thật ngày 04/12/2026.

**Cách trình bày trong 30 giây:** “Ban đầu có ba ứng dụng nhận tin. Em chạy thêm Audit; Audit tự tạo queue và đăng ký loại tin cần nhận. Gửi lại đăng ký mới thì có thêm Audit nhận, còn mã và tiến trình Academic giữ nguyên.”

**Điểm chạy thống nhất:** mở trang 4 **Kiểm thử** → **Chạy toàn bộ 14 ca**. T3 và T6 đều nằm trong bộ này; bấm từng ca để đọc cách thử, expected result và nhật ký thật. Không còn nút gửi lỗi rải ở trang 2/3. Hai trang demo chỉ gửi dữ liệu nghiệp vụ bình thường. Kết quả một lần gửi nằm ở tab **Kết quả lần gửi**, tách khỏi kết quả lab.


## Bộ kiểm thử tập trung trên web

- `/bang-chung?tab=tests`: một nút chạy 14 ca T1–T13 (T11a/T11b). Chia rõ yêu cầu Chủ đề 07, lỗi bắt buộc theo yêu cầu chung, phần mở rộng.
- Dashboard cần `TESTLAB_ENABLED=1`, Python3, Docker/Compose, curl, column và bộ `bin/` đã build. Trên VPS cấu hình trong `.env`; chỉ khởi động lại Dashboard khi bật, không cần dừng broker/worker.
- `POST /api/tests` chỉ khởi động một command cố định; kiểm tra Origin, không nhận command/path từ request. `GET /api/tests` trả tiến độ, source_commit, thời điểm và kết quả từng ca. `?case=T6` hoặc `?case=output` trả log được whitelist.
- `scripts/testlab.py` tạo thư mục tạm, Compose project/container/volume riêng, cổng localhost 25673/25674 và Academic lab 28199. Không kế thừa `.env`, AMQP_URL/DB production. Giới hạn một job, thời gian 20 phút, broker 512 MiB, một CPU. Hết job dọn đúng tài nguyên của lab; bằng chứng giữ tại `.testlab/<job>/` (không đưa vào git).
- Bộ test cố ý tạo lỗi và có nhánh T11a không bật idempotency: **ĐẠT nghĩa là verify phát hiện được hóa đơn trùng như dự đoán**. Các ca chưa chạy/thiếu log không được tự báo đạt.
- CLI `scripts/e2e.sh` gốc có reset dữ liệu, chỉ dùng cho môi trường riêng. Không chạy trực tiếp ở thư mục demo production. Trên web, lab tự tách môi trường trước khi gọi harness.

### Dựng báo cáo

`python3 scripts/reportpdf.py` tạo `docs/bao-cao.pdf` từ Markdown và mẫu bìa trong `docs/assets/report-cover-template.pdf`. Cần reportlab, markdown, beautifulsoup4, pypdf và font Liberation Serif/DejaVu. Mục lục có số trang và link; sơ đồ vector không cần CDN hoặc font mạng. Mẫu bìa chỉ giữ hoa văn/logo từ PDF Hanni do nhóm cung cấp, không giữ nội dung/mã môn của Hanni.


### Chạy lại từng ca

Mở một ca trên trang Kiểm thử → **Chạy lại ca này**. API nhận JSON `{"case":"T6"}`; bỏ trường case hoặc dùng `all` để chạy cả bộ. Mã ca được whitelist. Mỗi lượt vẫn có broker/DB riêng; T6 tự chạy ba ứng dụng và gửi trước khi tạo Audit, T10 tự chuẩn bị Audit. Các điều kiện chuẩn bị có trong log nhưng không được tính thành ca được người dùng yêu cầu.

Kết quả từng ca giữ tại `.testlab/cases.json` cùng job và thời điểm tương ứng. Chạy riêng T6 không xóa kết quả T1/T4/...; nhật ký được đọc theo cả `case` và `job`. Dòng tổng kết trên web chỉ thuộc lượt vừa chọn (1/1 hoặc 14/14), không gộp các lần chạy thành một bộ mới. Chặn chạy chồng; hết lượt có thể tiếp tục ca khác.

Kiểm tra adapter chọn ca: `python3 -B scripts/test_testlab.py` (8 kiểm thử, không cần Docker). Cách chạy `all` giữ nguyên harness E2E.


### Chạy từ mã nguồn trong file ZIP

Bộ test lab chạy được khi thư mục không có `.git`. Nếu có `SOURCE_COMMIT` hợp lệ trong thư mục backend, log dùng mã phiên bản đó; nếu thiếu cả hai, log ghi `source-archive`. Thiếu lịch sử Git không chặn việc chạy test. Tệp marker chỉ là thông tin nguồn, không được thực thi như lệnh.
