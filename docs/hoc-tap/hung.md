# Tài liệu học – Hùng
## Lý thuyết, kiểm thử T1–T13, minh chứng

Hùng phụ trách phần **chứng minh**: trình bày lý thuyết của đề 07 bằng lời của mình, và khi thầy hỏi *"chứng minh ở đâu?"* thì mở đúng file minh chứng, đọc đúng dòng. Hùng cũng thao tác trang quản trị RabbitMQ và Postman. **Không cần sửa code Go.**

---

## 0. Cách dùng tài liệu này

**Lộ trình 3 buổi, mỗi buổi khoảng 1,5–2 giờ:**

| Buổi | Đọc | Làm |
|---|---|---|
| 1 | Mục 1, 2 (lý thuyết) | Mở trang demo <https://thht27.dangpham.id.vn>, bấm thử, đối chiếu với từng khái niệm |
| 2 | Mục 3 (kiểm thử, cách đọc minh chứng) | Mở từng file `docs/evidence/T*.txt`, tự đọc kết luận trước khi xem giải thích |
| 3 | Mục 4, 5, 6 | Mở trang quản trị RabbitMQ, chạy Postman, làm phần việc tự tay |

**Trước buổi bảo vệ phải làm được:**

- [ ] Trình bày khác nhau giữa Message Queue và Publish/Subscribe trong 1 phút, kèm ví dụ trong demo.
- [ ] Thuộc bảng binding ở mục 2.4 và tự suy ra queue nào nhận sự kiện nào.
- [ ] Với mỗi yêu cầu của đề, chỉ ra ca kiểm thử và file minh chứng (mục 3.1).
- [ ] Đọc được bảng `verify` của T2, T10, T11a (mục 3.3).
- [ ] Mở trang quản trị RabbitMQ, chỉ binding của `academic.events` và một thư trong `academic.dead-letter`.
- [ ] Chạy collection Postman 13/13 đạt; viết thêm 2 kiểm thử.
- [ ] Trả lời 12 câu ở mục 8 (đáp án ở mục 9).

---

## 1. Câu chuyện của hệ thống (nói lại được trong 1 phút)

Sinh viên đăng ký học phần ở **Academic**. **Finance** (lập hóa đơn), **Notification** (báo tin), **Analytics** (thống kê), **Game** (bản đồ trường) cần biết. Academic không gọi từng bên mà gửi **sự kiện** lên **RabbitMQ**; bên nào cần thì tự đăng ký nhận.

- **Kịch bản (i) – Message Queue:** một hàng đợi `finance.work`, 3 Finance Worker cùng lấy việc. Mỗi sự kiện chỉ **một** worker xử lý → chia tải.
- **Kịch bản (ii) – Publish/Subscribe:** exchange `academic.events`. Mỗi ứng dụng có hàng đợi riêng và tự đăng ký mẫu sự kiện nó cần → mỗi bên nhận **một bản sao** những sự kiện khớp đăng ký.
- **Khi có sự cố:** worker chết → thư chưa xác nhận được giao lại; thư sai định dạng → dead-letter; subscriber tắt → hàng đợi giữ hộ; RabbitMQ ngừng → Academic vẫn nhận đăng ký nhờ outbox, gửi bù sau.

---

## 2. Lý thuyết

### 2.1. Vì sao tích hợp qua thông điệp

**Gọi trực tiếp** (Academic gọi API của Finance, Notification…): Academic phải biết địa chỉ từng bên; một bên chậm hoặc sập thì đăng ký chậm hoặc lỗi theo; thêm bên mới phải sửa Academic.

**Qua broker:** Academic chỉ gửi thư cho RabbitMQ rồi làm việc tiếp. Ba kiểu phụ thuộc được gỡ bỏ:

| Phụ thuộc | Gọi trực tiếp | Qua broker |
|---|---|---|
| Thời gian | Bên nhận phải đang chạy | Bên nhận tắt thì thư chờ trong hàng đợi (T5, T7) |
| Địa chỉ | Phải biết URL từng bên | Chỉ biết tên queue/exchange |
| Số lượng | Thêm bên nhận phải sửa bên gửi | Bên nhận tự đăng ký (T6) |

Phụ thuộc **còn lại**: định dạng thông điệp (*hợp đồng* – hai bên phải thống nhất các trường JSON) và broker (broker sập thì cả hệ thống ảnh hưởng – giảm bằng outbox, cụm nhiều broker).

### 2.2. Khái niệm

| Khái niệm | Định nghĩa ngắn | Trong demo |
|---|---|---|
| Producer | Ứng dụng gửi thông điệp | Academic |
| Consumer / Subscriber | Ứng dụng nhận và xử lý | Finance Worker W1–W3; Finance, Notification, Analytics, Game |
| Message | Gói dữ liệu gửi đi: phần đầu (header: mã, loại, thời gian) + nội dung (JSON) | `{"event_id":"ev-dfdf-006","event_type":"student.enrolled","student_id":"SV006",…}` |
| Message Channel | Kênh logic thông điệp đi qua; hai bên chỉ biết kênh, không biết nhau | queue, exchange |
| Message Broker | Phần mềm trung gian nhận, lưu, định tuyến, giao thông điệp | RabbitMQ 4.1 |
| Event-driven Integration | Tích hợp bằng cách phát "điều đã xảy ra"; bên nhận tự quyết định làm gì | `student.enrolled`, `student.dropped` |

### 2.3. Message Queue và Publish/Subscribe

| | Message Queue (point-to-point) | Publish/Subscribe |
|---|---|---|
| Một thông điệp tới | Đúng **một** consumer | **Mọi** subscriber có đăng ký khớp |
| Để làm gì | Nhiều người cùng làm **một loại việc** cho nhanh | Nhiều ứng dụng **khác nhau** cùng biết một chuyện |
| RabbitMQ làm thế nào | Nhiều consumer đọc **chung một queue** | Mỗi subscriber **một queue riêng**, bind vào exchange |
| Trong demo | Gửi 12 → W1, W2, W3 mỗi worker 4 (T1) | Gửi 5 → Finance, Notification, Analytics mỗi bên 5 (T4) |
| Thêm consumer thì | Mỗi consumer làm **ít đi** (chia tải, T9) | Mỗi sự kiện có **thêm một bản sao** |

Mẹo nhớ: **một hộp thư chung, nhiều người lấy** (queue) và **phòng phân loại chép thư vào hộp riêng của từng người** (pub/sub).

### 2.4. Exchange, routing key, binding

Producer không gửi thẳng vào queue mà gửi tới **exchange**, kèm **routing key** (nhãn). **Binding** là lời đăng ký: "queue này nhận những thư có nhãn khớp mẫu …".

| Loại exchange | Quy tắc chép thư | Dùng ở |
|---|---|---|
| Default (direct, không tên) | Routing key = tên queue đích | Kịch bản (i): key `finance.work` |
| Direct | Key phải **trùng** binding | – |
| Fanout | Chép vào **mọi** queue đã bind, bỏ qua key | `academic.dlx` (dead-letter) |
| **Topic** | So khớp **mẫu**: các từ cách nhau dấu chấm; `*` = đúng một từ; `#` = không hoặc nhiều từ | Kịch bản (ii): `academic.events` |

**Bảng phải thuộc** – đây là yêu cầu "nhận sự kiện theo đăng ký của mình":

| Queue | Binding | `student.enrolled` | `student.dropped` |
|---|---|---|---|
| `finance.events` | `student.*` | nhận | nhận |
| `notification.events` | `student.*` | nhận | nhận |
| `analytics.events` | `#` | nhận | nhận |
| `game.events` | `student.enrolled` | nhận | **không** |

Luyện so khớp (che cột phải rồi tự trả lời):

| Mẫu | Routing key | Khớp? | Vì sao |
|---|---|---|---|
| `student.*` | `student.enrolled` | Có | `*` thay đúng một từ `enrolled` |
| `student.*` | `student.enrolled.late` | **Không** | Còn thừa từ `late`; `*` chỉ thay một từ |
| `student.#` | `student.enrolled.late` | Có | `#` thay được nhiều từ |
| `student.#` | `student` | Có | `#` thay được **không** từ nào |
| `#` | `payment.completed` | Có | `#` khớp mọi thứ |
| `*.enrolled` | `student.enrolled` | Có | |
| `student.enrolled` | `student.dropped` | Không | Phải trùng từng từ |

### 2.5. Độ tin cậy – mỗi cơ chế chống lại sự cố gì

| Cơ chế | Nói đơn giản | Nếu không có thì | Chứng minh |
|---|---|---|---|
| Durable queue | Hộp thư còn sau khi RabbitMQ khởi động lại | Restart broker là mất hộp thư | T8 |
| Persistent message | Thư được ghi xuống đĩa | Restart broker là mất thư trong hộp | T8 |
| Publisher confirm | RabbitMQ báo lại "đã nhận thư" cho Academic | Academic không biết thư đã tới chưa | T13 |
| Ack thủ công | Người nhận xử lý xong mới báo "xóa thư" | Nhận xong chết giữa chừng là mất việc | T2 |
| Prefetch = 1 | Mỗi worker cầm tối đa 1 thư chưa xong | Worker chậm bị dồn thư, worker khác ngồi không | T1 |
| Dead-letter queue | Thư hỏng sang hộp riêng để người kiểm tra | Thư hỏng bị giao đi giao lại mãi, hoặc bị vứt | T3 |
| Tự kết nối lại | Broker restart thì worker tự kết nối lại | Phải khởi động lại tay từng worker | T12 |
| Idempotent consumer | Người nhận nhớ mã thư đã xử lý, gặp lại thì bỏ qua | Lập trùng hóa đơn | T11a, T11b |
| Transactional Outbox | Academic ghi thư vào sổ của mình trước, gửi sau | Broker ngừng thì đăng ký lỗi hoặc mất sự kiện | T13 |

### 2.6. "Ít nhất một lần" và chống trùng

RabbitMQ bảo đảm **giao ít nhất một lần** (*at-least-once*): thư chưa được xác nhận thì sẽ được giao lại. Hệ quả là **có thể giao trùng**. Ví dụ ở T11:

```
W1 nhận thư ev-004 ──► lập hóa đơn (ghi CSDL) ──► [W1 chết ở đây] ──► (chưa kịp ack)
RabbitMQ thấy W1 mất kết nối, thư chưa ack ──► giao lại ev-004 cho W2
W2 nhận ev-004 ──► không chống trùng: lập hóa đơn LẦN HAI (T11a)
                └► có chống trùng: thấy ev-004 đã xử lý → bỏ qua, ack (T11b)
```

**Idempotent** nghĩa là làm một lần hay nhiều lần cũng cho cùng kết quả. Finance lưu bảng `processed_events` (mỗi `event_id` một dòng) cùng lúc với hóa đơn, nên nhận lại thư cũ thì nhận ra ngay.

### 2.7. Outbox – nói đơn giản

Đăng ký phải làm hai việc: **lưu vào CSDL** và **gửi thư lên RabbitMQ**. Nếu lưu xong mà gửi lỗi, Finance không bao giờ biết để lập hóa đơn. Cách giải: Academic ghi cả lượt đăng ký **và thư cần gửi** (bảng `outbox`) vào CSDL của mình trong **một** lần ghi. Một tiến trình nền đọc `outbox` và gửi dần lên RabbitMQ; broker ngừng thì thử lại tới khi được. T13: dừng RabbitMQ, đăng ký 4 lượt → API vẫn trả **202**, outbox giữ 4 thư; bật RabbitMQ → gửi bù đủ 4.

### 2.8. Vì sao chọn RabbitMQ

| Công cụ | Ưu | Nhược với bài này |
|---|---|---|
| **RabbitMQ** | Có sẵn queue, ack, lưu đĩa, dead-letter, exchange topic → làm cả hai kịch bản chỉ bằng cấu hình; trang quản trị trực quan | Thư đã ack bị xóa, không đọc lại quá khứ |
| Kafka | Lưu log lâu, đọc lại được, thông lượng rất lớn | Nặng; không có ack từng thư hay dead-letter sẵn; quá lớn cho demo |
| Redis Pub/Sub | Rất nhẹ | **Không lưu thư, không ack**: subscriber tắt là mất thư (trượt T5) |
| NATS (core) | Nhẹ, nhanh | Không lưu thư; cần thêm JetStream |

### 2.9. Các mẫu tích hợp (Enterprise Integration Patterns) dùng trong demo

| Mẫu | Ở đâu |
|---|---|
| Point-to-Point Channel + Competing Consumers | Kịch bản (i): `finance.work`, 3 worker |
| Publish-Subscribe Channel | Kịch bản (ii): `academic.events` |
| Durable Subscriber | Queue riêng durable: subscriber tắt vẫn nhận đủ khi bật lại (T5) |
| Selective Consumer | Binding theo mẫu: Game chỉ nhận `student.enrolled` (T10) |
| Guaranteed Delivery | Durable + persistent + confirm + ack |
| Invalid Message Channel / Dead Letter Channel | `academic.dead-letter` (T3) |
| Idempotent Receiver | `processed_events` của Finance (T11b) |
| Transactional Outbox | `outbox` của Academic (T13) |

---

## 3. Bộ kiểm thử T1–T13

### 3.1. Yêu cầu của đề → ca kiểm thử → file minh chứng

| Yêu cầu của đề 07 | Ca | File trong `docs/evidence/` |
|---|---|---|
| (i) Một queue, nhiều worker; mỗi thông điệp chỉ một worker | T1 | `T1-chia-tai.txt` |
| (i) Xử lý lỗi: worker chết | T2 | `T2-worker-chet.txt` |
| (i) Xử lý lỗi: thông điệp sai | T3 | `T3-sai-hop-dong.txt` |
| (i) Thông điệp không mất khi chưa có worker / broker restart | T7, T8 | `T7-T8-ben-vung.txt` |
| (i) Thêm worker để tăng tốc | T9 | `T9-mo-rong.txt` |
| (ii) Ít nhất 3 subscriber, mỗi bên một bản sao | T4 | `T4-pubsub.txt` |
| (ii) Subscriber tạm ngừng | T5 | `T5-subscriber-tam-tat.txt` |
| (ii) Thêm subscriber không sửa publisher | T6 | `T6-them-subscriber.txt` |
| (ii) Nhận sự kiện theo đăng ký của mình | T10 | `T10-theo-dang-ky.txt` |
| Mở rộng: xử lý trùng | T11a, T11b | `T11a-…`, `T11b-…` |
| Mở rộng: tự kết nối lại | T12 | `T12-tu-ket-noi-lai.txt` |
| Mở rộng: broker ngừng hẳn | T13 | `T13-outbox.txt` |
| Tổng kết | – | `summary.txt` (**14/14 ĐẠT** trên VPS, RabbitMQ 4.1.8) |

### 3.2. Bộ kiểm thử chạy thế nào

`scripts/e2e.sh` (khoảng 3–4 phút) xóa sạch dữ liệu demo cũ, rồi với **mỗi ca**: bật đúng các tiến trình cần (ví dụ T2 bật W1 với cờ "chết ở thư thứ 2") → gửi sự kiện bằng Academic → chờ xử lý xong → chạy công cụ `cmd/verify` đối chiếu nhật ký và CSDL → lưu kết quả vào `docs/evidence/` → ghi một dòng ĐẠT/KHÔNG ĐẠT vào `summary.txt`. Cuối cùng chạy kiểm thử đơn vị `go test ./...` nếu máy có Go. Dùng **RabbitMQ thật**, không giả lập.

Chạy lại: trên VPS, Đăng chạy `pm2 stop deploy/ecosystem.config.js && bash scripts/e2e.sh` (script xóa dữ liệu demo nên phải dừng demo trước, chạy xong thì reset demo).

### 3.3. Đọc minh chứng – bằng ví dụ thật

**Mỗi file có cấu trúc:** dòng `#` mô tả ca và thời điểm chạy → lệnh `$ go run ./cmd/verify …` → bảng đối chiếu → **KẾT LUẬN** → trích log của tiến trình liên quan.

#### Kịch bản (i) – T2: worker chết khi đang xử lý

```
EVENT ID     HÓA ĐƠN TRONG CSDL  ACK XONG BỞI  DIỄN BIẾN (nhật ký)
ev-dfdf-005  1 (W2)              W2            W2:received → W2:processed
ev-dfdf-006  1 (W3)              W3            W1:received → W3:received(giao lại) → W3:processed(giao lại)
...
Được RabbitMQ giao lại: ev-dfdf-006
Theo CSDL Finance – sự kiện có đúng 1 hóa đơn: 12/12
KẾT LUẬN: ĐẠT – mỗi thông điệp được xử lý thành công đúng một lần.
```

Đọc dòng `ev-dfdf-006`: W1 nhận rồi chết (không có `W1:processed`); RabbitMQ **giao lại** cho W3; W3 xử lý xong; CSDL có đúng **1** hóa đơn. Cột "HÓA ĐƠN TRONG CSDL" đếm thẳng trong CSDL, không tin mỗi nhật ký. Cuối file có log của W1: `SỰ CỐ GIẢ LẬP: tiến trình chết khi đang xử lý ev-dfdf-006, CHƯA lập hóa đơn`.

#### Kịch bản (i) – T11a: vì sao "KHÔNG ĐẠT" lại là đúng

```
ev-7f68-004  2 (W1, W2) ✗        W2            W1:received → W2:received(giao lại) → W2:processed(giao lại)
Theo nhật ký – xử lý thành công đúng 1 lần: 6/6
Theo CSDL Finance – sự kiện có đúng 1 hóa đơn: 5/6
KẾT LUẬN: KHÔNG ĐẠT – nhật ký ack trông đúng nhưng CSDL có hóa đơn LẬP TRÙNG
```

T11a **cố ý tắt chống trùng** để chứng minh vấn đề có thật: W1 lập hóa đơn rồi chết trước khi xác nhận → W2 nhận lại và lập lần hai → CSDL có **2** hóa đơn. Nhìn nhật ký ack thì tưởng đúng (6/6), chỉ đếm CSDL mới thấy sai. `verify` phát hiện ra lỗi → **ca kiểm thử đạt** (kết quả đúng như dự đoán), nên `summary.txt` ghi T11a ĐẠT. T11b bật chống trùng: cùng tình huống, lần nhận lại bị chặn (`duplicate`), mỗi sự kiện đúng 1 hóa đơn.

#### Kịch bản (ii) – T10: nhận theo đăng ký

```
--- Binding của exchange academic.events (lấy từ broker):
academic.events  game.events          student.enrolled
...
EVENT ID     LOẠI     analytics  finance  game               notification
ev-aacc-001  dropped  ✓          ✓        – (không đăng ký)  ✓
  game           0/0   (binding "student.enrolled")
--- Log của Game không có sự kiện hủy nào (grep 'dropped' phải rỗng):
0
```

Sự kiện hủy tới Analytics, Finance, Notification (✓) nhưng **không tới Game** (`–`, đúng thiết kế vì binding `student.enrolled`). Dòng `0/0` nghĩa là Game không phải nhận sự kiện nào và cũng không nhận sự kiện nào. Dòng `0` cuối cùng: tìm chữ `dropped` trong log Game không thấy lần nào.

| Ký hiệu trong bảng (ii) | Nghĩa |
|---|---|
| `✓` | Đã xử lý |
| `…` | Đã nhận, đang xử lý |
| `✗` | Lẽ ra phải nhận mà chưa có (ví dụ subscriber đang tắt) |
| `–` | Không đăng ký loại sự kiện này – đúng thiết kế |
| `·` | Subscriber tham gia **sau** lần gửi này – đúng thiết kế (T6) |

#### Kịch bản (ii) – T5: subscriber tạm tắt

```
--- Khi Notification đang tắt (notification.events phải có 5 thông điệp Ready):
name                  messages_ready  messages_unacknowledged  consumers
notification.events   5               0                        0
```

Notification tắt (0 consumer) nhưng queue riêng của nó **giữ 5 thư** (Ready = 5). Bật lại → bảng `verify` ở dưới cho Notification `5/5`.

### 3.4. Ghi nhớ nhanh kết quả

| Ca | Con số phải nhớ |
|---|---|
| T1 | 12 sự kiện, 3 worker, mỗi worker 4, 12/12 đúng một lần |
| T2 | 1 thư được giao lại (`ev-dfdf-006`), vẫn 12/12, 12 hóa đơn |
| T3 | 1 thư sai vào `academic.dead-letter`, header `x-death` ghi queue `finance.work`, lý do `rejected` |
| T7–T8 | Ready = 5 khi chưa có worker; restart broker vẫn 5; bật worker xử lý 5/5 |
| T9 | 12 thư × 0,5 s: 1 worker 6,4 s; 3 worker 2,3 s |
| T4 | 5/5 ở cả ba subscriber, cùng `event_id` |
| T5 | Ready = 5 khi Notification tắt; bật lại nhận đủ |
| T6 | Game nhận 3/3 sự kiện mới; lần gửi trước Game "· chưa tham gia" |
| T10 | Hủy: 2/2 ở Finance, Notification, Analytics; Game 0/0 |
| T11a / T11b | 2 hóa đơn cho 1 sự kiện / 1 hóa đơn, lần nhận lại bị chặn |
| T12 | Worker log "ĐÃ KẾT NỐI LẠI", xử lý 6/6 không khởi động lại tiến trình |
| T13 | API trả 202, outbox giữ 4; broker sống lại gửi bù, xử lý 4/4 |

---

## 4. Trang quản trị RabbitMQ

**Mở:** máy cá nhân chạy demo bằng Docker: <http://localhost:15672> (demo / demo). Trên VPS: trang quản trị chỉ nghe nội bộ, nhờ Đăng mở đường hầm `ssh -L 15672:127.0.0.1:15672 root@<ip VPS>` rồi vào <http://localhost:15672> trên máy Đăng (tài khoản do Đăng cung cấp).

| Bước | Bấm | Chỉ cho thầy |
|---|---|---|
| 1 | Tab **Queues and Streams** | 6 queue; cột *Ready* (chờ), *Unacked* (đang xử lý), *Consumers*. `finance.work` có 3 consumer |
| 2 | Bấm `finance.work` | Biểu đồ số thư; mục *Consumers*: W1, W2, W3, prefetch 1; *Features*: `D` (durable), `DLX` (có dead-letter) |
| 3 | Tab **Exchanges** → `academic.events` | Type **topic**; mục *Bindings*: 4 queue với 4 mẫu ở mục 2.4 |
| 4 | Tab **Queues and Streams** → `academic.dead-letter` → *Get messages* | Chọn *Ack Mode* = **Nack message requeue true** (xem mà không xóa), bấm *Get Message(s)*: thấy nội dung thư hỏng, header `x-death` ghi queue gốc và lý do `rejected` |
| 5 | (Khi demo tắt Notification) `notification.events` | *Ready* tăng, *Consumers* = 0 |

---

## 5. Postman

Collection có sẵn: `docs/postman/thht27.postman_collection.json` – 13 request, mỗi request có kiểm thử tự động. Biến `baseUrl` mặc định là trang VPS; chạy trên máy thì đổi thành `http://127.0.0.1:8080`.

**Chạy:** Postman → **Import** → chọn file → chuột phải collection → **Run collection** → **Run**. Kết quả phải là **13 request đạt** (tab *Passed*).

| Nhóm | Request | Body | Kết quả mong đợi |
|---|---|---|---|
| 1. Đọc | Health | – | `200 {"status":"ok"}` |
| | Danh mục sinh viên / học phần | – | `200`, danh sách sinh viên, học phần, học phí |
| | Số liệu queue, binding, outbox | – | `200`, `queues`, `bindings`, `outbox_pending` |
| 2. Gửi (202) | (ii) Đăng ký 1 lượt | `{"mode":"pubsub","student_id":"SV005","course_id":"MA101"}` | `202`, routing key `student.enrolled`, `"queued":true` |
| | (ii) Hủy 1 lượt | thêm `"type":"dropped"` | `202`, routing key `student.dropped` |
| | (ii) 6 lượt đăng ký | `{"mode":"pubsub","n":6}` | `202`, 6 `event_ids` |
| | (i) 12 lượt vào `finance.work` | `{"mode":"work","n":12}` | `202`, 12 `event_ids` |
| | Thông điệp sai hợp đồng | `{"mode":"work","bad_only":true}` | `202` (thư lỗi được gửi, bên nhận từ chối → dead-letter) |
| 3. Đầu vào sai (400) | mode sai | `{"mode":"abc"}` | `400` |
| | Hủy ở kịch bản (i) | `{"mode":"work","type":"dropped",…}` | `400` – sự kiện hủy chỉ dùng ở kịch bản pubsub |
| | Quá số lượng | `{"mode":"work","n":999}` | `400 mỗi lần gửi tối đa 50 sự kiện` |
| | Sinh viên không tồn tại | `{"mode":"work","student_id":"SV999",…}` | `400` |
| | Body không phải JSON | `not-json` | `400 body JSON không hợp lệ` |

**Mã 202 Accepted** nghĩa là "đã nhận, sẽ xử lý": Academic đã **lưu** đăng ký và thư vào CSDL (outbox); việc gửi lên RabbitMQ diễn ra ngay sau, bất đồng bộ. Gửi quá 30 lần/phút trên trang công khai sẽ nhận `429`.

**Một kiểm thử Postman trông thế nào** (tab *Scripts → Post-response*):

```js
pm.test("HTTP 200", () => pm.response.to.have.status(200));
const j = pm.response.json();
pm.test("binding của academic.events: game chỉ đăng ký student.enrolled",
  () => pm.expect(j.bindings).to.deep.include({queue: "game.events", key: "student.enrolled"}));
```

`pm.test(tên, hàm)`: hàm không lỗi thì đạt. `pm.expect(x).to…`: khẳng định giá trị.

---

## 6. Việc Hùng tự tay làm

Để khi thầy hỏi "em làm gì trong dự án", Hùng có phần của riêng mình – commit bằng tài khoản của Hùng (nhờ Đăng thêm làm collaborator của repo `thht-27`).

### Việc 1 – Chạy collection Postman

Chạy như mục 5. **Xong khi:** 13 request đạt; chụp ảnh màn hình kết quả, lưu `docs/images/postman-run.png`.

### Việc 2 – Viết thêm 2 kiểm thử Postman

Trong request **"Số liệu queue, binding, outbox"**, tab *Scripts → Post-response*, thêm dưới các kiểm thử có sẵn:

1. `finance.work` có đúng **3** consumer (3 Finance Worker đang chạy).
2. **Mọi** queue có tên kết thúc bằng `.events` đều có **ít nhất 1** consumer (mọi subscriber đang online).

Gợi ý: `j.queues` là mảng, mỗi phần tử có `name`, `consumers`, `messages_ready`, `messages_unacknowledged`. Dùng `j.queues.find(q => q.name === "…")` cho kiểm thử 1, `j.queues.filter(q => q.name.endsWith(".events"))` cho kiểm thử 2. Viết theo đúng kiểu `pm.test("…", () => pm.expect(…).to.eql(…))` ở trên.

**Thử để chắc kiểm thử đúng:** nhờ Đăng chạy `pm2 stop thht27-W1` trên VPS → gửi lại request → kiểm thử 1 phải **không đạt**; `pm2 start thht27-W1` → đạt. Tương tự `pm2 stop thht27-notification` cho kiểm thử 2. Một kiểm thử chưa từng thấy "không đạt" thì chưa chắc đã kiểm tra được gì.

**Nộp:** Postman → collection → *Export* (Collection v2.1) → ghi đè `docs/postman/thht27.postman_collection.json` → commit (ví dụ `test(postman): kiểm tra số consumer của finance.work và *.events`).

### Việc 3 – Viết mục 5.4 của báo cáo

"**5.4. Kiểm thử thủ công bằng Postman và trang quản trị RabbitMQ**" trong `docs/bao-cao.md` (nửa trang tới một trang), ngay sau mục 5.3. Gồm:

1. Ảnh chạy Postman (việc 1) + 2–3 câu: chạy gì, bao nhiêu request, kiểm tra những gì, có 2 kiểm thử Hùng tự viết.
2. Ảnh *Exchanges → academic.events → Bindings* + 2–3 câu: 4 queue, 4 mẫu, vì sao Game không nhận sự kiện hủy.
3. Ảnh một thư trong `academic.dead-letter` với header `x-death` + 2–3 câu: thư nào, vì sao bị từ chối, vì sao không mất.

Viết **bằng lời của Hùng**. Ảnh lưu trong `docs/images/`, chèn bằng `![mô tả](images/ten-anh.png)`. Sau đó chạy `make pdf` (hoặc nhờ Đăng) để xuất lại PDF.

---

## 7. Phần của Hùng trong buổi trình diễn

Theo [kich-ban-demo.md](../kich-ban-demo.md):

- **Chuẩn bị:** mở sẵn `docs/evidence/summary.txt` và trang quản trị RabbitMQ.
- **Mở đầu (1,5 phút):** đề yêu cầu gì; vì sao dùng broker (mục 2.1); hai kịch bản (mục 2.3).
- **Kịch bản (ii) (3 phút, Đức thao tác):** giải thích mỗi sự kiện tách thành 4 bản sao; chỉ nhãn binding; khi Đức bấm Hủy thì giải thích vì sao không tới Game (mục 2.4); khi Notification tắt thì giải thích queue giữ hộ.
- **Thư sai định dạng:** mở trang quản trị → `academic.dead-letter` → *Get messages* → header `x-death`.
- **Kết (1 phút):** mở `summary.txt`: 14/14 đạt với RabbitMQ thật, chạy lại bằng `scripts/e2e.sh`; nêu hạn chế: một broker, SQLite một máy, dead-letter xử lý thủ công.

Khi thầy hỏi "chứng minh ở đâu": dùng bảng mục 3.1 để mở đúng file.

---

## 8. Tự kiểm tra

1. Message Queue và Pub/Sub khác nhau thế nào? Chứng minh bằng ca nào?
2. Tích hợp qua broker gỡ bỏ những phụ thuộc nào? Còn phụ thuộc gì?
3. Durable và persistent khác nhau thế nào?
4. `student.*` có khớp `student.enrolled.late` không? `student.#` thì sao? `#` thì sao?
5. Dead-letter queue dùng khi nào? Vì sao thư sai định dạng không được thử lại?
6. Vì sao T11a "KHÔNG ĐẠT" lại là kết quả đúng?
7. Subscriber thêm sau có nhận sự kiện cũ không? Ca nào chứng minh?
8. "At-least-once" là gì? Vì sao dẫn tới giao trùng?
9. Notification tắt 10 phút thì thư đi đâu? Bật lại thì sao?
10. Mã 202 khác 200 thế nào? Vì sao API đăng ký trả 202?
11. Chạy lại toàn bộ kiểm thử bằng lệnh gì, mất bao lâu, kết quả ở đâu?
12. Vì sao chọn RabbitMQ mà không chọn Redis Pub/Sub hay Kafka?

---

## 9. Đáp án gợi ý

1. Queue: mỗi thư tới **đúng một** consumer, dùng chia việc – nhiều worker đọc chung một queue (T1: 12 sự kiện chia 4/4/4). Pub/Sub: mỗi thư tới **mọi** subscriber có đăng ký khớp, mỗi subscriber một queue riêng (T4: 5 sự kiện, mỗi bên 5/5).
2. Gỡ: thời gian (bên nhận không cần đang chạy), địa chỉ (chỉ biết tên queue/exchange), số lượng (bên nhận tự đăng ký). Còn: hợp đồng thông điệp (định dạng JSON) và chính broker.
3. Durable là thuộc tính của **queue/exchange** – còn tồn tại sau khi broker khởi động lại. Persistent là thuộc tính của **thông điệp** – được ghi xuống đĩa. Phải có cả hai thì thư mới còn sau khi restart (T8).
4. `student.*` – **không** (`*` chỉ thay một từ, còn thừa `late`). `student.#` – có. `#` – có (khớp mọi thứ).
5. Khi thư không xử lý được: sai định dạng, hoặc lỗi lặp lại sau khi đã thử lại. Thư sai định dạng thì giao lại bao nhiêu lần cũng sai; thử lại chỉ làm nghẽn hàng đợi. Đưa vào dead-letter để không mất mà người kiểm tra được (T3, header `x-death`).
6. T11a cố ý tắt chống trùng để chứng minh vấn đề có thật: worker chết sau khi lập hóa đơn, trước khi xác nhận → thư được giao lại → hóa đơn thứ hai. `verify` phát hiện lỗi (KHÔNG ĐẠT) đúng như dự đoán, nên ca kiểm thử đạt. T11b bật chống trùng thì ĐẠT.
7. Không. Exchange không lưu thư, chỉ chép vào những queue đang tồn tại lúc gửi; queue của subscriber mới được tạo khi nó bật lần đầu. T6: Game nhận 3/3 sự kiện mới, lần gửi trước đó Game "· chưa tham gia".
8. Broker bảo đảm mỗi thư được giao **ít nhất** một lần: chưa nhận được xác nhận thì giao lại. Nếu bên nhận đã xử lý xong nhưng chết trước khi kịp xác nhận, broker không biết, giao lại → xử lý lần hai. Vì vậy bên nhận phải chống trùng (idempotent).
9. Thư nằm trong queue riêng `notification.events` (Ready tăng), không mất, không ảnh hưởng Finance, Analytics, Game. Bật lại, Notification đọc hết thư tồn (T5).
10. 200 OK: đã xử lý xong. 202 Accepted: đã nhận và **lưu**, sẽ xử lý sau. API đăng ký chỉ lưu vào CSDL + outbox rồi trả ngay; việc gửi lên RabbitMQ và các bên nhận xử lý diễn ra bất đồng bộ.
11. `scripts/e2e.sh` (trên VPS phải dừng demo trước), khoảng 3–4 phút, kết quả ở `docs/evidence/`, tóm tắt ở `summary.txt`.
12. RabbitMQ có sẵn mọi thứ đề cần (queue, ack, lưu đĩa, dead-letter, exchange topic). Redis Pub/Sub không lưu thư, subscriber tắt là mất (trượt T5). Kafka mạnh khi cần lưu log lâu và đọc lại, thông lượng rất lớn, nhưng nặng và không có ack từng thư hay dead-letter sẵn.
