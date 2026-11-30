# Tài liệu học – Hùng
## Lý thuyết, kiểm thử T1–T13, minh chứng

Mục tiêu: nói được lý thuyết của đề 07 bằng lời của mình; với mỗi yêu cầu của đề, chỉ ra **ca kiểm thử nào chứng minh** và **đọc kết quả ở đâu**; thao tác được trang quản trị RabbitMQ và Postman. **Không cần sửa code.**

---

## 1. Câu chuyện của hệ thống (nói lại được trong 1 phút)

Sinh viên đăng ký học phần ở **Academic**. Finance (lập hóa đơn), Notification (báo tin), Analytics (thống kê), Game (bản đồ) cần biết. Academic không gọi từng bên mà gửi **sự kiện** lên **RabbitMQ**:

- **Kịch bản (i) – Message Queue:** một hàng đợi `finance.work`, 3 Finance Worker cùng lấy việc. Mỗi sự kiện chỉ **một** worker xử lý → chia tải.
- **Kịch bản (ii) – Publish/Subscribe:** exchange `academic.events`. Mỗi ứng dụng có hàng đợi riêng và tự đăng ký mẫu sự kiện nó cần → mỗi bên nhận **một bản sao** những sự kiện khớp đăng ký.

---

## 2. Lý thuyết cần trình bày

### 2.1. Khái niệm

| Khái niệm | Định nghĩa ngắn | Trong demo |
|---|---|---|
| Producer | Ứng dụng gửi thông điệp | Academic |
| Consumer / Subscriber | Ứng dụng nhận và xử lý | Finance Worker; Finance, Notification, Analytics, Game |
| Message Channel | Kênh logic thông điệp đi qua; hai bên chỉ biết kênh | queue, exchange |
| Message Broker | Phần mềm trung gian nhận, lưu, định tuyến, giao thông điệp | RabbitMQ 4.1 |
| Event-driven Integration | Tích hợp bằng cách phát "điều đã xảy ra"; bên nhận tự quyết định làm gì | `student.enrolled`, `student.dropped` |

### 2.2. Message Queue vs Publish/Subscribe

| | Message Queue | Publish/Subscribe |
|---|---|---|
| Một thông điệp tới | Đúng **một** consumer | **Mọi** subscriber có đăng ký khớp |
| Để làm gì | Chia tải cùng một việc | Phát cho nhiều ứng dụng khác nhau |
| RabbitMQ làm thế nào | Nhiều consumer đọc **chung một queue** | Mỗi subscriber **một queue riêng** bind vào exchange |

### 2.3. Exchange và binding

Producer gửi tới **exchange** kèm **routing key**. **Binding** nói "queue này nhận những key khớp mẫu …".

| Loại exchange | Quy tắc |
|---|---|
| Direct / default | key phải trùng |
| Fanout | gửi cho mọi queue đã bind |
| **Topic** (dùng ở kịch bản ii) | so khớp mẫu: `*` = đúng một từ, `#` = không hoặc nhiều từ |

Bảng phải thuộc (đây là "nhận theo đăng ký của mình"):

| Queue | Binding | `student.enrolled` | `student.dropped` |
|---|---|---|---|
| `finance.events` | `student.*` | nhận | nhận |
| `notification.events` | `student.*` | nhận | nhận |
| `analytics.events` | `#` | nhận | nhận |
| `game.events` | `student.enrolled` | nhận | **không** |

### 2.4. Độ tin cậy – nói đơn giản

| Cơ chế | Nói đơn giản |
|---|---|
| Durable queue | Hộp thư còn sau khi RabbitMQ khởi động lại |
| Persistent message | Thư được ghi xuống đĩa, khởi động lại không mất |
| Publisher confirm | RabbitMQ báo lại "đã nhận thư" cho Academic |
| Ack thủ công | Người nhận xử lý xong mới báo "xóa thư"; chết giữa chừng thì thư được giao lại |
| Prefetch = 1 | Mỗi worker cầm tối đa 1 thư chưa xong → chia việc công bằng |
| Dead-letter queue | Thư hỏng chuyển sang hộp riêng để người kiểm tra, không mất, không giao lại mãi |
| At-least-once | RabbitMQ bảo đảm giao **ít nhất** một lần – có thể giao trùng |
| Idempotent consumer | Người nhận nhớ mã thư đã xử lý; gặp lại thì bỏ qua → không lập trùng hóa đơn |
| Transactional Outbox | Academic ghi thư vào sổ của mình trước; RabbitMQ ngừng thì gửi bù sau |

### 2.5. So sánh công cụ (nếu thầy hỏi "sao chọn RabbitMQ")

RabbitMQ có sẵn queue, ack, lưu đĩa, DLQ, exchange topic → làm được cả hai kịch bản chỉ bằng cấu hình. **Redis Pub/Sub** không lưu thư, không ack (subscriber tắt là mất). **Kafka** lưu log lâu và đọc lại được, mạnh với luồng dữ liệu rất lớn nhưng nặng so với demo. **NATS core** nhẹ nhưng không lưu thư (cần JetStream).

---

## 3. Bộ kiểm thử T1–T13

Chạy: `scripts/e2e.sh` (≈ 3 phút, RabbitMQ thật). Kết quả lưu trong `docs/evidence/`, tóm tắt ở `summary.txt`. Lần gần nhất: **14/14 đạt** trên VPS.

| Mã | Chứng minh yêu cầu gì | Làm thế nào | Kết quả (mở file nào) |
|---|---|---|---|
| T1 | (i) một queue, nhiều worker chia tải | 3 worker, gửi 12 | W1/W2/W3 mỗi worker 4; 12/12 đúng một lần – `T1-chia-tai.txt` |
| T2 | Lỗi: worker chết khi đang xử lý | W1 tự chết ở thư thứ 2 | Thư W1 đang giữ được W khác nhận lại (`giao lại`); 12/12 – `T2-worker-chet.txt` |
| T3 | Lỗi: thư sai định dạng | 3 thư đúng + 1 thư sai | Thư sai vào `academic.dead-letter`, header `x-death` – `T3-sai-hop-dong.txt` |
| T4 | (ii) mỗi subscriber một bản sao | 3 subscriber, gửi 5 | 5/5 ở cả ba bên, cùng `event_id` – `T4-pubsub.txt` |
| T5 | Subscriber tạm tắt | tắt Notification, gửi 5 | Hộp thư giữ 5 (Ready = 5); bật lại nhận đủ – `T5-…txt` |
| T6 | Thêm subscriber không sửa Academic | chạy thêm Game | Game nhận thư mới; lần gửi trước Game "· chưa tham gia" – `T6-…txt` |
| T7 | Gửi khi chưa có worker | không bật worker, gửi 5 | `finance.work` Ready = 5 – `T7-T8-ben-vung.txt` |
| T8 | RabbitMQ khởi động lại | restart rồi mới bật worker | Vẫn còn 5, xử lý đủ – `T7-T8-ben-vung.txt` |
| T9 | Thêm worker nhanh hơn | 12 thư × 0,5 s | 1 worker 6,4 s; 3 worker 2,3 s – `T9-mo-rong.txt` |
| T10 | **Nhận theo đăng ký** | 3 đăng ký + 2 hủy | Hủy tới Finance/Notification/Analytics, **không tới Game** – `T10-theo-dang-ky.txt` |
| T11a | Worker chết **sau** khi lập hóa đơn, không chống trùng | `-crash-after 2 -idempotent=false` | CSDL có **2 hóa đơn** cho 1 sự kiện → KHÔNG ĐẠT (đúng dự đoán) – `T11a-…txt` |
| T11b | Như trên, có chống trùng | `-crash-after 2` | Lần nhận lại bị chặn (`duplicate`), mỗi sự kiện 1 hóa đơn – `T11b-…txt` |
| T12 | RabbitMQ khởi động lại khi worker đang chạy | restart broker, gửi 6 | Worker log "ĐÃ KẾT NỐI LẠI", xử lý 6/6 – `T12-tu-ket-noi-lai.txt` |
| T13 | RabbitMQ **ngừng hẳn** | dừng broker, gọi API đăng ký 4 lượt, bật lại | API vẫn trả 202, outbox giữ 4, sau đó gửi bù đủ – `T13-outbox.txt` |

### Đọc bảng của `verify`

Kịch bản (i):

```
EVENT ID     HÓA ĐƠN TRONG CSDL  ACK XONG BỞI  DIỄN BIẾN (nhật ký)
ev-dfdf-006  1 (W3)              W3            W1:received → W3:received(giao lại) → W3:processed(giao lại)
```

→ W1 nhận rồi chết, W3 nhận lại (cờ giao lại) và xử lý xong; CSDL có đúng 1 hóa đơn.

Kịch bản (ii): mỗi cột là một subscriber, dưới tên có binding.

| Ký hiệu | Nghĩa |
|---|---|
| ✓ | Đã xử lý |
| … | Đã nhận, đang xử lý |
| ✗ | Lẽ ra phải nhận mà chưa có (subscriber đang tắt) |
| – | Không đăng ký loại sự kiện này (đúng thiết kế) |
| · | Subscriber tham gia sau lần gửi này (đúng thiết kế) |

**Vì sao T11a "KHÔNG ĐẠT" mà tổng kết vẫn ĐẠT?** Vì mục đích của T11a là **chỉ ra lỗi** khi không chống trùng: nhật ký ack báo 6/6 "đúng một lần" nhưng CSDL có 2 hóa đơn. Test đạt khi `verify` phát hiện ra lỗi đó.

---

## 4. Trang quản trị RabbitMQ

Mở: máy cá nhân <http://localhost:15672> (demo / demo); VPS: nhờ Đăng mở đường hầm `ssh -L 15672:127.0.0.1:15672 root@<ip>`.

| Tab | Xem gì để chỉ cho thầy |
|---|---|
| **Queues** | Danh sách queue; cột *Ready* (đang chờ), *Unacked* (đang xử lý), *Consumers* |
| Queues → `finance.work` | Biểu đồ số thư; mục *Consumers* có W1, W2, W3; *Features*: `D` (durable), `DLX` |
| **Exchanges** → `academic.events` | Type **topic**; mục *Bindings*: 4 queue với 4 mẫu ở bảng 2.3 |
| Queues → `academic.dead-letter` → *Get messages* | Xem thư hỏng; *Ack mode*: "Nack message requeue true" để xem mà không xóa; header `x-death` cho biết queue gốc và lý do `rejected` |

---

## 5. Postman (hoặc curl)

Collection có sẵn: `docs/postman/thht27.postman_collection.json` (13 request, mỗi request có kiểm thử mã trạng thái và nội dung).
Postman → **Import** → chọn file → chuột phải collection → **Run collection** → **Run**: kết quả phải là 13 request đạt. Chụp màn hình kết quả làm minh chứng. Biến `baseUrl` mặc định là VPS; chạy trên máy thì đổi thành `http://127.0.0.1:8080`.

Các request trong collection (gọi qua trang công khai, Dashboard chuyển tiếp sang Academic):

| Request | Body | Phản hồi thật |
|---|---|---|
| `GET https://thht27.dangpham.id.vn/api/health` | – | `200 {"status":"ok"}` |
| `GET …/api/catalog` | – | `200` danh sách sinh viên, học phần, học phí |
| `POST …/api/send` | `{"mode":"pubsub","student_id":"SV005","course_id":"MA101"}` | `202 {"run":"6638","mode":"pubsub","target":"exchange academic.events (routing key student.enrolled)","event_ids":["ev-6638-001"],"queued":true}` |
| `POST …/api/send` (hủy) | `{"mode":"pubsub","type":"dropped","student_id":"SV005","course_id":"MA101"}` | `202`, routing key `student.dropped` |
| `POST …/api/send` (lỗi) | `{"mode":"abc"}` | `400 mode phải là "work" hoặc "pubsub"` |
| `POST …/api/send` (lỗi) | `{"mode":"work","type":"dropped",…}` | `400 sự kiện hủy (dropped) chỉ dùng ở kịch bản pubsub` |
| `POST …/api/send` (lỗi) | `{"mode":"work","n":999}` | `400 mỗi lần gửi tối đa 50 sự kiện` |
| `POST …/api/send` (lỗi) | `{"mode":"work","student_id":"SV999","course_id":"TH301"}` | `400 không có sinh viên "SV999"…` |
| `GET …/api/queues` | – | số liệu queue, binding, `outbox_pending` |

Header cho POST: `Content-Type: application/json`. Mã **202 Accepted** nghĩa là Academic đã lưu bền đăng ký vào CSDL + outbox; việc gửi lên RabbitMQ diễn ra ngay sau đó (bất đồng bộ).

---

## 6. Việc Hùng tự tay làm

Để khi thầy hỏi "em làm gì trong dự án", Hùng có phần của riêng mình – commit bằng tài khoản của Hùng (nhờ Đăng thêm làm collaborator của repo `thht-27`).

**Việc 1 – Chạy collection Postman.** Import `docs/postman/thht27.postman_collection.json` → *Run collection*. Xong khi: 13 request đều đạt; chụp ảnh màn hình kết quả, lưu vào `docs/images/postman-run.png`.

**Việc 2 – Tự viết thêm 2 kiểm thử Postman** trong request "Số liệu queue, binding, outbox", tab *Scripts → Post-response*:

- `finance.work` có đúng 3 consumer (3 Finance Worker đang chạy).
- Mọi queue có tên kết thúc bằng `.events` đều có ít nhất 1 consumer (mọi subscriber đang online).

Gợi ý: `const j = pm.response.json();` rồi tìm trong `j.queues` (mỗi phần tử có `name`, `consumers`); dùng `pm.test("…", () => pm.expect(…).to.eql(…))` giống các kiểm thử có sẵn. Thử lại: `pm2 stop thht27-W1` trên VPS (nhờ Đăng) → kiểm thử thứ nhất phải **không đạt**; bật lại → đạt. Export collection, ghi đè file cũ.

**Việc 3 – Viết mục 5.4 trong báo cáo** "Kiểm thử thủ công bằng Postman và trang quản trị RabbitMQ" (nửa trang): ảnh chạy Postman, ảnh tab *Exchanges → academic.events → Bindings*, ảnh một thông điệp trong `academic.dead-letter` với header `x-death`; mỗi ảnh 2–3 câu nhận xét **bằng lời của Hùng**. Sau đó chạy `make pdf` (hoặc nhờ Đăng).

## 7. Câu hỏi Hùng cần trả lời được

1. Message Queue và Pub/Sub khác nhau thế nào? Chứng minh bằng ca nào?
2. Durable và persistent khác nhau thế nào?
3. `student.*` có khớp `student.enrolled.late` không? `#` thì sao?
4. Dead-letter queue dùng khi nào? Xem thư trong đó ở đâu?
5. Vì sao T11a "KHÔNG ĐẠT" lại là kết quả đúng?
6. Subscriber thêm sau có nhận sự kiện cũ không? Ca nào chứng minh?
7. Chạy lại toàn bộ kiểm thử bằng lệnh gì, mất bao lâu, kết quả ở đâu?
8. Vì sao chọn RabbitMQ mà không chọn Redis hay Kafka?
