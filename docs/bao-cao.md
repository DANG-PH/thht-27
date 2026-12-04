# BÁO CÁO BÀI TẬP LỚN

**Học phần:** Nhập môn Tích hợp hệ thống
**Giảng viên:** TS. Nguyễn Huy Trung
**Chủ đề 07:** Tích hợp theo mô hình Message Queue và Publish/Subscribe

| Thành viên | Mã sinh viên | Vai trò chính |
|---|---|---|
| Phạm Hải Đăng | [MSSV] | Kiến trúc, backend Go (RabbitMQ, consumer, idempotent, outbox, verify), triển khai VPS, CI/CD |
| Phạm Minh Đức | [MSSV] | Trang web demo Next.js, kết nối Dashboard, phần trình diễn |
| Nguyễn Việt Hùng | [MSSV] | Kiểm thử T1–T13 và minh chứng, phần lý thuyết, Postman/trang quản trị RabbitMQ |

- Mã nguồn backend: <https://github.com/DANG-PH/thht-27> · Giao diện: <https://github.com/DANG-PH/thht-27-fe>
- Demo trực tuyến: <https://thht27.dangpham.id.vn>

---

## Mục lục

1. [Mô tả bài toán](#1-mô-tả-bài-toán)
2. [Kiến thức vận dụng](#2-kiến-thức-vận-dụng)
3. [Phân tích và thiết kế](#3-phân-tích-và-thiết-kế)
4. [Cài đặt và chạy lại demo](#4-cài-đặt-và-chạy-lại-demo)
5. [Kiểm thử và minh chứng](#5-kiểm-thử-và-minh-chứng)
6. [Nhận xét và thảo luận](#6-nhận-xét-và-thảo-luận)
7. [Hạn chế và hướng phát triển](#7-hạn-chế-và-hướng-phát-triển)
8. [Phân công](#8-phân-công)
9. [Công cụ hỗ trợ đã sử dụng](#9-công-cụ-hỗ-trợ-đã-sử-dụng)
10. [Tài liệu tham khảo](#10-tài-liệu-tham-khảo)

---

## 1. Mô tả bài toán

### 1.1. Bối cảnh

Khi một sinh viên đăng ký (hoặc hủy) học phần trên hệ thống **Academic**, nhiều hệ thống khác cần biết:

- **Finance** lập (hoặc hủy) khoản học phí theo số tín chỉ;
- **Notification** gửi thông báo cho sinh viên;
- **Analytics** cập nhật thống kê theo học phần;
- **Enrollment Audit** (ứng dụng thêm sau) ghi nhận các lượt đăng ký mới (không quản lý trạng thái đăng ký hiện tại).

Nếu Academic gọi trực tiếp từng hệ thống, Academic sẽ phụ thuộc vào **thời điểm hoạt động** (một bên ngừng thì đăng ký lỗi theo), vào **danh sách bên nhận** (thêm bên nhận phải sửa Academic) và **không chia tải được** khi lượng đăng ký tăng đột biến đầu học kỳ.

### 1.2. Mục tiêu và đối chiếu yêu cầu đề

Dùng **message broker RabbitMQ** làm trung gian; Academic phát sự kiện một lần. Theo đề, xây dựng **hai kịch bản độc lập**:

| Kịch bản | Mô hình | Bài toán giải quyết |
|---|---|---|
| (i) | **Message Queue** – một queue `finance.work`, ba Finance Worker | Chia tải; mỗi sự kiện chỉ được xử lý thành công một lần |
| (ii) | **Publish/Subscribe** – exchange topic `academic.events`, mỗi ứng dụng một queue riêng | Một sự kiện tới nhiều ứng dụng; mỗi ứng dụng nhận theo đăng ký của mình; thêm ứng dụng không sửa Academic |

| Yêu cầu của đề | Cách đáp ứng | Minh chứng |
|---|---|---|
| Academic phát sự kiện `student.enrolled` | `cmd/academic` (dòng lệnh và HTTP); thêm `student.dropped` để thể hiện lọc theo đăng ký | Mọi ca kiểm thử |
| (i) Một queue, nhiều Finance Worker chia tải | Queue `finance.work`, 3 worker, prefetch = 1, ack thủ công | T1, T9 |
| (ii) Pub/Sub tới Finance, Notification, Analytics, mỗi bên queue riêng | Exchange topic; mỗi subscriber tự tạo queue `<tên>.events` và tự bind | T4, T5 |
| Thể hiện ID sự kiện và nhật ký nhận tin | `event_id` trong body và thuộc tính `message_id`; nhật ký terminal, `logs/*.jsonl`, trang web | Mọi file minh chứng |
| Cùng một thông điệp chỉ một worker xử lý (khi thành công) | Ack thủ công; `cmd/verify` đối chiếu cả nhật ký lẫn CSDL hóa đơn | T1, T2, T11 |
| Subscriber nhận sự kiện **theo đăng ký của mình** | Mỗi subscriber bind một mẫu khác nhau: `student.*`, `#`, `student.enrolled` | T10 |
| Bổ sung subscriber không sửa mã publisher | `cmd/audit-sub` thêm ở commit riêng, không đổi file nào của Academic | T6 |
| Yêu cầu chung: ít nhất một lỗi/ngoại lệ | Worker chết (trước/sau khi xử lý), sai hợp đồng → DLQ, subscriber tắt, broker khởi động lại, broker ngừng hẳn | T2, T3, T5, T8, T11, T12, T13 |

### 1.3. Phạm vi

- Mô hình thử nghiệm nhỏ, chạy được trên một máy và trên VPS, chạy lại được bằng một lệnh (`scripts/e2e.sh`).
- **Dữ liệu giả lập**: 12 lượt đăng ký cho 3 sinh viên × 4 học phần trong `data/enrollments.csv`. Tên hiển thị là ba thành viên nhóm: Phạm Hải Đăng, Nguyễn Việt Hùng, Phạm Minh Đức. Mã SV001–SV003 là mã demo, không phải MSSV thật; đăng ký và học phí là dữ liệu mẫu.
- Nghiệp vụ trong từng ứng dụng được giản lược; trọng tâm là cơ chế trao đổi thông điệp và độ tin cậy.

---

## 2. Kiến thức vận dụng

### 2.1. Tích hợp hướng sự kiện (Event-driven Integration)

Một **sự kiện** là thông báo rằng một việc *đã xảy ra* ("SV001 đã đăng ký TH301"). Bên phát không ra lệnh cho bên nhận; mỗi bên nhận tự quyết định phản ứng. Bên phát và bên nhận chỉ thống nhất về **định dạng sự kiện**, không cần biết nhau – đó là **phụ thuộc lỏng** (loose coupling).

### 2.2. Các khái niệm cơ bản

| Khái niệm | Ý nghĩa | Trong demo |
|---|---|---|
| **Message** | Gói dữ liệu truyền giữa các ứng dụng: phần thân và thuộc tính | JSON sự kiện + `message_id`, `type`, `delivery_mode` |
| **Message Channel** | Kênh logic thông điệp đi qua; hai bên chỉ biết kênh | Queue `finance.work`, exchange `academic.events`, các queue `*.events` |
| **Producer / Publisher** | Ứng dụng tạo và gửi thông điệp | Academic |
| **Consumer / Subscriber** | Ứng dụng nhận và xử lý | Finance Worker, Finance, Notification, Analytics, Enrollment Audit |
| **Message Broker** | Phần mềm trung gian nhận, lưu, định tuyến, giao thông điệp | RabbitMQ 4.1 |

### 2.3. Message Queue (Point-to-Point Channel, Competing Consumers)

Thông điệp vào **một queue**; nhiều consumer cùng đọc nhưng **mỗi thông điệp chỉ giao cho một consumer**. Các consumer "cạnh tranh" lấy việc nên mẫu này còn gọi là **Competing Consumers**. Tăng số consumer để tăng thông lượng mà không sửa producer.

> *Point-to-Point Channel* ở đây là một loại **kênh** (mỗi thông điệp tới một bên nhận), khác với *kiến trúc Point-to-Point* (các ứng dụng nối trực tiếp với nhau) của chủ đề so sánh với Hub-and-Spoke.

### 2.4. Publish/Subscribe

Publisher gửi sự kiện lên một kênh chung; **mỗi subscriber đã đăng ký nhận một bản sao**. Subscriber này chậm hay ngừng không làm subscriber khác mất sự kiện.

### 2.5. So sánh Message Queue và Publish/Subscribe

| Tiêu chí | Message Queue | Publish/Subscribe |
|---|---|---|
| Một thông điệp được giao cho | Đúng một consumer trong nhóm | Mọi subscriber có đăng ký khớp (mỗi bên một bản sao) |
| Mục đích | Chia tải cùng một loại việc | Phân phối sự kiện tới nhiều ứng dụng |
| Thêm consumer | Tăng thông lượng, tổng số lần xử lý không đổi | Thêm một ứng dụng nhận, tổng số bản sao tăng |
| Quan hệ giữa các consumer | Cùng một ứng dụng, nhiều tiến trình | Khác ứng dụng, khác nghiệp vụ |
| Trong RabbitMQ | Nhiều consumer đọc **chung một queue** | Mỗi subscriber **một queue riêng** bind vào exchange |

Hai mô hình kết hợp được: nếu Finance ở kịch bản (ii) cần chia tải, chạy nhiều tiến trình cùng đọc `finance.events` – giữa các ứng dụng là Pub/Sub, bên trong Finance là Message Queue.

### 2.6. Định tuyến trong RabbitMQ (AMQP 0-9-1)

Producer không gửi thẳng vào queue mà gửi tới **exchange** kèm **routing key**. Exchange dựa vào các **binding** (exchange → queue, kèm binding key) để chép thông điệp vào queue.

| Loại exchange | Quy tắc | Dùng trong demo |
|---|---|---|
| Default (`""`) | Loại direct có sẵn; mọi queue tự bind với key = tên queue | Kịch bản (i): key `finance.work` |
| Direct | Routing key phải trùng binding key | – |
| Fanout | Chép tới mọi queue đã bind, bỏ qua key | Dead-letter exchange `academic.dlx` |
| Topic | So khớp theo mẫu: các từ cách nhau bởi dấu chấm; `*` khớp **đúng một** từ, `#` khớp **không hoặc nhiều** từ | Kịch bản (ii): `academic.events` |

Ví dụ với các binding của demo (quy tắc được kiểm thử trong `internal/infra/rabbitmq/rabbitmq_test.go`):

| Binding key | `student.enrolled` | `student.dropped` | `payment.completed` (giả định) |
|---|---|---|---|
| `student.enrolled` (Enrollment Audit) | nhận | – | – |
| `student.*` (Finance, Notification) | nhận | nhận | – |
| `#` (Analytics) | nhận | nhận | nhận |

Không binding nào khớp thì thông điệp bị bỏ. Đây cũng là lý do subscriber thêm sau không nhận các sự kiện phát trước khi nó có queue (mục 6.4).

### 2.7. Cơ chế bảo đảm tin cậy

| Cơ chế | Mô tả | Giải quyết |
|---|---|---|
| **Durable queue/exchange** | Định nghĩa còn sau khi broker khởi động lại | Mất cấu hình khi restart |
| **Persistent message** (`delivery_mode = 2`) | Thông điệp ghi xuống đĩa | Mất thông điệp đang chờ khi restart |
| **Publisher confirm** | Broker xác nhận đã nhận (và lưu) thông điệp | Producer tưởng đã gửi nhưng thông điệp mất |
| **Ack thủ công** | Consumer chỉ ack sau khi xử lý xong; chưa ack là *Unacked* | Consumer chết giữa chừng làm mất thông điệp |
| **Redelivery** | Kết nối đóng khi còn thông điệp chưa ack → broker giao lại (`redelivered = true`) | Như trên |
| **Prefetch (QoS)** | Giới hạn số thông điệp chưa ack mỗi consumer giữ | Worker bận bị dồn việc |
| **Dead-letter exchange/queue** | Thông điệp bị `nack(requeue=false)` chuyển sang exchange dự phòng | Thông điệp lỗi bị mất hoặc giao lại vô hạn |
| **Idempotent Receiver** | Bên nhận ghi nhớ `event_id` đã xử lý; gặp lại thì bỏ qua | Xử lý trùng do at-least-once |
| **Transactional Outbox** | Producer ghi dữ liệu nghiệp vụ và thông điệp cần gửi trong **một transaction**; tiến trình nền gửi sau | Broker ngừng làm mất sự kiện / "ghi hai nơi" không nhất quán |
| **Tự kết nối lại** | Mất kết nối thì chờ tăng dần rồi kết nối lại, khai báo lại topology | Phải khởi động lại tiến trình bằng tay |

**At-least-once:** với ack thủ công, RabbitMQ bảo đảm mỗi thông điệp được giao **ít nhất một lần**, không bảo đảm **đúng một lần**. "Đúng một lần" về mặt nghiệp vụ chỉ đạt được khi **bên nhận idempotent** – demo chứng minh bằng ca T11 (mục 6.2).

### 2.8. So sánh một số công cụ truyền thông điệp

| Công cụ | Mô hình | Lưu thông điệp | Xác nhận xử lý | Subscriber tham gia muộn |
|---|---|---|---|---|
| **RabbitMQ** | Broker có queue; định tuyến qua exchange | Có (durable + persistent) | Có (ack/nack) | Chỉ nhận sự kiện phát sau khi có queue |
| **Redis Pub/Sub** | Gửi thẳng tới client đang kết nối | Không | Không | Mất mọi thông điệp phát khi không kết nối |
| **NATS (core)** | Pub/Sub theo subject; *queue group* để chia tải | Không (JetStream thì có) | Không (JetStream có) | Như Redis Pub/Sub |
| **Apache Kafka** | Log phân tán; consumer tự giữ offset | Có, theo thời hạn | Commit offset | Đọc lại từ đầu log (replay) |

**Lý do chọn RabbitMQ:** đề gợi ý; một broker hỗ trợ cả hai mô hình chỉ bằng khai báo topology khác nhau; có sẵn ack, persistence, dead-letter, exchange topic; trang quản trị cho thấy *Ready/Unacked* và binding để làm minh chứng.

### 2.9. Vì sao không dùng goroutine/channel của Go thay cho broker

Channel của Go cũng là "hàng đợi" và nhiều goroutine đọc chung một channel cũng là competing consumers, nhưng chỉ **trong một tiến trình**:

| | Channel của Go | RabbitMQ |
|---|---|---|
| Phạm vi | Trong một tiến trình | Giữa các ứng dụng độc lập, khác máy, khác ngôn ngữ |
| Tiến trình chết | Mất toàn bộ thông điệp trong bộ nhớ | Thông điệp còn trong queue (durable + persistent) |
| Ack / giao lại / dead-letter | Không có | Có |
| Thêm bên nhận | Sửa và build lại chương trình | Ứng dụng mới tự bind, không sửa ai |

Đề bài yêu cầu trao đổi giữa **các thành phần độc lập** nên cần middleware. Trong demo, goroutine/channel chỉ dùng ở bên trong từng tiến trình (ví dụ Dashboard phát dữ liệu cho nhiều trình duyệt).


### 2.10. Đối chiếu với Enterprise Integration Patterns

Mỗi cơ chế trong demo ứng với một mẫu tích hợp có tên trong *Enterprise Integration Patterns* (Hohpe & Woolf):

| Mẫu (EIP) | Ý nghĩa | Trong demo | Ca kiểm thử |
|---|---|---|---|
| Message Channel | Kênh logic; bên gửi và bên nhận chỉ biết kênh, không biết nhau | Queue `finance.work`, exchange `academic.events`, các queue `*.events` | Mọi ca |
| Event Message | Thông điệp báo một việc đã xảy ra, bên nhận tự quyết định phản ứng | `student.enrolled`, `student.dropped` | Mọi ca |
| Point-to-Point Channel | Mỗi thông điệp chỉ tới một bên nhận | `finance.work` | T1 |
| Competing Consumers | Nhiều consumer cùng đọc một kênh để chia tải | W1, W2, W3 | T1, T9 |
| Publish-Subscribe Channel | Mỗi bên đăng ký nhận một bản sao | Exchange topic + queue riêng mỗi ứng dụng | T4 |
| Durable Subscriber | Subscriber vắng mặt không mất thông điệp | Queue riêng durable của Notification giữ thư khi tắt | T5 |
| Selective Consumer / Message Filter | Chỉ nhận những thông điệp mình quan tâm | Binding `student.enrolled` của Enrollment Audit, `student.*`, `#` | T10 |
| Guaranteed Delivery | Lưu bền để thông điệp không mất khi hệ thống lỗi | Queue durable, message persistent, publisher confirm | T7, T8 |
| Invalid Message Channel | Thông điệp không đúng định dạng đưa sang kênh riêng | Sai hợp đồng → `academic.dead-letter` | T3 |
| Dead Letter Channel | Thông điệp không xử lý được sau khi thử lại đưa sang kênh riêng | Lỗi lặp lại ở lần giao lại → `academic.dead-letter` | – |
| Idempotent Receiver | Bên nhận bỏ qua thông điệp đã xử lý | `processed_events(event_id)` cùng transaction với hóa đơn | T11 |
| Transactional Client (Transactional Outbox) | Gửi/nhận gắn với transaction của ứng dụng | Academic ghi lượt đăng ký + outbox trong một transaction; Finance chỉ ack sau khi commit | T11, T13 |

Trong RabbitMQ, *Invalid Message Channel* và *Dead Letter Channel* dùng chung cơ chế dead-letter exchange; header `x-death` cho biết queue gốc và lý do.

---

## 3. Phân tích và thiết kế

### 3.1. Thành phần hệ thống

| Thành phần | Vai trò | Mã nguồn |
|---|---|---|
| RabbitMQ 4.1 + trang quản trị | Message broker | `docker-compose.yml` |
| Academic | Producer: nhận đăng ký (HTTP hoặc dòng lệnh), ghi CSDL + outbox, relay publish | `cmd/academic`, `internal/academic` |
| Finance Worker W1–W3 | Consumer kịch bản (i): lập hóa đơn vào CSDL Finance, chống trùng | `cmd/finance-worker`, `internal/finance` |
| Finance, Notification, Analytics | Subscriber kịch bản (ii) | `cmd/finance-sub`, `cmd/notification-sub`, `cmd/analytics-sub` |
| Enrollment Audit | Subscriber thứ tư, thêm sau, chỉ đăng ký `student.enrolled` | `cmd/audit-sub` |
| Verify | Đối chiếu nhật ký và CSDL, kết luận đạt/không đạt | `cmd/verify` |
| Dashboard API | Dịch vụ quan sát và chuyển tiếp thao tác gửi cho web: SSE nhật ký, số liệu queue, binding, outbox | `cmd/dashboard` |
| Trang web demo | Trình diễn trực quan theo thời gian thực | repo `thht-27-fe` (Next.js) |
| Kiểm thử tự động | T1–T13 với RabbitMQ thật, lưu minh chứng | `scripts/e2e.sh` |

Ngôn ngữ: **Go 1.25** với `github.com/rabbitmq/amqp091-go` (thư viện AMQP chính thức), `modernc.org/sqlite` (SQLite thuần Go); web **Next.js 16** (React 19, TypeScript).

### 3.2. Kiến trúc tổng thể

```mermaid
flowchart TB
    subgraph MQ["(i) Chia tải — một queue"]
      direction LR
      A["Academic"] --> Q["finance.work"] --> W["Finance Worker<br/>W1 · W2 · W3"]
      W --> DB[("Finance DB<br/>hóa đơn + chống trùng")]
    end
    subgraph PS["(ii) Phát bản sao — mỗi ứng dụng một queue"]
      direction LR
      A2["Academic"] --> E["academic.events<br/>topic exchange"]
      E --> F["finance.events<br/>Finance"]
      E --> N["notification.events<br/>Notification"]
      E --> AN["analytics.events<br/>Analytics"]
      E --> AU["audit.events<br/>Enrollment Audit — thêm sau"]
    end
```

Hai kịch bản có topology độc lập. Luồng outbox, xác nhận publish và transaction chống trùng được trình bày riêng ở mục 3.7.

Academic và Finance Worker có **CSDL nghiệp vụ riêng**; các service nghiệp vụ trao đổi qua RabbitMQ. Dashboard là công cụ quan sát, đọc CSDL Academic/Finance ở chế độ chỉ đọc để đối chiếu; không dùng truy cập này để điều phối nghiệp vụ.

### 3.3. Kịch bản (i) – Message Queue

```mermaid
flowchart LR
    A["Academic"] -->|"routing key = finance.work"| X(("default exchange"))
    X --> Q[["queue finance.work (durable)"]]
    Q -->|"mỗi thông điệp → 1 worker"| W1["Finance Worker W1"]
    Q --> W2["Finance Worker W2"]
    Q --> W3["Finance Worker W3"]
```

### 3.4. Kịch bản (ii) – Publish/Subscribe theo đăng ký

```mermaid
flowchart LR
    A["Academic"] -->|"key = student.enrolled / student.dropped"| E{{"exchange academic.events (topic)"}}
    E -->|"student.*"| QF[["finance.events"]] --> F["Finance: lập / hủy hóa đơn"]
    E -->|"student.*"| QN[["notification.events"]] --> N["Notification: thông báo"]
    E -->|"#"| QA[["analytics.events"]] --> AN["Analytics: thống kê"]
    E -->|"student.enrolled"| QG[["audit.events"]] --> G["Audit: nhật ký đăng ký mới (thêm sau)"]
```

**Subscriber tự khai báo** queue và binding của mình (`internal/infra/rabbitmq.DeclareSubscription`), nên Academic không giữ danh sách bên nhận.

### 3.5. Topology RabbitMQ

| Tên | Loại | Thuộc tính | Liên kết | Bên khai báo |
|---|---|---|---|---|
| `finance.work` | Queue | durable, `x-dead-letter-exchange = academic.dlx` | default exchange, key `finance.work` | Academic (relay) và Finance Worker |
| `academic.events` | Exchange topic | durable | – | Academic và mọi subscriber |
| `finance.events`, `notification.events` | Queue | durable, có DLX | bind `student.*` | Chính subscriber đó |
| `analytics.events` | Queue | durable, có DLX | bind `#` | Analytics |
| `audit.events` | Queue | durable, có DLX | bind `student.enrolled` | Enrollment Audit |
| `academic.dlx` / `academic.dead-letter` | Exchange fanout / Queue | durable | dlx → dead-letter | Mọi bên (qua thư viện chung) |

Khai báo trong RabbitMQ là *idempotent*; mọi khai báo đi qua `internal/infra/rabbitmq` để tham số luôn giống nhau (khác nhau sẽ gặp `PRECONDITION_FAILED`).

### 3.6. Hợp đồng thông điệp

```json
{
  "event_id": "ev-a3f9-001",
  "event_type": "student.enrolled",
  "schema_version": 1,
  "occurred_at": "2026-11-30T05:00:00Z",
  "student_id": "SV001",
  "full_name": "Phạm Hải Đăng",
  "course_id": "TH301",
  "course_name": "Nhập môn tích hợp hệ thống",
  "credits": 3,
  "semester": "2026-1"
}
```

| Trường | Bắt buộc | Ràng buộc |
|---|---|---|
| `event_id` | Có | Duy nhất, dạng `ev-<mã lần gửi>-<số thứ tự>`; dùng để đối chiếu và chống trùng |
| `event_type` | Có | `student.enrolled` hoặc `student.dropped`; đồng thời là routing key |
| `schema_version` | Không | ≤ phiên bản consumer hỗ trợ (hiện là 1) |
| `student_id`, `course_id` | Có | Khác rỗng |
| `credits` | Có | > 0 |
| còn lại | Không | – |

Thuộc tính AMQP: `message_id = event_id` (đọc được ID kể cả khi thân hỏng), `type = event_type`, `delivery_mode = 2`, `app_id = academic`. Consumer **bỏ qua trường lạ** (*tolerant reader*): Academic thêm trường thì consumer cũ vẫn chạy; chỉ khi đổi không tương thích mới tăng `schema_version`.

### 3.7. Luồng dữ liệu

**Phát sự kiện (Transactional Outbox):**

```mermaid
sequenceDiagram
    participant U as Web / dòng lệnh
    participant A as Academic (Sender)
    participant DB as academic.db
    participant R as Relay
    participant MQ as RabbitMQ
    U->>A: POST /api/enroll
    A->>DB: BEGIN, INSERT registrations, INSERT outbox, COMMIT
    A-->>U: 202 Accepted (event_ids)
    A->>R: Notify()
    R->>DB: thuê (lease) các dòng outbox chưa gửi, theo thứ tự
    R->>MQ: publish (persistent) + chờ confirm
    MQ-->>R: ack
    R->>DB: published_at = now
    Note over R,MQ: Broker ngừng → publish lỗi → thử lại 1s, 2s, 4s… (tối đa 10s), sự kiện vẫn nằm trong outbox
```

**Kịch bản (i):** RabbitMQ đưa thông điệp vào `finance.work`, giao cho một worker còn trống (prefetch = 1) → worker kiểm tra hợp đồng, lập hóa đơn trong CSDL Finance → **ack** → broker xóa thông điệp.

**Kịch bản (ii):** exchange chép thông điệp vào **mọi** queue có binding khớp routing key → mỗi subscriber xử lý và ack độc lập.

**Worker chết sau khi lập hóa đơn, trước khi ack (Idempotent Receiver):**

```mermaid
sequenceDiagram
    participant R as RabbitMQ (finance.work)
    participant W1 as Worker W1
    participant W2 as Worker W2
    participant DB as finance.db
    R->>W1: giao ev-…-004
    W1->>DB: BEGIN, chưa có processed_events(ev-004) → INSERT invoice + processed_events, COMMIT
    W1--xR: chết trước khi ack
    Note over R: thông điệp chưa ack quay lại queue
    R->>W2: giao lại ev-…-004 (redelivered = true)
    W2->>DB: BEGIN, đã có processed_events(ev-004) → ROLLBACK
    W2->>R: ack (bỏ qua, ghi "duplicate")
```

### 3.8. Xử lý lỗi và ngoại lệ

| Tình huống | Cơ chế | Kết quả | Ca |
|---|---|---|---|
| Worker chết khi đang xử lý (trước khi ghi) | Ack thủ công + redelivery | Giao lại cho worker khác; mỗi sự kiện vẫn có đúng một hóa đơn | T2 |
| Worker chết **sau** khi ghi, trước khi ack | Idempotent Receiver: `processed_events` + hóa đơn trong một transaction | Lần giao lại bị nhận ra, không lập trùng | T11 |
| Thông điệp sai hợp đồng | `nack(requeue=false)` → dead-letter | Chuyển vào `academic.dead-letter` chờ kiểm tra, không giao lại | T3 |
| Lỗi nghiệp vụ tạm thời | Lần đầu `nack(requeue=true)`; lỗi lặp lại ở lần giao lại → dead-letter | Thử lại một lần, không treo queue | – |
| Subscriber tạm ngừng | Queue durable của nó vẫn nhận bản sao | Bật lại nhận đủ | T5 |
| Chưa có worker khi gửi | Queue được khai báo trước khi gửi | Thông điệp chờ trong queue | T7 |
| RabbitMQ khởi động lại | Durable + persistent; consumer tự kết nối lại | Thông điệp còn nguyên, worker tự nối lại | T8, T12 |
| RabbitMQ ngừng hẳn | Transactional Outbox | Academic vẫn nhận đăng ký; broker sống lại thì gửi bù | T13 |
| Nhiều tiến trình cùng tạo CSDL lúc khởi động | Thử lại khi gặp `SQLITE_BUSY` | Không tiến trình nào chết | Unit test |

### 3.9. Các quyết định thiết kế

| Quyết định | Lý do | Đánh đổi |
|---|---|---|
| (i) dùng default exchange gửi thẳng tới queue | Chỉ có một đích – đúng bản chất Point-to-Point | – |
| (ii) dùng exchange **topic**, routing key = loại sự kiện | Subscriber lọc theo mẫu (`*`, `#`); thêm loại sự kiện không đổi topology | Phức tạp hơn fanout một chút |
| Subscriber tự khai báo queue và binding | Academic không biết danh sách bên nhận | Mỗi subscriber phải dùng đúng tham số queue (gom vào thư viện chung) |
| Ack thủ công, ack **sau** khi xử lý | Không mất thông điệp | Có thể giao trùng → cần idempotent |
| Prefetch = 1 | Chia việc theo năng lực thực tế | Thông lượng thấp hơn prefetch lớn |
| Idempotent theo `event_id` trong **cùng transaction** với hóa đơn | Ghi hóa đơn và đánh dấu đã xử lý cùng thành công hoặc cùng hủy | Cần CSDL có transaction |
| Transactional Outbox ở Academic | Broker ngừng không làm mất đăng ký; không "ghi hai nơi" | Thêm độ trễ nhỏ; relay có thể gửi trùng (phía nhận đã idempotent) |
| Mỗi ứng dụng một CSDL riêng (SQLite) | Quyền sở hữu dữ liệu rõ ràng; không cần thêm máy chủ CSDL trên VPS | SQLite chỉ phù hợp một máy; đổi sang PostgreSQL chỉ cần cài đặt lại Repository |
| Hợp đồng thông điệp tách thành gói riêng | Các ứng dụng chỉ phụ thuộc vào hợp đồng | – |
| Cấu hình qua biến môi trường / `.env` | Đổi môi trường không sửa mã | – |
| Ghi nhật ký JSON Lines cho mọi bước | `verify` đối chiếu tự động, web dùng chung dữ liệu | – |

### 3.10. Tổ chức mã nguồn

Theo khuôn dự án Go của nhóm (golang-base / game-service-go):

```
cmd/<chương trình>/main.go     main mỏng: đọc config, nối các tầng, chạy
internal/config                 config struct, đọc biến môi trường một lần, fail fast
internal/event                  hợp đồng thông điệp
internal/academic               nghiệp vụ Academic: Sender, Store (interface), Relay, HTTP handler
internal/academic/sqlite        cài đặt Store (registrations + outbox)
internal/finance                nghiệp vụ Finance: Invoice, Repository (interface), Service
internal/finance/sqlite         cài đặt Repository (invoices + processed_events)
internal/infra/rabbitmq         hạ tầng: kết nối, topology, publisher, so khớp topic
internal/infra/sqlitedb         hạ tầng: mở SQLite (WAL, khóa, thử lại khi BUSY)
internal/transport/consumer     tầng transport phía nhận: ack/nack, prefetch, DLQ, kết nối lại
internal/evidence               nhật ký bằng chứng logs/*.jsonl
```

Nghiệp vụ (`finance`, `academic`) không import thư viện AMQP; interface `Repository`/`Store` đặt ở package **dùng** nó, cài đặt nằm ở thư mục con – đổi CSDL không phải sửa nghiệp vụ.

### 3.11. Trang web demo và Dashboard API

```mermaid
flowchart LR
    B["Trình duyệt (Next.js – VPS hoặc Vercel)"] -->|"GET /api/stream (SSE)"| NG["nginx (HTTPS)"]
    B -->|"POST /api/send"| NG
    B -->|"GET /api/dead-letters"| NG
    NG --> D["Dashboard API (Go)"]
    D -->|"POST /api/enroll"| A["Academic"]
    D -->|"đọc phần mới (như tail -f)"| L["logs/*.jsonl"]
    D -->|"mỗi giây: queues, bindings"| M["RabbitMQ Management API"]
    D -->|"xem hộp lỗi: đọc rồi trả lại"| M
    D -->|"mỗi giây: outbox"| A
```

| Quyết định | Lý do |
|---|---|
| Trình duyệt **không** kết nối RabbitMQ | AMQP không dành cho trình duyệt; không để lộ tài khoản broker |
| Dashboard đọc nhật ký, CSDL ở chế độ chỉ đọc và Management API; `/api/send` chuyển tiếp sang Academic | Không phải sửa service nào để có giao diện; web và `verify` dùng chung dữ liệu |
| Server-Sent Events | Dữ liệu một chiều; trình duyệt tự kết nối lại |
| Dashboard có CORS, nginx chuyển `/api/*` thẳng tới Dashboard | Bản web deploy trên Vercel dùng chung API qua domain |

Trang web có 4 trang, đọc theo thứ tự: **Giới thiệu** (trang mô phỏng gì, vì sao cần RabbitMQ, hai cách chuyển thông điệp); **Message Queue** và **Publish/Subscribe**, mỗi trang một cách chuyển tin, xếp theo đúng thứ tự xảy ra: bên trái là khung Phòng đào tạo để bấm Đăng ký / Hủy hoặc gửi nhiều lượt, bên phải là **sơ đồ luồng** và khung **"Kết quả xử lý"**, bên dưới là dữ liệu của các hệ thống nhận (hóa đơn của Finance; thông báo, thống kê, Enrollment Audit) và các tình huống lỗi có thể thử; **Bằng chứng**: chọn cách chuyển tin rồi xem bốn tab – *Kiểm tra yêu cầu* (mỗi yêu cầu của đề một dòng, kết luận ĐẠT / chưa đạt / đang chạy / chưa thử, mã T1–T10 trùng với bảng ở mục 5.2), *Cấu hình RabbitMQ* (queue, số chương trình đang đọc, binding – đọc thẳng từ broker), *Hộp lỗi* (nội dung các tin trong `academic.dead-letter` kèm queue đã từ chối và lý do) và *Nhật ký* (dòng log gốc). Trên sơ đồ, phần nằm trong RabbitMQ có khung bao riêng và ba cột được ghi rõ "Bên gửi · RabbitMQ · Bên nhận"; mỗi bản ghi nhật ký mới tạo một hình chạy đúng đường thông điệp. Mỗi hàng đợi hiện binding, số bên nhận đang kết nối và một dãy ô: **ô đặc là tin đang chờ**, **ô viền là tin đã giao cho bên nhận nhưng chưa ack**. Số liệu này lấy từ Management API; RabbitMQ mặc định chỉ lấy mẫu 5 giây một lần nên hàng đợi đã rút hết trước khi trang kịp hiện, vì vậy `rabbitmq/demo.conf` đặt lấy mẫu mỗi 1 giây (đo được: gửi một tin thì 1,3 giây sau Management API thấy, thay vì 4,2 giây). Trên VPS mỗi worker giả lập 2 giây cho một tin, nên khi gửi 12 lượt sẽ thấy 9 tin xếp hàng trong `finance.work` trong lúc cả 3 worker đều bận. Khung "Kết quả xử lý" liệt kê các bước của lần gửi đang chọn (Academic lưu → RabbitMQ xác nhận → bao nhiêu tin phải xếp hàng → hệ thống nào nhận, hệ thống nào không nhận và vì sao, có giao lại hay chặn trùng không), nội dung suy ra từ nhật ký. Giao diện **nền sáng, màu theo vai trò**: màu xanh dương cho bên gửi, hổ phách cho RabbitMQ, xanh ngọc cho bên nhận và đỏ cho lỗi; trạng thái vẫn có hình và chữ (● đăng ký, ○ hủy, ■ được giao lại, ✕ bị từ chối; ô đặc = chờ, ô viền = đang xử lý; ✓ kèm nhãn = đạt), nên vẫn đọc được khi in đen trắng hay chiếu máy chiếu kém; có chế độ trình chiếu (chữ to) và bản điện thoại.

---

## 4. Cài đặt và chạy lại demo

Chi tiết trong [README.md](../README.md). Tóm tắt:

```bash
docker compose up -d --wait            # RabbitMQ, trang quản trị http://localhost:15672 (demo/demo)
go test ./...                          # kiểm thử đơn vị
scripts/e2e.sh                         # kiểm thử tích hợp T1–T13, lưu vào docs/evidence/

scripts/start-all.sh                   # Academic (HTTP), Dashboard, 3 worker, 4 subscriber
cd ../thht-27-fe && npm install && npm run dev   # giao diện (repo riêng), http://localhost:3000
```

Yêu cầu: Docker, Go ≥ 1.25, Node.js ≥ 20.9. Chạy lại từ đầu: `scripts/stop.sh && docker compose down -v && rm -rf logs state`.

**Triển khai:** bản trình diễn chạy trên VPS Ubuntu dùng chung với dịch vụ khác. RabbitMQ chạy bằng Docker (chỉ nghe `127.0.0.1`), các chương trình Go và web chạy bằng pm2 (namespace `thht27`), ra Internet qua nginx + Let's Encrypt tại <https://thht27.dangpham.id.vn>. Bản build được làm sẵn (`make release`) rồi chép sang để không chiếm RAM của VPS; GitHub Actions chạy kiểm thử và đóng gói ở mỗi lần push.

---

## 5. Kiểm thử và minh chứng

### 5.1. Kiểm thử đơn vị

`go test ./...` – **tất cả đạt** ([unit-tests.txt](evidence/unit-tests.txt)).

| Gói | Nội dung |
|---|---|
| `internal/event` | Thông điệp hợp lệ (cả `student.dropped`) được chấp nhận, trường lạ bị bỏ qua; từ chối: không phải JSON, thiếu trường bắt buộc, `event_type` lạ, `schema_version` mới hơn, tín chỉ ≤ 0 |
| `internal/infra/rabbitmq` | Quy tắc so khớp topic: `*` đúng một từ, `#` không hoặc nhiều từ |
| `internal/finance/sqlite` | Idempotent: nhận lại cùng `event_id` chỉ một hóa đơn; không idempotent thì trùng; 8 kết nối cùng xử lý một sự kiện chỉ một hóa đơn; 6 tiến trình cùng mở CSDL mới không lỗi |
| `internal/academic/sqlite` | Outbox: lượt đăng ký và outbox ghi nguyên tử; hai relay không nhận trùng; gửi lỗi thì được nhận lại; lease hết hạn thì relay khác nhận |
| `cmd/verify` | Worker chết vẫn tính một lần; xử lý hai lần / thiếu → không đạt; đối chiếu theo binding (không đăng ký, tham gia sau, nhận sai đăng ký); CSDL có hóa đơn trùng → không đạt dù nhật ký đúng |
| `cmd/dashboard` | Chỉ đọc dòng log đã ghi trọn; tự đọc lại khi thư mục log bị xóa; giới hạn tần suất gửi; xem hộp lỗi bằng cách đọc rồi trả lại queue, đọc đúng header `x-death` |

### 5.2. Ma trận yêu cầu – kiểm thử tích hợp (bản lịch sử)

Tên Game trong bảng và các log liên kết là tên subscriber tại thời điểm chạy. Bản hiện tại thay bằng Enrollment Audit. Minh chứng mới ngày 04/12/2026 nằm ở mục cập nhật bên dưới; không dùng kết quả cũ để khẳng định E2E của bản mới.

Chạy bằng `scripts/e2e.sh` với **RabbitMQ 4.1.8 thật trên VPS**, ngày 30/11/2026; **14/14 ca đạt ở bản chạy ngày 30/11/2026** ([summary.txt](evidence/summary.txt)).

| Mã | Yêu cầu | Các bước | Kết quả thực tế |
|---|---|---|---|
| T1 | (i) Một queue, nhiều worker chia tải | 3 worker, gửi 12 | **ĐẠT** – W1/W2/W3 mỗi worker 4 sự kiện; 12/12 xử lý đúng một lần; 12 hóa đơn trong CSDL. [T1](evidence/T1-chia-tai.txt) |
| T2 | Worker chết khi đang xử lý | W1 `-crash-on 2`; gửi 12 | **ĐẠT** – W1 chết khi giữ một thông điệp chưa ack; W2 nhận lại với cờ `redelivered`; 12/12. [T2](evidence/T2-worker-chet.txt) |
| T3 | Thông điệp sai hợp đồng | 3 hợp lệ + 1 sai | **ĐẠT** – thông điệp sai bị `rejected`; `academic.dead-letter` có 1, header `x-death` ghi queue `finance.work`, reason `rejected`. [T3](evidence/T3-sai-hop-dong.txt) |
| T7 | Gửi khi chưa có worker | Không chạy worker; gửi 5 | **ĐẠT** – `finance.work` Ready = 5, 0 consumer. [T7–T8](evidence/T7-T8-ben-vung.txt) |
| T8 | Độ bền khi broker khởi động lại | Sau T7, restart RabbitMQ rồi bật W1 | **ĐẠT** – vẫn Ready = 5; W1 xử lý 5/5. [T7–T8](evidence/T7-T8-ben-vung.txt) |
| T9 | Thêm worker để chia tải | 12 sự kiện × 500 ms; 1 rồi 3 worker | **ĐẠT** – 1 worker 6,4 s; 3 worker 2,3 s. [T9](evidence/T9-mo-rong.txt) |
| T11a | Chết **sau** khi xử lý, **không** idempotent | W1 `-crash-after 2 -idempotent=false` | **ĐẠT (phát hiện lỗi như dự đoán)** – nhật ký ack báo 6/6 "đúng một lần" nhưng CSDL có **2 hóa đơn** cho cùng một sự kiện. [T11a](evidence/T11a-xu-ly-lap-khong-idempotent.txt) |
| T11b | Như T11a, **có** idempotent | W1 `-crash-after 2` | **ĐẠT** – W2 nhận lại, nhận ra `event_id` đã xử lý (`duplicate`), mỗi sự kiện đúng 1 hóa đơn. [T11b](evidence/T11b-xu-ly-lap-idempotent.txt) |
| T12 | Broker khởi động lại khi worker đang chạy | Restart RabbitMQ; gửi 6 | **ĐẠT** – W1, W2 log "mất kết nối" rồi "ĐÃ KẾT NỐI LẠI", xử lý 6/6 mà không khởi động lại tiến trình. [T12](evidence/T12-tu-ket-noi-lai.txt) |
| T13 | Broker **ngừng hẳn** | Dừng RabbitMQ; `POST /api/enroll` 4 lượt; bật lại | **ĐẠT** – API trả **202**, outbox giữ 4 sự kiện, relay thử lại tăng dần; broker sống lại thì gửi bù, W1 xử lý 4/4. [T13](evidence/T13-outbox.txt) |
| T4 | (ii) Pub/Sub: mỗi subscriber một bản sao | 3 subscriber; gửi 5 | **ĐẠT** – 5/5 ở Finance, Notification, Analytics; cùng `event_id` trong log cả ba bên. [T4](evidence/T4-pubsub.txt) |
| T5 | Subscriber tạm ngừng | Tắt Notification; gửi 5; bật lại | **ĐẠT** – `notification.events` Ready = 5 khi tắt; bật lại nhận đủ. [T5](evidence/T5-subscriber-tam-tat.txt) |
| T6 | Thêm subscriber không sửa publisher | Chạy thêm Game; gửi 3 | **ĐẠT** – 4 subscriber 3/3; lần gửi trước đó: cột Game "· (chưa tham gia)". [T6](evidence/T6-them-subscriber.txt) |
| T10 | Nhận **theo đăng ký của mình** | 3 đăng ký rồi 2 hủy | **ĐẠT** – sự kiện hủy tới Finance, Notification, Analytics (2/2) nhưng **không tới Game** (0/0, binding `student.enrolled`); log Game không có sự kiện hủy nào. [T10](evidence/T10-theo-dang-ky.txt) |

### 5.3. Ảnh trang web khi chạy thật — bản lịch sử

Chụp trên VPS ngày 04/12/2026, chạy liền một lượt từ dữ liệu trống: các bước dưới đây nối tiếp nhau, nên trang Bằng chứng ở cuối tổng hợp lại toàn bộ.

**Message Queue – tin xếp hàng.** Gửi 12 lượt, chụp khoảng 3 giây sau: `finance.work` có 9 ô đặc (tin đang chờ) và 3 ô viền (mỗi worker đang giữ một tin chưa ack). Mỗi worker cần 2 giây cho một tin, nên tin tới nhanh hơn 3 worker xử lý kịp và phải xếp hàng; khung "Vừa xảy ra" đang cập nhật (3/12 tin đã xong):

![Message Queue – tin xếp hàng](images/web-xep-hang.png)

**Message Queue – worker chết khi đang xử lý.** Gửi 12 lượt rồi tắt đột ngột W1 (`pm2 sendSignal SIGKILL thht27-W1`) khi nó đang giữ một tin. Khung "Vừa xảy ra" ghi W1 xử lý 2, W2 xử lý 5, W3 xử lý 5; thông điệp #005 được giao lại cho W2 vì W1 dừng khi chưa ack; kết quả 12/12 sự kiện đã xử lý, không sự kiện nào bị xử lý hai lần. Bảng hóa đơn ghi hóa đơn của #005 là "Giao lại":

![Message Queue – worker chết](images/web-tong-quan.png)

**Publish/Subscribe – gửi 6 lượt rồi hủy một lượt.** Mỗi hàng đợi hiện binding của nó; khung "Vừa xảy ra" ghi sự kiện hủy tới Finance, Notification, Analytics, còn Game không nhận vì chỉ đăng ký `student.enrolled`:

![Publish/Subscribe – tin hủy](images/web-pubsub.png)

**Publish/Subscribe – Notification tạm tắt.** Tắt Notification (`pm2 stop thht27-notification`) rồi gửi 6 lượt: `notification.events` có 6 ô đặc (6 bản sao đang chờ, 0 bên đọc), ô Notification ghi "đang tắt"; ba hệ thống còn lại đã xử lý 6/6. Bật lại thì Notification nhận đủ 6 bản sao đang chờ:

![Notification tắt](images/web-notification-tat.png)

**RabbitMQ ngừng hẳn.** `docker stop nmtht-rabbitmq` rồi bấm Đăng ký 4 lần. Trang báo RabbitMQ không trả lời nhưng Academic vẫn nhận đăng ký: ô Academic ghi "outbox: 4 chờ gửi bù", khung "Vừa xảy ra" ghi thông điệp còn trong outbox. Bật lại RabbitMQ thì Academic gửi bù, outbox về 0, các worker và subscriber tự kết nối lại, 5 tin trong hộp lỗi vẫn còn (queue durable):

![Outbox](images/web-outbox.png)

**Trang Bằng chứng – Kiểm tra yêu cầu, Message Queue.** Tổng hợp các bước trên: T1 – 12/12 tin xử lý đúng một lần, ba worker cùng chia việc (W1 2 · W2 5 · W3 5); T2 – tin #005 được giao lại cho worker khác, vẫn chỉ một hóa đơn; T3 – tin sai định dạng bị `finance.work` từ chối và chuyển vào hộp lỗi. Bên dưới là chi tiết từng tin theo worker (ô gạch: W1 chết trước khi ack; ↻: tin được giao lại):

![Bằng chứng – Message Queue](images/web-bang-chung.png)

**Trang Bằng chứng – Kiểm tra yêu cầu, Publish/Subscribe.** T4 – mỗi hệ thống có bản sao riêng của cả 6 tin (Notification nhận bù sau khi bật lại); T10 – Game không nhận tin hủy, không bản sao nào tới nhầm chỗ; T3 – tin sai định dạng bị cả 4 hệ thống từ chối, 4 bản vào hộp lỗi:

![Bằng chứng – Publish/Subscribe](images/web-bang-chung-pubsub.png)

**Trang Bằng chứng – Hộp lỗi.** `academic.dead-letter` giữ 5 tin: 1 bị `finance.work` từ chối, 4 bị các queue của Publish/Subscribe từ chối. Mỗi dòng ghi queue đã từ chối (đọc từ header `x-death`), lý do do bên nhận ghi vào nhật ký và nội dung tin giữ nguyên như lúc gửi. Trang đọc qua Management API rồi trả tin lại queue, nên xem bao nhiêu lần tin vẫn còn:

![Hộp lỗi](images/web-hop-loi.png)


**Phạm vi minh chứng:** các ảnh trên được chụp trước khi thay Game bằng Enrollment Audit. Giữ nguyên ảnh và tên service để không làm sai nguồn chứng cứ. Bản hiện tại dùng `audit.events`; cần chạy lại T6/T10 và chụp ảnh mới trước khi nộp.

---

## 6. Nhận xét và thảo luận

### 6.1. So sánh hai kịch bản trên cùng một RabbitMQ

Message Queue và Pub/Sub trong RabbitMQ không phải hai sản phẩm khác nhau: điều quyết định là **thông điệp được chép vào bao nhiêu queue**. Một queue nhiều consumer → chia tải; nhiều queue bind vào cùng exchange → phát bản sao. Mã consumer của hai kịch bản dùng chung `internal/transport/consumer`, chỉ khác tham số.

### 6.2. "Mỗi thông điệp một worker" chỉ đúng khi xử lý thành công – và phải xét cả dữ liệu nghiệp vụ

Đề ghi "trong điều kiện xử lý thành công" là chính xác. Với ack thủ công:

- Worker chết **trước khi xử lý xong** (T2): thông điệp được giao lại, vẫn chỉ được xử lý một lần.
- Worker chết **sau khi xử lý xong nhưng trước khi ack** (T11): thông điệp cũng được giao lại. Ở T11a (không idempotent), `verify` cho thấy điều quan trọng: **nhật ký ack báo 6/6 "đúng một lần"** (W1 chết nên không ghi `processed`), nhưng **CSDL Finance có 2 hóa đơn** cho `ev-…-003`. Chỉ nhìn ack là không đủ.

Cách chữa (T11b) là **Idempotent Receiver**: ghi `event_id` vào bảng `processed_events` (khóa chính) **trong cùng transaction** với hóa đơn. Lần giao lại thấy `event_id` đã có thì bỏ qua và ack. Tách thành hai lần ghi riêng thì vẫn hỏng: đánh dấu trước rồi chết sẽ mất hóa đơn, lập hóa đơn trước rồi chết sẽ trùng.

### 6.3. Thứ tự xử lý không được bảo đảm khi có nhiều worker

Các worker chạy song song với tốc độ khác nhau, và thông điệp được giao lại phải chờ tới lượt worker rảnh. Thứ tự hoàn thành thực tế ở T2 (lấy từ nhật ký):

```
001(W3) 002(W2) 003(W1) 004(W3) 005(W2) 006(W3, giao lại) 007(W2) 008(W3) 009(W2) 011(W2) 010(W3) 012(W2)
```

Sự kiện `011` được gửi sau `010` nhưng xong trước. Nếu nghiệp vụ cần thứ tự theo từng sinh viên, phải phân queue theo khóa (một consumer cho mỗi nhóm) hoặc thiết kế xử lý không phụ thuộc thứ tự. Relay của outbox thì gửi tuần tự theo thứ tự ghi và dừng lô khi lỗi, nên **thứ tự phát** được giữ.

### 6.4. Lọc theo đăng ký và subscriber tham gia muộn

Ở T10, cùng một exchange nhưng mỗi subscriber nhận một tập sự kiện khác nhau: Analytics (`#`) nhận tất cả, Finance/Notification (`student.*`) nhận đăng ký và hủy, Enrollment Audit (`student.enrolled`) chỉ nhận đăng ký. Academic không biết và không cần biết điều này.

Exchange không lưu thông điệp: nó chỉ chép vào các queue **đang tồn tại** lúc publish. Ở T6, Enrollment Audit nhận đủ sự kiện gửi sau khi nó chạy nhưng không có bản sao của lần gửi trước. Ngược lại, subscriber đã có queue mà tạm ngừng thì không mất gì (T5). Muốn subscriber mới đọc lại lịch sử thì phải dùng nền tảng lưu log như Kafka hoặc RabbitMQ Streams.

### 6.5. Chia tải

T9: 12 sự kiện × 500 ms, 1 worker mất 6,4 s, 3 worker mất 2,3 s – nhanh khoảng 2,8 lần. Phần không giảm được là thời gian gửi và đối chiếu. Thêm worker chỉ có ích khi nút thắt nằm ở consumer.

### 6.6. Broker là điểm lỗi tập trung – và cách giảm thiểu

| Tình huống | Không có biện pháp | Trong demo |
|---|---|---|
| Broker khởi động lại | Thông điệp trong RAM mất; consumer phải bật lại bằng tay | Durable + persistent (T8); consumer tự kết nối lại (T12) |
| Broker ngừng khi có người đăng ký | Đăng ký lỗi, hoặc lưu được đăng ký mà mất sự kiện | Outbox: API vẫn trả 202, gửi bù khi broker sống (T13) |
| Gửi trùng (relay chết sau khi publish, trước khi đánh dấu) | Bên nhận làm hai lần | Bên nhận idempotent (T11b) |

Đánh đổi của outbox: dữ liệu giữa các hệ thống chỉ **nhất quán sau một khoảng trễ** (eventual consistency) – sinh viên đăng ký lúc broker ngừng sẽ thấy hóa đơn muộn hơn.

### 6.7. Mức độ giảm phụ thuộc đạt được

| Loại phụ thuộc | Gọi API trực tiếp | Qua RabbitMQ (demo) |
|---|---|---|
| Biết danh sách bên nhận | Có | Không – Academic chỉ biết exchange |
| Thời điểm hoạt động của bên nhận | Bên nhận phải đang chạy | Không – thông điệp chờ trong queue |
| Thời điểm hoạt động của broker | – | Giảm nhờ outbox: Academic vẫn nhận đăng ký |
| Vị trí bên nhận | Có | Không – chỉ cần địa chỉ broker (cấu hình ngoài mã) |
| Định dạng dữ liệu | Có | **Vẫn có** – hợp đồng thông điệp; giảm bằng tolerant reader + `schema_version` |
| Broker | Không có | **Phụ thuộc mới** |

---

## 7. Hạn chế và hướng phát triển

| Hạn chế | Hướng phát triển |
|---|---|
| Một broker duy nhất | Cụm RabbitMQ 3 nút với quorum queue |
| SQLite chỉ dùng được khi các tiến trình cùng máy | PostgreSQL cho Finance/Academic (chỉ cần cài đặt lại `Repository`/`Store`) |
| Thông điệp trong dead-letter phải xem và xử lý thủ công | Công cụ xem, sửa, gửi lại từ DLQ; cảnh báo khi DLQ tăng |
| Chưa giữ thứ tự theo sinh viên khi nhiều worker | Phân queue theo khóa (consistent hash exchange) |
| Subscriber mới không đọc được lịch sử | RabbitMQ Streams hoặc Kafka |
| Tài khoản broker dùng chung, kết nối không mã hóa | Tài khoản riêng từng ứng dụng với quyền tối thiểu; TLS |
| Theo dõi bằng nhật ký tự viết | Prometheus + Grafana (rabbitmq_prometheus), tracing theo `event_id` |

---

## 8. Phân công

| Thành viên | Phụ trách | Sản phẩm |
|---|---|---|
| Đăng | Kiến trúc tổng thể; `internal/*`, các chương trình Go; idempotent, outbox, tự kết nối lại; `verify`; VPS, nginx, HTTPS, pm2, CI/CD | Mã nguồn backend, mục 3 và 6 của báo cáo |
| Đức | Trang web Next.js (repo `thht-27-fe`); kết nối dữ liệu Dashboard; kịch bản trình diễn | Trang web, mục 3.11, ảnh minh họa |
| Hùng | Chạy và giải thích T1–T13; minh chứng `docs/evidence`; Postman; trang quản trị RabbitMQ; phần lý thuyết | Mục 2 và 5 của báo cáo, bộ minh chứng |

Mỗi thành viên có tài liệu học riêng để hiểu toàn bộ luồng, không chỉ phần mình làm.

---

## 9. Công cụ hỗ trợ đã sử dụng

- **Claude Code (Anthropic):** hỗ trợ viết mã, kịch bản kiểm thử, giao diện và bản nháp tài liệu. Nhóm đã tự chạy kiểm thử, đọc hiểu mã và chịu trách nhiệm về nội dung nộp.
- **Docker Compose, pm2, nginx, Let's Encrypt, GitHub Actions:** chạy và triển khai.
- **Trang quản trị RabbitMQ, `rabbitmqctl`, Postman:** quan sát queue, binding, thông điệp; gọi API (collection `docs/postman/thht27.postman_collection.json`: 13 request gồm trường hợp thành công và đầu vào không hợp lệ, có kiểm thử tự động).

---

## 10. Tài liệu tham khảo

1. G. Hohpe, B. Woolf, *Enterprise Integration Patterns*, Addison-Wesley, 2003 – Message Channel, Point-to-Point Channel, Publish-Subscribe Channel, Competing Consumers, Dead Letter Channel, Idempotent Receiver. <https://www.enterpriseintegrationpatterns.com/>
2. RabbitMQ, *Tutorials 2–5: Work Queues, Publish/Subscribe, Routing, Topics (Go)*. <https://www.rabbitmq.com/tutorials>
3. RabbitMQ, *Consumer Acknowledgements and Publisher Confirms*. <https://www.rabbitmq.com/docs/confirms>
4. RabbitMQ, *Dead Letter Exchanges*. <https://www.rabbitmq.com/docs/dlx>
5. RabbitMQ, *Exchanges* (topic exchange). <https://www.rabbitmq.com/docs/exchanges>
6. C. Richardson, *Pattern: Transactional outbox*. <https://microservices.io/patterns/data/transactional-outbox.html>
7. RabbitMQ, *amqp091-go – Go client for AMQP 0-9-1*. <https://github.com/rabbitmq/amqp091-go>
8. Tài liệu bài giảng học phần Nhập môn Tích hợp hệ thống.

## Phụ lục: đối chiếu theo lần thử (bản cập nhật)

- Trang demo giữ một `run_id` đã chọn, kể cả khi trình duyệt khác gửi sự kiện; có tạm dừng hiển thị và xuất bằng chứng JSON.
- Ba mốc riêng: Academic tiếp nhận (outbox) → RabbitMQ xác nhận publish → consumer xử lý/ack. HTTP 202 không có nghĩa bên nhận đã xử lý.
- `GET /api/runs?scenario=work|pubsub&run=<id>` đọc danh sách sự kiện từ CSDL Academic ở chế độ chỉ đọc; kịch bản work đối chiếu số hóa đơn thật trong CSDL Finance. Endpoint trả kèm nhật ký đầy đủ của lần thử, không chỉ cửa sổ 3.000 bản ghi SSE.
- Thiếu dữ liệu hoặc không đọc được Finance thì hiển thị chờ xác minh, không báo ĐẠT. Pub/Sub luôn yêu cầu Finance, Notification, Analytics; phát hiện nhận sai binding và xử lý thành công lặp.
- Subscriber bổ sung là **Enrollment Audit** (`cmd/audit-sub`, `audit.events`, binding `student.enrolled`): chỉ ghi nhận đăng ký mới, không phải sổ theo dõi trạng thái hiện tại. Hủy không tạo dòng mới.
- Dữ liệu Ready/Unacked/Consumers là số liệu toàn hệ thống; bảng kết quả và log được lọc theo lần thử.
- Các bảng nghiệp vụ Pub/Sub là trình chiếu hoạt động từ log; Finance subscriber ghi nhận nghĩa vụ học phí qua log, chưa phải ứng dụng kế toán hoàn chỉnh.
- Minh chứng ngay trong `docs/evidence/` thuộc bản lịch sử. Không đổi tên service bên trong log cũ. Bản mới được kiểm thử lại ngày 04/12/2026: **14/14 ca đạt với RabbitMQ 4.1.8 thật**. Xem [tổng hợp mới](evidence/2026-12-04-audit/summary.txt) và [nguồn/cách chạy](evidence/2026-12-04-audit/README.md). T6 chứng minh thêm Audit không sửa publisher; T10 chứng minh Audit không nhận hủy.
- Kiểm thử chạy trong container, volume, checkout và cổng riêng trên VPS; không dừng broker production. Đã dọn tài nguyên thử nghiệm sau khi thu minh chứng.
- Finance Pub/Sub hiện từng sự kiện đăng ký/hủy của lần thử. Analytics hiện số lượt và biến động (+đăng ký/−hủy), không suy diễn tổng số sinh viên đang học. Thông báo hủy không khẳng định đã hoàn tiền.
- Kiểm thử frontend: **14/14 ca hồi quy**, TypeScript và build production đạt. Giao diện mới đã triển khai trên VPS; GitHub Actions kiểm tra build/test, bước deploy tự động còn bỏ qua vì thiếu secrets VPS.

- Rà lại cách trình bày: chọn kết quả của từng lần gửi bằng số tin và thời gian gửi; run ID nằm trong Chi tiết đối chiếu, URL và JSON. “Hoàn tất” thể hiện xử lý đủ lô đang xem; “Đạt” theo yêu cầu được trình bày ở Bằng chứng. Checklist tách nội dung riêng Chủ đề 07 và yêu cầu chung bắt buộc thử ít nhất một lỗi/ngoại lệ. Giữ đầy đủ Event ID ở ma trận và nhật ký để kiểm chứng.

- Sơ đồ cả hai kịch bản hiện số cộng dồn từ toàn bộ nhật ký server; chọn lịch sử hoặc gửi lô mới không xóa bộ đếm. Khung kết quả và bảng nghiệp vụ vẫn đối chiếu riêng một lần gửi. API trả tổng độc lập cửa sổ SSE 3.000 bản ghi.
- Hộp lỗi lấy lý do từ nhật ký của lần gửi gốc và nhận diện tin thử bằng bản ghi Academic, nên người xem biết vì sao tin thiếu dữ liệu được giữ lại. Không xóa tin DLQ khi xem.
