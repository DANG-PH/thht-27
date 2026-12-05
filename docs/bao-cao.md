# BÁO CÁO BÀI TẬP LỚN

**Học phần:** Nhập môn tích hợp hệ thống<br>
**Giảng viên:** Nguyễn Huy Trung<br>
**Nhóm lớp:** 01<br>
**Chủ đề 07:** Tích hợp theo mô hình Message Queue và Publish/Subscribe<br>
**Thành viên:** Phạm Hải Đăng, Nguyễn Việt Hùng, Phạm Minh Đức<br>
**Ngày cập nhật:** 05/12/2026

## Tóm tắt

Báo cáo phân tích bài toán Academic phát sự kiện đăng ký học phần để các ứng dụng độc lập phản ứng. Hai kịch bản dùng RabbitMQ: một queue nhiều Finance Worker chia tải và nhiều queue riêng để Finance, Notification, Analytics nhận bản sao theo subscription. Subscriber Audit được thêm sau để chứng minh publisher không đổi. Báo cáo trình bày yêu cầu gốc, cơ sở lý thuyết, lựa chọn công nghệ, kiến trúc, transaction/outbox/idempotency, luồng dữ liệu, giao diện và kiểm thử. Quyết định RabbitMQ được so với Redis Pub/Sub/Streams, NATS Core/JetStream, Kafka và BullMQ theo phạm vi bài, không dùng khẳng định hiệu năng chưa đo. Kết quả kỹ thuật phải truy được từ Event ID, log và CSDL; các giới hạn vận hành một broker và nghiệp vụ mô phỏng được nêu rõ.

## Thông tin và mã nguồn

- Backend: <https://github.com/DANG-PH/thht-27>
- Frontend: <https://github.com/DANG-PH/thht-27-fe>
- Demo: <https://thht27.dangpham.id.vn>
- Tài liệu yêu cầu: Chủ đề - sinh viên, phần yêu cầu chung và Chủ đề 07.

[TOC]

# Chương 1. MÔ TẢ BÀI TOÁN

## 1.1. Bối cảnh

Khi một sinh viên đăng ký (hoặc hủy) học phần trên hệ thống **Academic**, nhiều hệ thống khác cần biết:

- **Finance** lập (hoặc hủy) khoản học phí theo số tín chỉ;
- **Notification** gửi thông báo cho sinh viên;
- **Analytics** cập nhật thống kê theo học phần;
- **Enrollment Audit** (ứng dụng thêm sau) ghi nhận các lượt đăng ký mới (không quản lý trạng thái đăng ký hiện tại).

Nếu Academic gọi đồng bộ tuần tự và yêu cầu mọi bên đều trả lời thành công trước khi chấp nhận đăng ký, Academic sẽ phụ thuộc vào **thời điểm hoạt động** (một bên ngừng thì đăng ký lỗi theo), vào **danh sách bên nhận** (thêm bên nhận phải sửa Academic) và cần tự bổ sung cơ chế phân phối tải. HTTP vẫn có thể kết hợp load balancer, outbox và xử lý nền; so sánh ở đây là giữa hai thiết kế cụ thể, không phải kết luận mọi HTTP đều chặt.

## 1.2. Mục tiêu và đối chiếu yêu cầu đề

Dùng **message broker RabbitMQ** làm trung gian; Academic phát sự kiện một lần. Theo đề, xây dựng **hai kịch bản độc lập**:

| Kịch bản | Mô hình | Bài toán giải quyết |
|---|---|---|
| (i) | **Message Queue** – một queue `finance.work`, ba Finance Worker | Chia tải; mỗi thông điệp được một worker xử lý khi thành công; có thể giao lại khi lỗi |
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

## 1.3. Phạm vi

- Mô hình thử nghiệm nhỏ, chạy được trên một máy và trên VPS, chạy lại được bằng một lệnh (`scripts/e2e.sh`).
- **Dữ liệu giả lập**: 12 lượt đăng ký cho 3 sinh viên × 4 học phần trong `data/enrollments.csv`. Tên hiển thị là ba thành viên nhóm: Phạm Hải Đăng, Nguyễn Việt Hùng, Phạm Minh Đức. Mã SV001–SV003 là mã demo, không phải MSSV thật; đăng ký và học phí là dữ liệu mẫu.
- Nghiệp vụ trong từng ứng dụng được giản lược; trọng tâm là cơ chế trao đổi thông điệp và độ tin cậy.

---


## 1.4. Đầu vào, đầu ra và tiêu chí hoàn thành

Đầu vào là dữ liệu giả lập về sinh viên, học phần, tín chỉ và học kỳ. Đầu ra của kịch bản (i) là hóa đơn trong CSDL Finance và dấu vết worker xử lý. Đầu ra của kịch bản (ii) là nhật ký tác động tại từng ứng dụng: Finance ghi nhận nghĩa vụ, Notification mô phỏng thông báo, Analytics cập nhật số lượt. Không gửi email thật hoặc thực hiện thanh toán.

Bài toán của đề là **tích hợp thông điệp giữa các ứng dụng**, không phải hoàn thiện cổng đào tạo. Vì vậy không thêm đăng nhập, trò chơi, thanh toán hoặc quản lý thời khóa biểu. Giao diện hỗ trợ quan sát; kết luận phải dựa vào thông điệp, queue, log và dữ liệu thực.

## 1.5. Phân biệt bắt buộc và phần làm sâu

| Mức | Nội dung | Vì sao có |
|---|---|---|
| Đề riêng Chủ đề 07 | Hai mô hình độc lập; Academic phát student.enrolled; ba worker; ba ứng dụng; Event ID/log; thêm subscriber không sửa publisher | Chứng minh đúng nguyên lý tích hợp |
| Yêu cầu chung | Ít nhất một lỗi/ngoại lệ; hướng dẫn chạy lại; mã/cấu hình/dữ liệu; bằng chứng và nhận xét | Hoàn thiện sản phẩm nộp |
| Minh họa rõ thêm | student.dropped và Audit chỉ nhận đăng ký | Làm cho “theo đăng ký của mình” có thể quan sát, không chỉ đọc cấu hình |
| Nghiên cứu bổ sung | Outbox, idempotency, độ bền, reconnect, so sánh thời gian, lab tự động | Phân tích giới hạn và kiểm chứng đánh đổi; không được trình bày như yêu cầu bắt buộc của thầy |

## 1.6. Các bất biến cần bảo vệ

1. Một đăng ký được Academic chấp nhận phải có bản ghi outbox cùng giao dịch.
2. Không đánh dấu outbox đã gửi trước khi broker xác nhận publish.
3. Khi bật idempotency, mỗi event_id đăng ký trong kịch bản (i) có đúng một hóa đơn, kể cả khi giao lại.
4. Pub/Sub yêu cầu **từng** ứng dụng bắt buộc nhận đủ; tổng cộng đủ nhưng một ứng dụng thiếu vẫn không đạt.
5. Không nhận sự kiện không khớp binding. Audit không được nhận student.dropped.
6. Không suy diễn “chưa có dữ liệu” thành “đã đạt”, HTTP 202 thành “đã xử lý” hoặc ack thành “đã gửi email thật”.

---
# Chương 2. KIẾN THỨC VẬN DỤNG

## 2.1. Tích hợp hướng sự kiện (Event-driven Integration)

Một **sự kiện** là thông báo rằng một việc *đã xảy ra* ("SV001 đã đăng ký TH301"). Bên phát không ra lệnh cho bên nhận; mỗi bên nhận tự quyết định phản ứng. Bên phát và bên nhận chỉ thống nhất về **định dạng sự kiện**, không cần biết nhau – đó là **phụ thuộc lỏng** (loose coupling).

## 2.2. Các khái niệm cơ bản

| Khái niệm | Ý nghĩa | Trong demo |
|---|---|---|
| **Message** | Gói dữ liệu truyền giữa các ứng dụng: phần thân và thuộc tính | JSON sự kiện + `message_id`, `type`, `delivery_mode` |
| **Message Channel** | Kênh logic thông điệp đi qua; hai bên chỉ biết kênh | Queue `finance.work`, exchange `academic.events`, các queue `*.events` |
| **Producer / Publisher** | Ứng dụng tạo và gửi thông điệp | Academic |
| **Consumer / Subscriber** | Ứng dụng nhận và xử lý | Finance Worker, Finance, Notification, Analytics, Enrollment Audit |
| **Message Broker** | Phần mềm trung gian nhận, lưu, định tuyến, giao thông điệp | RabbitMQ 4.1 |

## 2.3. Message Queue (Point-to-Point Channel, Competing Consumers)

Thông điệp vào **một queue**; nhiều consumer cùng đọc nhưng **mỗi thông điệp chỉ giao cho một consumer**. Các consumer "cạnh tranh" lấy việc nên mẫu này còn gọi là **Competing Consumers**. Tăng số consumer để tăng thông lượng mà không sửa producer.

> *Point-to-Point Channel* ở đây là một loại **kênh** (mỗi thông điệp tới một bên nhận), khác với *kiến trúc Point-to-Point* (các ứng dụng nối trực tiếp với nhau) của chủ đề so sánh với Hub-and-Spoke.

## 2.4. Publish/Subscribe

Publisher gửi sự kiện lên một kênh chung; **mỗi subscriber đã đăng ký nhận một bản sao**. Subscriber này chậm hay ngừng không làm subscriber khác mất sự kiện.

## 2.5. So sánh Message Queue và Publish/Subscribe

| Tiêu chí | Message Queue | Publish/Subscribe |
|---|---|---|
| Một thông điệp được giao cho | Đúng một consumer trong nhóm | Mọi subscriber có đăng ký khớp (mỗi bên một bản sao) |
| Mục đích | Chia tải cùng một loại việc | Phân phối sự kiện tới nhiều ứng dụng |
| Thêm consumer | Tăng thông lượng, tổng số lần xử lý không đổi | Thêm một ứng dụng nhận, tổng số bản sao tăng |
| Quan hệ giữa các consumer | Cùng một ứng dụng, nhiều tiến trình | Khác ứng dụng, khác nghiệp vụ |
| Trong RabbitMQ | Nhiều consumer đọc **chung một queue** | Mỗi subscriber **một queue riêng** bind vào exchange |

Hai mô hình kết hợp được: nếu Finance ở kịch bản (ii) cần chia tải, chạy nhiều tiến trình cùng đọc `finance.events` – giữa các ứng dụng là Pub/Sub, bên trong Finance là Message Queue.

## 2.6. Định tuyến trong RabbitMQ (AMQP 0-9-1)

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

## 2.7. Cơ chế bảo đảm tin cậy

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

**At-least-once:** với ack thủ công, thiết kế hướng tới giao **ít nhất một lần** khi broker và lưu trữ còn hoạt động đúng; mất toàn bộ ổ đĩa của một broker vẫn có thể làm mất dữ liệu. Broker không tự bảo đảm tác dụng nghiệp vụ **đúng một lần**. "Đúng một lần" về mặt nghiệp vụ chỉ đạt được khi **bên nhận idempotent** – demo chứng minh bằng ca T11 (mục 5.2).

## 2.8. Vì sao không dùng goroutine/channel của Go thay cho broker

Channel của Go cũng là "hàng đợi" và nhiều goroutine đọc chung một channel cũng là competing consumers, nhưng chỉ **trong một tiến trình**:

| | Channel của Go | RabbitMQ |
|---|---|---|
| Phạm vi | Trong một tiến trình | Giữa các ứng dụng độc lập, khác máy, khác ngôn ngữ |
| Tiến trình chết | Mất toàn bộ thông điệp trong bộ nhớ | Thông điệp còn trong queue (durable + persistent) |
| Ack / giao lại / dead-letter | Không có | Có |
| Thêm bên nhận | Sửa và build lại chương trình | Ứng dụng mới tự bind, không sửa ai |

Đề bài yêu cầu trao đổi giữa **các thành phần độc lập** nên cần middleware. Trong demo, goroutine/channel chỉ dùng ở bên trong từng tiến trình (ví dụ Dashboard phát dữ liệu cho nhiều trình duyệt).


## 2.9. Đối chiếu với Enterprise Integration Patterns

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

# Chương 3. LỰA CHỌN CÔNG NGHỆ VÀ ĐÁNH ĐỔI KIẾN TRÚC

## 3.1. Cách ra quyết định

Không chọn broker vì tên tuổi hoặc vì một bảng benchmark không cùng điều kiện. Nhóm bắt đầu từ yêu cầu: cùng một công cụ phải minh họa một queue nhiều worker và nhiều queue độc lập theo subscription; có thể gây lỗi rồi nhìn thấy thông điệp đi đâu; đủ đơn giản để ba thành viên giải thích và chạy lại. Không có yêu cầu lưu lịch sử nhiều tháng, xử lý hàng triệu sự kiện mỗi giây hoặc triển khai nhiều vùng địa lý.

Tiêu chí ưu tiên theo thứ tự: (1) thể hiện đúng hai mô hình và khả năng mở rộng subscriber; (2) kiểm chứng ack, giao lại, định tuyến và lưu tin khi consumer tắt; (3) quan sát trực tiếp được; (4) chạy trên một máy với số thành phần hạn chế; (5) mã phía ứng dụng có thể giải thích. Đây là đánh giá phù hợp cho bài tập, không phải xếp hạng mọi hệ thống.

## 3.2. So sánh các phương án khả thi

| Phương án | Chia việc / phát bản sao | Tin khi bên nhận offline | Điểm phù hợp và đánh đổi trong bài |
|---|---|---|---|
| RabbitMQ với classic queue | Nhiều consumer trên một queue / nhiều queue bind exchange | Queue đã tạo giữ tin chưa ack theo cấu hình độ bền | Topology khớp trực tiếp đề; ack, DLX, binding và Management UI dễ kiểm chứng. Đổi lại phải vận hành broker và không có replay lịch sử sau ack |
| Redis Pub/Sub | Phát cho subscriber đang kết nối; không có queue việc bền vững sẵn trong Pub/Sub | Subscriber offline bỏ lỡ tin | Gọn cho tín hiệu tức thời; không phù hợp ca giữ tin khi tắt subscriber. Không đánh đồng với Redis Streams [R5] |
| Redis Streams + consumer groups | Chia việc trong một group; nhiều group có vị trí đọc độc lập | Có log và pending entries theo cấu hình | Có thể làm được cả hai ý tưởng; cần quản lý nhóm, reclaim, retention và ánh xạ định tuyến. Là phương án thay thế hợp lệ, chưa triển khai/benchmark trong bài |
| NATS Core | Subjects cho Pub/Sub, queue groups để chia việc | Không giữ tin cho subscriber offline | Tốt cho truyền tín hiệu trực tiếp; để minh họa độ bền/ack cần bổ sung JetStream [R6] |
| NATS JetStream | Stream/consumer có trạng thái, có thể chia việc và nhiều consumer độc lập | Lưu/replay theo stream và policy | Có thể đáp ứng, có ack/redelivery. Cần giải thích thêm stream, durable consumer và retention. Không có căn cứ nói JetStream yếu hơn RabbitMQ về mọi mặt [R7] |
| Apache Kafka | Consumer group chia partition; group khác đọc bản sao logic | Log giữ theo retention, consumer giữ offset | Phù hợp khi cần lịch sử và tái xử lý. Bài hiện tại ưu tiên queue/ack từng tin và routing; Kafka sẽ đưa thêm partition/offset/retention cần giải thích [R8] |
| BullMQ | Thư viện job queue; worker lấy job và retry | Phụ thuộc backend/lưu trữ và cấu hình | Hợp hệ sinh thái tác vụ nền; không tự đồng nghĩa với topology exchange + subscription của AMQP. Có thể tạo nhiều queue hoặc dùng khả năng khác, nhưng cần thiết kế rõ fan-out. Không khẳng định chỉ hỗ trợ Node.js hoặc “không có Pub/Sub” [R9,R10] |

Bảng so sánh tính chất từ tài liệu chính thức, truy cập ngày 05/12/2026. Không có phép đo hiệu năng trực tiếp giữa các sản phẩm này. Mọi nhận xét “phù hợp hơn” là suy luận thiết kế từ phạm vi bài, không phải kết quả thực nghiệm.

## 3.3. ADR-01: chọn RabbitMQ

**Bối cảnh:** đề cho dùng RabbitMQ hoặc công cụ tương đương; trọng tâm là topology queue và subscription. **Quyết định:** sử dụng RabbitMQ và AMQP 0-9-1. **Lợi ích:** mô hình chia việc chỉ cần một queue; phát bản sao chỉ cần queue riêng có binding; cùng một bộ khái niệm ack/prefetch/DLX áp dụng cho cả hai. Management UI và API cung cấp bằng chứng độc lập với animation trên web [R2,R3].

**Giá phải trả:** vận hành broker, quản lý kết nối, schema, queue declaration và xử lý trùng. Bản hiện tại có một broker nên chưa chịu được mất toàn bộ máy hoặc volume. **Khi xem lại quyết định:** nếu cần thêm subscriber đọc lại mọi sự kiện từ đầu hoặc phân tích luồng lâu dài, đánh giá Kafka, RabbitMQ Streams hoặc JetStream; nếu hệ thống chỉ cần job nền trong một nền tảng ứng dụng đã dùng Redis, BullMQ có thể giảm công vận hành.

## 3.4. ADR-02: topic exchange thay vì fanout

Fanout thể hiện rõ phát bản sao nhưng không thể hiện khác biệt đăng ký theo loại tin. Topic exchange cho phép ba ứng dụng bắt buộc nhận student.enrolled và student.dropped, trong khi Audit chỉ nhận student.enrolled. Không gán danh sách subscriber trong Academic. Đánh đổi là người học phải hiểu wildcard: * khớp một từ, # khớp không hoặc nhiều từ. Các ví dụ chỉ dùng hai routing key để tránh làm demo rối [R4].

## 3.5. ADR-03: Go, SQLite và Next.js

| Công nghệ | Vai trò và lý do | Giới hạn/điều kiện đổi |
|---|---|---|
| Go | Các tiến trình độc lập, client AMQP chính thức, binary dễ triển khai, context và signal quản lý vòng đời | Không phải điều kiện bắt buộc của MQ; nhóm phải hiểu code, không dùng goroutine thay broker |
| SQLite | Hai file dữ liệu riêng để minh họa quyền sở hữu và transaction; không cần thêm DB server; Finance có transaction chặn trùng | Một máy, nhiều writer có contention; WAL/busy retry không thay thế DB phân tán. Nếu chạy nhiều máy dùng PostgreSQL hoặc dịch vụ tương đương |
| Next.js/React/TypeScript | Giao diện bốn trang, gửi HTTP, nhận SSE, hiển thị sơ đồ và kết quả | Web là lớp hỗ trợ; tắt web vẫn chạy được luồng thông điệp bằng CLI |
| SSE | Server đẩy log/số liệu một chiều; tự nối lại, ít cơ chế hơn WebSocket | Cần proxy không buffer, heartbeat và phân biệt lịch sử với live; không dùng SSE làm message broker nghiệp vụ |
| Docker Compose | Khởi động RabbitMQ và cấu hình lặp lại được | Không phải cơ chế HA; lab tách container, volume, project và cổng riêng |

## 3.6. Phân tích theo DDIA: tin cậy, mở rộng, dễ bảo trì

DDIA ấn bản 2017 chương 1 đặt tính tin cậy, khả năng mở rộng và dễ bảo trì trong cùng bối cảnh thiết kế. Nhóm áp dụng thành câu hỏi kiểm chứng: khi worker chết có giao lại không; thêm worker giúp phần nào; thêm subscriber thay đổi những thành phần nào. Không suy ra “dùng broker là tự động scalable” [R1].

DDIA chương 11 phân biệt broker kiểu AMQP/JMS với log lưu lại để đọc lại. Trong thiết kế hiện tại, ack là mốc broker có thể xóa một bản sao; queue mới tạo không tự có lịch sử. Do đó T5 (queue cũ, consumer tắt) và T6 (queue mới sau thời điểm publish) là hai tình huống khác nhau. Thông điệp được giao lại có thể dẫn tới tác dụng lặp; lập hóa đơn và đánh dấu event_id phải nằm trong cùng giao dịch [R1, chương 11, các mục Message brokers, Multiple consumers, Replaying old messages và Idempotence]. Đây là diễn giải, không trích nguyên văn.

## 3.7. Các tình huống chất lượng cần giải thích

| Kích thích | Đáp ứng mong muốn | Cách kiểm chứng | Giới hạn |
|---|---|---|---|
| Worker mất khi chưa ack | Worker khác tiếp tục; không mất việc | T2, event redelivered và CSDL | Không bảo đảm thứ tự hoàn thành |
| Worker mất sau commit | Không lập thêm hóa đơn khi nhận lại | T11a/T11b đối chứng | Chỉ bảo vệ tác dụng trong transaction Finance; gửi email thật cần cơ chế riêng |
| Consumer tắt | Consumer khác không bị chặn; queue riêng giữ bản sao | T5 | Backlog vẫn tăng, cần quota/giám sát ở triển khai thật |
| Thêm ứng dụng | Publisher và binary Academic giữ nguyên | T6, SHA256 trước/sau | Hợp đồng sự kiện vẫn là phụ thuộc chung |
| Broker ngừng | Academic giữ yêu cầu đã nhận trong outbox | T13 | Có trễ; mất ổ Academic vẫn là rủi ro, chưa có sao lưu/replica |
| Đăng ký tăng | Thêm worker giảm thời gian phần xử lý | T9 | SQLite, broker, CPU hoặc publisher có thể thành nút thắt khác |

## 3.8. Tính đúng đắn trước hiệu năng

Tổng số processed bằng số đã gửi chưa đủ: có thể thiếu một event và thừa một event khác. Vì vậy đối chiếu theo event_id. Tổng đủ 15 bản sao cũng chưa đủ nếu Finance nhận 10, Notification nhận 5 và Analytics nhận 0. Mỗi ứng dụng cần có tập ID mong đợi riêng theo thời điểm subscription và binding.

Không đưa ra SLO 99,99% hoặc throughput hàng nghìn tin/giây khi chưa đo. T9 chỉ đo workload giả lập 12 sự kiện với delay 500 ms trong một môi trường. Thời gian 2 giây/tin ở web được chọn để nhìn thấy queue, không phải độ trễ thực của RabbitMQ.

---
# Chương 4. KIẾN TRÚC VÀ THIẾT KẾ CHI TIẾT

## 4.1. Thành phần hệ thống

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

## 4.2. Kiến trúc tổng thể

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

Hai kịch bản có topology độc lập. Luồng outbox, xác nhận publish và transaction chống trùng được trình bày riêng ở mục 4.7.

Academic và Finance Worker có **CSDL nghiệp vụ riêng**; các service nghiệp vụ trao đổi qua RabbitMQ. Dashboard là công cụ quan sát, đọc CSDL Academic/Finance ở chế độ chỉ đọc để đối chiếu; không dùng truy cập này để điều phối nghiệp vụ.

## 4.3. Kịch bản (i) – Message Queue

```mermaid
flowchart LR
    A["Academic"] -->|"routing key = finance.work"| X(("default exchange"))
    X --> Q[["queue finance.work (durable)"]]
    Q -->|"mỗi thông điệp → 1 worker"| W1["Finance Worker W1"]
    Q --> W2["Finance Worker W2"]
    Q --> W3["Finance Worker W3"]
```

## 4.4. Kịch bản (ii) – Publish/Subscribe theo đăng ký

```mermaid
flowchart LR
    A["Academic"] -->|"key = student.enrolled / student.dropped"| E{{"exchange academic.events (topic)"}}
    E -->|"student.*"| QF[["finance.events"]] --> F["Finance: lập / hủy hóa đơn"]
    E -->|"student.*"| QN[["notification.events"]] --> N["Notification: thông báo"]
    E -->|"#"| QA[["analytics.events"]] --> AN["Analytics: thống kê"]
    E -->|"student.enrolled"| QG[["audit.events"]] --> G["Audit: nhật ký đăng ký mới (thêm sau)"]
```

**Subscriber tự khai báo** queue và binding của mình (`internal/infra/rabbitmq.DeclareSubscription`), nên Academic không giữ danh sách bên nhận.

## 4.5. Topology RabbitMQ

| Tên | Loại | Thuộc tính | Liên kết | Bên khai báo |
|---|---|---|---|---|
| `finance.work` | Queue | durable, `x-dead-letter-exchange = academic.dlx` | default exchange, key `finance.work` | Academic (relay) và Finance Worker |
| `academic.events` | Exchange topic | durable | – | Academic và mọi subscriber |
| `finance.events`, `notification.events` | Queue | durable, có DLX | bind `student.*` | Chính subscriber đó |
| `analytics.events` | Queue | durable, có DLX | bind `#` | Analytics |
| `audit.events` | Queue | durable, có DLX | bind `student.enrolled` | Enrollment Audit |
| `academic.dlx` / `academic.dead-letter` | Exchange fanout / Queue | durable | dlx → dead-letter | Mọi bên (qua thư viện chung) |

Khai báo trong RabbitMQ là *idempotent*; mọi khai báo đi qua `internal/infra/rabbitmq` để tham số luôn giống nhau (khác nhau sẽ gặp `PRECONDITION_FAILED`).

## 4.6. Hợp đồng thông điệp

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

## 4.7. Luồng dữ liệu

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

## 4.8. Xử lý lỗi và ngoại lệ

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

Nhánh retry của demo xét cờ `Redelivered`, không đếm số lỗi handler thực sự. Cờ cũng bật khi worker mất kết nối/chết; vì thế một tin được giao lại rồi gặp lỗi tạm thời có thể vào DLQ ngay. Thiết kế thật cần số lần retry, backoff và chính sách lỗi rõ ràng; không coi nhánh đơn giản này là cơ chế retry tổng quát.

## 4.9. Các quyết định thiết kế

| Quyết định | Lý do | Đánh đổi |
|---|---|---|
| (i) dùng default exchange gửi thẳng tới queue | Chỉ có một đích – đúng bản chất Point-to-Point | – |
| (ii) dùng exchange **topic**, routing key = loại sự kiện | Subscriber lọc theo mẫu (`*`, `#`); thêm loại sự kiện không đổi topology | Phức tạp hơn fanout một chút |
| Subscriber tự khai báo queue và binding | Academic không biết danh sách bên nhận | Mỗi subscriber phải dùng đúng tham số queue (gom vào thư viện chung) |
| Ack thủ công, ack **sau** khi xử lý | Giảm nguy cơ mất việc khi consumer lỗi | Có thể giao trùng → cần idempotent |
| Prefetch = 1 | Chia việc theo năng lực thực tế | Thông lượng thấp hơn prefetch lớn |
| Idempotent theo `event_id` trong **cùng transaction** với hóa đơn | Ghi hóa đơn và đánh dấu đã xử lý cùng thành công hoặc cùng hủy | Cần CSDL có transaction |
| Transactional Outbox ở Academic | Broker ngừng không làm mất đăng ký; không "ghi hai nơi" | Thêm độ trễ nhỏ; relay có thể gửi trùng (phía nhận đã idempotent) |
| Academic và Finance Worker có CSDL riêng (SQLite) | Quyền sở hữu dữ liệu rõ ràng; không cần thêm máy chủ CSDL trên VPS | SQLite chỉ phù hợp một máy; đổi sang PostgreSQL chỉ cần cài đặt lại Repository |
| Hợp đồng thông điệp tách thành gói riêng | Các ứng dụng chỉ phụ thuộc vào hợp đồng | – |
| Cấu hình qua biến môi trường / `.env` | Đổi môi trường không sửa mã | – |
| Ghi nhật ký JSON Lines cho mọi bước | `verify` đối chiếu tự động, web dùng chung dữ liệu | – |

## 4.10. Tổ chức mã nguồn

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

## 4.11. Trang web demo và Dashboard API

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

Trang web có bốn trang, chia theo việc người xem cần làm:

1. **Giới thiệu:** bài toán đăng ký học phần và hai mô hình chuyển tin. Vai trò từng phần mềm và so sánh gọi trực tiếp mở khi cần.
2. **Chia việc (Message Queue):** bấm Gửi 12 lượt → quan sát queue chung và ba worker → đọc kết quả, mở bảng hóa đơn để đối chiếu.
3. **Gửi bản sao (Publish/Subscribe):** gửi lô mẫu hoặc tự chọn đăng ký/hủy → quan sát các queue riêng → xem hoạt động của từng ứng dụng. Audit chỉ nhận đăng ký mới.
4. **Kiểm thử:** một nút Chạy toàn bộ 14 ca trong lab riêng; xem tiến độ, cách thử, kết quả mong đợi và nhật ký từng ca. Các tab khác dùng để đối chiếu một lần gửi của demo, binding, hộp lỗi và log.

**Đọc số liệu:** sơ đồ hiển thị tổng gửi/xử lý cộng dồn; Ready/Unacked/Consumers là trạng thái broker hiện tại. Kết quả và bảng nghiệp vụ chỉ thuộc lần gửi đang chọn. Mỗi queue có ô đặc cho tin chờ, ô viền cho tin đã giao nhưng chưa ack. Nguồn queue là RabbitMQ Management API, lấy mẫu mỗi giây trong cấu hình demo; mỗi worker trên VPS giả lập 2 giây/tin để quan sát chia tải.

**Phân cấp thao tác:** trang 2–3 chỉ gửi dữ liệu nghiệp vụ, quan sát và đọc kết quả. Toàn bộ thử lỗi và thử thêm subscriber tập trung tại tab Bộ kiểm thử ở trang 4. Không còn nút gửi lỗi ở một trang nhưng vắng ở trang còn lại. Kết quả của một lượt gửi trên demo không trộn với kết quả lab. Hướng dẫn cũ #thu-tin-loi chuyển tới bộ kiểm thử.

**Môi trường lab:** Dashboard có POST /api/tests để khởi động đúng một lệnh cố định và GET /api/tests để đọc tiến độ. Script testlab tạo thư mục tạm, container/volume/project Compose và ba cổng localhost riêng. Môi trường con không thừa hưởng AMQP_URL, FINANCE_DB, ACADEMIC_DB hoặc .env production. Chỉ cho một job chạy; giới hạn thời gian 20 phút, RabbitMQ 512 MiB; cleanup chỉ nhắm tài nguyên lab. Không nhận command/path/port từ trình duyệt. Các ca T1–T13 chạy cùng logic với script E2E, không dùng con số dựng sẵn.

**Hình và chuyển động:** xanh dương cho gửi, hổ phách cho RabbitMQ, xanh ngọc cho nhận, đỏ cho lỗi; luôn có chữ/hình đi kèm. Gói tin trên sơ đồ thật chỉ xuất hiện từ log mới; hình trang chủ minh họa nguyên lý. Nút Hiệu ứng bật/tắt chuyển động, Chữ lớn phóng chữ khi trình bày. Tắt hiệu ứng không dừng xử lý hoặc cập nhật dữ liệu; có bố cục điện thoại.

---

# Chương 5. LUỒNG XỬ LÝ, TÍNH ĐÚNG VÀ GIỚI HẠN BẢO ĐẢM

## 5.1. So sánh hai kịch bản trên cùng một RabbitMQ

Message Queue và Pub/Sub trong RabbitMQ không phải hai sản phẩm khác nhau: điều quyết định là **thông điệp được chép vào bao nhiêu queue**. Một queue nhiều consumer → chia tải; nhiều queue bind vào cùng exchange → phát bản sao. Mã consumer của hai kịch bản dùng chung `internal/transport/consumer`, chỉ khác tham số.

## 5.2. "Mỗi thông điệp một worker" chỉ đúng khi xử lý thành công – và phải xét cả dữ liệu nghiệp vụ

Đề ghi "trong điều kiện xử lý thành công" là chính xác. Với ack thủ công:

- Worker chết **trước khi xử lý xong** (T2): thông điệp được giao lại, vẫn chỉ được xử lý một lần.
- Worker chết **sau khi xử lý xong nhưng trước khi ack** (T11): thông điệp cũng được giao lại. Ở T11a bản minh chứng lịch sử (không idempotent), `verify` cho thấy điều quan trọng: **nhật ký ack báo 6/6 "đúng một lần"** (W1 chết nên không ghi `processed`), nhưng **CSDL Finance có 2 hóa đơn** cho `ev-…-003`. Chỉ nhìn ack là không đủ.

Cách chữa (T11b) là **Idempotent Receiver**: ghi `event_id` vào bảng `processed_events` (khóa chính) **trong cùng transaction** với hóa đơn. Lần giao lại thấy `event_id` đã có thì bỏ qua và ack. Tách thành hai lần ghi riêng thì vẫn hỏng: đánh dấu trước rồi chết sẽ mất hóa đơn, lập hóa đơn trước rồi chết sẽ trùng.

## 5.3. Thứ tự xử lý không được bảo đảm khi có nhiều worker

Các worker chạy song song với tốc độ khác nhau, và thông điệp được giao lại phải chờ tới lượt worker rảnh. Thứ tự hoàn thành thực tế ở T2 (lấy từ nhật ký):

```
001(W3) 002(W2) 003(W1) 004(W3) 005(W2) 006(W3, giao lại) 007(W2) 008(W3) 009(W2) 011(W2) 010(W3) 012(W2)
```

Sự kiện `011` được gửi sau `010` nhưng xong trước. Nếu nghiệp vụ cần thứ tự theo từng sinh viên, phải phân queue theo khóa (một consumer cho mỗi nhóm) hoặc thiết kế xử lý không phụ thuộc thứ tự. Relay của outbox thì gửi tuần tự theo thứ tự ghi và dừng lô khi lỗi, nên **thứ tự phát** được giữ.

## 5.4. Lọc theo đăng ký và subscriber tham gia muộn

Ở T10 bản Audit hiện tại, cùng một exchange nhưng mỗi subscriber nhận một tập sự kiện khác nhau: Analytics (`#`) nhận tất cả, Finance/Notification (`student.*`) nhận đăng ký và hủy, Enrollment Audit (`student.enrolled`) chỉ nhận đăng ký. Academic không biết và không cần biết điều này.

Exchange không lưu thông điệp: nó chỉ chép vào các queue **đang tồn tại** lúc publish. Ở T6, Enrollment Audit nhận đủ sự kiện gửi sau khi nó chạy nhưng không có bản sao của lần gửi trước. Ngược lại, subscriber đã có queue mà tạm ngừng thì không mất gì (T5). Muốn subscriber mới đọc lại lịch sử thì phải dùng nền tảng lưu log như Kafka hoặc RabbitMQ Streams.

## 5.5. Chia tải

Ở lần chạy lab ngày 05/12/2026, T9: 12 sự kiện × 500 ms, 1 worker mất **6,3 giây**, 3 worker mất **2,4 giây** (khoảng 2,6 lần). [Nhật ký đo T9](evidence/2026-12-05-testlab/T9.txt). Đây không phải kết quả của mọi lần chạy và không dùng để dự đoán tải production. Phần không giảm được là thời gian gửi và đối chiếu. Thêm worker chỉ có ích khi nút thắt nằm ở consumer.

## 5.6. Broker là điểm lỗi tập trung – và cách giảm thiểu

| Tình huống | Không có biện pháp | Trong demo |
|---|---|---|
| Broker khởi động lại | Thông điệp trong RAM mất; consumer phải bật lại bằng tay | Durable + persistent (T8); consumer tự kết nối lại (T12) |
| Broker ngừng khi có người đăng ký | Đăng ký lỗi, hoặc lưu được đăng ký mà mất sự kiện | Outbox: API vẫn trả 202, gửi bù khi broker sống (T13) |
| Gửi trùng (relay chết sau khi publish, trước khi đánh dấu) | Bên nhận làm hai lần | Bên nhận idempotent (T11b) |

Đánh đổi của outbox: dữ liệu giữa các hệ thống chỉ **nhất quán sau một khoảng trễ** (eventual consistency) – sinh viên đăng ký lúc broker ngừng sẽ thấy hóa đơn muộn hơn.

## 5.7. Mức độ giảm phụ thuộc đạt được

| Loại phụ thuộc | Gọi API trực tiếp | Qua RabbitMQ (demo) |
|---|---|---|
| Biết danh sách bên nhận | Có | Không – Academic chỉ biết exchange |
| Thời điểm hoạt động của bên nhận | Bên nhận phải đang chạy | Không – thông điệp chờ trong queue |
| Thời điểm hoạt động của broker | – | Giảm nhờ outbox: Academic vẫn nhận đăng ký |
| Vị trí bên nhận | Có | Không – chỉ cần địa chỉ broker (cấu hình ngoài mã) |
| Định dạng dữ liệu | Có | **Vẫn có** – hợp đồng thông điệp; giảm bằng tolerant reader + `schema_version` |
| Broker | Không có | **Phụ thuộc mới** |

---

# Chương 6. TRIỂN KHAI, VẬN HÀNH VÀ CHẠY LẠI

## 6.1. Điều kiện chạy

Linux/macOS hoặc môi trường tương thích Bash; Docker và Compose plugin để chạy RabbitMQ; Go theo go.mod để build; Python 3, curl, column cho bộ test; Node.js theo package.json nếu chạy frontend. Phiên bản build và dependency khóa trong go.mod/go.sum, package-lock.json. Không yêu cầu cài cả Redis, Kafka hoặc NATS vì đó là phương án phân tích, không phải thành phần triển khai. Khi chuyển binary Go từ máy dev sang VPS Linux, dùng bản release tĩnh `CGO_ENABLED=0 GOOS=linux GOARCH=amd64` theo Makefile để tránh phụ thuộc phiên bản GLIBC của máy build.

## 6.2. Khởi động demo nghiệp vụ

```bash
# Terminal backend, tại gốc repo
make build
scripts/start-all.sh
# Terminal frontend, tại repo thht-27-fe
npm ci
npm run dev
```

Kiểm tra README và biến DASHBOARD_URL trước khi chạy web: Academic/Dashboard phải trỏ tới cùng broker và thư mục log/DB của demo đang dùng. Không trộn frontend local với backend khác rồi kỳ vọng bằng chứng xuất hiện ở máy hiện tại. Địa chỉ lắng nghe và tài khoản RabbitMQ được cấu hình ngoài mã nguồn.

## 6.3. Một điểm chạy toàn bộ test

Trên máy được cấu hình TESTLAB_ENABLED=1, mở trang 4 Kiểm thử và bấm **Chạy toàn bộ 14 ca**, hoặc mở một ca rồi bấm **Chạy lại ca này**. Bộ test chạy lần lượt các kịch bản với broker thật trong môi trường riêng. Đóng tab không dừng job; mở lại nhận trạng thái trên máy chủ. Mỗi ca có cách thử, kết quả mong đợi và log; ca chưa chạy không tự đánh dấu đạt. Nếu máy chủ chưa bật lab, giao diện báo rõ và không cho bấm.

Trong môi trường dev, build bin/ trước, chạy Dashboard từ thư mục gốc với TESTLAB_ENABLED=1 và Docker sẵn sàng. Có thể chạy script testlab.py với mã lần chạy 16 ký tự hex do người vận hành tạo. Đây là công cụ test, không phải thành phần nghiệp vụ.

Script e2e.sh gốc có reset dữ liệu để chạy độc lập. **Không gọi script gốc trực tiếp trong thư mục demo đang phục vụ.** Lab copy bộ đầu vào cần thiết và bin release vào thư mục tạm, đổi tài nguyên Compose và cổng rồi mới chạy; không sao chép .env hoặc DB production. Đây là khác biệt giữa làm sạch một môi trường thử dùng một lần và xóa bằng chứng đang trình bày.

## 6.4. Các mốc trạng thái không được nhầm

| Dấu hiệu | Có thể kết luận | Chưa thể kết luận |
|---|---|---|
| HTTP 202 và event_ids | Academic đã chấp nhận/lưu outbox | RabbitMQ đã nhận hoặc người nhận đã xong |
| published/confirm | Broker xác nhận publish theo cấu hình | Mọi subscriber đã thực hiện tác dụng nghiệp vụ |
| received | Consumer đã được giao tin | DB đã commit |
| processed và một hóa đơn thật | Worker xử lý, đối chiếu dữ liệu phù hợp | Exactly-once toàn hệ thống hoặc đã thanh toán |
| rejected và x-death | Consumer từ chối và bản sao đang ở DLQ | Mọi tin trong DLQ đều của lần gửi đang xem |
| duplicate | Nhận lại nhưng cơ chế chặn trùng đã nhận diện | Một lỗi nghiệp vụ mới phát sinh |

## 6.5. Quan sát và xử lý sự cố

Trước hết xác định scenario và run, tìm event_id trong Academic rồi consumer. Nếu Academic có queued mà chưa published, xem outbox/kết nối broker. Nếu published mà chưa received, kiểm tra queue, consumers, binding và thời điểm queue tồn tại. Nếu received nhưng chưa processed, xem delay, lỗi DB hoặc consumer chết. Nếu rejected, đọc lý do và x-death của DLQ. Không gửi lại vô điều kiện khi HTTP timeout vì yêu cầu có thể đã được tiếp nhận.

Ready là còn chờ, Unacked là đã giao nhưng chưa xác nhận xong, Consumers là kết nối consumer hiện tại. Ready/Unacked giảm là bình thường; bộ đếm tổng đã gửi/xử lý cộng dồn chỉ giảm nếu log nguồn bị thay thế/reset. Chọn lịch sử chỉ đổi bằng chứng của run, không reset tổng hệ thống.

## 6.6. Bảo mật và phạm vi vận hành

Các cổng AMQP, Management API, Academic và Dashboard chỉ bind localhost; Internet truy cập web qua HTTPS/nginx. Không đưa tài khoản broker vào JS trình duyệt. API gửi giới hạn số tin/lượt và tần suất. Lab có whitelist lệnh, chặn chạy chồng, kiểm tra Origin và timeout; không phải dịch vụ CI đa người dùng có phân quyền hoàn chỉnh. Nếu triển khai công khai lâu dài, bổ sung đăng nhập giảng viên, quota và tách worker kiểm thử sang máy riêng.

Một broker và SQLite phù hợp mô hình học tập, chưa phải HA. Sao lưu DB, volume, phân quyền broker, TLS AMQP, giám sát backlog và cụm quorum là hướng phát triển cần thêm thiết kế/kiểm thử, không ghi như tính năng đã hoàn thành.

---
# Chương 7. THIẾT KẾ TRÌNH DIỄN CHO NGƯỜI MỚI

## 7.1. Hai tác vụ khác nhau

Người xem demo cần biết “tôi bấm gì, tin đi đâu, kết quả là gì”. Giảng viên kiểm chứng cần biết “yêu cầu nào, ca nào, bằng chứng từ đâu”. Vì vậy không đặt lệnh dừng broker hay một loạt mã T1/T6 trong khu gửi đăng ký. Bốn trang tạo trình tự: hiểu bài toán → xem chia việc → xem gửi bản sao → kiểm chứng cả bộ.

## 7.2. Quy tắc bố cục

Mỗi trang demo có một nút gửi lô mẫu làm hành động chính. Tự chọn/hủy học phần mở theo nhu cầu. Sơ đồ có nhãn bên gửi, trung gian và bên nhận; số tổng và kết quả từng lần gửi được ghi rõ phạm vi. Bảng ứng dụng dùng để xem hoạt động, không thay cho dữ liệu đối chiếu thật. Thuật ngữ tiếng Việt đứng trước, thuật ngữ môn học giữ ở phụ đề.

Trang Kiểm thử mở ngay bộ test, một nút chạy và tiến độ. Danh sách chia ba nhóm: đúng đề riêng, ít nhất một lỗi theo yêu cầu chung, phần bổ sung về độ tin cậy. Mỗi ca có bước thử, expected result và nút Chạy lại ca này. Ca riêng tự chuẩn bị điều kiện; giữ kết quả, thời điểm và log riêng. Tổng kết 1/1 hoặc 14/14 theo lượt. “Kết quả lần gửi” là tab riêng cho dữ liệu demo, không bắt người dùng chọn model/run trước khi chạy bộ test. Cấu hình, hộp lỗi và nhật ký là lớp truy sâu.

## 7.3. Màu sắc và chuyển động

Xanh dương chỉ hành động, hổ phách chỉ broker, xanh ngọc chỉ hoàn tất, đỏ chỉ cần kiểm tra; mọi trạng thái có nhãn chữ, không dựa vào màu đơn độc. Animation phản ánh log mới hoặc minh họa nguyên lý có ghi nhãn, không tự tăng số để làm đẹp. Hiệu ứng có thể tắt; hỗ trợ reduced motion và chế độ chữ lớn cho máy chiếu. Bố cục hẹp cho phép cuộn bên trong sơ đồ thay vì làm tràn toàn trang.

Viền xanh quanh một tiêu đề thu gọn là focus để người dùng bàn phím biết vị trí. Không xóa focus để ảnh trông sạch. Vấn đề cần sửa là nhãn “Thử lỗi T3 và thêm ứng dụng T6 ở đâu?” không thể hiện tác vụ tổng thể; bản hiện tại thay bằng một bộ kiểm thử thống nhất.

## 7.4. Kịch bản trình bày ngắn

| Bước | Thao tác | Câu cần giải thích |
|---|---|---|
| 1 | Giới thiệu, chỉ hai hình | Chia việc là một bản tin được một worker xử lý; Pub/Sub là mỗi ứng dụng có bản sao riêng |
| 2 | Chia việc → Gửi 12 lượt | Ba worker cùng lấy việc từ finance.work; đối chiếu từng event và hóa đơn |
| 3 | Gửi bản sao → Gửi 6 lượt, thử hủy | Ba ứng dụng bắt buộc đều nhận; Audit chỉ nhận đăng ký |
| 4 | Kiểm thử → chạy cả bộ | Những ca gây lỗi chạy trong lab riêng, tiến độ và log là kết quả thật |
| 5 | Mở T6/T11b và nhật ký | T6 không đổi publisher; T11b giao lại nhưng không lập thêm hóa đơn |

Bộ đầy đủ cần vài phút, nên có thể khởi động khi bắt đầu buổi rồi quay lại sau demo hai mô hình. Không gọi kết quả cũ là lần vừa chạy. Báo cáo và log ghi ngày, source commit và job ID để phân biệt.

---
# Chương 8. KIỂM THỬ VÀ MINH CHỨNG

## 8.1. Chiến lược

Kiểm thử đơn vị kiểm tra hợp đồng, topic matching, SQL transaction/outbox, logic đối chiếu và API. Kiểm thử frontend kiểm tra các điều kiện pass/fail quan trọng, không chỉ render nhãn. Kiểm thử tích hợp dùng RabbitMQ thật để kiểm chứng topology, ack, giao lại, broker restart và thêm subscriber. Nghiệm thu trình duyệt kiểm tra thao tác, đường dẫn, phản hồi và màn hình hẹp. Không lấy test frontend thay bằng chứng broker.

## 8.2. Ma trận yêu cầu - ca thử

| Ca | Nhóm | Thao tác chính | Kết quả phải có |
|---|---|---|---|
| T1 | Đề riêng (i) | 3 worker, 12 tin | 3 worker có việc, mỗi event một hóa đơn |
| T4 | Đề riêng (ii) | 3 ứng dụng, 5 tin | Finance/Notification/Analytics mỗi bên đủ 5 |
| T6 | Đề riêng mở rộng | Gửi với 3 bên; thêm Audit/queue mới; gửi tiếp | Audit chỉ nhận mới, Academic SHA256 không đổi |
| T10 | Đăng ký nhận sự kiện | Gửi đăng ký và hủy | Audit không nhận hủy, ba bên gốc nhận đúng |
| T3 | Lỗi theo yêu cầu chung | 3 hợp lệ + 1 sai | Hợp lệ xử lý đủ; sai rejected, DLQ có x-death |
| T2 | Bổ sung | Worker chết trước ack | Tin giao lại, xử lý đủ, không trùng hóa đơn |
| T5 | Bổ sung | Tắt Notification, gửi 5, bật lại | Queue giữ và bên nhận xử lý bù 5 |
| T7 | Bổ sung | Không có worker, gửi 5 | Ready = 5 |
| T8 | Bổ sung | Restart sau T7 | 5 tin còn nguyên và xử lý đủ |
| T9 | Bổ sung/hiệu năng | 12 × 500 ms, 1 so với 3 worker | 3 worker nhanh hơn trong môi trường thử |
| T11a | Đối chứng gây lỗi | Không idempotent, chết sau commit | Verify phải phát hiện hóa đơn trùng |
| T11b | Bổ sung/khắc phục | Bật idempotent, lặp lỗi sau commit | Duplicate bị chặn; mỗi event một hóa đơn |
| T12 | Bổ sung | Restart broker khi worker chạy | Log tự reconnect, xử lý lô mới đủ |
| T13 | Bổ sung | Broker tắt, POST 4 đăng ký, bật lại | 202, outbox giữ 4, gửi bù đủ |

Có 14 ca vì T11 gồm hai nhánh a/b; mã T1–T13 giữ để đối chiếu script và log. “Đạt” T11a là phát hiện đúng lỗi mong đợi, không phải hóa đơn trùng được chấp nhận trong hệ thống đúng.

## 8.3. Nguồn chứng cứ và tính trung thực

Minh chứng của bản Audit ngày 04/12/2026 ở docs/evidence/2026-12-04-audit, 14/14 ca đạt trên RabbitMQ 4.1.8. Các log 30/11 trong thư mục evidence gốc dùng subscriber Game lịch sử; không đổi tên bên trong chúng. Báo cáo này dùng bản Audit làm hiện trạng và không dùng ảnh Game để mô tả web mới.

Nghiệm thu web 05/12 trước khi thêm lab: run MQ 72b1babc87c7e539 có 12 hóa đơn, Pub/Sub b90396c334e2d9f2 có 6 × 4 lượt xử lý, run hủy 24a0f6b64b2ce73e tới ba ứng dụng gốc và không tới Audit. Run lỗi 533f1def4dc9c35e bị từ chối, không có hóa đơn. Các bản ghi này có API và ảnh tại thư mục browser; là các lần thử riêng, không thay cho T6 thêm queue mới.

Bộ chạy tập trung ngày **05/12/2026** đã nghiệm thu lại **14/14 ca đạt**, job `1b053d9035881baa`, source harness `31d900e1f175ec26f2b85b19c3c95ec66b9eaeb4`. Từ 14:32:49 tới 14:36:31 (UTC+7), tổng 222 giây. Trước đó đã bấm chạy riêng T1, T4, T6 và T10, mỗi ca đạt 1/1. T6 có queue mới, không nhận sự kiện cũ và hai SHA256 Academic giống nhau. [Trạng thái](evidence/2026-12-05-selected-cases/full-rerun-status.json), [nhật ký đầy đủ](evidence/2026-12-05-selected-cases/full-rerun-output.txt), [T6](evidence/2026-12-05-selected-cases/full-rerun-T6.txt), [T10](evidence/2026-12-05-selected-cases/full-rerun-T10.txt). Các lượt riêng giữ log và thời điểm tương ứng; không gộp nhiều lượt thành một lần chạy cả bộ. Thiếu ca, job lỗi hoặc timeout không được coi là đạt đầy đủ.

**Giao diện nghiệm thu sau khi chạy bộ đầy đủ:** mỗi ca có nút chạy riêng, thời điểm và nhật ký đúng lượt; cả bộ có kết luận 14/14. Đây là ảnh chụp bản triển khai ngày 05/12/2026, không phải mockup.

![Trang kiểm thử tập trung sau lần chạy 14 ca](evidence/2026-12-05-selected-cases/browser/case-action-desktop.jpg)

## 8.4. Những gì kiểm thử chưa chứng minh

Chưa đo tải lớn, failover cụm nhiều node, hỏng ổ đĩa, mất máy, an ninh toàn diện hoặc usability với người dùng độc lập. T1 kiểm tra workload hữu hạn; không chứng minh số lượng ba worker luôn chia bằng nhau. T9 chỉ so sánh có kiểm soát trong cùng job; kết quả chịu ảnh hưởng CPU, I/O và chi phí kiểm tra. T6 hash tệp chạy chứng minh không thay publisher trong thử nghiệm, không chứng minh mọi thay đổi schema tương lai đều tương thích.

---
# Chương 9. ĐÁNH GIÁ, HẠN CHẾ VÀ HƯỚNG PHÁT TRIỂN

## 9.1. Kết quả theo bài toán

Hai topology giải quyết hai nhu cầu khác nhau: chia tải cho cùng một trách nhiệm và phát sự kiện cho những trách nhiệm độc lập. Queue là đơn vị giữ bản sao; số consumer của cùng queue không làm tăng số bản sao nghiệp vụ. Khi một ứng dụng Pub/Sub cần mở rộng, có thể chạy nhiều consumer cùng queue của ứng dụng đó: chia việc bên trong một subscription và phát bản sao giữa các subscription là hai lớp kết hợp được.

Điểm quan trọng của phần làm sâu là có thí nghiệm đối chứng: không idempotent gây trùng sau commit; bật idempotent chặn tác dụng lặp. Outbox bảo vệ khe hở giữa ghi nghiệp vụ và publish nhưng chấp nhận độ trễ và khả năng phát trùng. Các kết luận gắn với dữ liệu thực và giả định lưu trữ, không dùng thuật ngữ exactly-once như một lời hứa bao trùm.

## 9.2. Hạn chế còn lại

| Hiện trạng | Rủi ro | Cải tiến hợp lý khi cần |
|---|---|---|
| Một broker, classic queue | Mất máy/volume có thể mất tin; không HA | Cụm 3 node, quorum queue, kiểm thử failover và sao lưu |
| SQLite cùng host | Tranh ghi, không phù hợp writer nhiều máy | PostgreSQL; giữ ranh giới Repository/Store |
| Bên Pub/Sub mô phỏng tác dụng bằng log | Không phải email/kế toán thật | Adapter email sandbox, ledger transaction và dedup riêng |
| Nhiều worker xử lý song song | Thứ tự hoàn thành khác thứ tự phát | Partition theo khóa nghiệp vụ hoặc version/sequence kiểm soát xung đột |
| Queue mới không replay | Bên mới thiếu lịch sử | Snapshot/bootstrap, outbox archive hoặc log broker/streams khi có yêu cầu |
| DLQ chỉ xem | Cần người xử lý lỗi; không tự phục hồi dữ liệu sai | Quy trình sửa/tái phát có audit, tránh gửi lại mù quáng |
| Lab cùng máy chủ demo | Có tranh tài nguyên dù dữ liệu tách | Máy/runner riêng, quota, người dùng được phân quyền |
| UI tự nghiệm thu | Chưa biết chắc người mới hiểu hết | Cho người chưa biết thử tác vụ, đo điểm mắc và sửa theo quan sát |

## 9.3. Không mở rộng phạm vi để gây ấn tượng

Không thêm Game, gamification, dashboard nghiệp vụ lớn hoặc số liệu marketing. Subscriber Audit có lý do cụ thể: chỉ theo dõi đăng ký mới và là đối tượng thêm sau để chứng minh yêu cầu đề. Nếu bỏ Audit, vẫn phải có một subscriber bổ sung khác để trình diễn T6. Nếu giữ Audit, phải giải thích không phải sổ trạng thái đăng ký sau hủy.

Không đổi sang Kafka chỉ vì “hệ thống lớn hay dùng”, cũng không cho rằng RabbitMQ luôn tốt nhất. Nếu bài toán đổi sang lịch sử dài hạn và replay cho nhiều nhóm, quyết định công nghệ cần được xét lại theo tiêu chí ở Chương 3.

---
# Chương 10. PHÂN CÔNG, CHUẨN BỊ BẢO VỆ VÀ KẾT LUẬN

## 10.1. Phân công đề xuất và trách nhiệm chung

Đề yêu cầu nhóm chủ động phân chia nhiệm vụ và mọi thành viên hiểu kiến trúc, luồng dữ liệu, cơ chế tích hợp. Vì vậy báo cáo cần bảng phân công. Bảng dưới là phạm vi phụ trách/chuẩn bị bảo vệ; không tự suy diễn tỷ lệ đóng góp hoặc xác nhận thay thành viên về công việc đã hoàn thành.

| Thành viên | Phần phụ trách sâu | Sản phẩm cần trình bày | Nội dung cả nhóm cùng nắm |
|---|---|---|---|
| Phạm Hải Đăng - B24DCCC047 | Backend, RabbitMQ, dữ liệu/transaction, outbox, idempotency, vận hành | Chỉ code luồng phát/nhận, giải thích T11/T13 và chọn công nghệ | Bài toán, hai topology, Event ID, T1/T4/T6 và một lỗi |
| Nguyễn Việt Hùng - B24DCCC136 | Lý thuyết, truy vết yêu cầu, kiểm thử/minh chứng | Chạy bộ test, mở log T6/T10, giải thích vì sao đạt/không đạt | Như trên; phải thực hành web và đọc ít nhất một luồng code |
| Phạm Minh Đức - B24DCCC070 | Frontend, HTTP/SSE, kết quả theo run, bố cục demo | Gửi thử, sơ đồ, nguồn dữ liệu, chỉ log/Event ID và giải thích UI | Như trên; phải phân biệt ack, confirm, 202 và idempotency |

## 10.2. Mỗi người phải tự trả lời được

Vì sao một queue ba consumer không phải Pub/Sub tới ba ứng dụng? Vì sao Notification tắt có thể nhận bù nhưng Audit mới tạo không có tin cũ? Vì sao 202 khác publisher confirm và consumer ack? Vì sao chết sau commit có thể lập trùng? Vì sao T11a được gọi đạt khi cố ý phát hiện lỗi? Vì sao Redis Pub/Sub không thay ngang Redis Streams? Khi cần replay thì chọn lại thiết kế nào? Đây là câu hỏi kiểm tra hiểu bài, không phải kịch bản học thuộc câu chữ.

## 10.3. Công cụ hỗ trợ

Nhóm sử dụng công cụ AI hỗ trợ tìm hiểu, viết mã, rà thiết kế và tài liệu, gồm Claude Code và Codex; tài liệu chính thức và DDIA dùng để kiểm tra khái niệm. Mã được kiểm thử và kết quả có nguồn log/DB. Theo đề, việc dùng AI không thay trách nhiệm giải thích, kiểm chứng và điều chỉnh của từng thành viên. Không gán lời khẳng định “đã tự đọc hiểu toàn bộ” khi việc đó cần nhóm thực hiện trước bảo vệ.

## 10.4. Kết luận

Giải pháp dùng RabbitMQ để trình diễn trực tiếp Message Queue và Publish/Subscribe theo đúng hai kịch bản của đề. Bằng chứng không dừng ở animation: có event_id, queue/binding, log nhận tin và CSDL Finance. Subscriber bổ sung tự tạo subscription, không yêu cầu sửa publisher. Những ca lỗi làm rõ giới hạn của ack và lợi ích/chi phí của idempotency, outbox. Giao diện bốn trang ưu tiên hiểu luồng; kiểm thử được tập trung trong một môi trường có thể chạy lại. Các giới hạn về HA, lưu lịch sử, hiệu năng và nghiệp vụ mô phỏng được nêu rõ.

---
# TÀI LIỆU THAM KHẢO

Các nguồn trực tuyến được kiểm tra ngày 05/12/2026. DDIA dùng **ấn bản thứ nhất, 2017** để thống nhất tên mục và số trang; không gán số trang của ấn bản khác.

- **[R1]** Martin Kleppmann. *Designing Data-Intensive Applications*. O'Reilly Media, 2017. Chương 1: Reliable, Scalable, and Maintainable Applications; chương 7: Transactions; chương 11: Stream Processing, tr. 425–436 (broker, consumer và replay), tr. 461–462 (idempotence). [Trang sách của tác giả](https://dataintensive.net/).
- **[R2]** RabbitMQ. [Consumer Acknowledgements and Publisher Confirms](https://www.rabbitmq.com/docs/confirms). Phân biệt confirm và ack, redelivery, prefetch.
- **[R3]** RabbitMQ. [Consumers](https://www.rabbitmq.com/docs/consumers). Cạnh tranh consumer và thứ tự; [Quorum Queues](https://www.rabbitmq.com/docs/quorum-queues) cho hướng HA, không phải queue type đang dùng.
- **[R4]** RabbitMQ. [Exchanges](https://www.rabbitmq.com/docs/exchanges), [Dead Letter Exchanges](https://www.rabbitmq.com/docs/dlx), [Go Tutorials](https://www.rabbitmq.com/tutorials).
- **[R5]** Redis. [Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/) và [Streams](https://redis.io/docs/latest/develop/data-types/streams/). Không đánh đồng hai mô hình.
- **[R6]** NATS. [Core NATS](https://docs.nats.io/learn/core-nats/). Pub/Sub tức thời, at-most-once.
- **[R7]** NATS. [JetStream](https://docs.nats.io/concepts/jetstream). Stream/consumer, persistence, replay và acknowledgement.
- **[R8]** Apache Kafka. [Design, phiên bản 4.1](https://kafka.apache.org/41/design/design/). Log, consumer position, delivery và retention.
- **[R9]** BullMQ. [What is BullMQ](https://docs.bullmq.io/). Phạm vi thư viện job queue và hệ sinh thái hiện có.
- **[R10]** BullMQ. [Going to production](https://docs.bullmq.io/guide/going-to-production). Cấu hình backend, persistence và vận hành.
- **[R11]** Gregor Hohpe, Bobby Woolf. *Enterprise Integration Patterns*. Addison-Wesley, 2003. [Competing Consumers](https://www.enterpriseintegrationpatterns.com/patterns/messaging/CompetingConsumers.html), Point-to-Point Channel, Publish-Subscribe Channel, Idempotent Receiver, Dead Letter Channel.
- **[R12]** Chris Richardson. [Transactional Outbox](https://microservices.io/patterns/data/transactional-outbox.html). Dùng để phân tích khe hở dual write và khả năng phát trùng.
- **[R13]** TS. Nguyễn Huy Trung. *Chủ đề - sinh viên*, học phần Nhập môn Tích hợp hệ thống. Yêu cầu chung tr. 1 và Chủ đề 07 tr. 5. Là nguồn yêu cầu, không phải bằng chứng mọi phần bổ sung đều bắt buộc.

---
# PHỤ LỤC A. API VÀ CẤU TRÚC DỮ LIỆU QUAN SÁT

| Endpoint | Vai trò | Lưu ý kiểm chứng |
|---|---|---|
| POST /api/send | Web chuyển yêu cầu sang Academic /api/enroll | 202 chỉ là tiếp nhận; event_ids dùng theo dấu |
| GET /api/catalog | Sinh viên/học phần giả lập | SV001–SV003 không phải MSSV thật |
| GET /api/runs?scenario=...&run=... | Manifest, log đầy đủ và đối chiếu hóa đơn | Đọc CSDL ở chế độ chỉ đọc; không có DB không được tự tạo DB rỗng rồi báo đạt |
| GET /api/stream | SSE lịch sử và log/số liệu mới | Cửa sổ stream có giới hạn; kết luận run dựa thêm manifest/nhật ký đầy đủ |
| GET /api/queues | Queue/binding hiện tại | Số liệu toàn hệ thống, không riêng run |
| GET /api/dead-letters | Đọc tin lỗi rồi trả lại queue | Không purge; có x-death, queue, lý do |
| POST /api/tests | Khởi động bộ tích hợp trong lab riêng | Không nhận lệnh tùy ý; chỉ một job, có giới hạn |
| GET /api/tests | Tiến độ/kết quả job gần nhất | Có source_commit, started_at/finished_at, trạng thái từng ca |
| GET /api/tests?case=T6 | Nhật ký kiểm chứng ca T6 của job | Mã ca whitelist, không ghép đường dẫn tùy ý |

Không đưa .env, mật khẩu broker hoặc dữ liệu cá nhân thật vào báo cáo. Trạng thái kết nối của web chỉ nói về đường quan sát, không kết luận thay hoạt động RabbitMQ.

# PHỤ LỤC B. HƯỚNG DẪN ĐỌC MỘT MINH CHỨNG

Chọn một event_id của T1. Tìm Academic published; tìm consumer received/processed cùng ID; xác định instance W1/W2/W3; kiểm tra hóa đơn tương ứng đúng một. Sau đó chọn một event_id của T4: cùng ID phải có tại ba ứng dụng bắt buộc, mỗi bên đúng một lần xử lý thành công theo subscription. Với T6, đọc thời điểm gửi trước, queue_created và gửi sau; bản ghi Academic SHA256 trước/sau phải trùng.

Với T3, tìm rejected và queue bị từ chối trong x-death, không cộng tin đó vào số đã xử lý hợp lệ. Với T11a, cần đọc kết quả CSDL chứ không chỉ số dòng processed, vì W1 có thể đã ghi hóa đơn rồi chết trước khi ghi log thành công. Với T13, đọc cả mã HTTP, outbox trong lúc broker tắt và log gửi bù sau khi broker hoạt động. Mỗi kết luận cần liên kết đủ mốc trước/sau.
