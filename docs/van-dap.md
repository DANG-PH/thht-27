# Câu hỏi vấn đáp dự kiến – Chủ đề 07

Ký hiệu: **[Cả nhóm]** ai cũng phải trả lời được · **[Đăng]** **[Đức]** **[Hùng]** người phụ trách chính.
Mỗi câu trả lời ngắn gọn, kèm chỗ chứng minh (file / ca kiểm thử) để mở ra khi thầy hỏi.

---

## A. Khái niệm

**1. Message Queue và Publish/Subscribe khác nhau thế nào?** [Cả nhóm]
Message Queue: một thông điệp tới **đúng một** consumer trong nhóm – để chia tải. Pub/Sub: mỗi subscriber có đăng ký nhận **một bản sao** – để phân phối cho nhiều ứng dụng khác nhau. Trong RabbitMQ khác nhau ở chỗ nhiều consumer đọc **chung một queue** hay mỗi bên **một queue riêng** bind vào exchange. → T1 vs T4.

**2. Producer, Consumer, Message Channel trong demo là gì?** [Cả nhóm]
Producer: Academic. Consumer: Finance Worker (i); Finance, Notification, Analytics, Game (ii). Channel: queue `finance.work`, exchange `academic.events`, các queue `*.events`.

**3. Exchange, queue, binding, routing key là gì?** [Cả nhóm]
Producer gửi tới **exchange** kèm **routing key**; **binding** là quy tắc "exchange → queue nếu key khớp mẫu"; **queue** giữ thông điệp tới khi consumer lấy và ack.

**4. Vì sao kịch bản (ii) dùng exchange topic mà không dùng fanout?** [Đăng, Hùng]
Fanout chép cho mọi queue, không lọc được. Topic cho mỗi subscriber đăng ký theo mẫu: Finance `student.*`, Analytics `#`, Game `student.enrolled`. → T10: sự kiện hủy không tới Game.

**5. `*` và `#` khác nhau thế nào?** [Cả nhóm]
`*` khớp đúng một từ, `#` khớp không hoặc nhiều từ. `student.*` khớp `student.enrolled` nhưng không khớp `student.enrolled.late`; `#` khớp mọi thứ. → `internal/infra/rabbitmq/rabbitmq_test.go`.

**6. "Subscriber nhận sự kiện theo đăng ký của mình" được chứng minh ở đâu?** [Hùng]
T10: binding lấy từ broker (`rabbitmqctl list_bindings`), sau đó bảng `verify` cho cột Game "– (không đăng ký)" ở các sự kiện hủy, log Game không có `dropped`. Trên web: tab Topology.

**7. Event-driven integration giảm phụ thuộc ở những mặt nào, còn phụ thuộc gì?** [Đăng]
Giảm: không biết danh sách bên nhận, không cần bên nhận đang chạy, không biết địa chỉ bên nhận. Còn: **định dạng thông điệp** (hợp đồng) và **broker** (phụ thuộc mới). → Báo cáo mục 6.7.

**7b. Demo dùng những mẫu Enterprise Integration Patterns nào?** [Hùng, Đăng]
Point-to-Point Channel + Competing Consumers (kịch bản i), Publish-Subscribe Channel + Durable Subscriber + Selective Consumer (kịch bản ii), Guaranteed Delivery, Invalid Message / Dead Letter Channel, Idempotent Receiver, Transactional Outbox. → Báo cáo mục 2.10 (có cột ca kiểm thử chứng minh từng mẫu).


---

## B. Độ tin cậy

**8. Ack là gì? Vì sao ack thủ công và ack sau khi xử lý?** [Cả nhóm]
Ack là consumer báo broker "đã xử lý xong, xóa được". Ack sau khi xử lý xong thì nếu consumer chết giữa chừng, thông điệp chưa ack được giao lại cho consumer khác – không mất. → T2.

**9. Worker chết giữa chừng thì sao?** [Cả nhóm]
Kết nối đóng, thông điệp đang *Unacked* quay về queue, giao cho worker khác với cờ `redelivered`. Trên web: gói tin vàng ↻. → T2.

**10. "Cùng một thông điệp chỉ một worker xử lý" có luôn đúng không?** [Đăng]
Chỉ đúng **khi xử lý thành công**. Nếu worker xử lý xong nhưng chết trước khi ack, thông điệp được giao lại và có thể bị xử lý hai lần. RabbitMQ chỉ bảo đảm *at-least-once*. → T11a: nhật ký báo 6/6 nhưng CSDL có 2 hóa đơn cho một sự kiện.

**11. Chống xử lý trùng thế nào?** [Đăng]
Idempotent consumer: Finance ghi `event_id` vào bảng `processed_events` (khóa chính) **trong cùng transaction** với hóa đơn. Lần sau gặp `event_id` đã có thì bỏ qua và ack. → T11b, `internal/finance/sqlite/repository.go`.

**12. Sao không đánh dấu `event_id` trước rồi mới lập hóa đơn?** [Đăng]
Đánh dấu xong mà chết trước khi lập hóa đơn → lần giao lại bị bỏ qua → **mất** hóa đơn. Lập trước rồi đánh dấu sau → chết ở giữa → **trùng**. Phải cùng một transaction.

**13. Durable và persistent khác nhau thế nào?** [Hùng]
Durable: **định nghĩa** queue/exchange còn sau khi broker khởi động lại. Persistent (`delivery_mode=2`): **nội dung thông điệp** được ghi xuống đĩa. Cần cả hai thì thông điệp đang chờ mới còn. → T8.

**14. Publisher confirm để làm gì?** [Đăng]
Broker xác nhận đã nhận (và lưu) thông điệp; Academic chỉ đánh dấu "đã gửi" khi có xác nhận. Không có confirm thì thông điệp có thể mất trên đường mà producer không biết.

**15. Prefetch = 1 nghĩa là gì?** [Cả nhóm]
Broker giao cho mỗi worker tối đa 1 thông điệp chưa ack. Worker bận không bị dồn việc, worker rảnh nhận việc tiếp (fair dispatch). Đánh đổi: thông lượng thấp hơn prefetch lớn.

**16. Dead-letter queue dùng khi nào? Có bắt buộc không?** [Hùng]
Thông điệp sai hợp đồng thì thử lại vô ích → `nack(requeue=false)` → chuyển sang `academic.dead-letter` để người kiểm tra, không mất và không giao lại vô hạn. Đề 07 không bắt buộc DLQ; nhóm dùng để xử lý tình huống lỗi. → T3, header `x-death`.

**17. Lỗi tạm thời và lỗi không sửa được khác nhau thế nào trong code?** [Đăng]
Sai hợp đồng → DLQ ngay. Lỗi khi xử lý → lần đầu trả lại queue để thử lại; nếu đã là lần giao lại vẫn lỗi → DLQ. → `consumer.go`, hàm `process`.

**18. RabbitMQ khởi động lại thì sao?** [Cả nhóm]
Queue durable + message persistent nên thông điệp còn (T8); consumer tự kết nối lại sau vài giây, không phải bật lại tiến trình (T12).

**19. RabbitMQ ngừng hẳn thì sinh viên còn đăng ký được không?** [Đăng]
Được. Academic dùng **Transactional Outbox**: ghi lượt đăng ký và thông điệp vào CSDL của nó trong một transaction rồi trả 202; tiến trình Relay gửi lên broker, broker ngừng thì thử lại, sống lại thì gửi bù. → T13, `internal/academic/outbox.go`.

**20. Outbox có thể gửi trùng không?** [Đăng]
Có: Relay gửi xong nhưng chết trước khi đánh dấu → lần sau gửi lại. Vì vậy bên nhận phải idempotent – outbox và idempotent consumer đi cùng nhau.

**21. Thứ tự xử lý có được bảo đảm không?** [Đăng, Hùng]
Không, khi nhiều worker song song: T2 có `011` xong trước `010`. Relay thì gửi theo thứ tự ghi. Muốn thứ tự theo sinh viên phải phân queue theo khóa.

**22. Subscriber thêm sau có nhận được sự kiện cũ không?** [Cả nhóm]
Không. Exchange không lưu thông điệp, chỉ chép vào queue **đang tồn tại** lúc publish. → T6: cột Game "· (chưa tham gia)". Subscriber đã có queue mà tạm tắt thì không mất gì (T5). Muốn đọc lại lịch sử: Kafka hoặc RabbitMQ Streams.

---

## C. Thiết kế và công nghệ

**23. Thêm subscriber mới cần sửa gì?** [Cả nhóm]
Chỉ viết chương trình mới tự khai báo queue riêng và binding (chép `cmd/finance-sub`). Không sửa Academic. → T6, commit thêm Game không đổi file nào của Academic.

**24. Vì sao chọn RabbitMQ mà không chọn Kafka, Redis?** [Hùng]
RabbitMQ có sẵn queue, ack, persistence, DLQ, exchange topic – đủ cả hai mô hình bằng cấu hình. Redis Pub/Sub không lưu thông điệp, không ack. Kafka mạnh khi cần lưu và đọc lại luồng sự kiện lớn, vượt phạm vi demo. → Báo cáo 2.8.

**25. Go đã có goroutine/channel, sao còn cần RabbitMQ?** [Đăng]
Channel chỉ sống trong một tiến trình: tiến trình chết là mất, không ack, không phục vụ được ứng dụng khác. Đề yêu cầu tích hợp giữa các thành phần **độc lập**. → Báo cáo 2.9.

**26. Vì sao dùng Go mà không dùng NestJS?** [Đăng]
Thư viện `amqp091-go` dùng trực tiếp các khái niệm AMQP (exchange, binding, ack, prefetch) – đúng thứ cần trình bày. Mỗi service là một file chạy tĩnh, ít RAM khi chạy chung VPS.

**27. Vì sao mỗi ứng dụng một CSDL riêng, sao dùng SQLite?** [Đăng]
Mỗi ứng dụng sở hữu dữ liệu của mình, không đọc CSDL của nhau – chỉ trao đổi qua thông điệp. SQLite đủ transaction và khóa chính, không cần chạy thêm máy chủ CSDL. Đổi sang PostgreSQL chỉ cần cài đặt lại interface `Repository`/`Store`.

**28. Hợp đồng thông điệp gồm gì? Đổi hợp đồng thì sao?** [Đăng, Hùng]
`event_id`, `event_type`, `schema_version`, `student_id`, `course_id`, `credits`... Consumer bỏ qua trường lạ (tolerant reader) nên thêm trường không phá ai; đổi không tương thích thì tăng `schema_version`. → `internal/event/event.go`.


**28b. Vì sao giao diện là repo riêng, còn 9 chương trình Go lại chung một repo?** [Đăng, Đức]
Giao diện do Đức sở hữu, deploy độc lập (Vercel) và chỉ nói chuyện với backend qua HTTP (Dashboard API) – tách repo đúng theo ranh giới sở hữu và deploy. 9 chương trình Go là các tiến trình **riêng biệt khi chạy** (chỉ giao tiếp qua RabbitMQ – đó là điều đề yêu cầu), nhưng dùng chung hợp đồng thông điệp (`internal/event`) và tầng RabbitMQ (`internal/infra/rabbitmq`, `internal/transport/consumer`); tách 9 repo thì phải phát hành các gói này thành module có phiên bản – nặng mà không thêm gì cho bài. Khi mỗi service do một nhóm riêng phát triển và deploy độc lập thì mới nên tách repo (như các service của Backend_NRO).
---

## D. Trang web và kiểm thử

**29. Trang web lấy dữ liệu ở đâu? Có kết nối RabbitMQ không?** [Đức]
Không. Trình duyệt gọi Dashboard API (Go) qua SSE; Dashboard đọc file nhật ký của các ứng dụng và hỏi Management API của RabbitMQ. Tắt web không ảnh hưởng luồng tích hợp.

**30. Gói tin chạy trên sơ đồ có phải giả lập không?** [Đức]
Không. Mỗi gói tin ứng với một dòng nhật ký thật vừa được ghi (published, received, rejected...). Ready/Unacked/Consumer và binding lấy trực tiếp từ broker.

**31. Vì sao dùng Server-Sent Events thay WebSocket?** [Đức]
Dữ liệu chỉ đi một chiều server → trình duyệt; SSE đơn giản hơn và trình duyệt tự kết nối lại.

**32. `verify` kiểm tra gì? Sao không chỉ nhìn log?** [Hùng]
Kịch bản (i): mỗi sự kiện xử lý đúng một lần – đối chiếu cả nhật ký ack **và** số hóa đơn trong CSDL (T11a cho thấy chỉ nhìn ack là bị lừa). Kịch bản (ii): mỗi subscriber có đủ bản sao của **những sự kiện khớp binding** của nó.

**33. Chạy lại toàn bộ kiểm thử thế nào? Mất bao lâu?** [Hùng]
`scripts/e2e.sh` (≈ 3 phút) – dựng RabbitMQ sạch, chạy T1–T13, lưu vào `docs/evidence/`. Lần gần nhất: 14/14 đạt trên VPS.

**34. Thêm worker có luôn nhanh hơn không?** [Hùng]
Chỉ khi nút thắt ở consumer. T9: 1 worker 6,4 s, 3 worker 2,3 s; phần gửi và đối chiếu không giảm nên tăng tiếp sẽ lợi ít dần.
