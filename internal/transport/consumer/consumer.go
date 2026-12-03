// Package consumer là lớp TRANSPORT phía nhận: biến thông điệp AMQP thành lời gọi nghiệp vụ.
//
// Vai trò giống internal/transport/grpc trong một service gRPC: nghiệp vụ (Finance, Notification...)
// chỉ viết một hàm Handler nhận event.Event; mọi chi tiết RabbitMQ – kết nối (kể cả tự kết nối lại),
// khai báo queue, prefetch, ack/nack, dead-letter và ghi bằng chứng – nằm ở đây.
//
// Đây là file quan trọng nhất để trả lời câu hỏi "khi nào thông điệp bị xóa khỏi queue?":
// chỉ khi Handler trả về nil (hoặc ErrDuplicate) thì mới ack.
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"nmtht/chude07/internal/event"
	"nmtht/chude07/internal/evidence"
	"nmtht/chude07/internal/infra/rabbitmq"
)

// Handler xử lý một sự kiện.
//
//   - trả về nil                    → xử lý xong, thông điệp được ack;
//   - trả về lỗi bọc ErrDuplicate   → sự kiện đã được xử lý từ trước (nhận trùng), bỏ qua và ack;
//   - trả về lỗi khác               → thử lại một lần, lỗi lặp lại thì chuyển dead-letter.
type Handler func(ev event.Event) error

// ErrDuplicate: handler bọc lỗi này (fmt.Errorf("%w: ...", consumer.ErrDuplicate)) khi phát hiện
// sự kiện đã được xử lý trước đó – mẫu Idempotent Receiver.
var ErrDuplicate = errors.New("sự kiện đã được xử lý trước đó")

type Options struct {
	URL    string // địa chỉ RabbitMQ (config.AMQPURL)
	LogDir string // thư mục nhật ký bằng chứng (config.LogDir)

	Service  string // tên ứng dụng, vd "finance-worker", "notification"
	Instance string // tên tiến trình, vd "W1"; để trống = Service
	Queue    string // queue sẽ đọc

	// BindingKey để trống  → kịch bản (i): đọc chung một queue với các worker khác.
	// BindingKey có giá trị → kịch bản (ii): tạo queue riêng và bind vào exchange academic.events
	// theo MẪU này, vd "student.enrolled", "student.*", "#".
	BindingKey string

	// Prefetch: số thông điệp tối đa broker giao cho tiến trình này mà chưa được ack. Mặc định 1.
	Prefetch int
}

// Run chặn cho đến khi ctx kết thúc (main hủy ctx khi nhận Ctrl+C / SIGTERM).
// Mất kết nối tới RabbitMQ thì tự kết nối lại, chờ tăng dần 1s, 2s, 4s… tối đa 10s giữa các lần thử.
//
// MÔ HÌNH KẾT NỐI LẠI:
//
//	for {
//	    session()            // kết nối → khai báo queue → consume → xử lý tới khi kết nối đứt
//	    nếu ctx đã hủy       → dừng êm (return nil)
//	    nếu lỗi cấu hình     → dừng hẳn (thử lại cũng vô ích, để người vận hành thấy ngay)
//	    còn lại              → chờ backoff rồi thử phiên mới
//	}
//
// Mỗi phiên KHAI BÁO LẠI queue / binding: broker khởi động lại mà mất topology (không durable) thì
// phiên mới tự dựng lại. T12 trình diễn: restart RabbitMQ, worker in "ĐÃ KẾT NỐI LẠI" và xử lý tiếp
// mà không cần khởi động lại tiến trình.
//
// SO VỚI ĐỂ pm2 KHỞI ĐỘNG LẠI TIẾN TRÌNH: cũng chạy được, nhưng mất thời gian khởi động và log khó
// đọc hơn; tự kết nối lại trong tiến trình thì giữ nguyên trạng thái (đếm, log) và nhanh hơn.
func Run(ctx context.Context, opts Options, handle Handler) error {
	if opts.URL == "" || opts.LogDir == "" || opts.Service == "" || opts.Queue == "" {
		return errors.New("consumer: thiếu URL, LogDir, Service hoặc Queue")
	}
	if opts.Instance == "" {
		opts.Instance = opts.Service
	}
	if opts.Prefetch <= 0 {
		opts.Prefetch = 1
	}
	scenario := evidence.ScenarioWork
	if opts.BindingKey != "" {
		scenario = evidence.ScenarioPubSub
	}

	log.SetFlags(log.Ltime | log.Lmicroseconds)
	log.SetPrefix(fmt.Sprintf("[%s] ", opts.Instance))

	logName := opts.Service
	if opts.Instance != opts.Service {
		logName += "-" + opts.Instance
	}
	evlog, err := evidence.Open(opts.LogDir, logName)
	if err != nil {
		return err
	}
	defer evlog.Close()

	w := &worker{opts: opts, scenario: scenario, handle: handle, evlog: evlog}
	const maxBackoff = 10 * time.Second
	backoff := time.Second
	for session := 1; ; session++ {
		started, err := w.session(ctx, session == 1)
		if ctx.Err() != nil {
			log.Printf("dừng consumer")
			return nil
		}
		var amqpErr *amqp.Error
		if errors.As(err, &amqpErr) && isFatal(amqpErr) {
			return err // sai mật khẩu, khai báo queue trái tham số...: thử lại cũng vô ích
		}
		if started {
			backoff = time.Second
		}
		log.Printf("mất kết nối tới RabbitMQ (%v) – thử kết nối lại sau %s", err, backoff)
		select {
		case <-ctx.Done():
			log.Printf("dừng consumer")
			return nil
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// isFatal: lỗi cấu hình, không phải lỗi mạng tạm thời.
func isFatal(e *amqp.Error) bool {
	return e.Code == amqp.AccessRefused || e.Code == amqp.PreconditionFailed || e.Code == amqp.NotAllowed
}

// worker: trạng thái dùng chung giữa các phiên kết nối của một tiến trình consumer.
type worker struct {
	// opts: cấu hình do main truyền vào (queue, binding, prefetch...), không đổi suốt đời tiến trình.
	opts Options
	// scenario: "work" (đọc chung finance.work) hoặc "pubsub" (queue riêng bind vào exchange),
	// suy ra từ opts.BindingKey; ghi vào mọi dòng nhật ký để web và verify tách hai kịch bản.
	scenario string
	// handle: nghiệp vụ (lập hóa đơn, gửi thư...). Tầng này không biết handle làm gì, chỉ nhìn lỗi trả về.
	handle Handler
	// evlog: file nhật ký bằng chứng logs/<service>[-<instance>].jsonl – nguồn dữ liệu của web và verify.
	evlog *evidence.Log
}

// session: kết nối, khai báo topology, nhận thông điệp tới khi mất kết nối hoặc ctx kết thúc.
// started = true nếu đã kết nối và bắt đầu nhận được (để đặt lại thời gian chờ kết nối lại).
//
// CÁC BƯỚC CỦA MỘT PHIÊN:
//  1. Kết nối (lần đầu thử nhiều lần vì container RabbitMQ cần vài giây mới nhận kết nối).
//  2. (ii) Hỏi queue riêng đã có chưa – chưa có nghĩa là subscriber tham gia lần đầu.
//  3. Khai báo queue (i) hoặc exchange + queue riêng + binding (ii). Khai báo là idempotent.
//  4. Prefetch = 1 (fair dispatch).
//  5. Consume với ack THỦ CÔNG.
//  6. Ghi bản ghi "subscribed" (kèm binding) – web và verify biết subscriber này nhận loại sự kiện nào, từ lúc nào.
//  7. Vòng lặp: mỗi thông điệp → process(); kênh đóng (mất kết nối) → kết thúc phiên.
func (w *worker) session(ctx context.Context, first bool) (started bool, err error) {
	var conn *amqp.Connection
	if first {
		conn, err = rabbitmq.Dial(ctx, w.opts.URL) // lần đầu: chờ RabbitMQ khởi động (thử nhiều lần)
	} else {
		conn, err = amqp.Dial(w.opts.URL)
	}
	if err != nil {
		return false, err
	}
	defer conn.Close()

	// Queue riêng đã có chưa? Chưa có nghĩa là subscriber này tham gia LẦN ĐẦU:
	// nó chỉ nhận được các sự kiện phát ra từ bây giờ (exchange không lưu sự kiện cũ).
	newQueue := false
	if w.scenario == evidence.ScenarioPubSub {
		exists, err := rabbitmq.QueueExists(conn, w.opts.Queue)
		if err != nil {
			return false, err
		}
		newQueue = !exists
	}

	ch, err := conn.Channel()
	if err != nil {
		return false, fmt.Errorf("mở channel: %w", err)
	}
	if w.scenario == evidence.ScenarioWork {
		err = rabbitmq.DeclareQueue(ch, w.opts.Queue)
	} else {
		err = rabbitmq.DeclareSubscription(ch, w.opts.Queue, w.opts.BindingKey)
	}
	if err != nil {
		return false, err
	}

	// Prefetch = 1: broker chỉ giao thông điệp tiếp theo khi tiến trình đã ack thông điệp trước.
	// Worker bận không bị dồn việc, worker rảnh nhận việc tiếp (fair dispatch).
	if err := ch.Qos(w.opts.Prefetch, 0, false); err != nil {
		return false, fmt.Errorf("đặt prefetch: %w", err)
	}

	// autoAck = false: thông điệp ở trạng thái "Unacked" cho tới khi tiến trình gửi ack.
	// Nếu tiến trình chết trước khi ack, broker giao lại thông điệp cho consumer khác (Redelivered = true).
	msgs, err := ch.Consume(w.opts.Queue, w.opts.Instance, false, false, false, false, nil)
	if err != nil {
		return false, fmt.Errorf("đăng ký consume %s: %w", w.opts.Queue, err)
	}

	verb := "sẵn sàng"
	if !first {
		verb = "ĐÃ KẾT NỐI LẠI"
	}
	if w.scenario == evidence.ScenarioWork {
		log.Printf("%s – đọc chung queue %q, prefetch=%d, ack thủ công (Ctrl+C để dừng)", verb, w.opts.Queue, w.opts.Prefetch)
	} else {
		created := ""
		if newQueue {
			created = " [queue mới tạo: chỉ nhận sự kiện phát từ bây giờ]"
		}
		log.Printf("%s – queue riêng %q ← exchange %q, binding %q, ack thủ công%s",
			verb, w.opts.Queue, rabbitmq.EventsExchange, w.opts.BindingKey, created)
	}
	w.evlog.Write(evidence.Record{
		Service: w.opts.Service, Instance: w.opts.Instance, Scenario: w.scenario, Queue: w.opts.Queue,
		Status: evidence.Subscribed, Binding: w.opts.BindingKey, NewQueue: newQueue,
	})

	for {
		select {
		case <-ctx.Done():
			return true, nil
		case d, ok := <-msgs:
			if !ok {
				return true, errors.New("kênh nhận bị đóng")
			}
			w.process(d)
		}
	}
}

// process xử lý MỘT thông điệp và quyết định ack hay nack. Đây là chỗ trả lời câu
// "khi nào thông điệp bị xóa khỏi queue?".
//
// 5 NHÁNH:
//
//	nhánh   khi nào                                   lệnh AMQP               kết quả                    ca kiểm thử
//	①       body sai hợp đồng (Decode lỗi)            Nack(requeue=false)     → dead-letter queue        T3
//	②       handler trả nil                           Ack                     broker xóa thông điệp      T1, T4…
//	③       handler báo ErrDuplicate (đã xử lý)       Ack                     không làm lại nghiệp vụ    T11b
//	④       handler lỗi, Redelivered = false          Nack(requeue=true)      về lại queue, thử 1 lần    –
//	⑤       handler lỗi, Redelivered = true           Nack(requeue=false)     → dead-letter queue        –
//
// MỌI NHÁNH ĐỀU GHI NHẬT KÝ (received / processed / duplicate / rejected / requeued / dead-lettered):
// web vẽ hình chạy và verify đối chiếu đều dựa trên các dòng này.
//
// HẠN CHẾ: ④/⑤ dùng cờ Redelivered làm bộ đếm thử lại. Cờ này cũng bật khi thông điệp được giao lại vì
// worker TRƯỚC chết (không phải vì lỗi), nên trường hợp đó lỗi lần đầu là vào dead-letter luôn.
// Cách chính xác hơn: đếm số lần thử bằng header riêng, hoặc dùng retry queue có TTL.
func (w *worker) process(d amqp.Delivery) {
	ev, decodeErr := event.Decode(d.Body)
	// Mã sự kiện: ưu tiên thuộc tính message_id của AMQP (Academic luôn đặt), vì body hỏng thì
	// không đọc được event_id trong body – vẫn cần mã để ghi nhật ký thông điệp bị từ chối.
	id := d.MessageId
	if id == "" {
		id = ev.EventID
	}
	if id == "" {
		id = "(không có id)"
	}
	mark := ""
	if d.Redelivered {
		mark = " [GIAO LẠI]"
	}
	record := func(s evidence.Status, note string) {
		w.evlog.Write(evidence.Record{
			Service: w.opts.Service, Instance: w.opts.Instance, Scenario: w.scenario, Queue: w.opts.Queue,
			EventID: id, EventType: ev.EventType, Status: s, Redelivered: d.Redelivered, Note: note,
			StudentID: ev.StudentID, CourseID: ev.CourseID,
		})
	}

	// 1. Sai hợp đồng: thử lại cũng vô ích → nack, requeue=false → RabbitMQ chuyển sang dead-letter queue.
	if decodeErr != nil {
		log.Printf("✗ từ chối %s%s: %v → %s", id, mark, decodeErr, rabbitmq.DeadLetterQueue)
		record(evidence.Rejected, decodeErr.Error())
		if err := d.Nack(false, false); err != nil {
			log.Printf("nack lỗi: %v", err)
		}
		return
	}

	log.Printf("→ nhận %s%s: %s, SV %s, học phần %s", id, mark, ev.EventType, ev.StudentID, ev.CourseID)
	record(evidence.Received, "")

	err := w.handle(ev)
	switch {
	case err == nil:
		// 2. Thành công: ack để broker xóa thông điệp khỏi queue.
		if err := d.Ack(false); err != nil {
			log.Printf("ack thất bại %s: %v (broker sẽ giao lại)", id, err)
			return
		}
		record(evidence.Processed, "")
		log.Printf("✓ xong %s (đã ack)", id)

	case errors.Is(err, ErrDuplicate):
		// 3. Nhận trùng (vd tiến trình trước đã xử lý xong nhưng chết trước khi ack):
		//    không làm lại nghiệp vụ, chỉ ack để broker xóa thông điệp.
		if err := d.Ack(false); err != nil {
			log.Printf("ack thất bại %s: %v", id, err)
			return
		}
		record(evidence.Duplicate, err.Error())
		log.Printf("≡ bỏ qua %s – %v (đã ack)", id, err)

	case !d.Redelivered:
		// 4. Lỗi khi xử lý, lần đầu: trả lại queue để thử lại.
		log.Printf("! lỗi xử lý %s: %v → trả lại queue để thử lại", id, err)
		record(evidence.Requeued, err.Error())
		_ = d.Nack(false, true)

	default:
		// 5. Lỗi lặp lại ở lần giao lại: chuyển dead-letter, tránh thông điệp lỗi bị giao đi giao lại mãi.
		log.Printf("✗ lỗi lặp lại %s: %v → %s", id, err, rabbitmq.DeadLetterQueue)
		record(evidence.DeadLettered, err.Error())
		_ = d.Nack(false, false)
	}
}
