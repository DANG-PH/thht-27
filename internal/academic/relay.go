package academic

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"nmtht/chude07/internal/evidence"
	"nmtht/chude07/internal/infra/rabbitmq"
)

// Relay đọc outbox và publish lên RabbitMQ (mẫu Transactional Outbox – xem outbox.go).
//
// VỊ TRÍ TRONG LUỒNG:
//
//	HTTP POST /api/enroll → Sender.Send: ghi registrations + outbox (1 transaction) → trả 202 ngay
//	                                         │ Notify()
//	                                         ▼
//	                        Relay (goroutine chạy suốt): thuê dòng outbox → Publish (chờ broker xác nhận)
//	                                                     → MarkPublished → ghi log "published"
//
// Request của người dùng KHÔNG chờ RabbitMQ. Broker ngừng thì Relay thử lại, request vẫn nhanh và vẫn thành công.
//
// GỬI TUẦN TỰ theo thứ tự ghi: thông điệp lỗi thì dừng lô, lần sau thử lại từ chính nó,
// nên thứ tự sự kiện được giữ nguyên.
//
// GỬI ÍT NHẤT MỘT LẦN, KHÔNG PHẢI ĐÚNG MỘT LẦN: nếu chết sau khi broker nhận nhưng trước MarkPublished,
// lần sau gửi lại. Bên nhận phải chống trùng (Finance: processed_events, xem finance/sqlite).
type Relay struct {
	store Store
	pub   *rabbitmq.Publisher
	evlog *evidence.Log

	// owner: tên duy nhất của relay này ("academic-" + 4 byte ngẫu nhiên), ghi vào lease_owner khi thuê
	// dòng outbox. Hai tiến trình Academic chạy cùng lúc có owner khác nhau nên không gửi trùng dòng.
	owner string

	// wake: Sender báo "có thông điệp mới" để gửi ngay, không đợi tới lượt quét định kỳ.
	// Kênh có bộ đệm 1: báo nhiều lần liền nhau chỉ cần đánh thức một lần (xem Notify).
	wake chan struct{}
}

const (
	// relayBatch: mỗi lần thuê tối đa 50 dòng. Đủ lớn để "Gửi 12 lượt" đi trong một lô,
	// đủ nhỏ để một lô lỗi không giữ quá nhiều dòng.
	relayBatch = 50
	// relayLease: thời hạn thuê. Relay chết giữa chừng thì sau 30 giây relay khác lấy lại được.
	relayLease = 30 * time.Second
	// relayInterval: quét định kỳ phòng khi bỏ lỡ tín hiệu wake (vd dòng do tiến trình khác ghi).
	relayInterval = time.Second
	// maxBackoff: broker ngừng thì chờ 1, 2, 4, 8 rồi 10 giây giữa các lần thử – không dồn dập gọi broker.
	maxBackoff = 10 * time.Second
)

// NewRelay tạo relay với owner ngẫu nhiên. Publisher kết nối lười: chưa nối RabbitMQ cho tới lần gửi đầu,
// nên Academic khởi động được cả khi broker chưa chạy.
func NewRelay(store Store, pub *rabbitmq.Publisher, evlog *evidence.Log) *Relay {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return &Relay{store: store, pub: pub, evlog: evlog, owner: "academic-" + hex.EncodeToString(b), wake: make(chan struct{}, 1)}
}

// Notify đánh thức relay (không chặn).
//
// select có default: kênh đã có tín hiệu chờ (relay chưa kịp đọc) thì bỏ qua, không chặn Sender.
// Một tín hiệu là đủ vì mỗi lần thức dậy relay gửi HẾT các dòng đang chờ, không phải một dòng.
func (r *Relay) Notify() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Run chạy tới khi ctx kết thúc: gửi hết outbox, rồi chờ thông điệp mới.
// Broker ngừng thì thử lại với thời gian chờ tăng dần (1s, 2s, 4s… tối đa 10s).
//
// MỖI VÒNG:
//  1. flush: gửi một lô.
//  2. Lô đầy (50) và không lỗi → còn hàng, gửi lô tiếp NGAY (không nghỉ).
//  3. Lỗi → log số dòng còn chờ, chờ backoff (tăng gấp đôi, tối đa 10s).
//     Gửi được lại → backoff về 1s.
//  4. Hết hàng → chờ tới khi: ctx hủy (dừng), có Notify (thông điệp mới), hoặc hết relayInterval (quét lại).
func (r *Relay) Run(ctx context.Context) {
	backoff := time.Second
	for {
		sent, err := r.flush(ctx)
		if err == nil && sent == relayBatch {
			continue // còn hàng: gửi lô tiếp ngay, không nghỉ
		}
		wait := relayInterval
		if err != nil {
			pending, _ := r.store.CountPending(ctx)
			log.Printf("outbox: chưa gửi được (%v) – %d sự kiện chờ, thử lại sau %s", err, pending, backoff)
			wait = backoff
			backoff = min(backoff*2, maxBackoff)
		} else {
			backoff = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		case <-time.After(wait):
		}
	}
}

// Drain gửi tới khi outbox trống (dùng ở chế độ dòng lệnh: gửi xong rồi thoát).
func (r *Relay) Drain(ctx context.Context) error {
	backoff := time.Second
	for {
		_, err := r.flush(ctx)
		if err == nil {
			n, err := r.store.CountPending(ctx)
			if err != nil {
				return err
			}
			if n == 0 {
				return nil
			}
			continue
		}
		pending, _ := r.store.CountPending(ctx)
		log.Printf("outbox: chưa gửi được (%v) – %d sự kiện chờ, thử lại sau %s (Ctrl+C để dừng, sự kiện vẫn nằm trong outbox)",
			err, pending, backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

// flush gửi một lô thông điệp đang chờ, trả về số thông điệp đã gửi.
// Dừng và trả lỗi ở thông điệp đầu tiên gửi không được (giữ đúng thứ tự).
//
// VỚI MỖI DÒNG, THEO THỨ TỰ id:
//  1. Khai báo nơi nhận (một lần cho mỗi kịch bản trong lô): queue finance.work hoặc exchange academic.events.
//     Khai báo là idempotent nên gọi lại không sao; nhờ vậy Academic gửi được cả khi worker chưa từng chạy.
//  2. Publish và CHỜ broker xác nhận (publisher confirm, xem rabbitmq.Publisher.Publish).
//  3. MarkPublished, ghi log "published" (dòng nhật ký này tạo ra hình chạy Academic → RabbitMQ trên web).
//
// Lỗi ở bước 1 hoặc 2 → MarkFailed (attempts+1) và DỪNG LÔ. Nếu bỏ qua dòng lỗi để gửi dòng sau,
// sự kiện sau sẽ tới trước sự kiện trước.
func (r *Relay) flush(ctx context.Context) (int, error) {
	msgs, err := r.store.ClaimPending(ctx, r.owner, relayBatch, relayLease)
	if err != nil || len(msgs) == 0 {
		return 0, err
	}
	// Trả lại phần chưa gửi nếu dừng giữa lô (không phải đợi 30 giây hết lease).
	// context.Background(): vẫn trả lease kể cả khi ctx của Run vừa bị hủy (đang tắt tiến trình).
	defer r.store.Release(context.Background(), r.owner)

	// declared: kịch bản nào đã khai báo nơi nhận trong lô này (work / pubsub).
	declared := map[string]bool{}
	sent := 0
	for _, m := range msgs {
		if !declared[m.Mode] {
			if err := r.pub.Do(declareFor(m.Mode)); err != nil {
				_ = r.store.MarkFailed(ctx, m.ID, err.Error())
				return sent, err
			}
			declared[m.Mode] = true
		}
		if err := r.pub.Publish(ctx, m.Exchange, m.RoutingKey, m.EventType, m.EventID, m.Body); err != nil {
			_ = r.store.MarkFailed(ctx, m.ID, err.Error())
			return sent, fmt.Errorf("gửi %s: %w", m.EventID, err)
		}
		if err := r.store.MarkPublished(ctx, m.ID); err != nil {
			// Đã gửi nhưng không đánh dấu được: lần sau sẽ gửi lại (trùng) – phía nhận idempotent.
			return sent, fmt.Errorf("đánh dấu %s đã gửi: %w", m.EventID, err)
		}
		sent++
		r.evlog.Write(evidence.Record{
			Service: "academic", Instance: "academic", Scenario: m.Mode, Status: evidence.Published,
			EventID: m.EventID, EventType: m.EventType, StudentID: m.StudentID, CourseID: m.CourseID, Note: m.Note,
		})
		late := ""
		if m.Attempts > 0 {
			late = fmt.Sprintf(" (gửi bù sau %d lần thử)", m.Attempts)
		}
		log.Printf("↑ %s  %s  SV %s  %s – broker đã xác nhận%s", m.EventID, m.EventType, m.StudentID, m.CourseID, late)
	}
	return sent, nil
}

// declareFor: khai báo nơi nhận trước khi gửi.
//   - work:   queue finance.work – worker chưa bật thì thông điệp vẫn nằm chờ trong queue;
//   - pubsub: chỉ exchange – queue của từng subscriber do subscriber tự tạo.
func declareFor(mode string) func(ch *amqp.Channel) error {
	if mode == evidence.ScenarioWork {
		return func(ch *amqp.Channel) error { return rabbitmq.DeclareQueue(ch, rabbitmq.WorkQueue) }
	}
	return rabbitmq.DeclareEventsExchange
}
