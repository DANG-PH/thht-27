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
// Gửi TUẦN TỰ theo thứ tự ghi: thông điệp lỗi thì dừng lô, lần sau thử lại từ chính nó,
// nên thứ tự sự kiện được giữ nguyên.
type Relay struct {
	store Store
	pub   *rabbitmq.Publisher
	evlog *evidence.Log
	owner string        // tên tiến trình, dùng để thuê thông điệp trong outbox
	wake  chan struct{} // Sender báo "có thông điệp mới" để gửi ngay, không đợi tới lượt quét
}

const (
	relayBatch    = 50
	relayLease    = 30 * time.Second
	relayInterval = time.Second // quét định kỳ phòng khi bỏ lỡ tín hiệu wake
	maxBackoff    = 10 * time.Second
)

func NewRelay(store Store, pub *rabbitmq.Publisher, evlog *evidence.Log) *Relay {
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return &Relay{store: store, pub: pub, evlog: evlog, owner: "academic-" + hex.EncodeToString(b), wake: make(chan struct{}, 1)}
}

// Notify đánh thức relay (không chặn).
func (r *Relay) Notify() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Run chạy tới khi ctx kết thúc: gửi hết outbox, rồi chờ thông điệp mới.
// Broker ngừng thì thử lại với thời gian chờ tăng dần (1s, 2s, 4s… tối đa 10s).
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
func (r *Relay) flush(ctx context.Context) (int, error) {
	msgs, err := r.store.ClaimPending(ctx, r.owner, relayBatch, relayLease)
	if err != nil || len(msgs) == 0 {
		return 0, err
	}
	defer r.store.Release(context.Background(), r.owner) // trả lại phần chưa gửi nếu dừng giữa lô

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
