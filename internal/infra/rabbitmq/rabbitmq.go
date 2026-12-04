// Package rabbitmq là lớp hạ tầng (infra) nói chuyện với RabbitMQ: kết nối, khai báo topology
// (exchange, queue, binding), publish có xác nhận và quy tắc so khớp routing key.
//
// Mọi khai báo queue/exchange đi qua package này để tham số luôn GIỐNG HỆT nhau ở mọi service.
// Nghiệp vụ (Academic, Finance...) không import thư viện amqp trực tiếp.
//
// TOPOLOGY CỦA DỰ ÁN (ai khai báo cũng ra cùng một kết quả):
//
//	(i)  Academic ──(default exchange, key "finance.work")──► queue finance.work ──► W1 | W2 | W3 (mỗi tin một worker)
//
//	(ii) Academic ──► exchange academic.events (topic) ──┬─ "student.*"        ──► finance.events      ──► Finance
//	                    key = loại sự kiện               ├─ "student.*"        ──► notification.events ──► Notification
//	                    (student.enrolled | dropped)     ├─ "#"                ──► analytics.events    ──► Analytics
//	                                                     └─ "student.enrolled" ──► audit.events         ──► Game
//
//	Mọi queue nghiệp vụ: x-dead-letter-exchange = academic.dlx (fanout) ──► queue academic.dead-letter
//
// SO VỚI game-service-go (internal/infra/bus): bên đó Redis/NATS Pub/Sub không lưu tin, subscriber tắt là mất;
// ở đây mỗi subscriber có queue RIÊNG, durable, nên tắt rồi bật lại vẫn nhận đủ (T5).
package rabbitmq

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const (
	// Kịch bản (i) – Message Queue (Point-to-Point Channel):
	// Academic gửi thẳng vào MỘT queue, nhiều Finance Worker cùng đọc, mỗi thông điệp chỉ tới một worker.
	WorkQueue = "finance.work"

	// Kịch bản (ii) – Publish/Subscribe:
	// Academic publish lên exchange; mỗi subscriber có queue RIÊNG bind vào exchange và nhận một bản sao.
	EventsExchange = "academic.events"

	// Dead-letter: thông điệp bị từ chối (sai hợp đồng, lỗi lặp lại) được RabbitMQ chuyển về đây,
	// không mất mà nằm chờ người kiểm tra.
	DeadLetterExchange = "academic.dlx"
	DeadLetterQueue    = "academic.dead-letter"
)

// Dial kết nối có thử lại, vì container RabbitMQ cần vài giây sau khi khởi động mới nhận kết nối.
//
// Thử tối đa 15 lần, mỗi lần cách 2 giây (khoảng 30 giây). Dùng cho LẦN KẾT NỐI ĐẦU của consumer:
// pm2 / start-all.sh bật mọi tiến trình cùng lúc với container, không có Dial này thì worker chết ngay
// vì broker chưa sẵn sàng. Các lần kết nối lại sau đó do vòng lặp consumer.Run lo (có backoff riêng).
// Hủy ctx (Ctrl+C) thì dừng chờ ngay.
func Dial(ctx context.Context, url string) (*amqp.Connection, error) {
	const maxAttempts = 15
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		conn, err := amqp.Dial(url)
		if err == nil {
			return conn, nil
		}
		lastErr = err
		log.Printf("chưa kết nối được RabbitMQ (lần %d/%d): %v", attempt, maxAttempts, err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return nil, fmt.Errorf("không kết nối được RabbitMQ: %w", lastErr)
}

// queueArgs: mọi queue nghiệp vụ đều trỏ dead-letter về academic.dlx.
// Tham số này phải GIỐNG HỆT ở mọi nơi khai báo cùng một queue,
// nếu khác RabbitMQ trả lỗi PRECONDITION_FAILED, nên chỉ khai báo qua các hàm trong file này.
func queueArgs() amqp.Table {
	return amqp.Table{"x-dead-letter-exchange": DeadLetterExchange}
}

func declareDeadLetter(ch *amqp.Channel) error {
	// durable=true: exchange/queue còn tồn tại sau khi RabbitMQ khởi động lại.
	if err := ch.ExchangeDeclare(DeadLetterExchange, amqp.ExchangeFanout, true, false, false, false, nil); err != nil {
		return fmt.Errorf("khai báo exchange %s: %w", DeadLetterExchange, err)
	}
	if _, err := ch.QueueDeclare(DeadLetterQueue, true, false, false, false, nil); err != nil {
		return fmt.Errorf("khai báo queue %s: %w", DeadLetterQueue, err)
	}
	if err := ch.QueueBind(DeadLetterQueue, "", DeadLetterExchange, false, nil); err != nil {
		return fmt.Errorf("bind %s: %w", DeadLetterQueue, err)
	}
	return nil
}

// DeclareQueue khai báo một queue bền (durable) có dead-letter.
// Khai báo là idempotent: Academic và Finance Worker đều gọi, bên nào chạy trước cũng được,
// và thông điệp gửi trước khi worker bật vẫn nằm chờ trong queue.
func DeclareQueue(ch *amqp.Channel, name string) error {
	if err := declareDeadLetter(ch); err != nil {
		return err
	}
	if _, err := ch.QueueDeclare(name, true, false, false, false, queueArgs()); err != nil {
		return fmt.Errorf("khai báo queue %s: %w", name, err)
	}
	return nil
}

// DeclareEventsExchange khai báo exchange kiểu topic của kịch bản (ii).
// Academic chỉ biết exchange này, KHÔNG biết có những subscriber nào phía sau.
func DeclareEventsExchange(ch *amqp.Channel) error {
	if err := ch.ExchangeDeclare(EventsExchange, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
		return fmt.Errorf("khai báo exchange %s: %w", EventsExchange, err)
	}
	return nil
}

// QueueExists hỏi broker xem queue đã tồn tại chưa (khai báo bị động – passive).
// Khai báo bị động thất bại sẽ đóng channel, nên dùng một channel tạm riêng.
func QueueExists(conn *amqp.Connection, name string) (bool, error) {
	ch, err := conn.Channel()
	if err != nil {
		return false, fmt.Errorf("mở channel: %w", err)
	}
	defer ch.Close()
	if _, err := ch.QueueDeclarePassive(name, true, false, false, false, queueArgs()); err != nil {
		var amqpErr *amqp.Error
		if errors.As(err, &amqpErr) && amqpErr.Code == amqp.NotFound {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// DeclareSubscription: subscriber TỰ tạo queue riêng và TỰ đăng ký (bind) vào exchange.
// Vì vậy thêm một subscriber mới chỉ cần một service mới gọi hàm này; code publisher không đổi.
//
// bindingKey là MẪU theo kiểu exchange topic: "student.enrolled", "student.*", "#".
func DeclareSubscription(ch *amqp.Channel, queue, bindingKey string) error {
	if err := DeclareEventsExchange(ch); err != nil {
		return err
	}
	if err := DeclareQueue(ch, queue); err != nil {
		return err
	}
	if err := ch.QueueBind(queue, bindingKey, EventsExchange, false, nil); err != nil {
		return fmt.Errorf("bind %s ← %s (%s): %w", queue, EventsExchange, bindingKey, err)
	}
	return nil
}

// TopicMatch cho biết routing key có khớp mẫu binding của exchange topic hay không,
// theo đúng quy tắc của RabbitMQ: các từ cách nhau bởi dấu chấm,
// "*" khớp ĐÚNG MỘT từ, "#" khớp KHÔNG hoặc NHIỀU từ.
//
// Broker tự làm việc này khi định tuyến; hàm ở đây để cmd/verify biết subscriber nào
// LẼ RA phải nhận một sự kiện, và để giải thích quy tắc bằng kiểm thử đơn vị.
func TopicMatch(pattern, routingKey string) bool {
	return matchWords(strings.Split(pattern, "."), strings.Split(routingKey, "."))
}

func matchWords(p, k []string) bool {
	if len(p) == 0 {
		return len(k) == 0
	}
	switch p[0] {
	case "#":
		for i := 0; i <= len(k); i++ {
			if matchWords(p[1:], k[i:]) {
				return true
			}
		}
		return false
	case "*":
		return len(k) > 0 && matchWords(p[1:], k[1:])
	default:
		return len(k) > 0 && p[0] == k[0] && matchWords(p[1:], k[1:])
	}
}

// Publisher gửi thông điệp, chờ broker xác nhận (publisher confirm) và TỰ KẾT NỐI LẠI
// khi kết nối tới RabbitMQ bị đứt (ví dụ broker khởi động lại).
//
// KẾT NỐI LƯỜI: NewPublisher chưa nối gì; lần Do / Publish đầu tiên mới Dial (channelLocked).
// Nhờ vậy Academic khởi động được cả khi RabbitMQ chưa chạy – đăng ký vẫn vào outbox, relay gửi sau.
type Publisher struct {
	url string

	// mu: bảo vệ conn/ch. Relay gửi tuần tự nên thường chỉ một goroutine dùng, nhưng giữ khóa để
	// "kiểm tra channel còn sống → mở lại nếu đã đóng" không bị hai goroutine làm cùng lúc.
	mu sync.Mutex

	// conn, ch: một connection, một channel dùng cho mọi lần gửi. Channel ở chế độ confirm
	// (ch.Confirm) nên mỗi thông điệp đều được broker báo đã nhận.
	conn *amqp.Connection
	ch   *amqp.Channel
}

// NewPublisher không kết nối ngay: kết nối được mở lười ở lần gửi đầu tiên (channelLocked),
// nên Academic khởi động được cả khi RabbitMQ chưa chạy.
func NewPublisher(url string) *Publisher { return &Publisher{url: url} }

// channelLocked trả về channel còn sống; nếu kết nối hoặc channel đã đóng thì mở lại (thử một lần).
func (p *Publisher) channelLocked() (*amqp.Channel, error) {
	if p.ch != nil && !p.ch.IsClosed() {
		return p.ch, nil
	}
	if p.conn == nil || p.conn.IsClosed() {
		conn, err := amqp.Dial(p.url)
		if err != nil {
			return nil, fmt.Errorf("không kết nối được RabbitMQ: %w", err)
		}
		if p.conn != nil {
			log.Printf("đã kết nối lại RabbitMQ")
		}
		p.conn = conn
	}
	ch, err := p.conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("mở channel: %w", err)
	}
	// Bật chế độ confirm: broker báo ack/nack cho từng thông điệp publisher gửi lên.
	if err := ch.Confirm(false); err != nil {
		return nil, fmt.Errorf("bật publisher confirm: %w", err)
	}
	p.ch = ch
	return ch, nil
}

// Do chạy fn trên channel của publisher. Nếu lỗi vì kết nối/channel đã đóng
// thì mở lại và thử thêm MỘT lần.
func (p *Publisher) Do(fn func(ch *amqp.Channel) error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for attempt := 1; ; attempt++ {
		ch, err := p.channelLocked()
		if err != nil {
			return err
		}
		err = fn(ch)
		if err == nil || attempt == 2 || !(errors.Is(err, amqp.ErrClosed) || ch.IsClosed()) {
			return err
		}
		log.Printf("kết nối tới RabbitMQ đã đóng (%v) – mở lại và thử lại", err)
	}
}

// Publish gửi một thông điệp bền và CHỜ broker xác nhận đã nhận.
//
//   - exchange = "" (default exchange): routingKey là tên queue đích – dùng cho kịch bản (i).
//   - exchange = academic.events: routingKey là tên sự kiện – dùng cho kịch bản (ii).
//
// Lưu ý: nếu kết nối đứt SAU khi broker đã nhận nhưng TRƯỚC khi kịp gửi xác nhận, lần thử lại
// sẽ gửi trùng. Đó là lý do consumer cần chống xử lý trùng theo event_id (idempotent).
func (p *Publisher) Publish(ctx context.Context, exchange, routingKey, msgType, messageID string, body []byte) error {
	return p.Do(func(ch *amqp.Channel) error {
		dc, err := ch.PublishWithDeferredConfirmWithContext(ctx, exchange, routingKey, false, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent, // ghi xuống đĩa: còn nguyên nếu broker khởi động lại
			MessageId:    messageID,       // consumer đọc được ID kể cả khi body hỏng
			Type:         msgType,
			Timestamp:    time.Now(),
			AppId:        "academic",
			Body:         body,
		})
		if err != nil {
			return err
		}
		if !dc.Wait() {
			if ch.IsClosed() {
				return fmt.Errorf("broker không xác nhận thông điệp %s: %w", messageID, amqp.ErrClosed)
			}
			return fmt.Errorf("broker không xác nhận thông điệp %s", messageID)
		}
		return nil
	})
}

// Close đóng kết nối của publisher.
func (p *Publisher) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conn != nil {
		_ = p.conn.Close()
	}
}
