package academic

import (
	"context"
	"time"
)

// TRANSACTIONAL OUTBOX
//
// Vấn đề "ghi hai nơi" (dual write): Academic cần (1) lưu lượt đăng ký vào CSDL của mình và
// (2) phát sự kiện lên RabbitMQ. Hai việc ở hai hệ thống khác nhau, không có transaction chung:
//
//   - lưu xong rồi publish lỗi (broker đang ngừng) → CSDL có đăng ký nhưng Finance không bao giờ biết;
//   - publish xong rồi lưu lỗi                    → Finance lập hóa đơn cho lượt đăng ký không tồn tại.
//
// Cách giải: ghi lượt đăng ký VÀ thông điệp cần gửi vào bảng outbox trong CÙNG MỘT transaction
// của CSDL Academic. Một tiến trình nền (Relay) đọc outbox và publish, publish được (broker xác nhận)
// mới đánh dấu đã gửi. Hệ quả:
//
//   - RabbitMQ ngừng: Academic VẪN nhận đăng ký; sự kiện nằm chờ trong outbox, broker sống lại thì gửi bù;
//   - Relay chết sau khi publish nhưng trước khi đánh dấu: lần sau gửi lại → có thể TRÙNG (at-least-once),
//     nên phía nhận phải idempotent theo event_id (Finance đã làm).

// Registration là một lượt đăng ký / hủy – dữ liệu gốc của Academic.
type Registration struct {
	EventID   string
	EventType string
	StudentID string
	CourseID  string
	CreatedAt time.Time
}

// OutboxMessage là một thông điệp chờ gửi lên RabbitMQ.
type OutboxMessage struct {
	ID         int64
	EventID    string
	EventType  string
	Mode       string // evidence.ScenarioWork | evidence.ScenarioPubSub
	Exchange   string
	RoutingKey string
	Body       []byte
	StudentID  string
	CourseID   string
	Note       string // "malformed" nếu cố ý gửi sai hợp đồng
	Attempts   int
	CreatedAt  time.Time
}

// Store là CSDL của Academic: lượt đăng ký và outbox. Implementation ở academic/sqlite.
//
// Interface đặt ở package academic (bên dùng: Sender và Relay), giống finance.Repository.
type Store interface {
	// SaveWithOutbox ghi các lượt đăng ký VÀ thông điệp outbox trong CÙNG MỘT transaction.
	SaveWithOutbox(ctx context.Context, regs []Registration, msgs []OutboxMessage) error

	// ClaimPending "thuê" tối đa limit thông điệp chưa gửi, theo thứ tự ghi, trong thời gian lease.
	// Hai tiến trình Academic cùng chạy không gửi trùng một thông điệp; tiến trình chết giữa chừng
	// thì hết lease, tiến trình khác nhận lại.
	ClaimPending(ctx context.Context, owner string, limit int, lease time.Duration) ([]OutboxMessage, error)

	// MarkPublished: broker đã xác nhận → không gửi lại nữa.
	MarkPublished(ctx context.Context, id int64) error

	// MarkFailed tăng số lần thử, ghi lỗi; Release trả lại các thông điệp đã thuê mà chưa gửi.
	MarkFailed(ctx context.Context, id int64, cause string) error
	Release(ctx context.Context, owner string) error

	// CountPending: số thông điệp còn chờ gửi.
	CountPending(ctx context.Context) (int, error)
}
