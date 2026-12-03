// Package sqlite cài đặt academic.Store bằng SQLite – CSDL riêng của Academic (lượt đăng ký + outbox).
//
// Cấu hình khóa ở internal/infra/sqlitedb (_txlock=immediate: lấy khóa ghi ngay khi bắt đầu
// transaction để hai tiến trình Academic không cùng "thuê" một thông điệp outbox).
package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"nmtht/chude07/internal/academic"
	"nmtht/chude07/internal/infra/sqlitedb"
)

// schema: hai bảng của Academic.
//
// registrations – DỮ LIỆU NGHIỆP VỤ: mỗi lượt đăng ký / hủy là một dòng.
//
// outbox – THÔNG ĐIỆP CHỜ GỬI lên RabbitMQ, ghi CÙNG transaction với registrations.
//   - id tự tăng = thứ tự gửi. Relay luôn gửi theo id tăng dần → sự kiện ra broker đúng thứ tự đã ghi.
//   - exchange / routing_key / body: đủ để publish lại y hệt, không cần đọc thêm bảng nào.
//   - attempts / last_error: đếm số lần gửi lỗi (để log "gửi bù sau N lần thử").
//   - lease_owner / lease_until: ai đang "thuê" dòng này để gửi, thuê tới lúc nào (xem ClaimPending).
//   - published_at: NULL = chưa gửi; có giá trị = broker đã xác nhận.
//
// Index outbox_pending(published_at, id): câu tìm "dòng chưa gửi, id nhỏ nhất" đi thẳng vào index,
// không quét cả bảng khi outbox đã có nhiều dòng đã gửi.
const schema = `
CREATE TABLE IF NOT EXISTS registrations (
	event_id    TEXT PRIMARY KEY,
	event_type  TEXT NOT NULL,
	student_id  TEXT NOT NULL,
	course_id   TEXT NOT NULL,
	created_at  INTEGER NOT NULL           -- unix mili giây
);

CREATE TABLE IF NOT EXISTS outbox (
	id           INTEGER PRIMARY KEY AUTOINCREMENT,  -- thứ tự gửi
	event_id     TEXT    NOT NULL,
	event_type   TEXT    NOT NULL,
	mode         TEXT    NOT NULL,
	exchange     TEXT    NOT NULL,
	routing_key  TEXT    NOT NULL,
	body         BLOB    NOT NULL,
	student_id   TEXT    NOT NULL DEFAULT '',
	course_id    TEXT    NOT NULL DEFAULT '',
	note         TEXT    NOT NULL DEFAULT '',
	created_at   INTEGER NOT NULL,
	attempts     INTEGER NOT NULL DEFAULT 0,
	last_error   TEXT,
	lease_owner  TEXT,
	lease_until  INTEGER,
	published_at INTEGER                    -- NULL = chưa gửi
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(published_at, id);`

// Store cài đặt academic.Store. Chỉ giữ *sql.DB: mọi cấu hình khóa (WAL, busy_timeout, _txlock=immediate)
// đã đặt sẵn trong sqlitedb.Open, nên mỗi BeginTx ở đây là BEGIN IMMEDIATE.
type Store struct {
	db *sql.DB
}

// Kiểm tra lúc biên dịch: thiếu hàm nào của academic.Store là không build được (giống game-service-go).
var _ academic.Store = (*Store)(nil)

// Open mở (hoặc tạo) file CSDL Academic và tạo bảng nếu chưa có.
func Open(path string) (*Store, error) {
	db, err := sqlitedb.Open(path, schema)
	if err != nil {
		return nil, err
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

// ms: lưu thời gian dạng số mili giây (so sánh lease_until bằng phép so sánh số, không cần parse chuỗi).
func ms(t time.Time) int64 { return t.UnixMilli() }

// SaveWithOutbox ghi lượt đăng ký VÀ thông điệp cần gửi trong MỘT transaction.
//
// ĐÂY LÀ TOÀN BỘ Ý TƯỞNG CỦA TRANSACTIONAL OUTBOX:
//   - Cả hai cùng commit hoặc cùng mất. Không bao giờ có "đã đăng ký mà không có thông điệp" (Finance
//     không biết để lập hóa đơn) hay "có thông điệp mà không có lượt đăng ký" (hóa đơn cho lượt không tồn tại).
//   - Hàm KHÔNG gọi RabbitMQ. Broker ngừng thì hàm vẫn chạy xong → Academic vẫn trả 202 cho người dùng.
//     Gửi lên broker là việc của Relay (relay.go), chạy riêng, thử lại tới khi được.
//
// SO VỚI CÁCH "LƯU CSDL RỒI PUBLISH" TRONG CÙNG REQUEST:
//
//	lưu xong mà publish lỗi (broker ngừng, mạng đứt, tiến trình chết) → sự kiện mất vĩnh viễn,
//	vì CSDL và RabbitMQ là hai hệ thống, không có transaction chung (vấn đề "dual write").
func (s *Store) SaveWithOutbox(ctx context.Context, regs []academic.Registration, msgs []academic.OutboxMessage) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, r := range regs {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO registrations (event_id, event_type, student_id, course_id, created_at) VALUES (?, ?, ?, ?, ?)`,
			r.EventID, r.EventType, r.StudentID, r.CourseID, ms(r.CreatedAt)); err != nil {
			return fmt.Errorf("ghi lượt đăng ký %s: %w", r.EventID, err)
		}
	}
	for _, m := range msgs {
		if _, err := tx.ExecContext(ctx, `INSERT INTO outbox
			(event_id, event_type, mode, exchange, routing_key, body, student_id, course_id, note, created_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			m.EventID, m.EventType, m.Mode, m.Exchange, m.RoutingKey, m.Body, m.StudentID, m.CourseID, m.Note, ms(m.CreatedAt)); err != nil {
			return fmt.Errorf("ghi outbox %s: %w", m.EventID, err)
		}
	}
	return tx.Commit()
}

// ClaimPending "thuê" tối đa limit dòng outbox chưa gửi cho tiến trình owner trong khoảng lease, rồi trả về
// các dòng đó theo thứ tự id.
//
// VÌ SAO PHẢI THUÊ (LEASE):
//
//	Có thể có HAI tiến trình Academic cùng chạy (bản HTTP -serve và bản dòng lệnh -n 12), mỗi bên một Relay.
//	Không có lease thì cả hai cùng đọc thấy dòng chưa gửi và cùng publish → bên nhận thấy trùng.
//	Thuê = ghi tên mình (lease_owner) và hạn (lease_until) vào dòng; relay khác bỏ qua dòng đang được thuê.
//
// CÁC BƯỚC (trong MỘT transaction BEGIN IMMEDIATE – giữ khóa ghi từ đầu):
//  1. UPDATE: chọn các dòng chưa gửi mà chưa ai thuê HOẶC hạn thuê đã qua, lấy id nhỏ nhất trước, gán cho mình.
//  2. SELECT: đọc lại đúng các dòng vừa gán (lease_owner = mình VÀ lease_until = hạn vừa đặt).
//     Điều kiện lease_until giúp không lấy nhầm dòng mình thuê ở lần trước mà chưa trả.
//     Hai tiến trình không thể cùng gán một dòng: khóa ghi IMMEDIATE bắt bên thứ hai chờ bên thứ nhất commit,
//     tới lượt nó thì dòng đã có lease còn hạn nên không khớp điều kiện bước 1.
//
// TIẾN TRÌNH CHẾT KHI ĐANG GIỮ LEASE:
//
//	dòng vẫn published_at IS NULL; sau khi lease_until qua (30 giây, xem relay.go), relay khác (hoặc chính nó
//	khi bật lại) thuê lại và gửi. Sự kiện không mất, chỉ chậm tối đa một lease.
func (s *Store) ClaimPending(ctx context.Context, owner string, limit int, lease time.Duration) ([]academic.OutboxMessage, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	now := time.Now()
	until := ms(now.Add(lease))
	// Bước 1: thuê các dòng chưa gửi, chưa ai thuê hoặc đã hết hạn thuê.
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbox SET lease_owner = ?, lease_until = ?
		WHERE id IN (SELECT id FROM outbox
		             WHERE published_at IS NULL AND (lease_until IS NULL OR lease_until < ?)
		             ORDER BY id LIMIT ?)`, owner, until, ms(now), limit); err != nil {
		return nil, err
	}
	// Bước 2: đọc lại đúng các dòng vừa thuê (cùng owner, cùng hạn), theo thứ tự gửi.
	rows, err := tx.QueryContext(ctx, `
		SELECT id, event_id, event_type, mode, exchange, routing_key, body, student_id, course_id, note, attempts, created_at
		FROM outbox WHERE published_at IS NULL AND lease_owner = ? AND lease_until = ? ORDER BY id`, owner, until)
	if err != nil {
		return nil, err
	}
	var out []academic.OutboxMessage
	for rows.Next() {
		var m academic.OutboxMessage
		var created int64
		if err := rows.Scan(&m.ID, &m.EventID, &m.EventType, &m.Mode, &m.Exchange, &m.RoutingKey, &m.Body,
			&m.StudentID, &m.CourseID, &m.Note, &m.Attempts, &created); err != nil {
			rows.Close()
			return nil, err
		}
		m.CreatedAt = time.UnixMilli(created)
		out = append(out, m)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, tx.Commit()
}

// MarkPublished: broker đã xác nhận dòng id → đánh dấu đã gửi và trả lease.
// Relay CHỈ gọi hàm này sau khi Publish trả nil (publisher confirm), nên published_at có giá trị
// nghĩa là thông điệp chắc chắn đã nằm trong RabbitMQ.
//
// Nếu tiến trình chết đúng giữa "broker xác nhận" và hàm này: dòng vẫn là chưa gửi → lần sau gửi lại
// → bên nhận thấy hai bản. Không tránh được ở phía gửi; Finance chống trùng theo event_id ở phía nhận.
func (s *Store) MarkPublished(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE outbox SET published_at = ?, lease_owner = NULL, lease_until = NULL WHERE id = ?`, ms(time.Now()), id)
	return err
}

// MarkFailed: gửi dòng id lỗi → tăng attempts, ghi lý do, trả lease ngay (không đợi hết hạn)
// để lần thử sau (của chính relay này hoặc relay khác) lấy lại được luôn.
func (s *Store) MarkFailed(ctx context.Context, id int64, cause string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE outbox SET attempts = attempts + 1, last_error = ?, lease_owner = NULL, lease_until = NULL WHERE id = ?`, cause, id)
	return err
}

// Release trả lại mọi dòng owner đang thuê mà chưa gửi. Relay gọi (defer) khi dừng giữa lô:
// gửi lỗi ở dòng thứ 3 của lô 50 thì 47 dòng còn lại được trả ngay, không phải đợi 30 giây hết lease.
func (s *Store) Release(ctx context.Context, owner string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE outbox SET lease_owner = NULL, lease_until = NULL WHERE lease_owner = ? AND published_at IS NULL`, owner)
	return err
}

// CountPending: số thông điệp chưa gửi được. Dashboard đọc số này qua GET /api/outbox để hiện
// "chờ gửi bù" trên web; relay in số này vào log khi broker ngừng.
func (s *Store) CountPending(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox WHERE published_at IS NULL`).Scan(&n)
	return n, err
}
