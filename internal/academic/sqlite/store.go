// Package sqlite cài đặt academic.Store bằng SQLite – CSDL riêng của Academic (lượt đăng ký + outbox).
//
// Cùng cách cấu hình với finance/sqlite: WAL, busy_timeout, _txlock=immediate (lấy khóa ghi ngay
// khi bắt đầu transaction để hai tiến trình không cùng "thuê" một thông điệp).
package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"

	"nmtht/chude07/internal/academic"
)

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

type Store struct {
	db *sql.DB
}

var _ academic.Store = (*Store)(nil)

func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("tạo thư mục CSDL: %w", err)
	}
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("mở CSDL %s: %w", path, err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("tạo bảng: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func ms(t time.Time) int64 { return t.UnixMilli() }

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

func (s *Store) ClaimPending(ctx context.Context, owner string, limit int, lease time.Duration) ([]academic.OutboxMessage, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	now := time.Now()
	until := ms(now.Add(lease))
	if _, err := tx.ExecContext(ctx, `
		UPDATE outbox SET lease_owner = ?, lease_until = ?
		WHERE id IN (SELECT id FROM outbox
		             WHERE published_at IS NULL AND (lease_until IS NULL OR lease_until < ?)
		             ORDER BY id LIMIT ?)`, owner, until, ms(now), limit); err != nil {
		return nil, err
	}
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

func (s *Store) MarkPublished(ctx context.Context, id int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE outbox SET published_at = ?, lease_owner = NULL, lease_until = NULL WHERE id = ?`, ms(time.Now()), id)
	return err
}

func (s *Store) MarkFailed(ctx context.Context, id int64, cause string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE outbox SET attempts = attempts + 1, last_error = ?, lease_owner = NULL, lease_until = NULL WHERE id = ?`, cause, id)
	return err
}

func (s *Store) Release(ctx context.Context, owner string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE outbox SET lease_owner = NULL, lease_until = NULL WHERE lease_owner = ? AND published_at IS NULL`, owner)
	return err
}

func (s *Store) CountPending(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox WHERE published_at IS NULL`).Scan(&n)
	return n, err
}
