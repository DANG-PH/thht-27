// Package sqlite cài đặt finance.Repository bằng SQLite – CSDL riêng của Finance.
//
// Vì sao SQLite: một file, không cần chạy thêm máy chủ CSDL (VPS dùng chung RAM), vẫn có transaction
// và ràng buộc khóa chính – đủ để minh họa chống xử lý trùng. Đổi sang PostgreSQL/MySQL chỉ cần viết
// package khác cài đặt finance.Repository; nghiệp vụ không đổi.
//
// Ba tiến trình W1, W2, W3 cùng ghi một file – cấu hình khóa và WAL ở internal/infra/sqlitedb.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"nmtht/chude07/internal/finance"
	"nmtht/chude07/internal/infra/sqlitedb"
)

const schema = `
CREATE TABLE IF NOT EXISTS invoices (
	id          INTEGER PRIMARY KEY AUTOINCREMENT,
	invoice_no  TEXT    NOT NULL,
	event_id    TEXT    NOT NULL,          -- KHÔNG unique: để trình diễn được lỗi lập trùng
	student_id  TEXT    NOT NULL,
	course_id   TEXT    NOT NULL,
	credits     INTEGER NOT NULL,
	amount      INTEGER NOT NULL,
	created_by  TEXT    NOT NULL,
	created_at  TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS invoices_event_id ON invoices(event_id);

-- Bảng chống trùng (Idempotent Receiver): mỗi event_id chỉ có MỘT dòng nhờ PRIMARY KEY.
CREATE TABLE IF NOT EXISTS processed_events (
	event_id     TEXT    PRIMARY KEY,
	invoice_id   INTEGER NOT NULL REFERENCES invoices(id),
	processed_by TEXT    NOT NULL,
	processed_at TEXT    NOT NULL
);`

// Repository cài đặt finance.Repository.
type Repository struct {
	db *sql.DB
}

// Kiểm tra lúc biên dịch: *Repository phải cài đặt đủ finance.Repository.
var _ finance.Repository = (*Repository)(nil)

// Open mở (hoặc tạo) file CSDL và tạo bảng nếu chưa có.
func Open(path string) (*Repository, error) {
	db, err := sqlitedb.Open(path, schema)
	if err != nil {
		return nil, err
	}
	return &Repository{db: db}, nil
}

func (r *Repository) Close() error { return r.db.Close() }

const insertInvoice = `INSERT INTO invoices
	(invoice_no, event_id, student_id, course_id, credits, amount, created_by, created_at)
	VALUES (?, ?, ?, ?, ?, ?, ?, ?)`

func insert(ctx context.Context, q interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, inv *finance.Invoice) error {
	res, err := q.ExecContext(ctx, insertInvoice, inv.No, inv.EventID, inv.StudentID, inv.CourseID,
		inv.Credits, inv.Amount, inv.CreatedBy, inv.CreatedAt.Format(time.RFC3339Nano))
	if err != nil {
		return err
	}
	inv.ID, err = res.LastInsertId()
	return err
}

func (r *Repository) InsertInvoice(ctx context.Context, inv *finance.Invoice) error {
	return insert(ctx, r.db, inv)
}

func (r *Repository) InsertInvoiceOnce(ctx context.Context, inv *finance.Invoice) (*finance.Invoice, error) {
	// BEGIN IMMEDIATE (do _txlock=immediate): giữ khóa ghi từ đầu tới lúc commit.
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback() // không làm gì nếu đã Commit

	// 1. Đã xử lý event_id này chưa?
	existing, err := scanInvoice(tx.QueryRowContext(ctx, `
		SELECT i.id, i.invoice_no, i.event_id, i.student_id, i.course_id, i.credits, i.amount, i.created_by, i.created_at
		FROM processed_events p JOIN invoices i ON i.id = p.invoice_id
		WHERE p.event_id = ?`, inv.EventID))
	switch {
	case err == nil:
		return existing, finance.ErrAlreadyProcessed
	case !errors.Is(err, sql.ErrNoRows):
		return nil, err
	}

	// 2. Chưa: ghi hóa đơn và đánh dấu đã xử lý – cùng commit hoặc cùng hủy.
	if err := insert(ctx, tx, inv); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO processed_events (event_id, invoice_id, processed_by, processed_at) VALUES (?, ?, ?, ?)`,
		inv.EventID, inv.ID, inv.CreatedBy, inv.CreatedAt.Format(time.RFC3339Nano)); err != nil {
		return nil, err
	}
	return nil, tx.Commit()
}

// InvoicesByEventPrefix trả về các hóa đơn có event_id bắt đầu bằng prefix, gom theo event_id.
// Không thuộc finance.Repository vì nghiệp vụ không cần; cmd/verify dùng để đối chiếu.
func (r *Repository) InvoicesByEventPrefix(ctx context.Context, prefix string) (map[string][]finance.Invoice, error) {
	rows, err := r.db.QueryContext(ctx, `
		SELECT id, invoice_no, event_id, student_id, course_id, credits, amount, created_by, created_at
		FROM invoices WHERE event_id LIKE ? ESCAPE '\' ORDER BY id`, escapeLike(prefix)+"%")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string][]finance.Invoice{}
	for rows.Next() {
		inv, err := scanInvoice(rows)
		if err != nil {
			return nil, err
		}
		out[inv.EventID] = append(out[inv.EventID], *inv)
	}
	return out, rows.Err()
}

type scanner interface{ Scan(dest ...any) error }

func scanInvoice(s scanner) (*finance.Invoice, error) {
	var inv finance.Invoice
	var created string
	if err := s.Scan(&inv.ID, &inv.No, &inv.EventID, &inv.StudentID, &inv.CourseID,
		&inv.Credits, &inv.Amount, &inv.CreatedBy, &created); err != nil {
		return nil, err
	}
	inv.CreatedAt, _ = time.Parse(time.RFC3339Nano, created)
	return &inv, nil
}

func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}
