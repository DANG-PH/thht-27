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

// insert ghi một hóa đơn và gán inv.ID.
//
// Tham số q là interface nhỏ chỉ có ExecContext: truyền vào *sql.DB (ghi lẻ, InsertInvoice) hoặc *sql.Tx
// (ghi trong transaction, InsertInvoiceOnce) đều được – một hàm dùng cho cả hai, không lặp câu SQL.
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

// InsertInvoice ghi hóa đơn KHÔNG kiểm tra trùng.
// Chỉ dùng khi chạy worker với -idempotent=false để trình diễn lỗi lập trùng (T11a).
func (r *Repository) InsertInvoice(ctx context.Context, inv *finance.Invoice) error {
	return insert(ctx, r.db, inv)
}

// InsertInvoiceOnce ghi hóa đơn nếu event_id CHƯA được xử lý; nếu đã xử lý thì trả hóa đơn cũ kèm
// finance.ErrAlreadyProcessed. Đây là mẫu Idempotent Receiver.
//
// VÌ SAO CẦN:
//
//	RabbitMQ bảo đảm giao ÍT NHẤT một lần. Worker lập hóa đơn xong rồi chết TRƯỚC khi ack → RabbitMQ giao
//	lại cho worker khác → không kiểm tra thì lập hóa đơn lần hai (T11a cho thấy CSDL có 2 hóa đơn).
//
// BA ĐIỀU LÀM CHO NÓ ĐÚNG:
//  1. Kiểm tra và ghi trong CÙNG một transaction: hóa đơn và dấu "đã xử lý" cùng commit hoặc cùng mất.
//     Tách ra hai lần ghi thì: đánh dấu trước rồi chết → mất hóa đơn; lập trước rồi chết → trùng.
//  2. BEGIN IMMEDIATE (cấu hình _txlock=immediate ở sqlitedb): lấy khóa ghi ngay từ đầu, nên hai worker
//     không thể cùng đọc thấy "chưa có" rồi cùng ghi (lỗi check-then-act). Bên thứ hai chờ ở BEGIN,
//     tới lượt thì SELECT đã thấy dòng của bên thứ nhất.
//  3. processed_events.event_id là PRIMARY KEY: chốt chặn cuối, dù có lỗi logic thì CSDL cũng không cho
//     hai dòng cùng event_id.
//
// SO VỚI CÁCH "ĐẶT invoices.event_id UNIQUE":
//
//	cũng chặn được trùng, nhưng khi đó T11a không trình diễn được lỗi. Tách bảng processed_events còn cho
//	phép ghi lại ai xử lý, lúc nào – dùng được cho mọi loại nghiệp vụ, không riêng hóa đơn.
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

// scanner: thứ có hàm Scan – cả *sql.Row (QueryRow) lẫn *sql.Rows (Query) đều thỏa,
// nên scanInvoice dùng được cho đọc một dòng và đọc nhiều dòng.
type scanner interface{ Scan(dest ...any) error }

// scanInvoice đọc một dòng invoices thành finance.Invoice (thời gian lưu dạng chuỗi RFC3339).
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

// escapeLike: thoát các ký tự đặc biệt của LIKE (\, %, _) để prefix được so khớp đúng từng chữ.
// event_id như "ev-a3f9-" không có ký tự này, nhưng thoát cho chắc khi prefix đến từ dòng lệnh.
func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}
