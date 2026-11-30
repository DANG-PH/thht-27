package finance

import (
	"context"
	"errors"
)

// ErrAlreadyProcessed: event_id này đã sinh ra hóa đơn từ trước. Sentinel error để tầng trên
// (consumer) nhận biết và đổi thành "nhận trùng → ack, bỏ qua" mà service không cần biết gì về AMQP.
var ErrAlreadyProcessed = errors.New("sự kiện đã được lập hóa đơn")

// Repository là hợp đồng truy cập dữ liệu hóa đơn. Implementation ở finance/sqlite.
//
// Interface đặt ở package finance (bên DÙNG) chứ không ở sqlite/ (bên CÀI ĐẶT) – theo quy ước Go
// "consumer defines the interface": service chỉ phụ thuộc vào những gì nó cần, đổi SQLite sang
// MySQL/PostgreSQL chỉ cần viết package mới cài đặt interface này.
type Repository interface {
	// InsertInvoice ghi một hóa đơn, KHÔNG kiểm tra trùng.
	// Chỉ dùng để trình diễn điều gì xảy ra khi consumer không idempotent.
	InsertInvoice(ctx context.Context, inv *Invoice) error

	// InsertInvoiceOnce ghi hóa đơn VÀ đánh dấu event_id đã xử lý trong CÙNG MỘT TRANSACTION.
	// Nếu event_id đã có: không ghi gì, trả về hóa đơn đã lập trước đó kèm ErrAlreadyProcessed.
	//
	// Hai việc phải nằm chung một transaction: nếu ghi hóa đơn xong mà chết trước khi đánh dấu,
	// lần giao lại sẽ lập trùng; nếu đánh dấu trước mà chết trước khi ghi hóa đơn, sẽ mất hóa đơn.
	InsertInvoiceOnce(ctx context.Context, inv *Invoice) (existing *Invoice, err error)
}
