package finance

import (
	"context"
	"errors"
	"fmt"
	"time"

	"nmtht/chude07/internal/event"
	"nmtht/chude07/internal/tuition"
)

// Service chứa quy tắc nghiệp vụ lập hóa đơn.
//
// Dùng struct cụ thể thay vì interface + service_impl: chỉ có một cách cài đặt, và theo Go
// "accept interfaces, return structs" – interface chỉ cần ở chỗ có nhiều cài đặt (Repository).
type Service struct {
	repo Repository

	// idempotent = true: chống xử lý trùng theo event_id (mặc định, phải bật trong thực tế).
	// idempotent = false: chỉ để trình diễn lỗi lập trùng hóa đơn khi một thông điệp bị giao lại.
	idempotent bool
}

func NewService(repo Repository, idempotent bool) *Service {
	return &Service{repo: repo, idempotent: idempotent}
}

// CreateInvoice lập hóa đơn học phí cho một sự kiện student.enrolled.
//
// RabbitMQ bảo đảm giao thông điệp ÍT NHẤT MỘT LẦN (at-least-once): nếu worker lập hóa đơn xong
// nhưng chết trước khi kịp ack, broker giao lại thông điệp cho worker khác. Khi idempotent,
// lần nhận thứ hai được nhận ra nhờ event_id và trả về ErrAlreadyProcessed thay vì lập thêm.
func (s *Service) CreateInvoice(ctx context.Context, ev event.Event, worker string) (Invoice, error) {
	if !ev.Enrolled() {
		return Invoice{}, fmt.Errorf("Finance Worker chỉ lập hóa đơn cho %s, nhận %s", event.TypeStudentEnrolled, ev.EventType)
	}
	inv := Invoice{
		No:        InvoiceNo(ev.EventID),
		EventID:   ev.EventID,
		StudentID: ev.StudentID,
		CourseID:  ev.CourseID,
		Credits:   ev.Credits,
		Amount:    tuition.Fee(ev.Credits),
		CreatedBy: worker,
		CreatedAt: time.Now(),
	}

	if !s.idempotent {
		if err := s.repo.InsertInvoice(ctx, &inv); err != nil {
			return Invoice{}, fmt.Errorf("ghi hóa đơn %s: %w", inv.No, err)
		}
		return inv, nil
	}

	existing, err := s.repo.InsertInvoiceOnce(ctx, &inv)
	switch {
	case errors.Is(err, ErrAlreadyProcessed):
		return *existing, err
	case err != nil:
		return Invoice{}, fmt.Errorf("ghi hóa đơn %s: %w", inv.No, err)
	}
	return inv, nil
}
