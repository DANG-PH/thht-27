package sqlite

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"nmtht/chude07/internal/academic"
)

func open(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func msg(id string) academic.OutboxMessage {
	return academic.OutboxMessage{EventID: id, EventType: "student.enrolled", Mode: "work", RoutingKey: "finance.work",
		Body: []byte(`{}`), CreatedAt: time.Now()}
}

// Lượt đăng ký và outbox ghi cùng một transaction: lỗi giữa chừng thì không có gì được ghi.
func TestSaveWithOutboxIsAtomic(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "academic.db"))
	ctx := context.Background()
	regs := []academic.Registration{
		{EventID: "ev-a-001", EventType: "student.enrolled", StudentID: "SV001", CourseID: "TH301", CreatedAt: time.Now()},
		{EventID: "ev-a-001", EventType: "student.enrolled", StudentID: "SV001", CourseID: "TH301", CreatedAt: time.Now()}, // trùng khóa → lỗi
	}
	if err := s.SaveWithOutbox(ctx, regs, []academic.OutboxMessage{msg("ev-a-001")}); err == nil {
		t.Fatal("phải lỗi vì trùng event_id")
	}
	if n, _ := s.CountPending(ctx); n != 0 {
		t.Fatalf("transaction lỗi thì outbox phải trống, có %d", n)
	}
}

// Hai relay cùng chạy không nhận trùng thông điệp; thông điệp được trả lại thì relay khác nhận.
func TestClaimLeaseAndOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "academic.db")
	a, b := open(t, path), open(t, path)
	ctx := context.Background()
	if err := a.SaveWithOutbox(ctx, nil, []academic.OutboxMessage{msg("ev-1"), msg("ev-2"), msg("ev-3")}); err != nil {
		t.Fatal(err)
	}
	got, err := a.ClaimPending(ctx, "A", 2, time.Minute)
	if err != nil || len(got) != 2 || got[0].EventID != "ev-1" || got[1].EventID != "ev-2" {
		t.Fatalf("A phải nhận ev-1, ev-2 theo thứ tự: %+v %v", got, err)
	}
	other, _ := b.ClaimPending(ctx, "B", 10, time.Minute)
	if len(other) != 1 || other[0].EventID != "ev-3" {
		t.Fatalf("B chỉ được nhận ev-3: %+v", other)
	}
	_ = a.MarkPublished(ctx, got[0].ID)
	_ = a.MarkFailed(ctx, got[1].ID, "broker ngừng")
	again, _ := b.ClaimPending(ctx, "B", 10, time.Minute)
	if len(again) != 1 || again[0].EventID != "ev-2" || again[0].Attempts != 1 {
		t.Fatalf("ev-2 thất bại phải được nhận lại, attempts=1: %+v", again)
	}
	if n, _ := a.CountPending(ctx); n != 2 {
		t.Fatalf("còn 2 chờ gửi (ev-2, ev-3), có %d", n)
	}
}

// Lease hết hạn (relay chết khi đang giữ) → relay khác nhận lại.
func TestExpiredLeaseIsReclaimed(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "academic.db"))
	ctx := context.Background()
	_ = s.SaveWithOutbox(ctx, nil, []academic.OutboxMessage{msg("ev-1")})
	if got, _ := s.ClaimPending(ctx, "A", 1, -time.Second); len(got) != 1 { // lease đã hết hạn ngay
		t.Fatal("A phải nhận được")
	}
	got, err := s.ClaimPending(ctx, "B", 1, time.Minute)
	if err != nil || len(got) != 1 {
		t.Fatalf("lease hết hạn thì B phải nhận lại: %+v %v", got, err)
	}
	if errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
