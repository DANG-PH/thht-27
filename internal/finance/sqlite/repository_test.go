package sqlite

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"nmtht/chude07/internal/event"
	"nmtht/chude07/internal/finance"
)

func newService(t *testing.T, idempotent bool) (*finance.Service, *Repository) {
	t.Helper()
	repo, err := Open(filepath.Join(t.TempDir(), "finance.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { repo.Close() })
	return finance.NewService(repo, idempotent), repo
}

func enrolled(id string) event.Event {
	return event.Event{EventID: id, EventType: event.TypeStudentEnrolled, StudentID: "SV001", CourseID: "TH301", Credits: 3}
}

// Cùng một sự kiện tới hai lần (giống khi worker chết sau khi lập hóa đơn, trước khi ack):
// có idempotent → lần hai bị nhận ra, chỉ có MỘT hóa đơn.
func TestIdempotentReceiverKeepsOneInvoice(t *testing.T) {
	svc, repo := newService(t, true)
	ctx := context.Background()

	first, err := svc.CreateInvoice(ctx, enrolled("ev-a1b2-001"), "W1")
	if err != nil {
		t.Fatalf("lần đầu: %v", err)
	}
	again, err := svc.CreateInvoice(ctx, enrolled("ev-a1b2-001"), "W2")
	if !errors.Is(err, finance.ErrAlreadyProcessed) {
		t.Fatalf("lần hai phải trả ErrAlreadyProcessed, nhận %v", err)
	}
	if again.CreatedBy != "W1" || again.No != first.No {
		t.Fatalf("phải trả về hóa đơn W1 đã lập, nhận %+v", again)
	}
	got, _ := repo.InvoicesByEventPrefix(ctx, "ev-a1b2-")
	if n := len(got["ev-a1b2-001"]); n != 1 {
		t.Fatalf("muốn 1 hóa đơn, có %d", n)
	}
}

// Không idempotent → lập trùng: đây là lỗi mà bài muốn chỉ ra.
func TestWithoutIdempotencyDuplicates(t *testing.T) {
	svc, repo := newService(t, false)
	ctx := context.Background()
	for _, w := range []string{"W1", "W2"} {
		if _, err := svc.CreateInvoice(ctx, enrolled("ev-c3d4-001"), w); err != nil {
			t.Fatal(err)
		}
	}
	got, _ := repo.InvoicesByEventPrefix(ctx, "ev-c3d4-")
	if n := len(got["ev-c3d4-001"]); n != 2 {
		t.Fatalf("muốn 2 hóa đơn (trùng), có %d", n)
	}
}

// Nhiều goroutine cùng lúc xử lý cùng một sự kiện: vẫn chỉ một hóa đơn.
func TestIdempotentUnderConcurrency(t *testing.T) {
	path := filepath.Join(t.TempDir(), "finance.db")
	ctx := context.Background()
	var wg sync.WaitGroup
	created := make(chan string, 8)
	for i := 0; i < 8; i++ {
		repo, err := Open(path) // mỗi "worker" một kết nối riêng, như 3 tiến trình thật
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { repo.Close() })
		svc := finance.NewService(repo, true)
		wg.Add(1)
		go func(w string) {
			defer wg.Done()
			if _, err := svc.CreateInvoice(ctx, enrolled("ev-e5f6-001"), w); err == nil {
				created <- w
			} else if !errors.Is(err, finance.ErrAlreadyProcessed) {
				t.Errorf("%s: %v", w, err)
			}
		}(string(rune('A' + i)))
	}
	wg.Wait()
	close(created)
	if n := len(created); n != 1 {
		t.Fatalf("muốn đúng 1 worker lập được hóa đơn, có %d", n)
	}
}

func TestDroppedIsNotInvoiced(t *testing.T) {
	svc, _ := newService(t, true)
	ev := enrolled("ev-a1b2-009")
	ev.EventType = event.TypeStudentDropped
	if _, err := svc.CreateInvoice(context.Background(), ev, "W1"); err == nil {
		t.Fatal("student.dropped không được lập hóa đơn")
	}
}

// Ba worker khởi động CÙNG LÚC trên một file CSDL chưa tồn tại (như W1–W3 lúc bật demo):
// tất cả phải mở được, không tiến trình nào chết vì "database is locked".
func TestConcurrentOpenOnFreshDB(t *testing.T) {
	for round := 0; round < 20; round++ {
		path := filepath.Join(t.TempDir(), "finance.db")
		var wg sync.WaitGroup
		errs := make(chan error, 6)
		for i := 0; i < 6; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				repo, err := Open(path)
				if err != nil {
					errs <- err
					return
				}
				repo.Close()
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("vòng %d: mở CSDL đồng thời bị lỗi: %v", round, err)
		}
	}
}
