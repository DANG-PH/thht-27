// Enrollment Audit – subscriber THỨ TƯ, được thêm sau mà KHÔNG sửa Academic.
//
// Ghi nhật ký các lượt đăng ký MỚI; không quản lý trạng thái đăng ký hiện tại.
// Sự kiện hủy không thuộc phạm vi nhật ký này. Service này chỉ cần tự khai báo queue audit.events
// và bind vào exchange academic.events; Academic không biết Enrollment Audit tồn tại.
//
// Enrollment Audit CHỈ đăng ký student.enrolled: sự kiện hủy (student.dropped) không bao giờ được chép vào
// queue audit.events – đó là "nhận sự kiện theo đăng ký của mình".
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"nmtht/chude07/internal/config"
	"nmtht/chude07/internal/event"
	"nmtht/chude07/internal/transport/consumer"
)

func main() {
	queue := flag.String("queue", "audit.events", "queue riêng; dùng tên mới để trình diễn thêm subscription")
	flag.Parse()
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// So với cmd/finance-sub, chỗ khác đáng chú ý là BindingKey: Enrollment Audit chỉ nhận "student.enrolled",
	// Finance nhận "student.*". Mỗi subscriber tự chọn nhận gì, Academic vẫn gửi y như cũ.
	err = consumer.Run(ctx, consumer.Options{
		URL:        cfg.AMQPURL,
		LogDir:     cfg.LogDir,
		Service:    "audit",
		Queue:      *queue,
		BindingKey: event.TypeStudentEnrolled, // chỉ sự kiện đăng ký
	}, func(ev event.Event) error {
		log.Printf("  [nhật ký đăng ký mới] event=%s student=%s course=%s occurred_at=%s",
			ev.EventID, ev.StudentID, ev.CourseID, ev.OccurredAt)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
