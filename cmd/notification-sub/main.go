// Notification – subscriber của kịch bản (ii).
//
// Gửi thông báo cho sinh viên khi đăng ký hoặc hủy học phần. Việc gửi được giả lập bằng cách in ra màn hình.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"nmtht/chude07/internal/config"
	"nmtht/chude07/internal/event"
	"nmtht/chude07/internal/transport/consumer"
)

// main: cấu trúc giống cmd/finance-sub (xem comment ở đó); chỉ khác tên, queue và nghiệp vụ.
func main() {
	// -delay giả lập thời gian gửi một thông báo, nhờ đó trên trang web kịp thấy thông điệp nằm chờ trong queue.
	delay := flag.Duration("delay", 300*time.Millisecond, "thời gian giả lập gửi một thông báo")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err = consumer.Run(ctx, consumer.Options{
		URL:        cfg.AMQPURL,
		LogDir:     cfg.LogDir,
		Service:    "notification",
		Queue:      "notification.events", // queue riêng của Notification
		BindingKey: "student.*",           // báo cả khi đăng ký lẫn khi hủy
	}, func(ev event.Event) error {
		time.Sleep(*delay)
		action := "đăng ký"
		if !ev.Enrolled() {
			action = "hủy đăng ký"
		}
		log.Printf("  [thông báo giả lập] tới %s (%s): %s %s – %s thành công",
			ev.FullName, ev.StudentID, action, ev.CourseID, ev.CourseName)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
