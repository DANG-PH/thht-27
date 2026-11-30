// Game – subscriber THỨ TƯ, được thêm sau mà KHÔNG sửa Academic.
//
// Mỗi sinh viên đăng ký học phần thì một nhân vật xuất hiện trước tòa nhà của học phần đó
// trên bản đồ trường ở trang web. Service này chỉ cần tự khai báo queue game.events
// và bind vào exchange academic.events; Academic không biết Game tồn tại.
//
// Game CHỈ đăng ký student.enrolled: sự kiện hủy (student.dropped) không bao giờ được chép vào
// queue game.events – đó là "nhận sự kiện theo đăng ký của mình".
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"nmtht/chude07/internal/config"
	"nmtht/chude07/internal/event"
	"nmtht/chude07/internal/transport/consumer"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err = consumer.Run(ctx, consumer.Options{
		URL:        cfg.AMQPURL,
		LogDir:     cfg.LogDir,
		Service:    "game",
		Queue:      "game.events",
		BindingKey: event.TypeStudentEnrolled, // chỉ sự kiện đăng ký
	}, func(ev event.Event) error {
		log.Printf("  nhân vật %s (%s) xuất hiện trước tòa %s", ev.StudentID, ev.FullName, ev.CourseID)
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
