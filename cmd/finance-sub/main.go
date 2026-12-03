// Finance – subscriber của kịch bản (ii).
//
// ĐÂY LÀ MẪU để viết subscriber mới: chép thư mục này sang cmd/<tên-mới>, rồi sửa các chỗ có ghi "ĐỔI".
// Không cần sửa Academic: subscriber tự tạo queue riêng và tự đăng ký (bind) vào exchange.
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
	"nmtht/chude07/internal/tuition"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	// Ctrl+C / SIGTERM → hủy ctx → consumer.Run làm nốt thông điệp đang xử lý rồi trả về.
	// (Tiến trình bị giết đột ngột thì thông điệp chưa ack được RabbitMQ giao lại, không mất – T2.)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// consumer.Run lo toàn bộ phần RabbitMQ:
	//   - khai báo queue riêng (bền, có dead-letter) và bind vào exchange academic.events theo BindingKey;
	//   - nhận từng thông điệp (prefetch 1), kiểm tra hợp đồng, gọi hàm nghiệp vụ bên dưới;
	//   - hàm trả nil → ack; trả lỗi → giao lại một lần rồi chuyển dead-letter;
	//   - ghi nhật ký bằng chứng, tự kết nối lại khi broker khởi động lại.
	// Subscriber chỉ phải viết phần nghiệp vụ.
	err = consumer.Run(ctx, consumer.Options{
		URL:        cfg.AMQPURL,
		LogDir:     cfg.LogDir,
		Service:    "finance",        // ĐỔI: tên ứng dụng
		Queue:      "finance.events", // ĐỔI: mỗi subscriber một queue riêng
		BindingKey: "student.*",      // ĐỔI: mẫu sự kiện muốn nhận – ở đây cả đăng ký lẫn hủy
	}, func(ev event.Event) error {
		// ĐỔI: nghiệp vụ của ứng dụng. Trả về nil = xử lý xong, thông điệp được ack.
		if ev.Enrolled() {
			log.Printf("  ghi nhận nghĩa vụ học phí: SV %s – %s, %d TC = %d đ",
				ev.StudentID, ev.CourseID, ev.Credits, tuition.Fee(ev.Credits))
		} else {
			log.Printf("  hủy nghĩa vụ học phí: SV %s – %s, hoàn %d đ",
				ev.StudentID, ev.CourseID, tuition.Fee(ev.Credits))
		}
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
