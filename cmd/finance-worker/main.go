// Finance Worker – consumer của kịch bản (i).
//
// Chạy nhiều tiến trình (W1, W2, W3) cùng đọc MỘT queue finance.work.
// RabbitMQ giao mỗi thông điệp cho đúng một worker → chia tải (Competing Consumers).
//
// Mỗi worker ghi hóa đơn vào CSDL SQLite của Finance (state/finance.db, dùng chung cho W1–W3).
// Hai cờ giả lập sự cố để thấy khác biệt giữa "chết trước" và "chết sau" khi xử lý:
//
//	-crash-on N     chết khi đang xử lý thông điệp thứ N, TRƯỚC khi lập hóa đơn → giao lại, không mất, không trùng
//	-crash-after N  chết SAU khi lập hóa đơn, TRƯỚC khi ack → giao lại; không idempotent thì lập TRÙNG
//	-idempotent=false  tắt chống trùng để thấy lỗi trên
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"nmtht/chude07/internal/config"
	"nmtht/chude07/internal/event"
	"nmtht/chude07/internal/finance"
	"nmtht/chude07/internal/finance/sqlite"
	"nmtht/chude07/internal/infra/rabbitmq"
	"nmtht/chude07/internal/transport/consumer"
)

func main() {
	id := flag.String("id", "W1", "tên worker, vd W1, W2, W3")
	delay := flag.Duration("delay", time.Second, "thời gian giả lập xử lý mỗi thông điệp")
	crashOn := flag.Int("crash-on", 0, "giả lập worker CHẾT khi đang xử lý thông điệp thứ N, trước khi lập hóa đơn (0 = tắt)")
	crashAfter := flag.Int("crash-after", 0, "giả lập worker CHẾT sau khi lập hóa đơn của thông điệp thứ N, trước khi ack (0 = tắt)")
	idempotent := flag.Bool("idempotent", true, "chống xử lý trùng theo event_id (tắt chỉ để trình diễn lỗi lập trùng)")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Nối các tầng: CSDL (sqlite) → nghiệp vụ (finance.Service) → transport (consumer).
	repo, err := sqlite.Open(cfg.FinanceDB)
	if err != nil {
		log.Fatal(err)
	}
	defer repo.Close()
	svc := finance.NewService(repo, *idempotent)
	if !*idempotent {
		log.Printf("CẢNH BÁO: đã tắt chống xử lý trùng (-idempotent=false)")
	}

	// handled: số thông điệp worker này đã nhận (kể cả lần giao lại), dùng để chọn lúc giả lập sự cố.
	// Không cần khóa: consumer.Run gọi hàm nghiệp vụ lần lượt từng thông điệp.
	handled := 0
	// Không có BindingKey → kịch bản (i): đọc thẳng queue finance.work, không bind vào exchange nào.
	// Prefetch 1: worker đang bận thì RabbitMQ giao thông điệp kế tiếp cho worker khác đang rảnh.
	err = consumer.Run(ctx, consumer.Options{
		URL:      cfg.AMQPURL,
		LogDir:   cfg.LogDir,
		Service:  "finance-worker",
		Instance: *id,
		Queue:    rabbitmq.WorkQueue,
		Prefetch: 1,
	}, func(ev event.Event) error {
		handled++

		// SỰ CỐ ① (-crash-on, T2): chết TRƯỚC khi lập hóa đơn. Kết nối TCP đóng → RabbitMQ thấy thông điệp
		// chưa được ack → giao lại cho worker khác (cờ redelivered). Không mất, không trùng.
		if *crashOn > 0 && handled == *crashOn {
			time.Sleep(*delay / 2) // đang xử lý dở: trên trang quản trị thấy thông điệp ở trạng thái Unacked
			log.Printf("SỰ CỐ GIẢ LẬP: tiến trình chết khi đang xử lý %s, CHƯA lập hóa đơn, chưa ack", ev.EventID)
			os.Exit(1)
		}
		time.Sleep(*delay)

		inv, err := svc.CreateInvoice(ctx, ev, *id)
		if errors.Is(err, finance.ErrAlreadyProcessed) {
			// Đổi lỗi nghiệp vụ thành tín hiệu cho tầng transport: ack và bỏ qua.
			return fmt.Errorf("%w: hóa đơn %s đã được %s lập", consumer.ErrDuplicate, inv.No, inv.CreatedBy)
		}
		if err != nil {
			return err
		}
		log.Printf("  lập hóa đơn %s: SV %s – %s, %d TC = %d đ (ghi vào %s)",
			inv.No, inv.StudentID, inv.CourseID, inv.Credits, inv.Amount, cfg.FinanceDB)

		// SỰ CỐ ② (-crash-after, T11a/T11b): chết SAU khi hóa đơn đã ghi vào CSDL nhưng TRƯỚC khi ack.
		// RabbitMQ vẫn giao lại (nó không biết hóa đơn đã có). Bật idempotent → worker sau nhận ra
		// event_id đã xử lý (duplicate); tắt → lập hóa đơn lần hai.
		if *crashAfter > 0 && handled == *crashAfter {
			log.Printf("SỰ CỐ GIẢ LẬP: tiến trình chết SAU khi lập hóa đơn %s, TRƯỚC khi ack", inv.No)
			os.Exit(1)
		}
		return nil
	})
	if err != nil {
		log.Fatal(err)
	}
}
