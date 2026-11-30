// Academic – ứng dụng phát sự kiện (Producer / Publisher).
//
// Hai cách chạy:
//
//	go run ./cmd/academic -mode work -n 12                gửi một lần rồi thoát (dùng trong terminal)
//	go run ./cmd/academic -mode pubsub -type dropped -n 2 gửi sự kiện HỦY đăng ký (kịch bản ii)
//	go run ./cmd/academic -serve 127.0.0.1:8081           chạy như dịch vụ HTTP để trang web bấm nút gửi
//
// main chỉ đọc cấu hình, nối các thành phần với nhau rồi chạy; nghiệp vụ nằm ở internal/academic.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"nmtht/chude07/internal/academic"
	"nmtht/chude07/internal/config"
	"nmtht/chude07/internal/evidence"
	"nmtht/chude07/internal/infra/rabbitmq"
)

func main() {
	mode := flag.String("mode", evidence.ScenarioPubSub,
		"work = kịch bản (i): gửi vào queue finance.work; pubsub = kịch bản (ii): publish lên exchange academic.events")
	typ := flag.String("type", "enrolled", "enrolled = student.enrolled; dropped = student.dropped (chỉ kịch bản pubsub)")
	n := flag.Int("n", 0, "số sự kiện cần gửi (0 = gửi hết dữ liệu giả lập)")
	bad := flag.Bool("bad", false, "gửi thêm 1 thông điệp sai hợp đồng để thử tình huống lỗi")
	dataPath := flag.String("data", "data/enrollments.csv", "file CSV dữ liệu đăng ký giả lập")
	interval := flag.Duration("interval", 0, "nghỉ giữa 2 lần gửi, vd 300ms")
	serve := flag.String("serve", "", "chạy như dịch vụ HTTP tại địa chỉ này, vd 127.0.0.1:8081")
	flag.Parse()

	log.SetFlags(log.Ltime | log.Lmicroseconds)
	log.SetPrefix("[academic] ")
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}

	// Ctrl+C / SIGTERM → hủy ctx → mọi thứ dừng êm.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. Dữ liệu giả lập.
	rows, err := academic.LoadEnrollments(*dataPath)
	if err != nil {
		log.Fatal(err)
	}

	// 2. Kết nối RabbitMQ (publisher tự kết nối lại nếu broker khởi động lại).
	pub := rabbitmq.NewPublisher(cfg.AMQPURL)
	if err := pub.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	defer pub.Close()

	// 3. Nhật ký bằng chứng.
	evlog, err := evidence.Open(cfg.LogDir, "academic")
	if err != nil {
		log.Fatal(err)
	}
	defer evlog.Close()

	// 4. Nối các thành phần.
	sender, err := academic.NewSender(pub, evlog, rows)
	if err != nil {
		log.Fatal(err)
	}

	if *serve != "" {
		if err := academic.Serve(ctx, *serve, academic.NewHandler(sender)); err != nil {
			log.Fatal(err)
		}
		return
	}

	res, err := sender.Send(ctx, academic.Request{Mode: *mode, Type: *typ, N: *n, Bad: *bad, Interval: *interval})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("xong. Đối chiếu: go run ./cmd/verify -scenario %s -run %s", res.Mode, res.Run)
}
