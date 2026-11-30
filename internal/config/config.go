// Package config gom MỌI cấu hình của các chương trình vào một chỗ.
//
// Pattern "config struct" (giống game-service-go): đọc biến môi trường MỘT lần lúc khởi động,
// rồi truyền xuống các module. Tránh os.Getenv rải rác khắp code (khó test, khó biết service
// đang dùng những cấu hình nào).
//
// Cấu hình nằm NGOÀI mã nguồn: đổi địa chỉ broker, mật khẩu, thư mục log... không phải sửa code
// hay build lại. Đây cũng là một cách giảm phụ thuộc về VỊ TRÍ giữa các ứng dụng: code chỉ biết
// "có một broker ở AMQP_URL", không gắn cứng broker nằm ở đâu.
//
// Thứ tự ưu tiên: biến môi trường đặt sẵn (pm2, docker, shell) > file .env > giá trị mặc định.
package config

import (
	"fmt"
	"net/url"
	"os"

	"github.com/joho/godotenv"
)

type Config struct {
	// AMQPURL: địa chỉ RabbitMQ cho các service publish/consume.
	AMQPURL string

	// LogDir: thư mục nhật ký bằng chứng logs/*.jsonl (mỗi tiến trình một file).
	LogDir string

	// FinanceDB: file CSDL SQLite của Finance (hóa đơn + bảng event_id đã xử lý).
	FinanceDB string

	// AcademicDB: file CSDL SQLite của Academic (lượt đăng ký + outbox).
	AcademicDB string

	// Mgmt: RabbitMQ Management API – Dashboard dùng để đọc số liệu queue và binding.
	Mgmt MgmtConfig
}

type MgmtConfig struct {
	URL, User, Pass string
}

// Load đọc cấu hình. Trả về lỗi nếu cấu hình sai.
// Fail fast: thà dừng ngay lúc khởi động còn hơn chạy với địa chỉ sai rồi lỗi giữa chừng.
func Load() (*Config, error) {
	// Không bắt buộc có .env: trên VPS pm2 đặt sẵn biến môi trường; godotenv không ghi đè biến đã có.
	_ = godotenv.Load()

	// RABBITMQ_USER/RABBITMQ_PASS dùng chung với docker-compose.yml (cùng file .env),
	// nên chỉ cần khai báo mật khẩu broker MỘT chỗ.
	user := getEnv("RABBITMQ_USER", "demo")
	pass := getEnv("RABBITMQ_PASS", "demo")

	cfg := &Config{
		AMQPURL: getEnv("AMQP_URL", fmt.Sprintf("amqp://%s:%s@localhost:%s/",
			url.QueryEscape(user), url.QueryEscape(pass), getEnv("AMQP_PORT", "5672"))),
		LogDir:     getEnv("LOG_DIR", "logs"),
		FinanceDB:  getEnv("FINANCE_DB", "state/finance.db"),
		AcademicDB: getEnv("ACADEMIC_DB", "state/academic.db"),
		Mgmt: MgmtConfig{
			URL:  getEnv("MGMT_URL", "http://127.0.0.1:"+getEnv("MGMT_PORT", "15672")),
			User: getEnv("MGMT_USER", user),
			Pass: getEnv("MGMT_PASS", pass),
		},
	}

	if u, err := url.Parse(cfg.AMQPURL); err != nil || (u.Scheme != "amqp" && u.Scheme != "amqps") {
		return nil, fmt.Errorf("AMQP_URL không hợp lệ (cần dạng amqp://user:pass@host:5672/): %q", cfg.AMQPURL)
	}
	return cfg, nil
}

// string -> string
func getEnv(key, defaultValue string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultValue
}
