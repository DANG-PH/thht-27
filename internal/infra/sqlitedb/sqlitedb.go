// Package sqlitedb mở file SQLite dùng chung cho các CSDL riêng của từng ứng dụng
// (Finance: hóa đơn; Academic: lượt đăng ký + outbox), cùng một cấu hình:
//
//   - journal_mode=WAL: người đọc không chặn người ghi (verify đọc trong lúc worker ghi);
//   - busy_timeout: tiến trình đến sau CHỜ khóa ghi thay vì báo lỗi ngay;
//   - _txlock=immediate: lấy khóa ghi ngay khi bắt đầu transaction, nên hai tiến trình không thể
//     cùng "kiểm tra rồi ghi" (check-then-act) – điều kiện để chống trùng đúng.
//
// Thư viện modernc.org/sqlite viết thuần Go nên vẫn build tĩnh được (CGO_ENABLED=0) cho VPS.
package sqlitedb

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite" // đăng ký driver "sqlite" cho database/sql
)

// Open mở (hoặc tạo) file CSDL và chạy schema (các lệnh CREATE ... IF NOT EXISTS).
//
// Tại sao phải thử lại: khi W1, W2, W3 khởi động CÙNG LÚC trên một file chưa tồn tại, việc bật WAL
// và tạo bảng tranh khóa với nhau. Trong tình huống hai kết nối cùng muốn nâng khóa đọc lên khóa ghi,
// SQLite trả SQLITE_BUSY NGAY (không chờ busy_timeout) để tránh deadlock – nên phải thử lại ở đây.
// Lỗi này đã gặp thật khi chạy e2e (một worker chết lúc khởi động); xem TestConcurrentOpenOnFreshDB.
func Open(path, schema string) (*sql.DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("tạo thư mục CSDL: %w", err)
	}
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("mở CSDL %s: %w", path, err)
	}
	// Một kết nối mỗi tiến trình: SQLite chỉ cho một bên ghi tại một thời điểm,
	// nhiều kết nối trong cùng tiến trình chỉ làm tăng tranh chấp khóa.
	db.SetMaxOpenConns(1)

	deadline := time.Now().Add(15 * time.Second)
	for attempt := 1; ; attempt++ {
		err = db.Ping() // mở kết nối thật: chạy các _pragma (bật WAL)
		if err == nil {
			_, err = db.Exec(schema)
		}
		if err == nil {
			return db, nil
		}
		if !isBusy(err) || time.Now().After(deadline) {
			_ = db.Close()
			return nil, fmt.Errorf("khởi tạo CSDL %s: %w", path, err)
		}
		time.Sleep(time.Duration(attempt*20) * time.Millisecond) // 20ms, 40ms, 60ms...
	}
}

func isBusy(err error) bool {
	s := err.Error()
	return strings.Contains(s, "SQLITE_BUSY") || strings.Contains(s, "database is locked")
}
