// Package evidence ghi nhật ký bằng chứng dạng JSON Lines (mỗi dòng một bản ghi) vào thư mục logs/.
//
// Mỗi tiến trình ghi một file riêng. cmd/verify đọc lại toàn bộ để đối chiếu:
// sự kiện nào đã gửi, ai nhận, ai xử lý xong, có bị giao lại hay không.
package evidence

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Status: trạng thái của một sự kiện tại một tiến trình, ghi thành từng dòng theo thời gian.
//
// HÀNH TRÌNH CỦA MỘT SỰ KIỆN TRONG NHẬT KÝ (đọc từ trên xuống):
//
//	academic       queued      – Academic đã ghi outbox (chưa đụng RabbitMQ)
//	academic       published   – relay gửi xong, broker đã xác nhận
//	finance-worker received    – một worker nhận
//	finance-worker processed   – xử lý xong và ack   (hoặc duplicate / rejected / requeued / dead-lettered)
//
// Chỉ cần đếm các dòng này là biết: gửi bao nhiêu, ai nhận, có giao lại không, có xử lý trùng không.
// Web (hình chạy, khung "Vừa xảy ra", con số) và cmd/verify (ĐẠT / KHÔNG ĐẠT) đều tính từ đây.
type Status string

const (
	Queued       Status = "queued"        // Academic đã ghi sự kiện vào outbox (CSDL), chờ relay gửi
	Published    Status = "published"     // relay của Academic gửi thành công (broker đã xác nhận)
	Received     Status = "received"      // consumer nhận, bắt đầu xử lý
	Processed    Status = "processed"     // xử lý xong và đã ack
	Rejected     Status = "rejected"      // sai hợp đồng → dead-letter queue
	Requeued     Status = "requeued"      // lỗi xử lý lần đầu → trả lại queue để thử lại
	DeadLettered Status = "dead-lettered" // lỗi xử lý lặp lại → dead-letter queue
	Duplicate    Status = "duplicate"     // sự kiện đã được xử lý trước đó (idempotent consumer) → bỏ qua, ack
	Subscribed   Status = "subscribed"    // consumer bắt đầu đọc queue (kèm binding key ở kịch bản ii)
)

const (
	ScenarioWork   = "work"   // kịch bản (i): một queue, nhiều worker
	ScenarioPubSub = "pubsub" // kịch bản (ii): mỗi subscriber một queue

	NoteMalformed = "malformed" // Academic đánh dấu thông điệp cố ý gửi sai hợp đồng
)

// Record: một dòng nhật ký (một dòng JSON trong file .jsonl).
//
// VÌ SAO JSON LINES, MỖI TIẾN TRÌNH MỘT FILE:
//   - Ghi nối tiếp một dòng là xong, không cần CSDL hay khóa giữa các tiến trình.
//   - Đọc lại chỉ cần ghép các file rồi sắp theo thời gian (ReadAll).
//   - Dashboard đọc phần mới thêm vào cuối file (tail) để đẩy lên web tức thì.
type Record struct {
	Time        time.Time `json:"ts"`
	Service     string    `json:"service"`  // ứng dụng: academic, finance-worker, finance, ...
	Instance    string    `json:"instance"` // tiến trình: W1, W2, ... (bằng Service nếu chỉ chạy một)
	Scenario    string    `json:"scenario"`
	Queue       string    `json:"queue,omitempty"`
	EventID     string    `json:"event_id"`
	EventType   string    `json:"event_type,omitempty"` // student.enrolled, student.dropped
	Status      Status    `json:"status"`
	Redelivered bool      `json:"redelivered,omitempty"` // RabbitMQ giao lại (lần trước chưa được ack)
	Note        string    `json:"note,omitempty"`
	StudentID   string    `json:"student_id,omitempty"` // để trang web hiển thị; rỗng nếu thông điệp hỏng
	CourseID    string    `json:"course_id,omitempty"`

	// Chỉ có ở bản ghi "subscribed": mẫu binding consumer đăng ký, và queue có phải vừa được tạo mới
	// hay không (subscriber tham gia lần đầu → chỉ nhận sự kiện phát SAU thời điểm này).
	Binding  string `json:"binding,omitempty"`
	NewQueue bool   `json:"new_queue,omitempty"`
}

// Log: file nhật ký của một tiến trình.
type Log struct {
	// mu: một tiến trình có thể ghi từ nhiều goroutine (vd relay và HTTP handler của Academic);
	// khóa để hai dòng không bị trộn vào nhau.
	mu sync.Mutex
	// f: mở ở chế độ O_APPEND, ghi thẳng không qua bộ đệm.
	f *os.File
}

// Open mở (hoặc tạo) file <dir>/<name>.jsonl ở chế độ ghi nối tiếp.
// Mỗi tiến trình một file riêng nên không bao giờ có hai tiến trình cùng ghi một file.
func Open(dir, name string) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("tạo thư mục log: %w", err)
	}
	f, err := os.OpenFile(filepath.Join(dir, name+".jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("mở file log: %w", err)
	}
	return &Log{f: f}, nil
}

// Write ghi thẳng xuống file (os.File không có bộ đệm), nên kể cả khi tiến trình
// chết ngay sau đó – như trong test "worker chết giữa chừng" – bản ghi vẫn còn.
func (l *Log) Write(r Record) {
	if r.Time.IsZero() {
		r.Time = time.Now()
	}
	b, err := json.Marshal(r)
	if err != nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	_, _ = l.f.Write(append(b, '\n'))
}

func (l *Log) Close() error { return l.f.Close() }

// ReadAll đọc mọi file *.jsonl trong dir, sắp xếp theo thời gian.
func ReadAll(dir string) ([]Record, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	if err != nil {
		return nil, err
	}
	var out []Record
	for _, path := range files {
		recs, err := readFile(path)
		if err != nil {
			return nil, err
		}
		out = append(out, recs...)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Time.Before(out[j].Time) })
	return out, nil
}

// readFile đọc một file .jsonl, mỗi dòng một Record.
// Dòng hỏng (vd dòng cuối đang ghi dở khi đọc) bị bỏ qua thay vì làm hỏng cả lần đọc.
func readFile(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Record
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var r Record
		if json.Unmarshal(sc.Bytes(), &r) == nil {
			out = append(out, r)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("đọc %s: %w", path, err)
	}
	return out, nil
}
