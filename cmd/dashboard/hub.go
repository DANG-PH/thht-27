package main

import (
	"bytes"
	"encoding/json"
	"sync"

	"nmtht/chude07/internal/evidence"
)

// maxHistory: số bản ghi gần nhất gửi cho trình duyệt khi vừa mở trang.
const maxHistory = 3000

// hub giữ lịch sử bản ghi và danh sách trình duyệt đang kết nối, phát mỗi bản ghi mới tới tất cả.
//
// MÔ HÌNH (giống hub WebSocket của game-service-go, nhưng một chiều qua SSE):
//
//	runTailer ──publishRecords──► hub ──► mỗi trình duyệt một kênh (clients) ──► handler stream ghi ra HTTP
//	runQueuePoller ─publishQueues─┘
//
// Trình duyệt mới mở trang nhận "snapshot" (lịch sử gần nhất) rồi các bản ghi mới; nhờ vậy mở trang giữa
// chừng vẫn thấy đủ dữ liệu.
type hub struct {
	// mu bảo vệ mọi trường bên dưới: tailer, poller và các handler HTTP chạy ở goroutine khác nhau.
	mu sync.Mutex
	// records: tối đa maxHistory bản ghi gần nhất, gửi làm "snapshot" cho trình duyệt mới.
	records []evidence.Record
	queues  []byte // JSON số liệu queue gần nhất
	// clients: mỗi trình duyệt đang mở trang một kênh; broadcastLocked bỏ khung nếu kênh đầy.
	clients map[chan []byte]struct{}
}

// newHub: chưa có lịch sử, chưa có trình duyệt nào.
func newHub() *hub {
	return &hub{clients: map[chan []byte]struct{}{}}
}

// publishRecords: thêm bản ghi mới vào lịch sử (cắt bớt nếu quá maxHistory) và phát từng bản ghi
// tới mọi trình duyệt dưới dạng sự kiện SSE "record" – mỗi bản ghi thành một hình chạy trên sơ đồ.
func (h *hub) publishRecords(rs []evidence.Record) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, rs...)
	if over := len(h.records) - maxHistory; over > 0 {
		h.records = append([]evidence.Record(nil), h.records[over:]...)
	}
	for _, r := range rs {
		b, err := json.Marshal(r)
		if err == nil {
			h.broadcastLocked(sseFrame("record", b))
		}
	}
}

// resetRecords: thư mục logs/ bị xóa để chạy lại từ đầu → trình duyệt cũng xóa dữ liệu cũ.
func (h *hub) resetRecords() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = nil
	h.broadcastLocked(sseFrame("reset", []byte("{}")))
}

// publishQueues: phát số liệu queue / binding / outbox mới (sự kiện SSE "queues"), poller gọi mỗi giây.
func (h *hub) publishQueues(payload []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if bytes.Equal(payload, h.queues) {
		return // không đổi thì không gửi lại
	}
	h.queues = payload
	h.broadcastLocked(sseFrame("queues", payload))
}

// currentQueues: số liệu queue gần nhất, cho GET /api/queues (không cần mở SSE).
func (h *hub) currentQueues() []byte {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.queues
}

// subscribe đăng ký một trình duyệt mới. Ảnh chụp lịch sử và việc đăng ký nằm trong cùng
// một lần khóa, nên không bản ghi nào lọt giữa "lịch sử" và "bản ghi mới".
func (h *hub) subscribe() (ch chan []byte, initial [][]byte, cancel func()) {
	h.mu.Lock()
	defer h.mu.Unlock()

	records := h.records
	if records == nil {
		records = []evidence.Record{}
	}
	snap, _ := json.Marshal(records)
	initial = [][]byte{sseFrame("snapshot", snap)}
	if h.queues != nil {
		initial = append(initial, sseFrame("queues", h.queues))
	}

	ch = make(chan []byte, 512)
	h.clients[ch] = struct{}{}
	cancel = func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.clients, ch)
	}
	return ch, initial, cancel
}

// broadcastLocked gửi không chặn: trình duyệt nào đọc chậm (bộ đệm đầy) thì bỏ khung đó,
// để một trình duyệt chậm không làm treo cả dashboard.
func (h *hub) broadcastLocked(frame []byte) {
	for c := range h.clients {
		select {
		case c <- frame:
		default:
		}
	}
}

// sseFrame đóng gói một sự kiện theo định dạng Server-Sent Events.
// JSON từ json.Marshal không chứa ký tự xuống dòng nên nằm gọn trên một dòng "data:".
func sseFrame(event string, data []byte) []byte {
	var b bytes.Buffer
	b.WriteString("event: ")
	b.WriteString(event)
	b.WriteString("\ndata: ")
	b.Write(data)
	b.WriteString("\n\n")
	return b.Bytes()
}
