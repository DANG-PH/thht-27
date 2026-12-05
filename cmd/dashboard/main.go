// Dashboard – dịch vụ CHỈ ĐỌC phục vụ trang web demo.
//
//	GET  /api/stream   Server-Sent Events: lịch sử + bản ghi mới từ logs/*.jsonl, số liệu queue và binding mỗi giây
//	GET  /api/queues   số liệu queue và binding hiện tại (JSON)
//	POST /api/send     chuyển tiếp yêu cầu gửi sang Academic (Academic chạy với -serve)
//	GET  /api/dead-letters  các tin đang nằm trong hộp lỗi academic.dead-letter (đọc rồi trả lại, không lấy mất)
//
// Dashboard không publish hay consume thông điệp nào: nó đọc file log mà các service vốn đã ghi
// và hỏi RabbitMQ Management API. Tắt dashboard không ảnh hưởng luồng tích hợp.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"nmtht/chude07/internal/config"
)

// main khởi động dashboard theo thứ tự:
//
//  1. Đọc cấu hình (.env) và cờ dòng lệnh.
//  2. Tạo hub – nơi giữ lịch sử và phát tin cho mọi trình duyệt đang mở trang.
//  3. Chạy hai goroutine nạp dữ liệu vào hub:
//     - runTailer: đọc dòng mới trong logs/*.jsonl (sự kiện đã gửi, đã nhận, đã xử lý...)
//     - runQueuePoller: mỗi giây hỏi RabbitMQ số thông điệp trong từng queue và hỏi Academic outbox còn bao nhiêu.
//  4. Mở HTTP server. Ctrl+C / SIGTERM → hủy ctx → hai goroutine dừng, các kết nối SSE đóng, server tắt.
func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	addr := flag.String("addr", "127.0.0.1:8080", "địa chỉ lắng nghe")
	academicURL := flag.String("academic", "http://127.0.0.1:8081", "địa chỉ Academic (chạy với -serve)")
	mgmtURL := flag.String("mgmt", cfg.Mgmt.URL, "địa chỉ RabbitMQ Management API")
	allowOrigin := flag.String("allow-origin", "*", "giá trị header Access-Control-Allow-Origin cho trang web")
	maxN := flag.Int("max-n", 200, "số sự kiện tối đa cho mỗi lần gửi từ trang web")
	perMinute := flag.Int("send-per-minute", 0, "số lần gửi tối đa mỗi phút cho toàn trang (0 = không giới hạn); bật khi trang công khai")
	flag.Parse()

	log.SetFlags(log.Ltime | log.Lmicroseconds)
	log.SetPrefix("[dashboard] ")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	h := newHub()
	go runTailer(ctx, cfg.LogDir, h)
	go runQueuePoller(ctx, h, *mgmtURL, cfg.Mgmt.User, cfg.Mgmt.Pass, strings.TrimRight(*academicURL, "/"))

	s := &server{
		hub:         h,
		academicURL: strings.TrimRight(*academicURL, "/"),
		client:      &http.Client{Timeout: 60 * time.Second},
		maxN:        *maxN,
		limit:       newLimiter(*perMinute),
		mgmtURL:     *mgmtURL,
		mgmtUser:    cfg.Mgmt.User,
		mgmtPass:    cfg.Mgmt.Pass,
		mgmtClient:  &http.Client{Timeout: 3 * time.Second},
		academicDB:  cfg.AcademicDB, financeDB: cfg.FinanceDB, logDir: cfg.LogDir,
	}
	mux := http.NewServeMux()
	root, err := os.Getwd()
	if err != nil {
		log.Fatal(err)
	}
	lab := &testLab{root: root}
	mux.HandleFunc("GET /api/tests", lab.status)
	mux.HandleFunc("POST /api/tests", lab.start)
	mux.HandleFunc("GET /api/stream", s.stream)
	mux.HandleFunc("GET /api/queues", s.queues)
	mux.HandleFunc("GET /api/runs", s.runs)
	mux.HandleFunc("POST /api/send", s.send)
	mux.HandleFunc("GET /api/catalog", s.catalog)
	mux.HandleFunc("GET /api/dead-letters", s.deadLetters)
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	srv := &http.Server{
		Addr:              *addr,
		Handler:           withCORS(*allowOrigin, mux),
		ReadHeaderTimeout: 5 * time.Second,
		// Request context kế thừa ctx: khi nhấn Ctrl+C, các kết nối SSE đang mở tự kết thúc.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("đang chạy tại http://%s (đọc %s/, Academic %s, Management API %s)",
		*addr, cfg.LogDir, s.academicURL, *mgmtURL)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

// server gom những thứ các HTTP handler cần dùng chung.
type server struct {
	academicDB, financeDB, logDir string
	hub                           *hub         // nguồn dữ liệu cho /api/stream và /api/queues
	academicURL                   string       // /api/send và /api/catalog chuyển tiếp sang đây
	client                        *http.Client // dùng để gọi Academic
	maxN                          int          // chặn trên số sự kiện một lần gửi (trang web không gửi được 1 triệu)
	limit                         *limiter     // nil = không giới hạn số lần gửi

	// Management API, cho tab Hộp lỗi (xem deadletter.go).
	mgmtURL, mgmtUser, mgmtPass string
	mgmtClient                  *http.Client
	dlq                         deadLetterCache
}

// stream giữ kết nối mở và đẩy sự kiện xuống trình duyệt theo chuẩn Server-Sent Events.
//
// SSE là HTTP thường, phản hồi không bao giờ kết thúc; mỗi tin là vài dòng văn bản, cách nhau một dòng trống:
//
//	event: record
//	data: {"service":"finance-worker","status":"processed",...}
//
// Trình duyệt mở bằng new EventSource(url) và tự kết nối lại nếu đứt. Chỉ cần đẩy một chiều
// (server → trình duyệt) nên dùng SSE, đơn giản hơn WebSocket.
//
// CÁC BƯỚC:
//  1. Đăng ký với hub: nhận lịch sử hiện có (initial) và một kênh cho tin mới.
//  2. Gửi lịch sử trước để trang mới mở thấy ngay những gì đã xảy ra.
//  3. Lặp: có tin mới thì gửi; 15 giây không có gì thì gửi dòng ping; trình duyệt đóng trang thì thoát.
func (s *server) stream(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming không được hỗ trợ", http.StatusInternalServerError)
		return
	}
	hdr := w.Header()
	hdr.Set("Content-Type", "text/event-stream")
	hdr.Set("Cache-Control", "no-cache")
	hdr.Set("Connection", "keep-alive")

	ch, initial, cancel := s.hub.subscribe()
	defer cancel()
	for _, frame := range initial {
		if _, err := w.Write(frame); err != nil {
			return
		}
	}
	flusher.Flush()

	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case frame := <-ch:
			if _, err := w.Write(frame); err != nil {
				return
			}
			flusher.Flush()
		case <-ping.C:
			// Dòng chú thích giữ kết nối không bị proxy hay trình duyệt đóng vì im lặng quá lâu.
			if _, err := w.Write([]byte(": ping\n\n")); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

// queues trả số liệu queue mới nhất mà runQueuePoller đã lấy (không gọi RabbitMQ mỗi lần có request).
func (s *server) queues(w http.ResponseWriter, r *http.Request) {
	payload := s.hub.currentQueues()
	if payload == nil {
		payload = []byte(`{"queues":[],"error":"chưa lấy được số liệu queue"}`)
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(payload)
}

// send chuyển tiếp yêu cầu gửi sang Academic. Trang web chỉ cần biết một địa chỉ là dashboard.
//
// VÌ SAO KHÔNG CHO TRÌNH DUYỆT GỌI THẲNG ACADEMIC:
//
//	Academic chỉ nghe ở 127.0.0.1, không mở ra Internet. Mọi lượt gửi từ trang công khai đi qua đây,
//	nên chỉ cần một chỗ chặn: giới hạn số sự kiện mỗi lần (maxN) và số lần gửi mỗi phút (limiter).
//
// CÁC BƯỚC:
//  1. Đọc body (tối đa 4 KB – yêu cầu hợp lệ chỉ vài chục byte).
//  2. Chỉ đọc trường n để kiểm tra; các trường khác để Academic tự kiểm tra.
//  3. Hết lượt gửi → 429.
//  4. Gửi nguyên body sang Academic, trả nguyên mã và nội dung Academic trả về (202, 400...).
func (s *server) send(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 4096))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var payload struct {
		N int `json:"n"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body JSON không hợp lệ"})
		return
	}
	if payload.N > s.maxN {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("mỗi lần gửi tối đa %d sự kiện", s.maxN)})
		return
	}
	if !s.limit.allow() {
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "gửi quá nhiều lần, chờ vài giây rồi thử lại"})
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, s.academicURL+"/api/enroll", bytes.NewReader(body))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{
			"error": "không gọi được Academic tại " + s.academicURL + " – đã chạy `go run ./cmd/academic -serve 127.0.0.1:8081` chưa?",
		})
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// catalog chuyển tiếp danh mục sinh viên/học phần từ Academic cho cổng đăng ký trên web.
func (s *server) catalog(w http.ResponseWriter, r *http.Request) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, s.academicURL+"/api/catalog", nil)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	resp, err := s.client.Do(req)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "không gọi được Academic tại " + s.academicURL})
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// withCORS thêm header CORS để trang web chạy ở địa chỉ khác (vd npm run dev cổng 3000) vẫn gọi được API.
// Trình duyệt gửi OPTIONS hỏi trước khi POST (preflight) → trả 204 luôn, không vào handler.
func withCORS(origin string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// writeJSON trả v dưới dạng JSON kèm mã HTTP status.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
