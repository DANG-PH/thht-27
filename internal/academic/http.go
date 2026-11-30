package academic

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"time"
)

// NewHandler tạo HTTP API của Academic (tầng transport, giống handler.go trong item-service-go):
//
//	POST /api/enroll    body {"mode":"work|pubsub","type":"enrolled|dropped","n":5,"bad":false,
//	                          "student_id":"SV001","course_id":"TH301","bad_only":false}
//	GET  /api/catalog   danh mục sinh viên / học phần (cho cổng đăng ký trên web)
//	GET  /api/health    kiểm tra sống
//
// Handler chỉ đổi HTTP ↔ Request/Result; nghiệp vụ gửi nằm trong Sender.Send.
func NewHandler(sender *Sender) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/enroll", func(w http.ResponseWriter, r *http.Request) {
		var req Request
		if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body JSON không hợp lệ: " + err.Error()})
			return
		}
		res, err := sender.Send(r.Context(), req)
		switch {
		case errors.Is(err, ErrInvalidRequest):
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		case err != nil:
			// Lỗi phía broker (RabbitMQ đang dừng...). Đây là điểm yếu của mọi kiến trúc dùng broker:
			// broker ngừng thì producer không gửi được. Trả kèm các sự kiện đã gửi được trước khi lỗi.
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": err.Error(), "partial": res})
		default:
			writeJSON(w, http.StatusOK, res)
		}
	})
	mux.HandleFunc("GET /api/catalog", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, sender.Catalog())
	})
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	return mux
}

// Serve chạy HTTP server tới khi ctx kết thúc, rồi tắt êm (chờ tối đa 3 giây cho yêu cầu đang xử lý).
func Serve(ctx context.Context, addr string, h http.Handler) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	log.Printf("chế độ HTTP: POST http://%s/api/enroll  body {\"mode\":\"work|pubsub\",\"type\":\"enrolled|dropped\",\"n\":5}", addr)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
