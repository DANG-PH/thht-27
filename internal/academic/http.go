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
//	GET  /api/outbox    số sự kiện còn chờ gửi trong outbox
//	GET  /api/health    kiểm tra sống
//
// Handler chỉ đổi HTTP ↔ Request/Result; nghiệp vụ nằm trong Sender.Send.
func NewHandler(sender *Sender, store Store) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/enroll", func(w http.ResponseWriter, r *http.Request) {
		var req Request
		// LimitReader: đọc tối đa 4 KB, body lớn hơn coi như sai (yêu cầu hợp lệ chỉ vài chục byte).
		if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "body JSON không hợp lệ: " + err.Error()})
			return
		}
		res, err := sender.Send(r.Context(), req)
		switch {
		case errors.Is(err, ErrInvalidRequest):
			// Lỗi do người gọi (mode lạ, quá nhiều sự kiện...) → 400, gửi lại y nguyên cũng vẫn lỗi.
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		case err != nil:
			// Chỉ còn lỗi CSDL của chính Academic. Broker ngừng KHÔNG làm yêu cầu lỗi: sự kiện nằm
			// trong outbox, Relay gửi bù khi broker sống lại.
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error(), "partial": res})
		default:
			// 202 Accepted: đã nhận và lưu bền; việc gửi lên broker diễn ra ngay sau đó (bất đồng bộ).
			writeJSON(w, http.StatusAccepted, res)
		}
	})
	mux.HandleFunc("GET /api/catalog", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, sender.Catalog())
	})
	// Dashboard hỏi mỗi giây để trang web hiện "outbox: N chờ gửi bù" – thấy được outbox giữ sự kiện
	// khi broker ngừng.
	mux.HandleFunc("GET /api/outbox", func(w http.ResponseWriter, r *http.Request) {
		n, err := store.CountPending(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]int{"pending": n})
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
		ReadHeaderTimeout: 5 * time.Second, // client gửi header quá chậm thì cắt, không giữ kết nối mãi
		// Mọi request kế thừa ctx: khi tắt chương trình, request đang chạy nhận được tín hiệu hủy.
		BaseContext: func(net.Listener) context.Context { return ctx },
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

// writeJSON trả v dưới dạng JSON kèm mã HTTP status.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
