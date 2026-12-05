package main

// Test lab is opt-in and independent of Academic, its DBs and the live broker.
// Only a fixed reviewed command is executed; the request contains no command.
import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sync"
	"time"
)

type testLab struct {
	mu        sync.Mutex
	root      string
	running   bool
	lastStart time.Time
}

func (lab *testLab) status(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if os.Getenv("TESTLAB_ENABLED") != "1" {
		writeJSON(w, 200, map[string]any{"status": "disabled", "error": "Máy chủ chưa bật môi trường kiểm thử riêng."})
		return
	}
	data, err := os.ReadFile(filepath.Join(lab.root, ".testlab/status.json"))
	if os.IsNotExist(err) {
		writeJSON(w, 200, map[string]any{"status": "idle", "results": map[string]string{}})
		return
	}
	if err != nil || !json.Valid(data) {
		writeJSON(w, 503, map[string]string{"error": "Chưa đọc được trạng thái kiểm thử."})
		return
	}
	if code := r.URL.Query().Get("case"); code != "" {
		if !regexp.MustCompile(`^(T([1-9]|10|12|13)|T11[ab]|output)$`).MatchString(code) {
			http.Error(w, "Unknown case", 400)
			return
		}
		var state struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(data, &state) != nil || !regexp.MustCompile(`^[a-f0-9]{16}$`).MatchString(state.ID) {
			http.Error(w, "No test job", 404)
			return
		}
		f, err := os.Open(filepath.Join(lab.root, ".testlab", state.ID, code+".txt"))
		if err != nil {
			http.Error(w, "Chưa có nhật ký cho ca này.", 404)
			return
		}
		defer f.Close()
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		// Evidence may be large; only a bounded log is served to the browser.
		buf := make([]byte, 256*1024)
		n, _ := f.Read(buf)
		_, _ = w.Write(buf[:n])
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(data)
}

func (lab *testLab) start(w http.ResponseWriter, r *http.Request) {
	origin := r.Header.Get("Origin")
	allowed := os.Getenv("TESTLAB_ORIGIN")
	if allowed == "" {
		allowed = "https://thht27.dangpham.id.vn"
	}
	if origin != allowed && origin != "http://localhost:3000" {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "Chỉ khởi động từ trang kiểm thử của dự án."})
		return
	}
	if os.Getenv("TESTLAB_ENABLED") != "1" {
		writeJSON(w, 503, map[string]string{"error": "Chưa bật môi trường kiểm thử riêng."})
		return
	}
	lab.mu.Lock()
	defer lab.mu.Unlock()
	if lab.running {
		writeJSON(w, 409, map[string]string{"error": "Bộ kiểm thử đang chạy. Bạn có thể theo dõi tiến độ hiện tại."})
		return
	}
	if time.Since(lab.lastStart) < 2*time.Minute {
		writeJSON(w, 429, map[string]string{"error": "Chờ hai phút giữa hai lần khởi động bộ kiểm thử."})
		return
	}
	// A process from a previous Dashboard instance owns the Python lock. Do not
	// overwrite its progress if it is still active.
	if data, err := os.ReadFile(filepath.Join(lab.root, ".testlab/status.json")); err == nil {
		var old struct {
			Status  string `json:"status"`
			Started int64  `json:"started_at"`
		}
		_ = json.Unmarshal(data, &old)
		if old.Status == "running" && time.Now().Unix()-old.Started < 1260 {
			writeJSON(w, 409, map[string]string{"error": "Bộ kiểm thử đang chạy trên máy chủ."})
			return
		}
	}
	id := make([]byte, 8)
	if _, err := rand.Read(id); err != nil {
		writeJSON(w, 500, map[string]string{"error": "Không tạo được lần kiểm thử."})
		return
	}
	job := hex.EncodeToString(id)
	// Publish the new job before spawning: an early Python/Docker startup
	// failure must never expose the previous job's green verdict as this one.
	dir := filepath.Join(lab.root, ".testlab")
	state, _ := json.Marshal(map[string]any{"id": job, "status": "running", "phase": "Đang khởi động môi trường riêng", "started_at": time.Now().Unix(), "results": map[string]string{}})
	if err := os.MkdirAll(dir, 0700); err != nil {
		writeJSON(w, 503, map[string]string{"error": "Không tạo được thư mục kiểm thử."})
		return
	}
	if err := os.WriteFile(filepath.Join(dir, "status.tmp"), state, 0600); err != nil {
		writeJSON(w, 503, map[string]string{"error": "Không lưu được trạng thái kiểm thử."})
		return
	}
	if err := os.Rename(filepath.Join(dir, "status.tmp"), filepath.Join(dir, "status.json")); err != nil {
		writeJSON(w, 503, map[string]string{"error": "Không lưu được trạng thái kiểm thử."})
		return
	}
	cmd := exec.Command("python3", filepath.Join(lab.root, "scripts/testlab.py"), job)
	cmd.Dir = lab.root
	if err := cmd.Start(); err != nil {
		lab.failUnfinished(job)
		writeJSON(w, 503, map[string]string{"error": "Không khởi động được bộ kiểm thử."})
		return
	}
	lab.running = true
	lab.lastStart = time.Now()
	go func() {
		if cmd.Wait() != nil {
			lab.failUnfinished(job)
		}
		lab.mu.Lock()
		lab.running = false
		lab.mu.Unlock()
	}()
	writeJSON(w, 202, map[string]string{"id": job, "status": "running"})
}

func (lab *testLab) failUnfinished(job string) {
	path := filepath.Join(lab.root, ".testlab/status.json")
	data, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var state map[string]any
	if json.Unmarshal(data, &state) != nil || state["id"] != job || state["status"] != "running" {
		return
	}
	state["status"] = "failed"
	state["finished_at"] = time.Now().Unix()
	state["error"] = "Tiến trình kiểm thử dừng trước khi hoàn tất. Cần kiểm tra máy chủ, chưa thể kết luận đạt."
	data, _ = json.Marshal(state)
	if os.WriteFile(path+".tmp", data, 0600) == nil {
		_ = os.Rename(path+".tmp", path)
	}
}
