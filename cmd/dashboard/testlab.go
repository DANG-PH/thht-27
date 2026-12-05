package main

// Test lab is opt-in and independent of Academic, its DBs and the live broker.
// Only a fixed reviewed command is executed; the request contains no command.
import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sync"
	"time"
)

var labCases = []string{"T1", "T2", "T3", "T4", "T5", "T6", "T7", "T8", "T9", "T10", "T11a", "T11b", "T12", "T13"}

func validLabCase(code string) bool {
	for _, c := range labCases {
		if c == code {
			return true
		}
	}
	return false
}

type caseRun struct {
	Job      string `json:"job"`
	Verdict  string `json:"verdict"`
	Finished int64  `json:"finished_at"`
}

// Each row keeps its own last run; rerunning T6 must not reset the other rows
// or make their old logs point to the new T6-only job.
func (lab *testLab) history(data []byte) map[string]caseRun {
	out := map[string]caseRun{}
	if saved, err := os.ReadFile(filepath.Join(lab.root, ".testlab/cases.json")); err == nil {
		_ = json.Unmarshal(saved, &out)
	}
	var state struct {
		ID        string            `json:"id"`
		Status    string            `json:"status"`
		Results   map[string]string `json:"results"`
		Requested []string          `json:"requested_cases"`
		Finished  int64             `json:"finished_at"`
	}
	if json.Unmarshal(data, &state) != nil || state.ID == "" || state.Status == "running" {
		return out
	}
	for code, verdict := range state.Results {
		if validLabCase(code) {
			out[code] = caseRun{state.ID, verdict, state.Finished}
		}
	}
	if state.Status == "failed" {
		for _, code := range state.Requested {
			if _, ok := state.Results[code]; !ok && validLabCase(code) {
				out[code] = caseRun{state.ID, "incomplete", state.Finished}
			}
		}
	}
	return out
}

func (lab *testLab) remember(data []byte) error {
	encoded, _ := json.Marshal(lab.history(data))
	p := filepath.Join(lab.root, ".testlab/cases.json")
	if err := os.WriteFile(p+".tmp", encoded, 0600); err != nil {
		return err
	}
	return os.Rename(p+".tmp", p)
}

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
		if job := r.URL.Query().Get("job"); job != "" {
			if !regexp.MustCompile(`^[a-f0-9]{16}$`).MatchString(job) {
				http.Error(w, "Unknown job", 400)
				return
			}
			state.ID = job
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
	var state map[string]any
	_ = json.Unmarshal(data, &state)
	state["case_runs"] = lab.history(data)
	writeJSON(w, 200, state)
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
	var payload struct {
		Case string `json:"case"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil && err != io.EOF {
		writeJSON(w, 400, map[string]string{"error": "Yêu cầu kiểm thử không hợp lệ."})
		return
	}
	selected := payload.Case
	if selected == "" {
		selected = "all"
	}
	if selected != "all" && !validLabCase(selected) {
		writeJSON(w, 400, map[string]string{"error": "Mã ca kiểm thử không hợp lệ."})
		return
	}
	requested := labCases
	if selected != "all" {
		requested = []string{selected}
	}
	lab.mu.Lock()
	defer lab.mu.Unlock()
	if lab.running {
		writeJSON(w, 409, map[string]string{"error": "Bộ kiểm thử đang chạy. Bạn có thể theo dõi tiến độ hiện tại."})
		return
	}
	if time.Since(lab.lastStart) < 10*time.Second {
		writeJSON(w, 429, map[string]string{"error": "Chờ vài giây trước khi chạy lại ca kiểm thử."})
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
		if err := lab.remember(data); err != nil {
			writeJSON(w, 503, map[string]string{"error": "Không lưu được kết quả kiểm thử trước đó."})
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
	state, _ := json.Marshal(map[string]any{"id": job, "status": "running", "selection": selected, "requested_cases": requested, "phase": "Đang khởi động môi trường riêng", "started_at": time.Now().Unix(), "results": map[string]string{}})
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
	cmd := exec.Command("python3", filepath.Join(lab.root, "scripts/testlab.py"), job, selected)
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
		if data, err := os.ReadFile(filepath.Join(lab.root, ".testlab/status.json")); err == nil {
			_ = lab.remember(data)
		}
		lab.running = false
		lab.mu.Unlock()
	}()
	writeJSON(w, 202, map[string]any{"id": job, "status": "running", "selection": selected, "requested_cases": requested})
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
