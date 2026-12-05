package main

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLabStartupFailureCannotReuseOldPass(t *testing.T) {
	t.Setenv("TESTLAB_ENABLED", "1")
	t.Setenv("PATH", t.TempDir())
	root := t.TempDir()
	dir := filepath.Join(root, ".testlab")
	_ = os.MkdirAll(dir, 0700)
	_ = os.WriteFile(filepath.Join(dir, "status.json"), []byte(`{"id":"abcdef0123456789","status":"passed","results":{"T6":"pass"}}`), 0600)
	lab := &testLab{root: root}
	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/api/tests", nil)
	req.Header.Set("Origin", "https://thht27.dangpham.id.vn")
	lab.start(w, req)
	if w.Code != 503 {
		t.Fatalf("status %d", w.Code)
	}
	data, _ := os.ReadFile(filepath.Join(dir, "status.json"))
	var state map[string]any
	_ = json.Unmarshal(data, &state)
	if state["status"] != "failed" || state["id"] == "abcdef0123456789" {
		t.Fatalf("reused previous verdict: %s", data)
	}
}

func TestLabDisabledDoesNotExecute(t *testing.T) {
	t.Setenv("TESTLAB_ENABLED", "0")
	lab := &testLab{root: t.TempDir()}
	w := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/api/tests", nil)
	req.Header.Set("Origin", "https://thht27.dangpham.id.vn")
	lab.start(w, req)
	if w.Code != 503 {
		t.Fatalf("status %d", w.Code)
	}
	if _, err := os.Stat(filepath.Join(lab.root, ".testlab")); !os.IsNotExist(err) {
		t.Fatal("disabled lab created state")
	}
}

func TestLabRejectsEvidenceTraversal(t *testing.T) {
	t.Setenv("TESTLAB_ENABLED", "1")
	root := t.TempDir()
	_ = os.Mkdir(filepath.Join(root, ".testlab"), 0700)
	_ = os.WriteFile(filepath.Join(root, ".testlab/status.json"), []byte(`{"id":"abcdef0123456789","status":"passed"}`), 0600)
	lab := &testLab{root: root}
	for _, path := range []string{"/api/tests?case=..%2F.env", "/api/tests?case=T14", "/api/tests?case=T11"} {
		w := httptest.NewRecorder()
		lab.status(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 400 {
			t.Fatalf("%s: %d", path, w.Code)
		}
	}
}

func TestLabReturnsRealEvidenceAndDoesNotStartDuplicate(t *testing.T) {
	t.Setenv("TESTLAB_ENABLED", "1")
	root := t.TempDir()
	dir := filepath.Join(root, ".testlab", "abcdef0123456789")
	_ = os.MkdirAll(dir, 0700)
	_ = os.WriteFile(filepath.Join(root, ".testlab/status.json"), []byte(`{"id":"abcdef0123456789","status":"passed","results":{"T6":"fail"}}`), 0600)
	_ = os.WriteFile(filepath.Join(dir, "T6.txt"), []byte("Audit did not receive the new event"), 0600)
	lab := &testLab{root: root, running: true}
	w := httptest.NewRecorder()
	lab.status(w, httptest.NewRequest("GET", "/api/tests?case=T6", nil))
	if w.Code != 200 || !strings.Contains(w.Body.String(), "did not receive") {
		t.Fatal(w.Body.String())
	}
	w = httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/api/tests", nil)
	req.Header.Set("Origin", "https://thht27.dangpham.id.vn")
	lab.start(w, req)
	if w.Code != 409 {
		t.Fatalf("duplicate status %d", w.Code)
	}
}

func TestLabRejectsInvalidSelection(t *testing.T) {
	t.Setenv("TESTLAB_ENABLED", "1")
	lab := &testLab{root: t.TempDir()}
	for _, body := range []string{`{"case":"../../.env"}`, `{"case":"T99"}`, `{"command":"anything"}`} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/api/tests", strings.NewReader(body))
		r.Header.Set("Origin", "https://thht27.dangpham.id.vn")
		lab.start(w, r)
		if w.Code != 400 {
			t.Fatalf("%s returned %d", body, w.Code)
		}
	}
}

func TestLabSelectedRunKeepsOtherResultsAndOriginalLogs(t *testing.T) {
	t.Setenv("TESTLAB_ENABLED", "1")
	root := t.TempDir()
	dir := filepath.Join(root, ".testlab")
	_ = os.MkdirAll(filepath.Join(dir, "1111111111111111"), 0700)
	_ = os.WriteFile(filepath.Join(dir, "status.json"), []byte(`{"id":"1111111111111111","status":"passed","results":{"T1":"pass","T6":"pass"},"finished_at":100}`), 0600)
	_ = os.WriteFile(filepath.Join(dir, "1111111111111111/T1.txt"), []byte("Original T1 evidence"), 0600)
	lab := &testLab{root: root}
	old, _ := os.ReadFile(filepath.Join(dir, "status.json"))
	if err := lab.remember(old); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dir, "status.json"), []byte(`{"id":"2222222222222222","status":"passed","selection":"T6","requested_cases":["T6"],"results":{"T6":"fail"},"finished_at":200}`), 0600)
	w := httptest.NewRecorder()
	lab.status(w, httptest.NewRequest("GET", "/api/tests", nil))
	var state struct {
		History map[string]caseRun `json:"case_runs"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &state)
	if state.History["T1"].Job != "1111111111111111" || state.History["T6"].Verdict != "fail" || state.History["T6"].Job != "2222222222222222" {
		t.Fatal(w.Body.String())
	}
	w = httptest.NewRecorder()
	lab.status(w, httptest.NewRequest("GET", "/api/tests?case=T1&job=1111111111111111", nil))
	if !strings.Contains(w.Body.String(), "Original T1 evidence") {
		t.Fatal(w.Body.String())
	}
}
