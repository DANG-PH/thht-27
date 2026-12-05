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
