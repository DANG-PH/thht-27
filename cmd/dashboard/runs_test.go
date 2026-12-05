package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"nmtht/chude07/internal/academic"
	academicdb "nmtht/chude07/internal/academic/sqlite"
	"nmtht/chude07/internal/evidence"
)

func runFixture(t *testing.T) *server {
	t.Helper()
	dir := t.TempDir()
	s := &server{academicDB: filepath.Join(dir, "academic.db"), financeDB: filepath.Join(dir, "finance.db"), logDir: filepath.Join(dir, "logs")}
	db, err := academicdb.Open(s.academicDB)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now()
	var messages []academic.OutboxMessage
	for _, id := range []string{"ev-abcd-001", "ev-abcd-002"} {
		messages = append(messages, academic.OutboxMessage{EventID: id, EventType: "student.enrolled", Mode: "work", Body: []byte(`{}`), StudentID: "SV001", CourseID: "TH301", CreatedAt: now})
	}
	if err := db.SaveWithOutbox(context.Background(), nil, messages); err != nil {
		t.Fatal(err)
	}
	batch, err := db.ClaimPending(context.Background(), "test", 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkPublished(context.Background(), batch[0].ID); err != nil {
		t.Fatal(err)
	}
	f, err := sql.Open("sqlite", s.financeDB)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Exec(`CREATE TABLE invoices(event_id TEXT); INSERT INTO invoices VALUES ('ev-abcd-001'),('ev-abcd-001')`); err != nil {
		t.Fatal(err)
	}
	log, err := evidence.Open(s.logDir, "finance-worker-W1")
	if err != nil {
		t.Fatal(err)
	}
	log.Write(evidence.Record{Service: "finance-worker", Instance: "W1", Scenario: "work", EventID: "ev-abcd-001", Status: evidence.Processed})
	log.Close()
	return s
}

func TestRunEvidenceIncludesUnpublishedAndTrueDuplicateInvoices(t *testing.T) {
	s := runFixture(t)
	w := httptest.NewRecorder()
	s.runs(w, httptest.NewRequest("GET", "/api/runs?scenario=work&run=abcd", nil))
	if w.Code != 200 {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
	var p runPayload
	if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	if len(p.Runs) != 1 || p.Runs[0].Count != 2 || len(p.Events) != 2 || !p.DatabaseVerified {
		t.Fatalf("incomplete manifest: %+v", p)
	}
	if p.Events[0].PublishedAt == nil || p.Events[1].PublishedAt != nil {
		t.Fatal("must distinguish published from queued")
	}
	if *p.Events[0].InvoiceCount != 2 || *p.Events[1].InvoiceCount != 0 {
		t.Fatal("must expose actual duplicate and missing invoice counts")
	}
	if len(p.Records) != 1 {
		t.Fatal("must include selected run log records")
	}
}

func TestRunEvidenceDoesNotCreateMissingDatabasesOrClaimVerification(t *testing.T) {
	s := runFixture(t)
	s.financeDB = filepath.Join(t.TempDir(), "missing.db")
	p, err := s.readRun(context.Background(), "work", "abcd")
	if err != nil || p.DatabaseVerified || p.DatabaseError == "" || p.Events[0].InvoiceCount != nil {
		t.Fatalf("p=%+v err=%v", p, err)
	}
	if _, err := os.Stat(s.financeDB); !os.IsNotExist(err) {
		t.Fatal("read-only endpoint created missing finance database")
	}
	s.academicDB = filepath.Join(t.TempDir(), "missing.db")
	w := httptest.NewRecorder()
	s.runs(w, httptest.NewRequest("GET", "/api/runs?scenario=work", nil))
	if w.Code != 503 {
		t.Fatalf("missing Academic status=%d", w.Code)
	}
	if _, err := os.Stat(s.academicDB); !os.IsNotExist(err) {
		t.Fatal("endpoint created missing academic database")
	}
}

func TestRunEvidenceRejectsInvalidSelectors(t *testing.T) {
	s := &server{}
	for _, url := range []string{"/api/runs?scenario=other", "/api/runs?scenario=work&run=../secret", "/api/runs?scenario=pubsub&run=a%25"} {
		w := httptest.NewRecorder()
		s.runs(w, httptest.NewRequest("GET", url, nil))
		if w.Code != 400 {
			t.Fatalf("%s returned %d", url, w.Code)
		}
	}
}

func TestRunHistoryNamesRegistrationCancellationAndFaultWithoutOverlappingCounts(t *testing.T) {
	s := runFixture(t)
	db, err := academicdb.Open(s.academicDB)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	messages := []academic.OutboxMessage{
		{EventID: "ev-cafe-001", EventType: "student.enrolled", Mode: "pubsub", Body: []byte(`{}`), CreatedAt: time.Now()},
		{EventID: "ev-cafe-002", EventType: "student.dropped", Mode: "pubsub", Body: []byte(`{}`), CreatedAt: time.Now()},
		{EventID: "ev-cafe-003", EventType: "student.enrolled", Mode: "pubsub", Body: []byte(`{}`), Note: evidence.NoteMalformed, CreatedAt: time.Now()},
	}
	if err := db.SaveWithOutbox(context.Background(), nil, messages); err != nil {
		t.Fatal(err)
	}
	p, err := s.readRun(context.Background(), "pubsub", "cafe")
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Runs) != 1 {
		t.Fatalf("wrong scenario history: %+v", p.Runs)
	}
	got := p.Runs[0]
	if got.Count != 3 || got.Enrolled != 1 || got.Dropped != 1 || got.Malformed != 1 {
		t.Fatalf("fault must not also count as registration: %+v", got)
	}
	p, err = s.readRun(context.Background(), "work", "abcd")
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Runs) != 1 || p.Runs[0].Enrolled != 2 || p.Runs[0].Malformed != 0 || p.Runs[0].Dropped != 0 {
		t.Fatalf("wrong normal history: %+v", p.Runs)
	}
}
