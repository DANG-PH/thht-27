package main

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"nmtht/chude07/internal/evidence"
)

// This endpoint reads durable manifests, not just the bounded SSE window. Opening
// with mode=ro never creates a missing database or runs application migrations.
func readOnlyDB(path string) (*sql.DB, error) {
	if path == "" {
		return nil, fmt.Errorf("chưa cấu hình đường dẫn CSDL")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	u := url.URL{Scheme: "file", Path: abs}
	u.RawQuery = "mode=ro&_pragma=busy_timeout(3000)"
	return sql.Open("sqlite", u.String())
}

type runSummary struct {
	Run       string `json:"run"`
	Count     int    `json:"count"`
	CreatedAt int64  `json:"created_at"`
	Enrolled  int    `json:"enrolled"`
	Dropped   int    `json:"dropped"`
	Malformed int    `json:"malformed"`
}

type runEvent struct {
	ID           string `json:"event_id"`
	Type         string `json:"event_type"`
	Student      string `json:"student_id"`
	Course       string `json:"course_id"`
	Malformed    bool   `json:"malformed"`
	CreatedAt    int64  `json:"created_at"`
	PublishedAt  *int64 `json:"published_at"`
	InvoiceCount *int   `json:"invoice_count"`
}

// Totals are calculated from the full retained log, independently of selected run
// and the 3,000-record SSE window. They do not imply unique business side effects.
type diagramTotals struct {
	Published  int            `json:"published"`
	Processed  map[string]int `json:"processed"`
	Duplicates map[string]int `json:"duplicates"`
}

func countDiagramTotals(records []evidence.Record, scenario string) diagramTotals {
	out := diagramTotals{Processed: map[string]int{}, Duplicates: map[string]int{}}
	published := map[string]bool{}
	for _, r := range records {
		if r.Scenario != scenario {
			continue
		}
		if r.Service == "academic" {
			if r.Status == evidence.Published && r.EventID != "" {
				published[r.EventID] = true
			}
			continue
		}
		key := r.Service
		if scenario == evidence.ScenarioWork {
			if r.Service != "finance-worker" {
				continue
			}
			key = r.Instance
		}
		if r.Status == evidence.Processed {
			out.Processed[key]++
		}
		if r.Status == evidence.Duplicate {
			out.Duplicates[key]++
		}
	}
	out.Published = len(published)
	return out
}

type runPayload struct {
	Totals             diagramTotals     `json:"totals"`
	Runs               []runSummary      `json:"runs"`
	Run                string            `json:"run"`
	Scenario           string            `json:"scenario"`
	Events             []runEvent        `json:"events"`
	Records            []evidence.Record `json:"records"`
	DatabaseVerified   bool              `json:"database_verified"`
	DatabaseError      string            `json:"database_error,omitempty"`
	CheckedAt          time.Time         `json:"checked_at"`
	FirstPublicationAt *time.Time        `json:"first_publication_at,omitempty"`
}

var validRun = regexp.MustCompile(`^[a-fA-F0-9]{4,32}$`)

func (s *server) runs(w http.ResponseWriter, r *http.Request) {
	scenario, run := r.URL.Query().Get("scenario"), r.URL.Query().Get("run")
	if scenario != evidence.ScenarioWork && scenario != evidence.ScenarioPubSub || run != "" && !validRun.MatchString(run) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "scenario hoặc mã lần thử không hợp lệ"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	p, err := s.readRun(ctx, scenario, run)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Chưa đọc được bằng chứng bền vững. Kiểm tra Academic và đường dẫn CSDL trên Dashboard."})
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, p)
}

func (s *server) readRun(ctx context.Context, scenario, run string) (runPayload, error) {
	p := runPayload{Runs: []runSummary{}, Events: []runEvent{}, Records: []evidence.Record{}, Scenario: scenario, Run: run, CheckedAt: time.Now().UTC()}
	db, err := readOnlyDB(s.academicDB)
	if err != nil {
		return p, err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT substr(event_id,4,instr(substr(event_id,4),'-')-1) AS run,
		count(*), min(created_at),
        sum(CASE WHEN note = 'malformed' THEN 1 ELSE 0 END),
        sum(CASE WHEN note != 'malformed' AND event_type = 'student.enrolled' THEN 1 ELSE 0 END),
        sum(CASE WHEN note != 'malformed' AND event_type = 'student.dropped' THEN 1 ELSE 0 END)
        FROM outbox WHERE mode = ? GROUP BY run ORDER BY min(id) DESC LIMIT 50`, scenario)
	if err != nil {
		return p, err
	}
	for rows.Next() {
		var item runSummary
		if err := rows.Scan(&item.Run, &item.Count, &item.CreatedAt, &item.Malformed, &item.Enrolled, &item.Dropped); err != nil {
			rows.Close()
			return p, err
		}
		p.Runs = append(p.Runs, item)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return p, err
	}
	recs, err := evidence.ReadAll(s.logDir)
	if err != nil {
		return p, err
	}
	p.Totals = countDiagramTotals(recs, scenario)
	if run == "" && len(p.Runs) > 0 {
		run = p.Runs[0].Run
		p.Run = run
	}
	if run == "" {
		return p, nil
	}
	rows, err = db.QueryContext(ctx, `SELECT event_id,event_type,student_id,course_id,note,created_at,published_at
		FROM outbox WHERE mode=? AND event_id LIKE ? ORDER BY id`, scenario, "ev-"+run+"-%")
	if err != nil {
		return p, err
	}
	for rows.Next() {
		var e runEvent
		var note string
		var published sql.NullInt64
		if err := rows.Scan(&e.ID, &e.Type, &e.Student, &e.Course, &note, &e.CreatedAt, &published); err != nil {
			rows.Close()
			return p, err
		}
		e.Malformed = note == evidence.NoteMalformed
		if published.Valid {
			t := published.Int64
			e.PublishedAt = &t
		}
		p.Events = append(p.Events, e)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return p, err
	}
	for _, rec := range recs {
		if rec.Scenario == scenario && rec.Service == "academic" && rec.Status == evidence.Published && (p.FirstPublicationAt == nil || rec.Time.Before(*p.FirstPublicationAt)) {
			t := rec.Time
			p.FirstPublicationAt = &t
		}
		if rec.Scenario == scenario && (rec.Status == evidence.Subscribed || strings.HasPrefix(rec.EventID, "ev-"+run+"-")) {
			p.Records = append(p.Records, rec)
		}
	}
	if scenario == evidence.ScenarioWork {
		finance, err := readOnlyDB(s.financeDB)
		if err == nil {
			defer finance.Close()
			for i := range p.Events {
				var n int
				err = finance.QueryRowContext(ctx, `SELECT count(*) FROM invoices WHERE event_id=?`, p.Events[i].ID).Scan(&n)
				if err != nil {
					break
				}
				p.Events[i].InvoiceCount = &n
			}
		}
		p.DatabaseVerified = err == nil
		if err != nil {
			p.DatabaseError = "Chưa đọc được CSDL Finance; chưa thể kết luận không trùng hóa đơn."
			for i := range p.Events {
				p.Events[i].InvoiceCount = nil
			}
		}
	}
	return p, nil
}
