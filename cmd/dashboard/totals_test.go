package main

import (
	"context"
	"fmt"
	"nmtht/chude07/internal/evidence"
	"testing"
)

func TestCumulativeTotalsRemainIndependentOfSelectedRunAndSSEWindow(t *testing.T) {
	s := runFixture(t)
	log, err := evidence.Open(s.logDir, "academic-totals")
	if err != nil {
		t.Fatal(err)
	}
	// More events than the frontend SSE history can retain.
	for i := 0; i < 3005; i++ {
		log.Write(evidence.Record{Service: "academic", Scenario: "work", EventID: fmt.Sprintf("ev-ffff-%03d", i), Status: evidence.Published})
	}
	log.Close()
	for _, selected := range []string{"abcd", "ffff"} {
		p, err := s.readRun(context.Background(), "work", selected)
		if err != nil {
			t.Fatal(err)
		}
		if p.Totals.Published != 3005 || p.Totals.Processed["W1"] != 1 {
			t.Fatalf("selected=%s totals=%+v", selected, p.Totals)
		}
		if selected == "abcd" && len(p.Events) != 2 {
			t.Fatal("cumulative counters polluted selected-run manifest")
		}
	}
}

func TestDiagramTotalsSeparateScenariosCopiesAndIdempotentSkips(t *testing.T) {
	records := []evidence.Record{
		{Service: "academic", Scenario: "pubsub", EventID: "ev-abcd-001", Status: evidence.Published},
		{Service: "academic", Scenario: "pubsub", EventID: "ev-abcd-001", Status: evidence.Published},
		{Service: "finance", Scenario: "pubsub", EventID: "ev-abcd-001", Status: evidence.Processed},
		{Service: "notification", Scenario: "pubsub", EventID: "ev-abcd-001", Status: evidence.Processed},
		{Service: "audit", Scenario: "pubsub", EventID: "ev-abcd-001", Status: evidence.Processed},
		{Service: "finance", Scenario: "pubsub", EventID: "ev-abcd-001", Status: evidence.Duplicate},
		{Service: "finance-worker", Instance: "W1", Scenario: "work", EventID: "ev-eeee-001", Status: evidence.Processed},
	}
	p := countDiagramTotals(records, "pubsub")
	if p.Published != 1 || p.Processed["finance"] != 1 || p.Processed["notification"] != 1 || p.Processed["audit"] != 1 || p.Duplicates["finance"] != 1 || p.Processed["W1"] != 0 {
		t.Fatalf("wrong scenario/copy/skip totals: %+v", p)
	}
}

func TestDeadLetterReasonsComeFromOriginalRunLogs(t *testing.T) {
	p := deadLettersPayload{Messages: []deadLetter{{MessageID: "ev-old-bad", Queue: "finance.work"}, {MessageID: "ev-other-bad", Queue: "finance.work"}}}
	records := []evidence.Record{
		{Service: "academic", EventID: "ev-old-bad", Note: evidence.NoteMalformed},
		{Service: "finance-worker", EventID: "ev-old-bad", Queue: "finance.work", Status: evidence.Rejected, Note: "thiếu student_id\ncredits phải lớn hơn 0"},
	}
	attachDeadLetterDetails(&p, records)
	if !p.Messages[0].TestMessage || p.Messages[0].Detail != "thiếu student_id; credits phải lớn hơn 0" {
		t.Fatalf("missing exact reason: %+v", p)
	}
	if p.Messages[1].TestMessage {
		t.Fatal("must not infer a test solely from an ID suffix")
	}
}
