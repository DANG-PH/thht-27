package main

import (
	"bytes"
	"io"
	"sort"
	"strings"
	"testing"
	"time"

	"nmtht/chude07/internal/evidence"
	"nmtht/chude07/internal/finance"
)

const (
	work   = evidence.ScenarioWork
	pubsub = evidence.ScenarioPubSub
)

func rec(sec int, service, instance, scenario, id string, st evidence.Status, redelivered bool) evidence.Record {
	return evidence.Record{
		Time: time.Unix(int64(1_800_000_000+sec), 0), Service: service, Instance: instance,
		Scenario: scenario, EventID: id, Status: st, Redelivered: redelivered,
	}
}

func published(sec int, scenario, id string) evidence.Record {
	return rec(sec, "academic", "academic", scenario, id, evidence.Published, false)
}

func TestWorkCrashedWorkerStillCountsOnce(t *testing.T) {
	recs := []evidence.Record{
		published(0, work, "ev-aaaa-001"),
		published(0, work, "ev-aaaa-002"),
		rec(1, "finance-worker", "W1", work, "ev-aaaa-001", evidence.Received, false),
		rec(2, "finance-worker", "W1", work, "ev-aaaa-001", evidence.Processed, false),
		rec(1, "finance-worker", "W2", work, "ev-aaaa-002", evidence.Received, false), // W2 chết, chưa ack
		rec(5, "finance-worker", "W1", work, "ev-aaaa-002", evidence.Received, true),
		rec(6, "finance-worker", "W1", work, "ev-aaaa-002", evidence.Processed, true),
	}
	var out bytes.Buffer
	ok, err := reportWork(&out, recs, "", nil)
	if err != nil || !ok {
		t.Fatalf("ok=%v err=%v\n%s", ok, err, out.String())
	}
	if !strings.Contains(out.String(), "Được RabbitMQ giao lại: ev-aaaa-002") {
		t.Fatalf("thiếu dòng giao lại:\n%s", out.String())
	}
}

func TestWorkDuplicateFails(t *testing.T) {
	recs := []evidence.Record{
		published(0, work, "ev-aaaa-001"),
		rec(1, "finance-worker", "W1", work, "ev-aaaa-001", evidence.Processed, false),
		rec(2, "finance-worker", "W2", work, "ev-aaaa-001", evidence.Processed, true),
	}
	if ok, err := reportWork(io.Discard, recs, "", nil); err != nil || ok {
		t.Fatalf("xử lý 2 lần phải KHÔNG ĐẠT: ok=%v err=%v", ok, err)
	}
}

func TestWorkMissingFails(t *testing.T) {
	recs := []evidence.Record{
		published(0, work, "ev-aaaa-001"),
		published(0, work, "ev-aaaa-002"),
		rec(1, "finance-worker", "W1", work, "ev-aaaa-001", evidence.Processed, false),
	}
	if ok, err := reportWork(io.Discard, recs, "", nil); err != nil || ok {
		t.Fatalf("thiếu sự kiện phải KHÔNG ĐẠT: ok=%v err=%v", ok, err)
	}
}

func TestWorkPicksLatestRun(t *testing.T) {
	recs := []evidence.Record{
		published(0, work, "ev-old0-001"), // lần cũ, không ai xử lý
		published(10, work, "ev-new0-001"),
		rec(11, "finance-worker", "W1", work, "ev-new0-001", evidence.Processed, false),
	}
	if ok, err := reportWork(io.Discard, recs, "", nil); err != nil || !ok {
		t.Fatalf("phải chọn lần gửi mới nhất: ok=%v err=%v", ok, err)
	}
}

func TestPubSubEverySubscriberGetsCopy(t *testing.T) {
	recs := []evidence.Record{published(0, pubsub, "ev-bbbb-001"), published(0, pubsub, "ev-bbbb-002")}
	for _, s := range []string{"finance", "notification", "analytics"} {
		for _, id := range []string{"ev-bbbb-001", "ev-bbbb-002"} {
			recs = append(recs, rec(1, s, s, pubsub, id, evidence.Processed, false))
		}
	}
	if ok, err := reportPubSub(io.Discard, recs, ""); err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}

func TestPubSubMissingCopyFails(t *testing.T) {
	recs := []evidence.Record{
		published(0, pubsub, "ev-bbbb-001"),
		published(0, pubsub, "ev-bbbb-002"),
		rec(1, "finance", "finance", pubsub, "ev-bbbb-001", evidence.Processed, false),
		rec(1, "finance", "finance", pubsub, "ev-bbbb-002", evidence.Processed, false),
		rec(1, "notification", "notification", pubsub, "ev-bbbb-001", evidence.Processed, false),
	}
	if ok, err := reportPubSub(io.Discard, recs, ""); err != nil || ok {
		t.Fatalf("notification thiếu 1 bản sao phải KHÔNG ĐẠT: ok=%v err=%v", ok, err)
	}
}

func TestMalformedNotCountedAsMissing(t *testing.T) {
	bad := published(0, work, "ev-cccc-bad")
	bad.Note = evidence.NoteMalformed
	recs := []evidence.Record{
		published(0, work, "ev-cccc-001"),
		bad,
		rec(1, "finance-worker", "W1", work, "ev-cccc-001", evidence.Processed, false),
		rec(1, "finance-worker", "W2", work, "ev-cccc-bad", evidence.Rejected, false),
	}
	var out bytes.Buffer
	if ok, err := reportWork(&out, recs, "", nil); err != nil || !ok {
		t.Fatalf("ok=%v err=%v\n%s", ok, err, out.String())
	}
	if !strings.Contains(out.String(), "W2:rejected") {
		t.Fatalf("thiếu kết quả thông điệp sai hợp đồng:\n%s", out.String())
	}
}

func subscribed(sec int, service, binding string, newQueue bool) evidence.Record {
	r := rec(sec, service, service, pubsub, "", evidence.Subscribed, false)
	r.Binding, r.NewQueue = binding, newQueue
	return r
}

func publishedType(sec int, id, typ string) evidence.Record {
	r := published(sec, pubsub, id)
	r.EventType = typ
	return r
}

// Audit chỉ đăng ký student.enrolled: không nhận sự kiện hủy là ĐÚNG, không phải thiếu.
func TestPubSubRespectsBindings(t *testing.T) {
	recs := []evidence.Record{
		subscribed(0, "finance", "student.*", true),
		subscribed(0, "audit", "student.enrolled", true),
		publishedType(1, "ev-dddd-001", "student.enrolled"),
		publishedType(1, "ev-dddd-002", "student.dropped"),
		rec(2, "finance", "finance", pubsub, "ev-dddd-001", evidence.Processed, false),
		rec(2, "finance", "finance", pubsub, "ev-dddd-002", evidence.Processed, false),
		rec(2, "audit", "audit", pubsub, "ev-dddd-001", evidence.Processed, false),
	}
	for _, service := range []string{"notification", "analytics"} {
		recs = append(recs, subscribed(0, service, "student.*", true))
		recs = append(recs, rec(2, service, service, pubsub, "ev-dddd-001", evidence.Processed, false))
		recs = append(recs, rec(2, service, service, pubsub, "ev-dddd-002", evidence.Processed, false))
	}
	sort.SliceStable(recs, func(i, j int) bool { return recs[i].Time.Before(recs[j].Time) })

	var out bytes.Buffer
	if ok, err := reportPubSub(&out, recs, ""); err != nil || !ok {
		t.Fatalf("ok=%v err=%v\n%s", ok, err, out.String())
	}
	if !strings.Contains(out.String(), "– (không đăng ký)") || !strings.Contains(out.String(), "audit          1/1") {
		t.Fatalf("Audit phải có ô '– (không đăng ký)' và 1/1:\n%s", out.String())
	}
}

// Subscriber tham gia sau lần gửi: sự kiện cũ không tính là thiếu.
func TestPubSubLateSubscriberNotExpected(t *testing.T) {
	recs := []evidence.Record{
		subscribed(0, "finance", "student.*", true),
		publishedType(1, "ev-eeee-001", "student.enrolled"),
		rec(2, "finance", "finance", pubsub, "ev-eeee-001", evidence.Processed, false),
		subscribed(5, "audit", "student.enrolled", true),
	}
	for _, service := range []string{"notification", "analytics"} {
		recs = append(recs, subscribed(0, service, "student.*", true))
		recs = append(recs, rec(2, service, service, pubsub, "ev-eeee-001", evidence.Processed, false))
	}
	sort.SliceStable(recs, func(i, j int) bool { return recs[i].Time.Before(recs[j].Time) })

	var out bytes.Buffer
	if ok, err := reportPubSub(&out, recs, ""); err != nil || !ok {
		t.Fatalf("ok=%v err=%v\n%s", ok, err, out.String())
	}
	if !strings.Contains(out.String(), "· (chưa tham gia)") {
		t.Fatalf("thiếu ô chưa tham gia:\n%s", out.String())
	}
}

// Nhận sự kiện không đăng ký là lỗi định tuyến.
func TestPubSubUnexpectedDeliveryFails(t *testing.T) {
	recs := []evidence.Record{
		subscribed(0, "audit", "student.enrolled", true),
		publishedType(1, "ev-ffff-001", "student.dropped"),
		rec(2, "audit", "audit", pubsub, "ev-ffff-001", evidence.Processed, false),
	}
	if ok, err := reportPubSub(io.Discard, recs, ""); err != nil || ok {
		t.Fatalf("nhận sự kiện không đăng ký phải KHÔNG ĐẠT: ok=%v err=%v", ok, err)
	}
}

// Nhật ký ack chỉ ghi 1 lần xử lý, nhưng CSDL có 2 hóa đơn (worker chết sau khi lập, trước khi ack).
func TestWorkDuplicateInvoiceInDBFails(t *testing.T) {
	recs := []evidence.Record{
		published(0, work, "ev-gggg-001"),
		rec(1, "finance-worker", "W1", work, "ev-gggg-001", evidence.Received, false), // W1 lập xong rồi chết
		rec(3, "finance-worker", "W2", work, "ev-gggg-001", evidence.Received, true),
		rec(4, "finance-worker", "W2", work, "ev-gggg-001", evidence.Processed, true),
	}
	db := func(string) (map[string][]finance.Invoice, error) {
		return map[string][]finance.Invoice{"ev-gggg-001": {{CreatedBy: "W1"}, {CreatedBy: "W2"}}}, nil
	}
	var out bytes.Buffer
	if ok, err := reportWork(&out, recs, "", db); err != nil || ok {
		t.Fatalf("hóa đơn trùng trong CSDL phải KHÔNG ĐẠT: ok=%v err=%v\n%s", ok, err, out.String())
	}
	if !strings.Contains(out.String(), "LẬP TRÙNG") {
		t.Fatalf("thiếu kết luận lập trùng:\n%s", out.String())
	}
}

// Có idempotent: lần nhận lại bị chặn (duplicate), CSDL đúng 1 hóa đơn → ĐẠT.
func TestWorkIdempotentDuplicatePasses(t *testing.T) {
	recs := []evidence.Record{
		published(0, work, "ev-hhhh-001"),
		rec(1, "finance-worker", "W1", work, "ev-hhhh-001", evidence.Received, false),
		rec(3, "finance-worker", "W2", work, "ev-hhhh-001", evidence.Received, true),
		rec(4, "finance-worker", "W2", work, "ev-hhhh-001", evidence.Duplicate, true),
	}
	db := func(string) (map[string][]finance.Invoice, error) {
		return map[string][]finance.Invoice{"ev-hhhh-001": {{CreatedBy: "W1"}}}, nil
	}
	if ok, err := reportWork(io.Discard, recs, "", db); err != nil || !ok {
		t.Fatalf("idempotent chặn được trùng phải ĐẠT: ok=%v err=%v", ok, err)
	}
}

func TestPubSubCannotPassWithOnlyFinance(t *testing.T) {
	recs := []evidence.Record{published(0, pubsub, "ev-abcd-001"), rec(1, "finance", "finance", pubsub, "ev-abcd-001", evidence.Processed, false)}
	if ok, err := reportPubSub(io.Discard, recs, "abcd"); err != nil || ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}
func TestQueuedWorkIsNotInvisibleOrComplete(t *testing.T) {
	q := rec(0, "academic", "academic", work, "ev-abcd-001", evidence.Queued, false)
	var out bytes.Buffer
	if ok, err := reportWork(&out, []evidence.Record{q}, "abcd", nil); err != nil || ok {
		t.Fatalf("ok=%v err=%v\n%s", ok, err, out.String())
	}
}
func TestPubSubRepeatedBusinessProcessingFails(t *testing.T) {
	recs := []evidence.Record{published(0, pubsub, "ev-abcd-001")}
	for _, s := range []string{"finance", "notification", "analytics"} {
		recs = append(recs, rec(1, s, s, pubsub, "ev-abcd-001", evidence.Processed, false))
	}
	recs = append(recs, rec(2, "finance", "finance", pubsub, "ev-abcd-001", evidence.Processed, true))
	if ok, err := reportPubSub(io.Discard, recs, "abcd"); err != nil || ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}

func TestPubSubRetiredGameDoesNotBlockNewAuditRuns(t *testing.T) {
	recs := []evidence.Record{subscribed(0, "game", "student.enrolled", true), subscribed(1, "audit", "student.enrolled", true), published(2, pubsub, "ev-abcd-001"), rec(3, "audit", "audit", pubsub, "ev-abcd-001", evidence.Processed, false)}
	for _, s := range []string{"finance", "notification", "analytics"} {
		recs = append(recs, rec(3, s, s, pubsub, "ev-abcd-001", evidence.Processed, false))
	}
	if ok, err := reportPubSub(io.Discard, recs, "abcd"); err != nil || !ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}
func TestPubSubAllRequiredJoiningLateDoesNotPass(t *testing.T) {
	recs := []evidence.Record{published(0, pubsub, "ev-abcd-001")}
	for _, s := range []string{"finance", "notification", "analytics"} {
		recs = append(recs, subscribed(2, s, "student.*", true))
	}
	if ok, err := reportPubSub(io.Discard, recs, "abcd"); err != nil || ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}
