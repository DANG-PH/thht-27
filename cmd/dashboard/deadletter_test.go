package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Giả lập Management API: kiểm tra dashboard xin "đọc rồi trả lại" (không lấy mất tin)
// và đọc đúng x-death, kể cả tin không có thuộc tính (properties là []) và body base64.
func TestFetchDeadLettersReadsXDeathAndRequeues(t *testing.T) {
	var gotPath, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.Method + " " + r.URL.EscapedPath()
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		_, _ = io.WriteString(w, `[
		  {"payload":"{\"event_id\":\"ev-1-bad\",\"credits\":-1}","payload_encoding":"string","message_count":2,
		   "routing_key":"finance.work",
		   "properties":{"message_id":"ev-1-bad","headers":{"x-death":[
		     {"queue":"finance.work","reason":"rejected","count":1,"time":1700000000,"routing-keys":["finance.work"]}]}}},
		  {"payload":"aGk=","payload_encoding":"base64","message_count":1,"routing_key":"student.enrolled",
		   "properties":{"message_id":"ev-2-bad","headers":{"x-death":[
		     {"queue":"game.events","reason":"rejected","count":1,"time":1700000100,"routing-keys":["student.enrolled"]}]}}},
		  {"payload":"x","payload_encoding":"string","message_count":0,"routing_key":"k","properties":[]}
		]`)
	}))
	defer srv.Close()

	p, err := fetchDeadLetters(context.Background(), srv.Client(), srv.URL, "u", "p", 50)
	if err != nil {
		t.Fatal(err)
	}
	if gotPath != "POST /api/queues/%2F/academic.dead-letter/get" {
		t.Errorf("gọi sai endpoint: %s", gotPath)
	}
	var req map[string]any
	if err := json.Unmarshal([]byte(gotBody), &req); err != nil || req["ackmode"] != "ack_requeue_true" {
		t.Errorf("phải đọc kèm trả lại queue (ack_requeue_true), body gửi đi: %s", gotBody)
	}
	if p.Total != 3 || len(p.Messages) != 3 {
		t.Fatalf("total=%d, messages=%d; muốn 3 và 3", p.Total, len(p.Messages))
	}
	// Mới nhất trước: ev-2-bad (time lớn hơn) đứng đầu, tin không có x-death (time 0) cuối cùng.
	first, second, last := p.Messages[0], p.Messages[1], p.Messages[2]
	if first.MessageID != "ev-2-bad" || first.Queue != "game.events" || first.Body != "hi" {
		t.Errorf("tin đầu sai: %+v", first)
	}
	if second.MessageID != "ev-1-bad" || second.Queue != "finance.work" || second.Reason != "rejected" ||
		second.Count != 1 || second.Time != 1700000000 || !strings.Contains(second.Body, "credits") {
		t.Errorf("tin thứ hai sai: %+v", second)
	}
	if last.MessageID != "" || last.Queue != "" || last.Body != "x" {
		t.Errorf("tin không có thuộc tính đọc sai: %+v", last)
	}
}

func TestFetchDeadLettersMissingQueueIsEmpty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer srv.Close()
	p, err := fetchDeadLetters(context.Background(), srv.Client(), srv.URL, "", "", 50)
	if err != nil || p.Total != 0 || p.Messages == nil || len(p.Messages) != 0 {
		t.Fatalf("queue chưa có phải trả về rỗng, có: %+v, %v", p, err)
	}
}
