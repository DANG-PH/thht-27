// deadletter.go: xem các thông điệp đang nằm trong hộp lỗi (queue academic.dead-letter) cho tab "Hộp lỗi".
//
// ĐỌC MÀ KHÔNG LẤY MẤT TIN:
//
//	Management API có POST /api/queues/<vhost>/<queue>/get – chính là nút "Get messages" trên trang quản trị.
//	ackmode = "ack_requeue_true": lấy ra để đọc rồi trả lại ngay vào queue, nên tin vẫn nằm nguyên trong hộp lỗi.
//	Hộp lỗi không có consumer nào, nên lấy ra – trả lại không làm ai nhận nhầm tin.
//
// THÔNG ĐIỆP TRONG HỘP LỖI CHO BIẾT GÌ:
//
//	Khi bên nhận nack(requeue=false), RabbitMQ chuyển thông điệp sang dead-letter exchange và thêm header x-death:
//	  queue  – queue đã từ chối (finance.work, notification.events…)
//	  reason – lý do: rejected (bị nack), expired (hết hạn), maxlen (queue đầy)
//	  count  – đã bị từ chối ở queue đó bao nhiêu lần
//	  time   – lúc bị chuyển sang
//	Nội dung (body) giữ nguyên như lúc Academic gửi.

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"nmtht/chude07/internal/evidence"
	"nmtht/chude07/internal/infra/rabbitmq"
)

// deadLetter: một thông điệp trong hộp lỗi, đã rút gọn cho trang web.
type deadLetter struct {
	MessageID   string `json:"message_id"`
	Detail      string `json:"detail,omitempty"`
	TestMessage bool   `json:"test_message,omitempty"`
	Body        string `json:"body"`
	Queue       string `json:"queue"`       // queue đã từ chối thông điệp
	Reason      string `json:"reason"`      // rejected / expired / maxlen
	Count       int64  `json:"count"`       // số lần bị từ chối ở queue đó
	Time        int64  `json:"time"`        // lúc vào hộp lỗi (giây Unix), 0 = không rõ
	RoutingKey  string `json:"routing_key"` // routing key lúc Academic gửi (loại sự kiện, hoặc tên queue ở kịch bản i)
}

// deadLettersPayload là kết quả GET /api/dead-letters.
type deadLettersPayload struct {
	Total    int          `json:"total"` // số tin đang nằm trong hộp lỗi
	Messages []deadLetter `json:"messages"`
	Error    string       `json:"error,omitempty"`
}

// mgmtMessage: các trường cần dùng trong kết quả POST .../get của Management API.
type mgmtMessage struct {
	Payload         string          `json:"payload"`
	PayloadEncoding string          `json:"payload_encoding"` // "string" hoặc "base64" (body không phải UTF-8)
	MessageCount    int             `json:"message_count"`    // số tin còn lại trong queue sau khi lấy tin này
	RoutingKey      string          `json:"routing_key"`
	Properties      json.RawMessage `json:"properties"` // object; RabbitMQ trả [] khi tin không có thuộc tính nào
}

type mgmtProperties struct {
	MessageID string `json:"message_id"`
	Headers   struct {
		XDeath []struct {
			Queue       string      `json:"queue"`
			Reason      string      `json:"reason"`
			Count       json.Number `json:"count"`
			Time        json.Number `json:"time"`
			RoutingKeys []string    `json:"routing-keys"`
		} `json:"x-death"`
	} `json:"headers"`
}

// fetchDeadLetters đọc tối đa limit tin trong hộp lỗi (rồi trả lại queue), mới nhất trước.
func fetchDeadLetters(ctx context.Context, client *http.Client, base, user, pass string, limit int) (deadLettersPayload, error) {
	out := deadLettersPayload{Messages: []deadLetter{}}
	url := strings.TrimRight(base, "/") + "/api/queues/%2F/" + rabbitmq.DeadLetterQueue + "/get"
	// truncate: body dài hơn 2000 byte thì cắt bớt (tin của đề tài chỉ vài trăm byte).
	body := fmt.Sprintf(`{"count":%d,"ackmode":"ack_requeue_true","encoding":"auto","truncate":2000}`, limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewBufferString(body))
	if err != nil {
		return out, err
	}
	req.Header.Set("Content-Type", "application/json")
	if user != "" {
		req.SetBasicAuth(user, pass)
	}
	resp, err := client.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return out, nil // chưa ai khai báo hộp lỗi → coi như trống
	}
	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var raw []mgmtMessage
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return out, err
	}
	if len(raw) > 0 {
		// Tin đầu tiên lấy ra lúc queue còn đủ: số còn lại sau nó + 1 = tổng số tin trong hộp.
		out.Total = raw[0].MessageCount + 1
	}
	for _, m := range raw {
		out.Messages = append(out.Messages, toDeadLetter(m))
	}
	sort.SliceStable(out.Messages, func(i, j int) bool { return out.Messages[i].Time > out.Messages[j].Time })
	return out, nil
}

// toDeadLetter rút gọn một tin của Management API: mã, body, và lần bị từ chối gần nhất trong x-death.
func toDeadLetter(m mgmtMessage) deadLetter {
	d := deadLetter{Body: m.Payload, RoutingKey: m.RoutingKey}
	if m.PayloadEncoding == "base64" {
		if b, err := base64.StdEncoding.DecodeString(m.Payload); err == nil {
			d.Body = string(b)
		}
	}
	var p mgmtProperties
	if len(m.Properties) > 0 && m.Properties[0] == '{' {
		_ = json.Unmarshal(m.Properties, &p)
	}
	d.MessageID = p.MessageID
	// x-death: mục đầu là lần bị từ chối gần nhất.
	if xs := p.Headers.XDeath; len(xs) > 0 {
		x := xs[0]
		d.Queue, d.Reason = x.Queue, x.Reason
		d.Count, _ = x.Count.Int64()
		d.Time, _ = x.Time.Int64()
		if len(x.RoutingKeys) > 0 {
			d.RoutingKey = x.RoutingKeys[0]
		}
	}
	return d
}

// Enrich from all retained service logs, not the run selected by one viewer.
func attachDeadLetterDetails(p *deadLettersPayload, records []evidence.Record) {
	notes := map[string]string{}
	tests := map[string]bool{}
	for _, r := range records {
		if r.Service == "academic" && r.Note == evidence.NoteMalformed {
			tests[r.EventID] = true
		}
		if (r.Status == evidence.Rejected || r.Status == evidence.DeadLettered) && r.Note != "" {
			notes[r.EventID+"|"+r.Queue] = strings.ReplaceAll(r.Note, "\n", "; ")
		}
	}
	for i := range p.Messages {
		m := &p.Messages[i]
		m.Detail = notes[m.MessageID+"|"+m.Queue]
		m.TestMessage = tests[m.MessageID]
	}
}

// deadLetterCache giữ kết quả 2 giây: nhiều người cùng mở tab Hộp lỗi thì RabbitMQ chỉ bị hỏi một lần.
type deadLetterCache struct {
	mu   sync.Mutex
	at   time.Time
	data []byte
}

// deadLetters: GET /api/dead-letters – các tin đang nằm trong hộp lỗi (tối đa 50, mới nhất trước).
func (s *server) deadLetters(w http.ResponseWriter, r *http.Request) {
	c := &s.dlq
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.data == nil || time.Since(c.at) > 2*time.Second {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		p, err := fetchDeadLetters(ctx, s.mgmtClient, s.mgmtURL, s.mgmtUser, s.mgmtPass, 50)
		if err != nil {
			p.Error = "không đọc được hộp lỗi qua RabbitMQ Management API: " + err.Error()
		}
		if len(p.Messages) > 0 {
			if records, readErr := evidence.ReadAll(s.logDir); readErr == nil {
				attachDeadLetterDetails(&p, records)
			}
		}
		c.data, _ = json.Marshal(p)
		c.at = time.Now()
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(c.data)
}
