// rabbit.go: lấy số liệu của broker cho trang web.
//
// VÌ SAO DÙNG MANAGEMENT API (HTTP) MÀ KHÔNG DÙNG AMQP:
//
//	Qua AMQP chỉ hỏi được từng queue đã biết tên (QueueDeclarePassive) và không xem được binding.
//	Management API (cổng 15672, chính là API mà trang quản trị RabbitMQ dùng) trả về mọi queue,
//	số thông điệp đang chờ / đang xử lý dở, số consumer và danh sách binding trong một lần gọi.
//	Dashboard chỉ ĐỌC, không publish hay consume gì, nên không ảnh hưởng luồng tích hợp.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"nmtht/chude07/internal/infra/rabbitmq"
)

// queueInfo là các trường cần dùng trong kết quả GET /api/queues của RabbitMQ Management API.
type queueInfo struct {
	Name      string `json:"name"`
	Ready     int    `json:"messages_ready"`          // đang chờ trong queue
	Unacked   int    `json:"messages_unacknowledged"` // đã giao cho consumer, chưa được ack
	Consumers int    `json:"consumers"`
}

// bindingInfo: một binding của exchange academic.events – queue nào đăng ký mẫu routing key nào.
// Đây là "đăng ký" của từng subscriber, đọc thẳng từ broker chứ không suy ra từ code.
type bindingInfo struct {
	Queue string `json:"queue"`
	Key   string `json:"key"`
}

// queuesPayload: gói số liệu gửi xuống trình duyệt mỗi khi có thay đổi (sự kiện SSE "queues").
type queuesPayload struct {
	Queues   []queueInfo   `json:"queues"`
	Bindings []bindingInfo `json:"bindings"`
	Error    string        `json:"error,omitempty"`

	// OutboxPending: số sự kiện Academic đã nhận nhưng chưa gửi được lên broker (-1 = không hỏi được Academic).
	OutboxPending int `json:"outbox_pending"`
}

// fetchOutbox hỏi Academic còn bao nhiêu sự kiện nằm trong outbox.
func fetchOutbox(ctx context.Context, client *http.Client, academicURL string) int {
	var out struct {
		Pending int `json:"pending"`
	}
	if _, err := getJSON(ctx, client, academicURL+"/api/outbox", "", "", &out); err != nil {
		return -1
	}
	return out.Pending
}

// getJSON gọi một endpoint của Management API. notFound = true khi đối tượng chưa tồn tại (HTTP 404).
func getJSON(ctx context.Context, client *http.Client, url, user, pass string, out any) (notFound bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false, err
	}
	if user != "" {
		req.SetBasicAuth(user, pass)
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return true, nil
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return false, json.NewDecoder(resp.Body).Decode(out)
}

// fetchQueues đọc mọi queue của vhost "/", sắp theo tên để thứ tự trên trang không nhảy lung tung.
// columns=... chỉ lấy 4 trường cần dùng, đỡ phải tải cả khối thống kê lớn.
func fetchQueues(ctx context.Context, client *http.Client, base, user, pass string) ([]queueInfo, error) {
	// %2F là vhost mặc định "/" đã mã hóa URL.
	url := strings.TrimRight(base, "/") + "/api/queues/%2F?columns=name,messages_ready,messages_unacknowledged,consumers"
	var qs []queueInfo
	if _, err := getJSON(ctx, client, url, user, pass, &qs); err != nil {
		return nil, err
	}
	sort.Slice(qs, func(i, j int) bool { return qs[i].Name < qs[j].Name })
	return qs, nil
}

// fetchBindings đọc các binding có nguồn là exchange academic.events.
func fetchBindings(ctx context.Context, client *http.Client, base, user, pass string) ([]bindingInfo, error) {
	url := strings.TrimRight(base, "/") + "/api/exchanges/%2F/" + rabbitmq.EventsExchange + "/bindings/source"
	var raw []struct {
		Destination     string `json:"destination"`
		DestinationType string `json:"destination_type"`
		RoutingKey      string `json:"routing_key"`
	}
	if notFound, err := getJSON(ctx, client, url, user, pass, &raw); err != nil || notFound {
		return []bindingInfo{}, err // chưa có exchange (chưa ai khai báo) → chưa có binding
	}
	out := make([]bindingInfo, 0, len(raw))
	for _, b := range raw {
		if b.DestinationType == "queue" {
			out = append(out, bindingInfo{Queue: b.Destination, Key: b.RoutingKey})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Queue != out[j].Queue {
			return out[i].Queue < out[j].Queue
		}
		return out[i].Key < out[j].Key
	})
	return out, nil
}

// runQueuePoller hỏi số liệu queue, binding (Management API) và outbox (Academic) mỗi giây,
// phát cho trình duyệt khi có thay đổi.
func runQueuePoller(ctx context.Context, h *hub, base, user, pass, academicURL string) {
	client := &http.Client{Timeout: 3 * time.Second}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		qs, err := fetchQueues(ctx, client, base, user, pass)
		p := queuesPayload{Queues: qs, Bindings: []bindingInfo{}}
		if p.Queues == nil {
			p.Queues = []queueInfo{}
		}
		if err == nil {
			p.Bindings, err = fetchBindings(ctx, client, base, user, pass)
		}
		if err != nil {
			p.Error = "không đọc được RabbitMQ Management API (broker đang ngừng?): " + err.Error()
		}
		p.OutboxPending = fetchOutbox(ctx, client, academicURL)
		if b, err := json.Marshal(p); err == nil {
			h.publishQueues(b)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
