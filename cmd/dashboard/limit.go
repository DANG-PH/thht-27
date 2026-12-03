package main

import (
	"sync"
	"time"
)

// limiter giới hạn số lần gửi trên toàn trang (thuật toán token bucket), để trang công khai
// không bị spam làm đầy queue và ổ đĩa. nil nghĩa là không giới hạn.
//
// TOKEN BUCKET HOẠT ĐỘNG THẾ NÀO (vd -send-per-minute=10):
//
//	Có một cái xô chứa tối đa 10 thẻ, ban đầu đầy.
//	Mỗi lần gửi lấy ra 1 thẻ; xô hết thẻ → từ chối (HTTP 429).
//	Thẻ hồi lại đều đặn 10 thẻ/phút (1 thẻ mỗi 6 giây), không vượt quá 10.
//	→ Cho phép bấm dồn liền 10 lần, sau đó trung bình tối đa 10 lần/phút.
//
// Không cần goroutine nạp thẻ định kỳ: mỗi lần allow() tự tính số thẻ hồi được từ lần trước.
type limiter struct {
	mu       sync.Mutex
	capacity float64 // số lần gửi dồn liền tối đa
	tokens   float64
	perSec   float64 // tốc độ hồi lại
	last     time.Time
	now      func() time.Time
}

// newLimiter tạo xô đầy thẻ. perMinute <= 0 → trả nil (không giới hạn, dùng khi chạy trên máy mình).
func newLimiter(perMinute int) *limiter {
	if perMinute <= 0 {
		return nil
	}
	return &limiter{
		capacity: float64(perMinute),
		tokens:   float64(perMinute),
		perSec:   float64(perMinute) / 60,
		last:     time.Now(),
		now:      time.Now,
	}
}

// allow trả true nếu còn thẻ (và lấy đi 1 thẻ). Gọi được trên l == nil.
//
// Các bước: cộng số thẻ hồi được trong khoảng từ lần gọi trước (giây × tốc độ, không quá capacity)
// → còn ít nhất 1 thẻ thì lấy và cho qua, không thì từ chối.
// now là hàm thay được, để test giả lập thời gian trôi mà không phải sleep.
func (l *limiter) allow() bool {
	if l == nil {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.tokens = min(l.capacity, l.tokens+now.Sub(l.last).Seconds()*l.perSec)
	l.last = now
	if l.tokens < 1 {
		return false
	}
	l.tokens--
	return true
}
