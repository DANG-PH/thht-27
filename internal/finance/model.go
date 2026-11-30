// Package finance là nghiệp vụ của ứng dụng Finance: lập khoản học phí (hóa đơn) khi sinh viên đăng ký.
//
// Cấu trúc theo kiểu "package theo nghiệp vụ" (giống internal/item trong item-service-go):
//
//	model.go        dữ liệu nghiệp vụ (Invoice) – không biết gì về SQL hay RabbitMQ
//	repository.go   HỢP ĐỒNG truy cập dữ liệu (interface) – do service định nghĩa vì service là bên dùng
//	service.go      quy tắc nghiệp vụ, trong đó có chống xử lý trùng
//	sqlite/         implementation của Repository bằng SQLite
//
// Package này KHÔNG import thư viện RabbitMQ: cùng một nghiệp vụ có thể được gọi từ consumer AMQP,
// từ HTTP hay từ test mà không phải sửa.
package finance

import (
	"strings"
	"time"
)

// Invoice là một khoản học phí Finance lập cho một lượt đăng ký học phần.
type Invoice struct {
	ID        int64
	No        string // số hóa đơn hiển thị, vd HĐ-A3F9-001 (suy ra từ event_id)
	EventID   string // sự kiện student.enrolled đã sinh ra hóa đơn này
	StudentID string
	CourseID  string
	Credits   int
	Amount    int    // VND
	CreatedBy string // tiến trình đã lập (W1, W2, ...) – để thấy rõ worker nào làm việc gì
	CreatedAt time.Time
}

// InvoiceNo suy ra số hóa đơn từ event ID dạng ev-<lần gửi>-<số thứ tự>: ev-a3f9-001 → HĐ-A3F9-001.
// Trang web dùng cùng quy tắc nên số trên web khớp với số trong CSDL.
func InvoiceNo(eventID string) string {
	parts := strings.SplitN(eventID, "-", 3)
	if len(parts) != 3 {
		return "HĐ-" + strings.ToUpper(eventID)
	}
	return "HĐ-" + strings.ToUpper(parts[1]) + "-" + parts[2]
}
