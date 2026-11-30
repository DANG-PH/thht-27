// Package event định nghĩa HỢP ĐỒNG THÔNG ĐIỆP (message contract) giữa Academic và các bên nhận.
//
// Các service không gọi code của nhau. Thứ duy nhất chúng dùng chung là cấu trúc JSON dưới đây,
// nên đổi code bên trong một service không ảnh hưởng service khác, miễn là giữ đúng hợp đồng.
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Tên sự kiện, đồng thời là ROUTING KEY khi publish lên exchange topic academic.events.
// Tên gồm các từ cách nhau bởi dấu chấm để subscriber đăng ký theo mẫu:
//
//	student.enrolled   chỉ nhận sự kiện đăng ký
//	student.*          nhận mọi sự kiện về sinh viên (đăng ký, hủy, ...)
//	#                  nhận tất cả
const (
	TypeStudentEnrolled = "student.enrolled" // sinh viên đăng ký một học phần
	TypeStudentDropped  = "student.dropped"  // sinh viên hủy đăng ký một học phần
)

// SchemaVersion: phiên bản hợp đồng. Chỉ tăng khi thay đổi KHÔNG tương thích ngược
// (đổi tên/xóa trường, đổi kiểu). Thêm trường mới thì giữ nguyên – consumer cũ bỏ qua trường lạ.
const SchemaVersion = 1

// Types là các loại sự kiện Academic phát ra.
var Types = []string{TypeStudentEnrolled, TypeStudentDropped}

// Event là một sự kiện về việc đăng ký học phần (dữ liệu giả lập).
// Hai loại sự kiện dùng chung một cấu trúc; EventType cho biết đó là đăng ký hay hủy.
type Event struct {
	EventID       string    `json:"event_id"` // duy nhất cho mỗi sự kiện, dùng để đối chiếu log và chống xử lý trùng
	EventType     string    `json:"event_type"`
	SchemaVersion int       `json:"schema_version,omitempty"`
	OccurredAt    time.Time `json:"occurred_at"`
	StudentID     string    `json:"student_id"`
	FullName      string    `json:"full_name"`
	CourseID      string    `json:"course_id"`
	CourseName    string    `json:"course_name"`
	Credits       int       `json:"credits"`
	Semester      string    `json:"semester"`
}

// Enrolled cho biết đây là sự kiện đăng ký (ngược lại là hủy).
func (e Event) Enrolled() bool { return e.EventType == TypeStudentEnrolled }

func knownType(t string) bool {
	for _, k := range Types {
		if t == k {
			return true
		}
	}
	return false
}

// Validate kiểm tra các trường bắt buộc của hợp đồng.
func (e Event) Validate() error {
	var errs []error
	if strings.TrimSpace(e.EventID) == "" {
		errs = append(errs, errors.New("thiếu event_id"))
	}
	if !knownType(e.EventType) {
		errs = append(errs, fmt.Errorf("event_type %q không thuộc %v", e.EventType, Types))
	}
	if e.SchemaVersion > SchemaVersion {
		errs = append(errs, fmt.Errorf("schema_version %d mới hơn phiên bản consumer hỗ trợ (%d)", e.SchemaVersion, SchemaVersion))
	}
	if strings.TrimSpace(e.StudentID) == "" {
		errs = append(errs, errors.New("thiếu student_id"))
	}
	if strings.TrimSpace(e.CourseID) == "" {
		errs = append(errs, errors.New("thiếu course_id"))
	}
	if e.Credits <= 0 {
		errs = append(errs, errors.New("credits phải lớn hơn 0"))
	}
	return errors.Join(errs...)
}

// Decode đọc body thông điệp và kiểm tra hợp đồng.
//
// Cố ý KHÔNG từ chối trường lạ (không dùng DisallowUnknownFields): nếu Academic thêm trường mới,
// các consumer cũ vẫn chạy bình thường. Đây là nguyên tắc "tolerant reader" giúp giảm phụ thuộc.
func Decode(body []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(body, &e); err != nil {
		return e, fmt.Errorf("JSON không hợp lệ: %w", err)
	}
	return e, e.Validate()
}
