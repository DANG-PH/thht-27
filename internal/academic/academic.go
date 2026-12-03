// Package academic chứa nghiệp vụ của Academic (Producer): nhận lượt đăng ký, ghi vào CSDL kèm outbox,
// và Relay gửi outbox lên RabbitMQ.
//
// Dùng chung cho hai cách chạy: dòng lệnh (gửi một lần rồi thoát) và dịch vụ HTTP (trang web bấm nút gửi).
// Academic chỉ biết NƠI GỬI (queue finance.work hoặc exchange academic.events),
// không biết phía sau có bao nhiêu worker hay subscriber.
package academic

import (
	"context"
	"crypto/rand"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"nmtht/chude07/internal/event"
	"nmtht/chude07/internal/evidence"
	"nmtht/chude07/internal/infra/rabbitmq"
	"nmtht/chude07/internal/tuition"
)

// MaxPerRequest giới hạn số sự kiện mỗi lần gửi, tránh bấm nhầm gửi quá nhiều từ trang web.
const MaxPerRequest = 200

// ErrInvalidRequest: lỗi do yêu cầu sai (mode lạ, số lượng quá lớn), không phải lỗi broker.
var ErrInvalidRequest = errors.New("yêu cầu không hợp lệ")

// Enrollment là một dòng dữ liệu giả lập trong data/enrollments.csv.
type Enrollment struct {
	StudentID, FullName, CourseID, CourseName, Semester string
	Credits                                             int
}

// Request mô tả một lần gửi.
type Request struct {
	Mode     string        `json:"mode"` // "work" = kịch bản (i), "pubsub" = kịch bản (ii)
	Type     string        `json:"type"` // "enrolled" (mặc định) hoặc "dropped" (chỉ kịch bản ii)
	N        int           `json:"n"`    // số sự kiện; 0 = gửi hết dữ liệu giả lập
	Bad      bool          `json:"bad"`  // gửi thêm 1 thông điệp sai hợp đồng
	Interval time.Duration `json:"-"`    // nghỉ giữa 2 lần gửi (chỉ dùng ở dòng lệnh)

	// Có cả hai → gửi đúng MỘT lượt đăng ký này (người dùng chọn trên cổng đăng ký), bỏ qua N.
	StudentID string `json:"student_id,omitempty"`
	CourseID  string `json:"course_id,omitempty"`
	// Chỉ gửi 1 thông điệp sai hợp đồng, không kèm sự kiện hợp lệ nào.
	BadOnly bool `json:"bad_only,omitempty"`
}

// Student, Course, Catalog: danh mục rút ra từ dữ liệu giả lập, để cổng đăng ký trên web hiển thị.
type Student struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type Course struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Credits int    `json:"credits"`
	Fee     int    `json:"fee"` // học phí theo quy tắc chung (internal/tuition)
}

type Catalog struct {
	Semester       string    `json:"semester"`
	PricePerCredit int       `json:"price_per_credit"`
	Students       []Student `json:"students"`
	Courses        []Course  `json:"courses"`
}

// buildCatalog rút danh sách sinh viên và học phần (không trùng, giữ thứ tự xuất hiện) từ dữ liệu giả lập.
// Trang "Thử demo" dùng nó để hiện ô chọn sinh viên, học phần; trang "Ứng dụng nhận" dùng để hiện tên và học phí.
func buildCatalog(rows []Enrollment) Catalog {
	c := Catalog{PricePerCredit: tuition.PerCredit, Students: []Student{}, Courses: []Course{}}
	seenS, seenC := map[string]bool{}, map[string]bool{}
	for _, r := range rows {
		c.Semester = r.Semester
		if !seenS[r.StudentID] {
			seenS[r.StudentID] = true
			c.Students = append(c.Students, Student{ID: r.StudentID, Name: r.FullName})
		}
		if !seenC[r.CourseID] {
			seenC[r.CourseID] = true
			c.Courses = append(c.Courses, Course{ID: r.CourseID, Name: r.CourseName, Credits: r.Credits, Fee: tuition.Fee(r.Credits)})
		}
	}
	return c
}

// Result trả về mã lần gửi và các event ID đã ghi vào outbox (relay sẽ publish).
type Result struct {
	Run      string   `json:"run"`
	Mode     string   `json:"mode"`
	Target   string   `json:"target"`
	EventIDs []string `json:"event_ids"`
	Queued   bool     `json:"queued"` // luôn true: đã ghi outbox, gửi lên broker là việc của Relay
}

// Notifier: thứ cần đánh thức khi có thông điệp mới trong outbox (Relay).
type Notifier interface{ Notify() }

// Sender ghi lượt đăng ký và sự kiện vào CSDL Academic (Transactional Outbox – xem outbox.go).
// Sender KHÔNG nói chuyện với RabbitMQ: broker ngừng thì Academic vẫn nhận đăng ký bình thường.
type Sender struct {
	mu    sync.Mutex    // một yêu cầu một lúc: giữ thứ tự sự kiện và con trỏ dữ liệu "next"
	store Store         // CSDL Academic (registrations + outbox), xem sqlite/store.go
	relay Notifier      // gọi Notify() sau khi ghi để Relay gửi ngay, không phải chờ lượt quét kế tiếp
	evlog *evidence.Log // nhật ký bằng chứng: ghi dòng "queued" cho từng sự kiện
	rows  []Enrollment  // dữ liệu giả lập đọc từ data/enrollments.csv
	next  int           // dòng dữ liệu tiếp theo: mỗi lần gửi lấy các sinh viên kế tiếp

	catalog  Catalog
	students map[string]Student // tra nhanh theo mã khi người dùng chọn một lượt trên trang web
	courses  map[string]Course
}

// NewSender tạo Sender từ dữ liệu giả lập và dựng sẵn danh mục để tra cứu.
func NewSender(store Store, relay Notifier, evlog *evidence.Log, rows []Enrollment) (*Sender, error) {
	if len(rows) == 0 {
		return nil, errors.New("không có dữ liệu giả lập")
	}
	s := &Sender{store: store, relay: relay, evlog: evlog, rows: rows, catalog: buildCatalog(rows),
		students: map[string]Student{}, courses: map[string]Course{}}
	for _, st := range s.catalog.Students {
		s.students[st.ID] = st
	}
	for _, c := range s.catalog.Courses {
		s.courses[c.ID] = c
	}
	return s, nil
}

// Catalog trả về danh mục sinh viên và học phần (chỉ đọc).
func (s *Sender) Catalog() Catalog { return s.catalog }

// Send nhận một yêu cầu gửi (student.enrolled hoặc student.dropped) và GHI các sự kiện vào outbox.
// Send không gọi RabbitMQ – việc gửi lên broker là của Relay (relay.go).
//
// LUỒNG MỘT LẦN GỬI:
//
//	trang web / dòng lệnh ──Send──► CSDL Academic: registrations + outbox (cùng 1 transaction)
//	                                      │ Notify()
//	                                      ▼
//	                                    Relay ──publish, chờ broker xác nhận──► RabbitMQ
//
// CÁC BƯỚC:
//  1. Kiểm tra mode/type và chọn nơi gửi: kịch bản (i) → queue finance.work;
//     kịch bản (ii) → exchange academic.events, routing key là tên sự kiện.
//  2. Chọn các lượt đăng ký: đúng một lượt người dùng chọn, hoặc N dòng kế tiếp trong dữ liệu giả lập.
//  3. Tạo event cho từng lượt (event_id duy nhất: ev-<run>-<stt>); thêm 1 thông điệp hỏng nếu được yêu cầu.
//  4. Ghi lượt đăng ký + outbox trong cùng transaction, ghi nhật ký "queued", đánh thức Relay.
//
// Vì chỉ ghi CSDL nên Send vẫn thành công khi broker đang ngừng: sự kiện nằm chờ trong outbox,
// broker chạy lại thì Relay gửi bù (T13). Lỗi giữa chừng → Result vẫn chứa các sự kiện đã ghi trước đó.
func (s *Sender) Send(ctx context.Context, req Request) (Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	evType, err := eventType(req)
	if err != nil {
		return Result{}, err
	}

	var exchange, routingKey, target string
	if req.Mode == evidence.ScenarioWork {
		// Default exchange: routing key chính là tên queue đích.
		exchange, routingKey, target = "", rabbitmq.WorkQueue, "queue "+rabbitmq.WorkQueue
	} else {
		// Routing key = tên sự kiện. Exchange topic so khớp key này với binding của từng subscriber.
		exchange, routingKey = rabbitmq.EventsExchange, evType
		target = "exchange " + rabbitmq.EventsExchange + " (routing key " + routingKey + ")"
	}

	// Chọn các lượt đăng ký sẽ gửi.
	var batch []Enrollment
	switch {
	case req.BadOnly:
		// không gửi sự kiện hợp lệ nào
	case req.StudentID != "" || req.CourseID != "":
		st, okS := s.students[req.StudentID]
		co, okC := s.courses[req.CourseID]
		if !okS || !okC {
			return Result{}, fmt.Errorf("%w: không có sinh viên %q hoặc học phần %q", ErrInvalidRequest, req.StudentID, req.CourseID)
		}
		batch = []Enrollment{{StudentID: st.ID, FullName: st.Name, CourseID: co.ID, CourseName: co.Name,
			Credits: co.Credits, Semester: s.catalog.Semester}}
	default:
		count := req.N
		if count <= 0 {
			count = len(s.rows)
		}
		if count > MaxPerRequest {
			return Result{}, fmt.Errorf("%w: mỗi lần gửi tối đa %d sự kiện", ErrInvalidRequest, MaxPerRequest)
		}
		for i := 0; i < count; i++ {
			batch = append(batch, s.rows[s.next%len(s.rows)])
			s.next++
		}
	}

	res := Result{Run: newRunID(), Mode: req.Mode, Target: target, EventIDs: []string{}, Queued: true}
	log.Printf("lần gửi %s: %d sự kiện → outbox → %s", res.Run, len(batch), target)

	// Mỗi sự kiện: một lượt đăng ký (dữ liệu gốc của Academic) + một thông điệp outbox.
	now := time.Now()
	var regs []Registration
	var msgs []OutboxMessage
	for i, row := range batch {
		ev := event.Event{
			EventID:       fmt.Sprintf("ev-%s-%03d", res.Run, i+1),
			EventType:     evType,
			SchemaVersion: event.SchemaVersion,
			OccurredAt:    now.UTC(),
			StudentID:     row.StudentID,
			FullName:      row.FullName,
			CourseID:      row.CourseID,
			CourseName:    row.CourseName,
			Credits:       row.Credits,
			Semester:      row.Semester,
		}
		body, err := json.Marshal(ev)
		if err != nil {
			return res, err
		}
		regs = append(regs, Registration{EventID: ev.EventID, EventType: evType, StudentID: ev.StudentID, CourseID: ev.CourseID, CreatedAt: now})
		msgs = append(msgs, OutboxMessage{EventID: ev.EventID, EventType: evType, Mode: req.Mode, Exchange: exchange,
			RoutingKey: routingKey, Body: body, StudentID: ev.StudentID, CourseID: ev.CourseID, CreatedAt: now})
	}
	if req.Bad || req.BadOnly {
		id := fmt.Sprintf("ev-%s-bad", res.Run)
		// Thiếu student_id, course_id và số tín chỉ âm: vi phạm hợp đồng thông điệp.
		body := []byte(fmt.Sprintf(`{"event_id":%q,"event_type":%q,"credits":-1}`, id, evType))
		msgs = append(msgs, OutboxMessage{EventID: id, EventType: evType, Mode: req.Mode, Exchange: exchange,
			RoutingKey: routingKey, Body: body, Note: evidence.NoteMalformed, CreatedAt: now})
		log.Printf("  %s: thông điệp SAI hợp đồng – để kiểm thử tình huống lỗi", id)
	}

	// Ghi theo từng nhóm: mặc định cả lần gửi trong MỘT transaction; có Interval thì từng sự kiện một
	// (dòng lệnh gửi chậm để quan sát trên trang web).
	step := len(msgs)
	if req.Interval > 0 {
		step = 1
	}
	for start := 0; start < len(msgs); start += step {
		end := min(start+step, len(msgs))
		// Lấy các lượt đăng ký ứng với nhóm thông điệp này. Thông điệp hỏng không có lượt đăng ký
		// (nó không phải một lượt đăng ký thật) nên chỉ nằm trong outbox.
		var part []Registration
		for _, r := range regs {
			for _, m := range msgs[start:end] {
				if r.EventID == m.EventID {
					part = append(part, r)
				}
			}
		}
		if err := s.store.SaveWithOutbox(ctx, part, msgs[start:end]); err != nil {
			return res, fmt.Errorf("ghi CSDL Academic: %w", err)
		}
		for _, m := range msgs[start:end] {
			res.EventIDs = append(res.EventIDs, m.EventID)
			s.evlog.Write(evidence.Record{Service: "academic", Instance: "academic", Scenario: req.Mode,
				Status: evidence.Queued, EventID: m.EventID, EventType: m.EventType, StudentID: m.StudentID,
				CourseID: m.CourseID, Note: m.Note})
		}
		s.relay.Notify() // đã commit → báo Relay có việc
		if req.Interval > 0 && end < len(msgs) {
			select {
			case <-ctx.Done():
				return res, ctx.Err()
			case <-time.After(req.Interval):
			}
		}
	}
	return res, nil
}

// LoadEnrollments đọc file CSV dữ liệu giả lập.
func LoadEnrollments(path string) ([]Enrollment, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("mở dữ liệu giả lập (chạy lệnh từ thư mục gốc dự án): %w", err)
	}
	defer f.Close()

	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, fmt.Errorf("đọc %s: %w", path, err)
	}
	if len(rows) < 2 {
		return nil, fmt.Errorf("%s không có dữ liệu", path)
	}
	var out []Enrollment
	for i, r := range rows[1:] { // bỏ dòng tiêu đề
		if len(r) != 6 {
			return nil, fmt.Errorf("%s dòng %d: cần 6 cột, có %d", path, i+2, len(r))
		}
		credits, err := strconv.Atoi(strings.TrimSpace(r[4]))
		if err != nil {
			return nil, fmt.Errorf("%s dòng %d: credits không phải số: %w", path, i+2, err)
		}
		out = append(out, Enrollment{
			StudentID: r[0], FullName: r[1], CourseID: r[2], CourseName: r[3], Credits: credits, Semester: r[5],
		})
	}
	return out, nil
}

// eventType kiểm tra mode/type của yêu cầu và trả về tên sự kiện sẽ phát.
func eventType(req Request) (string, error) {
	if req.Mode != evidence.ScenarioWork && req.Mode != evidence.ScenarioPubSub {
		return "", fmt.Errorf("%w: mode phải là %q hoặc %q", ErrInvalidRequest, evidence.ScenarioWork, evidence.ScenarioPubSub)
	}
	switch req.Type {
	case "", "enrolled", event.TypeStudentEnrolled:
		return event.TypeStudentEnrolled, nil
	case "dropped", event.TypeStudentDropped:
		// Kịch bản (i) là hàng đợi việc "lập hóa đơn" của riêng Finance; sự kiện hủy chỉ có ý nghĩa
		// ở kịch bản (ii), nơi mỗi subscriber tự quyết định có đăng ký nhận nó hay không.
		if req.Mode != evidence.ScenarioPubSub {
			return "", fmt.Errorf("%w: sự kiện hủy (dropped) chỉ dùng ở kịch bản pubsub", ErrInvalidRequest)
		}
		return event.TypeStudentDropped, nil
	default:
		return "", fmt.Errorf("%w: type phải là \"enrolled\" hoặc \"dropped\"", ErrInvalidRequest)
	}
}

// newRunID tạo mã 4 ký tự hex cho mỗi lần gửi, ghép vào event ID: ev-<run>-<số thứ tự>.
func newRunID() string {
	b := make([]byte, 2)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().Unix()%0xffff, 16)
	}
	return hex.EncodeToString(b)
}
