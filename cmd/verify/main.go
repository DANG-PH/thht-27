// Verify – đọc logs/*.jsonl (và CSDL Finance nếu có) rồi đối chiếu kết quả một lần gửi của Academic.
//
//	Kịch bản (i):  mỗi sự kiện hợp lệ phải được xử lý thành công ĐÚNG MỘT LẦN – xét cả nhật ký ack
//	               lẫn số hóa đơn THẬT trong CSDL Finance (nhật ký có thể "đẹp" trong khi CSDL bị lập trùng).
//	Kịch bản (ii): mỗi subscriber phải xử lý MỖI sự kiện mà nó ĐĂNG KÝ (binding khớp loại sự kiện),
//	               và KHÔNG nhận sự kiện nó không đăng ký.
//
// Mã thoát: 0 = đạt, 1 = không đạt, 2 = lỗi đầu vào.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"nmtht/chude07/internal/config"
	"nmtht/chude07/internal/event"
	"nmtht/chude07/internal/evidence"
	"nmtht/chude07/internal/finance"
	"nmtht/chude07/internal/finance/sqlite"
	"nmtht/chude07/internal/infra/rabbitmq"
)

// invoiceLookup trả về hóa đơn trong CSDL Finance theo tiền tố event_id; nil = không có CSDL.
type invoiceLookup func(prefix string) (map[string][]finance.Invoice, error)

func main() {
	scenario := flag.String("scenario", evidence.ScenarioWork, "kịch bản cần kiểm tra: work | pubsub")
	run := flag.String("run", "", "mã lần gửi (vd a3f9); để trống = lần gửi gần nhất của kịch bản")
	flag.Parse()
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Lỗi:", err)
		os.Exit(2)
	}

	recs, err := evidence.ReadAll(cfg.LogDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Lỗi:", err)
		os.Exit(2)
	}

	var ok bool
	switch *scenario {
	case evidence.ScenarioWork:
		ok, err = reportWork(os.Stdout, recs, *run, openInvoices(cfg.FinanceDB))
	case evidence.ScenarioPubSub:
		ok, err = reportPubSub(os.Stdout, recs, *run)
	default:
		err = fmt.Errorf("-scenario phải là %q hoặc %q", evidence.ScenarioWork, evidence.ScenarioPubSub)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "Lỗi:", err)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}
}

// openInvoices mở CSDL Finance (chỉ đọc) nếu file tồn tại.
func openInvoices(path string) invoiceLookup {
	if _, err := os.Stat(path); err != nil {
		return nil
	}
	return func(prefix string) (map[string][]finance.Invoice, error) {
		repo, err := sqlite.Open(path)
		if err != nil {
			return nil, err
		}
		defer repo.Close()
		return repo.InvoicesByEventPrefix(context.Background(), prefix)
	}
}

// runOf lấy mã lần gửi từ event ID dạng ev-<run>-<số thứ tự>.
func runOf(eventID string) string {
	parts := strings.SplitN(eventID, "-", 3)
	if len(parts) != 3 || parts[0] != "ev" {
		return ""
	}
	return parts[1]
}

// batch: mọi bản ghi của MỘT lần gửi (một mã run), đã chia sẵn theo vai trò.
//
// Một lần gửi = một lần bấm nút / gọi API (vd "Gửi 12 lượt"); mọi event ID của nó có dạng ev-<run>-<số>.
// Đối chiếu theo từng lần gửi để kết quả không bị lẫn với các lần trước trong cùng nhật ký.
type batch struct {
	run       string
	normal    []evidence.Record            // bản ghi "published" của sự kiện hợp lệ, theo thứ tự gửi
	malformed []string                     // event ID cố ý gửi sai hợp đồng
	byEvent   map[string][]evidence.Record // bản ghi phía consumer, theo event ID
}

// selectBatch gom các bản ghi của lần gửi run trong kịch bản scenario.
// run rỗng → lấy lần gửi MỚI NHẤT (dòng "published" có thời gian lớn nhất của Academic).
//
// Chia làm ba nhóm:
//   - normal: sự kiện hợp lệ Academic đã gửi (đây là "danh sách phải có" để đối chiếu);
//   - malformed: thông điệp cố ý sai hợp đồng (kỳ vọng bị từ chối, không tính vào "phải xử lý");
//   - byEvent: mọi dòng phía bên nhận (received, processed, duplicate…) theo từng event ID.
func selectBatch(recs []evidence.Record, scenario, run string) (*batch, error) {
	isPublished := func(r evidence.Record) bool {
		return r.Service == "academic" && r.Scenario == scenario && (r.Status == evidence.Published || r.Status == evidence.Queued)
	}
	if run == "" {
		var latest *evidence.Record
		for i := range recs {
			if isPublished(recs[i]) && (latest == nil || recs[i].Time.After(latest.Time)) {
				latest = &recs[i]
			}
		}
		if latest == nil {
			return nil, fmt.Errorf("chưa có lần gửi nào của kịch bản %q trong nhật ký", scenario)
		}
		run = runOf(latest.EventID)
	}

	b := &batch{run: run, byEvent: map[string][]evidence.Record{}}
	source := map[string]evidence.Record{}
	var ids []string
	for _, r := range recs {
		if r.Scenario != scenario || runOf(r.EventID) != run {
			continue
		}
		if isPublished(r) {
			old, exists := source[r.EventID]
			if !exists {
				ids = append(ids, r.EventID)
			}
			if !exists || old.Status != evidence.Published {
				source[r.EventID] = r
			}
		} else if r.Service != "academic" {
			b.byEvent[r.EventID] = append(b.byEvent[r.EventID], r)
		}
	}
	for _, id := range ids {
		rec := source[id]
		if rec.Note == evidence.NoteMalformed {
			b.malformed = append(b.malformed, id)
		} else {
			b.normal = append(b.normal, rec)
		}
	}
	if len(b.normal)+len(b.malformed) == 0 {
		return nil, fmt.Errorf("không tìm thấy lần gửi %q của kịch bản %q", run, scenario)
	}
	return b, nil
}

// step: một bước trong cột "DIỄN BIẾN", vd "W3:received(giao lại)".
func step(r evidence.Record) string {
	s := r.Instance + ":" + string(r.Status)
	if r.Redelivered {
		s += "(giao lại)"
	}
	return s
}

// orDash: in "–" thay cho chuỗi rỗng để bảng dễ đọc.
func orDash(s string) string {
	if s == "" {
		return "–"
	}
	return s
}

// reportMalformed in kết quả của các thông điệp cố ý gửi sai hợp đồng.
func reportMalformed(w io.Writer, b *batch) {
	for _, id := range b.malformed {
		var steps []string
		for _, r := range b.byEvent[id] {
			steps = append(steps, step(r))
		}
		fmt.Fprintf(w, "Thông điệp sai hợp đồng %s: %s (kỳ vọng: rejected → academic.dead-letter)\n",
			id, orDash(strings.Join(steps, ", ")))
	}
}

// reportWork đối chiếu kịch bản (i): mỗi sự kiện hợp lệ phải được xử lý thành công ĐÚNG MỘT LẦN.
//
// HAI NGUỒN, KIỂM TRA ĐỘC LẬP:
//  1. Nhật ký: mỗi sự kiện có đúng một dòng "processed" (hoặc được chặn trùng "duplicate").
//  2. CSDL Finance: mỗi sự kiện có đúng MỘT hóa đơn.
//
// VÌ SAO PHẢI CÓ (2): nhật ký ack có thể "đẹp" trong khi dữ liệu sai. T11a: worker lập hóa đơn rồi chết
// trước khi ack → RabbitMQ giao lại → worker khác lập lần nữa. Nhật ký chỉ có MỘT dòng processed
// (worker chết không kịp ghi) nhưng CSDL có HAI hóa đơn. Chỉ đếm CSDL mới thấy lỗi.
//
// Trả về true = ĐẠT. In bảng từng sự kiện, phân tải theo worker, danh sách giao lại / thiếu / trùng.
func reportWork(w io.Writer, recs []evidence.Record, run string, invoices invoiceLookup) (bool, error) {
	b, err := selectBatch(recs, evidence.ScenarioWork, run)
	if err != nil {
		return false, err
	}
	fmt.Fprintf(w, "KỊCH BẢN (i) – MESSAGE QUEUE – lần gửi %s: %d sự kiện hợp lệ, %d sai hợp đồng\n\n",
		b.run, len(b.normal), len(b.malformed))

	// Hóa đơn THẬT trong CSDL Finance của lần gửi này, theo event ID (nil nếu không mở được CSDL).
	var db map[string][]finance.Invoice
	if invoices != nil {
		if db, err = invoices("ev-" + b.run + "-"); err != nil {
			return false, fmt.Errorf("đọc CSDL Finance: %w", err)
		}
	}

	// perWorker: mỗi worker ack xong bao nhiêu sự kiện (để thấy chia tải 4/4/4).
	// missing: chưa ai xử lý xong · dup: hơn một worker xử lý xong (theo nhật ký)
	// redelivered: RabbitMQ đã giao lại · skipped: lần giao lại bị chặn trùng · dbBad: CSDL không đúng 1 hóa đơn.
	perWorker := map[string]int{}
	var missing, dup, redelivered, skipped, dbBad []string

	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if db != nil {
		fmt.Fprintln(tw, "EVENT ID\tHÓA ĐƠN TRONG CSDL\tACK XONG BỞI\tDIỄN BIẾN (nhật ký)")
	} else {
		fmt.Fprintln(tw, "EVENT ID\tACK XONG BỞI\tDIỄN BIẾN (nhật ký)")
	}
	// Mỗi sự kiện hợp lệ: duyệt các dòng phía bên nhận theo thời gian, rút ra ai xử lý xong,
	// có bị giao lại không, có bị chặn trùng không; rồi so với số hóa đơn trong CSDL.
	for _, p := range b.normal {
		id := p.EventID
		var doneBy, steps []string
		wasRedelivered, wasSkipped := false, false
		for _, r := range b.byEvent[id] {
			steps = append(steps, step(r))
			wasRedelivered = wasRedelivered || r.Redelivered
			switch r.Status {
			case evidence.Processed:
				doneBy = append(doneBy, r.Instance)
				perWorker[r.Instance]++
			case evidence.Duplicate:
				wasSkipped = true
			}
		}
		switch {
		case len(doneBy) == 0 && !wasSkipped:
			missing = append(missing, id)
		case len(doneBy) > 1:
			dup = append(dup, id)
		}
		if wasRedelivered {
			redelivered = append(redelivered, id)
		}
		if wasSkipped {
			skipped = append(skipped, id)
		}
		if db == nil {
			fmt.Fprintf(tw, "%s\t%s\t%s\n", id, orDash(strings.Join(doneBy, ", ")), orDash(strings.Join(steps, " → ")))
			continue
		}
		var makers []string
		for _, inv := range db[id] {
			makers = append(makers, inv.CreatedBy)
		}
		cell := fmt.Sprintf("%d (%s)", len(makers), strings.Join(makers, ", "))
		if len(makers) != 1 {
			dbBad = append(dbBad, fmt.Sprintf("%s có %d hóa đơn", id, len(makers)))
			cell += " ✗"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\n", id, cell, orDash(strings.Join(doneBy, ", ")), orDash(strings.Join(steps, " → ")))
	}
	tw.Flush()

	workers := make([]string, 0, len(perWorker))
	for k := range perWorker {
		workers = append(workers, k)
	}
	sort.Strings(workers)
	fmt.Fprintln(w, "\nPhân tải (theo ack):")
	for _, k := range workers {
		fmt.Fprintf(w, "  %-6s %d sự kiện\n", k, perWorker[k])
	}

	fmt.Fprintf(w, "\nTheo nhật ký – xử lý thành công đúng 1 lần: %d/%d\n", len(b.normal)-len(missing)-len(dup), len(b.normal))
	fmt.Fprintf(w, "Chưa được xử lý: %s\n", orDash(strings.Join(missing, ", ")))
	fmt.Fprintf(w, "Xử lý nhiều hơn 1 lần: %s\n", orDash(strings.Join(dup, ", ")))
	fmt.Fprintf(w, "Được RabbitMQ giao lại: %s\n", orDash(strings.Join(redelivered, ", ")))
	fmt.Fprintf(w, "Nhận trùng, bị chặn nhờ idempotent (event_id đã xử lý): %s\n", orDash(strings.Join(skipped, ", ")))
	if db != nil {
		fmt.Fprintf(w, "Theo CSDL Finance – sự kiện có đúng 1 hóa đơn: %d/%d\n", len(b.normal)-len(dbBad), len(b.normal))
		fmt.Fprintf(w, "Hóa đơn trùng hoặc thiếu: %s\n", orDash(strings.Join(dbBad, "; ")))
	} else {
		fmt.Fprintln(w, "(Không có CSDL Finance – chỉ đối chiếu theo nhật ký.)")
	}
	reportMalformed(w, b)

	// ĐẠT khi cả nhật ký lẫn CSDL đều đúng. Trường hợp "nhật ký đúng, CSDL sai" được giải thích riêng
	// vì đó chính là lỗi T11a muốn trình diễn.
	ok := len(b.normal) > 0 && len(missing) == 0 && len(dup) == 0 && len(dbBad) == 0
	for _, p := range b.normal {
		if p.Status != evidence.Published {
			ok = false
		}
	}
	switch {
	case ok:
		fmt.Fprintln(w, "\nKẾT LUẬN: ĐẠT – mỗi thông điệp được xử lý thành công đúng một lần.")
	case len(dbBad) > 0 && len(missing) == 0 && len(dup) == 0:
		fmt.Fprintln(w, "\nKẾT LUẬN: KHÔNG ĐẠT – nhật ký ack trông đúng nhưng CSDL có hóa đơn LẬP TRÙNG:\n"+
			"  worker lập hóa đơn xong rồi chết trước khi ack → RabbitMQ giao lại → worker khác lập lần nữa.\n"+
			"  Cách chữa: consumer idempotent (finance-worker -idempotent=true).")
	default:
		fmt.Fprintln(w, "\nKẾT LUẬN: CHƯA ĐẠT – xem các sự kiện liệt kê ở trên (worker còn chạy chưa? queue còn thông điệp không?).")
	}
	return ok, nil
}

// subscription: những gì biết về một subscriber từ các bản ghi "subscribed" nó tự ghi khi khởi động.
type subscription struct {
	starts []evidence.Record // theo thời gian
}

// at trả về binding đang có hiệu lực lúc t và subscriber đã đăng ký trước t hay chưa.
// Nhật ký cũ (trước khi có bản ghi "subscribed") được coi là đăng ký student.enrolled từ đầu.
func (s subscription) at(t time.Time) (binding string, joined bool) {
	if len(s.starts) == 0 {
		return event.TypeStudentEnrolled, true
	}
	for _, r := range s.starts {
		if r.Time.After(t) {
			break
		}
		binding, joined = r.Binding, true
	}
	return binding, joined
}

// reportPubSub đối chiếu kịch bản (ii): mỗi subscriber phải xử lý MỖI sự kiện mà nó ĐĂNG KÝ,
// và KHÔNG nhận sự kiện nó không đăng ký.
//
// "LẼ RA PHẢI NHẬN" TÍNH THẾ NÀO:
//
//	want = subscriber đã tham gia lúc sự kiện được gửi  VÀ  binding của nó khớp loại sự kiện (TopicMatch)
//
// Vì exchange chỉ chép vào những queue ĐANG TỒN TẠI lúc publish, subscriber bật sau lần gửi không có
// bản sao – đó là đúng thiết kế, in "·" chứ không phải lỗi (T6). Không đăng ký loại sự kiện thì in "–" (T10).
//
// KÝ HIỆU TRONG BẢNG: ✓ xử lý đúng một lần · ✓×n xử lý n lần · … đã nhận, đang xử lý ·
// ✗ lẽ ra phải nhận mà chưa có · – không đăng ký · · chưa tham gia · ! nhận sự kiện không đăng ký (lỗi định tuyến).
func reportPubSub(w io.Writer, recs []evidence.Record, run string) (bool, error) {
	b, err := selectBatch(recs, evidence.ScenarioPubSub, run)
	if err != nil {
		return false, err
	}

	// Danh sách subscriber = mọi ứng dụng từng ghi log ở kịch bản (ii), kể cả ở lần gửi khác.
	// Nhờ vậy subscriber đang tắt hoặc mới thêm vẫn có cột riêng.
	// Game was retired when Audit was introduced. Historical runs before that
	// cutover still retain their original subscriber obligations.
	var auditStart time.Time
	for _, r := range recs {
		if r.Scenario == evidence.ScenarioPubSub && r.Service == "audit" && r.Status == evidence.Subscribed && (auditStart.IsZero() || r.Time.Before(auditStart)) {
			auditStart = r.Time
		}
	}
	retiredGame := len(b.normal) > 0 && !auditStart.IsZero() && !b.normal[0].Time.Before(auditStart)
	subsInfo := map[string]*subscription{}
	for _, r := range recs {
		if r.Scenario != evidence.ScenarioPubSub || r.Service == "academic" || retiredGame && r.Service == "game" {
			continue
		}
		if subsInfo[r.Service] == nil {
			subsInfo[r.Service] = &subscription{}
		}
		if r.Status == evidence.Subscribed {
			subsInfo[r.Service].starts = append(subsInfo[r.Service].starts, r)
		}
	}
	if len(subsInfo) == 0 {
		return false, fmt.Errorf("chưa có subscriber nào ghi log – hãy chạy subscriber trước")
	}
	subs := make([]string, 0, len(subsInfo))
	for s := range subsInfo {
		subs = append(subs, s)
	}
	sort.Strings(subs)

	fmt.Fprintf(w, "KỊCH BẢN (ii) – PUBLISH/SUBSCRIBE – lần gửi %s: %d sự kiện hợp lệ, %d sai hợp đồng\n\n",
		b.run, len(b.normal), len(b.malformed))

	// expected[s]: số sự kiện subscriber s lẽ ra phải nhận · got[s]: số đã xử lý đúng một lần
	// unexpected: những lần nhận sự kiện không đăng ký (không bao giờ được có).
	expected, got := map[string]int{}, map[string]int{}
	repeated := false
	requiredReady := true
	var unexpected []string
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintf(tw, "EVENT ID\tLOẠI\t%s\n", strings.Join(subs, "\t"))
	for _, p := range b.normal {
		processed := map[string]int{}
		received := map[string]bool{}
		skipped := map[string]bool{}
		for _, r := range b.byEvent[p.EventID] {
			received[r.Service] = true
			if r.Status == evidence.Processed {
				processed[r.Service]++
			}
			if r.Status == evidence.Duplicate {
				skipped[r.Service] = true
			}
		}
		evType := p.EventType
		if evType == "" {
			evType = event.TypeStudentEnrolled // nhật ký cũ
		}
		// Một ô cho mỗi subscriber: so "lẽ ra phải nhận" (binding lúc gửi) với "đã nhận / đã xử lý" (nhật ký).
		cells := make([]string, len(subs))
		for i, s := range subs {
			binding, joined := subsInfo[s].at(p.Time)
			want := joined && rabbitmq.TopicMatch(binding, evType)
			if evType == event.TypeStudentEnrolled && (s == "finance" || s == "notification" || s == "analytics") && !want {
				requiredReady = false
			}
			if want {
				expected[s]++
			}
			switch {
			case !want && received[s]:
				cells[i] = "! (không đăng ký mà vẫn nhận)"
				unexpected = append(unexpected, s+"@"+p.EventID)
			case !want && !joined:
				cells[i] = "· (chưa tham gia)"
			case !want:
				cells[i] = "– (không đăng ký)"
			case processed[s] == 1 || processed[s] == 0 && skipped[s]:
				cells[i] = "✓"
				got[s]++
			case processed[s] > 1:
				cells[i] = fmt.Sprintf("✗×%d", processed[s])
				repeated = true
			case received[s]:
				cells[i] = "… (nhận, chưa xong)"
			default:
				cells[i] = "✗"
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\n", p.EventID, strings.TrimPrefix(evType, "student."), strings.Join(cells, "\t"))
	}
	tw.Flush()

	fmt.Fprintln(w, "\nMỗi subscriber đã xử lý / số sự kiện khớp đăng ký của nó:")
	ok := len(b.normal) > 0 && len(unexpected) == 0 && !repeated && requiredReady
	for _, p := range b.normal {
		if p.Status != evidence.Published {
			ok = false
		}
	}
	for _, required := range []string{"finance", "notification", "analytics"} {
		if subsInfo[required] == nil {
			ok = false
			fmt.Fprintf(w, "Thiếu subscriber bắt buộc: %s\n", required)
		}
	}
	for _, s := range subs {
		binding, _ := subsInfo[s].at(time.Now())
		fmt.Fprintf(w, "  %-14s %d/%d   (binding %q)\n", s, got[s], expected[s], binding)
		if got[s] != expected[s] {
			ok = false
		}
	}
	fmt.Fprintln(w, "  – không đăng ký loại sự kiện này: exchange không chép vào queue của subscriber đó")
	fmt.Fprintln(w, "  · subscriber tham gia SAU lần gửi: lúc publish chưa có queue của nó nên không có bản sao")
	if len(unexpected) > 0 {
		fmt.Fprintf(w, "Nhận sự kiện không đăng ký: %s\n", strings.Join(unexpected, ", "))
	}
	reportMalformed(w, b)

	if ok {
		fmt.Fprintln(w, "\nKẾT LUẬN: ĐẠT – mỗi subscriber nhận đủ một bản sao của đúng những sự kiện nó đăng ký.")
	} else {
		fmt.Fprintln(w, "\nKẾT LUẬN: CÓ Ô ✗ – subscriber đó đang tắt hoặc chưa xử lý xong: queue riêng của nó vẫn giữ\n"+
			"  thông điệp, bật lại sẽ nhận đủ.")
	}
	return ok, nil
}
