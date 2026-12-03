package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"time"

	"nmtht/chude07/internal/evidence"
)

// tailer đọc phần mới được ghi thêm vào các file logs/*.jsonl (giống lệnh `tail -f`).
//
// VÌ SAO ĐỌC FILE MÀ KHÔNG ĐỂ CÁC SERVICE GỬI THẲNG CHO DASHBOARD:
//   - Các service không biết dashboard tồn tại; tắt dashboard không ảnh hưởng luồng tích hợp.
//   - Web và cmd/verify đọc CÙNG một nguồn, nên thứ thấy trên web và kết luận của verify luôn khớp.
//
// CÁCH ĐỌC: mỗi 300 ms xem kích thước từng file; lớn hơn chỗ đã đọc thì đọc phần thêm vào.
// Dòng cuối chưa có ký tự xuống dòng (service đang ghi dở) được giữ lại, lần sau ghép tiếp.
type tailer struct {
	dir     string
	offsets map[string]int64  // đã đọc tới byte thứ mấy của từng file
	partial map[string][]byte // dòng đang ghi dở (chưa có ký tự xuống dòng)
}

// newTailer: chưa đọc gì, lần poll đầu tiên đọc mọi file từ đầu (lịch sử).
func newTailer(dir string) *tailer {
	return &tailer{dir: dir, offsets: map[string]int64{}, partial: map[string][]byte{}}
}

// poll trả về các bản ghi mới, sắp theo thời gian.
// reset = true khi có file bị xóa hoặc ngắn đi (người dùng xóa logs/ để chạy lại từ đầu);
// khi đó mọi file được đọc lại từ đầu.
func (t *tailer) poll() (recs []evidence.Record, reset bool, err error) {
	files, err := filepath.Glob(filepath.Join(t.dir, "*.jsonl"))
	if err != nil {
		return nil, false, err
	}
	sizes := make(map[string]int64, len(files))
	for _, p := range files {
		if fi, err := os.Stat(p); err == nil {
			sizes[p] = fi.Size()
		}
	}
	for p, off := range t.offsets {
		if size, ok := sizes[p]; !ok || size < off {
			reset = true
			break
		}
	}
	if reset {
		t.offsets = map[string]int64{}
		t.partial = map[string][]byte{}
	}

	for p, size := range sizes {
		rs, readErr := t.readNew(p, size)
		if readErr != nil {
			err = readErr
			continue
		}
		recs = append(recs, rs...)
	}
	sort.SliceStable(recs, func(i, j int) bool { return recs[i].Time.Before(recs[j].Time) })
	return recs, reset, err
}

// readNew đọc phần mới của một file (từ offset đã nhớ tới size) và trả về các dòng ĐÃ GHI TRỌN.
//
// Ghép phần dở lần trước (partial) với phần mới, cắt ở ký tự xuống dòng cuối cùng:
// trước đó là các dòng trọn vẹn để parse; sau đó là dòng đang ghi dở, giữ lại cho lần sau.
// Nhờ vậy không bao giờ parse một dòng JSON bị cắt đôi.
func (t *tailer) readNew(path string, size int64) ([]evidence.Record, error) {
	off := t.offsets[path]
	if size <= off {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	data := make([]byte, size-off)
	n, err := f.ReadAt(data, off)
	if err != nil && err != io.EOF {
		return nil, err
	}
	t.offsets[path] = off + int64(n)

	buf := append(t.partial[path], data[:n]...)
	lastNL := bytes.LastIndexByte(buf, '\n')
	if lastNL < 0 {
		t.partial[path] = buf
		return nil, nil
	}
	t.partial[path] = append([]byte(nil), buf[lastNL+1:]...)

	var out []evidence.Record
	for _, line := range bytes.Split(buf[:lastNL], []byte{'\n'}) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var r evidence.Record
		if json.Unmarshal(line, &r) == nil {
			out = append(out, r)
		}
	}
	return out, nil
}

// runTailer chạy suốt đời tiến trình: cứ 300 ms đọc bản ghi mới và đẩy vào hub (hub phát tới các trình duyệt).
// Thư mục logs/ bị xóa (reset demo) → báo hub xóa lịch sử để trình duyệt cũng xóa dữ liệu cũ.
func runTailer(ctx context.Context, dir string, h *hub) {
	t := newTailer(dir)
	tick := time.NewTicker(300 * time.Millisecond)
	defer tick.Stop()
	for {
		recs, reset, err := t.poll()
		if err != nil {
			log.Printf("đọc log: %v", err)
		}
		if reset {
			h.resetRecords()
		}
		if len(recs) > 0 {
			h.publishRecords(recs)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
