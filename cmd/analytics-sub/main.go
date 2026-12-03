// Analytics – subscriber của kịch bản (ii).
//
// Thống kê số lượt đăng ký, hủy và tổng tín chỉ theo học phần. Analytics đăng ký mẫu "#" – nhận MỌI
// sự kiện trên exchange, kể cả loại sự kiện mới sau này (Academic thêm sự kiện thì Analytics tự có dữ liệu).
//
// Số liệu giữ trong bộ nhớ: đây là dữ liệu dẫn xuất từ luồng sự kiện, khởi động lại thì đếm lại
// từ các sự kiện nhận sau đó.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
	"syscall"
	"text/tabwriter"

	"nmtht/chude07/internal/config"
	"nmtht/chude07/internal/event"
	"nmtht/chude07/internal/transport/consumer"
)

// courseStat: số liệu của một học phần.
type courseStat struct {
	name    string
	count   int // số sinh viên đang đăng ký (đăng ký − hủy)
	dropped int
	credits int
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Không cần khóa (mutex): consumer.Run gọi hàm nghiệp vụ lần lượt từng thông điệp trong một vòng lặp,
	// không bao giờ hai lời gọi chạy cùng lúc.
	stats := map[string]*courseStat{}
	total := 0 // tổng số lượt đang đăng ký, mọi học phần

	err = consumer.Run(ctx, consumer.Options{
		URL:        cfg.AMQPURL,
		LogDir:     cfg.LogDir,
		Service:    "analytics",
		Queue:      "analytics.events", // queue riêng của Analytics
		BindingKey: "#",                // nhận mọi sự kiện
	}, func(ev event.Event) error {
		// Nhận cả đăng ký lẫn hủy (binding "#"): đăng ký thì cộng, hủy thì trừ.
		s, ok := stats[ev.CourseID]
		if !ok {
			s = &courseStat{name: ev.CourseName}
			stats[ev.CourseID] = s
		}
		if ev.Enrolled() {
			s.count++
			s.credits += ev.Credits
			total++
		} else {
			s.count--
			s.dropped++
			s.credits -= ev.Credits
			total--
		}
		log.Printf("  thống kê: %s còn %d SV (%d TC, %d lượt hủy) | tổng %d", ev.CourseID, s.count, s.credits, s.dropped, total)
		return nil
	})

	// Run chỉ trả về khi dừng (Ctrl+C) hoặc gặp lỗi không tự xử lý được → in bảng tổng kết rồi thoát.
	printSummary(stats, total)
	if err != nil {
		log.Fatal(err)
	}
}

// printSummary in bảng thống kê khi dừng Analytics (Ctrl+C).
func printSummary(stats map[string]*courseStat, total int) {
	ids := make([]string, 0, len(stats))
	for id := range stats {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	fmt.Printf("\nTHỐNG KÊ ĐĂNG KÝ (đang đăng ký: %d)\n", total)
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "HỌC PHẦN\tTÊN\tĐANG ĐĂNG KÝ\tLƯỢT HỦY\tTỔNG TÍN CHỈ")
	for _, id := range ids {
		s := stats[id]
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%d\n", id, s.name, s.count, s.dropped, s.credits)
	}
	tw.Flush()
}
