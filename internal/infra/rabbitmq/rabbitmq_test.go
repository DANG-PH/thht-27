package rabbitmq

import "testing"

// Quy tắc so khớp của exchange topic – giống cách RabbitMQ chọn queue nhận bản sao.
func TestTopicMatch(t *testing.T) {
	cases := []struct {
		pattern, key string
		want         bool
	}{
		{"student.enrolled", "student.enrolled", true},
		{"student.enrolled", "student.dropped", false},
		{"student.*", "student.enrolled", true},
		{"student.*", "student.dropped", true},
		{"student.*", "student", false},               // * phải khớp đúng MỘT từ
		{"student.*", "student.enrolled.late", false}, // ... không phải hai từ
		{"#", "student.enrolled", true},
		{"#", "payment.completed", true},
		{"student.#", "student", true}, // # khớp cả KHÔNG từ nào
		{"student.#", "student.enrolled.late", true},
		{"*.enrolled", "student.enrolled", true},
		{"*.enrolled", "student.dropped", false},
		{"payment.*", "student.enrolled", false},
		{"#.dropped", "student.dropped", true},
	}
	for _, c := range cases {
		if got := TopicMatch(c.pattern, c.key); got != c.want {
			t.Errorf("TopicMatch(%q, %q) = %v, muốn %v", c.pattern, c.key, got, c.want)
		}
	}
}
