#!/usr/bin/env bash
# Chạy toàn bộ kiểm thử tích hợp T1–T13 với RabbitMQ thật và lưu minh chứng vào docs/evidence/.
# Dùng trên Linux/macOS (hoặc Git Bash trên Windows). Cần Docker, curl, python3; Go nếu muốn build lại.
#
#   scripts/e2e.sh
#
# Có Go: build lại bin/ rồi chạy (máy cá nhân). Không có Go: dùng bin/ build sẵn (VPS – xem README).
# CẢNH BÁO: script xóa sạch dữ liệu RabbitMQ của demo (docker compose down -v), logs/ và state/.
set -uo pipefail
cd "$(dirname "$0")/.."

# Tài khoản RabbitMQ: cùng nguồn với docker-compose.yml và các chương trình Go (file .env nếu có).
if [ -f .env ]; then
	set -a
	. ./.env
	set +a
fi
MGMT_USER=${RABBITMQ_USER:-demo}
MGMT_PASS=${RABBITMQ_PASS:-demo}
MGMT_URL="http://127.0.0.1:${MGMT_PORT:-15672}"
HAVE_GO=0
command -v go >/dev/null 2>&1 && HAVE_GO=1

EVID=docs/evidence
RUN=.run
RABBIT=nmtht-rabbitmq
mkdir -p "$EVID" "$RUN" bin

# Không chạy chồng lên demo đang chạy bằng scripts/start-all.sh (script này xóa dữ liệu RabbitMQ).
for f in "$RUN"/*.pid; do
	if [ -e "$f" ] && kill -0 "$(cat "$f")" 2>/dev/null; then
		echo "Đang có tiến trình demo chạy ($(basename "$f" .pid)). Chạy scripts/stop.sh trước rồi thử lại."
		exit 1
	fi
done
pm2_online() { # có app thht27-* nào của pm2 đang online không
	command -v pm2 >/dev/null 2>&1 || return 1
	pm2 jlist 2>/dev/null | python3 -c 'import json, sys
raw = sys.stdin.read()
apps = json.loads(raw[raw.find("["):]) if "[" in raw else []
sys.exit(0 if any(a["name"].startswith("thht27-") and a["pm2_env"]["status"] == "online" for a in apps) else 1)'
}
if pm2_online; then
	echo "Các tiến trình pm2 thht27-* đang chạy. Dừng trước: pm2 stop deploy/ecosystem.config.js"
	exit 1
fi
rm -f "$EVID"/*.txt

declare -a PIDS=() RESULTS=()

title() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

# start <tên> <lệnh...>: chạy nền, output vào .run/<tên>.out
start() {
	local name=$1
	shift
	"$@" >"$RUN/$name.out" 2>&1 &
	echo $! >"$RUN/$name.pid"
	PIDS+=($!)
}

# stop <tên...>: dừng nhẹ nhàng bằng SIGTERM (giống nhấn Ctrl+C)
stop() {
	local name pid
	for name in "$@"; do
		pid=$(cat "$RUN/$name.pid" 2>/dev/null) || continue
		kill "$pid" 2>/dev/null
		wait "$pid" 2>/dev/null
	done
}

cleanup() {
	for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done
	wait 2>/dev/null
}
trap cleanup EXIT

# send <tham số academic...>: gửi, in ra mã lần gửi
send() {
	bin/academic "$@" 2>&1 | tee -a "$RUN/academic.out" | sed -n 's/.*lần gửi \([0-9a-f]\{4,32\}\):.*/\1/p'
}

# queues: bảng số thông điệp từng queue, lấy trực tiếp từ broker
queues() {
	docker exec "$RABBIT" rabbitmqctl list_queues -q name messages_ready messages_unacknowledged consumers | column -t
}

# wait_broker: chờ tới khi broker thật sự nhận lệnh (healthcheck có thể báo sống sớm hơn)
wait_broker() {
	local i
	docker compose up -d --wait >/dev/null 2>&1
	for ((i = 0; i < 60; i++)); do
		docker exec "$RABBIT" rabbitmqctl -q list_queues name >/dev/null 2>&1 && return 0
		sleep 0.5
	done
	echo "  (RabbitMQ chưa sẵn sàng sau 30 giây)"
	return 1
}

# restart_broker: khởi động lại RabbitMQ và chờ sẵn sàng
restart_broker() {
	docker compose restart rabbitmq >/dev/null 2>&1
	wait_broker
}

# queue_field <queue> <cột>: một giá trị của một queue (cột: messages_ready, consumers, ...)
queue_field() {
	docker exec "$RABBIT" rabbitmqctl list_queues -q name "$2" | awk -v q="$1" '$1 == q { print $2 }'
}

# wait_consumers <queue> <n>: chờ tối đa 20 giây tới khi queue có đủ n consumer
wait_consumers() {
	local i
	for ((i = 0; i < 40; i++)); do
		[ "$(queue_field "$1" consumers)" = "$2" ] && return 0
		sleep 0.5
	done
	echo "  (hết thời gian chờ $2 consumer trên $1)"
	return 1
}

# wait_verify <scenario> <run> <số giây> <file>: chạy verify tới khi ĐẠT hoặc hết giờ; ghi kết quả vào file
wait_verify() {
	local scenario=$1 run=$2 timeout=$3 out=$4 rc=1 i
	for ((i = 0; i < timeout * 4; i++)); do
		bin/verify -scenario "$scenario" -run "$run" >"$out.tmp" 2>&1
		rc=$?
		[ $rc -eq 0 ] && break
		sleep 0.25
	done
	{
		echo "\$ go run ./cmd/verify -scenario $scenario -run $run"
		cat "$out.tmp"
	} >>"$out"
	rm -f "$out.tmp"
	return $rc
}

# result <mã> <0|khác 0> <mô tả>
result() {
	local verdict="ĐẠT"
	[ "$2" -eq 0 ] || verdict="KHÔNG ĐẠT"
	RESULTS+=("$(printf '%-4s %-10s %s' "$1" "$verdict" "$3")")
	printf '  → %s: %s\n' "$1" "$verdict"
}

header() { # header <file> <mô tả>
	{
		echo "# $2"
		echo "# Chạy lúc: $(date '+%Y-%m-%d %H:%M:%S %Z')"
		echo
	} >"$1"
}

title "Chuẩn bị: RabbitMQ sạch, CSDL Finance sạch, build các chương trình"
docker compose down -v >/dev/null 2>&1
docker compose up -d --wait
rm -rf logs state "$RUN"/*.out "$RUN"/*.pid
if [ "$HAVE_GO" = 1 ]; then
	go build -o bin/ ./cmd/... || exit 1
else
	echo "  (không có Go – dùng bin/ build sẵn)"
	test -x bin/academic || { echo "Thiếu bin/academic"; exit 1; }
fi

# ---------------------------------------------------------------------------
title "T1 – Kịch bản (i): 3 worker chia tải 12 sự kiện"
F=$EVID/T1-chia-tai.txt
header "$F" "T1 – Một queue finance.work, ba Finance Worker, 12 sự kiện"
for w in W1 W2 W3; do start "$w" bin/finance-worker -id "$w" -delay 300ms; done
wait_consumers finance.work 3
ready=$?
run=$(send -mode work)
wait_verify work "$run" 30 "$F"
rc=$?
# Phải đủ CẢ BA worker cùng nhận việc (không chỉ "không trùng").
[ $ready -eq 0 ] && [ "$(grep -cE '^  W[123] +[1-9]' "$F")" = 3 ] || rc=1
result T1 $rc "Một queue, 3 worker cùng chia tải: mỗi sự kiện đúng một worker xử lý (lần gửi $run)"
stop W1 W2 W3

# ---------------------------------------------------------------------------
title "T2 – Lỗi: W1 chết khi đang xử lý thông điệp thứ 2"
F=$EVID/T2-worker-chet.txt
header "$F" "T2 – W1 chạy với -crash-on 2: chết khi đang xử lý thông điệp thứ 2, chưa ack"
start W1 bin/finance-worker -id W1 -delay 1s -crash-on 2
start W2 bin/finance-worker -id W2 -delay 1s
start W3 bin/finance-worker -id W3 -delay 1s
wait_consumers finance.work 3
run=$(send -mode work)
wait_verify work "$run" 40 "$F"
rc=$?
grep -q "Được RabbitMQ giao lại: ev-" "$F" || rc=1
{
	echo
	echo "--- Log của W1 (tiến trình chết giữa chừng):"
	cat "$RUN/W1.out"
	echo
	echo "--- Dòng [GIAO LẠI] ở W2/W3:"
	grep -h "GIAO LẠI" "$RUN/W2.out" "$RUN/W3.out"
} >>"$F"
result T2 $rc "Worker chết khi chưa ack: thông điệp được giao lại, vẫn xử lý đúng một lần (lần gửi $run)"
stop W1 W2 W3

# ---------------------------------------------------------------------------
title "T3 – Lỗi: thông điệp sai hợp đồng vào dead-letter queue"
F=$EVID/T3-sai-hop-dong.txt
header "$F" "T3 – Gửi 3 sự kiện hợp lệ và 1 thông điệp sai hợp đồng (-bad)"
start W2 bin/finance-worker -id W2 -delay 100ms
wait_consumers finance.work 1
run=$(send -mode work -n 3 -bad)
wait_verify work "$run" 20 "$F"
rc=$?
for _ in $(seq 1 20); do grep -qs "ev-$run-bad.*rejected" logs/*.jsonl && break; sleep 0.25; done
sleep 0.5
dlq=$(queue_field academic.dead-letter messages_ready)
[ "$dlq" = "1" ] || rc=1
{
	echo
	echo "--- Số thông điệp trong các queue (academic.dead-letter phải có 1):"
	queues
	echo
	echo "--- Nội dung thông điệp trong academic.dead-letter (đọc qua Management API, trả lại queue sau khi đọc):"
	curl -s -u "$MGMT_USER:$MGMT_PASS" -H 'content-type: application/json' -X POST \
		-d '{"count":1,"ackmode":"ack_requeue_true","encoding":"auto"}' \
		"$MGMT_URL/api/queues/%2F/academic.dead-letter/get" |
		python3 -c 'import json,sys
m = json.load(sys.stdin)[0]
p = m["properties"]
d = p.get("headers", {}).get("x-death", [{}])[0]
print("message_id :", p.get("message_id"))
print("payload    :", m["payload"])
print("x-death    : queue=%s reason=%s count=%s" % (d.get("queue"), d.get("reason"), d.get("count")))'
} >>"$F"
result T3 $rc "Thông điệp sai hợp đồng bị từ chối, nằm trong academic.dead-letter (lần gửi $run)"
stop W2

# ---------------------------------------------------------------------------
title "T7 + T8 – Gửi khi chưa có worker, rồi khởi động lại RabbitMQ"
F=$EVID/T7-T8-ben-vung.txt
header "$F" "T7 – Gửi 5 sự kiện khi chưa có worker; T8 – khởi động lại RabbitMQ trước khi bật worker"
run=$(send -mode work -n 5)
sleep 1
before=$(queue_field finance.work messages_ready)
{
	echo "--- Sau khi gửi, chưa có worker nào (finance.work phải có 5 thông điệp Ready):"
	queues
} >>"$F"
restart_broker
after=$(queue_field finance.work messages_ready)
{
	echo
	echo "--- Sau khi khởi động lại RabbitMQ (vẫn phải còn 5):"
	queues
	echo
} >>"$F"
start W1 bin/finance-worker -id W1 -delay 100ms
wait_verify work "$run" 30 "$F"
rc=$?
[ "$before" = "5" ] && [ "$after" = "5" ] || rc=1
result T7 "$([ "$before" = "5" ] && echo 0 || echo 1)" "Gửi khi chưa có worker: thông điệp chờ trong queue (lần gửi $run)"
result T8 $rc "RabbitMQ khởi động lại: 5 thông điệp còn nguyên, worker xử lý đủ (lần gửi $run)"
stop W1

# ---------------------------------------------------------------------------
title "T9 – Thời gian xử lý 12 sự kiện: 1 worker so với 3 worker"
F=$EVID/T9-mo-rong.txt
header "$F" "T9 – 12 sự kiện, mỗi sự kiện xử lý 500ms; đo từ lúc bắt đầu gửi tới khi verify ĐẠT"
measure() { # measure <số worker>
	local n=$1 i t0 t1 r
	for ((i = 1; i <= n; i++)); do start "W$i" bin/finance-worker -id "W$i" -delay 500ms; done
	wait_consumers finance.work "$n" >/dev/null
	t0=$(date +%s.%N)
	r=$(send -mode work)
	echo "=== $n worker" >>"$F"
	wait_verify work "$r" 60 "$F" >/dev/null
	t1=$(date +%s.%N)
	for ((i = 1; i <= n; i++)); do stop "W$i"; done
	awk -v a="$t0" -v b="$t1" 'BEGIN { printf "%.1f", b - a }'
}
t_one=$(measure 1)
t_three=$(measure 3)
printf '\nKẾT QUẢ ĐO: 1 worker = %s giây, 3 worker = %s giây\n' "$t_one" "$t_three" >>"$F"
result T9 "$(awk -v a="$t_one" -v b="$t_three" 'BEGIN { print (b < a ? 0 : 1) }')" "Thêm worker giảm thời gian xử lý: 1 worker ${t_one}s, 3 worker ${t_three}s"

# ---------------------------------------------------------------------------
# T11: W1 lập hóa đơn của thông điệp thứ 2 nó nhận, rồi chết TRƯỚC khi ack → RabbitMQ giao lại cho W2.
idem_case() { # idem_case <true|false> <file>
	local idem=$1 out=$2
	start W1 bin/finance-worker -id W1 -delay 200ms -crash-after 2 -idempotent="$idem"
	start W2 bin/finance-worker -id W2 -delay 200ms -idempotent="$idem"
	wait_consumers finance.work 2 >/dev/null
	local r
	r=$(send -mode work -n 6)
	wait_verify work "$r" 15 "$out"
	local v=$?
	{
		echo
		echo "--- Log của W1 (chết sau khi lập hóa đơn):"
		grep -h "SỰ CỐ\|lập hóa đơn" "$RUN/W1.out"
		echo
		echo "--- Dòng GIAO LẠI ở W2:"
		grep -h "GIAO LẠI\|bỏ qua\|lập hóa đơn" "$RUN/W2.out" | grep -A2 "GIAO LẠI"
	} >>"$out"
	stop W1 W2
	return $v
}

title "T11a – Worker chết SAU khi lập hóa đơn, TRƯỚC khi ack – KHÔNG idempotent"
F=$EVID/T11a-xu-ly-lap-khong-idempotent.txt
header "$F" "T11a – W1 -crash-after 2 -idempotent=false; W2 -idempotent=false; gửi 6 sự kiện"
idem_case false "$F"
rc=$?
# Kỳ vọng: verify KHÔNG ĐẠT vì CSDL có hóa đơn lập trùng – chứng minh vấn đề at-least-once.
if [ $rc -eq 1 ] && grep -q "LẬP TRÙNG" "$F"; then rc=0; else rc=1; fi
result T11a $rc "Không idempotent: thông điệp giao lại bị LẬP TRÙNG hóa đơn (verify phát hiện từ CSDL) – đúng như dự đoán"

title "T11b – Như T11a nhưng CÓ idempotent consumer"
F=$EVID/T11b-xu-ly-lap-idempotent.txt
header "$F" "T11b – W1 -crash-after 2; W2; idempotent (mặc định); gửi 6 sự kiện"
idem_case true "$F"
rc=$?
grep -q "Nhận trùng, bị chặn nhờ idempotent (event_id đã xử lý): ev-" "$F" || rc=1
result T11b $rc "Idempotent: lần giao lại bị nhận ra theo event_id, mỗi sự kiện đúng 1 hóa đơn"

# ---------------------------------------------------------------------------
title "T12 – RabbitMQ khởi động lại khi worker đang chạy: worker tự kết nối lại"
F=$EVID/T12-tu-ket-noi-lai.txt
header "$F" "T12 – W1, W2 đang chạy; khởi động lại RabbitMQ; gửi tiếp 6 sự kiện"
start W1 bin/finance-worker -id W1 -delay 100ms
start W2 bin/finance-worker -id W2 -delay 100ms
wait_consumers finance.work 2 >/dev/null
restart_broker
wait_consumers finance.work 2
reconnected=$?
run=$(send -mode work -n 6)
wait_verify work "$run" 30 "$F"
rc=$?
[ $reconnected -eq 0 ] || rc=1
{
	echo
	echo "--- Log W1/W2 quanh lúc broker khởi động lại:"
	grep -h "mất kết nối\|ĐÃ KẾT NỐI LẠI" "$RUN/W1.out" "$RUN/W2.out"
} >>"$F"
grep -q "ĐÃ KẾT NỐI LẠI" "$RUN/W1.out" || rc=1
result T12 $rc "Broker khởi động lại: worker tự kết nối lại, không cần khởi động lại tiến trình (lần gửi $run)"
stop W1 W2

# ---------------------------------------------------------------------------
title "T13 – RabbitMQ ngừng: Academic vẫn nhận đăng ký (Transactional Outbox), broker sống lại thì gửi bù"
F=$EVID/T13-outbox.txt
header "$F" "T13 – Dừng RabbitMQ, gọi POST /api/enroll của Academic, xem outbox, bật lại RabbitMQ"
ACAD=127.0.0.1:18199
start W1 bin/finance-worker -id W1 -delay 100ms
wait_consumers finance.work 1 >/dev/null
start academic-http bin/academic -serve "$ACAD"
for _ in $(seq 1 40); do curl -fs "http://$ACAD/api/health" >/dev/null && break; sleep 0.25; done
docker compose stop rabbitmq >/dev/null 2>&1
resp=$(curl -s -w '\n%{http_code}' -X POST -H 'content-type: application/json' -d '{"mode":"work","n":4}' "http://$ACAD/api/enroll")
code=$(echo "$resp" | tail -1)
run=$(echo "$resp" | head -1 | python3 -c 'import json, sys; print(json.load(sys.stdin).get("run", ""))' 2>/dev/null)
sleep 3
pending=$(curl -s "http://$ACAD/api/outbox" | python3 -c 'import json, sys; print(json.load(sys.stdin)["pending"])' 2>/dev/null)
{
	echo "--- RabbitMQ đã dừng. Gọi POST /api/enroll {\"mode\":\"work\",\"n\":4}:"
	echo "HTTP $code  $(echo "$resp" | head -1)"
	echo
	echo "--- 3 giây sau, broker vẫn ngừng: GET /api/outbox → pending = $pending"
	echo
	echo "--- Log Academic trong lúc broker ngừng (relay thử lại, chờ tăng dần):"
	grep -h "outbox:" "$RUN/academic-http.out" | head -5
	echo
} >>"$F"
wait_broker
wait_verify work "$run" 45 "$F"
rc=$?
[ "$code" = "202" ] && [ "$pending" = "4" ] || rc=1
{
	echo
	echo "--- Log Academic sau khi broker sống lại (gửi bù từ outbox):"
	grep -h "gửi bù\|broker đã xác nhận" "$RUN/academic-http.out" | tail -5
	echo
	echo "--- W1 tự kết nối lại:"
	grep -h "mất kết nối\|ĐÃ KẾT NỐI LẠI" "$RUN/W1.out" | tail -3
} >>"$F"
grep -q "gửi bù" "$RUN/academic-http.out" || rc=1
result T13 $rc "Broker ngừng: Academic vẫn nhận đăng ký (HTTP $code, outbox giữ $pending sự kiện), broker sống lại thì gửi bù đủ (lần gửi $run)"
stop academic-http W1

# ---------------------------------------------------------------------------
title "T4 – Kịch bản (ii): Finance, Notification, Analytics mỗi bên một bản sao"
F=$EVID/T4-pubsub.txt
header "$F" "T4 – Publish 5 sự kiện lên exchange academic.events, ba subscriber"
start finance bin/finance-sub
start notification bin/notification-sub -delay 100ms
start analytics bin/analytics-sub
for q in finance.events notification.events analytics.events; do wait_consumers "$q" 1; done
run=$(send -mode pubsub -n 5)
wait_verify pubsub "$run" 20 "$F"
rc=$?
{
	echo
	echo "--- Cùng một event ID ev-$run-001 trong log của cả ba subscriber:"
	grep -h "ev-$run-001" "$RUN/finance.out" "$RUN/notification.out" "$RUN/analytics.out"
	echo
	echo "--- Binding của exchange academic.events (mỗi subscriber tự đăng ký queue của mình):"
	docker exec "$RABBIT" rabbitmqctl list_bindings -q source_name destination_name routing_key |
		awk '$1 == "academic.events"' | column -t
} >>"$F"
result T4 $rc "Pub/Sub: cùng một sự kiện tới cả ba subscriber (lần gửi $run)"

# ---------------------------------------------------------------------------
title "T5 – Notification tạm tắt rồi bật lại"
F=$EVID/T5-subscriber-tam-tat.txt
header "$F" "T5 – Tắt Notification, gửi 5 sự kiện, rồi bật lại"
stop notification
run=$(send -mode pubsub -n 5)
for _ in $(seq 1 20); do [ "$(queue_field notification.events messages_ready)" = "5" ] && break; sleep 0.25; done
waiting=$(queue_field notification.events messages_ready)
{
	echo "--- Khi Notification đang tắt (notification.events phải có 5 thông điệp Ready):"
	queues
	echo
} >>"$F"
start notification bin/notification-sub -delay 100ms
wait_verify pubsub "$run" 20 "$F"
rc=$?
[ "$waiting" = "5" ] || rc=1
result T5 $rc "Subscriber tạm tắt: queue riêng giữ 5 thông điệp, bật lại nhận đủ (lần gửi $run)"
prev=$run

# ---------------------------------------------------------------------------
title "T6 – Thêm Nhật ký đăng ký mới subscriber, không sửa Academic"
F=$EVID/T6-them-subscriber.txt
header "$F" "T6 – Chạy thêm cmd/audit-sub (subscriber thứ tư), gửi 3 sự kiện"
start audit bin/audit-sub
wait_consumers audit.events 1
run=$(send -mode pubsub -n 3)
wait_verify pubsub "$run" 20 "$F"
rc=$?
{
	echo
	echo "--- Lần gửi TRƯỚC khi có Nhật ký đăng ký mới ($prev): cột audit phải là '· (chưa tham gia)' vì lúc đó chưa có queue audit.events"
	echo "\$ go run ./cmd/verify -scenario pubsub -run $prev"
	bin/verify -scenario pubsub -run "$prev"
	echo
	echo "--- Log khởi động của Nhật ký đăng ký mới (queue mới tạo):"
	grep -h "queue riêng" "$RUN/audit.out"
	echo
	echo "--- Commit thêm Nhật ký đăng ký mới chỉ thêm đúng file của Nhật ký đăng ký mới, không đụng file nào của Academic:"
	audit_commit=$(git log --diff-filter=A --format=%h -1 -- cmd/audit-sub 2>/dev/null)
	[ -n "$audit_commit" ] && git show --stat --format='%h %s' "$audit_commit"
} >>"$F" 2>&1
# Read the whole pipe: grep -q can close early, SIGPIPE verify, and fail under pipefail.
bin/verify -scenario pubsub -run "$prev" 2>/dev/null | grep -E '^  audit +0/0 ' >/dev/null || rc=1
result T6 $rc "Thêm subscriber mới không sửa publisher; nhận sự kiện mới, không nhận sự kiện cũ (lần gửi $run)"

# ---------------------------------------------------------------------------
title "T10 – Mỗi subscriber nhận theo ĐĂNG KÝ của mình (student.enrolled / student.dropped)"
F=$EVID/T10-theo-dang-ky.txt
header "$F" "T10 – Gửi 3 sự kiện đăng ký rồi 2 sự kiện hủy; Nhật ký đăng ký mới chỉ đăng ký student.enrolled"
{
	echo "--- Binding của exchange academic.events (lấy từ broker):"
	docker exec "$RABBIT" rabbitmqctl list_bindings -q source_name destination_name routing_key |
		awk '$1 == "academic.events"' | column -t
	echo
} >>"$F"
run_en=$(send -mode pubsub -n 3)
run=$(send -mode pubsub -type dropped -n 2)
wait_verify pubsub "$run_en" 20 "$F" >/dev/null
wait_verify pubsub "$run" 20 "$F"
rc=$?
sleep 0.5
bin/verify -scenario pubsub -run "$run" 2>/dev/null | grep -E '^  audit +0/0 ' >/dev/null || rc=1
bin/verify -scenario pubsub -run "$run" 2>/dev/null | grep -E '^  analytics +2/2 ' >/dev/null || rc=1
grep -q "dropped" "$RUN/audit.out" && rc=1
{
	echo
	echo "--- Log của Nhật ký đăng ký mới không có sự kiện hủy nào (grep 'dropped' phải rỗng):"
	grep -c "dropped" "$RUN/audit.out" || true
	echo
	echo "--- Finance nhận sự kiện hủy:"
	grep -h "hủy nghĩa vụ" "$RUN/finance.out"
} >>"$F"
result T10 $rc "student.dropped tới Finance/Notification/Analytics, KHÔNG tới Nhật ký đăng ký mới (binding student.enrolled) (lần gửi $run)"

stop finance notification audit analytics
cp "$RUN/analytics.out" "$EVID/analytics-thong-ke.txt"

# ---------------------------------------------------------------------------
title "Kiểm thử đơn vị"
if [ "$HAVE_GO" = 1 ]; then
	F=$EVID/unit-tests.txt
	header "$F" "Kiểm thử đơn vị: go test ./..."
	go test ./... >>"$F" 2>&1
	result U $? "go test ./... (hợp đồng thông điệp, topic matching, idempotent, verify, dashboard)"
else
	echo "  (không có Go – kiểm thử đơn vị chạy ở máy cá nhân / CI: make test)"
fi

{
	echo "TÓM TẮT KIỂM THỬ – $(date '+%Y-%m-%d %H:%M:%S %Z') – máy: $(hostname)"
	echo "$( [ "$HAVE_GO" = 1 ] && go version || echo "bin/ build sẵn bằng Go $(grep -m1 '^go ' go.mod | cut -d' ' -f2)"), RabbitMQ $(docker exec "$RABBIT" rabbitmqctl version)"
	echo
	printf '%s\n' "${RESULTS[@]}"
} | tee "$EVID/summary.txt"
