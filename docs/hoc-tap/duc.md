# Tài liệu học – Đức
## Giao diện Next.js, deploy Vercel, trình diễn

Mục tiêu: hiểu luồng tổng thể đủ để giải thích trước thầy; hiểu trang web lấy dữ liệu ở đâu và mỗi phần trên màn hình nghĩa là gì; tự deploy giao diện lên Vercel. **Không cần đọc code Go.**

---

## 1. Câu chuyện của hệ thống (đọc kỹ, nói lại được)

Sinh viên đăng ký học phần ở **Academic**. Bốn ứng dụng khác cần biết: **Finance** (lập hóa đơn), **Notification** (báo tin), **Analytics** (thống kê), **Game** (nhân vật trên bản đồ). Thay vì Academic gọi từng bên, Academic gửi **sự kiện** lên **RabbitMQ** (bưu điện trung gian); ai cần thì nhận.

```
                       ┌─ (i) 1 hàng đợi finance.work ─┬─► Worker W1
 Academic ─► RabbitMQ ─┤   mỗi thư → 1 worker           ├─► Worker W2     (chia việc)
                       │                                └─► Worker W3
                       └─ (ii) exchange academic.events ┬─► hàng đợi riêng Finance       (student.*)
                           mỗi ứng dụng 1 bản sao        ├─► hàng đợi riêng Notification  (student.*)
                           theo ĐĂNG KÝ của nó           ├─► hàng đợi riêng Analytics     (#  = mọi thứ)
                                                         └─► hàng đợi riêng Game          (student.enrolled)
```

| Thuật ngữ | Nói dễ hiểu |
|---|---|
| Sự kiện / thông điệp | Một lá thư: "SV001 đã đăng ký TH301", có mã `event_id` riêng |
| Queue (hàng đợi) | Hộp thư giữ thư tới khi có người lấy |
| Exchange | Phòng phân loại thư: nhìn nhãn thư rồi bỏ vào các hộp thư phù hợp |
| Routing key | Nhãn trên thư: `student.enrolled` (đăng ký) hoặc `student.dropped` (hủy) |
| Binding | "Hộp thư này nhận thư có nhãn khớp mẫu …" – `*` khớp 1 từ, `#` khớp mọi thứ |
| Ack | Người nhận báo "xử lý xong, xóa thư đi". Chưa ack mà chết → thư được giao lại |
| Dead-letter queue | Hộp chứa thư hỏng (sai định dạng) để người kiểm tra |
| Outbox | Academic ghi thư vào sổ của mình trước; RabbitMQ ngừng thì gửi bù sau |

---

## 2. Trang web lấy dữ liệu ở đâu

```
Trình duyệt ──(SSE: luồng dữ liệu một chiều)──► Dashboard API (Go)
                                                   ├─ đọc file nhật ký logs/*.jsonl của mọi ứng dụng
                                                   ├─ hỏi RabbitMQ: số thư trong từng hộp, binding
                                                   └─ hỏi Academic: outbox còn bao nhiêu thư chưa gửi
Trình duyệt ──POST /api/send──► Dashboard ──► Academic (khi bấm Đăng ký / Hủy / 12 lượt)
```

- **Trình duyệt không kết nối RabbitMQ.** Tắt trang web thì hệ thống vẫn chạy bình thường.
- **SSE (Server-Sent Events):** trình duyệt mở một kết nối, server đẩy dữ liệu xuống mỗi khi có dòng nhật ký mới. Đơn giản hơn WebSocket vì chỉ cần một chiều, trình duyệt tự kết nối lại.
- Mỗi dòng nhật ký có dạng:

```json
{"ts":"…","service":"finance-worker","instance":"W2","scenario":"work",
 "event_id":"ev-6eb0-003","event_type":"student.enrolled","status":"processed"}
```

`status` có thể là: `queued` (Academic ghi outbox), `published` (đã gửi lên RabbitMQ), `received` (ứng dụng nhận), `processed` (xử lý xong, đã ack), `duplicate` (nhận trùng, bỏ qua), `rejected` (sai định dạng → dead-letter), `subscribed` (ứng dụng vừa bật, kèm binding).

---

## 3. Code web – đọc theo thứ tự

| File | Làm gì |
|---|---|
| `web/lib/useEventStream.ts` | Mở `EventSource('/api/stream')`; nhận `snapshot` (lịch sử), `record` (dòng mới), `queues` (số liệu RabbitMQ, binding, outbox). Gom dòng mới 80 ms một lần cho đỡ giật |
| `web/lib/types.ts` | Kiểu dữ liệu (`EvRecord`, `QueueInfo`, `BindingInfo`) |
| `web/lib/derive.ts` | Tính toán từ nhật ký: lần gửi gần nhất, diễn biến từng sự kiện, chỉ số, subscriber có **phải** nhận sự kiện không (cùng quy tắc với `cmd/verify`) |
| `web/lib/topic.ts` | So khớp `*` / `#` giống RabbitMQ |
| `web/app/dashboard.tsx` | Bố cục trang: thanh trên, chọn kịch bản, dải chỉ số, sơ đồ + Academic, Thử nghiệm, ứng dụng phía nhận, bằng chứng |
| `web/components/Panel.tsx` | Khung chung của mọi khối (tiêu đề, vai trò, thông tin phụ) |
| `web/app/globals.css` | Toàn bộ giao diện: biến màu ở đầu file (sáng/tối), màu chỉ mang nghĩa trạng thái |
| `web/components/FlowDiagram.tsx` | Sơ đồ SVG. Mỗi dòng nhật ký mới → một "gói tin" chạy theo đường tương ứng (`pathFor`) |
| `web/components/RegistrationPortal.tsx` | Academic: Đăng ký, Hủy, 6/12 lượt, Thông điệp lỗi → `POST /api/send` |
| `web/components/apps.tsx` | Finance (hóa đơn), Notification (hộp thư), Analytics (thống kê) – dựng lại từ nhật ký của chính ứng dụng đó |
| `web/components/CampusMap.tsx` | Game: nhân vật đi tới tòa nhà học phần |
| `web/components/WorkBoard.tsx`, `PubSubBoard.tsx`, `Topology.tsx`, `EventFeed.tsx` | Tab bằng chứng |
| `web/app/api/*/route.ts` | Chỉ dùng khi web chạy cùng máy với Dashboard: chuyển tiếp `/api/*` |

**Gói tin chạy theo đường nào?** (`pathFor` trong FlowDiagram)

| Dòng nhật ký | Gói tin | Màu |
|---|---|---|
| Academic `published` | Academic → queue/exchange | xanh (đăng ký) / tím (hủy) |
| Consumer `received` | queue/exchange → ứng dụng | như trên; **vàng ↻** nếu `redelivered` (giao lại) |
| `rejected` / `dead-lettered` | queue → `academic.dead-letter` | đỏ |

Ở kịch bản (ii), khi bấm **Hủy**: Academic phát 1 gói tím; RabbitMQ chép vào 3 hộp có binding khớp → chỉ Finance, Notification, Analytics ghi `received` → chỉ 3 gói tím chạy ra, **không có gói nào tới Game**. Không có dòng code nào "giả vờ" điều này – trang chỉ vẽ lại nhật ký thật.

---

## 4. Mỗi phần trên màn hình nghĩa là gì

| Phần | Nói gì khi trình diễn |
|---|---|
| Nút chọn (i)/(ii) và tiêu đề | "Mỗi thông điệp → đúng một worker" / "mỗi subscriber đăng ký → một bản sao" |
| Hàng chỉ số | Đã gửi, đã xử lý (từ nhật ký – tức thời); Ready/Unacked (từ RabbitMQ – chậm ~1 giây); Giao lại; Trùng bị chặn; Outbox chờ gửi |
| Ô queue: các khe | Khe cam đặc = thư đang chờ (Ready), khe viền vàng = đang xử lý chưa ack (Unacked) |
| Chấm chạy trên sơ đồ | Một dòng nhật ký thật: xanh dương đăng ký, tím hủy, vàng giao lại, đỏ từ chối |
| Nhãn cam trên queue | Binding đọc từ RabbitMQ: `student.*`, `#`, `student.enrolled` |
| Nhãn "đang xử lý" / "chết?" trên ô worker | Worker đang giữ thư / thư nó giữ đã được worker khác xử lý (nó chết trước khi ack) |
| Ô Academic "outbox: N chờ gửi bù" | RabbitMQ đang ngừng, Academic vẫn nhận đăng ký và giữ thư trong sổ |
| Tab Đối chiếu | Kiểm tra giống `cmd/verify`; chữ **ĐẠT** khi đủ |
| Tab Topology | Bảng binding × loại sự kiện: queue nào nhận loại nào |

---

## 5. Repo FE riêng và deploy lên Vercel (tài khoản của Đức)

Giao diện có repo riêng: **<https://github.com/DANG-PH/thht-27-fe>** (tách từ thư mục `web/` của repo chính, giữ nguyên lịch sử). Backend (RabbitMQ, Academic, Dashboard, workers) vẫn chạy trên VPS của Đăng; Vercel chỉ chạy giao diện, trình duyệt gọi thẳng Dashboard API qua `https://thht27.dangpham.id.vn/api/*` (đã bật CORS).

Vercel **chỉ cho chủ repo** import repo thuộc tài khoản cá nhân – cộng tác viên (collaborator) không import được. Vì vậy repo phải thuộc tài khoản GitHub của Đức: Đăng **chuyển quyền sở hữu** repo sang Đức (hoặc Đức **fork** về).

1. Nhận repo `thht-27-fe` về tài khoản GitHub của Đức (nhận lời mời chuyển quyền, hoặc bấm *Fork*).
2. <https://vercel.com> → đăng nhập bằng GitHub → **Add New… → Project** → chọn `thht-27-fe`. Framework: Next.js (tự nhận), Root Directory: `./`.
3. **Environment Variables:** thêm `NEXT_PUBLIC_API_URL` = `https://thht27.dangpham.id.vn` (không có dấu `/` cuối).
4. **Deploy.** Mở link `*.vercel.app`: chấm "Trực tiếp" xanh là đã nhận dữ liệu. Từ đó mỗi lần push lên `main`, Vercel tự deploy lại.
5. Sửa giao diện: làm ở `thht-27-fe` (GitHub Actions của repo chạy typecheck + build). Báo Đăng chạy `make fe-pull` để đưa thay đổi về repo chính trước khi deploy VPS.

Kiểm tra nhanh khi lỗi:

| Hiện tượng | Nguyên nhân thường gặp |
|---|---|
| "Mất kết nối – đang thử lại" mãi | Sai `NEXT_PUBLIC_API_URL` (biến `NEXT_PUBLIC_*` được gắn lúc build → sửa xong phải **Redeploy**) |
| "Đang tải danh mục…" mãi | Academic trên VPS không chạy → báo Đăng (`pm2 ls`) |
| Bấm gửi báo "gửi quá nhiều lần" | Dashboard giới hạn 30 lần/phút cho trang công khai – chờ một chút |

Chạy giao diện trên máy mà dùng backend VPS (không cần Docker, Go):

```bash
cd web
npm install
NEXT_PUBLIC_API_URL=https://thht27.dangpham.id.vn npm run dev    # http://localhost:3000
```

(Trên Windows PowerShell: `$env:NEXT_PUBLIC_API_URL="https://thht27.dangpham.id.vn"; npm run dev`.)

---

## 6. Phần của Đức trong buổi trình diễn

Theo [kich-ban-demo.md](../kich-ban-demo.md): Đức cầm chuột. Các thao tác: "12 lượt" ở tab (i) → chỉ hóa đơn có tên worker; chuyển tab (ii) → "6 lượt" → chọn SV001, bấm **Hủy** TH301 → mở tab **Topology**; bấm "Thông điệp lỗi"; khi Đăng dừng RabbitMQ thì bấm Đăng ký vài lần và chỉ vào ô "Outbox chờ gửi".

---

## 7. Việc Đức tự tay làm

Để khi thầy hỏi "em làm gì trong dự án", Đức có phần của riêng mình – commit bằng tài khoản của Đức.

**Việc 1 – Deploy Vercel** (mục 5). Xong khi: link `*.vercel.app` chạy, chấm "Trực tiếp" xanh, bấm Đăng ký thấy chấm chạy trên sơ đồ. Gửi link cho nhóm.

**Việc 2 – Lọc nhật ký theo event ID hoặc tiến trình** (khoảng 1–2 giờ).

- File: `components/EventFeed.tsx`. Hiện bảng lấy 80 dòng cuối: `records.slice(-80).reverse()`.
- Thêm một ô nhập phía trên bảng (`useState` giữ chuỗi lọc; nhớ thêm `"use client";` ở đầu file vì có state).
- Lọc `records` **trước** khi cắt 80 dòng: giữ dòng có `event_id`, `service` hoặc `instance` chứa chuỗi đã nhập (không phân biệt hoa thường).
- Kiểu ô nhập: dùng lại class `field` có sẵn trong `globals.css`.
- Xong khi: gõ `ev-` + 4 ký tự của một lần gửi → chỉ còn các dòng của lần gửi đó; gõ `W2` → chỉ dòng của worker W2; xóa ô → như cũ. `npm run typecheck` và `npm run build` không lỗi.
- Commit vào `thht-27-fe` (GitHub Actions tự kiểm tra), báo Đăng chạy `make fe-pull`.

Khi vấn đáp, kể được: dữ liệu bảng đến từ đâu (SSE → `useEventStream` → mảng `records`), vì sao phải lọc trước khi cắt 80 dòng.

## 8. Câu hỏi Đức cần trả lời được

1. Trang web có kết nối RabbitMQ không? Lấy dữ liệu từ đâu?
2. Gói tin chạy trên sơ đồ có phải giả lập không?
3. Vì sao dùng SSE mà không dùng WebSocket?
4. Vì sao bấm "Hủy" thì không có gói tin tới Game?
5. Ready và Unacked khác nhau thế nào? Vì sao chậm hơn gói tin khoảng 1 giây?
6. Deploy trên Vercel thì web gọi backend ở đâu? Vì sao phải bật CORS?
7. Kể lại luồng mục 1 trong 1 phút.
