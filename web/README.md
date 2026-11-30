# thht-27-fe – Giao diện demo Chủ đề 07 (Message Queue & Pub/Sub)

Trang web trình diễn trực quan cho bài tập lớn **Nhập môn Tích hợp hệ thống – Chủ đề 07**: Academic phát sự kiện
`student.enrolled` / `student.dropped` qua RabbitMQ tới Finance, Notification, Analytics, Game.

- Bản chạy trên VPS: <https://thht27.dangpham.id.vn>
- Backend (Go, RabbitMQ), báo cáo, kiểm thử: <https://github.com/DANG-PH/thht-27> – thư mục `web/` ở đó là bản gốc của repo này
- Tài liệu học cho người làm FE: <https://github.com/DANG-PH/thht-27/blob/main/docs/hoc-tap/duc.pdf>

Next.js 16 · React 19 · TypeScript · IBM Plex Sans/Mono. Không có thư viện giao diện ngoài: sơ đồ vẽ bằng SVG, CSS viết tay theo kiểu bảng điều khiển vận hành (nền xám ấm, viền 1px, một màu nhấn cam RabbitMQ, có dark mode).

## Trang web lấy dữ liệu ở đâu

Trình duyệt **không** kết nối RabbitMQ. Mọi dữ liệu đi qua **Dashboard API** (Go, chạy trên VPS):

| Endpoint | Dùng cho |
|---|---|
| `GET /api/stream` | Server-Sent Events: `snapshot` (lịch sử nhật ký), `record` (dòng mới), `queues` (số liệu queue, binding, outbox) |
| `GET /api/catalog` | Danh sách sinh viên, học phần, học phí |
| `POST /api/send` | Gửi đăng ký / hủy (chuyển sang Academic). Body: `{"mode":"work\|pubsub","type":"enrolled\|dropped","n":6}` hoặc `{"mode":"pubsub","student_id":"SV001","course_id":"TH301"}` |

Biến môi trường:

| Biến | Khi nào |
|---|---|
| `NEXT_PUBLIC_API_URL` | Web chạy **khác máy** với Dashboard (Vercel, máy cá nhân dùng backend VPS): `https://thht27.dangpham.id.vn`. Gắn vào lúc build – đổi xong phải build/deploy lại |
| `DASHBOARD_URL` | Web chạy **cùng máy** với Dashboard (VPS, máy chạy cả backend): server Next.js chuyển tiếp `/api/*` tới đây, mặc định `http://127.0.0.1:8080` |

## Chạy trên máy (dùng backend trên VPS)

```bash
npm install
NEXT_PUBLIC_API_URL=https://thht27.dangpham.id.vn npm run dev     # http://localhost:3000
```

Windows PowerShell: `$env:NEXT_PUBLIC_API_URL="https://thht27.dangpham.id.vn"; npm run dev`.

Kiểm tra trước khi push: `npm run typecheck && npm run build` (GitHub Actions cũng chạy hai lệnh này).

## Deploy lên Vercel

Vercel chỉ cho **chủ repo** import repo thuộc tài khoản cá nhân, nên repo này phải nằm ở tài khoản GitHub của người deploy (chuyển quyền sở hữu hoặc fork).

1. <https://vercel.com> → **Add New… → Project** → chọn repo này. Framework: Next.js (tự nhận), Root Directory: `./`.
2. **Environment Variables:** `NEXT_PUBLIC_API_URL` = `https://thht27.dangpham.id.vn` (không có `/` ở cuối).
3. **Deploy.** Mỗi lần push lên `main`, Vercel tự deploy lại.

Kiểm tra: chấm "Trực tiếp" ở góc phải chuyển xanh, sơ đồ có số liệu. Nếu "Mất kết nối" mãi: sai `NEXT_PUBLIC_API_URL` (sửa rồi **Redeploy**) hoặc backend trên VPS đang dừng.

## Cấu trúc

```
app/dashboard.tsx              bố cục trang: chọn kịch bản, dải chỉ số, sơ đồ + Academic, thử nghiệm, ứng dụng, bằng chứng
app/globals.css                toàn bộ giao diện: biến màu sáng/tối ở đầu file; màu chỉ mang nghĩa trạng thái
components/Panel.tsx           khung chung của mọi khối
app/api/*/route.ts             chỉ dùng khi chạy cùng máy với Dashboard: chuyển tiếp /api/*
components/FlowDiagram.tsx     sơ đồ luồng – mỗi dòng nhật ký mới là một gói tin chạy trên sơ đồ
components/RegistrationPortal  cổng Academic: Đăng ký, Hủy, 6/12 lượt, thông điệp lỗi
components/apps.tsx            Finance (hóa đơn), Notification (hộp thư), Analytics (thống kê)
components/CampusMap.tsx       Game (bản đồ trường)
components/WorkBoard, PubSubBoard, Topology, EventFeed   tab bằng chứng
lib/useEventStream.ts          kết nối SSE, giữ trạng thái
lib/derive.ts, lib/topic.ts    tính toán từ nhật ký – cùng quy tắc với cmd/verify bên Go
```

## Đồng bộ với repo chính

Repo này được tách từ thư mục `web/` của `thht-27` bằng `git subtree` (giữ lịch sử). Người giữ repo chính đồng bộ:

```bash
make fe-pull    # lấy thay đổi từ thht-27-fe về web/
make fe-push    # đẩy thay đổi của web/ sang thht-27-fe
```
