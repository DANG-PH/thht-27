import { clock } from "@/lib/derive";
import { TYPE_LABEL } from "@/lib/topic";
import type { EvRecord } from "@/lib/types";

/** Nhật ký gần nhất từ logs/*.jsonl – cùng nguồn dữ liệu với cmd/verify. */
export function EventFeed({ records }: { records: EvRecord[] }) {
  const recent = records.slice(-80).reverse();
  return (
    <section className="card">
      <header className="card-head">
        <h4>Nhật ký sự kiện</h4>
        <p className="hint">80 bản ghi mới nhất từ logs/*.jsonl (mỗi tiến trình một file), mới nhất ở trên.</p>
      </header>
      {recent.length === 0 ? (
        <p className="empty">Chưa có bản ghi nào.</p>
      ) : (
        <div className="table-wrap feed">
          <table>
            <thead>
              <tr>
                <th>Giờ</th>
                <th>Tiến trình</th>
                <th>Trạng thái</th>
                <th>Event ID</th>
                <th>Loại</th>
                <th>SV · học phần / ghi chú</th>
              </tr>
            </thead>
            <tbody>
              {recent.map((r, i) => (
                <tr key={`${r.ts}-${r.instance}-${r.event_id}-${r.status}-${i}`}>
                  <td className="mono">{clock(r.ts)}</td>
                  <td>{r.service === r.instance ? r.service : `${r.service} ${r.instance}`}</td>
                  <td>
                    <span className={`status ${r.status}`}>{r.status}</span>
                    {r.redelivered && <span className="tag tag-warn">↻</span>}
                  </td>
                  <td>{r.event_id ? <code>{r.event_id}</code> : <span className="muted">–</span>}</td>
                  <td className="muted">{r.event_type ? TYPE_LABEL[r.event_type] ?? r.event_type : ""}</td>
                  <td className="muted">
                    {r.status === "subscribed"
                      ? `${r.queue}${r.binding ? ` ← ${r.binding}` : ""}${r.new_queue ? " (queue mới)" : ""}`
                      : r.student_id
                        ? `${r.student_id} · ${r.course_id}${r.note ? ` – ${r.note}` : ""}`
                        : (r.note ?? "")}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
