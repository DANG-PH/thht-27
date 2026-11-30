import { topicMatch } from "@/lib/topic";
import type { BindingInfo, QueueInfo } from "@/lib/types";

const TYPES = ["student.enrolled", "student.dropped", "payment.completed"];

/**
 * Topology đọc THẲNG từ RabbitMQ (Management API): exchange academic.events có những binding nào,
 * và mỗi loại sự kiện sẽ được chép vào queue nào. Đây là "đăng ký" của từng subscriber.
 * payment.completed là sự kiện giả định – để thấy mẫu # nhận cả sự kiện chưa tồn tại.
 */
export function Topology({ bindings, queues }: { bindings: BindingInfo[]; queues: Map<string, QueueInfo> }) {
  const byQueue = new Map<string, string[]>();
  for (const b of bindings) byQueue.set(b.queue, [...(byQueue.get(b.queue) ?? []), b.key]);
  const rows = [...byQueue.entries()].sort(([a], [b]) => a.localeCompare(b));
  return (
    <section className="card">
      <header className="card-head">
        <h4>Binding của exchange <code>academic.events</code> – đọc từ broker</h4>
        <p className="hint">
          Mỗi subscriber tự tạo queue và tự bind với mẫu nó cần. Exchange topic so khớp routing key (= loại sự kiện) với mẫu:{" "}
          <code>*</code> khớp đúng một từ, <code>#</code> khớp không hoặc nhiều từ.
        </p>
      </header>
      {rows.length === 0 ? (
        <p className="empty">Chưa có binding nào – chạy các subscriber trước.</p>
      ) : (
        <div className="table-wrap">
          <table className="matrix topo">
            <thead>
              <tr>
                <th>Queue</th>
                <th>Binding key</th>
                <th>Consumer</th>
                {TYPES.map((t) => (
                  <th key={t}>
                    <code>{t}</code>
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map(([queue, keys]) => {
                const q = queues.get(queue);
                return (
                  <tr key={queue}>
                    <td>
                      <code>{queue}</code>
                    </td>
                    <td>
                      {keys.map((k) => (
                        <code key={k} className="key-chip">
                          {k}
                        </code>
                      ))}
                    </td>
                    <td className={q && q.consumers === 0 ? "miss" : ""}>{q?.consumers ?? "–"}</td>
                    {TYPES.map((t) => {
                      const hit = keys.some((k) => topicMatch(k, t));
                      return (
                        <td key={t} className={hit ? "ok" : "skip"}>
                          {hit ? "nhận" : "–"}
                        </td>
                      );
                    })}
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
