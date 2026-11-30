import { currentBinding, expects, latestRun, subscribers, subscriptionAt, trailsOfRun } from "@/lib/derive";
import { TYPE_LABEL } from "@/lib/topic";
import type { EvRecord } from "@/lib/types";

/**
 * Kịch bản (ii): ma trận sự kiện × subscriber của lần gửi gần nhất – cùng quy tắc với cmd/verify:
 * subscriber chỉ phải có bản sao của những sự kiện khớp binding của nó.
 */
export function PubSubBoard({ records }: { records: EvRecord[] }) {
  const run = latestRun(records, "pubsub");
  const subs = subscribers(records);
  const trails = run ? trailsOfRun(records, "pubsub", run) : [];
  const normal = trails.filter((t) => !t.malformed);
  const malformed = trails.filter((t) => t.malformed);

  const got = new Map<string, number>();
  const want = new Map<string, number>();
  let unexpected = 0;
  const rows = normal.map((t) => (
    <tr key={t.id}>
      <td className="mono">{t.id}</td>
      <td>
        <span className={t.eventType === "student.dropped" ? "state drop" : "state"}>
          <i className={t.eventType === "student.dropped" ? "dot dot-dropped" : "dot dot-enrolled"} />
          {TYPE_LABEL[t.eventType] ?? t.eventType}
        </span>
      </td>
      {subs.map((s) => {
        const mine = t.steps.filter((x) => x.service === s.service);
        const done = mine.filter((x) => x.status === "processed" || x.status === "duplicate").length;
        if (!expects(s, t)) {
          if (mine.length > 0) {
            unexpected++;
            return <td key={s.service} className="miss" title="Nhận sự kiện không đăng ký – lỗi định tuyến">!</td>;
          }
          const joined = subscriptionAt(s, t.ts).joined;
          return (
            <td key={s.service} className="skip" title={joined ? "Không đăng ký loại sự kiện này – exchange không chép vào queue" : "Tham gia sau lần gửi này"}>
              {joined ? "–" : "·"}
            </td>
          );
        }
        want.set(s.service, (want.get(s.service) ?? 0) + 1);
        if (done > 0) {
          got.set(s.service, (got.get(s.service) ?? 0) + 1);
          return <td key={s.service} className="ok">{done > 1 ? `✓×${done}` : "✓"}</td>;
        }
        if (mine.length > 0) return <td key={s.service} className="pending">…</td>;
        return <td key={s.service} className="miss">✗</td>;
      })}
    </tr>
  ));
  const pass =
    normal.length > 0 && subs.length > 0 && unexpected === 0 && subs.every((s) => (got.get(s.service) ?? 0) === (want.get(s.service) ?? 0));

  return (
    <div className="ev">
      <header>
        <h4>Ma trận sự kiện × subscriber – lần gửi gần nhất</h4>
        <p className="hint">
          ✓ đã xử lý · … đang xử lý · ✗ thiếu (subscriber đang tắt) · – không đăng ký loại này · · tham gia sau lần gửi.
        </p>
      </header>
      {run ? (
        <>
          <p className="runline">
            <span>
              Lần gửi <code>{run}</code>: {normal.length} sự kiện; mỗi subscriber phải có bản sao của đúng những sự kiện khớp
              binding
            </span>
            <span className={pass ? "verdict ok" : "verdict pending"}>{pass ? "ĐẠT" : "chưa đủ"}</span>
          </p>
          <div className="table-wrap">
            <table className="matrix">
              <thead>
                <tr>
                  <th>Event ID</th>
                  <th>Loại</th>
                  {subs.map((s) => (
                    <th key={s.service}>
                      {s.service}
                      <span className="th-binding">{currentBinding(s) ?? "student.enrolled"}</span>
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>{rows}</tbody>
              <tfoot>
                <tr>
                  <td colSpan={2}>Đã xử lý / phải nhận</td>
                  {subs.map((s) => (
                    <td key={s.service}>
                      {got.get(s.service) ?? 0}/{want.get(s.service) ?? 0}
                    </td>
                  ))}
                </tr>
              </tfoot>
            </table>
          </div>
          {malformed.map((t) => (
            <p key={t.id} className="muted small">
              <code>{t.id}</code> (sai hợp đồng):{" "}
              {t.steps.map((s) => `${s.service}: ${s.status}`).join(", ") || "chưa có subscriber nào xử lý"}
            </p>
          ))}
        </>
      ) : (
        <p className="empty">Chưa có lần gửi nào ở kịch bản (ii).</p>
      )}
    </div>
  );
}
