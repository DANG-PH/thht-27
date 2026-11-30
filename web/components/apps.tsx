// Các "ứng dụng" phía nhận, dựng lại từ nhật ký của chính chúng (logs/*.jsonl):
// Finance → hóa đơn học phí, Notification → hộp thư sinh viên, Analytics → thống kê.

import { type Catalog, courseOf, feeOf, initials, money, studentName } from "@/lib/catalog";
import { clock, type Scenario } from "@/lib/derive";
import type { EvRecord, QueueInfo } from "@/lib/types";
import { Panel } from "./Panel";

/** Bản ghi "processed" của một ứng dụng, mỗi sự kiện một lần, CŨ nhất trước. */
function processedBy(records: EvRecord[], scenario: Scenario, match: (r: EvRecord) => boolean): EvRecord[] {
  const seen = new Set<string>();
  const out: EvRecord[] = [];
  for (const r of records) {
    if (r.scenario !== scenario || r.status !== "processed" || !match(r) || seen.has(r.event_id)) continue;
    seen.add(r.event_id);
    out.push(r);
  }
  return out;
}

const isDrop = (r: EvRecord) => r.event_type === "student.dropped";

export function invoiceNo(eventId: string): string {
  const [, run, seq] = eventId.split("-");
  return `HĐ-${(run ?? "").toUpperCase()}-${seq}`;
}

interface InvoiceRow {
  r: EvRecord;
  by: string;
  cancelled: boolean;
  redelivered: boolean;
  dupBlocked: boolean;
}

/**
 * Hóa đơn của Finance.
 * Kịch bản (i): mỗi sự kiện xử lý xong (hoặc bị nhận ra là đã xử lý – idempotent) là một hóa đơn.
 * Kịch bản (ii): student.enrolled → hóa đơn; student.dropped sau đó → hóa đơn bị hủy.
 */
function invoices(records: EvRecord[], scenario: Scenario): InvoiceRow[] {
  const rows = new Map<string, InvoiceRow>();
  const order: string[] = [];
  for (const r of records) {
    if (r.scenario !== scenario) continue;
    const mine = scenario === "work" ? r.service === "finance-worker" : r.service === "finance";
    if (!mine) continue;
    if (scenario === "work") {
      if (r.status === "processed" && !rows.has(r.event_id)) {
        rows.set(r.event_id, { r, by: r.instance, cancelled: false, redelivered: !!r.redelivered, dupBlocked: false });
        order.push(r.event_id);
      }
      if (r.status === "duplicate") {
        // W đầu tiên đã lập hóa đơn rồi chết trước khi ack; W sau nhận lại và bị chặn trùng.
        const by = /được (\S+) lập/.exec(r.note ?? "")?.[1] ?? "?";
        const row = rows.get(r.event_id);
        if (row) row.dupBlocked = true;
        else {
          rows.set(r.event_id, { r, by, cancelled: false, redelivered: true, dupBlocked: true });
          order.push(r.event_id);
        }
      }
      continue;
    }
    if (r.status !== "processed") continue;
    if (!isDrop(r)) {
      if (!rows.has(r.event_id)) {
        rows.set(r.event_id, { r, by: "finance", cancelled: false, redelivered: !!r.redelivered, dupBlocked: false });
        order.push(r.event_id);
      }
    } else {
      // Hủy hóa đơn còn hiệu lực gần nhất của cùng sinh viên + học phần.
      for (let i = order.length - 1; i >= 0; i--) {
        const row = rows.get(order[i])!;
        if (!row.cancelled && row.r.student_id === r.student_id && row.r.course_id === r.course_id) {
          row.cancelled = true;
          break;
        }
      }
    }
  }
  return order.map((id) => rows.get(id)!).reverse();
}

export function FinanceApp({ records, scenario, catalog }: { records: EvRecord[]; scenario: Scenario; catalog: Catalog | null }) {
  const rows = invoices(records, scenario);
  const active = rows.filter((x) => !x.cancelled);
  const total = active.reduce((s, x) => s + feeOf(catalog, x.r.course_id), 0);
  const blocked = rows.filter((x) => x.dupBlocked).length;
  const work = scenario === "work";
  return (
    <Panel
      title="Finance"
      role={work ? "consumer · W1 W2 W3" : "subscriber"}
      meta={work ? <span>CSDL hóa đơn, chống trùng theo event_id</span> : <code>student.*</code>}
      flush
    >
      <div className="pad">
        <div className="summary">
          <span>
            Hóa đơn <b>{active.length}</b>
          </span>
          <span>
            Phải thu <b>{money(total)}</b>
          </span>
          {work ? (
            <span title="Thông điệp bị giao lại sau khi hóa đơn đã lập: nhận ra theo event_id, không lập thêm">
              Trùng bị chặn <b>{blocked}</b>
            </span>
          ) : (
            <span>
              Đã hủy <b>{rows.length - active.length}</b>
            </span>
          )}
        </div>
      </div>
      {rows.length === 0 ? (
        <p className="empty">
          Chưa có hóa đơn. Bấm “Đăng ký” ở cột Academic phía trên – mỗi lượt sẽ thành một hóa đơn ở đây
          {work ? ", ghi rõ worker nào lập" : ""}.
        </p>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Hóa đơn</th>
                <th>Sinh viên · học phần</th>
                <th className="right">Số tiền</th>
                {work && <th>Lập bởi</th>}
                <th>Trạng thái</th>
              </tr>
            </thead>
            <tbody>
              {rows.slice(0, 8).map((x) => {
                const course = courseOf(catalog, x.r.course_id);
                return (
                  <tr key={x.r.event_id}>
                    <td className="mono">{invoiceNo(x.r.event_id)}</td>
                    <td className={x.cancelled ? "struck" : ""}>
                      {studentName(catalog, x.r.student_id)} · {course?.id ?? x.r.course_id}
                    </td>
                    <td className={x.cancelled ? "right num struck" : "right num"}>{money(feeOf(catalog, x.r.course_id))}</td>
                    {work && (
                      <td>
                        <span className="tag">{x.by}</span>
                      </td>
                    )}
                    <td>
                      {x.cancelled ? (
                        <span className="state drop">
                          <i className="dot dot-dropped" />
                          Đã hủy
                        </span>
                      ) : x.dupBlocked ? (
                        <span className="state drop" title="Lần giao lại bị nhận ra theo event_id, không lập thêm">
                          <i className="dot dot-dropped" />
                          Chặn trùng
                        </span>
                      ) : x.redelivered ? (
                        <span className="state warn" title="RabbitMQ giao lại vì worker trước chết khi chưa ack">
                          <i className="dot dot-again" />
                          Giao lại
                        </span>
                      ) : (
                        <span className="state">
                          <i className="dot dot-muted" />
                          Chờ thanh toán
                        </span>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </Panel>
  );
}

export function NotificationApp({
  records,
  catalog,
  queue,
}: {
  records: EvRecord[];
  catalog: Catalog | null;
  queue?: QueueInfo;
}) {
  const rows = processedBy(records, "pubsub", (r) => r.service === "notification").reverse();
  const off = queue ? queue.consumers === 0 : false;
  return (
    <Panel title="Notification" role="subscriber" meta={<code>student.*</code>} flush>
      {off && (
        <div className="pad">
          <p className="banner warn">
            Đang tắt – <b>{queue?.messages_ready ?? 0}</b> thông báo chờ trong <code>notification.events</code>. Bật lại sẽ
            gửi đủ.
          </p>
        </div>
      )}
      {rows.length === 0 ? (
        <p className="empty">Chưa có thông báo. Mỗi lượt đăng ký hoặc hủy ở kịch bản (ii) tạo một thông báo cho sinh viên.</p>
      ) : (
        <ul className="inbox">
          {rows.slice(0, 6).map((r) => {
            const name = studentName(catalog, r.student_id);
            const course = courseOf(catalog, r.course_id);
            const drop = isDrop(r);
            return (
              <li key={r.event_id} className="mail">
                <span className="avatar">{initials(name)}</span>
                <div>
                  <div className="mail-top">
                    <b>{name}</b>
                    <span className={drop ? "state drop" : "state ok"}>{drop ? "hủy" : "đăng ký"}</span>
                    <span className="time">{clock(r.ts).slice(0, 8)}</span>
                  </div>
                  <p>
                    {drop
                      ? `Đã hủy ${course?.name ?? r.course_id}; hoàn ${money(feeOf(catalog, r.course_id))}.`
                      : `Đăng ký ${course?.name ?? r.course_id} thành công, học phí ${money(feeOf(catalog, r.course_id))}.`}
                  </p>
                </div>
              </li>
            );
          })}
        </ul>
      )}
    </Panel>
  );
}

export function AnalyticsApp({ records, catalog }: { records: EvRecord[]; catalog: Catalog | null }) {
  const rows = processedBy(records, "pubsub", (r) => r.service === "analytics");
  const net = new Map<string, number>();
  const drops = new Map<string, number>();
  let enrolled = 0;
  let dropped = 0;
  let revenue = 0;
  for (const r of rows) {
    if (!r.course_id) continue;
    const sign = isDrop(r) ? -1 : 1;
    net.set(r.course_id, (net.get(r.course_id) ?? 0) + sign);
    if (sign < 0) {
      dropped++;
      drops.set(r.course_id, (drops.get(r.course_id) ?? 0) + 1);
    } else enrolled++;
    revenue += sign * feeOf(catalog, r.course_id);
  }
  const courses = catalog?.courses.map((c) => c.id) ?? [...net.keys()].sort();
  const max = Math.max(1, ...net.values());
  return (
    <Panel title="Analytics" role="subscriber" meta={<code>#</code>}>
      <div className="summary">
        <span>
          Đang đăng ký <b>{enrolled - dropped}</b>
        </span>
        <span>
          Lượt hủy <b>{dropped}</b>
        </span>
        <span>
          Học phí <b>{money(revenue)}</b>
        </span>
      </div>
      <div className="bars">
        {courses.map((id) => {
          const n = Math.max(0, net.get(id) ?? 0);
          const d = drops.get(id) ?? 0;
          return (
            <div key={id} className="bar-row">
              <span className="bar-label">
                <code style={{ justifySelf: "start" }}>{id}</code>
                <span>{courseOf(catalog, id)?.name}</span>
              </span>
              <div className="bar">
                <div className="bar-fill" style={{ width: `${(n / max) * 100}%` }} />
              </div>
              <span className="bar-value">
                {n}
                {d > 0 && <span className="bar-drop"> −{d}</span>}
              </span>
            </div>
          );
        })}
      </div>
      <p className="hint">Binding # – nhận mọi loại sự kiện, kể cả loại thêm sau này.</p>
    </Panel>
  );
}
