// Các "ứng dụng" phía nhận, dựng lại từ nhật ký của chính chúng (logs/*.jsonl):
// Finance → hóa đơn học phí, Notification → hộp thư sinh viên, Analytics → thống kê.

import { type Catalog, courseOf, feeOf, initials, money, studentName } from "@/lib/catalog";
import { clock, hue, type Scenario } from "@/lib/derive";
import type { EvRecord, QueueInfo } from "@/lib/types";
import { AppWindow } from "./AppWindow";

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
  return (
    <AppWindow
      app="Finance"
      role={scenario === "work" ? "consumer" : "subscriber"}
      badge={scenario === "work" ? "W1 · W2 · W3" : <code>student.*</code>}
      title="Hóa đơn học phí"
      hint={
        scenario === "work"
          ? "Ba worker cùng lập hóa đơn từ một queue, ghi vào CSDL Finance; chống lập trùng theo event_id."
          : "Nhận cả đăng ký lẫn hủy (binding student.*): đăng ký → lập hóa đơn, hủy → hủy hóa đơn."
      }
    >
      <div className="kpis">
        <div className="kpi">
          <span className="kpi-label">Hóa đơn</span>
          <span className="kpi-value">{active.length}</span>
        </div>
        <div className="kpi">
          <span className="kpi-label">Tổng phải thu</span>
          <span className="kpi-value money">{money(total)}</span>
        </div>
        {scenario === "work" ? (
          <div className="kpi" title="Thông điệp bị giao lại sau khi hóa đơn đã lập: nhận ra theo event_id, không lập thêm">
            <span className="kpi-label">Trùng bị chặn</span>
            <span className="kpi-value">{blocked}</span>
          </div>
        ) : (
          <div className="kpi">
            <span className="kpi-label">Đã hủy</span>
            <span className="kpi-value">{rows.length - active.length}</span>
          </div>
        )}
      </div>
      {rows.length === 0 ? (
        <p className="empty">Chưa có hóa đơn. Đăng ký một học phần ở cổng Academic.</p>
      ) : (
        <ul className="invoices">
          {rows.slice(0, 7).map((x) => {
            const course = courseOf(catalog, x.r.course_id);
            return (
              <li key={x.r.event_id} className={x.cancelled ? "invoice cancelled" : "invoice"}>
                <div className="invoice-main">
                  <span className="invoice-no">{invoiceNo(x.r.event_id)}</span>
                  <span className="invoice-who">
                    {studentName(catalog, x.r.student_id)} · {course?.name ?? x.r.course_id}
                  </span>
                </div>
                <div className="invoice-side">
                  <span className="invoice-amount">{money(feeOf(catalog, x.r.course_id))}</span>
                  <span className="invoice-meta">
                    {scenario === "work" && <span className="tag">{x.by}</span>}
                    {x.redelivered && <span className="tag tag-warn">↻ giao lại</span>}
                    {x.dupBlocked && <span className="tag tag-dup">≡ chặn trùng</span>}
                    {x.cancelled ? <span className="tag tag-drop">Đã hủy</span> : <span className="tag tag-pending">Chờ thanh toán</span>}
                  </span>
                </div>
              </li>
            );
          })}
        </ul>
      )}
    </AppWindow>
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
    <AppWindow app="Notification" role="subscriber" badge={<code>student.*</code>} title="Hộp thư sinh viên"
      hint="Báo cho sinh viên khi đăng ký hoặc hủy (giả lập, không gửi thật).">
      {off && (
        <p className="banner warn">
          Notification đang tắt – <b>{queue?.messages_ready ?? 0}</b> thông báo chờ trong queue <code>notification.events</code>.
          Bật lại sẽ gửi đủ, không mất.
        </p>
      )}
      {rows.length === 0 ? (
        <p className="empty">Chưa có thông báo nào.</p>
      ) : (
        <ul className="inbox">
          {rows.slice(0, 6).map((r) => {
            const name = studentName(catalog, r.student_id);
            const course = courseOf(catalog, r.course_id);
            const drop = isDrop(r);
            return (
              <li key={r.event_id} className="mail">
                <span className="avatar" style={{ background: `hsl(${hue(r.student_id ?? "")} 55% 42%)` }}>
                  {initials(name)}
                </span>
                <div className="mail-body">
                  <div className="mail-top">
                    <b>{name}</b>
                    <span className={drop ? "tag tag-drop" : "tag tag-ok"}>{drop ? "Hủy" : "Đăng ký"}</span>
                    <span className="muted small mono">{clock(r.ts).slice(0, 8)}</span>
                  </div>
                  <p>
                    {drop ? (
                      <>
                        Đã hủy <b>{course?.name ?? r.course_id}</b>. Khoản {money(feeOf(catalog, r.course_id))} sẽ được hoàn.
                      </>
                    ) : (
                      <>
                        Đăng ký <b>{course?.name ?? r.course_id}</b> thành công ({course?.credits ?? "?"} tín chỉ). Học phí{" "}
                        {money(feeOf(catalog, r.course_id))}.
                      </>
                    )}
                  </p>
                </div>
              </li>
            );
          })}
        </ul>
      )}
    </AppWindow>
  );
}

export function AnalyticsApp({ records, catalog }: { records: EvRecord[]; catalog: Catalog | null }) {
  const rows = processedBy(records, "pubsub", (r) => r.service === "analytics");
  const net = new Map<string, number>();
  const drops = new Map<string, number>();
  let enrolled = 0;
  let dropped = 0;
  let credits = 0;
  let revenue = 0;
  for (const r of rows) {
    if (!r.course_id) continue;
    const sign = isDrop(r) ? -1 : 1;
    net.set(r.course_id, (net.get(r.course_id) ?? 0) + sign);
    if (sign < 0) {
      dropped++;
      drops.set(r.course_id, (drops.get(r.course_id) ?? 0) + 1);
    } else enrolled++;
    credits += sign * (courseOf(catalog, r.course_id)?.credits ?? 0);
    revenue += sign * feeOf(catalog, r.course_id);
  }
  const courses = catalog?.courses.map((c) => c.id) ?? [...net.keys()].sort();
  const max = Math.max(1, ...net.values());
  return (
    <AppWindow app="Analytics" role="subscriber" badge={<code>#</code>} title="Thống kê đăng ký"
      hint="Đăng ký mẫu # – nhận mọi sự kiện, kể cả loại sự kiện thêm sau này.">
      <div className="kpis">
        <div className="kpi">
          <span className="kpi-label">Đang đăng ký</span>
          <span className="kpi-value">{enrolled - dropped}</span>
        </div>
        <div className="kpi">
          <span className="kpi-label">Lượt hủy</span>
          <span className="kpi-value">{dropped}</span>
        </div>
        <div className="kpi">
          <span className="kpi-label">Học phí dự kiến</span>
          <span className="kpi-value money">{money(revenue)}</span>
        </div>
      </div>
      <div className="bars">
        {courses.map((id) => {
          const n = Math.max(0, net.get(id) ?? 0);
          const d = drops.get(id) ?? 0;
          return (
            <div key={id} className="bar-row">
              <span className="bar-label">
                <code>{id}</code>
                <span className="muted small">{courseOf(catalog, id)?.name}</span>
              </span>
              <div className="bar">
                <div className="bar-fill" style={{ width: `${(n / max) * 100}%` }} />
              </div>
              <b className="bar-value">
                {n}
                {d > 0 && <span className="bar-drop"> −{d}</span>}
              </b>
            </div>
          );
        })}
      </div>
      <p className="muted small">{credits} tín chỉ đang đăng ký.</p>
    </AppWindow>
  );
}
