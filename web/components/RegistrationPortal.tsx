"use client";

// Cổng đăng ký học phần – giao diện của Academic (Producer).
// "Đăng ký" = Academic phát MỘT sự kiện student.enrolled; "Hủy" = student.dropped (kịch bản ii).

import { useEffect, useState } from "react";
import { type Catalog, money } from "@/lib/catalog";
import type { Scenario } from "@/lib/derive";
import { Panel } from "./Panel";

interface SendResult {
  run: string;
  target: string;
  event_ids: string[];
}

export function RegistrationPortal({ api, scenario, catalog }: { api: string; scenario: Scenario; catalog: Catalog | null }) {
  const [student, setStudent] = useState("");
  const [busy, setBusy] = useState<string | null>(null);
  const [msg, setMsg] = useState<{ ok: boolean; text: string } | null>(null);

  useEffect(() => {
    if (!student && catalog?.students.length) setStudent(catalog.students[0].id);
  }, [catalog, student]);

  async function send(key: string, body: Record<string, unknown>) {
    setBusy(key);
    setMsg(null);
    try {
      const res = await fetch(`${api}/api/send`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ mode: scenario, ...body }),
      });
      const data = await res.json();
      if (!res.ok) {
        setMsg({ ok: false, text: data.error ?? `HTTP ${res.status}` });
      } else {
        const r = data as SendResult;
        const ids = r.event_ids;
        const label = ids.length === 1 ? ids[0] : `${ids.length} sự kiện (${ids[0]} … ${ids[ids.length - 1]})`;
        setMsg({ ok: true, text: `HTTP ${res.status} · ${label} đã ghi vào outbox, relay gửi tới ${r.target}.` });
      }
    } catch (e) {
      setMsg({ ok: false, text: `Không gọi được máy chủ: ${String(e)}` });
    } finally {
      setBusy(null);
    }
  }

  const pubsub = scenario === "pubsub";
  return (
    <Panel
      title="Academic"
      role="producer · nơi bấm gửi"
      meta={<span>{pubsub ? "→ academic.events" : "→ finance.work"}</span>}
      flush
    >
      {!catalog ? (
        <p className="empty">Đang tải danh mục học phần từ Academic. Nếu chờ lâu: Academic chưa chạy (pm2 ls trên VPS).</p>
      ) : (
        <>
          <div className="pad">
            <label className="field">
              <span>Sinh viên</span>
              <select value={student} onChange={(e) => setStudent(e.target.value)}>
                {catalog.students.map((s) => (
                  <option key={s.id} value={s.id}>
                    {s.id} · {s.name}
                  </option>
                ))}
              </select>
            </label>
          </div>
          <div className="table-wrap">
            <table className="courses">
              <tbody>
                {catalog.courses.map((c) => (
                  <tr key={c.id}>
                    <td className="course-name">
                      {c.name}
                      <div className="course-meta">
                        {c.id} · {c.credits} TC · {money(c.fee)}
                      </div>
                    </td>
                    <td className="right">
                      <div className="row-actions">
                        {pubsub && (
                          <button
                            type="button"
                            className="btn btn-quiet"
                            disabled={busy !== null}
                            title="Phát student.dropped – chỉ subscriber có binding khớp mới nhận"
                            onClick={() => send(`d-${c.id}`, { type: "dropped", student_id: student, course_id: c.id })}
                          >
                            {busy === `d-${c.id}` ? "…" : "Hủy"}
                          </button>
                        )}
                        <button
                          type="button"
                          className="btn"
                          disabled={busy !== null}
                          onClick={() => send(c.id, { student_id: student, course_id: c.id })}
                        >
                          {busy === c.id ? "…" : "Đăng ký"}
                        </button>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div className="pad">
            <div className="row-actions">
              <button type="button" className="btn btn-primary" disabled={busy !== null} onClick={() => send("n12", { n: 12 })}>
                {busy === "n12" ? "Đang gửi…" : "Gửi 12 lượt"}
              </button>
              <button type="button" className="btn" disabled={busy !== null} onClick={() => send("n6", { n: 6 })}>
                {busy === "n6" ? "…" : "6 lượt"}
              </button>
              <button
                type="button"
                className="btn btn-danger"
                disabled={busy !== null}
                onClick={() => send("bad", { bad_only: true })}
                title="1 thông điệp thiếu trường bắt buộc: consumer từ chối, thông điệp sang dead-letter queue"
              >
                {busy === "bad" ? "…" : "Thông điệp lỗi"}
              </button>
            </div>
            {msg && <p className={msg.ok ? "toast ok" : "toast bad"}>{msg.text}</p>}
          </div>
        </>
      )}
    </Panel>
  );
}
