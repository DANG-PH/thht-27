// Các phép tính trên nhật ký, cùng quy tắc với cmd/verify bên Go.

import { topicMatch } from "./topic";
import type { EvRecord, QueueInfo } from "./types";

export type Scenario = "work" | "pubsub";

/** Lấy mã lần gửi từ event ID dạng ev-<run>-<số thứ tự>. */
export function runOf(eventId: string): string {
  const parts = eventId.split("-");
  return parts.length >= 3 && parts[0] === "ev" ? parts[1] : "";
}

/** Số thứ tự trong event ID: ev-a3f9-007 → "007". */
export function seqOf(eventId: string): string {
  return eventId.split("-")[2] ?? eventId;
}

/** Mã lần gửi gần nhất của một kịch bản (bỏ qua lần gửi chỉ có thông điệp cố ý sai hợp đồng). */
export function latestRun(records: EvRecord[], scenario: string): string | null {
  for (let i = records.length - 1; i >= 0; i--) {
    const r = records[i];
    if (r.service === "academic" && r.scenario === scenario && r.status === "published" && r.note !== "malformed") {
      return runOf(r.event_id);
    }
  }
  return null;
}

export interface Trail {
  id: string;
  ts: string;
  eventType: string;
  studentId?: string;
  courseId?: string;
  malformed: boolean;
  steps: EvRecord[]; // bản ghi phía consumer, theo thời gian
}

/** Các sự kiện của một lần gửi, theo thứ tự gửi, kèm diễn biến phía consumer. */
export function trailsOfRun(records: EvRecord[], scenario: string, run: string): Trail[] {
  const byId = new Map<string, Trail>();
  const order: string[] = [];
  for (const r of records) {
    if (r.scenario !== scenario || runOf(r.event_id) !== run) continue;
    if (r.service === "academic") {
      if (r.status !== "published" || byId.has(r.event_id)) continue;
      byId.set(r.event_id, {
        id: r.event_id,
        ts: r.ts,
        eventType: r.event_type || "student.enrolled",
        studentId: r.student_id,
        courseId: r.course_id,
        malformed: r.note === "malformed",
        steps: [],
      });
      order.push(r.event_id);
    }
  }
  for (const r of records) {
    if (r.service === "academic" || r.scenario !== scenario || !r.event_id) continue;
    byId.get(r.event_id)?.steps.push(r);
  }
  return order.map((id) => byId.get(id)!);
}

export interface Subscriber {
  service: string;
  queue: string;
  starts: EvRecord[]; // các bản ghi "subscribed", theo thời gian
}

/** Các ứng dụng đã từng ghi log ở kịch bản (ii), kèm queue riêng và các lần đăng ký. */
export function subscribers(records: EvRecord[]): Subscriber[] {
  const seen = new Map<string, Subscriber>();
  for (const r of records) {
    if (r.scenario !== "pubsub" || r.service === "academic") continue;
    let s = seen.get(r.service);
    if (!s) {
      s = { service: r.service, queue: r.queue ?? `${r.service}.events`, starts: [] };
      seen.set(r.service, s);
    }
    if (r.status === "subscribed") s.starts.push(r);
  }
  return [...seen.values()].sort((a, b) => a.service.localeCompare(b.service));
}

/** Binding đang có hiệu lực lúc ts, và subscriber đã tham gia trước ts chưa (giống verify). */
export function subscriptionAt(s: Subscriber, ts: string): { binding: string; joined: boolean } {
  if (s.starts.length === 0) return { binding: "student.enrolled", joined: true }; // nhật ký cũ
  let binding = "";
  let joined = false;
  const at = Date.parse(ts);
  for (const r of s.starts) {
    if (Date.parse(r.ts) > at) break;
    binding = r.binding ?? "";
    joined = true;
  }
  return { binding, joined };
}

/** Subscriber có LẼ RA phải nhận sự kiện này không (binding khớp và đã tham gia lúc gửi). */
export function expects(s: Subscriber, t: Pick<Trail, "ts" | "eventType">): boolean {
  const { binding, joined } = subscriptionAt(s, t.ts);
  return joined && topicMatch(binding, t.eventType);
}

/** Binding hiện tại của một subscriber (bản ghi "subscribed" mới nhất). */
export function currentBinding(s: Subscriber): string | undefined {
  return s.starts[s.starts.length - 1]?.binding;
}

export interface Kpis {
  published: number;
  processed: number;
  redelivered: number;
  duplicates: number;
  rejected: number;
  ready: number;
  unacked: number;
  consumers: number;
}

/** Số liệu tổng của một kịch bản: từ nhật ký (tức thời) và từ Management API (Ready/Unacked). */
export function kpis(records: EvRecord[], scenario: Scenario, queues: Map<string, QueueInfo>): Kpis {
  const k: Kpis = { published: 0, processed: 0, redelivered: 0, duplicates: 0, rejected: 0, ready: 0, unacked: 0, consumers: 0 };
  for (const r of records) {
    if (r.scenario !== scenario) continue;
    if (r.service === "academic") {
      if (r.status === "published") k.published++;
      continue;
    }
    if (r.status === "processed") k.processed++;
    if (r.status === "duplicate") k.duplicates++;
    if (r.status === "rejected" || r.status === "dead-lettered") k.rejected++;
    if (r.status === "received" && r.redelivered) k.redelivered++;
  }
  const mine = [...queues.values()].filter((q) =>
    scenario === "work" ? q.name === "finance.work" : q.name.endsWith(".events"),
  );
  for (const q of mine) {
    k.ready += q.messages_ready;
    k.unacked += q.messages_unacknowledged;
    k.consumers += q.consumers;
  }
  return k;
}

/** Giờ trong nhật ký, dạng HH:MM:SS.mmm (lấy thẳng từ chuỗi, giữ múi giờ của máy chạy service). */
export function clock(ts: string): string {
  const m = /T(\d\d:\d\d:\d\d)(\.\d{1,3})?/.exec(ts);
  return m ? m[1] + (m[2] ?? "") : ts;
}

/** Màu ổn định theo chuỗi (dùng cho ảnh đại diện, nhân vật trên bản đồ). */
export function hue(s: string): number {
  let h = 0;
  for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) >>> 0;
  return h % 360;
}
