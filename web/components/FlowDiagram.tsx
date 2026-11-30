"use client";

// Sơ đồ luồng thông điệp theo thời gian thực: mỗi bản ghi MỚI trong nhật ký sinh ra một "gói tin"
// chạy trên đường tương ứng (Academic → broker, broker → consumer, queue → dead-letter).
// Màu gói tin theo loại sự kiện: đăng ký (xanh), hủy (tím); giao lại (vàng); bị từ chối (đỏ).
// Số liệu trên các ô lấy từ nhật ký (đã xử lý) và từ RabbitMQ Management API (Ready / Unacked / Consumer).

import { useEffect, useMemo, useRef, useState } from "react";
import { type Scenario, seqOf } from "@/lib/derive";
import type { BindingInfo, EvRecord, QueueInfo } from "@/lib/types";

type Pt = readonly [number, number];
interface Box {
  x: number;
  y: number;
  w: number;
  h: number;
}
const L = (b: Box): Pt => [b.x, b.y + b.h / 2];
const R = (b: Box): Pt => [b.x + b.w, b.y + b.h / 2];
const T = (b: Box): Pt => [b.x + b.w / 2, b.y];
const B = (b: Box): Pt => [b.x + b.w / 2, b.y + b.h];
const line = (a: Pt, b: Pt) => `M ${a[0]} ${a[1]} L ${b[0]} ${b[1]}`;
const curve = (a: Pt, b: Pt) => {
  const dx = (b[0] - a[0]) / 2;
  return `M ${a[0]} ${a[1]} C ${a[0] + dx} ${a[1]}, ${b[0] - dx} ${b[1]}, ${b[0]} ${b[1]}`;
};

const DEFAULT_WORKERS = ["W1", "W2", "W3"];
const DEFAULT_SUBS = ["finance", "notification", "analytics", "game"];
export const SUB_LABEL: Record<string, string> = {
  finance: "Finance",
  notification: "Notification",
  analytics: "Analytics",
  game: "Game",
};
const SUB_ROLE: Record<string, string> = {
  finance: "hóa đơn học phí",
  notification: "hộp thư sinh viên",
  analytics: "thống kê",
  game: "bản đồ trường",
};

type PacketKind = "enrolled" | "dropped" | "again" | "reject";
interface Packet {
  id: number;
  path: string;
  kind: PacketKind;
}

interface Layout {
  W: number;
  H: number;
  academic: Box;
  broker: Box; // queue finance.work hoặc exchange academic.events
  dlq: Box;
  consumers: { name: string; queue?: Box; box: Box }[];
}

function layoutWork(workers: string[]): Layout {
  const rowH = 100;
  const H = Math.max(360, workers.length * rowH + 40);
  const mid = H / 2 - 20;
  return {
    W: 1000,
    H,
    academic: { x: 20, y: mid - 54, w: 200, h: 108 },
    broker: { x: 320, y: mid - 68, w: 270, h: 136 },
    dlq: { x: 340, y: H - 70, w: 230, h: 54 },
    consumers: workers.map((name, i) => ({
      name,
      box: { x: 756, y: 20 + i * rowH + (H - 40 - workers.length * rowH) / 2, w: 224, h: 84 },
    })),
  };
}

function layoutPubSub(subs: string[]): Layout {
  const rowH = 100;
  const H = Math.max(440, subs.length * rowH + 110);
  const top = 16;
  const mid = top + (subs.length * rowH) / 2 - 8;
  return {
    W: 1000,
    H,
    academic: { x: 20, y: mid - 54, w: 186, h: 108 },
    broker: { x: 246, y: mid - 50, w: 176, h: 100 },
    dlq: { x: 224, y: H - 68, w: 220, h: 52 },
    consumers: subs.map((name, i) => ({
      name,
      queue: { x: 458, y: top + i * rowH, w: 284, h: 86 },
      box: { x: 768, y: top + i * rowH, w: 212, h: 86 },
    })),
  };
}

function kindOf(r: EvRecord): PacketKind {
  return r.event_type === "student.dropped" ? "dropped" : "enrolled";
}

/** Đường đi của gói tin cho một bản ghi, hoặc null nếu bản ghi không cần vẽ. */
function pathFor(r: EvRecord, scenario: Scenario, lay: Layout): { path: string; kind: PacketKind } | null {
  if (r.scenario !== scenario) return null;
  if (r.service === "academic") {
    if (r.status !== "published") return null;
    return { path: line(R(lay.academic), L(lay.broker)), kind: r.note === "malformed" ? "reject" : kindOf(r) };
  }
  const key = scenario === "work" ? r.instance : r.service;
  const c = lay.consumers.find((x) => x.name === key);
  if (!c) return null;
  if (r.status === "received") {
    const kind = r.redelivered ? "again" : kindOf(r);
    if (scenario === "work") return { path: curve(R(lay.broker), L(c.box)), kind };
    const q = c.queue!;
    return { path: `${curve(R(lay.broker), L(q))} L ${R(q)[0]} ${R(q)[1]} L ${L(c.box)[0]} ${L(c.box)[1]}`, kind };
  }
  if (r.status === "rejected" || r.status === "dead-lettered") {
    const from = scenario === "work" ? B(lay.broker) : L(c.queue!);
    return { path: line(from, T(lay.dlq)), kind: "reject" };
  }
  return null;
}

let packetSeq = 0;

export function FlowDiagram({
  scenario,
  records,
  version,
  queues,
  bindings,
  outboxPending,
}: {
  scenario: Scenario;
  records: EvRecord[];
  version: number;
  queues: Map<string, QueueInfo>;
  bindings: BindingInfo[];
  outboxPending: number;
}) {
  // Các consumer có trên sơ đồ: mặc định + những cái đã xuất hiện trong nhật ký.
  const names = useMemo(() => {
    const seen = new Set(scenario === "work" ? DEFAULT_WORKERS : DEFAULT_SUBS);
    for (const r of records) {
      if (r.scenario !== scenario || r.service === "academic") continue;
      if (scenario === "work" && r.service === "finance-worker") seen.add(r.instance);
      if (scenario === "pubsub") seen.add(r.service);
    }
    const order = scenario === "work" ? DEFAULT_WORKERS : DEFAULT_SUBS;
    return [...seen].sort((a, b) => {
      const ia = order.indexOf(a);
      const ib = order.indexOf(b);
      return (ia < 0 ? 99 : ia) - (ib < 0 ? 99 : ib) || a.localeCompare(b);
    });
  }, [records, scenario]);
  const lay = useMemo(() => (scenario === "work" ? layoutWork(names) : layoutPubSub(names)), [scenario, names]);

  // ---- Số liệu hiển thị trên các ô ----
  const stats = useMemo(() => {
    let published = 0;
    const done = new Map<string, number>();
    const dups = new Map<string, number>();
    const last = new Map<string, EvRecord>();
    const doneBy = new Map<string, string>(); // event_id → consumer đã xử lý xong (kịch bản i)
    for (const r of records) {
      if (r.scenario !== scenario) continue;
      if (r.service === "academic") {
        if (r.status === "published") published++;
        continue;
      }
      const key = scenario === "work" ? r.instance : r.service;
      last.set(key, r);
      if (r.status === "processed") {
        done.set(key, (done.get(key) ?? 0) + 1);
        doneBy.set(r.event_id, key);
      }
      if (r.status === "duplicate") {
        dups.set(key, (dups.get(key) ?? 0) + 1);
        doneBy.set(r.event_id, key);
      }
    }
    return { published, done, dups, last, doneBy };
  }, [records, scenario]);

  // ---- Gói tin: chỉ cho bản ghi mới tới sau khi đã có lịch sử ----
  const [packets, setPackets] = useState<Packet[]>([]);
  const seen = useRef<{ key: string; last?: EvRecord }>({ key: "" });
  const timers = useRef<ReturnType<typeof setTimeout>[]>([]);
  useEffect(() => {
    const key = `${version}-${scenario}`;
    if (seen.current.key !== key) {
      seen.current = { key, last: records[records.length - 1] };
      setPackets([]);
      return;
    }
    const idx = seen.current.last ? records.lastIndexOf(seen.current.last) : -1;
    const fresh = records.slice(idx + 1).slice(-48);
    seen.current.last = records[records.length - 1];
    fresh.forEach((r, i) => {
      const p = pathFor(r, scenario, lay);
      if (!p) return;
      const packet: Packet = { id: ++packetSeq, ...p };
      // Rải các gói tin cách nhau một chút để nhìn ra từng thông điệp.
      timers.current.push(setTimeout(() => setPackets((ps) => [...ps, packet].slice(-90)), i * 70));
      timers.current.push(setTimeout(() => setPackets((ps) => ps.filter((x) => x.id !== packet.id)), i * 70 + 1150));
    });
  }, [records, version, scenario, lay]);
  useEffect(() => () => timers.current.forEach(clearTimeout), []);

  const brokerQueue = queues.get("finance.work");
  const dlq = queues.get("academic.dead-letter");
  const keysOf = (queue: string) => bindings.filter((b) => b.queue === queue).map((b) => b.key);

  return (
    <div className="flow-canvas">
      <svg className="flow" viewBox={`0 0 ${lay.W} ${lay.H}`} role="img" aria-label="Sơ đồ luồng thông điệp">
        <defs>
          <pattern id="dots" width="22" height="22" patternUnits="userSpaceOnUse">
            <circle cx="1.5" cy="1.5" r="1.1" className="grid-dot" />
          </pattern>
          <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto">
            <path d="M 0 0 L 10 5 L 0 10 z" className="arrow-head" />
          </marker>
          <filter id="glow" x="-50%" y="-50%" width="200%" height="200%">
            <feGaussianBlur stdDeviation="3.2" result="b" />
            <feMerge>
              <feMergeNode in="b" />
              <feMergeNode in="SourceGraphic" />
            </feMerge>
          </filter>
        </defs>
        <rect width={lay.W} height={lay.H} fill="url(#dots)" />

        {/* ---- Đường nối ---- */}
        <path d={line(R(lay.academic), L(lay.broker))} className="edge" markerEnd="url(#arrow)" />
        {lay.consumers.map((c) =>
          scenario === "work" ? (
            <path key={c.name} d={curve(R(lay.broker), L(c.box))} className="edge" markerEnd="url(#arrow)" />
          ) : (
            <g key={c.name}>
              <path d={curve(R(lay.broker), L(c.queue!))} className="edge" markerEnd="url(#arrow)" />
              <path d={line(R(c.queue!), L(c.box))} className="edge" markerEnd="url(#arrow)" />
            </g>
          ),
        )}
        {scenario === "work" ? (
          <path d={line(B(lay.broker), T(lay.dlq))} className="edge edge-dlq" />
        ) : (
          <path d={`M ${lay.dlq.x + lay.dlq.w / 2} ${lay.dlq.y} L ${lay.dlq.x + lay.dlq.w / 2} ${lay.broker.y + lay.broker.h + 26}`} className="edge edge-dlq" />
        )}

        {/* ---- Academic ---- */}
        <NodeBox box={lay.academic} kind="producer" title="Academic" tag="PRODUCER"
          state={outboxPending > 0 ? "busy" : undefined}
          sub={outboxPending > 0 ? `outbox: ${outboxPending} chờ gửi bù` : "CSDL + outbox → relay"}>
          <tspan className="node-big">{stats.published}</tspan>
          <tspan className="node-dim"> sự kiện đã gửi</tspan>
        </NodeBox>

        {/* ---- Broker ---- */}
        {scenario === "work" ? (
          <QueueBox box={lay.broker} name="finance.work" sub="1 queue chung · durable · prefetch 1" q={brokerQueue} big />
        ) : (
          <ExchangeShape box={lay.broker} />
        )}

        {/* ---- Consumers ---- */}
        {lay.consumers.map((c) => {
          const lastRec = stats.last.get(c.name);
          const holding = lastRec?.status === "received" ? lastRec.event_id : undefined;
          // Sự kiện tiến trình này đang giữ đã được consumer KHÁC xử lý xong → tiến trình này đã chết trước khi ack.
          const takenBy = holding ? stats.doneBy.get(holding) : undefined;
          const lost = takenBy !== undefined && takenBy !== c.name;
          const busy = holding !== undefined && !lost;
          const dupN = stats.dups.get(c.name) ?? 0;
          if (scenario === "work") {
            const seq = holding ? seqOf(holding) : "";
            return (
              <NodeBox key={c.name} box={c.box} kind="consumer" title={`Worker ${c.name}`}
                tag={lost ? "CHẾT?" : busy ? "ĐANG XỬ LÝ" : "FINANCE"}
                sub={lost ? `#${seq} đã chuyển cho ${takenBy}` : busy ? `đang giữ #${seq} (chưa ack)` : "đọc chung finance.work"}
                state={lost ? "off" : busy ? "busy" : undefined}>
                <tspan className="node-big">{stats.done.get(c.name) ?? 0}</tspan>
                <tspan className="node-dim"> đã xử lý</tspan>
                {dupN > 0 && <tspan className="node-dup">{`  ≡ ${dupN} trùng bị chặn`}</tspan>}
              </NodeBox>
            );
          }
          const queueName = `${c.name}.events`;
          const q = queues.get(queueName);
          const off = q ? q.consumers === 0 : false;
          return (
            <g key={c.name}>
              <QueueBox box={c.queue!} name={queueName} q={q} keys={keysOf(queueName)} />
              <NodeBox box={c.box} kind="consumer" title={SUB_LABEL[c.name] ?? c.name}
                tag={off ? "ĐANG TẮT" : undefined} sub={`subscriber · ${SUB_ROLE[c.name] ?? c.name}`}
                state={off ? "off" : busy ? "busy" : undefined}>
                <tspan className="node-big">{stats.done.get(c.name) ?? 0}</tspan>
                <tspan className="node-dim"> đã xử lý</tspan>
              </NodeBox>
            </g>
          );
        })}

        {/* ---- Dead-letter ---- */}
        <NodeBox box={lay.dlq} kind="dlq" title="academic.dead-letter" compact>
          <tspan className="node-dim">bị từ chối, chờ kiểm tra: </tspan>
          <tspan className="node-strong">{dlq?.messages_ready ?? 0}</tspan>
        </NodeBox>

        {/* ---- Gói tin đang chạy ---- */}
        {packets.map((p) => (
          <circle key={p.id} r={6} className={`packet packet-${p.kind}`} filter="url(#glow)">
            <animateMotion
              dur="0.95s"
              fill="freeze"
              path={p.path}
              begin="indefinite"
              ref={(el) => {
                // Bắt đầu chạy đúng lúc gói tin xuất hiện (một lần duy nhất).
                if (el && !el.dataset.started) {
                  el.dataset.started = "1";
                  (el as unknown as SVGAnimationElement).beginElement();
                }
              }}
            />
          </circle>
        ))}
      </svg>
    </div>
  );
}

function NodeBox({
  box,
  kind,
  title,
  tag,
  sub,
  state,
  compact,
  children,
}: {
  box: Box;
  kind: "producer" | "consumer" | "dlq";
  title: string;
  tag?: string;
  sub?: string;
  state?: "busy" | "off";
  compact?: boolean;
  children?: React.ReactNode;
}) {
  return (
    <g transform={`translate(${box.x} ${box.y})`} className={`node node-${kind}${state ? ` is-${state}` : ""}`}>
      <rect width={box.w} height={box.h} rx={14} className="node-bg" />
      <rect x={0} y={12} width={3} height={box.h - 24} rx={1.5} className="node-accent" />
      <text x={16} y={compact ? 21 : 27} className={compact ? "node-title mono-title small-title" : "node-title"}>
        {title}
      </text>
      {tag && (
        <text x={box.w - 12} y={compact ? 21 : 24} textAnchor="end" className="node-tag">
          {tag}
        </text>
      )}
      {sub && (
        <text x={16} y={46} className="node-sub">
          {sub}
        </text>
      )}
      <text x={16} y={compact ? 40 : box.h - 13} className="node-line">
        {children}
      </text>
    </g>
  );
}

/** Ô queue: số Ready (ô đặc) và Unacked (ô viền) vẽ thành các khe như một hàng đợi; kèm binding key. */
function QueueBox({
  box,
  name,
  sub,
  q,
  big,
  keys,
}: {
  box: Box;
  name: string;
  sub?: string;
  q?: QueueInfo;
  big?: boolean;
  keys?: string[];
}) {
  const ready = q?.messages_ready ?? 0;
  const unacked = q?.messages_unacknowledged ?? 0;
  const slots = big ? 12 : 10;
  const slotW = (box.w - 32 - (slots - 1) * 4) / slots;
  const cells = Array.from({ length: slots }, (_, i) => (i < unacked ? "unacked" : i < unacked + ready ? "ready" : "empty"));
  const label = keys && keys.length > 0 ? keys.join(" | ") : undefined;
  const pillW = label ? Math.min(150, label.length * 6.6 + 18) : 0;
  return (
    <g transform={`translate(${box.x} ${box.y})`} className="node node-broker">
      <rect width={box.w} height={box.h} rx={14} className="node-bg" />
      <rect x={0} y={12} width={3} height={box.h - 24} rx={1.5} className="node-accent" />
      <text x={16} y={big ? 27 : 23} className="node-title mono-title">
        {name}
      </text>
      {big && (
        <text x={box.w - 12} y={24} textAnchor="end" className="node-tag">
          QUEUE
        </text>
      )}
      {label && (
        <g transform={`translate(${box.w - 10 - pillW} 10)`}>
          <title>{`binding: ${label} – queue này nhận các routing key khớp mẫu`}</title>
          <rect width={pillW} height={19} rx={9.5} className="binding-pill" />
          <text x={pillW / 2} y={13.5} textAnchor="middle" className="binding-text">
            {label}
          </text>
        </g>
      )}
      {sub && (
        <text x={16} y={46} className="node-sub">
          {sub}
        </text>
      )}
      {cells.map((c, i) => (
        <rect key={i} x={16 + i * (slotW + 4)} y={big ? 62 : 38} width={slotW} height={big ? 24 : 14} rx={3} className={`slot slot-${c}`} />
      ))}
      <text x={16} y={box.h - (big ? 16 : 13)} className="node-line">
        <tspan className="node-dim">Ready </tspan>
        <tspan className="node-strong">{ready}</tspan>
        <tspan className="node-dim"> · Unacked </tspan>
        <tspan className="node-strong">{unacked}</tspan>
        <tspan className="node-dim"> · Consumer </tspan>
        <tspan className={q && q.consumers === 0 ? "node-warn" : "node-strong"}>{q?.consumers ?? "–"}</tspan>
      </text>
    </g>
  );
}

function ExchangeShape({ box }: { box: Box }) {
  const { x, y, w, h } = box;
  const k = 24;
  const pts = `${x + k},${y} ${x + w - k},${y} ${x + w},${y + h / 2} ${x + w - k},${y + h} ${x + k},${y + h} ${x},${y + h / 2}`;
  return (
    <g className="node node-broker node-exchange">
      <polygon points={pts} className="node-bg" />
      <text x={x + w / 2} y={y + h / 2 - 8} textAnchor="middle" className="node-tag">
        EXCHANGE · TOPIC
      </text>
      <text x={x + w / 2} y={y + h / 2 + 14} textAnchor="middle" className="node-title mono-title">
        academic.events
      </text>
      <text x={x + w / 2} y={y + h + 20} textAnchor="middle" className="node-sub">
        chép vào mọi queue có binding khớp
      </text>
    </g>
  );
}
