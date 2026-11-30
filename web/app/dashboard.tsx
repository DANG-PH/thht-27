"use client";

import { useEffect, useMemo, useState } from "react";
import { AnalyticsApp, FinanceApp, NotificationApp } from "@/components/apps";
import { CampusMap } from "@/components/CampusMap";
import { EventFeed } from "@/components/EventFeed";
import { FlowDiagram } from "@/components/FlowDiagram";
import { PubSubBoard } from "@/components/PubSubBoard";
import { RegistrationPortal } from "@/components/RegistrationPortal";
import { Topology } from "@/components/Topology";
import { WorkBoard } from "@/components/WorkBoard";
import { useCatalog } from "@/lib/catalog";
import { kpis, type Scenario } from "@/lib/derive";
import { useEventStream } from "@/lib/useEventStream";

// Mặc định gọi /api/... trên chính trang web; Next.js chuyển tiếp sang Dashboard API (app/api/*/route.ts).
const API = process.env.NEXT_PUBLIC_API_URL ?? "";
const REPO = "https://github.com/DANG-PH/thht-27";

const CONN_TEXT = {
  connecting: "Đang kết nối…",
  open: "Trực tiếp",
  error: "Mất kết nối – đang thử lại",
} as const;

interface Fault {
  title: string;
  how: string;
  vps?: string;
  local?: string;
}

const SCENARIOS: Record<
  Scenario,
  { no: string; tab: string; desc: string; rule: string; observe: string[]; faults: Fault[] }
> = {
  work: {
    no: "(i)",
    tab: "Message Queue",
    desc: "1 queue finance.work · 3 Finance Worker chia tải",
    rule: "mỗi thông điệp → đúng MỘT worker",
    observe: [
      "Mỗi gói tin từ finance.work chỉ chạy tới một worker; mỗi hóa đơn ghi rõ worker nào lập.",
      "Unacked là số thông điệp đang xử lý. Prefetch = 1 nên mỗi worker giữ tối đa một thông điệp, worker rảnh nhận việc tiếp.",
      "Worker chết khi chưa ack → thông điệp quay lại queue (gói tin vàng ↻). Nếu nó đã kịp lập hóa đơn, Finance nhận ra event_id và không lập trùng (≡).",
    ],
    faults: [
      {
        title: "Worker chết khi đang xử lý",
        how: "Bấm “12 lượt”, rồi ngay lập tức giết W1. Thông điệp W1 đang giữ quay lại queue và chạy sang worker khác.",
        vps: "pm2 sendSignal SIGKILL thht27-W1",
        local: "scripts/stop.sh -9 W1",
      },
      {
        title: "Chưa có worker nào",
        how: "Tắt cả ba worker rồi gửi: Ready của finance.work tăng dần. Bật lại: worker xử lý hết phần tồn.",
        vps: "pm2 stop thht27-W1 thht27-W2 thht27-W3",
        local: "scripts/stop.sh W1 W2 W3",
      },
      {
        title: "RabbitMQ ngừng hẳn",
        how: "Dừng broker rồi bấm Đăng ký: Academic vẫn nhận (ghi CSDL + outbox), ô “Outbox chờ gửi” tăng. Bật lại: relay gửi bù, worker tự kết nối lại và xử lý đủ.",
        vps: "docker stop nmtht-rabbitmq  …  docker start nmtht-rabbitmq",
        local: "docker compose stop rabbitmq  …  docker compose start rabbitmq",
      },
      {
        title: "Thông điệp sai hợp đồng",
        how: "Bấm “Gửi thông điệp lỗi”: worker từ chối, thông điệp sang dead-letter (gói tin đỏ), không thử lại vô ích.",
      },
    ],
  },
  pubsub: {
    no: "(ii)",
    tab: "Publish / Subscribe",
    desc: "exchange topic · 4 ứng dụng, mỗi bên một queue riêng",
    rule: "mỗi subscriber đăng ký → MỘT bản sao",
    observe: [
      "Một sự kiện tới exchange rồi được chép vào MỌI queue có binding khớp – mỗi ứng dụng xử lý bản sao của mình.",
      "Bấm “Hủy”: gói tin tím (student.dropped) tới Finance, Notification, Analytics nhưng không tới Game – Game chỉ đăng ký student.enrolled.",
      "Academic không biết có bao nhiêu subscriber: Game được thêm sau mà không sửa một dòng nào của Academic.",
    ],
    faults: [
      {
        title: "Subscriber tạm tắt",
        how: "Tắt Notification rồi đăng ký vài lượt: ô Notification chuyển ĐANG TẮT, Ready của notification.events tăng. Bật lại: hộp thư nhận đủ.",
        vps: "pm2 stop thht27-notification",
        local: "scripts/stop.sh notification",
      },
      {
        title: "Lọc theo đăng ký",
        how: "Chọn sinh viên, bấm “Hủy” một học phần: xem tab Topology – chỉ queue có binding khớp student.dropped mới nhận.",
      },
      {
        title: "Thông điệp sai hợp đồng",
        how: "Bấm “Gửi thông điệp lỗi”: mỗi subscriber từ chối bản sao của mình, dead-letter tăng theo số queue nhận.",
      },
    ],
  },
};

type Tab = "check" | "topology" | "log";

export default function Dashboard() {
  const { conn, records, queues, bindings, outboxPending, queuesError, version } = useEventStream(API);
  const catalog = useCatalog(API);
  const [scenario, setScenario] = useState<Scenario>("work");
  const [tab, setTab] = useState<Tab>("check");
  useEffect(() => {
    if (window.location.hash === "#ii") setScenario("pubsub");
  }, []);
  const choose = (s: Scenario) => {
    setScenario(s);
    window.history.replaceState(null, "", s === "pubsub" ? "#ii" : "#i");
  };

  const queueMap = useMemo(() => new Map(queues.map((q) => [q.name, q])), [queues]);
  const k = useMemo(() => kpis(records, scenario, queueMap), [records, scenario, queueMap]);
  const dlq = queueMap.get("academic.dead-letter")?.messages_ready ?? 0;
  const s = SCENARIOS[scenario];
  const subQueues = queues.filter((q) => q.name.endsWith(".events"));
  const online = subQueues.filter((q) => q.consumers > 0).length;

  return (
    <div className="page">
      <header className="hero">
        <div className="hero-inner">
          <div className="topbar">
            <div className="brand">
              <span className="logo" aria-hidden="true">
                <svg viewBox="0 0 32 32">
                  <rect x="4" y="10" width="6" height="12" rx="2" />
                  <rect x="13" y="10" width="6" height="12" rx="2" opacity="0.75" />
                  <rect x="22" y="10" width="6" height="12" rx="2" opacity="0.5" />
                </svg>
              </span>
              <div>
                <p className="eyebrow">Nhập môn Tích hợp hệ thống · Chủ đề 07</p>
                <h1>Đăng ký học phần qua RabbitMQ</h1>
              </div>
            </div>
            <div className="top-actions">
              <span className={`pill pill-${conn}`}>
                <span className="dot" />
                {CONN_TEXT[conn]}
              </span>
              <span className={dlq > 0 ? "pill pill-bad" : "pill"} title="Queue academic.dead-letter">
                Dead-letter <b>{dlq}</b>
              </span>
              <a className="toplink" href={REPO} target="_blank" rel="noreferrer">
                Mã nguồn
              </a>
              <a className="toplink" href={`${REPO}/blob/main/docs/bao-cao.md`} target="_blank" rel="noreferrer">
                Báo cáo
              </a>
            </div>
          </div>

          <p className="lede">
            Academic phát sự kiện <code>student.enrolled</code> / <code>student.dropped</code>. Cùng một broker, hai cách phân
            phối: <b>chia việc</b> cho nhiều worker, hoặc <b>phát bản sao</b> cho nhiều ứng dụng đăng ký nhận.
          </p>

          <nav className="switch" role="tablist" aria-label="Chọn kịch bản">
            {(["work", "pubsub"] as const).map((key) => (
              <button
                key={key}
                type="button"
                role="tab"
                aria-selected={scenario === key}
                className={scenario === key ? "switch-card on" : "switch-card"}
                onClick={() => choose(key)}
              >
                <MiniDiagram kind={key} />
                <span className="switch-text">
                  <span className="switch-title">
                    <span className="switch-no">Kịch bản {SCENARIOS[key].no}</span> {SCENARIOS[key].tab}
                  </span>
                  <span className="switch-desc">{SCENARIOS[key].desc}</span>
                  <span className="switch-rule">{SCENARIOS[key].rule}</span>
                </span>
              </button>
            ))}
          </nav>

          <dl className="stats">
            <Stat label="Sự kiện đã gửi" value={k.published} tone="producer" />
            <Stat label={scenario === "work" ? "Đã xử lý (ack)" : "Bản sao đã xử lý"} value={k.processed} tone="consumer" />
            <Stat label="Ready (chờ)" value={k.ready} tone="broker" hint="Thông điệp đang nằm chờ trong queue" />
            <Stat label="Unacked" value={k.unacked} tone="broker" hint="Đã giao cho consumer, chưa được ack" />
            {scenario === "work" ? (
              <Stat label="Trùng bị chặn" value={k.duplicates} tone="dup" hint="Giao lại sau khi đã lập hóa đơn – idempotent" />
            ) : (
              <Stat label="Subscriber online" value={`${online}/${subQueues.length}`} tone="consumer" />
            )}
            <Stat label="Giao lại" value={k.redelivered} tone="warn" hint="RabbitMQ giao lại thông điệp chưa được ack" />
            <Stat
              label="Outbox chờ gửi"
              value={outboxPending < 0 ? "–" : outboxPending}
              tone={outboxPending > 0 ? "warn" : "producer"}
              hint="Sự kiện Academic đã nhận nhưng chưa gửi được lên broker (Transactional Outbox)"
            />
          </dl>
        </div>
      </header>

      <main className="main">
        {queuesError && <p className="banner bad">{queuesError}</p>}

        <section className="flow-card">
          <header className="flow-head">
            <div>
              <span className="kicker">RabbitMQ · trực tiếp</span>
              <h2>Luồng thông điệp – kịch bản {s.no} {s.tab}</h2>
            </div>
            <div className="legend-row" aria-label="Chú thích gói tin">
              <span>
                <i className="pk pk-enrolled" />
                đăng ký
              </span>
              {scenario === "pubsub" && (
                <span>
                  <i className="pk pk-dropped" />
                  hủy
                </span>
              )}
              <span>
                <i className="pk pk-again" />
                giao lại
              </span>
              <span>
                <i className="pk pk-reject" />
                bị từ chối
              </span>
            </div>
          </header>
          <FlowDiagram
            scenario={scenario}
            records={records}
            version={version}
            queues={queueMap}
            bindings={bindings}
            outboxPending={outboxPending}
          />
          <p className="flow-note">
            Gói tin và số “đã xử lý” lấy từ nhật ký của từng ứng dụng (tức thời). Ready / Unacked / Consumer và binding lấy từ
            RabbitMQ Management API (cập nhật mỗi giây).
          </p>
        </section>

        <section className="duo">
          <RegistrationPortal api={API} scenario={scenario} catalog={catalog} />
          <aside className="guide">
            <div className="guide-block">
              <h3>Quan sát gì?</h3>
              <ol className="observe">
                {s.observe.map((o) => (
                  <li key={o}>{o}</li>
                ))}
              </ol>
            </div>
            <div className="guide-block">
              <h3>Thử tình huống lỗi</h3>
              <ul className="faults">
                {s.faults.map((f) => (
                  <li key={f.title}>
                    <b>{f.title}</b>
                    <p>{f.how}</p>
                    {f.vps && (
                      <p className="cmd">
                        <span>VPS</span>
                        <code>{f.vps}</code>
                      </p>
                    )}
                    {f.local && (
                      <p className="cmd">
                        <span>Máy cá nhân</span>
                        <code>{f.local}</code>
                      </p>
                    )}
                  </li>
                ))}
              </ul>
            </div>
          </aside>
        </section>

        <section className={scenario === "work" ? "apps one" : "apps"}>
          <FinanceApp records={records} scenario={scenario} catalog={catalog} />
          {scenario === "pubsub" && (
            <>
              <NotificationApp records={records} catalog={catalog} queue={queueMap.get("notification.events")} />
              <AnalyticsApp records={records} catalog={catalog} />
            </>
          )}
        </section>

        {scenario === "pubsub" && <CampusMap records={records} />}

        <section className="evidence">
          <header className="evidence-head">
            <div>
              <span className="kicker">Bằng chứng kỹ thuật</span>
              <h2>Đối chiếu bằng cùng dữ liệu và quy tắc với cmd/verify</h2>
            </div>
            <div className="seg" role="tablist" aria-label="Chọn bằng chứng">
              {(
                [
                  ["check", "Đối chiếu"],
                  ["topology", "Topology"],
                  ["log", "Nhật ký"],
                ] as const
              ).map(([key, label]) => (
                <button key={key} type="button" role="tab" aria-selected={tab === key} className={tab === key ? "on" : ""} onClick={() => setTab(key)}>
                  {label}
                </button>
              ))}
            </div>
          </header>
          {tab === "check" && (scenario === "work" ? <WorkBoard records={records} /> : <PubSubBoard records={records} />)}
          {tab === "topology" && <Topology bindings={bindings} queues={queueMap} />}
          {tab === "log" && <EventFeed records={records} />}
        </section>
      </main>

      <footer className="foot">
        Dữ liệu giả lập · Trình duyệt không kết nối RabbitMQ: trang web chuyển tiếp /api sang Dashboard API (Go, chỉ đọc), Dashboard
        đọc nhật ký logs/*.jsonl và RabbitMQ Management API.
      </footer>
    </div>
  );
}

function Stat({ label, value, tone, hint }: { label: string; value: number | string; tone: string; hint?: string }) {
  return (
    <div className={`stat stat-${tone}`} title={hint}>
      <dt>{label}</dt>
      <dd>{value}</dd>
    </div>
  );
}

/** Sơ đồ thu nhỏ trên thẻ chọn kịch bản. */
function MiniDiagram({ kind }: { kind: Scenario }) {
  if (kind === "work") {
    return (
      <svg className="mini" viewBox="0 0 96 56" aria-hidden="true">
        <rect x="2" y="22" width="16" height="12" rx="3" className="m-prod" />
        <path d="M18 28 H32" className="m-edge" />
        <rect x="32" y="18" width="26" height="20" rx="4" className="m-broker" />
        {[10, 28, 46].map((y) => (
          <g key={y}>
            <path d={`M58 28 C 68 28, 68 ${y}, 78 ${y}`} className="m-edge" />
            <circle cx="84" cy={y} r="6" className="m-cons" />
          </g>
        ))}
      </svg>
    );
  }
  return (
    <svg className="mini" viewBox="0 0 96 56" aria-hidden="true">
      <rect x="2" y="22" width="14" height="12" rx="3" className="m-prod" />
      <path d="M16 28 H26" className="m-edge" />
      <polygon points="30,18 44,18 50,28 44,38 30,38 24,28" className="m-broker" />
      {[7, 21, 35, 49].map((y) => (
        <g key={y}>
          <path d={`M50 28 C 58 28, 58 ${y}, 64 ${y}`} className="m-edge" />
          <rect x="64" y={y - 4} width="12" height="8" rx="2" className="m-queue" />
          <circle cx="86" cy={y} r="4.5" className="m-cons" />
        </g>
      ))}
    </svg>
  );
}
