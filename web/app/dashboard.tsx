"use client";

import { useEffect, useMemo, useState } from "react";
import { AnalyticsApp, FinanceApp, NotificationApp } from "@/components/apps";
import { CampusMap } from "@/components/CampusMap";
import { EventFeed } from "@/components/EventFeed";
import { FlowDiagram } from "@/components/FlowDiagram";
import { Panel } from "@/components/Panel";
import { PubSubBoard } from "@/components/PubSubBoard";
import { RegistrationPortal } from "@/components/RegistrationPortal";
import { Topology } from "@/components/Topology";
import { WorkBoard } from "@/components/WorkBoard";
import { useCatalog } from "@/lib/catalog";
import { kpis, type Scenario } from "@/lib/derive";
import { useEventStream } from "@/lib/useEventStream";

// Mặc định gọi /api/... trên chính trang web; khác máy với Dashboard thì đặt NEXT_PUBLIC_API_URL.
const API = process.env.NEXT_PUBLIC_API_URL ?? "";
const REPO = "https://github.com/DANG-PH/thht-27";

const CONN_TEXT = {
  connecting: "Đang kết nối",
  open: "Trực tiếp",
  error: "Mất kết nối, đang thử lại",
} as const;

interface Fault {
  title: string;
  how: string;
  vps?: string;
  local?: string;
}

const SCENARIOS: Record<Scenario, { tab: string; title: string; sub: string; observe: string[]; faults: Fault[] }> = {
  work: {
    tab: "(i) Message Queue",
    title: "Kịch bản (i) · Message Queue",
    sub: "Một queue finance.work, ba Finance Worker cùng đọc. Mỗi thông điệp tới đúng một worker.",
    observe: [
      "Mỗi gói tin từ finance.work chỉ tới một worker; cột “Lập bởi” trong bảng hóa đơn cho biết worker nào.",
      "Prefetch = 1: mỗi worker giữ tối đa một thông điệp chưa ack (Unacked ≤ 3).",
      "Worker chết khi chưa ack → thông điệp quay lại queue (chấm vàng). Đã kịp lập hóa đơn thì Finance nhận ra event_id, không lập trùng.",
    ],
    faults: [
      {
        title: "Worker chết khi đang xử lý",
        how: "Bấm “12 lượt”, rồi ngay lập tức giết W1. Thông điệp W1 đang giữ được giao cho worker khác; chỉ số Giao lại tăng.",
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
        how: "Dừng broker rồi bấm Đăng ký: Academic vẫn nhận (CSDL + outbox), chỉ số Outbox tăng. Bật lại: relay gửi bù, worker tự kết nối lại.",
        vps: "docker stop nmtht-rabbitmq · docker start nmtht-rabbitmq",
        local: "docker compose stop rabbitmq · docker compose start rabbitmq",
      },
      {
        title: "Thông điệp sai hợp đồng",
        how: "Bấm “Thông điệp lỗi”: worker từ chối, thông điệp vào academic.dead-letter, không thử lại vô ích.",
      },
    ],
  },
  pubsub: {
    tab: "(ii) Publish / Subscribe",
    title: "Kịch bản (ii) · Publish / Subscribe",
    sub: "Exchange topic academic.events. Mỗi ứng dụng một queue riêng, nhận bản sao của những sự kiện khớp binding của nó.",
    observe: [
      "Một sự kiện được chép vào mọi queue có binding khớp routing key – mỗi ứng dụng xử lý bản sao của mình.",
      "Bấm “Hủy”: chấm tím (student.dropped) tới Finance, Notification, Analytics nhưng không tới Game – Game chỉ bind student.enrolled.",
      "Academic không biết có bao nhiêu subscriber: Game được thêm sau mà không sửa Academic.",
    ],
    faults: [
      {
        title: "Subscriber tạm tắt",
        how: "Tắt Notification rồi đăng ký vài lượt: ô Notification chuyển “đang tắt”, Ready của notification.events tăng. Bật lại: hộp thư nhận đủ.",
        vps: "pm2 stop thht27-notification",
        local: "scripts/stop.sh notification",
      },
      {
        title: "Lọc theo đăng ký",
        how: "Chọn sinh viên, bấm “Hủy” một học phần, rồi xem tab Topology ở cuối trang: chỉ queue có binding khớp student.dropped mới nhận.",
      },
      {
        title: "Thông điệp sai hợp đồng",
        how: "Bấm “Thông điệp lỗi”: mỗi subscriber từ chối bản sao của mình, dead-letter tăng theo số queue nhận.",
      },
    ],
  },
};

type Tab = "check" | "topology" | "log";
const TABS: [Tab, string][] = [
  ["check", "Đối chiếu"],
  ["topology", "Topology"],
  ["log", "Nhật ký"],
];

export default function Dashboard() {
  const { conn, records, queues, bindings, outboxPending, queuesError, version } = useEventStream(API);
  const catalog = useCatalog(API);
  const [scenario, setScenario] = useState<Scenario>("work");
  const [tab, setTab] = useState<Tab>("check");
  const [present, setPresent] = useState(false);
  useEffect(() => {
    if (window.location.hash === "#ii") setScenario("pubsub");
    try {
      setPresent(window.localStorage.getItem("present") === "1");
    } catch {
      // trình duyệt chặn lưu trữ: dùng mặc định
    }
  }, []);
  // Chế độ trình chiếu: phóng to cả trang để đọc được trên máy chiếu.
  useEffect(() => {
    document.documentElement.classList.toggle("present", present);
    try {
      window.localStorage.setItem("present", present ? "1" : "0");
    } catch {
      // bỏ qua
    }
  }, [present]);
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
    <>
      <header className="topbar">
        <div className="tb-left">
          <span className="mark" aria-hidden="true">
            07
          </span>
          <span className="crumb">Nhập môn Tích hợp hệ thống</span>
          <span className="crumb-sep">/</span>
          <span className="crumb strong">Đăng ký học phần qua RabbitMQ</span>
        </div>
        <div className="tb-right">
          <span className={`status status-${conn}`}>
            <i />
            {CONN_TEXT[conn]}
          </span>
          <button
            type="button"
            className={present ? "tb-link tb-toggle on" : "tb-link tb-toggle"}
            aria-pressed={present}
            title="Phóng to cả trang 125% cho máy chiếu"
            onClick={() => setPresent((p) => !p)}
          >
            Trình chiếu
          </button>
          <a className="tb-link" href={REPO} target="_blank" rel="noreferrer">
            Mã nguồn
          </a>
          <a className="tb-link" href={`${REPO}/blob/main/docs/bao-cao.md`} target="_blank" rel="noreferrer">
            Báo cáo
          </a>
        </div>
      </header>

      <main className="page">
        <div className="page-head">
          <div>
            <h1>{s.title}</h1>
            <p className="sub">{s.sub}</p>
          </div>
          <div className="segmented" role="tablist" aria-label="Chọn kịch bản">
            {(["work", "pubsub"] as const).map((key) => (
              <button
                key={key}
                type="button"
                role="tab"
                aria-selected={scenario === key}
                className={scenario === key ? "on" : ""}
                onClick={() => choose(key)}
              >
                {SCENARIOS[key].tab}
              </button>
            ))}
          </div>
        </div>

        <dl className="metrics">
          <Metric label="Sự kiện đã gửi" value={k.published} />
          <Metric label={scenario === "work" ? "Đã xử lý (ack)" : "Bản sao đã xử lý"} value={k.processed} />
          <Metric label="Ready" value={k.ready} hint="Thông điệp đang chờ trong queue" />
          <Metric label="Unacked" value={k.unacked} hint="Đã giao cho consumer, chưa được ack" />
          <Metric label="Giao lại" value={k.redelivered} tone={k.redelivered > 0 ? "warn" : undefined} />
          {scenario === "work" ? (
            <Metric label="Trùng bị chặn" value={k.duplicates} hint="Giao lại sau khi đã lập hóa đơn – idempotent" />
          ) : (
            <Metric label="Subscriber online" value={`${online}/${subQueues.length}`} tone={online < subQueues.length ? "warn" : undefined} />
          )}
          <Metric
            label="Outbox chờ gửi"
            value={outboxPending < 0 ? "–" : outboxPending}
            tone={outboxPending > 0 ? "warn" : undefined}
            hint="Sự kiện Academic đã nhận nhưng chưa gửi được lên broker"
          />
        </dl>

        {queuesError && <p className="banner bad">{queuesError}</p>}

        <div className="layout">
          <Panel
            title="Luồng thông điệp"
            role="RabbitMQ · trực tiếp"
            flush
            meta={
              <span className="legend" aria-label="Chú thích">
                <span>
                  <i className="dot dot-enrolled" />
                  đăng ký
                </span>
                {scenario === "pubsub" && (
                  <span>
                    <i className="dot dot-dropped" />
                    hủy
                  </span>
                )}
                <span>
                  <i className="dot dot-again" />
                  giao lại
                </span>
                <span>
                  <i className="dot dot-reject" />
                  từ chối
                </span>
                <span className={dlq > 0 ? "state bad" : "state"}>dead-letter {dlq}</span>
              </span>
            }
          >
            <div className="flow-wrap">
              <FlowDiagram
                scenario={scenario}
                records={records}
                version={version}
                queues={queueMap}
                bindings={bindings}
                outboxPending={outboxPending}
              />
            </div>
            <p className="panel-foot">
              Mỗi chấm là một dòng nhật ký thật vừa được ghi. Ready / Unacked / Consumer và binding đọc từ RabbitMQ Management API
              mỗi giây.
            </p>
          </Panel>

          <RegistrationPortal api={API} scenario={scenario} catalog={catalog} />
        </div>

        <Panel title="Thử nghiệm" role="cần quan sát gì, và các tình huống lỗi để thử" flush>
          <div className="guide-grid">
            <div className="pad">
              <ol className="steps">
                {s.observe.map((o) => (
                  <li key={o}>{o}</li>
                ))}
              </ol>
            </div>
            <div className="faults">
              {s.faults.map((f) => (
                <details key={f.title} className="fault">
                  <summary>{f.title}</summary>
                  <div className="fault-body">
                    <p>{f.how}</p>
                    {f.vps && (
                      <p className="cmd">
                        <span>VPS</span>
                        <code>{f.vps}</code>
                      </p>
                    )}
                    {f.local && (
                      <p className="cmd">
                        <span>Máy</span>
                        <code>{f.local}</code>
                      </p>
                    )}
                  </div>
                </details>
              ))}
            </div>
          </div>
        </Panel>

        <h2 className="section-title">
          Ứng dụng phía nhận<span>dựng lại từ nhật ký của chính từng ứng dụng</span>
        </h2>
        <div className={scenario === "work" ? "apps one" : "apps"}>
          <FinanceApp records={records} scenario={scenario} catalog={catalog} />
          {scenario === "pubsub" && (
            <>
              <NotificationApp records={records} catalog={catalog} queue={queueMap.get("notification.events")} />
              <AnalyticsApp records={records} catalog={catalog} />
              <CampusMap records={records} />
            </>
          )}
        </div>

        <h2 className="section-title">
          Bằng chứng<span>cùng dữ liệu và quy tắc với cmd/verify</span>
        </h2>
        <section className="panel">
          <header className="panel-head">
            <div className="segmented" role="tablist" aria-label="Chọn bằng chứng">
              {TABS.map(([key, label]) => (
                <button
                  key={key}
                  type="button"
                  role="tab"
                  aria-selected={tab === key}
                  className={tab === key ? "on" : ""}
                  onClick={() => setTab(key)}
                >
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
        Dữ liệu giả lập. Trình duyệt không kết nối RabbitMQ: mọi dữ liệu đi qua Dashboard API (Go, chỉ đọc), vốn đọc nhật ký
        logs/*.jsonl và RabbitMQ Management API.
      </footer>
    </>
  );
}

function Metric({ label, value, tone, hint }: { label: string; value: number | string; tone?: "warn" | "bad"; hint?: string }) {
  return (
    <div className={tone ? `metric ${tone}` : "metric"} title={hint}>
      <dt>{label}</dt>
      <dd>{value}</dd>
    </div>
  );
}
