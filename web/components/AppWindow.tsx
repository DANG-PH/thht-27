// Khung "cửa sổ ứng dụng": mỗi ứng dụng (Academic, Finance, Notification...) hiển thị như một hệ thống
// riêng, có thanh tiêu đề và vai trò – để người xem thấy đây là các ứng dụng ĐỘC LẬP, chỉ nói chuyện
// với nhau qua RabbitMQ.

import type { ReactNode } from "react";

export function AppWindow({
  app,
  role,
  badge,
  title,
  hint,
  wide,
  children,
}: {
  app: string;
  role: "producer" | "consumer" | "subscriber" | "evidence";
  badge?: ReactNode;
  title: string;
  hint?: ReactNode;
  wide?: boolean;
  children: ReactNode;
}) {
  const roleText = { producer: "Producer", consumer: "Consumer", subscriber: "Subscriber", evidence: "Bằng chứng" }[role];
  return (
    <section className={`window window-${role}${wide ? " wide" : ""}`}>
      <header className="window-bar">
        <span className="window-dots" aria-hidden="true">
          <i />
          <i />
          <i />
        </span>
        <span className="window-app">{app}</span>
        <span className={`role-chip role-${role}`}>{roleText}</span>
        {badge && <span className="window-badge">{badge}</span>}
      </header>
      <div className="window-body">
        <div className="window-head">
          <h3>{title}</h3>
          {hint && <p className="hint">{hint}</p>}
        </div>
        {children}
      </div>
    </section>
  );
}
