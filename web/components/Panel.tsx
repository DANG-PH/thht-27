// Khung chung cho mọi khối trên trang: tiêu đề + vai trò bên trái, thông tin phụ bên phải.
// Mỗi ứng dụng (Academic, Finance, ...) là một Panel riêng – các hệ thống độc lập, chỉ nối qua RabbitMQ.

import type { ReactNode } from "react";

export function Panel({
  title,
  role,
  meta,
  flush,
  className,
  children,
}: {
  title: ReactNode;
  role?: string;
  meta?: ReactNode;
  flush?: boolean;
  className?: string;
  children: ReactNode;
}) {
  return (
    <section className={className ? `panel ${className}` : "panel"}>
      <header className="panel-head">
        <div className="ph-title">
          <h3>{title}</h3>
          {role && <span className="role">{role}</span>}
        </div>
        {meta && <div className="ph-meta">{meta}</div>}
      </header>
      <div className={flush ? "panel-body flush" : "panel-body"}>{children}</div>
    </section>
  );
}
