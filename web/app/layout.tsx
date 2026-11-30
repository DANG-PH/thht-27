import type { Metadata } from "next";
import { Be_Vietnam_Pro, JetBrains_Mono } from "next/font/google";
import "./globals.css";

// Phông thiết kế cho tiếng Việt: dấu thanh rõ, không bị dính dòng.
const sans = Be_Vietnam_Pro({
  subsets: ["latin", "vietnamese"],
  weight: ["400", "500", "600", "700"],
  variable: "--font-sans",
  display: "swap",
});

// Phông chữ đều cho tên queue, event ID, binding key.
const mono = JetBrains_Mono({
  subsets: ["latin", "vietnamese"],
  weight: ["400", "600"],
  variable: "--font-mono",
  display: "swap",
});

export const metadata: Metadata = {
  title: "Chủ đề 07 · Đăng ký học phần qua RabbitMQ",
  description:
    "Demo Message Queue và Publish/Subscribe: Academic phát student.enrolled / student.dropped qua RabbitMQ tới Finance, Notification, Analytics, Game",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="vi" className={`${sans.variable} ${mono.variable}`}>
      <body>{children}</body>
    </html>
  );
}
