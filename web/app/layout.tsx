import type { Metadata } from "next";
import { IBM_Plex_Mono, IBM_Plex_Sans, Newsreader } from "next/font/google";
import "./globals.css";

// Ba vai chữ, đều có đủ dấu tiếng Việt:
//   Newsreader (serif, thiết kế cho đọc trên màn hình) – tiêu đề và các con số;
//   IBM Plex Sans – nội dung; IBM Plex Mono – tên queue, event ID, binding, lệnh.
const serif = Newsreader({
  subsets: ["latin", "vietnamese"],
  weight: ["400", "500", "600"],
  variable: "--font-serif",
  display: "swap",
});

const sans = IBM_Plex_Sans({
  subsets: ["latin", "vietnamese"],
  weight: ["400", "500", "600"],
  variable: "--font-sans",
  display: "swap",
});

const mono = IBM_Plex_Mono({
  subsets: ["latin", "vietnamese"],
  weight: ["400", "500"],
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
    <html lang="vi" className={`${serif.variable} ${sans.variable} ${mono.variable}`}>
      <body>{children}</body>
    </html>
  );
}
