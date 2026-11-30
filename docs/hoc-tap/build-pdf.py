#!/usr/bin/env python3
"""Xuất tài liệu học docs/hoc-tap/*.md ra PDF.

    python3 docs/hoc-tap/build-pdf.py            # tất cả
    python3 docs/hoc-tap/build-pdf.py dang       # một file

Cần: python3 với gói `markdown` (pip install markdown) và Google Chrome / Chromium.
Liên kết tương đối (../bao-cao.md) được đổi thành liên kết GitHub để bấm được trong PDF.
"""
import html
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

import markdown

HERE = pathlib.Path(__file__).resolve().parent
REPO = "https://github.com/DANG-PH/thht-27/blob/main/docs/"
TITLES = {"dang": "Đăng – Backend Go, độ tin cậy, triển khai",
          "duc": "Đức – Giao diện, Vercel, trình diễn",
          "hung": "Hùng – Lý thuyết, kiểm thử, minh chứng"}

CSS = """
@page { size: A4; margin: 16mm 15mm 18mm; }
* { box-sizing: border-box; }
body { font-family: 'Be Vietnam Pro', 'Noto Sans', 'DejaVu Sans', sans-serif; font-size: 10.4pt;
       line-height: 1.55; color: #161a22; }
h1 { font-size: 21pt; margin: 0 0 2pt; color: #0d1426; letter-spacing: -0.01em; }
h2 { font-size: 13.5pt; margin: 18pt 0 6pt; padding-bottom: 3pt; border-bottom: 2px solid #ff7a28; color: #0d1426; }
h1 + h2 { border: 0; margin-top: 0; color: #5a6373; font-weight: 600; font-size: 12pt; }
h3 { font-size: 11.2pt; margin: 12pt 0 4pt; color: #3a47b8; }
p, li { orphans: 3; widows: 3; }
ul, ol { padding-left: 18pt; }
li { margin: 2pt 0; }
a { color: #3a47b8; text-decoration: none; }
code { font-family: 'JetBrains Mono', 'DejaVu Sans Mono', monospace; font-size: 8.6pt; background: #eef0f5;
       padding: 0.5pt 3pt; border-radius: 3px; }
pre { background: #0d1426; color: #e8edf7; padding: 9pt 11pt; border-radius: 6px; font-size: 8pt;
      line-height: 1.45; overflow: hidden; white-space: pre-wrap; page-break-inside: avoid; }
pre code { background: none; color: inherit; padding: 0; font-size: 8pt; }
table { width: 100%; border-collapse: collapse; margin: 6pt 0 10pt; font-size: 9pt; page-break-inside: auto; }
tr { page-break-inside: avoid; }
th { background: #eef0f5; text-align: left; font-weight: 700; }
th, td { border: 1px solid #d9dde5; padding: 4pt 6pt; vertical-align: top; }
td, th, li, p { overflow-wrap: break-word; }
td code, li code, p code { word-break: break-all; }
pre, pre code { white-space: pre; word-break: normal; font-size: 7.3pt; }
hr { border: 0; border-top: 1px solid #d9dde5; margin: 14pt 0; }
strong { color: #0d1426; }
.cover { background: linear-gradient(135deg, #0a0f1c, #1b2440); color: #fff; border-radius: 10px;
         padding: 14pt 16pt; margin-bottom: 14pt; }
.cover .k { color: #ffb27a; font-size: 8.5pt; font-weight: 700; letter-spacing: .08em; text-transform: uppercase; }
.cover .t { font-size: 15pt; font-weight: 700; margin-top: 3pt; }
.cover .s { color: #b8c3dc; font-size: 9pt; margin-top: 4pt; }
"""

HEAD = """<!doctype html><html lang="vi"><head><meta charset="utf-8">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Be+Vietnam+Pro:wght@400;600;700&family=JetBrains+Mono:wght@400;600&display=block" rel="stylesheet">
<style>{css}</style><title>{title}</title></head><body>"""


def chrome() -> str:
    for name in ("google-chrome", "google-chrome-stable", "chromium", "chromium-browser"):
        if shutil.which(name):
            return name
    sys.exit("Không tìm thấy Chrome/Chromium")


def build(name: str) -> None:
    src = HERE / f"{name}.md"
    text = src.read_text(encoding="utf-8")
    text = re.sub(r"\]\(\.\./([^)]+)\)", lambda m: f"]({REPO}{m.group(1)})", text)
    body = markdown.markdown(text, extensions=["tables", "fenced_code", "sane_lists"])
    cover = (f'<div class="cover"><div class="k">Nhập môn Tích hợp hệ thống · Chủ đề 07 · Tài liệu học</div>'
             f'<div class="t">{html.escape(TITLES.get(name, name))}</div>'
             f'<div class="s">Demo: https://thht27.dangpham.id.vn · Mã nguồn: https://github.com/DANG-PH/thht-27</div></div>')
    page = HEAD.format(css=CSS, title=html.escape(TITLES.get(name, name))) + cover + body + "</body></html>"
    with tempfile.TemporaryDirectory() as tmp:
        page_path = pathlib.Path(tmp) / f"{name}.html"
        page_path.write_text(page, encoding="utf-8")
        out = HERE / f"{name}.pdf"
        subprocess.run([chrome(), "--headless=new", "--disable-gpu", "--no-first-run", f"--user-data-dir={tmp}/prof",
                        "--no-pdf-header-footer", "--virtual-time-budget=8000", f"--print-to-pdf={out}",
                        page_path.as_uri()], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=120)
    print("đã tạo", out.relative_to(HERE.parent.parent))


if __name__ == "__main__":
    for n in sys.argv[1:] or ["dang", "duc", "hung"]:
        build(n)
