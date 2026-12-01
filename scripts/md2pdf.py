#!/usr/bin/env python3
"""Xuất Markdown của dự án ra PDF (A4) – dùng cho báo cáo và tài liệu học.

    python3 scripts/md2pdf.py docs/bao-cao.md docs/hoc-tap/dang.md ...
    make pdf                                   # báo cáo + 3 tài liệu học

Mỗi file x.md → x.pdf cùng thư mục. Hỗ trợ: bảng, khối code, sơ đồ ```mermaid (vẽ bằng mermaid.js),
ảnh tương đối (docs/images/...). Liên kết tương đối tới file khác trong repo được đổi thành liên kết
GitHub để bấm được trong PDF.

Cần: python3 + gói `markdown` (pip install markdown), Google Chrome / Chromium, mạng (font, mermaid.js).
"""
import html
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

import markdown
from markdown.extensions.toc import slugify_unicode

ROOT = pathlib.Path(__file__).resolve().parent.parent
GITHUB = "https://github.com/DANG-PH/thht-27/blob/main/"
MERMAID = "https://cdn.jsdelivr.net/npm/mermaid@10.9.1/dist/mermaid.min.js"

# Tài liệu học có trang bìa nhỏ ở đầu.
COVERS = {
    "docs/hoc-tap/dang.md": "Đăng – Backend Go, độ tin cậy, triển khai",
    "docs/hoc-tap/duc.md": "Đức – Giao diện, Vercel, trình diễn",
    "docs/hoc-tap/hung.md": "Hùng – Lý thuyết, kiểm thử, minh chứng",
}

CSS = """
@page { size: A4; margin: 16mm 15mm 18mm; }
* { box-sizing: border-box; }
body { font-family: 'Be Vietnam Pro', 'Noto Sans', 'DejaVu Sans', sans-serif; font-size: 10.4pt;
       line-height: 1.55; color: #161a22; }
h1 { font-size: 21pt; margin: 0 0 6pt; color: #0d1426; letter-spacing: -0.01em; }
h2 { font-size: 14pt; margin: 18pt 0 6pt; padding-bottom: 3pt; border-bottom: 2px solid #ff7a28; color: #0d1426;
     break-after: avoid; }
h3 { font-size: 11.4pt; margin: 12pt 0 4pt; color: #3a47b8; break-after: avoid; }
p, li { orphans: 3; widows: 3; }
ul, ol { padding-left: 18pt; }
li { margin: 2pt 0; }
a { color: #3a47b8; text-decoration: none; }
code { font-family: 'JetBrains Mono', 'DejaVu Sans Mono', monospace; font-size: 8.6pt; background: #eef0f5;
       padding: 0.5pt 3pt; border-radius: 3px; }
pre { background: #0d1426; color: #e8edf7; padding: 9pt 11pt; border-radius: 6px; line-height: 1.45;
      overflow: hidden; page-break-inside: avoid; }
pre, pre code { white-space: pre; word-break: normal; font-size: 7.3pt; }
pre code { background: none; color: inherit; padding: 0; }
pre.mermaid { background: #fff; color: inherit; border: 1px solid #d9dde5; text-align: center; padding: 8pt; }
pre.mermaid svg { max-width: 100%; height: auto; }
blockquote { margin: 8pt 0; padding: 6pt 10pt; border-left: 3px solid #ff7a28; background: #fff7f0; color: #3b2a1c; }
table { width: 100%; border-collapse: collapse; margin: 6pt 0 10pt; font-size: 9pt; }
tr { page-break-inside: avoid; }
th { background: #eef0f5; text-align: left; font-weight: 700; }
th, td { border: 1px solid #d9dde5; padding: 4pt 6pt; vertical-align: top; }
td, th, li, p { overflow-wrap: break-word; }
td code, li code, p code { word-break: break-all; }
img { display: block; max-width: 100%; max-height: 235mm; object-fit: contain; margin: 6pt auto;
      border: 1px solid #d9dde5; border-radius: 6px; page-break-inside: avoid; }
/* Đoạn chú thích đứng ngay trước ảnh thì luôn đi cùng ảnh, không bị tách sang trang trước. */
p:has(+ p > img:only-child) { break-after: avoid; }
p:has(> img:only-child) { break-inside: avoid; }
/* Đoạn dẫn ngay trước khối code, sơ đồ, danh sách, bảng thì không bị bỏ lại cuối trang. */
p:has(+ pre), p:has(+ ol), p:has(+ ul), p:has(+ table) { break-after: avoid; }
pre.mermaid { break-inside: avoid; }
hr { border: 0; border-top: 1px solid #d9dde5; margin: 14pt 0; }
strong { color: #0d1426; }
.cover { background: linear-gradient(135deg, #0a0f1c, #1b2440); color: #fff; border-radius: 10px;
         padding: 14pt 16pt; margin-bottom: 14pt; }
.cover .k { color: #ffb27a; font-size: 8.5pt; font-weight: 700; letter-spacing: .08em; text-transform: uppercase; }
.cover .t { font-size: 15pt; font-weight: 700; margin-top: 3pt; }
.cover .s { color: #b8c3dc; font-size: 9pt; margin-top: 4pt; }
"""

HEAD = """<!doctype html><html lang="vi"><head><meta charset="utf-8">
<link href="https://fonts.googleapis.com/css2?family=Be+Vietnam+Pro:wght@400;600;700&family=JetBrains+Mono:wght@400;600&display=block" rel="stylesheet">
<style>{css}</style><title>{title}</title></head><body>"""

MERMAID_INIT = f"""<script src="{MERMAID}"></script>
<script>mermaid.initialize({{ startOnLoad: true, theme: "neutral", securityLevel: "loose",
  themeVariables: {{ fontFamily: "Be Vietnam Pro, sans-serif", fontSize: "13px" }} }});</script>"""


def chrome() -> str:
    for name in ("google-chrome", "google-chrome-stable", "chromium", "chromium-browser"):
        if shutil.which(name):
            return name
    sys.exit("Không tìm thấy Chrome/Chromium")


def rewrite_links(text: str, rel_dir: pathlib.Path) -> str:
    """Liên kết tương đối tới file trong repo → liên kết GitHub (ảnh giữ nguyên để nhúng vào PDF)."""

    def repl(m: re.Match) -> str:
        label, target = m.group(1), m.group(2)
        if re.match(r"^(https?:|mailto:|#)", target):
            return m.group(0)
        path = (rel_dir / target).as_posix()
        parts = []
        for p in path.split("/"):
            if p == "..":
                parts.pop()
            elif p not in ("", "."):
                parts.append(p)
        return f"[{label}]({GITHUB}{'/'.join(parts)})"

    return re.sub(r"(?<!!)\[([^\]]*)\]\(([^)\s]+)\)", repl, text)


def build(md_path: pathlib.Path) -> pathlib.Path:
    rel = md_path.resolve().relative_to(ROOT)
    text = md_path.read_text(encoding="utf-8")
    text = rewrite_links(text, rel.parent)
    body = markdown.markdown(text, extensions=["tables", "fenced_code", "sane_lists", "toc"],
                             extension_configs={"toc": {"slugify": slugify_unicode}})
    has_mermaid = 'class="language-mermaid"' in body
    body = re.sub(r'<pre><code class="language-mermaid">(.*?)</code></pre>', r'<pre class="mermaid">\1</pre>', body, flags=re.S)

    title = COVERS.get(rel.as_posix()) or (re.search(r"^# (.+)$", text, re.M) or [None, md_path.stem])[1]
    cover = ""
    if rel.as_posix() in COVERS:
        cover = (f'<div class="cover"><div class="k">Nhập môn Tích hợp hệ thống · Chủ đề 07 · Tài liệu học</div>'
                 f'<div class="t">{html.escape(title)}</div>'
                 f'<div class="s">Demo: https://thht27.dangpham.id.vn · Mã nguồn: https://github.com/DANG-PH/thht-27</div></div>')
    page = (HEAD.format(css=CSS, title=html.escape(title)) + cover + body
            + (MERMAID_INIT if has_mermaid else "") + "</body></html>")

    # HTML đặt cạnh file .md để ảnh tương đối (images/...) nạp được.
    page_path = md_path.parent / f".{md_path.stem}.print.html"
    out = md_path.with_suffix(".pdf")
    try:
        page_path.write_text(page, encoding="utf-8")
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run([chrome(), "--headless=new", "--disable-gpu", "--no-first-run", f"--user-data-dir={tmp}",
                            "--no-pdf-header-footer", "--allow-file-access-from-files",
                            f"--virtual-time-budget={20000 if has_mermaid else 8000}", f"--print-to-pdf={out}",
                            page_path.resolve().as_uri()],
                           check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=180)
    finally:
        page_path.unlink(missing_ok=True)
    return out


if __name__ == "__main__":
    files = sys.argv[1:] or ["docs/bao-cao.md", *COVERS]
    for f in files:
        print("đã tạo", build(ROOT / f).relative_to(ROOT))
