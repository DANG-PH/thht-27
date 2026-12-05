#!/usr/bin/env python3
"""Build the Vietnamese report offline: reportlab + markdown + bs4 + pypdf.
The cover artwork is the user's Hanni template, with its original text removed.
No browser, online fonts or CDN are needed. Run from any directory.
"""
from pathlib import Path
from io import BytesIO
import re,html
from urllib.parse import urljoin
from xml.sax.saxutils import escape
import markdown
from bs4 import BeautifulSoup, NavigableString
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.lib import colors
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.platypus import (BaseDocTemplate,Frame,PageTemplate,Paragraph,Spacer,PageBreak,Table,TableStyle,Preformatted,KeepTogether,Image)
from reportlab.platypus.tableofcontents import TableOfContents
from reportlab.graphics.shapes import Drawing,Rect,Line,String,Polygon
from reportlab.pdfgen import canvas
from pypdf import PdfReader,PdfWriter
ROOT=Path(__file__).resolve().parent.parent
DOC=ROOT/'docs';WIDTH=A4[0]-104
FONTDIR=Path('/usr/share/fonts/truetype/liberation')
for name,file in [('Serif','LiberationSerif-Regular.ttf'),('Serif-Bold','LiberationSerif-Bold.ttf'),('Serif-Italic','LiberationSerif-Italic.ttf'),('Serif-BoldItalic','LiberationSerif-BoldItalic.ttf')]:pdfmetrics.registerFont(TTFont(name,str(FONTDIR/file)))
pdfmetrics.registerFontFamily('Serif',normal='Serif',bold='Serif-Bold',italic='Serif-Italic',boldItalic='Serif-BoldItalic')
for name,file in [('Sans','DejaVuSans.ttf'),('Sans-Bold','DejaVuSans-Bold.ttf'),('Mono','DejaVuSansMono.ttf')]:pdfmetrics.registerFont(TTFont(name,'/usr/share/fonts/truetype/dejavu/'+file))
BLUE=colors.HexColor('#16365b');GRAY=colors.HexColor('#53657a');LINE=colors.HexColor('#ccd5df')
ST={
'p':ParagraphStyle('Body',fontName='Serif',fontSize=11,leading=15.5,spaceAfter=7,allowWidows=0,allowOrphans=0),
'h1':ParagraphStyle('Chapter',fontName='Serif-Bold',fontSize=17,leading=23,textColor=BLUE,spaceAfter=16,keepWithNext=True),
'h2':ParagraphStyle('Section',fontName='Serif-Bold',fontSize=12.5,leading=17,textColor=BLUE,spaceBefore=12,spaceAfter=7,keepWithNext=True),
'h3':ParagraphStyle('Subsection',fontName='Serif-Bold',fontSize=11,leading=15,spaceBefore=9,spaceAfter=5,keepWithNext=True),
'cell':ParagraphStyle('Cell',fontName='Serif',fontSize=9,leading=12,spaceAfter=0),
'code':ParagraphStyle('Code',fontName='Mono',fontSize=7.2,leading=10,spaceBefore=5,spaceAfter=8,backColor=colors.HexColor('#f3f5f8'),borderPadding=8),
'caption':ParagraphStyle('Caption',fontName='Serif-Italic',fontSize=9.5,leading=13,textColor=GRAY,spaceAfter=9,alignment=TA_CENTER),
}

def inline(node):
 if isinstance(node,NavigableString):return escape(str(node))
 name=node.name
 if name=='br':return '<br/>'
 if name=='img':return ''
 s=''.join(inline(c) for c in node.children)
 if name in ('strong','b'):return '<b>'+s+'</b>'
 if name in ('em','i'):return '<i>'+s+'</i>'
 if name=='code':return '<font name="Mono" size="8.5">'+s+'</font>'
 if name=='a':
  href=node.get('href','')
  if href and not href.startswith(('#','http://','https://')):href=urljoin('https://github.com/DANG-PH/thht-27/blob/main/docs/',href)
  if href.startswith(('http://','https://')):return '<link href="'+escape(href,{'"':'&quot;'})+'" color="#1d4ed8">'+s+'</link>'
  return s
 return s

def diagram(code):
 """Draw labeled vector diagrams from the report's six fixed Mermaid figures."""
 d=Drawing(WIDTH,245)
 def text(x,y,s,size=8,bold=False):
  # Text wraps to fit fixed boxes, preserving Vietnamese glyphs.
  for i,line in enumerate(s.split('\n')):d.add(String(x,y-i*(size+4),line,fontName='Sans-Bold' if bold else 'Sans',fontSize=size,fillColor=BLUE))
 def box(x,y,w,h,label,broker=False):
  d.add(Rect(x,y,w,h,rx=5,fillColor=colors.HexColor('#fff3d6' if broker else '#f0f5fb'),strokeColor=colors.HexColor('#ac8443' if broker else '#879eb7')))
  text(x+8,y+h-16,label)
 def arrow(x1,y1,x2,y2,label=''):
  d.add(Line(x1,y1,x2,y2,strokeColor=GRAY));dx=x2-x1;dy=y2-y1;length=(dx*dx+dy*dy)**.5 or 1;ux=dx/length;uy=dy/length
  d.add(Polygon([x2,y2,x2-6*ux+3*uy,y2-6*uy-3*ux,x2-6*ux-3*uy,y2-6*uy+3*ux],fillColor=GRAY,strokeColor=GRAY))
  if label:text((x1+x2)/2+2,(y1+y2)/2+6,label,7)
 if 'sequenceDiagram' in code:
  is_out='outbox' in code
  labels=['Web / CLI','Academic','academic.db','Relay','RabbitMQ'] if is_out else ['RabbitMQ','Worker W1','Worker W2','finance.db']
  xs=[25+i*(WIDTH-60)/(len(labels)-1) for i in range(len(labels))]
  for x,label in zip(xs,labels):text(x-20,229,label,7.5,True);d.add(Line(x,207,x,15,strokeColor=LINE,strokeDashArray=[3,3]))
  steps=[(0,1,'POST đăng ký'),(1,2,'BEGIN: nghiệp vụ + outbox; COMMIT'),(1,0,'202 + Event IDs'),(3,2,'Thuê các dòng chưa gửi'),(3,4,'Publish persistent'),(4,3,'Publisher confirm'),(3,2,'Ghi published_at')] if is_out else [(0,1,'Giao sự kiện'),(1,3,'COMMIT hóa đơn + processed_events'),(1,0,'Dừng trước ack (chưa báo xong)'),(0,2,'Giao lại cùng Event ID'),(2,3,'Event ID đã tồn tại: bỏ tác dụng lặp'),(2,0,'Ack; không có hóa đơn thứ hai')]
  for i,(a,b,label) in enumerate(steps):
   y=192-i*25;arrow(xs[a],y,xs[b],y);text(min(xs[a],xs[b])+3,y+6,label,6.8)
 elif 'Trình duyệt' in code:
  box(0,100,100,55,'Trình duyệt\nNext.js');box(145,100,100,55,'Dashboard API');arrow(100,125,145,125,'HTTP/SSE')
  for y,label in [(180,'Academic / HTTP'),(110,'Log + DB chỉ đọc'),(35,'Management API')]:box(315,y,160,48,label);arrow(245,125,315,y+24)
 elif 'subgraph' in code:
  text(5,230,'(i) CHIA VIỆC',9,True);box(0,161,95,42,'Academic');box(145,161,150,42,'finance.work',True);box(350,161,135,42,'Worker W1/W2/W3');arrow(95,182,145,182);arrow(295,182,350,182)
  text(5,130,'(ii) GỬI BẢN SAO',9,True);box(0,52,95,42,'Academic');box(145,52,150,42,'academic.events',True);arrow(95,73,145,73)
  for y,label in [(98,'finance.events'),(65,'notification.events'),(32,'analytics.events'),(-1,'audit.events (thêm sau)')]:box(350,y,135,28,label);arrow(295,73,350,y+14)
 elif 'default exchange' in code:
  box(0,100,85,45,'Academic');box(110,100,105,45,'Default exchange',True);box(245,100,110,45,'finance.work',True);arrow(85,122,110,122);arrow(215,122,245,122)
  for y,label in [(180,'W1'),(100,'W2'),(20,'W3')]:box(415,y,65,45,label);arrow(355,122,415,y+22)
  text(5,10,'Một queue; mỗi lần giao tới một worker. Khi chưa ack có thể giao lại.',8)
 else:
  box(0,100,85,45,'Academic');box(120,100,120,45,'academic.events\ntopic exchange',True);arrow(85,122,120,122)
  for y,label,key in [(188,'Finance','student.*'),(132,'Notification','student.*'),(76,'Analytics','#'),(20,'Audit (thêm sau)','student.enrolled')]:
   box(330,y,155,40,label+'\nqueue riêng');arrow(240,122,330,y+20,key)
 return d

class ReportDoc(BaseDocTemplate):
 def afterFlowable(self,f):
  if isinstance(f,Paragraph) and getattr(f,'toclevel',None) is not None:
   key='heading-'+str(self.seq.nextf('headings'));self.canv.bookmarkPage(key)
   self.notify('TOCEntry',(f.toclevel,f.getPlainText(),self.page,key))
 def beforeDocument(self):self.seq.reset('headings')

def footer(c,doc):
 c.saveState();c.setStrokeColor(LINE);c.line(52,43,A4[0]-52,43);c.setFont('Serif',8.5);c.setFillColor(GRAY);c.drawString(52,31,'Nhập môn tích hợp hệ thống | Chủ đề 07 | Nhóm lớp 01');c.drawRightString(A4[0]-52,31,str(doc.page));c.restoreState()

def cover():
 buf=BytesIO();c=canvas.Canvas(buf,pagesize=A4)
 def center(y,t,size=14,bold=False):c.setFont('Serif-Bold' if bold else 'Serif',size);c.drawCentredString(A4[0]/2,y,t)
 center(727,'HỌC VIỆN CÔNG NGHỆ BƯU CHÍNH VIỄN THÔNG',13.5,True)
 center(706,'VIỆN KHOA HỌC KỸ THUẬT BƯU ĐIỆN',13.5,True)
 center(487,'BÁO CÁO BÀI TẬP LỚN',20,True)
 center(448,'MÔN: NHẬP MÔN TÍCH HỢP HỆ THỐNG',13,True)
 center(420,'CHỦ ĐỀ 07',14,True)
 center(396,'TÍCH HỢP THEO MÔ HÌNH MESSAGE QUEUE',12.5)
 center(375,'VÀ PUBLISH/SUBSCRIBE',12.5)
 x=177
 for y,label,value in [(329,'Giảng viên: ','Nguyễn Huy Trung'),(307,'Nhóm lớp: ','01')]:
  c.setFont('Serif-Bold',12);c.drawString(x,y,label);c.setFont('Serif',12);c.drawString(x+73,y,value)
 c.setFont('Serif-Bold',12);c.drawString(x,280,'Thành viên thực hiện:')
 for i,name in enumerate(['Phạm Hải Đăng - B24DCCC047','Nguyễn Việt Hùng - B24DCCC136','Phạm Minh Đức - B24DCCC070']):c.setFont('Serif',12);c.drawString(x+12,256-i*23,f'{i+1}. {name}')
 center(93,'Hà Nội, 2026',12,True);c.showPage();c.save();buf.seek(0)
 base=PdfReader(str(DOC/'assets/report-cover-template.pdf')).pages[0];base.merge_page(PdfReader(buf).pages[0]);return base

def build():
 text=(DOC/'bao-cao.md').read_text();markup=markdown.markdown(text,extensions=['tables','fenced_code'])
 soup=BeautifulSoup(markup,'html.parser');story=[];chapter=False;fig=0
 toc=TableOfContents();toc.levelStyles=[ParagraphStyle('TOC0',fontName='Serif-Bold',fontSize=10.5,leading=15,spaceBefore=8),ParagraphStyle('TOC1',fontName='Serif',fontSize=10,leading=14,leftIndent=16,firstLineIndent=0)]
 def paragraph(s,style='p'):return Paragraph(s,ST[style])
 for node in soup.children:
  if not getattr(node,'name',None):continue
  name=node.name
  if name=='h1':
   title=node.get_text()
   if title=='BÁO CÁO BÀI TẬP LỚN':continue
   story.append(PageBreak());p=paragraph(inline(node),'h1');p.toclevel=0;story.append(p);chapter=True
  elif name in ('h2','h3','h4'):
   p=paragraph(inline(node),'h2' if name=='h2' else 'h3')
   if chapter and name=='h2':p.toclevel=1
   story.append(p)
  elif name=='p':
   if node.get_text().strip()=='[TOC]':story.extend([PageBreak(),paragraph('MỤC LỤC','h1'),toc]);continue
   img=node.find('img')
   if img:
    path=(DOC/img['src']).resolve()
    if path.exists():
     im=Image(str(path));scale=min(WIDTH/im.imageWidth,540/im.imageHeight);im.drawWidth=im.imageWidth*scale;im.drawHeight=im.imageHeight*scale;story.append(im);story.append(paragraph(escape(img.get('alt','')),'caption'))
   else:story.append(paragraph(inline(node)))
  elif name in ('ul','ol'):
   for i,li in enumerate(node.find_all('li',recursive=False)):
    story.append(paragraph(('<b>'+str(i+1)+'.</b> ' if name=='ol' else '• ')+inline(li)))
  elif name=='table':
   rows=[]
   for tr in node.find_all('tr'):
    rows.append([paragraph(inline(td),'cell') for td in tr.find_all(['td','th'],recursive=False)])
   n=max(map(len,rows));weights=[1]*n
   if n==4:weights=[.85,1.35,1.35,1.4]
   if n==5:weights=[.8,.8,1.1,1.25,1.1]
   t=Table(rows,colWidths=[WIDTH*w/sum(weights) for w in weights],repeatRows=1,hAlign='LEFT')
   t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#eaf0f7')),('VALIGN',(0,0),(-1,-1),'TOP'),('GRID',(0,0),(-1,-1),.45,LINE),('LEFTPADDING',(0,0),(-1,-1),6),('RIGHTPADDING',(0,0),(-1,-1),6),('TOPPADDING',(0,0),(-1,-1),5),('BOTTOMPADDING',(0,0),(-1,-1),5)]));story.extend([t,Spacer(1,9)])
  elif name=='pre':
   code=node.get_text();cls=' '.join(node.code.get('class',[])) if node.code else ''
   if 'mermaid' in cls:
    fig+=1;story.append(KeepTogether([diagram(code),paragraph(f'Hình {fig}. '+('Luồng xác nhận và giao dịch' if 'sequenceDiagram' in code else 'Kiến trúc và đường truyền thông điệp'),'caption')]))
   else:
    # Wrap long CLI/JSON lines, never silently clip them.
    import textwrap
    wrapped='\n'.join('\n'.join(textwrap.wrap(line,97,replace_whitespace=False,drop_whitespace=False)) or '' for line in code.splitlines())
    story.append(Preformatted(wrapped,ST['code']))
  elif name=='blockquote':story.append(paragraph(inline(node)))
 # Keep section labels with the complete following diagram, not an empty wrapper.
 packed=[];i=0
 while i<len(story):
  f=story[i]
  if isinstance(f,Paragraph) and f.style.name in ('Section','Subsection') and i+1<len(story) and isinstance(story[i+1],KeepTogether):
   packed.append(KeepTogether([f]+story[i+1]._content));i+=2
  else:packed.append(f);i+=1
 story=packed
 tmp=BytesIO();doc=ReportDoc(tmp,pagesize=A4,leftMargin=52,rightMargin=52,topMargin=48,bottomMargin=58,title='Chủ đề 07 - Message Queue và Publish/Subscribe',author='Phạm Hải Đăng; Nguyễn Việt Hùng; Phạm Minh Đức')
 doc.addPageTemplates(PageTemplate(id='report',frames=Frame(52,58,WIDTH,A4[1]-106,leftPadding=0,rightPadding=0,topPadding=0,bottomPadding=0),onPage=footer));doc.multiBuild(story)
 tmp.seek(0);w=PdfWriter();w.add_page(cover());w.append(PdfReader(tmp));w.add_metadata({'/Title':'Báo cáo Chủ đề 07 - Nhập môn tích hợp hệ thống','/Author':'Phạm Hải Đăng; Nguyễn Việt Hùng; Phạm Minh Đức'});w.write(DOC/'bao-cao.pdf');print('Built',len(w.pages),'pages:',DOC/'bao-cao.pdf')
if __name__=='__main__':build()
