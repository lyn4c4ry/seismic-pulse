"""report.md -> report.pdf. Eksik ([[PENDING ...]]) yerleri sari gosterir ve listeler."""
import os, re, markdown, weasyprint
H = os.path.dirname(os.path.abspath(__file__)); s = open(H + '/report.md', encoding='utf-8').read()
pen = re.findall(r'\[\[(PENDING (\d+).*?)\]\](?!\])', s)
s = re.sub(r'\[\[(PENDING.*?)\]\](?!\])', lambda m: '<mark>' + m.group(1).replace('|', '/') + '</mark>', s)
h = markdown.markdown(s, extensions=['tables', 'fenced_code', 'toc', 'sane_lists'], extension_configs={'toc': {'toc_depth': '2-3'}})
css = '''@page{size:A4;margin:18mm 17mm;@bottom-center{content:counter(page);font:8pt "DejaVu Sans";color:#666}}
body{font:9.5pt/1.45 "DejaVu Sans",sans-serif;color:#191919}h1{font-size:22pt;margin:0 0 4pt}h2{font-size:14pt;margin:18pt 0 6pt;border-bottom:1px solid #ccc;padding-bottom:3pt}
h3{font-size:11pt;margin:13pt 0 4pt}h2,h3{break-after:avoid}table{border-collapse:collapse;width:100%;margin:7pt 0;font-size:8.2pt}th,td{border-bottom:1px solid #ddd;padding:3pt 5pt;text-align:left;vertical-align:top}
th{background:#f3f3f3;border-bottom:1px solid #999}tr{break-inside:avoid}code{font:8pt "DejaVu Sans Mono";background:#f5f5f5;overflow-wrap:anywhere}pre{background:#f5f5f5;padding:6pt;white-space:pre-wrap;break-inside:avoid}pre code{font-size:7pt}
td code{white-space:nowrap}img{max-width:86%;max-height:88mm;display:block;margin:6pt auto;break-after:avoid}mark{background:#ffe066}.toc{font-size:8.5pt;margin:8pt 0}.toc ul{list-style:none;padding-left:12pt;margin:1pt 0}a{color:inherit;text-decoration:none}'''
d = weasyprint.HTML(string=f'<html lang="en"><head><meta charset="utf-8"><title>Seismic Pulse</title><style>{css}</style></head><body>{h}</body></html>', base_url=H).render()
d.write_pdf(H + '/report.pdf'); print('sayfa', len(d.pages), '| eksik isaret', len(pen), '| eksik maddeler', sorted({int(p[1]) for p in pen}))
