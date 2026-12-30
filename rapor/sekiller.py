"""Rapor sekilleri. Kullanim: python sekiller.py [kod_deposu]"""
import json, os, sys, datetime as dt
import matplotlib; matplotlib.use('Agg')
import matplotlib.pyplot as plt, matplotlib.dates as md
from matplotlib.patches import FancyBboxPatch
H = os.path.dirname(os.path.abspath(__file__)); REPO = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
V = json.load(open(H + '/veri.json')); S = json.load(open(REPO + '/reports/score_exp1_14d_live.json', encoding='utf-8-sig'))['uc3']
C1, C2, INK, SUB, GRID = '#257de0', '#f47230', '#191919', '#666666', '#e6e6e6'
plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 9, 'axes.edgecolor': GRID, 'axes.labelcolor': SUB, 'xtick.color': SUB, 'ytick.color': SUB,
                     'axes.spines.top': False, 'axes.spines.right': False, 'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': .8, 'axes.axisbelow': True})

# Sekil 2: kalibrasyon
f, a = plt.subplots(figsize=(5.6, 4.4))
a.plot([0, 1], [0, 1], '--', color=SUB, lw=1.5, dashes=(4, 3)); a.text(.33, .255, 'perfect calibration', color=SUB, rotation=39, fontsize=8, ha='center', va='center')
for k, c, n in (('v1/2019', C1, 'v1'), ('v2/2019', C2, 'v2')):
    b = [x for x in S[k]['calibration'] if x['n']]
    a.plot([x['mean_forecast'] for x in b], [x['observed'] for x in b], '-o', color=c, lw=2, ms=7, mec='white', mew=1.5, label=f"{n}  (Brier skill {S[k]['brier_skill']:+.3f})")
a.set(xlim=(0, 1), ylim=(0, 1.02), xlabel='Mean forecast probability in bin', ylabel='Observed frequency of an M ≥ 3 event')
a.legend(frameon=False, loc='upper left', labelcolor=INK); f.tight_layout(); f.savefig(H + '/sekiller/fig2_calibration.png', dpi=200); plt.close(f)

# Sekil 3: Ridgecrest hucresi
r = V['uc3']['ridge']; t = [dt.datetime.fromisoformat(x[0].replace('Z', '+00:00')) for x in r]
f, a = plt.subplots(figsize=(7, 3.5))
for i, c, n in ((1, C1, 'v1'), (2, C2, 'v2')): a.step(t, [x[i] for x in r], where='post', color=c, lw=2, label=n)
a.axhline(r[0][3], color=SUB, lw=1.5, ls=(0, (4, 3))); a.text(t[-1], r[0][3] + .02, f'base rate {r[0][3]:.3f}', color=SUB, ha='right', fontsize=8)
for s, n in (('2019-07-04T17:33:49+00:00', 'M6.4'), ('2019-07-06T03:19:53+00:00', 'M7.1')):
    x = dt.datetime.fromisoformat(s); a.axvline(x, color=INK, lw=1); a.text(x + dt.timedelta(hours=3), .2, n, color=INK, fontsize=9, fontweight='bold')
a.set(ylim=(0, 1.04), ylabel='P(M ≥ 3 in the next 7 days)'); a.xaxis.set_major_formatter(md.DateFormatter('%d Jul')); a.xaxis.set_major_locator(md.DayLocator(interval=2))
a.legend(frameon=False, loc='center right', labelcolor=INK); f.tight_layout(); f.savefig(H + '/sekiller/fig3_ridgecrest.png', dpi=200); plt.close(f)

# Sekil 1: dagitim semasi
f, a = plt.subplots(figsize=(8.6, 4.9)); a.set(xlim=(-1, 100), ylim=(0, 62)); a.axis('off')
def box(x, y, w, h, title, body, fc='white'):
    a.add_patch(FancyBboxPatch((x, y), w, h, boxstyle='round,pad=0,rounding_size=1', fc=fc, ec='#9c9c9c', lw=1))
    a.text(x + w / 2, y + h - 2.2, title, ha='center', va='top', fontsize=8, fontweight='bold', color=INK)
    a.text(x + w / 2, y + h - 6, body, ha='center', va='top', fontsize=6.7, color=SUB, linespacing=1.45)
def arr(x0, y0, x1, y1): a.annotate('', (x1, y1), (x0, y0), arrowprops=dict(arrowstyle='-|>', color=INK, lw=1.2, shrinkA=0, shrinkB=0))
a.add_patch(FancyBboxPatch((21, 1), 78, 60, boxstyle='round,pad=0,rounding_size=1.2', fc='#f7f7f7', ec=GRID, lw=1)); a.text(23, 58.6, 'Docker Compose network (one host)', fontsize=7.5, color=SUB, va='center')
box(0, 33, 18, 18, 'Producers (host)', 'waveform_producer\ncatalog_producer\nminiSEED from\ns3://scedc-pds')
box(25, 24, 20, 30, 'kafka 4.1 (KRaft)', 'seis.waveform.chunks\n12 partitions\n\nseis.triggers\n12 partitions\n\nseis.catalog.feed\n1 partition')
box(53, 24, 21, 30, 'spark 4.0.1', 'uc1_job: triggers,\nstation health\nuc2_job: candidates,\nmatching, UC4\nuc3_job: profiles,\nforecasts\n\nRocksDB state, MLlib')
box(81, 34, 17, 20, 'HDFS 3.4.1', 'namenode, datanode\n\n/seismic/live\n(Avro)\n/seismic/bounded\n(Parquet)')
box(53, 4, 21, 13, 'hiveserver2 4.0.1', 'external tables\nBeeline, port 10000')
box(81, 4, 17, 13, 'metastore', 'Hive 4.0.1\nThrift 9083')
arr(18, 42, 25, 42); arr(45, 43, 53, 43); arr(53, 34, 45, 34); arr(74, 46, 81, 46); arr(74, 10.5, 81, 10.5); arr(89, 34, 72, 17)
a.text(49, 44.2, 'read', ha='center', fontsize=6.8, color=SUB); a.text(49, 35.2, 'triggers', ha='center', fontsize=6.8, color=SUB); a.text(77.5, 47.2, 'files,', ha='center', fontsize=6.8, color=SUB); a.text(77.5, 43, 'check-\npoints', ha='center', fontsize=6.8, color=SUB, va='center'); a.text(82.5, 24.5, 'scan', fontsize=6.8, color=SUB)
f.savefig(H + '/sekiller/fig1_deployment.png', dpi=200, bbox_inches='tight'); plt.close(f)
