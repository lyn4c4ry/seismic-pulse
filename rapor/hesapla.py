"""Rapordaki sayilari HDFS export'undan hesaplar -> veri.json
Kullanim: python hesapla.py <export_klasoru> [kod_deposu]
"""
import bisect, collections, csv, datetime as dt, glob, json, math, os, re, sys
import fastavro, numpy as np, pandas as pd, pyarrow.parquet as pq

EXP = sys.argv[1]
REPO = sys.argv[2] if len(sys.argv) > 2 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'veri.json')
sys.dont_write_bytecode = True
sys.path.insert(0, REPO + '/seismohelpers/python')
from seismohelpers import distance_km
V = {}
ms = lambda s: int(dt.datetime.fromisoformat(s.replace('Z', '+00:00')).timestamp() * 1000)
iso = lambda m: dt.datetime.fromtimestamp(m / 1000, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'


def load(layer, table, run, cols=None):
    fs = [f for f in glob.glob(f'{EXP}/{layer}/{table}/**/*', recursive=True)
          if re.match(rf'part-{re.escape(run)}-(b\d+|compact)-\d+\.', os.path.basename(f))]
    fs.sort(key=lambda f: (os.path.basename(f).rsplit('-', 2)[1], f))
    out = []
    for f in fs:
        if f.endswith('.avro'):
            with open(f, 'rb') as h:
                d = pd.DataFrame(list(fastavro.reader(h)))
        else:
            d = pq.ParquetFile(f).read().to_pandas()
        for p in f.split('/'):
            if '=' in p:
                k, v = p.split('=', 1); d[k] = v
        d['_b'] = os.path.basename(f).rsplit('-', 2)[1]; d['_sz'] = 0
        out.append(d)
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def size(layer, table, run):
    fs = [f for f in glob.glob(f'{EXP}/{layer}/{table}/**/*', recursive=True)
          if re.match(rf'part-{re.escape(run)}-(b\d+|compact)-\d+\.', os.path.basename(f))]
    return {'files': len(fs), 'bytes': sum(map(os.path.getsize, fs))}


last = lambda c: c.groupby('candidate_id').tail(1).set_index('candidate_id')
q = lambda s: {'median': float(s.quantile(.5)), 'p95': float(s.quantile(.95))}

# ---------- katalog
cat = pd.read_csv(REPO + '/data/catalog_feed.csv', dtype={'event_id': str}, low_memory=False)
cat = cat[cat.is_slot_tick.astype(str).str.lower() != 'true'].copy()
cat['o'] = pd.to_datetime(cat.origin_time, utc=True, format='ISO8601').astype('int64') // 10**6
cat['a'] = pd.to_datetime(cat.available_at, utc=True, format='ISO8601').astype('int64') // 10**6
if cat['o'].max() < 10**11: cat['o'] *= 1000; cat['a'] *= 1000   # pandas birim farki
cat['version'] = cat.version.astype(int); cat['magnitude'] = cat.magnitude.astype(float)
fin = cat.sort_values(['event_id', 'version']).groupby('event_id').tail(1).set_index('event_id')
first = cat.sort_values(['event_id', 'version']).groupby('event_id').head(1).set_index('event_id')
W0, W1 = ms('2019-07-04T00:00:00Z'), ms('2019-07-18T00:00:00Z')
w = first[(first.o >= W0) & (first.o < W1)]
V['catalog'] = {'events_window': len(w), 'first_delay_s_median': float(((w.a - w.o) / 1000).median()),
                'final_delay_s_median': float(((fin.loc[w.index].a - fin.loc[w.index].o) / 1000).median()),
                'first_later_24h': int((w.a - w.o > 86400000).sum())}

# ---------- UC1
L, B = 'exp1_14d_live', 'exp1_14d_bounded'
h = load('live', 'station_health_avro', L); t = load('live', 'triggers_avro', L)
V['uc1'] = {'on': int((t.kind == 'TRIGGER_ON').sum()), 'off': int((t.kind == 'TRIGGER_OFF').sum()),
            'health_rows': len(h), 'chunks': int(h.chunks.sum()), 'dup': int(h.duplicates.sum()),
            'late': int(h.chunks_too_late.sum()), 'gap_s': round(float(h.gap_seconds.sum()), 2),
            'stations': int(h.seed_id.nunique()), 'batches': int(t._b.nunique()),
            'wall': [iso(int(t.emitted_wall_ms.min())), iso(int(t.emitted_wall_ms.max()))],
            'gap_top': h.groupby('seed_id').gap_seconds.sum().sort_values(ascending=False).head(6).round(1).to_dict(),
            'on_by_day': t[t.kind == 'TRIGGER_ON'].groupby('dt').size().to_dict()}
m = pd.read_csv(REPO + '/data/manifest.csv')
V['uc1']['manifest_gap_s'] = round(float(m[[c for c in m.columns if 'gap' in c.lower() and m[c].dtype != object][0]].sum()), 2)

# ---------- UC2
c = load('live', 'candidates_avro', L); lc = last(c)
U = V['uc2'] = {'rows': len(c), 'candidates': len(lc), 'final': lc.state.value_counts().to_dict(), 'batches': int(c._b.nunique())}
mt = lc[lc.catalog_event_id.notna()]
U['matched_final'] = len(mt); U['distinct_events'] = int(mt.catalog_event_id.nunique())
fd = (mt.catalog_event_id.map(first.a) - mt.first_trigger_event_ms) / 1000
U['time_to_first_pub_s'] = q(fd)
H0, H1 = ms('2019-07-06T03:00:00Z'), ms('2019-07-06T04:00:00Z')
b = load('bounded', 'candidates_avro', B); lb = last(b)
hh = lc[(lc.first_trigger_event_ms >= H0) & (lc.first_trigger_event_ms < H1)]
hb = lb[(lb.first_trigger_event_ms >= H0) & (lb.first_trigger_event_ms < H1)]
ck = ['state', 'first_trigger_event_ms', 'catalog_event_id', 'catalog_version']
same = lambda x, y: (x.index.sort_values().equals(y.index.sort_values()) and
                     x.sort_index()[ck].fillna(-1).astype(str).equals(y.sort_index()[ck].fillna(-1).astype(str)) and
                     (x.sort_index().stations.map(list).tolist() == y.sort_index().stations.map(list).tolist()))
U['busy'] = {'candidates': len(hh), 'matched': int(hh.catalog_event_id.notna().sum()),
             'distinct': int(hh.catalog_event_id.nunique()), 'states': hh.state.value_counts().to_dict(),
             'identical_bounded': bool(same(hh, hb))}
seq = c.groupby('candidate_id').state.agg(list)
um = [i for i, s in seq.items() if 'UNMATCHED' in s and 'MATCHED' in s[s.index('UNMATCHED'):]]
U['late_match_count'] = len(um)
genuine = [i for i in um if lc.catalog_event_id.get(i) in first.index and lc.state[i] in ('MATCHED', 'REVISED')
           and first.a[lc.catalog_event_id[i]] - first.o[lc.catalog_event_id[i]] > 86400000]
U['late_match_genuine'] = len(genuine)
def story(i):
    x = c[c.candidate_id == i]
    r = {'first_trigger': iso(int(x.first_trigger_event_ms.iloc[0])),
         'rows': [[a, None if e is None or e != e else e, None if v is None or v != v else int(v), len(s)] for a, e, v, s in
                  zip(x.state, x.catalog_event_id, x.catalog_version, x.stations)]}
    e = lc.catalog_event_id.get(i)
    if e in first.index:
        r['event'] = {'id': e, 'origin': iso(int(first.o[e])), 'pub': [[int(v), iso(int(a)), float(g)] for v, a, g in
                      cat[cat.event_id == e].sort_values('version')[['version', 'a', 'magnitude']].itertuples(index=False)]}
    return r
U['ex'] = {i: story(i) for i in ('cand_020cad66873d9e4d', 'cand_1f8d8ae87a497eab', 'cand_aedcf5fd83b127ce') if i in lc.index}

# ---------- Deney 1
tb = load('bounded', 'triggers_avro', B); hb2 = load('bounded', 'station_health_avro', B)
p = load('live', 'predictions_avro', L); pb = load('bounded', 'predictions_avro', B)
def diff(x, y, key, val):
    x, y = x[key + val].copy(), y[key + val].copy()
    z = x.merge(y, on=key, how='outer', indicator=True, suffixes=('_l', '_b'))
    n = 0
    bo = z[z._merge == 'both']
    for v in val:
        l, r = bo[v + '_l'], bo[v + '_b']
        n += int((~((l == r) | (l.isna() & r.isna()))).sum())
    return {'live': len(x), 'bounded': len(y), 'dup_keys_live': int(x.duplicated(key).sum()), 'only_live': int((z._merge == 'left_only').sum()),
            'only_bounded': int((z._merge == 'right_only').sum()), 'value_diffs': n}
R = V['exp1'] = {}
R['triggers'] = diff(t, tb, ['trigger_id', 'kind'], ['seed_id', 'trigger_event_ms', 'peak_ratio'])
R['health'] = diff(h, hb2, ['seed_id', 'minute_event_ms'], ['chunks', 'duplicates', 'chunks_too_late', 'gap_seconds'])
R['final_candidates'] = diff(lc.reset_index(), lb.reset_index(), ['candidate_id'], ck)
R['matches'] = diff(mt.reset_index(), lb[lb.catalog_event_id.notna()].reset_index(), ['candidate_id', 'catalog_event_id'], ['catalog_version'])
for mn in ('eew_magnitude', 'forecast_m3_7d'):
    R[mn] = diff(p[p.model_name == mn], pb[pb.model_name == mn], ['model_version', 'entity_id', 'event_ms'], ['prediction', 'alerted', 'is_warmup'])
pr = pd.concat([pq.ParquetFile(f).read().to_pandas() for f in glob.glob(f'{EXP}/bounded/region_profiles_pq/**/part-exp1_14d_*.parquet', recursive=True)])
ft = ['n_1d', 'n_7d', 'n_30d', 'n_m3_30d', 'max_mag_7d', 'hours_since_m3', 'rate_ratio_7d', 'fault_km']
R['profiles'] = diff(pr[pr.run_id == L], pr[pr.run_id == B], ['region_cell', 'slot_start'], ft)
V['wall'] = {k: [iso(int(x.emitted_wall_ms.min())), iso(int(x.emitted_wall_ms.max())), int(x._b.nunique())] for k, x in
             (('live_uc1', t), ('live_uc4', p[p.model_name == 'eew_magnitude']), ('live_uc3', p[p.model_name != 'eew_magnitude']),
              ('bounded_uc1', tb), ('bounded_uc4', pb[pb.model_name == 'eew_magnitude']), ('bounded_uc3', pb[pb.model_name != 'eew_magnitude']))}

# ---------- UC3
X = V['uc3'] = {}
pl = pr[pr.run_id == L].copy(); pl['s'] = pd.to_datetime(pl.slot_start, utc=True)
s0 = pl[pl.s == '2019-07-04T00:00:00Z'].set_index('region_cell')
X['three'] = {k: {f: float(s0.loc[k, f]) for f in ft} for k in ('34.0_-118.0', '33.5_-117.0', '36.0_-118.0')}
def cell(la, lo):
    if not (32 <= la < 37 and -121 <= lo < -114): return None
    return f'{32 + ((la - 32) // .5) * .5:.1f}_{-121 + ((lo + 121) // .5) * .5:.1f}'
v0 = cat[cat.a <= W0].sort_values(['event_id', 'version']).groupby('event_id').tail(1)
v0 = v0[(v0.o > W0 - 30 * 86400000) & (v0.o <= W0) & (v0.magnitude >= 1.5)]
ic = collections.Counter(cell(a, o) for a, o in zip(v0.lat.astype(float), v0.lon.astype(float)))
X['three_independent_n30d'] = {k: ic[k] for k in X['three']}
X['all140_equal'] = bool(all(ic[k] == int(s0.n_30d[k]) for k in s0.index))
f3 = p[p.model_name == 'forecast_m3_7d']; rc = f3[f3.entity_id.str.contains('35.5_-118.0', regex=False)]
X['entity_example'] = rc.entity_id.iloc[0]
rp = pl[pl.region_cell == '35.5_-118.0'].sort_values('s')
pv = rc.pivot_table(index='event_ms', columns='model_version', values='prediction')
bv = rc.drop_duplicates('event_ms').set_index('event_ms').baseline
X['ridge'] = []
for _, r in rp.iterrows():
    e = int(r.s.timestamp() * 1000)
    if W0 <= e < W1 and e in pv.index:
        X['ridge'].append([iso(e), float(pv.v1[e]), float(pv.v2[e]), float(bv[e])] + [float(r[f]) for f in ft])
X['warm'] = int(f3.is_warmup.sum()); X['live'] = int((~f3.is_warmup.astype(bool)).sum())

# ---------- UC4
Y = V['uc4'] = {}
e4 = p[p.model_name == 'eew_magnitude'].copy()
e4['ev'] = e4.entity_id.map(lc.catalog_event_id); e4['st'] = e4.entity_id.map(lc.state); e4['mag'] = e4.ev.map(fin.magnitude)
for v, g in e4.groupby('model_version'):
    e = g.prediction - g.mag; mm = g.mag.notna()
    band = pd.cut(g.mag, [-3, 1.5, 2.5, 3, 4, 5, 9], right=False)
    Y[v] = {'n': len(g), 'matched': int(mm.sum()), 'mae': float(e.abs().mean()),
            'const_mae': float((g.mag - g.mag.median()).abs().mean()), 'median_mag': float(g.mag.median()),
            'below25': float((g.mag[mm] < 2.5).mean()), 'mae25': float(e[g.mag >= 2.5].abs().mean()), 'n25': int((g.mag >= 2.5).sum()),
            'const_mae25': float((g.mag[g.mag >= 2.5] - g.mag[g.mag >= 2.5].median()).abs().mean()),
            'alerts': int(g.alerted.sum()), 'fa_discarded': int((g.alerted & (g.st == 'DISCARDED')).sum()),
            'fa_nomatch': int((g.alerted & g.mag.isna() & (g.st != 'DISCARDED')).sum()), 'fa_small': int((g.alerted & (g.mag < 4)).sum()),
            'bands': [[str(k), int(len(x)), float(e[x.index].mean()), float(e[x.index].abs().mean())] for k, x in g.groupby(band, observed=True)]}
big = fin[(fin.o >= W0) & (fin.o < W1) & (fin.magnitude >= 4)]
Y['m4_events'] = len(big); Y['m4_no_candidate'] = len(set(big.index) - set(lc.catalog_event_id.dropna()))
OFF = {'exp5b_m64_s1': 235615625391, 'exp5b_m71_s1': 235497998583}
MAIN = {'exp5b_m64_s1': '38443183', 'exp5b_m71_s1': '38457511'}
Y['rt'] = {}
for r, o in OFF.items():
    tr = load('live', 'triggers_avro', r); tr = tr[tr.kind == 'TRIGGER_ON']; cc = load('live', 'candidates_avro', r); lr = last(cc)
    pp = load('live', 'predictions_avro', r); p1 = pp[pp.model_version == 'v1']
    by = {s: np.sort(g.trigger_event_ms.values) for s, g in tr.groupby('seed_id')}; rows = []
    pre = cc[cc.state == 'PRELIMINARY'].set_index('candidate_id')
    for _, x in p1.iterrows():
        z = pre.loc[x.entity_id]; tt = [int(by[s][bisect.bisect_left(by[s], z.first_trigger_event_ms)]) for s in z.stations[:3]]
        we = max(tt) + 3000
        rows.append((x.emitted_wall_ms - o - we, x.third_chunk_arrival_wall_ms - o - we, x.ready_wall_ms - x.third_chunk_arrival_wall_ms,
                     x.emitted_wall_ms - x.ready_wall_ms, x.emitted_wall_ms - x.third_chunk_arrival_wall_ms))
    d = pd.DataFrame(rows, columns=['window_to_alert', 'window_to_arrival', 'arrival_to_ready', 'scoring', 'e2e'])
    mc = lr[lr.catalog_event_id == MAIN[r]]; mp = pp[pp.entity_id.isin(mc.index)]
    Y['rt'][r] = {'n': len(d), **{k: q(d[k]) for k in d}, 'uc2_batches': int(cc._b.nunique()), 'uc1_batches': int(tr._b.nunique()),
                  'main': [[x.entity_id, x.model_version, float(x.prediction), bool(x.alerted), (x.emitted_wall_ms - o - int(fin.o[MAIN[r]])) / 1000]
                           for x in mp.itertuples()]}

# ---------- Deney 2, 3, 4
def summ(layer, r):
    a, b_, c_, d_ = (load(layer, z, r) for z in ('triggers_avro', 'station_health_avro', 'candidates_avro', 'predictions_avro'))
    o = {'on': int((a.kind == 'TRIGGER_ON').sum()) if len(a) else None}
    if len(b_): o.update(chunks=int(b_.chunks.sum()), late=int(b_.chunks_too_late.sum()), gap_s=round(float(b_.gap_seconds.sum()), 1), dup=int(b_.duplicates.sum()))
    if len(c_):
        z = last(c_); o.update(cand=len(z), rows=len(c_), matched=int(z.catalog_event_id.notna().sum()), states=z.state.value_counts().to_dict(), uc2_batches=int(c_._b.nunique()))
    if len(d_): o.update(pred=len(d_), alerts=d_[d_.alerted.astype(bool)].groupby('model_version').size().to_dict())
    return o
runs = collections.defaultdict(set)
for f in glob.glob(EXP + '/*/*/**/part-*', recursive=True):
    g = re.match(r'part-(.+)-(b\d+|compact)-\d+\.', os.path.basename(f))
    if g: runs[g.group(1)].add(f[len(EXP):].strip('/').split('/')[0] + '/' + f[len(EXP):].strip('/').split('/')[1])
V['runs'] = {k: sorted(v) for k, v in sorted(runs.items())}
V['summ'] = {}
for r in runs:
    if re.match(r'exp[2345]b?_', r) and not r.endswith('_uc3') and '14d' not in r:
        V['summ'][r] = summ('live' if any(x.startswith('live') for x in runs[r]) else 'bounded', r)
V['uc3runs'] = {}
for r in runs:
    if r.endswith('_uc3'):
        d_ = load('live', 'predictions_avro', r)
        if len(d_): V['uc3runs'][r] = {'pred': len(d_), 'slots': int(d_.event_ms.nunique()), 'wall': iso(int(d_.emitted_wall_ms.max()))}
if 'exp4_m71_clean' in runs:
    A = last(load('live', 'candidates_avro', 'exp4_m71_clean'))
    V['exp4'] = {}
    for r in [x for x in runs if x.startswith('exp4_m71_ft') and not x.endswith('_uc3')] + ['exp5b_m71_s1']:
        Bx = last(load('live', 'candidates_avro', r)); ids = A.index.intersection(Bx.index)
        dd = [i for i in ids if any(str(A.at[i, k]) != str(Bx.at[i, k]) for k in ck) or list(A.at[i, 'stations']) != list(Bx.at[i, 'stations'])]
        wt = np.sort(load('live', 'triggers_avro', r).emitted_wall_ms.unique())
        V['exp4'][r] = {'common': len(ids), 'only_clean': len(A) - len(ids), 'only_other': len(Bx) - len(ids),
                        'final_diff': [[i, A.at[i, 'state'], A.at[i, 'catalog_version'], len(A.at[i, 'stations']), Bx.at[i, 'state'], Bx.at[i, 'catalog_version'], len(Bx.at[i, 'stations'])] for i in dd][:12],
                        'n_final_diff': len(dd), 'max_output_gap_s': float(np.diff(wt).max() / 1000)}

# ---------- boyutlar
V['size'] = {tb_: {'avro': size('live', tb_, L), 'parquet': size('bounded', tb_, B)} for tb_ in ('triggers_avro', 'station_health_avro', 'candidates_avro', 'predictions_avro')}
json.dump(V, open(OUT, 'w'), indent=1, default=lambda x: x.item() if hasattr(x, 'item') else str(x))
print('yazildi', OUT)
