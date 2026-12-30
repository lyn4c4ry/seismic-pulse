import pandas as pd,numpy as np,datetime as dt
g={}
for k in ('live','bounded'):
    t=pd.read_pickle(f'cache/{k}_triggers_avro.pkl')[['trigger_id','kind','emitted_wall_ms']]; t['k']=t.trigger_id+t.kind
    g[k]={frozenset(x) for x in t.groupby('emitted_wall_ms').k.apply(list)}
    print(k,'emit gruplari',len(g[k]))
print('ortak grup',len(g['live']&g['bounded']))
h=pd.read_pickle('cache/live_station_health_avro.pkl'); print('mean_delay_ms',h.mean_delay_ms.describe().round(0).to_dict())
for w in (1797760445090,1798542142945): print('uretici basi',dt.datetime.fromtimestamp(w/1000,dt.timezone.utc))
