import sys; sys.path.insert(0,'denetim1')
from lib import load
import pandas as pd
a=pd.read_pickle('cache/live_triggers_avro.pkl')
for r,s,e in (('exp5b_m64_s1',1562259600000,1562263200000),('exp5b_m71_s1',1562381100000,1562384700000)):
    b=load('live','triggers_avro',r); h=load('live','station_health_avro',r)
    for warm in (60000,120000,300000):
        x=a[(a.trigger_event_ms>=s+warm)&(a.trigger_event_ms<e-60000)]; y=b[(b.trigger_event_ms>=s+warm)&(b.trigger_event_ms<e-60000)]
        X=set(zip(x.trigger_id,x.kind)); Y=set(zip(y.trigger_id,y.kind)); m=x.merge(y,on=['trigger_id','kind'])
        print(r,'ilk',warm//1000,'s haric: 14g',len(X),'1x',len(Y),'ortak',len(X&Y),'maks oran farki',(m.peak_ratio_x-m.peak_ratio_y).abs().max())
    print('  mean_delay_ms medyan',h.mean_delay_ms.median(),'UC1 emit grubu',b.emitted_wall_ms.nunique())
