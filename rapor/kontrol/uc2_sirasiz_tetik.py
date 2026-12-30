import sys,csv,time,numpy as np,pandas as pd,collections
sys.dont_write_bytecode=True
import os; R=os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))+'/'; sys.path[:0]=[R+'src',R+'seismohelpers/python']
from uc2_core import Uc2AssociatorEngine
from datetime import datetime
iso=lambda s:int(datetime.fromisoformat(s.replace('Z','+00:00')).timestamp()*1000)
sta={r['seed_id']:(float(r['lat']),float(r['lon'])) for r in csv.DictReader(open(R+'data/stations.csv'))}
cat=[]
for r in csv.DictReader(open(R+'data/catalog_feed.csv')):
    if r['is_slot_tick']=='true' or r['available_at']<'2019-07-01': continue
    cat.append(dict(event_id=r['event_id'],version=int(r['version']),available_at_ms=iso(r['available_at']),origin_ms=iso(r['origin_time']),lat=float(r['lat']),lon=float(r['lon']),magnitude=float(r['magnitude'])))
T=pd.read_pickle(sys.argv[2]);T=T[T.kind=='TRIGGER_ON'].sort_values('emitted_wall_ms')
T['mb']=np.concatenate([[0],np.cumsum(np.diff(T.emitted_wall_ms.values)>1500)])
lo,hi=iso('2019-07-04T00:00:00Z'),iso(sys.argv[1] if len(sys.argv)>1 else '2019-07-18T00:00:00Z')
T=T[T.trigger_event_ms<hi]
def run(batches):
    e=Uc2AssociatorEngine(sta); rows=[]
    for tr,ct in batches:
        inc=[(t,0,i,('t',dict(trigger_id=tid,seed_id=s,trigger_event_ms=t))) for i,(t,s,tid) in enumerate(tr)]+[(c['available_at_ms'],2,i,('c',c)) for i,c in enumerate(ct)]
        inc.sort(key=lambda x:x[:3])
        for _,_,_,(k,o) in inc: rows+= e.process_trigger(o) if k=='t' else e.process_publication(o)
    return e,rows
def summ(rows):
    last={}
    for r in rows: last[r['candidate_id']]=r
    return last,collections.Counter(r['state'] for r in last.values())
L=lambda d:list(zip(d.trigger_event_ms,d.seed_id,d.trigger_id))
if __name__=='__main__':
    t0=time.time()
    e,rows=run([(L(T.sort_values(['trigger_event_ms','seed_id'])),cat)]); ref,c=summ(rows); print('single sorted batch',len(ref),c,len(rows),round(time.time()-t0))
    C=pd.read_pickle(sys.argv[3]); C=C[C.first_trigger_event_ms<hi]; print('export cands',C.candidate_id.nunique(),'common',len(set(C.candidate_id)&set(ref)))
    gs=[L(g) for _,g in T.groupby('mb')]
    def rep(n,rows):
        l,c=summ(rows); com=set(l)&set(ref); print(n,len(l),dict(c),'common ids',len(com),'same final',sum((l[i]['state'],l[i]['catalog_event_id'],l[i]['stations'])==(ref[i]['state'],ref[i]['catalog_event_id'],ref[i]['stations']) for i in com))
    e,r=run([(g,[]) for g in gs]+[([],cat)]); rep('A) UC1 real batch order, catalog last',r)
    e,r=run([([],cat)]+[(g,[]) for g in gs]); rep('B) catalog first (speed max race), UC1 batch order',r)
    s=L(T.sort_values(['trigger_event_ms','seed_id'])); e,r=run([([],cat)]+[(s,[])]); rep('C) catalog first, triggers sorted',r)
