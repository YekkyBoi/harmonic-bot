"""Momentum-3 seçim araştırması (tekrar üretilebilirlik için).
22 aday kural yalnızca 2022-07-20 → 2024-12-31 verisiyle Sharpe'a göre sıralandı; en iyisi seçildi.
2025-01-01 → 2026-12-15 seçimde kullanılmadı. Kısa (short) bacaklar için günlük %0,03 fonlama varsayıldı.
Kullanım: python research/select_xsmom.py <v2data klasörü>
"""
import sys,math,json,os
SYMS="BTC ETH XRP ZEC SOL NEAR LTC XLM TAO ALGO SUI ENA PEPE DOGE ADA LINK TRX STRK AVAX ARB AAVE DOT UNI HBAR ICP ZRO BNB BCH INJ ATOM".split()
D=sys.argv[1] if len(sys.argv)>1 else "v2data"
def daily():
    out={}
    for s in SYMS:
        rows={}
        for i in range(11):
            p=f"{D}/{s}.{i}"
            if os.path.exists(p):
                for t,o,c in json.load(open(p)): rows[t]=(o,c)
        # daily close = close of bar starting 20:00 UTC; daily open = open of 00:00 bar
        d={}
        for t,(o,c) in rows.items():
            if t%86400==0: d.setdefault(t,{})['o']=o
            if t%86400==72000: d.setdefault(t-72000,{})['c']=c
        out[s]={k:v for k,v in d.items() if 'o' in v and 'c' in v}
    return out
from datetime import datetime,timezone
ts=lambda y:int(datetime.fromisoformat(y).replace(tzinfo=timezone.utc).timestamp())
D=daily()
days=sorted(set().union(*[set(v) for v in D.values()]))
C={s:[D[s].get(t,{}).get('c') for t in days] for s in SYMS}
FUND=0.0003  # short leg daily funding paid (assumed)
def sma(x,i,n):
    w=x[i-n+1:i+1]
    return None if len(w)<n or any(v is None for v in w) else sum(w)/n
def ret(s,i,L):
    a,b=C[s][i-L] if i-L>=0 else None,C[s][i]
    return None if a is None or b is None else b/a-1
def targets(cfg,i):
    k=cfg['k']
    if k in('A','B'):
        m=sma(C['BTC'],i,cfg['n']);p=C['BTC'][i]
        if m is None:return {}
        return {'BTC':1.0} if p>m else ({'BTC':-1.0} if k=='B' else {})
    if k in('C','D'):
        sig={}
        for s in SYMS:
            m=sma(C[s],i,cfg['n'])
            if m is None:continue
            sig[s]=1 if C[s][i]>m else -1
        if not sig:return {}
        n=len(sig)
        return {s:v/n for s,v in sig.items() if v>0 or k=='D'}
    if k=='E':
        r={s:ret(s,i,cfg['L']) for s in SYMS};r={s:v for s,v in r.items() if v is not None and sma(C[s],i,cfg['L']) is not None}
        if len(r)<2*cfg['K']:return {}
        o=sorted(r,key=lambda s:-r[s]);K=cfg['K']
        if cfg['v']=='LS':
            w={s:0.5/K for s in o[:K]};w.update({s:-0.5/K for s in o[-K:]});return w
        m=sma(C['BTC'],i,50)
        if m is None or C['BTC'][i]<=m:return {}
        return {s:1/K for s in o[:K]}
def run(cfg,start,end,cost=0.002):
    i0=days.index(ts(start));i1=days.index(ts(end))
    eq=1.0;pos={};curve=[];turn=0;reb=cfg.get('reb',7)
    for i in range(i0,i1):
        if (i-i0)%reb==0:
            tg=targets(cfg,i)
            # current weights
            tv=sum(abs(v) for v in pos.values())
            for s in set(tg)|set(pos):
                d=abs(tg.get(s,0)-pos.get(s,0));turn+=d;eq*=1-cost*d
            pos=dict(tg)
        # next-day return
        g=0;npos={}
        for s,w in pos.items():
            a,b=C[s][i],C[s][i+1]
            r=0 if a is None or b is None else b/a-1
            g+=w*r - (FUND if w<0 else 0)*abs(w)
            npos[s]=w*(1+r)
        eq*=1+g
        tot=1+g
        pos={s:v/tot for s,v in npos.items()} if tot>0 else {}
        curve.append(eq)
    rets=[curve[0]-1]+[curve[j]/curve[j-1]-1 for j in range(1,len(curve))]
    mu=sum(rets)/len(rets);sd=math.sqrt(sum((r-mu)**2 for r in rets)/(len(rets)-1))
    pk=1;dd=0
    for v in curve:pk=max(pk,v);dd=max(dd,1-v/pk)
    return {'ret':eq-1,'sharpe':mu/sd*math.sqrt(365) if sd else 0,'dd':dd,'turn':turn,'curve':curve,'rets':rets}
GRID=[{'k':'A','n':n,'reb':1} for n in(20,50,100,200)]+[{'k':'B','n':n,'reb':1} for n in(20,50,100,200)]+\
     [{'k':k,'n':n} for k in('C','D') for n in(20,50,100)]+[{'k':'E','K':K,'L':L,'v':v} for K in(3,5) for L in(14,28) for v in('LO','LS')]
if __name__=='__main__':
    TR=('2022-07-20','2024-12-31');TE=('2025-01-01','2026-12-15')
    res=[]
    for g in GRID:
        a=run(g,*TR);res.append((g,a))
    res.sort(key=lambda x:-x[1]['sharpe'])
    for g,a in res: print('TRAIN',json.dumps(g),f"ret {a['ret']*100:7.1f}% sharpe {a['sharpe']:5.2f} dd {a['dd']*100:5.1f}%")
    pass
    print('CHOSEN',res[0][0])
