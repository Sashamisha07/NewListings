import glob, time, json, sys, math, random
import numpy as np, pandas as pd, requests
POST='--post' in sys.argv
D='/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad/step1/'
OUT='/home/user/newlistings/data/step2/crosscheck_10_pools.csv'
SEED=42
ZORA='0x0469a4bd3724dc86c9542f4694c976da13c450c0'
USDC='0x833589fcd6edb6e08f4c7c32d4f71b54bda02913'
def post():
    df=pd.read_csv(OUT)
    df=df[[c for c in df.columns if not c.startswith(('dr','verdict'))]]
    for i,r in df.iterrows():
        ds=json.loads(r.days)
        for k,d in enumerate(ds,1):
            df.loc[i,f'day{k}']=d['day']; df.loc[i,f'day{k}_ours_usd']=d['our']; df.loc[i,f'day{k}_gt_usd']=d['gt']; df.loc[i,f'day{k}_ratio']=d['ratio']
        ratios=[d['ratio'] for d in ds]
        bad=[]
        if abs(r.created_diff_s)>60: bad.append('created')
        if abs(r.price_ratio_hour-1)>0.05: bad.append('price_hour')
        if any(abs(x-1)>0.05 for x in ratios): bad.append('volume')
        df.loc[i,'verdict']='OK' if not bad else 'DISCREPANCY: '+','.join(bad)
    df.to_csv(OUT,index=False); print(df[['group','created_diff_s','price_ratio_hour','price_ratio_now','day1_ratio','day2_ratio','day3_ratio','verdict']].to_string())
    sys.exit()
if POST: post()
pools=pd.read_parquet(D+'pools.parquet')
files=sorted(glob.glob(D+'swaps/*.parquet'))
cols=['pool_id','timestamp','sender','amount0_f','amount1_f','sqrtPriceX96','tx_hash','block_number','log_index']
sw=pd.concat([pd.read_parquet(f,columns=cols) for f in files],ignore_index=True)
cnt=sw.pool_id.value_counts()
elig=pools[pools.pool_id.isin(cnt[cnt>=50].index)].drop_duplicates('pool_id')
rng=random.Random(SEED)
picked=[]
for g in ['no_hook','clanker_v41','doppler_bdf9','zora_0469']:
    ids=sorted(elig[elig.group==g].pool_id)
    picked+=rng.sample(ids,2)
rest=sorted(set(elig.pool_id)-set(picked))
picked+=rng.sample(rest,2)
print('seed',SEED); print('eligible',len(elig)); [print(p) for p in picked]
eth=pd.read_csv('/home/user/newlistings/data/step1/eth_usd_hourly.csv').set_index('hour').eth_usd
S=requests.Session()
def get(url):
    for i in range(6):
        r=S.get(url,timeout=30,headers={'accept':'application/json;version=20230302'})
        if r.status_code==429: time.sleep(10*(i+1)); continue
        time.sleep(2.5)
        return r
    return r
def ethusd(ts):
    h=(np.asarray(ts)//3600)*3600
    return eth.reindex(h).ffill().bfill().values
rows=[]
for pid in picked:
    p=pools[pools.pool_id==pid].iloc[0]
    s=sw[sw.pool_id==pid].sort_values(['block_number','log_index']).copy()
    q=p.quote; c0,c1=p.currency0.lower(),p.currency1.lower()
    qdec=6 if q=='USDC' else 18
    quote_is0 = (q=='USDC' and c0==USDC) or (q!='USDC' and c0 in ('0x0000000000000000000000000000000000000000','0x4200000000000000000000000000000000000006'))
    d0,d1=int(p.decimals0),int(p.decimals1)
    sq=s.sqrtPriceX96.astype(object).map(lambda x: float(int(x)))/2**96
    praw=sq**2*10**(d0-d1)
    s['price_q']=1/praw if quote_is0 else praw
    s['qamt']=(s.amount0_f if quote_is0 else s.amount1_f).abs()/10**qdec
    s['usdmul']=1.0 if q=='USDC' else ethusd(s.timestamp)
    s['price_usd']=s.price_q*s.usdmul; s['vol_usd']=s.qamt*s.usdmul
    s['day']=(s.timestamp//86400)*86400; s['hour']=(s.timestamp//3600)*3600
    if p.group=='zora_0469': s['internal']=s.sender.str.lower()==ZORA
    else: s['internal']=False
    last=s.iloc[-1]
    r=dict(pool_id=pid,group=p.group,quote=q,n_swaps=len(s),our_created=int(p.timestamp),our_last_swap=int(last.timestamp),
           our_last_price_usd=last.price_usd,n_internal=int(s.internal.sum()))
    g=get(f'https://api.geckoterminal.com/api/v2/networks/base/pools/{pid}')
    r['gt_status']=g.status_code
    src='gt'
    if g.status_code==200:
        a=g.json()['data']; at=a['attributes']; rel=a['relationships']
        r['gt_created']=int(pd.Timestamp(at['pool_created_at']).timestamp()) if at.get('pool_created_at') else None
        base=rel['base_token']['data']['id'].split('_')[-1].lower()
        ours_tok=c1 if quote_is0==False and False else (c1 if quote_is0 else c0)
        # our token is the non-quote currency
        tokaddr=c1 if quote_is0 else c0
        base_is_ours = base==tokaddr
        r['gt_base_is_ours']=base_is_ours
        r['gt_price_usd_now']=float(at['base_token_price_usd'] if base_is_ours else at['quote_token_price_usd'])
        r['gt_vol24']=float(at['volume_usd']['h24'])
        tokparam='base' if base_is_ours else 'quote'
        # daily
        d=get(f'https://api.geckoterminal.com/api/v2/networks/base/pools/{pid}/ohlcv/day?limit=40&token={tokparam}')
        dl=d.json()['data']['attributes']['ohlcv_list'] if d.status_code==200 else []
        gtd={x[0]:x for x in dl}
        hh=get(f'https://api.geckoterminal.com/api/v2/networks/base/pools/{pid}/ohlcv/hour?limit=100&token={tokparam}&before_timestamp={int(last.hour)+3600}')
        hl=hh.json()['data']['attributes']['ohlcv_list'] if hh.status_code==200 else []
        gth={x[0]:x for x in hl}
        r['gt_hour_close']=gth[int(last.hour)][4] if int(last.hour) in gth else None
        hs=s[s.hour==last.hour]; r['our_hour_close_usd']=hs.iloc[-1].price_usd  # last swap in the hour
        # compare days: top 3 by our volume which GT has
        dv=s.groupby('day').agg(v=('vol_usd','sum'),vx=('vol_usd',lambda x: x[~s.loc[x.index,'internal']].sum()),n=('vol_usd','size')).sort_values('v',ascending=False)
        out=[]
        for day,row in dv.iterrows():
            if day in gtd and len(out)<3:
                gv=gtd[day][5]; out.append((int(day),row.v,row.vx,gv))
        r['days']=json.dumps([dict(day=pd.Timestamp(a_,unit='s').strftime('%Y-%m-%d'),our=b,our_ex_internal=c_,gt=e_,ratio=(b/e_ if e_ else None)) for a_,b,c_,e_ in out])
        r['gt_n_days']=len(gtd); r['gt_n_hours']=len(gth)
    else:
        src='ds'
        d=get(f'https://api.dexscreener.com/latest/dex/pairs/base/{pid}')
        r['ds_status']=d.status_code
        try:
            pr=d.json().get('pairs') or []
            if pr:
                x=pr[0]; r['gt_created']=int(x['pairCreatedAt']//1000) if x.get('pairCreatedAt') else None
                r['gt_price_usd_now']=float(x['priceUsd']); r['gt_vol24']=x['volume']['h24']
        except Exception as e: r['ds_err']=str(e)
    r['source']=src
    rows.append(r); print(json.dumps(r,default=str),flush=True)
df=pd.DataFrame(rows)
df['created_diff_s']=df.gt_created-df.our_created if 'gt_created' in df else None
df['price_ratio_now']=df.our_last_price_usd/df.gt_price_usd_now if 'gt_price_usd_now' in df else None
df['price_ratio_hour']=df.our_hour_close_usd/df.gt_hour_close if 'gt_hour_close' in df else None
df.to_csv(OUT,index=False)
