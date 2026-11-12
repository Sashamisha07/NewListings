#!/usr/bin/env python3
"""Step 2 statistics for Uniswap v4 (Base) new-listing pools.  READ-ONLY analysis.

Run:  python3 -I /home/user/newlistings/scripts/step2_stats.py
Outputs: data/step2/per_pool_stats.csv, data/step2/summary_by_group.csv,
         data/step2/checks.txt (sanity prints), docs/step2_stats.md

Conventions (see docs/step2_stats.md for the full text)
 * price = quote per 1 token, from post-swap sqrtPriceX96, decimals-adjusted.
 * P0 = price after first swap with ts >= T_init+60s (hook-internal Zora swaps count for the price path).
   Windows (1h/6h/24h) are measured from the timestamp of that reference swap (t_ref), window = [t_ref, t_ref+H].
   Pools whose t_ref+H is beyond the observation end (2026-11-12 07:26 UTC) are CENSORED for that horizon and
   excluded from that horizon's stats (counted in n_censored).
 * volume / lifeless / sellability exclude swaps whose `sender` is the Zora hook.
 * Liquidity value (quote units) = 2 * (virtual quote-side reserve of in-range liquidity L):
       quote = currency1:  2 * L * sqrtP / 10^qdec        (sqrtP = sqrtPriceX96/2^96)
       quote = currency0:  2 * L / sqrtP / 10^qdec
   L timeline per pool from Initialize (L=0) + ModifyLiquidity (added if tickLower <= tick < tickUpper at that moment)
   + Swap.liquidity (post-swap, authoritative).  Time-weighted over [T_init, T_init+6h), USD via hourly ETH/USD.
"""
import glob, os, datetime
import numpy as np
import pandas as pd

D = '/tmp/claude-0/-home-user-newlistings/d7a4e132-dc28-5145-bee3-ea6b0670789e/scratchpad/step1/'
ETH_CSV = '/home/user/newlistings/data/step1/eth_usd_hourly.csv'
OUT = '/home/user/newlistings/data/step2/'
DOCS = '/home/user/newlistings/docs/step2_stats.md'
os.makedirs(OUT, exist_ok=True); os.makedirs(os.path.dirname(DOCS), exist_ok=True)

OBS_END = int(datetime.datetime(2026, 11, 12, 7, 26, tzinfo=datetime.timezone.utc).timestamp())
ZORA_HOOK = '0x0469a4bd3724dc86c9542f4694c976da13c450c0'
ZERO = '0x0000000000000000000000000000000000000000'
WETH = '0x4200000000000000000000000000000000000006'
USDC = '0x833589fcd6edb6e08f4c7c32d4f71b54bda02913'
QDEC = {ZERO: 18, WETH: 18, USDC: 6}
DYN = 8388608
HS = {'1h': 3600, '6h': 6 * 3600, '24h': 24 * 3600}
LOG = []
def say(*a):
    s = ' '.join(str(x) for x in a); print(s, flush=True); LOG.append(s)

# ------------------------------------------------------------------ pools
p = pd.read_parquet(D + 'pools.parquet').reset_index(drop=True)
p['pc'] = np.arange(len(p))
pc_of = pd.Series(p.pc.values, index=p.pool_id.values)
q0 = p.currency0.isin(QDEC.keys()); q1 = p.currency1.isin(QDEC.keys())
p['is_combo'] = q0 & q1
assert (q0 | q1).all()
p['quote_is_c0'] = q0 & ~q1
p['qaddr'] = np.where(p.quote_is_c0, p.currency0, p.currency1)
p['qdec'] = p.qaddr.map(QDEC).astype(int)
p['is_usdc'] = p.qaddr == USDC
say('pools', len(p), '| combo (both sides quote) excluded:', int(p.is_combo.sum()))
qd_data = np.where(p.quote_is_c0, p.decimals0, p.decimals1)
okq = (~p.is_combo) & ~pd.isna(qd_data)
say('quote-side decimals in pools.parquet != assumed table:', int((qd_data[okq] != p.qdec[okq]).sum()))
p['price_ok'] = (~p.is_combo) & p.decimals0.notna() & p.decimals1.notna()
nd = (~p.is_combo) & ~p.price_ok
say('non-combo pools with null decimals side (excluded from PRICE stats only):', int(nd.sum()))
for _, r in p[nd].iterrows():
    say('   null-dec pool', r.pool_id[:12], r.group, r.quote, r.decimals0, r.decimals1)
T0 = p.timestamp.values.astype(np.int64)
OBS_P = (p.timestamp + p.observed_age_hours * 3600).round().astype(np.int64)
say('observation end implied by pools (min,max):', OBS_P.min(), OBS_P.max(), '| nominal 07:26 =', OBS_END, '| used = implied (data-derived)')
OBS_END = int(OBS_P.max())

eth = pd.read_csv(ETH_CSV).sort_values('hour')
H_MIN = int(eth.hour.iloc[0]); eth_arr = eth.eth_usd.values
def eth_at(ts):
    i = np.clip((np.asarray(ts) - H_MIN) // 3600, 0, len(eth_arr) - 1).astype(int)
    return eth_arr[i]
say('eth_usd hours', len(eth), 'last', int(eth.hour.iloc[-1]), '(clipped / forward-filled beyond last hour)')

# ------------------------------------------------------------------ protocol fee events
pf = pd.concat([pd.read_parquet(f) for f in sorted(glob.glob(D + 'pf/*.parquet'))])
pf['pc'] = pf.pool_id.map(pc_of); pf = pf.dropna(subset=['pc']); pf['pc'] = pf.pc.astype(int)
pf['key'] = pf.block_number * 100000 + pf.log_index
pf = pf.sort_values('key')[['pc', 'key', 'protocolFee']]
say('ProtocolFeeUpdated events', len(pf), 'pools', pf.pc.nunique(),
    '| max zeroForOne part', int((pf.protocolFee & 0xfff).max()), 'max oneForZero part', int((pf.protocolFee // 4096).max()),
    '(v4-core ProtocolFeeLibrary: zeroForOne = low 12 bits, oneForZero = bits 12..23, MAX 1000 pips)')

# ------------------------------------------------------------------ swaps
cols = ['pool_id', 'block_number', 'log_index', 'timestamp', 'sender', 'amount0_f', 'amount1_f',
        'sqrtPriceX96', 'liquidity', 'tick', 'fee', 'tx_from']
parts = []
for f in sorted(glob.glob(D + 'swaps/*.parquet')):
    d = pd.read_parquet(f, columns=cols)
    d['pc'] = d.pool_id.map(pc_of).astype('int64')
    d['sqrtP'] = d.sqrtPriceX96.astype('float64') / 2.0 ** 96
    d['L'] = d.liquidity.astype('float64')
    d['is_hook'] = d.sender.eq(ZORA_HOOK)
    parts.append(d.drop(columns=['pool_id', 'sqrtPriceX96', 'liquidity', 'sender']))
sw = pd.concat(parts, ignore_index=True); del parts
sw = sw.sort_values(['pc', 'block_number', 'log_index'], kind='stable').reset_index(drop=True)
say('swaps loaded', len(sw), '| hook-internal (sender==Zora hook):', int(sw.is_hook.sum()),
    '| swaps with ts > OBS_END (kept):', int((sw.timestamp > OBS_END).sum()))
pcs = sw.pc.values
t0s = T0[pcs]
say('swaps with ts < pool init ts:', int((sw.timestamp.values < t0s).sum()))
qc0 = p.quote_is_c0.values[pcs]
qdec = p.qdec.values[pcs]
a0 = sw.amount0_f.values; a1 = sw.amount1_f.values
qamt_signed = np.where(qc0, a0, a1) / 10.0 ** qdec          # swapper's view, quote units
sw['qamt'] = np.abs(qamt_signed)
sw['is_sell'] = qamt_signed > 0                               # swapper receives quote => paid token
rate = np.where(p.is_usdc.values[pcs], 1.0, eth_at(sw.timestamp.values))
sw['qusd'] = sw.qamt.values * rate
sw['rel'] = sw.timestamp.values - t0s
sw['h'] = sw.rel.values // 3600
d0 = p.decimals0.values[pcs]; d1 = p.decimals1.values[pcs]
praw = sw.sqrtP.values ** 2
with np.errstate(all='ignore'):
    price = np.where(qc0, 10.0 ** (d1 - d0) / praw, praw * 10.0 ** (d0 - d1))
price = np.where(p.price_ok.values[pcs], price, np.nan)
sw['price'] = price

# protocol fee per swap (direction-specific), then LP fee
sw['key'] = sw.block_number.astype('int64') * 100000 + sw.log_index
m = pd.merge_asof(sw[['key', 'pc']].reset_index().sort_values('key'), pf, on='key', by='pc', direction='backward')
m = m.sort_values('index')
pfv = m.protocolFee.fillna(0).astype('int64').values
zfo = a0 < 0                                              # swapper pays token0 => zeroForOne
pf_dir = np.where(zfo, pfv & 0xfff, pfv // 4096).astype(float)
swfee = sw.fee.values.astype(float)
init_fee = p.fee.values[pcs].astype(float)
is_dyn = init_fee == DYN
lp_derived = np.clip((swfee - pf_dir) * 1e6 / (1e6 - pf_dir), 0, None)
lp = np.where(is_dyn, lp_derived, init_fee)
sw['lp'] = lp
st = ~is_dyn
exp = pf_dir + init_fee - np.floor(pf_dir * init_fee / 1e6)
say('static-fee swaps:', int(st.sum()), '| Swap.fee == v4 formula(pf_event, init fee):', f'{np.mean(swfee[st] == exp[st]):.4f}',
    '| Swap.fee == init fee (pf ignored):', f'{np.mean(swfee[st] == init_fee[st]):.4f}')
for gname in p.group.unique():
    gm = (p.group.values[pcs] == gname) & st
    if gm.sum(): say('   static', gname, int(gm.sum()), 'match v4 formula', f'{np.mean(swfee[gm] == exp[gm]):.4f}')
say('dynamic-fee swaps:', int(is_dyn.sum()), '| with pf_dir>0:', int((pf_dir[is_dyn] > 0).sum()),
    '| swap.fee < pf_dir:', int((swfee[is_dyn] < pf_dir[is_dyn]).sum()), '| median swap.fee pips', float(np.median(swfee[is_dyn])),
    '| share swap.fee>=100000 pips', f'{np.mean(swfee[is_dyn] >= 100000):.4f}')
gross = 1.0 / np.clip(1.0 - swfee / 1e6, 0.01, None)
sw['in_q'] = np.where(sw.is_sell.values, sw.qamt.values * gross, sw.qamt.values)
sw['fee_usd'] = sw.in_q.values * rate * sw.lp.values / 1e6

# ------------------------------------------------------------------ per-pool metrics
pp = p[['pool_id', 'group', 'half', 'quote', 'currency0', 'currency1', 'fee', 'timestamp', 'is_combo', 'price_ok', 'quote_is_c0', 'pc']].copy()
pp = pp.rename(columns={'timestamp': 't_init'})
nh = sw[~sw.is_hook]
pp['n_swaps_all'] = pp.pc.map(sw.groupby('pc').size()).fillna(0).astype(int)
pp['n_swaps_hookint'] = pp.pc.map(sw[sw.is_hook].groupby('pc').size()).fillna(0).astype(int)
pp['n_swaps'] = pp.pc.map(nh.groupby('pc').size()).fillna(0).astype(int)          # excl. Zora internal
pp['lifeless'] = pp.n_swaps < 10
w24 = nh[(nh.h >= 0) & (nh.h < 24)]
pp['vol24_usd'] = pp.pc.map(w24.groupby('pc').qusd.sum()).fillna(0.0)
pp['vol_h0_usd'] = pp.pc.map(w24[w24.h < 1].groupby('pc').qusd.sum()).fillna(0.0)
pp['vol_h0_5_usd'] = pp.pc.map(w24[w24.h < 6].groupby('pc').qusd.sum()).fillna(0.0)
pp['vol24_q'] = pp.pc.map(w24.groupby('pc').qamt.sum()).fillna(0.0)
den = pp.vol24_usd.replace(0, np.nan)
pp['share_h0'] = pp.vol_h0_usd / den
pp['share_h0_5'] = pp.vol_h0_5_usd / den
s0 = nh[(nh.h == 0) & nh.is_sell][['pc', 'tx_from']].drop_duplicates()
pp['sellers_h0'] = pp.pc.map(s0.groupby('pc').size()).fillna(0).astype(int)
pp['sell_pass'] = pp.sellers_h0 >= 5

rows = sw[(sw.timestamp.values >= t0s + 60) & p.price_ok.values[pcs]]
ref = rows.drop_duplicates('pc')
tref = pd.Series(ref.timestamp.values, index=ref.pc.values); P0s = pd.Series(ref.price.values, index=ref.pc.values)
pp['t_ref'] = pp.pc.map(tref); pp['P0'] = pp.pc.map(P0s)
pp['has_P0'] = pp.P0.notna()
pp['ref_delay_s'] = pp.t_ref - pp.t_init
rows = rows.assign(t_ref=rows.pc.map(tref).values)
for k, H in HS.items():
    pp['cens_' + k] = pp.has_P0 & ((pp.t_ref + H) > OBS_END)
    iw = rows[rows.timestamp.values <= rows.t_ref.values + H]
    gw = iw.groupby('pc')
    ok = pp.has_P0 & ~pp['cens_' + k]
    pp['maxmult_' + k] = (pp.pc.map(gw.price.max()) / pp.P0).where(ok)
    pp['ratio_' + k] = (pp.pc.map(gw.price.last()) / pp.P0).where(ok)

# liquidity timeline + LP fee over first 6 h
W6 = 6 * 3600
w = sw[(sw.rel >= 0) & (sw.rel < W6)]
pp['lp_fee_usd_6h'] = pp.pc.map(w[~w.is_hook].groupby('pc').fee_usd.sum()).fillna(0.0)
pp['lp_fee_usd_6h_incl_hook'] = pp.pc.map(w.groupby('pc').fee_usd.sum()).fillna(0.0)
ml = pd.concat([pd.read_parquet(f, columns=['pool_id', 'block_number', 'log_index', 'timestamp', 'tickLower', 'tickUpper', 'liquidityDelta_f'])
                for f in sorted(glob.glob(D + 'modliq/*.parquet'))], ignore_index=True)
ml['pc'] = ml.pool_id.map(pc_of).astype(int)
rel_ml = ml.timestamp.values - T0[ml.pc.values]
say('ModifyLiquidity events total', len(ml), '| before init ts:', int((rel_ml < 0).sum()), '| within first 6h:', int(((rel_ml >= 0) & (rel_ml < W6)).sum()))
ml = ml[(rel_ml >= 0) & (rel_ml < W6)]
ev = pd.concat([
    pd.DataFrame({'pc': w.pc.values, 'bn': w.block_number.values, 'li': w.log_index.values, 'ts': w.timestamp.values,
                  'is_swap': True, 'tick': w.tick.values.astype(float), 'sqrtP': w.sqrtP.values, 'Lafter': w.L.values,
                  'tl': np.nan, 'tu': np.nan, 'dl': 0.0}),
    pd.DataFrame({'pc': ml.pc.values, 'bn': ml.block_number.values, 'li': ml.log_index.values, 'ts': ml.timestamp.values,
                  'is_swap': False, 'tick': np.nan, 'sqrtP': np.nan, 'Lafter': np.nan,
                  'tl': ml.tickLower.values.astype(float), 'tu': ml.tickUpper.values.astype(float), 'dl': ml.liquidityDelta_f.values})],
    ignore_index=True).sort_values(['pc', 'bn', 'li'], kind='stable').reset_index(drop=True)
init_tick = pd.Series(p.tick.values.astype(float)[ev.pc.values])
init_sqrtP = pd.Series(p.sqrtPriceX96.astype('float64').values[ev.pc.values] / 2.0 ** 96)
tick_state = ev.tick.groupby(ev.pc).ffill().fillna(init_tick).values
sqrtP_state = ev.sqrtP.groupby(ev.pc).ffill().fillna(init_sqrtP).values
inrange = (ev.tl.values <= tick_state) & (tick_state < ev.tu.values)
ev['d'] = np.where(ev.is_swap.values, 0.0, ev.dl.values * inrange)
ev['seg'] = ev.groupby('pc').is_swap.cumsum()
base = ev.Lafter.groupby(ev.pc).ffill().fillna(0.0)
ev['L'] = np.clip(base.values + ev.groupby(['pc', 'seg']).d.cumsum().values, 0, None)
prev_L = ev.L.groupby(ev.pc).shift(1).fillna(0.0).values
prev_tick = pd.Series(tick_state).groupby(ev.pc).shift(1).fillna(init_tick).values
chk = ev.is_swap.values & (ev.tick.values == prev_tick)
okL = np.isclose(prev_L[chk], ev.Lafter.values[chk], rtol=1e-6, atol=0)
say('L-timeline validation: swaps without tick change:', int(chk.sum()), '| predicted pre-swap L == reported post-swap L:', f'{okL.mean():.4f}')
evq = ev.pc.values
vq = np.where(p.quote_is_c0.values[evq], 2 * ev.L.values / sqrtP_state, 2 * ev.L.values * sqrtP_state) / 10.0 ** p.qdec.values[evq]
end = T0[evq] + W6
nxt = ev.ts.groupby(ev.pc).shift(-1)
b = np.minimum(nxt.fillna(pd.Series(end)).values, end).astype(float)
a = ev.ts.values.astype(float)
usdc_e = p.is_usdc.values[evq]
h0 = (T0[evq] // 3600) * 3600
acc = np.zeros(len(ev))
for k in range(8):
    hs = (h0 + 3600 * k).astype(float)
    ov = np.clip(np.minimum(b, hs + 3600) - np.maximum(a, hs), 0, None)
    acc += vq * ov * np.where(usdc_e, 1.0, eth_at(hs.astype(np.int64)))
ev['liq_usd_s'] = acc; ev['liq_q_s'] = vq * np.clip(b - a, 0, None)
pp['avg_liq_usd_6h'] = pp.pc.map(ev.groupby('pc').liq_usd_s.sum()).fillna(0.0) / W6
pp['avg_liq_q_6h'] = pp.pc.map(ev.groupby('pc').liq_q_s.sum()).fillna(0.0) / W6
dl_ = pp.avg_liq_usd_6h.replace(0, np.nan)
pp['feeliq_ratio_6h'] = pp.lp_fee_usd_6h / dl_
pp['feeliq_ratio_6h_incl_hook'] = pp.lp_fee_usd_6h_incl_hook / dl_
pp['no_liq_6h'] = pp.avg_liq_usd_6h <= 0

# ------------------------------------------------------------------ summaries
def qs(x):
    x = np.asarray(x, float); x = x[~np.isnan(x)]
    if len(x) == 0: return (np.nan,) * 3
    return tuple(np.quantile(x, [0.25, 0.5, 0.75]))
BKT = ['lt1.5', '1.5-2', '2-5', '5-11', 'ge11']
def summarize(d):
    r = {}; n = len(d)
    r['n_pools_analysed'] = n
    r['n_zero_swaps_all'] = int((d.n_swaps_all == 0).sum())
    r['n_lifeless_lt10'] = int(d.lifeless.sum()); r['share_lifeless'] = d.lifeless.mean() if n else np.nan
    r['n_price_excl_null_dec'] = int((~d.price_ok).sum())
    r['n_no_P0'] = int((d.price_ok & ~d.has_P0).sum()); r['n_with_P0'] = int(d.has_P0.sum())
    r['n_sell_pass'] = int(d.sell_pass.sum()); r['share_sell_pass'] = d.sell_pass.mean() if n else np.nan
    r['n_sell_pass_with_P0'] = int((d.sell_pass & d.has_P0).sum())
    for flt, dd in (('all', d), ('sellpass', d[d.sell_pass])):
        for k in HS:
            sub = dd[dd.has_P0]
            e = sub[~sub['cens_' + k]]
            r[f'{flt}_{k}_n_eval'] = len(e); r[f'{flt}_{k}_n_censored'] = int(sub['cens_' + k].sum())
            mx = e['maxmult_' + k].values
            cnt = [np.sum(mx < 1.5), np.sum((mx >= 1.5) & (mx < 2)), np.sum((mx >= 2) & (mx < 5)), np.sum((mx >= 5) & (mx < 11)), np.sum(mx >= 11)]
            for nm, c in zip(BKT, cnt): r[f'{flt}_{k}_maxshare_{nm}'] = c / len(mx) if len(mx) else np.nan
            q1, med, q3 = qs(e['ratio_' + k].values)
            r[f'{flt}_{k}_ratio_q1'] = q1; r[f'{flt}_{k}_ratio_med'] = med; r[f'{flt}_{k}_ratio_q3'] = q3
            r[f'{flt}_{k}_share_lt0.1'] = (e['ratio_' + k] < 0.1).mean() if len(e) else np.nan
    v = d[d.vol24_usd > 0]
    r['vol_n_pools_with_24h_volume'] = len(v); r['vol_n_pools_no_volume'] = n - len(v)
    tot = d.vol24_usd.sum(); r['vol_sum24_usd'] = tot
    r['vol_agg_share_h0'] = d.vol_h0_usd.sum() / tot if tot > 0 else np.nan
    r['vol_agg_share_h0_5'] = d.vol_h0_5_usd.sum() / tot if tot > 0 else np.nan
    r['vol_med_share_h0'] = v.share_h0.median() if len(v) else np.nan
    r['vol_med_share_h0_5'] = v.share_h0_5.median() if len(v) else np.nan
    x = d.feeliq_ratio_6h.dropna()
    r['feeliq_n_defined'] = len(x); r['feeliq_n_no_liq_in_6h'] = int(d.no_liq_6h.sum())
    q1, med, q3 = qs(x.values); r['feeliq_q1'] = q1; r['feeliq_med'] = med; r['feeliq_q3'] = q3
    r['feeliq_share_gt1pct'] = (x > 0.01).mean() if len(x) else np.nan
    r['feeliq_share_gt10pct'] = (x > 0.10).mean() if len(x) else np.nan
    xa = d[(d.lp_fee_usd_6h > 0) & (d.avg_liq_usd_6h > 0)].feeliq_ratio_6h
    r['feeliq_act_n'] = len(xa); q1, med, q3 = qs(xa.values)
    r['feeliq_act_q1'] = q1; r['feeliq_act_med'] = med; r['feeliq_act_q3'] = q3
    r['feeliq_act_share_gt1pct'] = (xa > 0.01).mean() if len(xa) else np.nan
    r['feeliq_act_share_gt10pct'] = (xa > 0.10).mean() if len(xa) else np.nan
    r['feeliq_inclhook_med'] = qs(d.feeliq_ratio_6h_incl_hook.dropna().values)[1]
    return r
an = pp[~pp.is_combo]
srows = []
for gname in ['clanker_v41', 'doppler_bdf9', 'no_hook', 'zora_0469', 'ALL']:
    for half in ['train', 'test', 'all']:
        sel = ((pp.group == gname) | (gname == 'ALL')) & ((pp.half == half) | (half == 'all'))
        r = {'group': gname, 'half': half, 'n_pools_total_incl_combo': int(sel.sum()), 'n_combo_excluded': int((sel & pp.is_combo).sum())}
        r.update(summarize(pp[sel & ~pp.is_combo])); srows.append(r)
S = pd.DataFrame(srows)
S.to_csv(OUT + 'summary_by_group.csv', index=False)
pp.drop(columns=['pc', 'quote_is_c0']).to_csv(OUT + 'per_pool_stats.csv', index=False)

# ------------------------------------------------------------------ sanity checks
say('\n=== SANITY ===')
cb = p[p.is_combo]
say('combo pools by quote:', cb.quote.value_counts().to_dict())
for _, r in cb.iterrows():
    if r.quote in ('ETH/USDC', 'WETH/USDC'):
        s = sw[sw.pc == r.pc]
        if len(s) == 0: continue
        pr = s.sqrtP.values ** 2 * 10.0 ** (r.decimals0 - r.decimals1)   # ETH in USDC (c0=18 dec, c1=6 dec)
        say(f'   combo {r.pool_id[:10]} {r.quote} swaps={len(s)}: median[price ETH in USDC / eth_usd] = {np.median(pr / eth_at(s.timestamp.values)):.4f}')
pa = p[~p.is_combo & p.price_ok].copy(); pa['tok'] = np.where(pa.quote_is_c0, pa.currency1, pa.currency0)
u = pa[pa.is_usdc].merge(pa[~pa.is_usdc], on='tok', suffixes=('_u', '_e'))
sw_by = {k: v for k, v in sw[sw.price.notna()].groupby('pc')} if len(u) else {}
rat = []
for _, r in u.iterrows():
    a_ = sw_by.get(r.pc_u); b_ = sw_by.get(r.pc_e)
    if a_ is None or b_ is None or len(a_) < 5 or len(b_) < 5: continue
    t = a_.timestamp.values[len(a_) // 2]
    j = np.searchsorted(b_.timestamp.values, t, side='right') - 1
    if j < 0 or abs(b_.timestamp.values[j] - t) > 600: continue
    rat.append(a_.price.values[len(a_) // 2] / (b_.price.values[j] * eth_at([t])[0]))
rat = np.array(rat)
say(f'   same token: USDC-pool price / (ETH-pool price x eth_usd) within 10 min: n={len(rat)}, median={np.median(rat) if len(rat) else float("nan"):.4f}, Q1/med/Q3={tuple(round(float(x), 4) for x in qs(rat))}')
from decimal import Decimal, getcontext
getcontext().prec = 60
rng = np.random.default_rng(7)
cand = pp[pp.has_P0 & ~pp.cens_24h & (pp.n_swaps >= 20)]
picks = list(rng.choice(cand[cand.quote == 'USDC'].pc.values, 1)) + list(rng.choice(cand[cand.quote != 'USDC'].pc.values, 1))
for pc_ in picks:
    r = p.iloc[pc_]
    raw = pd.concat([pd.read_parquet(f, filters=[('pool_id', '==', r.pool_id)]) for f in sorted(glob.glob(D + 'swaps/*.parquet'))])
    raw = raw.sort_values(['block_number', 'log_index'])
    t_init = int(r.timestamp)
    def hand_price(s):
        x = Decimal(int(s)) / Decimal(2 ** 96); P = x * x * Decimal(10) ** (int(r.decimals0) - int(r.decimals1))
        return (1 / P) if (r.currency0 in QDEC) else P
    refrow = raw[raw.timestamp >= t_init + 60].iloc[0]
    P0h = hand_price(refrow.sqrtPriceX96); tr = int(refrow.timestamp)
    r1 = raw[raw.timestamp <= tr + 3600].iloc[-1]; P1h = hand_price(r1.sqrtPriceX96)
    row = pp[pp.pc == pc_].iloc[0]
    say(f'pool {r.pool_id[:14]} group={r.group} quote={r.quote} dec0={r.decimals0} dec1={r.decimals1} currency0={r.currency0[:10]} init_ts={t_init}')
    say(f'   ref swap block={refrow.block_number} ts={tr} (init+{tr - t_init}s) sqrtPriceX96={refrow.sqrtPriceX96}')
    say(f'   hand P0={P0h:.8e}  script P0={row.P0:.8e}')
    say(f'   +1h swap block={r1.block_number} ts={r1.timestamp} sqrtPriceX96={r1.sqrtPriceX96}')
    say(f'   hand P(+1h)={P1h:.8e}  script P(+1h)={row.P0 * row.ratio_1h:.8e} | ratio hand {P1h / P0h:.5f} vs script {row.ratio_1h:.5f}')
    say(f'   P0 in USD ~ {float(P0h) * (1.0 if r.quote == "USDC" else float(eth_at([tr])[0])):.6e}')

# ------------------------------------------------------------------ markdown
def pct(x): return '' if pd.isna(x) else f'{100 * x:.1f}%'
def num(x, f='{:.3f}'): return '' if pd.isna(x) else f.format(x)
def table(rows_fn, header):
    out = '| ' + ' | '.join(header) + ' |\n|' + '---|' * len(header) + '\n'
    for _, r in S.iterrows(): out += '| ' + ' | '.join(rows_fn(r)) + ' |\n'
    return out
md = ['# Step 2: statistics of new Uniswap v4 pools on Base (2026-10-12..2026-11-10)\n\n',
      'READ-ONLY analysis; numbers come from `data/step1` parquet files via `scripts/step2_stats.py`. '
      'Raw check log: `data/step2/checks.txt`. All columns: `data/step2/summary_by_group.csv`; per pool: `data/step2/per_pool_stats.csv`.\n\n',
      '## Definitions / caveats\n\n',
      '- Excluded: 13 combo pools (both sides are quote assets: ETH/USDC 10, WETH/USDC 2, ETH/WETH 1); kept in per_pool_stats.csv with `is_combo=True` and no metrics. '
      '4 pools with a null token-decimals side stay in volume / lifeless / sellability / fee stats (token decimals are not needed there) but are excluded from price stats.\n',
      '- P0 = post-swap price of the first swap with ts >= T_init+60s (Zora hook-internal swaps included for the price path). Horizons counted from that reference swap timestamp. '
      'Pools whose reference swap + H is beyond the observation end (2026-11-12 07:26 UTC) are censored for that horizon and excluded from it (`n_cens`). Pools without such a swap: `no P0`.\n',
      '- Lifeless = fewer than 10 swaps (Zora hook-internal swaps excluded) over the whole observation; zero-swap pools are in the denominator.\n',
      '- Volume: quote-leg |amount|; USD = ETH/WETH x hourly eth_usd (hour of swap), USDC as is; Zora hook swaps excluded; hours counted from init timestamp; first 24 h. Per-pool shares only for pools with first-24h volume > 0.\n',
      '- Sellability: >= 5 distinct tx_from with a sell (swapper pays token, receives quote) in hour 0 after init, Zora hook swaps excluded. Denominator = all analysed pools incl. lifeless.\n',
      '- LP fee / liquidity (APPROXIMATION): fee = sum over swaps in [T_init, T_init+6h) of input notional x lpFee/1e6; input notional = quote leg for buys, quote leg/(1 - swapFee) for sells. '
      'lpFee = Initialize fee for static pools; for dynamic pools derived from Swap.fee and the direction-specific protocolFee (zeroForOne = low 12 bits, oneForZero = high 12 bits, verified against v4-core ProtocolFeeLibrary; swapFee = pf + lp - floor(pf*lp/1e6)). '
      'Zora hook-internal swaps excluded from the numerator (`lp_fee_usd_6h_incl_hook` keeps them). Hook-delta fees (clanker 20%) are not in Swap.fee and are ignored. '
      'Liquidity value = 2 x virtual quote-side reserve of in-range L: quote=currency1: 2*L*sqrtP/10^qdec; quote=currency0: 2*L/sqrtP/10^qdec (sqrtP = sqrtPriceX96/2^96); time-weighted over the 6 h window starting at init '
      '(L=0 until the first in-range mint; ModifyLiquidity counted when tickLower <= current tick < tickUpper; Swap.liquidity overrides), USD per hour. '
      'This is a virtual-reserves proxy, not the dollar value of tokens actually held. Pools with zero average liquidity in the window are not in the ratio (`n no liq`).\n\n',
      '## Counts\n\n']
md.append(table(lambda r: [r.group, r.half, str(r.n_pools_total_incl_combo), str(r.n_combo_excluded), str(r.n_pools_analysed), str(r.n_zero_swaps_all), str(r.n_lifeless_lt10), pct(r.share_lifeless), str(r.n_price_excl_null_dec), str(r.n_no_P0), str(r.n_sell_pass), pct(r.share_sell_pass)],
               ['group', 'half', 'pools', 'combo excl.', 'analysed', 'zero swaps', 'lifeless (<10)', 'share lifeless', 'null-dec (no price)', 'no P0', 'sell-pass', 'share sell-pass']))
for flt, title in (('all', 'all pools with P0'), ('sellpass', 'sell-pass pools only')):
    md.append(f'\n## Max price multiple of P0 within window, shares ({title})\n')
    for k in HS:
        md.append(f'\n**{k}** (n_eval excludes censored)\n\n')
        md.append(table(lambda r: [r.group, r.half, str(r[f'{flt}_{k}_n_eval']), str(r[f'{flt}_{k}_n_censored'])] + [pct(r[f'{flt}_{k}_maxshare_{bk}']) for bk in BKT],
                        ['group', 'half', 'n_eval', 'n_cens', '<1.5', '[1.5,2)', '[2,5)', '[5,11)', '>=11']))
    md.append(f'\n## Price relative to P0 at +1h/+6h/+24h: Q1 / median / Q3; share <0.1x ({title})\n\n')
    md.append(table(lambda r: [r.group, r.half] + [f"{num(r[f'{flt}_{k}_ratio_q1'])} / {num(r[f'{flt}_{k}_ratio_med'])} / {num(r[f'{flt}_{k}_ratio_q3'])}" for k in HS] + [pct(r[f'{flt}_24h_share_lt0.1'])],
                    ['group', 'half', '+1h', '+6h', '+24h', 'share <0.1 at +24h']))
md.append('\n## Volume timing (first 24 h of pool life)\n\n')
md.append(table(lambda r: [r.group, r.half, str(r.vol_n_pools_with_24h_volume), f'{r.vol_sum24_usd:,.0f}', pct(r.vol_agg_share_h0), pct(r.vol_agg_share_h0_5), pct(r.vol_med_share_h0), pct(r.vol_med_share_h0_5)],
                ['group', 'half', 'pools with vol', 'sum vol24 USD', 'agg share h0', 'agg share h0-5', 'median per-pool h0', 'median per-pool h0-5']))
md.append('\n## LP fee (6 h) / average liquidity value (6 h)  [approximation]\n\n')
md.append(table(lambda r: [r.group, r.half, str(r.feeliq_n_defined), str(r.feeliq_n_no_liq_in_6h), f'{num(r.feeliq_q1, "{:.5f}")} / {num(r.feeliq_med, "{:.5f}")} / {num(r.feeliq_q3, "{:.5f}")}', pct(r.feeliq_share_gt1pct), pct(r.feeliq_share_gt10pct),
                                  str(r.feeliq_act_n), f'{num(r.feeliq_act_q1, "{:.5f}")} / {num(r.feeliq_act_med, "{:.5f}")} / {num(r.feeliq_act_q3, "{:.5f}")}', pct(r.feeliq_act_share_gt1pct), pct(r.feeliq_act_share_gt10pct)],
                ['group', 'half', 'n defined', 'n no liq', 'Q1 / median / Q3', '>1%', '>10%', 'n active (fee>0)', 'active Q1 / med / Q3', 'active >1%', 'active >10%']))
md.append('\n## Sanity log\n\n```\n' + '\n'.join(LOG) + '\n```\n')
open(DOCS, 'w').write(''.join(md))
open(OUT + 'checks.txt', 'w').write('\n'.join(LOG) + '\n')
print('done')
