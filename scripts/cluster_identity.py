"""Кластер 0x3be898e5 / 0xf8e5dd59 / 0x7c454119 / 0x8da79c8c: кто это (шаг 1), конкуренты (шаг 4),
можно ли увидеть запуск раньше (шаг 6). Только чтение: локальные parquet, HyperSync (кэш JSON в scratchpad/cluster),
публичные RPC (publicnode — getCode/receipts; mainnet.base.org — архивные балансы; base.drpc.org — debug_trace*).

Запуск: python scripts/cluster_identity.py   (все запросы кэшируются; повторный запуск сетевых запросов не делает)
"""
import sys, os, json, glob
sys.path.insert(0, os.path.dirname(__file__))
import numpy as np, pandas as pd
from cluster_lib import *

D = OUT
DATA = "/home/user/newlistings/data/cluster"
os.makedirs(DATA, exist_ok=True); os.makedirs(D, exist_ok=True)
C4 = ['0x3be898e54e76edc34b9d4eaf4775402432b4f29b', '0xf8e5dd597ffdc9f82b10d816303a34b73d31f749',
      '0x7c4541193a4928d14eb37e645adee082bce84ab9', '0x8da79c8c7488a59f193954ca9b26675fe6614e56']
OPERATOR = '0x1ca0abb8a5457f6cf1de99fc5f5a8b763d88e18e'
ROUTER_NEW = '0xe264430807f0b62688420ac17faad06b3ed40873'
ROUTER_OLD = '0xf7360bda0c4fbf11a9a3b898eed829fc54e71711'
PAYOUT = '0xf4ff6e743dc6c4acb91c98ffaa578ebb5cfc27db'
WL_OLD, WL_NEW = '0x7ca37c3f8fceb4182a3f16ab1b6759852a2faa56', '0x4229033df766954f64d7e4c6c60cf0c5b19fabb3'
POSM = '0x7c5f5a4bbd8fd63184577525326123b519429bdc'
TREASURY = ['0x07f190037c9248557b040b0a04b908243ac1ea55', '0xf608dddbd65c107e13d4a20d7fe2a8803afee33b',
            '0x8d2ef2bdd96b91b873cc3327b8fdada003cc761d', '0x0a7eb55a44cc92e1db2c4e513f0960748f5df67d',
            '0x4d7ac729ab7d83a87d7fa3d9e586391dbee6e0ff', '0x3ab66da5737b5940c9fda4f8b5aa471513577b60',
            '0x03310a73a20edc337a7e3ff361061a4ecb9e343b', '0xb999f3b84fde4979907109ded4537d6c98aa315b']
TX = "https://basescan.org/tx/"; AD = "https://basescan.org/address/"
TF = ["block_number", "transaction_index", "hash", "from", "to", "value", "status", "nonce", "input"]


def i16(v):
    return int(v, 16) if isinstance(v, str) else int(v)


def txdf(r):
    bt = {i16(b['number']): i16(b['timestamp']) for b in r.get('blocks', [])}
    t = pd.DataFrame(r['transactions'])
    t['block_number'] = t.block_number.map(i16)
    t['v'] = t.value.map(lambda v: int(v, 16) / 1e18)
    t['ts'] = t.block_number.map(bt)
    if 'input' in t: t['sig'] = t.input.str[:10]
    return t


def W_(x, i):
    return x[10 + 64 * i:10 + 64 * (i + 1)]


def dec_addr_arr(x, off_word):
    o = int(W_(x, off_word), 16) // 32
    n = int(W_(x, o), 16)
    return ['0x' + W_(x, o + 1 + k)[24:] for k in range(n)], o


# ---------------------------------------------------------------- загрузка (HyperSync с кэшем)
def load_raw():
    R = {}
    R['cluster_all'] = cached("cluster_all", lambda: hs_query({"from_block": 0, "transactions": [{"from": C4}, {"to": C4}],
        "logs": [{"topics": [[TRANSFER], [pad(a) for a in C4]]}, {"topics": [[TRANSFER], [], [pad(a) for a in C4]]}],
        "field_selection": {"transaction": TF, "log": ["block_number", "transaction_hash", "log_index", "address", "topic1", "topic2", "data"],
                            "block": ["number", "timestamp"]}}, tag="cluster_all"))
    R['funder1'] = cached("funder1", lambda: hs_query({"from_block": 0, "transactions": [{"from": [OPERATOR]}, {"to": [OPERATOR]}],
        "field_selection": {"transaction": TF, "block": ["number", "timestamp"]}}, tag="funder1"))
    R['treasury'] = cached("treasury_tx", lambda: hs_query({"from_block": 0, "transactions": [{"from": TREASURY}, {"to": TREASURY}],
        "logs": [{"topics": [[TRANSFER], [], [pad(a) for a in TREASURY]]}],
        "field_selection": {"transaction": TF[:-1], "log": ["block_number", "transaction_hash", "address", "topic1", "topic2", "data"],
                            "block": ["number", "timestamp"]}}, tag="treasury"))
    up1 = ['0xd0282475540f25c2b8b1753453b17a579a684d7d', '0xf9c203b72228ef1f1999cefc1592891ca306945c',
           '0x9c8d16674c952d1eae4d8aa6082defc54f54a3d3', '0x75e780ce94a504b7085f7ab1ce245fa7bdd57673']
    R['up1'] = cached("upstream1", lambda: hs_query({"from_block": 0, "transactions": [{"to": up1}, {"from": up1}],
        "field_selection": {"transaction": TF[:-1], "block": ["number", "timestamp"]}}, tag="upstream1"))
    up2 = ['0x1ce8d9a76e79c40bcf3c15cfcf744acf5478b352', '0x653f1ff612113770c81852f88413b8a803c69d11']
    R['up2'] = cached("upstream2", lambda: hs_query({"from_block": 0, "transactions": [{"to": up2}],
        "field_selection": {"transaction": ["block_number", "hash", "from", "to", "value"], "block": ["number", "timestamp"]}}, tag="upstream2"))
    up3 = ['0x2a928b6f7b820db869af33d6d350f2a5df5e9a24']
    R['up3'] = cached("upstream3", lambda: hs_query({"from_block": 0, "transactions": [{"to": up3}, {"from": up3}],
        "field_selection": {"transaction": ["block_number", "hash", "from", "to", "value", "nonce"], "block": ["number", "timestamp"]}}, tag="upstream3"))
    R['opc'] = cached("opcontracts", lambda: hs_query({"from_block": 51900000, "transactions": [{"to": [PAYOUT,
        '0xfc40f12f74d725f61c9bc524b81b0ddb0f2e09e6', '0xcdcbbfc1ba5cd06659b9d78cf50d01c387ac3649']}],
        "field_selection": {"transaction": ["block_number", "hash", "from", "to", "value", "input"], "block": ["number", "timestamp"]}}, tag="opcontracts"))
    return R


def local():
    s = pd.read_parquet(SCR + '/copytrade/swaps24h.parquet', columns=['pool_id', 'block_number', 'tx_index', 'log_index', 'tx_hash', 'timestamp',
        'amount0_f', 'amount1_f', 'sqrtPriceX96', 'tx_from', 'tx_to', 'buyer', 'is_buy', 'group', 'half', 'quote', 'period', 'init_ts'])
    P = pd.read_parquet(SCR + '/step1/pools.parquet')
    ml = pd.concat([pd.read_parquet(f) for f in glob.glob(SCR + '/step1/modliq/*.parquet')])
    return s, P, ml


# ---------------------------------------------------------------- шаг 1: финансирование
def operator_lists(R):
    """Адресные списки из calldata оператора: рассылки газа (address[],uint256[]) и whitelist (address[],bool)."""
    t = txdf(R['funder1'])
    rows = []
    for _, z in t[(t['from'] == OPERATOR) & t['to'].notna() & (t.input.str.len() > 20000)].iterrows():
        x = z.input
        addrs, _ = dec_addr_arr(x, 0)
        w1 = int(W_(x, 1), 16)
        vals = [int(W_(x, w1 // 32 + 1 + k), 16) for k in range(len(addrs))] if w1 >= 64 else [None] * len(addrs)
        kind = 'fund' if w1 >= 64 else 'whitelist'
        for a, v in zip(addrs, vals):
            rows.append((z.hash, z['to'], z.sig, z.block_number, z.ts, kind, a, v))
    return pd.DataFrame(rows, columns=['tx', 'contract', 'sig', 'block', 'ts', 'kind', 'addr', 'value_wei'])


def cluster_funding_blocks():
    """Первый блок с ненулевым балансом (бинпоиск по архивному RPC) + трассировка блока (debug_traceBlockByNumber)."""
    p = f"{D}/fund_blocks.json"
    if not os.path.exists(p):
        json.dump({a: first_funded_block(a, 1, 50471314) for a in C4}, open(p, 'w'))
    fb = json.load(open(p))
    rows = []
    for a, b in fb.items():
        tp = f"{D}/trace_{b}.json"
        if not os.path.exists(tp):
            json.dump(rpc1(TRACE, "debug_traceBlockByNumber", [hex(b), {"tracer": "callTracer"}], timeout=300), open(tp, 'w'))
        for t in json.load(open(tp)):
            for c in walk_calls(t['result']):
                if (c['to'] or '').lower() == a and c['value'] > 0:
                    rows.append(dict(addr=a, block=b, tx=t['txHash'], top_from=t['result']['from'], via_contract=c['from_'], wei=c['value']))
    return pd.DataFrame(rows)


def build_funding_chain(R, L):
    fb = cluster_funding_blocks()
    rows = []
    for _, r in fb.iterrows():
        rows.append(dict(level=1, recipient=r.addr, sender=r.via_contract, eth=r.wei / 1e18, n_tx=1, tx=TX + r.tx, first_ts=None,
                         label='контракт-рассыльщик (internal call), вызван оператором ' + r.top_from,
                         evidence=f'debug_traceBlockByNumber({r.block}): 400 переводов по 0,0003 ETH в одной транзакции'))
    fund = L[L.kind == 'fund']
    rows.append(dict(level=2, recipient='рассыльщики 0x4309b447/0xff32eeed/0x470dc840/0x61c4a39c/0x96b0cb4a/0xbbb569e3', sender=OPERATOR,
                     eth=fund.value_wei.sum() / 1e18, n_tx=fund.tx.nunique(), tx=TX + fb.tx.iloc[0], first_ts=int(fund.ts.min()),
                     label=f'оператор: газ для {fund.addr.nunique()} кошельков по 0,0003 ETH (25.08.2026)',
                     evidence='calldata (address[],uint256[]); все 4 адреса кластера в списке'))
    f1 = txdf(R['funder1']); inb = f1[(f1['to'] == OPERATOR) & (f1.v > 0.001)]
    for snd, g in inb.groupby('from'):
        rows.append(dict(level=3, recipient=OPERATOR, sender=snd, eth=g.v.sum(), n_tx=len(g), tx=TX + g.sort_values('block_number').hash.iloc[0],
                         first_ts=int(g.ts.min()), label='казна операции (EOA)' if snd in TREASURY else 'не установлено', evidence='top-level ETH'))
    tr = txdf(R['treasury']); tr = tr[tr.v > 0.001]
    # казна -> роутеры (капитал для покупок фермы) и создатели -> казна
    for a in TREASURY:
        for dst in (ROUTER_OLD, ROUTER_NEW):
            g = tr[(tr['from'] == a) & (tr['to'] == dst)]
            if len(g):
                rows.append(dict(level=0, recipient=dst, sender=a, eth=g.v.sum(), n_tx=len(g), tx=TX + g.hash.iloc[0], first_ts=int(g.ts.min()),
                                 label='казна -> роутер оператора (капитал покупок фермы)', evidence='top-level ETH'))
    up = pd.concat([txdf(R['up1']), txdf(R['up2']), txdf(R['up3'])])
    up = up[up.v > 0.001]
    seed = '0x07f190037c9248557b040b0a04b908243ac1ea55'
    g = tr[tr['to'] == seed]
    for snd, gg in g.groupby('from'):
        if gg.v.sum() > 25:
            rows.append(dict(level=4, recipient=seed, sender=snd, eth=gg.v.sum(), n_tx=len(gg), tx=TX + gg.sort_values('block_number').hash.iloc[0],
                             first_ts=int(gg.ts.min()), label='не установлено (EOA, кольцо казны с 02.2026)', evidence='top-level ETH'))
    for rcp, snd, lvl in [('0xd0282475540f25c2b8b1753453b17a579a684d7d', '0x1ce8d9a76e79c40bcf3c15cfcf744acf5478b352', 5),
                          ('0x1ce8d9a76e79c40bcf3c15cfcf744acf5478b352', '0x2a928b6f7b820db869af33d6d350f2a5df5e9a24', 6)]:
        gg = up[(up['to'] == rcp) & (up['from'] == snd)]
        rows.append(dict(level=lvl, recipient=rcp, sender=snd, eth=gg.v.sum(), n_tx=len(gg), tx=TX + gg.sort_values('block_number').hash.iloc[0],
                         first_ts=int(gg.ts.min()), label='не установлено (EOA)', evidence='top-level ETH'))
    gg = up[up['to'] == '0x2a928b6f7b820db869af33d6d350f2a5df5e9a24']
    for snd, g2 in gg.groupby('from'):
        rows.append(dict(level=7, recipient='0x2a928b6f7b820db869af33d6d350f2a5df5e9a24', sender=snd, eth=g2.v.sum(), n_tx=len(g2), tx=TX + g2.hash.iloc[0],
                         first_ts=int(g2.ts.min()), label='не установлено (сведение 10 кошельков 17.11.2025)', evidence='top-level ETH'))
    fc = pd.DataFrame(rows)
    fc['first_utc'] = pd.to_datetime(fc.first_ts, unit='s')
    fc['eth'] = fc.eth.round(4)
    fc.sort_values(['level', 'eth'], ascending=[True, False]).to_csv(f"{DATA}/funding_chain.csv", index=False)
    return fc, fb


# ---------------------------------------------------------------- пулы оператора и создатели
def payouts(R):
    t = txdf(R['opc']); rows = []
    for _, z in t[t.sig == '0xc76bd193'].iterrows():
        x = z.input
        addrs, o0 = dec_addr_arr(x, 0)
        o1 = int(W_(x, 1), 16) // 32
        for k, a in enumerate(addrs):
            rows.append((z.hash, z['from'], z.block_number, z.ts, a, int(W_(x, o1 + 1 + k), 16) / 1e18))
    return pd.DataFrame(rows, columns=['tx', 'payer', 'block', 'ts', 'rcpt', 'eth'])


def pool_features(s, P, ml, W, pay):
    nh = P[P.group == 'no_hook'].copy().set_index('pool_id')
    m = ml[ml.pool_id.isin(nh.index)].sort_values(['pool_id', 'block_number', 'log_index'])
    first = m.groupby('pool_id').first()
    nh['ml_tx'] = first.tx_hash; nh['tl'] = first.tickLower; nh['tu'] = first.tickUpper; nh['L0'] = first.liquidityDelta_f
    rem = m[m.liquidityDelta_f < 0].groupby('pool_id').agg(rem_tx=('tx_hash', 'first'), rem_block=('block_number', 'first'),
                                                         rem_ts=('timestamp', 'first'), rem_from=('tx_from', 'first'))
    nh = nh.join(rem)
    nh['same_tx'] = nh.ml_tx == nh.tx_hash
    nh['pm'] = nh.tx_to == POSM
    nh['f100'] = (nh.fee == 100) & (nh.tick_spacing == 1)
    nh['ss'] = ((nh.tl == -887272) & ((nh.tu - nh.tick).abs() <= 1)) | ((nh.tu == 887272) & ((nh.tl - nh.tick).abs() <= 1))
    nh['T1'] = nh.pm & nh.f100 & nh.same_tx & nh.ss
    QA = {'ETH': '0x0000000000000000000000000000000000000000', 'WETH': '0x4200000000000000000000000000000000000006',
          'USDC': '0x833589fcd6edb6e08f4c7c32d4f71b54bda02913'}
    nh['token'] = [r.currency1 if r.currency0 == QA.get(r.quote, '#') else r.currency0 for r in nh.itertuples()]
    p = f"{D}/codehash.json"
    ch = json.load(open(p)) if os.path.exists(p) else {}
    todo = sorted(set(nh.token) - set(ch))
    for i in range(0, len(todo), 500):
        part = todo[i:i + 500]
        for tkn, c in zip(part, rpc([("eth_getCode", [x, "latest"]) for x in part], batch=40)):
            ch[tkn] = None if c is None else ((keccak_hex(c) if c != '0x' else '0x'), (len(c) - 2) // 2)
        json.dump(ch, open(p, 'w'))
    nh['code_hash'] = nh.token.map(lambda x: (ch.get(x) or [None, None])[0])
    nh['code_len'] = nh.token.map(lambda x: (ch.get(x) or [None, None])[1])
    c4b = s[s.buyer.isin(C4) & s.is_buy]
    nh['cl4'] = nh.index.isin(set(c4b.pool_id))
    nh['farm'] = nh.index.isin(set(s[s.tx_from.isin(W)].pool_id))
    nh['creator_paid'] = nh.tx_from.isin(set(pay.rcpt))
    return nh


def creator_links(R, nh, pay, s, W):
    cr = txdf(cached("creators_tx", lambda: None))
    op = nh[nh.farm | nh.creator_paid].copy()
    dep = cr[cr['to'].isna() & cr['from'].isin(set(op.tx_from))]
    p = f"{D}/deploy_receipts.json"
    if not os.path.exists(p):
        rc = rpc([("eth_getTransactionReceipt", [h]) for h in dep.hash], batch=40)
        json.dump({h: (z or {}).get('contractAddress') for h, z in zip(dep.hash, rc)}, open(p, 'w'))
    ca = json.load(open(p))
    dep = dep.assign(contract=dep.hash.map(ca))
    dmap = dep.set_index('contract')[['hash', 'from', 'block_number', 'ts']]
    op['deploy_tx'] = op.token.map(dmap.hash); op['deployer'] = op.token.map(dmap['from'])
    op['deploy_block'] = op.token.map(dmap.block_number); op['deploy_ts'] = op.token.map(dmap.ts)
    fin = pay.sort_values('block').groupby('rcpt').first()
    op['creator_funding_tx'] = op.tx_from.map(fin.tx); op['creator_funded_by'] = op.tx_from.map(fin.payer)
    op['creator_funding_eth'] = op.tx_from.map(fin.eth); op['creator_funding_block'] = op.tx_from.map(fin.block)
    op['creator_funding_ts'] = op.tx_from.map(fin.ts)
    outp = pay.sort_values('block').groupby('payer').last()
    op['creator_payout_tx'] = op.tx_from.map(outp.tx); op['creator_payout_to'] = op.tx_from.map(outp.rcpt)
    op['creator_payout_eth'] = op.tx_from.map(outp.eth)
    creators = set(op.tx_from)
    op['payout_to_kind'] = np.where(op.creator_payout_to.isin(creators), 'следующий создатель',
                                    np.where(op.creator_payout_to.isin(TREASURY), 'казна', 'другой адрес (вне окна)'))
    # переводы ETH создателя в казну (top-level)
    tt = cr[(cr['from'].isin(creators)) & cr['to'].isin(TREASURY) & (cr.v > 0)]
    agg = tt.groupby('from').agg(to_treasury_eth=('v', 'sum'), to_treasury_tx=('hash', 'first'))
    op = op.join(agg, on='tx_from')
    pay_from_farm = pay[pay.payer.isin(W)]
    cl_tx = txdf(R['cluster_all'])
    direct = int((cl_tx['from'].isin(creators) | cl_tx['to'].isin(creators)).sum())
    out = op.reset_index()[['pool_id', 'cl4', 'farm', 'token', 'deployer', 'deploy_tx', 'tx_from', 'tx_hash', 'block', 'ml_tx', 'tl', 'tu', 'tick', 'L0',
                            'rem_from', 'rem_tx', 'rem_block', 'creator_funded_by', 'creator_funding_tx', 'creator_funding_eth',
                            'creator_payout_to', 'payout_to_kind', 'creator_payout_tx', 'creator_payout_eth', 'to_treasury_eth', 'to_treasury_tx']]
    out = out.rename(columns={'tx_from': 'pool_creator', 'tx_hash': 'init_tx', 'block': 'init_block', 'ml_tx': 'lp_add_tx',
                              'rem_from': 'lp_remover', 'rem_tx': 'lp_remove_tx', 'rem_block': 'lp_remove_block'})
    out['lp_owner_note'] = 'позиция через PositionManager; добавил и снял создатель => комиссии и ETH пула у создателя'
    out['deployer_is_creator'] = out.deployer == out.pool_creator
    out['remover_is_creator'] = out.lp_remover == out.pool_creator
    out.to_csv(f"{DATA}/creator_links.csv", index=False)
    return op, out, direct


# ---------------------------------------------------------------- расширение кластера
def extension(s, W, L):
    c = s[s.buyer.isin(C4) & s.is_buy]
    fb = c.groupby('pool_id').block_number.min()
    x = s[s.is_buy & s.pool_id.isin(fb.index)].copy()
    x = x[x.block_number == x.pool_id.map(fb)]
    x = x[~x.buyer.isin(C4)]
    e = x.groupby('buyer').pool_id.nunique().rename('n_pools_same_block').to_frame()
    e['in_whitelist'] = e.index.isin(set(L[L.kind == 'whitelist'].addr))
    e['gas_funded_by_operator'] = e.index.isin(set(L[L.kind == 'fund'].addr))
    e['tx_to_main'] = x.groupby('buyer').tx_to.agg(lambda v: v.value_counts().index[0])
    allp = s[s.is_buy & s.buyer.isin(e.index)].groupby('buyer').pool_id.nunique()
    e['n_pools_any_24h'] = allp
    e = e.sort_values('n_pools_same_block', ascending=False)
    e.index.name = 'address'
    e.to_csv(f"{DATA}/cluster_extension.csv")
    return e, fb


# ---------------------------------------------------------------- продажи
def sell_flows(R, W):
    l = pd.DataFrame(R['cluster_all']['logs'])
    l['frm'] = '0x' + l.topic1.str[26:]; l['to'] = '0x' + l.topic2.str[26:]
    t = txdf(R['cluster_all']).set_index('hash')
    l['tx_to'] = l.transaction_hash.map(t['to']); l['ts'] = l.transaction_hash.map(t['ts'])
    o = l[l.frm.isin(C4)].copy()
    o['dest_kind'] = np.where(o.to.isin(W), 'кошелёк фермы (прямой transfer)', o.to)
    rows = []
    for (a, dk, tt), g in o.groupby(['frm', 'dest_kind', 'tx_to']):
        rows.append(dict(cluster_addr=a, flow='token_out', dest=dk, via_tx_to=tt, n=len(g), first_utc=pd.to_datetime(g.ts.min(), unit='s'),
                         last_utc=pd.to_datetime(g.ts.max(), unit='s'), example_tx=TX + g.transaction_hash.iloc[0]))
    tx = txdf(R['cluster_all'])
    for a in C4:
        outv = tx[(tx['from'] == a) & (tx.v > 0)]
        rows.append(dict(cluster_addr=a, flow='eth_out_toplevel', dest='—', via_tx_to='—', n=len(outv), first_utc=None, last_utc=None,
                         example_tx='нет исходящих переводов ETH (value>0)'))
    rows.append(dict(cluster_addr='все 4', flow='eth_proceeds', dest=ROUTER_NEW, via_tx_to=ROUTER_NEW, n=1, first_utc=None, last_utc=None,
                     example_tx=TX + '0xd371707f892173f37f93d5f5167ccd79507a4361faa8f4f61d5cfe93a64c4673'))
    rows.append(dict(cluster_addr='все 4', flow='eth_for_buy', dest='PoolManager через 0xd6145b2d', via_tx_to=ROUTER_NEW, n=1, first_utc=None,
                     last_utc=None, example_tx=TX + '0x44f2c58c2d8fa3d1e5f9d0e58b02edd5368a1d9784ff1043bba11db0719b1fd0'))
    sf = pd.DataFrame(rows)
    sf.to_csv(f"{DATA}/sell_flows.csv", index=False)
    return sf


# ---------------------------------------------------------------- шаг 4: конкуренты
def competitors(s, W, fb_block, nh):
    eth = pd.read_csv('/home/user/newlistings/data/step1/eth_usd_hourly.csv').set_index('hour').eth_usd
    pools = fb_block.index
    x = s[s.pool_id.isin(pools)].sort_values(['pool_id', 'block_number', 'tx_index', 'log_index'])
    c = x[x.buyer.isin(C4) & x.is_buy].groupby('pool_id').first()[['block_number', 'tx_index', 'timestamp']]
    x = x.join(c, on='pool_id', rsuffix='_c')
    after = (x.block_number > x.block_number_c) | ((x.block_number == x.block_number_c) & (x.tx_index > x.tx_index_c))
    win = x[x.is_buy & after & (x.timestamp <= x.timestamp_c + 10) & ~x.buyer.isin(C4)]
    last = x.groupby('pool_id').sqrtPriceX96.last().map(lambda v: (int(v) / 2 ** 96) ** 2)
    pairs = win[['buyer', 'pool_id']].drop_duplicates()
    sw = x.merge(pairs, on=['buyer', 'pool_id'])
    g = sw.groupby(['buyer', 'pool_id']).agg(eth_net=('amount0_f', 'sum'), tok_net=('amount1_f', 'sum'), t0=('timestamp', 'min'),
                                             spent=('amount0_f', lambda v: -v[v < 0].sum()), n_sells=('is_buy', lambda v: int((~v).sum())))
    g = g.reset_index()
    g['P'] = g.pool_id.map(last)
    g['tok_net'] = g.tok_net.clip(lower=0)
    # открытая позиция: по последней цене пула в 24 ч, но 0, если создатель снял ликвидность в пределах 24 ч
    # (после снятия одностороннего LP продать токен в этом пуле нельзя)
    removed24 = (nh.rem_ts - nh.timestamp <= 86400).reindex(g.pool_id).fillna(False).values
    g['mark_last_eth'] = g.tok_net / g.P / 1e18
    g['mark_eth'] = np.where(removed24, 0.0, g.mark_last_eth)
    g['pnl_eth'] = g.eth_net / 1e18 + g.mark_eth
    g['pnl_eth_mark_last'] = g.eth_net / 1e18 + g.mark_last_eth
    g['usd'] = g.t0.map(lambda t: eth.get(t - t % 3600, np.nan))
    g['pnl_usd'] = g.pnl_eth * g.usd
    g['pnl_usd_mark_last'] = g.pnl_eth_mark_last * g.usd
    g['spent_usd'] = g.spent / 1e18 * g.usd
    r = g.groupby('buyer').agg(n_pools=('pool_id', 'nunique'), pnl_usd_sum=('pnl_usd', 'sum'), pnl_usd_median=('pnl_usd', 'median'),
                               spent_usd_sum=('spent_usd', 'sum'), share_profit=('pnl_usd', lambda v: (v > 0).mean()),
                               share_exited=('n_sells', lambda v: (v > 0).mean()),
                               pnl_usd_sum_mark_last=('pnl_usd_mark_last', 'sum'))
    r['farm_wallet'] = r.index.isin(W)
    d = win.groupby('buyer').apply(lambda z: (z.timestamp - z.timestamp_c).median(), include_groups=False)
    r['median_delay_s'] = d
    r['roi_sum'] = r.pnl_usd_sum / r.spent_usd_sum
    r = r.sort_values('n_pools', ascending=False)
    r.index.name = 'address'
    r.to_csv(f"{DATA}/competitors.csv")
    return r, g


# ---------------------------------------------------------------- шаг 6: сигналы
def launch_signals(nh, op, s, W):
    c = s[s.buyer.isin(C4) & s.is_buy].groupby('pool_id').agg(cl_block=('block_number', 'min'), cl_ts=('timestamp', 'min'))
    f = s[s.tx_from.isin(W) & s.is_buy].groupby('pool_id').agg(farm_block=('block_number', 'min'), farm_ts=('timestamp', 'min'))
    ext = s[~s.tx_from.isin(W) & s.is_buy].groupby('pool_id').agg(ext_block=('block_number', 'min'), ext_ts=('timestamp', 'min'))
    z = op.join(c).join(f).join(ext)
    z['fund_to_deploy_s'] = z.deploy_ts - z.creator_funding_ts
    z['deploy_to_init_s'] = z.timestamp - z.deploy_ts; z['deploy_to_init_blocks'] = z.block - z.deploy_block
    z['init_to_cl4_s'] = z.cl_ts - z.timestamp; z['init_to_cl4_blocks'] = z.cl_block - z.block
    z['init_to_farm_s'] = z.farm_ts - z.timestamp; z['init_to_farm_blocks'] = z.farm_block - z.block
    z['init_to_first_external_buy_s'] = z.ext_ts - z.timestamp
    z['init_to_lp_remove_s'] = z.rem_ts - z.timestamp
    cols = ['cl4', 'farm', 'token', 'deployer', 'deploy_tx', 'deploy_block', 'tx_from', 'tx_hash', 'block', 'creator_funded_by', 'creator_funding_tx',
            'code_hash', 'code_len', 'L0', 'tl', 'tu', 'tick', 'fund_to_deploy_s', 'deploy_to_init_s', 'deploy_to_init_blocks', 'cl_block',
            'init_to_cl4_s', 'init_to_cl4_blocks', 'farm_block', 'init_to_farm_s', 'init_to_farm_blocks', 'init_to_first_external_buy_s',
            'init_to_lp_remove_s', 'half']
    out = z.reset_index()[['pool_id'] + cols].rename(columns={'tx_from': 'pool_creator', 'tx_hash': 'init_tx', 'block': 'init_block'})
    out = out.sort_values(['cl4', 'init_block'], ascending=[False, True])
    out.to_csv(f"{DATA}/launch_signals.csv", index=False)
    return out


def filter_eval(nh):
    tmpl = set(nh[nh.farm].code_len.value_counts().index[:2])
    F = {
        'F1 PositionManager + fee 0,01 % / tickSpacing 1': nh.pm & nh.f100,
        'F2 = F1 + init и mint в одной tx + односторонний диапазон от тика init до края': nh.T1,
        'F3 размер байткода токена = шаблон фермы (4844 или 6997 байт)': nh.code_len.isin(tmpl),
        'F4 создатель пула получил ETH через контракт оператора 0xf4ff…27db': nh.creator_paid,
        'F5 = F2 и F4': nh.T1 & nh.creator_paid,
        'F6 = F2 и F3': nh.T1 & nh.code_len.isin(tmpl),
    }
    rows = []
    for name, f in F.items():
        for lab_name, lab in (('куплен 4 адресами кластера', nh.cl4), ('торговала ферма оператора', nh.farm)):
            tp = int((f & lab).sum()); fp = int((f & ~lab).sum()); fn = int((~f & lab).sum())
            rows.append(dict(filter=name, label=lab_name, matched=int(f.sum()), TP=tp, FP=fp, FN=fn,
                             precision=round(tp / max(tp + fp, 1), 3), recall=round(tp / max(tp + fn, 1), 3), universe=len(nh)))
    fe = pd.DataFrame(rows)
    fe.to_csv(f"{DATA}/filter_eval.csv", index=False)
    return fe


def main():
    R = load_raw()
    s, P, ml = local()
    L = operator_lists(R)
    W = set(L.addr)
    fc, fb = build_funding_chain(R, L)
    pay = payouts(R)
    nh = pool_features(s, P, ml, W, pay)
    op, cl_out, direct = creator_links(R, nh, pay, s, W)
    e, fbb = extension(s, W, L)
    sf = sell_flows(R, W)
    comp, g = competitors(s, W, fbb, nh)
    g.to_csv(f"{D}/competitor_pairs.csv", index=False)
    ls = launch_signals(nh, op, s, W)
    fe = filter_eval(nh)
    # сводка для документа
    farm_pools = nh[nh.farm].index
    x = s[s.pool_id.isin(farm_pools) & (s.quote == 'ETH')]   # ETH-котировка: amount0 = ETH (40 WETH-пулов исключены из сумм)
    xf = x.tx_from.isin(W)
    summ = dict(
        whitelist=int(L[L.kind == 'whitelist'].addr.nunique()), gas_funded=int(L[L.kind == 'fund'].addr.nunique()),
        router_users=int(s[s.tx_to == ROUTER_NEW].tx_from.nunique()),
        router_users_in_wl=int(len(set(s[s.tx_to == ROUTER_NEW].tx_from) & W)),
        router_swaps=int((s.tx_to == ROUTER_NEW).sum()), all_swaps=len(s),
        farm_pools=int(len(farm_pools)), farm_pools_eth_quote=int(x.pool_id.nunique()), cl4_pools=int(nh.cl4.sum()), op_pools_no_farm=int((nh.creator_paid & ~nh.farm).sum()),
        farm_swap_share=float(xf.mean()), farm_eth_vol_share=float(x[xf].amount0_f.abs().sum() / x.amount0_f.abs().sum()),
        ext_buyers_median=float(x[~xf & x.is_buy].groupby('pool_id').buyer.nunique().reindex(x.pool_id.unique()).fillna(0).median()),
        farm_buy_eth=float(-x[xf & (x.amount0_f < 0)].amount0_f.sum() / 1e18), ext_buyers_total=int(x[~xf & x.is_buy].buyer.nunique()),
        farm_buyers_median=float(x[xf & x.is_buy].groupby('pool_id').buyer.nunique().median()),
        ext_net_eth_in=float(-x[~xf].amount0_f.sum() / 1e18), ext_spent_eth=float(-x[~xf & (x.amount0_f < 0)].amount0_f.sum() / 1e18),
        direct_cluster_creator_tx=direct,
        deployer_is_creator=float(cl_out.deployer_is_creator.mean()), remover_is_creator=float(cl_out.remover_is_creator.mean()),
        payout_kind=cl_out.payout_to_kind.value_counts().to_dict(),
        creator_to_treasury_eth=float(cl_out.to_treasury_eth.sum()), creator_payout_eth=float(cl_out.creator_payout_eth.sum()),
        hs_requests=NREQ[0],
    )
    json.dump(summ, open(f"{D}/summary.json", 'w'), indent=1, default=str)
    print(json.dumps(summ, indent=1, default=str))


if __name__ == '__main__':
    main()
