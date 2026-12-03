"""Funding-scanner market-data proxy. PUBLIC market data only, fixed exchange allowlist, key-protected."""
import asyncio, math, os, random, re, secrets, time
from collections import deque

CACHE_TTL = float(os.getenv('CACHE_TTL', '8'))
RATE_PER_MIN = int(os.getenv('RATE_PER_MIN', '120'))
MIN_VOL = float(os.getenv('BINGX_MIN_VOL', '1000000'))
UA = 'Mozilla/5.0 (compatible; funding-scanner-proxy/1.0)'
HOURS = [0.5, 1, 2, 3, 4, 6, 8, 12, 24]
START = time.time()

def cfg(): return os.getenv('PROXY_KEY', ''), os.getenv('ALLOWED_ORIGIN', '*')
def now_ms(): return int(time.time() * 1000)
def f(x):
    try:
        v = float(x); return v if math.isfinite(v) else 0.0
    except (TypeError, ValueError): return 0.0
def snap(h):
    for a in HOURS:
        if abs(h - a) < 0.02: return a
    return 0
def grid_next(ih): p = ih * 3600000; return int(math.ceil((now_ms() + 1000) / p) * p)
def cut(s, suf): return s[:-len(suf)] if isinstance(s, str) and len(s) > len(suf) and s.endswith(suf) else ''
def row(coin, rate, ih, nxt, price, vol):
    return {'coin': coin, 'rate': f(rate), 'ih': f(ih), 'next': int(f(nxt)), 'price': f(price), 'vol': f(vol)}

class UpErr(Exception):
    def __init__(s, kind, msg, status=0, retry_after=0):
        super().__init__(msg); s.kind, s.msg, s.status, s.retry_after = kind, msg, status, retry_after
def need(c, msg):
    if not c: raise UpErr('api_error', msg)

def classify(code, text='', headers=None):
    """HTTP status -> None (ok) or UpErr. Exchange restrictions are reported, never bypassed."""
    if code < 400: return None
    ra = int(f((headers or {}).get('retry-after')))
    if code in (429, 418): return UpErr('rate_limited', 'HTTP %d from exchange (rate limit)' % code, code, ra)
    if code in (403, 451): return UpErr('region_blocked', 'HTTP %d - exchange refuses requests from this server location/IP' % code, code)
    if code >= 500: return UpErr('unavailable', 'HTTP %d - exchange API down or in maintenance' % code, code)
    return UpErr('api_error', 'HTTP %d: %s' % (code, (text or '')[:120]), code)

class Fetcher:
    """httpx GET with timeouts and one retry for transient failures (timeouts, network, 5xx)."""
    def __init__(s, transport=None):
        import httpx
        s.hx = httpx
        s.c = httpx.AsyncClient(timeout=httpx.Timeout(10, connect=5), headers={'User-Agent': UA, 'Accept': 'application/json'},
                                transport=transport, limits=httpx.Limits(max_connections=20))
    async def __call__(s, url, params=None):
        host = re.sub(r'^https://([^/]+).*', r'\1', url); last = None
        for i in range(2):
            try: r = await s.c.get(url, params=params)
            except s.hx.TimeoutException: last = UpErr('timeout', 'timeout contacting ' + host)
            except s.hx.HTTPError as e: last = UpErr('unavailable', 'network error contacting %s: %s' % (host, type(e).__name__))
            else:
                e = classify(r.status_code, r.text, r.headers)
                if e is None:
                    try: return r.json()
                    except ValueError: raise UpErr('api_error', 'exchange returned invalid JSON')
                if e.kind != 'unavailable': raise e
                last = e
            await asyncio.sleep(0.4 * (i + 1) + random.random() * 0.3)
        raise last

STATIC = {}
async def cached(key, ttl, fn):
    v = STATIC.get(key)
    if v and time.time() - v[0] < ttl: return v[1]
    r = await fn(); STATIC[key] = (time.time(), r); return r
async def opt(co):
    try: return await co
    except UpErr as e:
        if e.kind == 'rate_limited': raise
        return None
def lst(x, msg): need(isinstance(x, list), msg); return x

# ------------------------------ exchange adapters (official public endpoints) ------------------------------
async def ex_binance(g):
    B = 'https://fapi.binance.com/fapi/v1/'
    pi, tk, fi = await asyncio.gather(g(B + 'premiumIndex'), g(B + 'ticker/24hr'), cached('bn_fi', 1800, lambda: g(B + 'fundingInfo')))
    lst(pi, 'Binance premiumIndex: unexpected response'); lst(tk, 'Binance ticker: unexpected response')
    vol = {x.get('symbol'): f(x.get('quoteVolume')) for x in tk}
    iv = {x.get('symbol'): f(x.get('fundingIntervalHours')) for x in fi if f(x.get('fundingIntervalHours')) > 0} if isinstance(fi, list) else {}
    return [row(c, x.get('lastFundingRate'), iv.get(x['symbol'], 8), x.get('nextFundingTime'), x.get('markPrice'), vol.get(x['symbol'], 0))
            for x in pi if (c := cut(x.get('symbol'), 'USDT'))]

async def ex_bybit(g):
    j = await g('https://api.bybit.com/v5/market/tickers', {'category': 'linear'})
    if j.get('retCode') in (10006, 10018): raise UpErr('rate_limited', 'Bybit ' + str(j.get('retMsg')), 429)
    need(j.get('retCode') == 0, 'Bybit ' + str(j.get('retMsg')))
    return [row(c, x['fundingRate'], f(x.get('fundingIntervalHour')) or 8, x.get('nextFundingTime'), f(x.get('markPrice')) or f(x.get('lastPrice')), x.get('turnover24h'))
            for x in lst(j['result']['list'], 'Bybit: unexpected response') if (c := cut(x.get('symbol'), 'USDT')) and x.get('fundingRate') not in ('', None)]

async def ex_gate(g):
    G = 'https://api.gateio.ws/api/v4/futures/usdt/'
    cs, ts = await asyncio.gather(g(G + 'contracts'), g(G + 'tickers'))
    lst(cs, 'Gate contracts: unexpected response'); lst(ts, 'Gate tickers: unexpected response')
    vol = {x.get('contract'): f(x.get('volume_24h_quote')) for x in ts}
    return [row(c, x.get('funding_rate'), (f(x.get('funding_interval')) or 28800) / 3600, f(x.get('funding_next_apply')) * 1000, x.get('mark_price'), vol.get(x['name'], 0))
            for x in cs if (c := cut(x.get('name'), '_USDT')) and not x.get('in_delisting')]

async def ex_mexc(g):
    M = 'https://contract.mexc.com/api/v1/contract/'
    fr, tk = await asyncio.gather(g(M + 'funding_rate'), g(M + 'ticker'))
    for j in (fr, tk): need(isinstance(j, dict) and j.get('success') is not False and isinstance(j.get('data'), list), 'MEXC: %s' % (j.get('message') if isinstance(j, dict) else 'unexpected response'))
    t = {x.get('symbol'): x for x in tk['data']}
    return [row(c, x.get('fundingRate'), f(x.get('collectCycle')) or 8, x.get('nextSettleTime'), f(t.get(x['symbol'], {}).get('fairPrice')) or f(t.get(x['symbol'], {}).get('lastPrice')), t.get(x['symbol'], {}).get('amount24'))
            for x in fr['data'] if (c := cut(x.get('symbol'), '_USDT'))]

async def ex_okx(g):
    O = 'https://www.okx.com/api/v5/'
    fr, tk = await asyncio.gather(g(O + 'public/funding-rate', {'instId': 'ANY'}), g(O + 'market/tickers', {'instType': 'SWAP'}))
    for j in (fr, tk):
        if j.get('code') == '50011': raise UpErr('rate_limited', 'OKX ' + str(j.get('msg')), 429)
        need(j.get('code') == '0' and isinstance(j.get('data'), list), 'OKX %s: %s' % (j.get('code'), j.get('msg')))
    t = {x.get('instId'): x for x in tk['data']}; out = []
    for x in fr['data']:
        c = cut(x.get('instId'), '-USDT-SWAP')
        if not c: continue
        fund, nxt = f(x.get('fundingTime')), f(x.get('nextFundingTime')); k = t.get(x['instId'], {}); last = f(k.get('last'))
        out.append(row(c, x.get('fundingRate'), snap((nxt - fund) / 3600000) or 8, fund, last, f(k.get('volCcy24h')) * last))
    return out

async def ex_kucoin(g):
    j = await g('https://api-futures.kucoin.com/api/v1/contracts/active'); now = now_ms()
    need(isinstance(j, dict) and j.get('code') == '200000' and isinstance(j.get('data'), list), 'KuCoin %s: %s' % (j.get('code'), j.get('msg')))
    return [row('BTC' if x.get('baseCurrency') == 'XBT' else x.get('baseCurrency'), x['fundingFeeRate'], f(x.get('fundingRateGranularity')) / 3600000 or 8,
                now + f(x.get('nextFundingRateTime')), x.get('markPrice'), x.get('turnoverOf24h'))
            for x in j['data'] if cut(x.get('symbol'), 'USDTM') and x.get('fundingFeeRate') is not None]

BX = 'https://open-api.bingx.com/openApi/swap/v2/quote/'
BX_IV = {}
async def ex_bingx(g):
    pi, tk = await asyncio.gather(g(BX + 'premiumIndex'), g(BX + 'ticker'))
    for j in (pi, tk): need(isinstance(j, dict) and j.get('code') == 0 and isinstance(j.get('data'), list), 'BingX %s: %s' % (j.get('code'), j.get('msg')))
    vol = {x.get('symbol'): f(x.get('quoteVolume')) for x in tk['data']}; now = now_ms(); items, todo = [], []
    def iv(sym, h, nx):
        if h > 0: return h
        c = BX_IV.get(sym)
        return c[0] if c and now - c[1] < 1800000 and (nx - now) / 3600000 <= c[0] + 0.02 else 0
    for x in pi['data']:
        sym = x.get('symbol', ''); c = cut(sym, '-USDT')
        if not c: continue
        nx = f(x.get('nextFundingTime')); h = f(x.get('fundingIntervalHours')) or f(x.get('fundingIntervalHour'))
        items.append((x, c, h, nx))
        if iv(sym, h, nx) <= 0 and vol.get(sym, 0) >= MIN_VOL: todo.append(sym)
    sem = asyncio.Semaphore(5); deadline = time.time() + 8
    async def look(sym):
        async with sem:
            if time.time() > deadline: return
            j = await opt(g(BX + 'fundingRate', {'symbol': sym, 'limit': 3}))
            t = sorted([f(r.get('fundingTime')) for r in (j or {}).get('data') or [] if f(r.get('fundingTime')) > 0], reverse=True)
            h = snap((t[0] - t[1]) / 3600000) if len(t) >= 2 else 0
            if h > 0: BX_IV[sym] = (h, now_ms())
            await asyncio.sleep(0.1)
    await asyncio.gather(*[look(s) for s in todo])
    out, missing = [], 0
    for x, c, h, nx in items:
        h = iv(x['symbol'], h, nx)
        if h <= 0:
            if vol.get(x['symbol'], 0) >= MIN_VOL: missing += 1
            continue
        out.append(row(c, x.get('lastFundingRate'), h, nx, x.get('markPrice'), vol.get(x['symbol'], 0)))
    need(out or not items, 'BingX: funding interval lookup failed for every symbol')
    return out, ('%d liquid symbols skipped until their funding interval is learned (fills in over the next scans)' % missing if missing else None)

CX = 'https://api.coinex.com/v2/futures/'
async def cx(g, p, params=None):
    j = await g(CX + p, params)
    need(isinstance(j, dict) and j.get('code') == 0 and isinstance(j.get('data'), list), 'CoinEx: %s' % (j.get('message') if isinstance(j, dict) else 'unexpected response'))
    return j['data']
async def cx_all(g, p):
    try:
        d = await cx(g, p)
        if d: return d
    except UpErr as e:
        if e.kind == 'rate_limited': raise
    names = [m['market'] for m in await cx(g, 'market') if cut(str(m.get('market', '')), 'USDT')]
    sem = asyncio.Semaphore(4)
    async def one(c):
        async with sem: return await cx(g, p, {'market': c})
    out = []
    for r in await asyncio.gather(*[one(','.join(names[i:i + 10])) for i in range(0, len(names), 10)]): out += r
    return out
async def ex_coinex(g):
    fr, tk = await asyncio.gather(cx_all(g, 'funding-rate'), cx_all(g, 'ticker')); t = {x.get('market'): x for x in tk}; out = []
    for x in fr:
        c = cut(str(x.get('market')), 'USDT')
        if not c: continue
        nx, lt = f(x.get('next_funding_time')), f(x.get('latest_funding_time')); ih = snap((nx - lt) / 3600000) if lt > 0 and nx > lt else 0
        r = x.get('next_funding_rate'); r = r if r not in (None, '') else x.get('latest_funding_rate'); k = t.get(x['market'], {})
        out.append(row(c, r, ih or 8, nx if nx > 0 else grid_next(ih or 8), f(x.get('mark_price')) or f(k.get('mark_price')) or f(k.get('last')), k.get('value')))
    return out

async def ex_bitget(g):
    B = 'https://api.bitget.com/api/v2/mix/market/'; P = {'productType': 'USDT-FUTURES'}
    tk, ct, cf = await asyncio.gather(g(B + 'tickers', P), opt(cached('bg_ct', 1800, lambda: g(B + 'contracts', P))), opt(g(B + 'current-fund-rate', P)))
    need(isinstance(tk, dict) and tk.get('code') == '00000' and isinstance(tk.get('data'), list), 'Bitget %s: %s' % (tk.get('code'), tk.get('msg')))
    fi = {x.get('symbol'): f(x.get('fundInterval')) for x in (ct or {}).get('data') or [] if f(x.get('fundInterval')) > 0}
    cr = {x.get('symbol'): x for x in (cf or {}).get('data') or []}
    need(fi or cr, 'Bitget: funding interval data unavailable'); out = []
    for x in tk['data']:
        c = cut(x.get('symbol'), 'USDT')
        if not c or x.get('fundingRate') in ('', None): continue
        q = cr.get(x['symbol'], {}); ih = f(q.get('fundingRateInterval')) or fi.get(x['symbol'], 0)
        if ih <= 0: continue
        nx = f(q.get('nextUpdate')); r = q.get('fundingRate') if q.get('fundingRate') not in ('', None) else x['fundingRate']
        out.append(row(c, r, ih, nx if nx > 0 else grid_next(ih), f(x.get('markPrice')) or f(x.get('lastPr')), x.get('usdtVolume')))
    return out

EXCHANGES = {'binance': ex_binance, 'bybit': ex_bybit, 'gate': ex_gate, 'mexc': ex_mexc, 'okx': ex_okx, 'kucoin': ex_kucoin, 'bingx': ex_bingx, 'coinex': ex_coinex, 'bitget': ex_bitget}

# ------------------------------ cache, single-flight, cooldown, status ------------------------------
class Slot:
    def __init__(s): s.data = None; s.ts = s.cool = s.ok_ts = s.err_ts = 0; s.lat = s.fails = 0; s.err = s.kind = s.warn = None; s.lock = asyncio.Lock()
SLOTS = {k: Slot() for k in EXCHANGES}
STATS = {'requests': 0, 'upstream_calls': 0, 'upstream_errors': 0, 'rate_limited': 0}

def clean(rows):
    best = {}
    for r in rows:
        if not r['coin'] or r['price'] <= 0 or r['ih'] <= 0: continue
        if r['coin'] not in best or r['vol'] > best[r['coin']]['vol']: best[r['coin']] = r
    return sorted(best.values(), key=lambda r: r['coin'])

async def get_ex(name, g):
    s = SLOTS[name]
    if s.data is not None and time.time() - s.ts < CACHE_TTL: return s, True
    async with s.lock:
        if s.data is not None and time.time() - s.ts < CACHE_TTL: return s, True
        if s.cool > time.time(): raise UpErr('rate_limited', 'exchange rate limit - cooling down', 429, math.ceil(s.cool - time.time()))
        STATS['upstream_calls'] += 1; t0 = time.perf_counter()
        try:
            res = await asyncio.wait_for(EXCHANGES[name](g), 45)
            rows, warn = res if isinstance(res, tuple) else (res, None); rows = clean(rows)
            need(rows, 'exchange returned no usable symbols')
        except Exception as ex:
            e = ex if isinstance(ex, UpErr) else UpErr('timeout', 'exchange did not answer within 45s') if isinstance(ex, asyncio.TimeoutError) else UpErr('api_error', 'unexpected response format: %r' % (ex,))
            s.fails += 1; s.err, s.kind, s.err_ts = e.msg, e.kind, time.time(); STATS['upstream_errors'] += 1
            if e.kind == 'rate_limited': s.cool = time.time() + max(e.retry_after, min(300, 20 * 2 ** min(s.fails, 4)))
            raise e
        s.data, s.ts, s.ok_ts, s.fails, s.err, s.kind, s.warn, s.lat = rows, time.time(), time.time(), 0, None, None, warn, int((time.perf_counter() - t0) * 1000)
        return s, False

LIM = {}
def limited(ip):
    q = LIM.setdefault(ip, deque()); t = time.time()
    while q and q[0] < t - 60: q.popleft()
    if len(q) >= RATE_PER_MIN: return int(60 - (t - q[0])) + 1
    q.append(t); return 0
def err_body(kind, msg, ex=None, **kw): return {'ok': False, 'error': dict({'kind': kind, 'message': msg, 'exchange': ex}, **kw)}
HTTP = {'rate_limited': 429, 'timeout': 504, 'unauthorized': 401, 'bad_request': 400}

async def one_ex(name, g, market=False):
    try: s, hit = await get_ex(name, g)
    except UpErr as e:
        return HTTP.get(e.kind, 502), err_body(e.kind, e.msg, name, upstream_status=e.status, retry_after=e.retry_after)
    d = [{'coin': r['coin'], 'price': r['price'], 'vol': r['vol']} for r in s.data] if market else s.data
    return 200, {'ok': True, 'exchange': name, 'fetched_at': int(s.ts * 1000), 'latency_ms': s.lat, 'count': len(d), 'cached': hit, 'warning': s.warn, 'data': d}

async def handle(path, exchange, key, ip, g):
    """Framework-independent request handler -> (status, json body, headers)."""
    STATS['requests'] += 1
    if path == 'health':
        return 200, {'ok': True, 'service': 'funding-scanner-proxy', 'time': now_ms(), 'uptime_s': int(time.time() - START)}, {}
    k = cfg()[0]
    if not k or not key or not secrets.compare_digest(key.encode(), k.encode()): return 401, err_body('unauthorized', 'missing or invalid key'), {}
    ra = limited(ip)
    if ra: STATS['rate_limited'] += 1; return 429, err_body('rate_limited', 'proxy rate limit exceeded', retry_after=ra), {'Retry-After': str(ra)}
    if path == 'status':
        return 200, {'ok': True, 'stats': STATS, 'exchanges': {n: {'ok': s.ok_ts > 0 and s.fails == 0, 'last_ok': int(s.ok_ts * 1000), 'latency_ms': s.lat, 'symbols': len(s.data or []), 'fails': s.fails, 'last_error': s.err, 'error_kind': s.kind,
                      'cooldown_s': max(0, int(s.cool - time.time()))} for n, s in SLOTS.items()}}, {}
    if path == 'exchanges': return 200, {'ok': True, 'exchanges': list(EXCHANGES)}, {}
    if path not in ('funding', 'market'): return 404, err_body('bad_request', 'unknown endpoint'), {}
    mk = path == 'market'
    if exchange:
        if exchange not in EXCHANGES: return 400, err_body('bad_request', 'unsupported exchange: %s' % re.sub(r'[^\w-]', '', exchange)[:20]), {}
        st, body = await one_ex(exchange, g, mk); return st, body, ({'Retry-After': str(body['error']['retry_after'])} if st == 429 and body['error'].get('retry_after') else {})
    names = list(EXCHANGES); res = await asyncio.gather(*[one_ex(n, g, mk) for n in names])
    return 200, {'ok': True, 'exchanges': {n: b for n, (st, b) in zip(names, res)}}, {}

def create_app(fetcher=None):
    from fastapi import FastAPI, Request
    from fastapi.responses import JSONResponse
    from fastapi.middleware.cors import CORSMiddleware
    g = fetcher or Fetcher()
    app = FastAPI(title='Funding Scanner Proxy', docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(CORSMiddleware, allow_origins=[cfg()[1]], allow_methods=['GET'], allow_headers=['*'], expose_headers=['Retry-After'])
    async def respond(path, r, exchange=None):
        ip = r.headers.get('cf-connecting-ip') or (r.client.host if r.client else '?')
        try: st, body, h = await handle(path, exchange, r.query_params.get('key') or r.headers.get('x-proxy-key', ''), ip, g)
        except Exception as e: st, body, h = 500, err_body('internal', repr(e)[:200]), {}
        return JSONResponse(body, status_code=st, headers=h)  # always JSON + CORS headers, so the browser can show the real error
    @app.get('/')
    async def root(r: Request): return await respond('health', r)
    @app.get('/health')
    async def health(r: Request): return await respond('health', r)
    @app.get('/status')
    async def status(r: Request): return await respond('status', r)
    @app.get('/exchanges')
    async def exchanges(r: Request): return await respond('exchanges', r)
    @app.get('/funding')
    async def funding(r: Request, exchange: str = ''): return await respond('funding', r, exchange.lower() or None)
    @app.get('/market')
    async def market(r: Request, exchange: str = ''): return await respond('market', r, exchange.lower() or None)
    return app
