"""Read-only Upstox API client, isolated WIP; not yet connected to the UI.

The only credentials accepted are supplied on the server. No orders, user
accounts, token persistence, browser endpoint or Telegram integration.
"""
from collections import deque
from datetime import date, datetime, timedelta
from threading import Lock, local
from contextlib import contextmanager
from urllib.parse import quote
from zoneinfo import ZoneInfo
import gzip, json, math, re, time
import pandas as pd
import numpy as np
import requests

API='https://api.upstox.com'
MASTER='https://assets.upstox.com/market-quote/instruments/exchange/NSE.json.gz'
BSE_MASTER='https://assets.upstox.com/market-quote/instruments/exchange/BSE.json.gz'
GLOBAL_MASTER='https://assets.upstox.com/market-quote/instruments/exchange/global.json.gz'
GLOBAL_INDICES={'S&P 500':('S&P','^GSPC'),'Dow Jones':('DOW JONES','^DJI'),'FTSE 100':('FTSE 100','^FTSE'),'DAX':('DAX','^GDAXI'),'Nikkei 225':('NIKKEI 225','^N225'),'Hang Seng':('HANG SENG','^HSI')}
IST=ZoneInfo('Asia/Kolkata')
KEY=re.compile(r'^(?:NSE_EQ\|[A-Z0-9]{6,20}|NSE_INDEX\|[A-Za-z0-9 &.\-]{1,60}|BSE_INDEX\|SENSEX|GLOBAL_INDEX\|\^(?:GSPC|DJI|FTSE|GDAXI|N225|HSI))$')
SYMBOL=re.compile(r'^[A-Z0-9][A-Z0-9&._-]{0,39}$')

class UpstoxError(Exception):
    pass

class RateLimiter:
    """Conservative shared sliding-window limits; never log or expose credentials."""
    def __init__(self, clock=time.monotonic, sleep=time.sleep, max_foreground_wait=10):
        self.clock=clock; self.sleep=sleep; self.lock=Lock(); self.requests=deque(); self.context=local(); self.blocked_until=0.0; self.max_foreground_wait=max_foreground_wait
        self.limits=((1,6),(60,250),(1800,1600))
        # Leave slots for deadline-sensitive quote/status checks. This is a
        # process-local conservative budget, not a cross-process guarantee.
        self.background_limits=((1,5),(60,240),(1800,1500))
        self.bg_blocked_until=0.0;self.bg_strikes=0;self.bg_last_strike=0.0
    @contextmanager
    def background(self,stop=None):
        prev=getattr(self.context,'background',None);self.context.background=(True,stop)
        try:yield
        finally:self.context.background=prev
    def block_for(self,seconds=1800):
        # A single provider 429 pauses all in-process clients conservatively.
        with self.lock:self.blocked_until=max(self.blocked_until,self.clock()+seconds)
    def on_429(self):
        """Provider 429 handling. A 429 caused by background history/5m bootstrap used to
        freeze every request for 30 minutes, including the live-session heartbeat, which
        made all live prices and indicators disappear. Background 429s now pause only
        background traffic (120 s, doubling to 900 s on repeats); a foreground 429 keeps
        the conservative global pause, shortened to 300 s."""
        config=getattr(self.context,'background',None)
        with self.lock:
            now=self.clock()
            if config and config[0]:
                if now-self.bg_last_strike>1800:self.bg_strikes=0
                self.bg_strikes+=1;self.bg_last_strike=now
                pause=min(900,120*(2**(self.bg_strikes-1)));self.bg_blocked_until=max(self.bg_blocked_until,now+pause)
            else:self.blocked_until=max(self.blocked_until,now+300)
    def cooldown(self):
        # Process-local only. A restart or other app/account can have its own
        # provider budget; the absence of a local pause is not a guarantee.
        with self.lock:return max(0.0,self.blocked_until-self.clock()),bool(self.blocked_until)
    def acquire(self):
        began=self.clock()
        while True:
            config=getattr(self.context,'background',None);bg=bool(config and config[0]);stop=config[1] if bg else None
            if stop is not None and stop.is_set():raise UpstoxError('Local background task stopped')
            with self.lock:
                now=self.clock()
                if now<self.blocked_until or (bg and now<self.bg_blocked_until):raise UpstoxError('Provider rate limit pause (HTTP 429); retry after cooldown')
                while self.requests and now-self.requests[0]>=1800:self.requests.popleft()
                waits=[]
                for span,limit in (self.background_limits if bg else self.limits):
                    active=[t for t in self.requests if now-t<span]
                    if len(active)>=limit:waits.append(span-(now-active[-limit]))
                if not waits:
                    self.requests.append(now);return
                wait=max(waits)+0.01
                if not bg and now-began+wait>self.max_foreground_wait:raise UpstoxError('Local rate budget busy; request not sent')
            if stop is not None:stop.wait(min(wait,0.25))
            else:self.sleep(wait)

RATE_LIMITER=RateLimiter()

def num(x,positive=False):
    if x is None or isinstance(x,(bool,np.bool_)):return None
    try:v=float(x)
    except (TypeError,ValueError):return None
    if not math.isfinite(v) or (positive and v<=0):return None
    return v

def validate_key(key):
    if not isinstance(key,str) or not KEY.fullmatch(key):raise UpstoxError('Invalid or unsupported instrument key')
    return key

def parse_master(rows):
    """Return uniquely mapped NSE cash EQ symbols; ambiguous symbols excluded."""
    if not isinstance(rows,list):raise UpstoxError('Invalid Upstox instrument master')
    found={};duplicates=set()
    for item in rows:
        if not isinstance(item,dict) or item.get('segment')!='NSE_EQ' or item.get('instrument_type')!='EQ':continue
        sym=item.get('trading_symbol');key=item.get('instrument_key')
        if not isinstance(sym,str) or not SYMBOL.fullmatch(sym) or not isinstance(key,str) or not re.fullmatch(r'NSE_EQ\|(?:INE|INF)[A-Z0-9]{9}',key):continue
        # If the master supplies a separate ISIN it must agree with the key.
        isin=item.get('isin')
        if isin is not None and isin!=key.split('|',1)[1]:continue
        if sym in found and found[sym]!=key:duplicates.add(sym)
        else:found[sym]=key
    for sym in duplicates:found.pop(sym,None)
    # A key resolving to several symbols is not independently identifiable.
    reverse={}
    for sym,key in found.items():reverse.setdefault(key,set()).add(sym)
    return {sym:key for sym,key in found.items() if len(reverse[key])==1}

def parse_index_master(rows, wanted):
    """Map requested display names to a unique exact provider index name.

    No fuzzy matching or assumed aliases. Ambiguous or absent names are
    excluded, and the instrument key must agree with the provider name.
    """
    if not isinstance(rows,list) or not isinstance(wanted,(list,tuple)) or len(wanted)>100:raise UpstoxError('Invalid index mapping request')
    if any(not isinstance(x,str) or not x or len(x)>60 or x!=x.strip().upper() for x in wanted) or len(set(wanted))!=len(wanted):raise UpstoxError('Invalid index name')
    choices={x:set() for x in wanted}
    for item in rows:
        if not isinstance(item,dict) or item.get('segment')!='NSE_INDEX' or item.get('instrument_type')!='INDEX':continue
        key=item.get('instrument_key');name=item.get('name')
        if not isinstance(key,str) or not KEY.fullmatch(key) or not key.startswith('NSE_INDEX|') or not isinstance(name,str) or key[10:].strip().upper()!=name.strip().upper():continue
        candidate=name.strip().upper()
        if candidate in choices:choices[candidate].add(key)
    # Both ambiguous names and ambiguous key->multiple-name mappings fail closed.
    single={name:next(iter(keys)) for name,keys in choices.items() if len(keys)==1}
    key_counts={key:sum(value==key for value in single.values()) for key in single.values()}
    return {name:key for name,key in single.items() if key_counts[key]==1}

def parse_candles(body):
    """Normalize provider candle timestamps and OHLCV; reject duplicates/malformed rows."""
    rows=body.get('candles') if isinstance(body,dict) else None
    if not isinstance(rows,list):raise UpstoxError('Invalid candle response')
    values=[];seen=set()
    for r in rows:
        if not isinstance(r,list) or len(r)<6:raise UpstoxError('Malformed candle')
        try:
            t=pd.Timestamp(r[0]);t=t.tz_convert('Asia/Kolkata') if t.tzinfo else None
        except Exception:t=None
        if t is None or pd.isna(t) or t in seen:raise UpstoxError('Missing, invalid or duplicate candle timestamp')
        seen.add(t);o,h,l,c=[num(v,True) for v in r[1:5]];v=num(r[5])
        if any(x is None for x in (o,h,l,c,v)) or v<0 or h<max(o,l,c) or l>min(o,h,c):raise UpstoxError('Invalid OHLCV candle')
        values.append((t,o,h,l,c,v))
    return pd.DataFrame([r[1:] for r in values],columns=['Open','High','Low','Close','Volume'],index=pd.DatetimeIndex([r[0] for r in values],tz='Asia/Kolkata')).sort_index()

def chain_to_legacy(symbol, records, summarize, fetched_at=None):
    if not isinstance(records,list) or not records:raise UpstoxError('Empty option chain')
    strikes=[];spots=[];expiries=set()
    def side(x):
        if not isinstance(x,dict):return {}
        m=x.get('market_data') or {};g=x.get('option_greeks') or {}
        if not isinstance(m,dict) or not isinstance(g,dict):return {}
        oi=num(m.get('oi'));prev_oi=num(m.get('prev_oi'));ltp=num(m.get('ltp'));prev=num(m.get('close_price'))
        return {'openInterest':oi,'changeinOpenInterest':oi-prev_oi if oi is not None and prev_oi is not None else None,'impliedVolatility':num(g.get('iv')),'lastPrice':ltp,'change':ltp-prev if ltp is not None and prev is not None else None}
    for x in records:
        if not isinstance(x,dict):raise UpstoxError('Malformed option chain')
        strike=num(x.get('strike_price'),True);spot=num(x.get('underlying_spot_price'),True);expiry=x.get('expiry')
        if strike is None or not isinstance(expiry,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',expiry):raise UpstoxError('Missing option strike or expiry')
        if spot is not None:spots.append(spot)
        expiries.add(expiry);strikes.append({'strikePrice':strike,'CE':side(x.get('call_options')),'PE':side(x.get('put_options'))})
    if len(expiries)!=1 or len({x['strikePrice'] for x in strikes})!=len(strikes) or not spots:raise UpstoxError('Ambiguous option chain')
    # A snapshot should have a consistent underlying price across strikes.
    if max(spots)-min(spots)>max(0.05,min(spots)*0.001):raise UpstoxError('Inconsistent option underlying prices')
    result=summarize(symbol,next(iter(expiries)),spots[0],strikes)
    if not result:raise UpstoxError('Unable to summarize option chain')
    result['sum'].update(source='Upstox option-chain REST snapshot',source_time=None,fetched_at=(fetched_at or datetime.now(IST)).strftime('%Y-%m-%d %H:%M:%S IST'))
    return result

class UpstoxReadOnly:
    def __init__(self,token,session=None,limiter=RATE_LIMITER):
        if not isinstance(token,str) or not token.strip() or any(c in token for c in '\r\n'):raise UpstoxError('Upstox Analytics Token is not configured')
        self._token=token.strip();self._session=session or requests.Session();self._limiter=limiter
    def _get(self,path,params=None):
        if not isinstance(path,str) or not path.startswith(('/v2/','/v3/')) or path.startswith('//'):raise UpstoxError('Invalid API path')
        self._limiter.acquire()
        try:r=self._session.get(API+path,params=params,headers={'Authorization':'Bearer '+self._token,'Accept':'application/json'},timeout=(5,20),allow_redirects=False)
        except requests.RequestException:raise UpstoxError('Upstox network error; retry later') from None
        if r.status_code in (401,403):raise UpstoxError('Upstox authentication or permission denied (HTTP %d)'%r.status_code)
        if r.status_code==429:
            handler=getattr(self._limiter,'on_429',None);block=getattr(self._limiter,'block_for',None)
            if callable(handler):handler()
            elif callable(block):block(1800)
            raise UpstoxError('Upstox rate limit reached (HTTP 429); retry later')
        if r.status_code!=200:raise UpstoxError('Upstox returned HTTP %d'%r.status_code)
        try:j=r.json()
        except (ValueError,TypeError):raise UpstoxError('Upstox returned invalid JSON') from None
        if not isinstance(j,dict) or j.get('status')!='success' or 'data' not in j:raise UpstoxError('Upstox returned an invalid response')
        return j['data']
    def _instrument_rows(self,source=MASTER):
        # Only these two fixed public files are permitted. No credentials sent.
        if source not in (MASTER,BSE_MASTER,GLOBAL_MASTER):raise UpstoxError('Invalid instrument master')
        try:r=self._session.get(source,timeout=(5,30),allow_redirects=False)
        except requests.RequestException:raise UpstoxError('Instrument master unavailable') from None
        if r.status_code!=200 or len(r.content)>20_000_000:raise UpstoxError('Instrument master unavailable')
        try:
            # Provider controls this fixed HTTPS endpoint; bound decompressed content.
            import io
            with gzip.GzipFile(fileobj=io.BytesIO(r.content)) as z:payload=z.read(80_000_001)
            if len(payload)>80_000_000:raise ValueError('oversize')
            rows=json.loads(payload)
            if not isinstance(rows,list):raise ValueError("invalid master")
            return rows
        except (ValueError,OSError,EOFError):raise UpstoxError('Invalid instrument master') from None
    def instruments(self):
        return parse_master(self._instrument_rows())
    def market_instruments(self,index_names):
        rows=self._instrument_rows()
        return parse_master(rows),parse_index_master(rows,index_names)
    def bse_sensex_instrument(self):
        """Accept only the unambiguous named BSE index; no guessed key."""
        rows=self._instrument_rows(BSE_MASTER)
        found={row.get('instrument_key') for row in rows if isinstance(row,dict) and row.get('segment')=='BSE_INDEX' and row.get('exchange')=='BSE' and row.get('instrument_type')=='INDEX' and row.get('name')=='BSE SENSEX' and row.get('trading_symbol')=='SENSEX'}
        if found!={'BSE_INDEX|SENSEX'}:raise UpstoxError('BSE Sensex mapping unavailable or ambiguous')
        return next(iter(found))
    def global_indices_instruments(self):
        """Strict whitelisted index names and symbols; unknown aliases omitted."""
        rows=self._instrument_rows(GLOBAL_MASTER);result={}
        for label,(name,symbol) in GLOBAL_INDICES.items():
            matches={r.get('instrument_key') for r in rows if isinstance(r,dict) and r.get('segment')=='GLOBAL_INDEX' and r.get('exchange')=='GLOBAL' and r.get('name')==name and r.get('trading_symbol')==symbol}
            expected='GLOBAL_INDEX|'+symbol
            if matches=={expected}:result[label]=expected
        return result
    def historical(self,key,unit,interval,from_day,to_day):
        validate_key(key)
        if (unit,interval) not in (('minutes',5),('days',1),('weeks',1),('months',1)):raise UpstoxError('Unsupported candle timeframe')
        if not isinstance(from_day,date) or not isinstance(to_day,date) or from_day>to_day:raise UpstoxError('Invalid history date range')
        if unit=='minutes' and (to_day-from_day).days>30:raise UpstoxError('Minute history range too long')
        path=f'/v3/historical-candle/{quote(key,safe="")}/{unit}/{interval}/{to_day.isoformat()}/{from_day.isoformat()}'
        return parse_candles(self._get(path))
    def intraday5(self,key):
        validate_key(key)
        return parse_candles(self._get(f'/v3/historical-candle/intraday/{quote(key,safe="")}/minutes/5'))
    def nse_timings(self,day):
        if not isinstance(day,date) or isinstance(day,datetime):raise UpstoxError('A market date is required')
        data=self._get('/v2/market/timings/'+day.isoformat())
        if not isinstance(data,list):raise UpstoxError('Invalid market timings')
        return data
    def nse_holidays(self):
        """Provider current-year holiday list; no inference about past years."""
        data=self._get('/v2/market/holidays')
        if not isinstance(data,list):raise UpstoxError('Invalid holiday response')
        return data
    def nse_holiday_on(self,day):
        if not isinstance(day,date) or isinstance(day,datetime):raise UpstoxError('A market date is required')
        data=self._get('/v2/market/holidays/'+day.isoformat())
        if not isinstance(data,list) or any(not isinstance(x,dict) for x in data):raise UpstoxError('Invalid holiday response')
        return data
    def nse_status(self):
        data=self._get('/v2/market/status/NSE')
        if not isinstance(data,dict):raise UpstoxError('Invalid market status')
        return data
    def previous_minute_quotes(self,keys):
        """A bounded bulk snapshot, keyed by verified instrument key.

        Endpoint returns the previous minute, not a complete 5-minute bar.
        Missing symbols remain missing; callers must check the timestamp and
        explicitly collect all five minutes before forming a 5m candle.
        """
        if not isinstance(keys,list) or not 1<=len(keys)<=200 or len(set(keys))!=len(keys):raise UpstoxError('Invalid quote batch')
        for key in keys:validate_key(key)
        data=self._get('/v3/market-quote/ohlc',{'instrument_key':','.join(keys),'interval':'I1'})
        if not isinstance(data,dict):raise UpstoxError('Invalid OHLC quote response')
        result={};allowed=set(keys);seen=set()
        for value in data.values():
            if not isinstance(value,dict):continue
            key=value.get('instrument_token')
            if key not in allowed:continue
            if key in seen:raise UpstoxError('Duplicate instrument in OHLC response')
            seen.add(key)
            candle=value.get('prev_ohlc')
            if not isinstance(candle,dict):continue
            result[key]=candle
        return result
    def nearest_expiry(self,key,today=None):
        validate_key(key);today=today or datetime.now(IST).date()
        data=self._get('/v2/option/contract',{'instrument_key':key})
        if not isinstance(data,list):raise UpstoxError('Invalid option contract response')
        expiries=set()
        for item in data:
            if not isinstance(item,dict):continue
            expiry=item.get('expiry')
            if not isinstance(expiry,str):continue
            try:day=date.fromisoformat(expiry)
            except ValueError:continue
            if day>=today:expiries.add(day)
        if not expiries:raise UpstoxError('No active option expiry returned')
        return min(expiries).isoformat()
    def chain(self,symbol,key,summarize,expiry='current_week'):
        validate_key(key)
        if not isinstance(symbol,str) or not SYMBOL.fullmatch(symbol):raise UpstoxError('Invalid symbol')
        if not (expiry in ('current_week','next_week','far_week','current_month','next_month','far_month') or isinstance(expiry,str) and re.fullmatch(r'\d{4}-\d{2}-\d{2}',expiry)):raise UpstoxError('Invalid expiry')
        records=self._get('/v2/option/chain',{'instrument_key':key,'expiry_date':expiry})
        if not isinstance(records,list) or any(not isinstance(x,dict) or x.get('underlying_key')!=key or (re.fullmatch(r'\d{4}-\d{2}-\d{2}',expiry) and x.get('expiry')!=expiry) for x in records):raise UpstoxError('Option chain underlying or expiry did not match request')
        return chain_to_legacy(symbol,records,summarize)

def merge_closed_5m(historical,intraday,now=None):
    """Combine past and today's 5m bars; discard forming/future bars.

    Gaps are intentionally not filled. The caller must validate freshness,
    market sessions and gaps before publishing an indicator.
    """
    now=pd.Timestamp.now(tz='Asia/Kolkata') if now is None else pd.Timestamp(now)
    if now.tzinfo is None:raise UpstoxError('A timezone-aware clock is required')
    now=now.tz_convert('Asia/Kolkata');today=now.date()
    if not all(isinstance(d,pd.DataFrame) and d.index.tz is not None for d in (historical,intraday)):raise UpstoxError('Invalid candle frames')
    a=historical[historical.index.tz_convert('Asia/Kolkata').date<today]
    b=intraday[intraday.index.tz_convert('Asia/Kolkata').date==today]
    bars=pd.concat([a,b]).sort_index()
    if bars.index.has_duplicates:raise UpstoxError('Duplicate 5m candle timestamps')
    bars=bars[bars.index+pd.Timedelta(minutes=5)<=now]
    return bars

def compute_closed_5m(historical,intraday,now,existing_signal5_calc):
    bars=merge_closed_5m(historical,intraday,now)
    result=existing_signal5_calc(bars,now)
    if not isinstance(result,dict):raise UpstoxError('Invalid calculation response')
    return {**result,'source':'Upstox 5m candles; closed bars only'}

def compute_closed_daily(stock,benchmark,expected_date,existing_analyse,symbol=''):
    """Adapt legacy daily rules for an externally verified completed date.

    This preliminary gate checks 200 benchmark sessions, but does not prove
    a complete exchange calendar, provider candle finality, or the full
    historical warm-up required for parity. Never use it alone for alerts.
    """
    if not isinstance(expected_date,date) or isinstance(expected_date,datetime):raise UpstoxError('Verified closed date is required')
    if symbol and (not isinstance(symbol,str) or not SYMBOL.fullmatch(symbol)):raise UpstoxError('Invalid symbol')
    if not all(isinstance(x,pd.DataFrame) and isinstance(x.index,pd.DatetimeIndex) and x.index.tz is not None and not x.index.has_duplicates for x in (stock,benchmark)):raise UpstoxError('Invalid daily candle frames')
    a=stock.copy();b=benchmark.copy();a.index=a.index.tz_convert('Asia/Kolkata');b.index=b.index.tz_convert('Asia/Kolkata')
    a=a[a.index.date<=expected_date].sort_index();b=b[b.index.date<=expected_date].sort_index()
    if len(a)<200 or len(b)<200 or a.index[-1].date()!=expected_date or b.index[-1].date()!=expected_date:raise UpstoxError('Completed daily history unavailable or stale')
    adates=pd.Index(a.index.date);bdates=pd.Index(b.index.date)
    if adates.has_duplicates or bdates.has_duplicates or not set(bdates[-200:]).issubset(set(adates)):raise UpstoxError('Daily history has gaps or duplicate sessions')
    if 'Close' not in b.columns:raise UpstoxError('Benchmark close unavailable')
    a.index=a.index.tz_localize(None);b.index=b.index.tz_localize(None)
    row,_=existing_analyse(symbol,a,b['Close'])
    return {'source':'Upstox daily candles; preliminary completed-session check','bar_date':expected_date.isoformat(),'row':row}
