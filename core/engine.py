from __future__ import annotations
import os,sys,time,threading,uuid,json,math
from datetime import date,timedelta,datetime
from pathlib import Path
import pandas as pd
ROOT=Path(__file__).resolve().parents[1];PROVIDERS=ROOT/'providers'
if str(PROVIDERS) not in sys.path:sys.path.insert(0,str(PROVIDERS))
import upstox_data as u
from upstox_stream import StreamWorker
from .store import Store
from .indicators import enrich
from providers.yahoo_eod import YahooEODWorker
from zoneinfo import ZoneInfo
class MarketEngine:
    def __init__(self,db_path='data/market_terminal.sqlite3'):
        self.store=Store(db_path);self.lock=threading.RLock();self.stop_event=threading.Event();self.worker=StreamWorker();self.client=None;self.token='';self.dataset=uuid.uuid4().hex;self.state='not_configured';self.error='';self.started_at=None;self.universe_count=0;self.history_done=0;self.history_total=0;self.last_history='';self.history_error='';self.last_quote=None;self.history_thread=None;self.start_thread=None;self._last_saved_quote_ms={};self.eod=YahooEODWorker(self._save_eod_rows)
    def start(self,token,universe_csv=None):
        if not token:return {'ok':False,'error':'Configure UPSTOX_ANALYTICS_TOKEN in server secrets or environment.'}
        with self.lock:
            if self.start_thread and self.start_thread.is_alive():return {'ok':True,'state':'starting','symbols':self.universe_count}
            if self.state in ('running','history_loading') and self.token==token and self.worker.thread and self.worker.thread.is_alive() and self.worker.state not in ('error','paused','stopped'):
                return {'ok':True,'state':self.state,'symbols':self.universe_count}
            if self.history_thread and self.history_thread.is_alive():
                self.stop_event.set()
                return {'ok':False,'error':'Previous history worker is stopping. Retry Start in a few seconds.'}
            self.stop_event=threading.Event();self.token=token;self.state='starting';self.error='';self.history_error='';self.history_done=0;self.history_total=0;self.dataset=uuid.uuid4().hex;self._last_saved_quote_ms={}
            self.start_thread=threading.Thread(target=self._start_impl,args=(token,universe_csv),daemon=True,name='market-engine-startup')
            self.start_thread.start()
            return {'ok':True,'state':'starting'}
    def _start_impl(self,token,universe_csv=None):
        try:
            self.client=u.UpstoxReadOnly(token);master=self.client.instruments()
            if universe_csv is not None and len(universe_csv):
                symbols=set(universe_csv['symbol'].astype(str).str.upper());master={s:k for s,k in master.items() if s in symbols}
            if not master:raise u.UpstoxError('No valid NSE EQ instruments were mapped.')
            if self.stop_event.is_set():return
            self._upsert_instruments(master);symbols=sorted(master);self.universe_count=len(symbols);self.started_at=time.time();self.state='starting_stream'
            self.worker.stop()
            result=self.worker.start(token,self.dataset,'NSE EQ TOTAL MARKET',symbols)
            if result.get('error'):raise u.UpstoxError(result['error'])
            self.state='running';self.history_total=len(symbols)
            self.history_thread=threading.Thread(target=self._history_loop,args=(symbols,),daemon=True,name='daily-history-loader');self.history_thread.start()
        except Exception as ex:
            self.state='error';self.error=str(ex)[:300]
    def _upsert_instruments(self,master):
        ref=ROOT/'NSE_Industry_Master_20261112.csv';extra={}
        if ref.exists():
            try:
                df=pd.read_csv(ref,dtype=str).fillna('');extra={r['symbol']:r for _,r in df.iterrows()}
            except Exception:pass
        now=time.time();rows=[]
        for s,k in master.items():
            r=extra.get(s,{})
            rows.append((s,r.get('company',s),r.get('isin',''),r.get('sector',''),r.get('industry',''),k,now))
        self.store.many('INSERT INTO instruments VALUES(?,?,?,?,?,?,?) ON CONFLICT(symbol) DO UPDATE SET company=excluded.company,isin=excluded.isin,sector=excluded.sector,industry=excluded.industry,instrument_key=excluded.instrument_key,updated=excluded.updated',rows)
    def _history_loop(self,symbols):
        self.state='history_loading';today=datetime.now(u.IST).date();cutoff=today-timedelta(days=420)
        for sym in symbols:
            if self.stop_event.is_set():break
            have=self.store.one('SELECT MAX(date) d,COUNT(*) n FROM daily WHERE symbol=?',(sym,)) or {}
            if have.get('d') and have.get('n',0)>=180 and str(have['d'])>=str(today-timedelta(days=5)):
                self.history_done+=1;self.last_history=sym;continue
            try:self._load_history(sym,cutoff)
            except Exception as ex:
                self.history_error=f'{sym}: {str(ex)[:180]}'
                if 'HTTP 429' in str(ex):
                    limiter=getattr(self.client,'_limiter',u.RATE_LIMITER);pause=max(1.0,float(getattr(limiter,'bg_blocked_until',0))-limiter.clock())
                    self.stop_event.wait(min(pause,900))
                    if self.stop_event.is_set():break
                    continue
                if any(code in str(ex) for code in ('HTTP 401','HTTP 403')):break
            finally:self.history_done+=1;self.last_history=sym
        if not self.stop_event.is_set():self.state='running'
    def _load_history(self,symbol,from_day):
        keyrow=self.store.one('SELECT instrument_key FROM instruments WHERE symbol=?',(symbol,))
        if not keyrow:return
        with u.RATE_LIMITER.background(self.stop_event):frame=self.client.historical(keyrow['instrument_key'],'days',1,from_day,datetime.now(u.IST).date())
        if frame is None or frame.empty:return
        now=time.time();rows=[]
        for idx,r in frame.iterrows():rows.append((symbol,idx.strftime('%Y-%m-%d'),float(r.Open),float(r.High),float(r.Low),float(r.Close),float(r.Volume),'Upstox historical daily',now))
        self.store.many('INSERT INTO daily VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol,date) DO UPDATE SET open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,volume=excluded.volume,source=excluded.source,updated=excluded.updated',rows)
        self._save_indicators(symbol)
    def _save_eod_rows(self,rows):
        self.store.many('INSERT INTO daily VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol,date) DO UPDATE SET open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,volume=excluded.volume,source=excluded.source,updated=excluded.updated',rows)
        for sym in sorted({r[0] for r in rows}):self._save_indicators(sym)
    def _maybe_start_eod(self):
        now=datetime.now(ZoneInfo('Asia/Kolkata'))
        if now.weekday()<5 and (now.hour,now.minute)>=(15,30):
            symbols=[r['symbol'] for r in self.store.rows('SELECT symbol FROM instruments ORDER BY symbol')]
            if symbols:self.eod.start(symbols)
    def snapshot(self):
        self._maybe_start_eod()
        status=self.worker.status(self.dataset,0);overlay=self.worker.overlay(self.dataset);live=overlay.get('rows',{}) if overlay.get('market_verified') else {}
        if live:
            now=time.time();changed_quotes={s:q for s,q in live.items() if self._last_saved_quote_ms.get(s)!=q.get('source_ms')}
            rows=[(s,q.get('ltp'),q.get('prev_close'),q.get('chg'),q.get('source_ms'),now,'Upstox Full Feed V3') for s,q in changed_quotes.items()]
            if rows:self.store.many('INSERT INTO quotes VALUES(?,?,?,?,?,?,?) ON CONFLICT(symbol) DO UPDATE SET ltp=excluded.ltp,prev_close=excluded.prev_close,change_pct=excluded.change_pct,source_ms=excluded.source_ms,received=excluded.received,source=excluded.source',rows);self.last_quote=now
            for s,q in changed_quotes.items():
                self._last_saved_quote_ms[s]=q.get('source_ms')
                candle=q.get('ohlc')
                if candle:
                    d=datetime.fromtimestamp(candle['ts']/1000).strftime('%Y-%m-%d')
                    old=self.store.one('SELECT open,high,low,close,volume FROM daily WHERE symbol=? AND date=?',(s,d))
                    values=(candle['open'],candle['high'],candle['low'],q['ltp'],candle['volume'])
                    changed=not old or any(old[k] is None or abs(float(old[k])-float(v))>1e-9 for k,v in zip(('open','high','low','close','volume'),values))
                    if changed:
                        self.store.execute('INSERT INTO daily VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(symbol,date) DO UPDATE SET open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,volume=excluded.volume,source=excluded.source,updated=excluded.updated',(s,d,*values,'Upstox Full Feed forming candle',now));self._save_indicators(s)
        return status,overlay
    def _save_indicators(self,symbol):
        hist=self.store.rows('SELECT date,open,high,low,close,volume FROM daily WHERE symbol=? ORDER BY date',(symbol,))
        if len(hist)<2:return
        f=pd.DataFrame(hist).set_index('date');f.index=pd.to_datetime(f.index);f=f.rename(columns={'open':'Open','high':'High','low':'Low','close':'Close','volume':'Volume'})
        values=enrich(f)
        values.pop('close',None)
        clean={k:(None if v is None or (isinstance(v,float) and not math.isfinite(v)) else v) for k,v in values.items()}
        self.store.execute('INSERT INTO indicators VALUES(?,?,?) ON CONFLICT(symbol) DO UPDATE SET data_json=excluded.data_json,updated=excluded.updated',(symbol,json.dumps(clean),time.time()))
    def dataframe(self):
        _,overlay=self.snapshot()
        sql="""WITH latest_date AS (SELECT symbol,MAX(date) AS max_date FROM daily GROUP BY symbol), latest AS (
            SELECT d.symbol,d.date,d.close,d.source FROM daily d JOIN latest_date x ON x.symbol=d.symbol AND x.max_date=d.date
        ) SELECT i.symbol,i.company,i.sector,i.industry,q.ltp,q.prev_close,q.change_pct,q.received,q.source,
            l.close,l.date AS candle_date,l.source AS candle_source,n.data_json AS indicator_json
            FROM instruments i LEFT JOIN quotes q ON q.symbol=i.symbol LEFT JOIN latest l ON l.symbol=i.symbol
            LEFT JOIN indicators n ON n.symbol=i.symbol"""
        rows=self.store.rows(sql)
        if not rows:return pd.DataFrame()
        base=pd.DataFrame(rows)
        live_symbols=set((overlay.get('rows') or {}).keys()) if overlay.get('market_verified') else set()
        if live_symbols:base.loc[~base.symbol.isin(live_symbols),['ltp','change_pct','prev_close']]=None
        else:base[['ltp','change_pct','prev_close']]=None
        ind=[]
        for raw in base.pop('indicator_json'):
            try:ind.append(json.loads(raw) if raw else {})
            except Exception:ind.append({})
        if ind:base=pd.concat([base.reset_index(drop=True),pd.DataFrame(ind)],axis=1)
        for col in ('asof','sma20','sma50','sma200','rsi14','supertrend','ut','daily_signal','trend_change'):
            if col not in base:base[col]=None
        base['price']=base['ltp'].where(base['ltp'].notna(),base['close']);base['price_source']=base['source'].where(base['ltp'].notna(),base['candle_source'])
        return base
    def status(self):
        try:st,ov=self.snapshot()
        except Exception as e:st={};ov={};self.error=str(e)
        hc=self.store.one('SELECT COUNT(DISTINCT symbol) n FROM daily') or {'n':0}
        return {'engine':self.state,'error':self.error,'universe':self.universe_count,'live_received':st.get('total_quotes',0),'live_mapped':st.get('mapped',0),'live_state':st.get('state','unknown'),'market_verified':bool(ov.get('market_verified')),'indicator_history_done':self.history_done,'history_total':self.history_total,'history_last':self.last_history,'last_quote':self.last_quote,'stream_error':st.get('error',''),'history_cache':hc['n'],'history_error':self.history_error,'after_market':self.eod.status()}
    def stop(self):self.stop_event.set();self.worker.stop();self.state='stopped'
