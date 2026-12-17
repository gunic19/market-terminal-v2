"""Bounded Yahoo Finance EOD fallback. Accepts only a candle dated today (IST)."""
from __future__ import annotations
import threading,time
from datetime import datetime
from zoneinfo import ZoneInfo
import pandas as pd

IST=ZoneInfo('Asia/Kolkata')
class YahooEODWorker:
    def __init__(self,on_rows,batch_size=30):
        self.on_rows=on_rows;self.batch_size=max(5,min(50,int(batch_size)));self.lock=threading.RLock();self.thread=None;self.state='idle';self.day='';self.total=0;self.done=0;self.updated=None;self.error='';self.accepted=0;self.missing=0
    def start(self,symbols):
        day=datetime.now(IST).date().isoformat()
        with self.lock:
            if self.thread and self.thread.is_alive():return {'ok':True,'state':self.state,'day':self.day}
            if self.day==day and self.state in ('complete','running'):return {'ok':True,'state':self.state,'day':day}
            self.day=day;self.state='running';self.total=len(symbols);self.done=0;self.accepted=0;self.missing=0;self.error=''
            self.thread=threading.Thread(target=self._run,args=(list(symbols),day),daemon=True,name='yahoo-eod-refresh');self.thread.start()
            return {'ok':True,'state':'running','day':day}
    def _run(self,symbols,day):
        try:
            import yfinance as yf
            for i in range(0,len(symbols),self.batch_size):
                batch=symbols[i:i+self.batch_size];tickers=[s+'.NS' for s in batch]
                try:
                    raw=yf.download(tickers=tickers,period='5d',interval='1d',group_by='ticker',auto_adjust=False,threads=False,progress=False,timeout=25)
                    rows=[]
                    if raw is not None and not raw.empty:
                        for sym,ticker in zip(batch,tickers):
                            try:
                                f=raw[ticker] if isinstance(raw.columns,pd.MultiIndex) and ticker in raw.columns.get_level_values(0) else raw
                                if isinstance(f.columns,pd.MultiIndex):f=f.xs(ticker,axis=1,level=0)
                                f=f.dropna(subset=['Close'])
                                if f.empty:continue
                                idx=pd.Timestamp(f.index[-1]);stamp=idx.date().isoformat()
                                if stamp!=day:continue
                                r=f.iloc[-1];vals=[float(r[k]) for k in ('Open','High','Low','Close','Volume')]
                                if any(pd.isna(v) for v in vals) or vals[0]<=0 or vals[3]<=0 or vals[1]<max(vals[0],vals[3],vals[2]) or vals[2]>min(vals[0],vals[3]):continue
                                rows.append((sym,stamp,*vals,'Yahoo Finance EOD · date matched · finality unverified',time.time()))
                            except Exception:continue
                    if rows:self.on_rows(rows);self.accepted+=len(rows)
                    self.missing+=len(batch)-len(rows)
                except Exception as ex:self.error=str(ex)[:200];self.missing+=len(batch)
                self.done=min(len(symbols),i+len(batch));self.updated=time.time();time.sleep(.35)
            self.state='complete'
        except Exception as ex:self.state='error';self.error=str(ex)[:200]
    def status(self):
        with self.lock:return {'state':self.state,'day':self.day,'total':self.total,'done':self.done,'accepted':self.accepted,'missing':self.missing,'updated':self.updated,'error':self.error,'alive':bool(self.thread and self.thread.is_alive())}
