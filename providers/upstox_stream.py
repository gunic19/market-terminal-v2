"""Read-only Upstox V3 Full Feed worker. No order or Telegram API.

Uses the Upstox SDK's generated protobuf messages but not its WebSocket
transport. The transport here uses websocket-client with certificate and host
verification enabled. Data is kept in memory and is never persisted.
"""
import json, math, ssl, threading, time, uuid
from urllib.parse import urlsplit
import upstox_data as u
from upstox_quote_gate import QuoteGate

MAX_KEYS=5000
STALE_SECONDS=90

def validate_wss(url):
    if not isinstance(url,str) or len(url)>4096:raise u.UpstoxError('Invalid Upstox WebSocket URL')
    try:
        p=urlsplit(url);host=p.hostname
        if p.scheme!='wss' or not host or not (host=='upstox.com' or host.endswith('.upstox.com')) or p.username or p.password or p.fragment or p.port not in (None,443):raise ValueError()
    except Exception:raise u.UpstoxError('Invalid Upstox WebSocket URL') from None
    return url

def decode_frame(raw):
    from google.protobuf.json_format import MessageToDict
    from upstox_client.feeder.proto import MarketDataFeedV3_pb2
    if not isinstance(raw,(bytes,bytearray)) or len(raw)>8_000_000:raise ValueError('Invalid binary message')
    msg=MarketDataFeedV3_pb2.FeedResponse.FromString(bytes(raw))
    return MessageToDict(msg)

def parse_ltpc(item):
    if not isinstance(item,dict):return None
    v=item.get('ltpc')
    if not isinstance(v,dict):
        full=item.get('fullFeed') or {}
        branch=full.get('marketFF') or full.get('indexFF') or {}
        v=branch.get('ltpc') if isinstance(branch,dict) else None
    if not isinstance(v,dict):return None
    price=u.num(v.get('ltp'),positive=True);previous=u.num(v.get('cp'),positive=True)
    try:ltt=int(v['ltt']) if v.get('ltt') is not None else None
    except (TypeError,ValueError,OverflowError):ltt=None
    if price is None:return None
    return {'ltp':price,'prev_close':previous,'chg':(price/previous-1)*100 if previous else None,'ltt_ms':ltt}

def parse_daily_ohlc(item):
    if not isinstance(item,dict):return None
    full=item.get('fullFeed') or {}
    branch=full.get('marketFF') or {}
    market=branch.get('marketOHLC') or {}
    values=market.get('ohlc') if isinstance(market,dict) else None
    if isinstance(values,dict):values=list(values.values())
    if not isinstance(values,list):return None
    # Full Feed may carry several intervals. Use only the current 1-day candle.
    candidates=[x for x in values if isinstance(x,dict) and str(x.get('interval','')).lower() in ('1d','day','daily')]
    if not candidates:return None
    bar=candidates[-1]
    try:
        stamp=int(bar.get('ts'));o=u.num(bar.get('open'),positive=True);h=u.num(bar.get('high'),positive=True);l=u.num(bar.get('low'),positive=True);v=u.num(bar.get('vol'))
        if stamp<=0 or any(x is None for x in (o,h,l,v)) or v<0 or h<max(o,l) or l>min(o,h):return None
        return {'ohlc':{'ts':stamp,'open':o,'high':h,'low':l,'volume':v}}
    except (TypeError,ValueError,OverflowError):return None

class StreamWorker:
    def __init__(self,client_factory=None,ws_factory=None,clock=None,decoder=None):
        self.lock=threading.RLock();self.stop_event=threading.Event();self.thread=None;self.ws=None
        self.clock=clock or time.time;self.decoder=decoder or decode_frame;self.quote_gate=None
        self.client_factory=client_factory or (lambda token:u.UpstoxReadOnly(token))
        self.ws_factory=ws_factory;self.data={};self.id='';self.universe='';self.mapped={};self.index_mapped={};self.index_data={};self.index_requested=0;self.state='stopped';self.error='';self.updated=None;self.epoch=0;self.unmapped=0;self.requested=0;self.decode_errors=0
    def start(self,token,dataset_id,universe,symbols,index_names=None):
        if not isinstance(token,str) or not token.strip():return {'error':'Set UPSTOX_ANALYTICS_TOKEN in server secrets.'}
        if not isinstance(dataset_id,str) or not dataset_id or len(dataset_id)>128 or not isinstance(universe,str) or not universe or len(universe)>128:return {'error':'Invalid dataset or universe.'}
        if not isinstance(symbols,list) or not symbols or len(symbols)>MAX_KEYS or any(not isinstance(s,str) or not u.SYMBOL.fullmatch(s) for s in symbols) or len(set(symbols))!=len(symbols):return {'error':'Invalid universe or subscription limit exceeded (max 5000).'}
        if index_names is None:index_names=[]
        if not isinstance(index_names,list) or len(index_names)>100 or len(symbols)+len(index_names)>MAX_KEYS or any(not isinstance(x,str) or not x or len(x)>60 or x!=x.strip().upper() for x in index_names) or len(set(index_names))!=len(index_names):return {'error':'Invalid index selection or subscription limit exceeded (max 5000).'}
        with self.lock:
            if self.thread and self.thread.is_alive():
                if self.id==dataset_id and self.universe==universe:return {'ok':True,'state':self.state}
                return {'error':'Stop the existing stream before changing universe.'}
            self.stop_event=threading.Event();self.state='starting';self.error='';self.data={};self.mapped={};self.index_data={};self.index_mapped={};self.index_requested=len(index_names);self.unmapped=0;self.decode_errors=0;self.requested=len(symbols);self.id=dataset_id;self.universe=universe;self.updated=None;self.epoch+=1;epoch=self.epoch
            from datetime import datetime
            self.quote_gate=QuoteGate(self.client_factory(token),clock=lambda:datetime.fromtimestamp(self.clock(),tz=u.IST),stop=self.stop_event,on_fatal=lambda:self._halt_gate(epoch))
            self.thread=threading.Thread(target=self._run,args=(token,list(symbols),epoch,list(index_names)),name='upstox-readonly-feed',daemon=True);self.thread.start();self.quote_gate.start()
            return {'ok':True,'state':'starting'}
    def _halt_gate(self,epoch):
        with self.lock:
            if epoch!=self.epoch:return
            code=getattr(self.quote_gate,'fatal_code','');self.state='paused';self.error=('Upstox rate limit (HTTP 429)' if code=='rate_limit' else 'Upstox authentication or permission denied' if code=='auth' else 'Authentication or rate limit; feed stopped.');self.stop_event.set();ws=self.ws
        if ws:
            try:ws.close()
            except Exception:pass
    def _set(self,epoch,state,error=''):
        with self.lock:
            if epoch==self.epoch and not self.stop_event.is_set():self.state=state;self.error=error
    def _run(self,token,symbols,epoch,index_names):
        try:
            client=self.client_factory(token)
            nse_names=[x for x in index_names if x!='SENSEX']
            if nse_names and callable(getattr(client,'market_instruments',None)):master,indices=client.market_instruments(nse_names)
            else:master=client.instruments();indices={}
            # BSE Sensex lives in a different exchange master, so it was never subscribed and
            # the Sensex card kept showing the previous day's chart close. Add it explicitly.
            # The documented key is constant; downloading the BSE master here delayed the whole feed start.
            try:indices=dict(indices);indices['SENSEX']=u.validate_key('BSE_INDEX|SENSEX')
            except Exception:pass
            wanted=set(nse_names)|{'SENSEX'}
            mapping={s:master[s] for s in symbols if s in master};reverse={v:k for k,v in mapping.items()};index_reverse={v:k for k,v in indices.items() if k in wanted}
            if len(index_reverse)!=len(indices) or set(index_reverse)&set(reverse):raise u.UpstoxError('Ambiguous index mapping')
            if len(reverse)!=len(mapping):raise u.UpstoxError('Duplicate instrument keys in selected universe')
            if not mapping:raise u.UpstoxError('No selected stocks could be mapped to Upstox instruments')
            with self.lock:
                if self.stop_event.is_set() or self.epoch!=epoch:return
                self.mapped=reverse;self.index_mapped=index_reverse;self.unmapped=len(symbols)-len(mapping)
            delay=2
            while not self.stop_event.is_set():
                self._set(epoch,'connecting')
                try:
                    result=client._get('/v3/feed/market-data-feed/authorize');uri=validate_wss(result.get('authorized_redirect_uri') if isinstance(result,dict) else None)
                    if self.stop_event.is_set():break
                    import websocket
                    ws_factory=self.ws_factory or websocket.WebSocketApp
                    def opened(ws):
                        if self.stop_event.is_set():ws.close();return
                        message={'guid':uuid.uuid4().hex,'method':'sub','data':{'mode':'full','instrumentKeys':list(reverse)+list(index_reverse)}}
                        try:ws.send(json.dumps(message).encode('utf-8'),opcode=websocket.ABNF.OPCODE_BINARY)
                        except Exception:self._set(epoch,'error','Failed to subscribe to Upstox feed');ws.close();return
                        # On reconnect, do not promote previously received quotes to live.
                        with self.lock:
                            if epoch==self.epoch:self.data={};self.index_data={};self.updated=None;self.state='connected';self.error=''
                    def message(ws,raw):
                        try:payload=self.decoder(raw);self.ingest(payload,epoch)
                        except Exception:
                            # A single malformed frame must not permanently flip
                            # a still-open socket out of connected state: doing so
                            # would cause every later valid frame to be ignored.
                            # Count safely without storing message or credentials.
                            with self.lock:
                                if epoch==self.epoch:self.decode_errors=min(self.decode_errors+1,1000000)
                    def error(ws,err):self._set(epoch,'disconnected','Upstox feed disconnected; reconnecting')
                    def closed(ws,*args):self._set(epoch,'disconnected','Upstox feed disconnected; reconnecting')
                    ws=ws_factory(uri,on_open=opened,on_message=message,on_error=error,on_close=closed)
                    with self.lock:
                        if epoch!=self.epoch or self.stop_event.is_set():break
                        self.ws=ws
                    # Do not disable TLS verification or log the single-use URL.
                    ws.run_forever(sslopt={'cert_reqs':ssl.CERT_REQUIRED,'check_hostname':True},ping_interval=30,ping_timeout=10)
                    with self.lock:
                        if self.ws is ws:self.ws=None
                    if self.stop_event.is_set():break
                    self._set(epoch,'disconnected','Upstox feed disconnected; reconnecting')
                except u.UpstoxError as ex:
                    text=str(ex)
                    if any(x in text for x in ('HTTP 401','HTTP 403','HTTP 429')):
                        code=next(x for x in ('401','403','429') if ('HTTP '+x) in text);self._set(epoch,'error','Authentication or rate limit (HTTP '+code+'); feed stopped.');break
                    self._set(epoch,'disconnected',text)
                except Exception:self._set(epoch,'disconnected','Upstox feed unavailable; reconnecting')
                if self.stop_event.wait(delay):break
                delay=min(delay*2,30)
        except u.UpstoxError as ex:self._set(epoch,'error',str(ex))
        except Exception:self._set(epoch,'error','Upstox feed startup failed; check network and server configuration')
        finally:
            with self.lock:
                if epoch==self.epoch:
                    self.ws=None
                    # A terminal feed error must also stop its companion gate;
                    # otherwise it can keep issuing status calls after a 401/429.
                    if self.state=='error':self.stop_event.set()
                    if self.stop_event.is_set() and self.state not in ('paused','error'):self.state='stopped';self.error=''
    def ingest(self,payload,epoch):
        if not isinstance(payload,dict) or not isinstance(payload.get('feeds'),dict):return
        now=self.clock();current=payload.get('currentTs')
        try:current=int(current) if current is not None else None
        except (TypeError,ValueError,OverflowError):current=None
        with self.lock:
            if epoch!=self.epoch or self.state!='connected' or self.stop_event.is_set():return
            for key,feed in payload['feeds'].items():
                sym=self.mapped.get(key);index=self.index_mapped.get(key)
                if not sym and not index:continue
                row=parse_ltpc(feed)
                if not row:continue
                if sym:
                    candle=parse_daily_ohlc(feed)
                    if candle:row.update(candle)
                if current is None or current<=0 or current>int((now+60)*1000):continue
                bucket=self.data if sym else self.index_data;name=sym or index
                old=bucket.get(name)
                if old and current<old['source_ms']:continue
                row.update(source_ms=current,received_at=now);bucket[name]=row;self.updated=now
    def status(self,dataset_id,offset=0):
        # A connected socket can still be blocked by the separate verified-session
        # gate. Expose its status, without returning credentials or raw messages.
        gate=self.quote_gate
        proof=gate.snapshot() if gate is not None else {'state':'not_started','market_verified':False}
        with self.lock:
            if dataset_id!=self.id:return {'state':'different_universe' if self.thread and self.thread.is_alive() else 'stopped','error':'Stream belongs to another universe; stop it and start again.' if self.thread and self.thread.is_alive() else ''}
            now=self.clock();connected=self.state=='connected';rows={}
            if type(offset) is not int or offset<0:offset=0
            keys=sorted(self.data);page=keys[offset:offset+50]
            for sym in page:
                r=self.data[sym]
                age=max(0,now-r['source_ms']/1000)
                valid=connected and age<=STALE_SECONDS
                ltt=r.get('ltt_ms');trade_age=(now-ltt/1000) if ltt and ltt>0 else None
                if trade_age is None or trade_age < -60: freshness='last trade unknown'
                elif trade_age>300: freshness='last trade old'
                else: freshness='fresh'
                rows[sym]={'ltp':r['ltp'] if valid else None,'chg':r['chg'] if valid else None,'prev_close':r['prev_close'] if valid else None,'source_ms':r['source_ms'],'ltt_ms':ltt if trade_age is not None and trade_age>=-60 else None,'age_seconds':round(age),'state':freshness if valid else 'stale'}
            return {'state':self.state,'error':self.error,'dataset_id':self.id,'universe':self.universe,'requested':self.requested,'mapped':len(self.mapped),'unmapped':self.unmapped,'updated_at':self.updated,'total_quotes':len(keys),'offset':offset,'rows':rows,'market_verified':bool(proof.get('market_verified')),'quote_gate_state':str(proof.get('state') or 'unavailable'),'source':'Upstox Full Feed WebSocket V3','note':'Full Feed WebSocket: live LTP and current daily OHLCV where supplied. Indicators are recalculated only when a newer feed timestamp arrives.'}
    def overlay(self,dataset_id):
        # Never use an unverified session or stale/off-session trade in screens.
        gate=self.quote_gate
        if gate is None:return {'state':'stopped','market_verified':False,'rows':{}}
        proof=gate.snapshot()
        with self.lock:
            if dataset_id!=self.id:return {'state':'different_universe','market_verified':False,'rows':{}}
            if self.state!='connected' or not proof['market_verified'] or self.stop_event.is_set():
                error=str(self.error or '').lower()
                reason=('auth' if 'http 401' in error or 'http 403' in error else 'rate_limit' if '429' in error or 'rate limit' in error else 'auth' if 'authentication' in error or 'permission denied' in error else 'session_unverified' if self.state=='connected' and not proof['market_verified'] else 'feed_unavailable')
                return {'state':self.state,'market_verified':False,'reason_code':reason,'rows':{},'requested':self.requested,'mapped':len(self.mapped),'received':len(self.data),'decode_errors':self.decode_errors,'quote_gate_state':str(proof.get('state') or 'unavailable')}
            now=self.clock();nowms=int(now*1000);rows={}
            from datetime import datetime
            today=datetime.fromtimestamp(now,tz=u.IST).date()
            start=datetime(today.year,today.month,today.day,9,15,tzinfo=u.IST).timestamp()*1000
            # Full Feed only re-sends an instrument when it changes. Liveness is therefore a
            # property of the connection (some frame in the last 60 s), not of every stock; a
            # stock with a trade <=300 s ago and no newer tick still has a correct LTP.
            feed_alive=self.updated is not None and 0<=now-self.updated<=60
            def eligible(data):
                out={}
                for sym,r in data.items():
                    source=r.get('source_ms');trade=r.get('ltt_ms');ltp=u.num(r.get('ltp'),positive=True);prev=u.num(r.get('prev_close'),positive=True);chg=u.num(r.get('chg'))
                    if type(source) is not int or type(trade) is not int or ltp is None or not feed_alive or not (0<=nowms-source<=300000) or not (0<=nowms-trade<=300000) or trade<start or trade>source+5000:continue
                    out[sym]={'ltp':ltp,'chg':chg,'prev_close':prev,'source_ms':source,'ltt_ms':trade,'age_seconds':(nowms-source)/1000,'trade_age_seconds':(nowms-trade)/1000,**({'ohlc':dict(r['ohlc'])} if isinstance(r.get('ohlc'),dict) else {})}
                return out
            rows=eligible(self.data);index_rows=eligible(self.index_data)
            # Public instrument identifier lets a portfolio holding with an
            # ISIN reject a same-symbol but different-instrument match.
            symbol_keys={symbol:key for key,symbol in self.mapped.items()}
            for symbol,row in rows.items():
                key=symbol_keys.get(symbol,'')
                isin=key.split('|',1)[1] if key.startswith('NSE_EQ|') else ''
                if isin.startswith('INE') and len(isin)==12:row['isin']=isin
            return {'state':'connected','market_verified':True,'dataset_id':self.id,'universe':self.universe,'rows':rows,'index_rows':index_rows,'requested':self.requested,'mapped':len(self.mapped),'received':len(self.data),'decode_errors':self.decode_errors,'valid':len(rows),'quote_gate_state':str(proof.get('state') or 'unavailable'),'index_requested':self.index_requested,'index_mapped':len(self.index_mapped),'source':'Upstox Full Feed WebSocket V3','server_time_ms':nowms}
    def stop(self):
        with self.lock:
            self.stop_event.set();self.state='stopping';ws=self.ws;thread=self.thread
        if ws:
            try:ws.close()
            except Exception:pass
        if thread:thread.join(timeout=1)
        with self.lock:
            if not thread or not thread.is_alive():self.state='stopped';self.data={};self.index_data={};self.updated=None;self.ws=None
            return {'ok':True,'state':self.state}

WORKER=StreamWorker()
