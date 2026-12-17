from __future__ import annotations
import os,time,sys
from pathlib import Path
import pandas as pd
import streamlit as st
import plotly.express as px
ROOT=Path(__file__).resolve().parent;sys.path.insert(0,str(ROOT))
from core.engine import MarketEngine
from core.indicators import enrich
st.set_page_config(page_title='Market Terminal',page_icon='📈',layout='wide',initial_sidebar_state='collapsed')
st.markdown('''<style>
.stApp{background:#0b1220;color:#e9f0f8}.block-container{padding:1rem 1rem 4rem;max-width:1500px}
[data-testid=stMetric]{background:#111c2e;border:1px solid #26364d;padding:12px;border-radius:13px}
.stTabs [data-baseweb=tab-list]{gap:5px;overflow-x:auto;flex-wrap:nowrap}.stTabs [data-baseweb=tab]{background:#142238;border-radius:9px;padding:9px 13px;white-space:nowrap}
.hero{padding:15px 18px;border:1px solid #26364d;border-radius:16px;background:linear-gradient(120deg,#14243b,#101827);margin-bottom:12px}.hero h1{font-size:1.5rem;margin:0}.muted{color:#9aabc1;font-size:.82rem}
@media(max-width:700px){.block-container{padding:.5rem}.hero h1{font-size:1.2rem}}
</style>''',unsafe_allow_html=True)
@st.cache_resource
def engine():return MarketEngine(os.environ.get('MARKET_TERMINAL_DB','data/market_terminal.sqlite3'))
e=engine()
def token():
    v=os.environ.get('UPSTOX_ANALYTICS_TOKEN','').strip()
    try:v=v or str(st.secrets.get('UPSTOX_ANALYTICS_TOKEN','')).strip()
    except Exception:pass
    return v
def dfload():
    try:return e.dataframe()
    except Exception as ex:st.error(f'Data engine: {ex}');return pd.DataFrame()
def status():
    s=e.status();a=st.columns(5)
    a[0].metric('Universe',f"{s['universe']:,}");a[1].metric('Live quotes',f"{s['live_received']:,}");a[2].metric('Mapped',f"{s['live_mapped']:,}");a[3].metric('History cache',f"{s['history_cache']:,}");a[4].metric('History loaded',f"{s['indicator_history_done']:,}/{s['history_total']:,}")
    eod=s.get('after_market',{})
    st.caption(f"Engine {s['engine']} · WebSocket {s['live_state']} · Session verified {s['market_verified']} · History {s['history_last'] or '—'} · EOD Yahoo {eod.get('state','idle')} {eod.get('done',0)}/{eod.get('total',0)} · {s['stream_error'] or s['error'] or s.get('history_error') or eod.get('error') or 'No current error'}")
    if not s['market_verified']:st.info('Live prices are withheld until Upstox verifies the current market session and quote freshness. Dated history is shown separately; it is never relabelled as live.')
def table(x,cols=None,height=480):
    if x is None or x.empty:st.info('No matching data yet.');return
    if cols:x=x[[c for c in cols if c in x.columns]]
    st.dataframe(x,use_container_width=True,hide_index=True,height=height)
def filters(d):
    if d.empty:return d
    a,b,c=st.columns(3);q=a.text_input('Search stock',key='s_q').upper();sectors=sorted(x for x in d.sector.dropna().unique() if x);sec=b.selectbox('Sector',['All']+sectors,key='s_sec');sig=c.selectbox('Daily ST + UT',['All','STRONG BUY','STRONG SELL','NEUTRAL'],key='s_sig')
    x=d.copy()
    if q:x=x[x.symbol.str.contains(q,na=False)|x.company.str.upper().str.contains(q,na=False)]
    if sec!='All':x=x[x.sector==sec]
    if sig!='All':x=x[x.daily_signal==sig]
    return x
def quote_table(x):table(x,['symbol','company','sector','price','change_pct','sma20','sma50','sma200','rsi14','supertrend','ut','daily_signal','price_source','candle_date'])
def page_market(d):
    st.subheader('Market overview')
    if d.empty:status();return
    a,b,c=st.columns(3);a.metric('Stocks mapped',f'{len(d):,}');b.metric('Live quote rows',f'{d.ltp.notna().sum():,}');c.metric('Strong daily signals',f'{d.daily_signal.isin(["STRONG BUY","STRONG SELL"]).sum():,}')
    x,y=st.columns(2)
    with x:st.markdown('**Top gainers**');table(d.sort_values('change_pct',ascending=False).head(10),['symbol','price','change_pct','sector'],280)
    with y:st.markdown('**Top losers**');table(d.sort_values('change_pct').head(10),['symbol','price','change_pct','sector'],280)
    status()
def page_screener(d):
    st.subheader('Stock screener');x=filters(d);sort=st.selectbox('Sort',['change_pct','rsi14','price','symbol','sma20']);x=x.sort_values(sort,ascending=(sort=='symbol'),na_position='last');quote_table(x)
    st.download_button('Export CSV',x.to_csv(index=False).encode(),file_name='screened_stocks.csv')
def page_ideas(d):
    st.subheader('Trade ideas');st.caption('Rule-based candidates only. Not investment advice or trade instructions.')
    if d.empty:return
    buy=d[(d.daily_signal=='STRONG BUY') & d.rsi14.between(45,75)];sell=d[(d.daily_signal=='STRONG SELL') & d.rsi14.between(25,55)]
    a,b=st.tabs(['Strong Buy','Strong Sell'])
    with a:quote_table(buy)
    with b:quote_table(sell)
def page_insight(d):
    st.subheader('Stock insight')
    if d.empty:return
    sym=st.selectbox('Stock',sorted(d.symbol));r=d[d.symbol==sym].iloc[0];pos=[];neg=[]
    if pd.notna(r.sma20):(pos if r.price>r.sma20 else neg).append('Price above SMA20' if r.price>r.sma20 else 'Price below SMA20')
    if pd.notna(r.sma50) and pd.notna(r.sma200):(pos if r.sma50>r.sma200 else neg).append('SMA50 above SMA200' if r.sma50>r.sma200 else 'SMA50 below SMA200')
    if r.daily_signal=='STRONG BUY':pos.append('Daily Supertrend and UT agree BUY')
    elif r.daily_signal=='STRONG SELL':neg.append('Daily Supertrend and UT agree SELL')
    if pd.notna(r.rsi14):(pos if 50<=r.rsi14<=70 else neg).append(f'RSI14 {r.rsi14:.1f}')
    a,b=st.columns(2)
    with a:st.markdown('**Positive**');[st.success(v) for v in pos] if pos else st.info('No positive confirmation')
    with b:st.markdown('**Negative / risks**');[st.warning(v) for v in neg] if neg else st.info('No negative flag detected')
    st.json({k:(None if pd.isna(r.get(k)) else r.get(k)) for k in ['symbol','price','change_pct','sma20','sma50','sma200','rsi14','supertrend','ut','daily_signal','price_source','candle_date']})
def page_sectors(d):
    st.subheader('Sector dashboard')
    if d.empty:return
    x=d.groupby('sector',dropna=False).agg(stocks=('symbol','count'),avg_change=('change_pct','mean'),strong_buy=('daily_signal',lambda s:(s=='STRONG BUY').sum()),strong_sell=('daily_signal',lambda s:(s=='STRONG SELL').sum())).reset_index().sort_values('avg_change',ascending=False)
    table(x);st.plotly_chart(px.bar(x.dropna(subset=['avg_change']).head(20),x='sector',y='avg_change'),use_container_width=True)
def page_watch(d):
    st.subheader('Watchlist');symbols=sorted(d.symbol.unique()) if not d.empty else []
    with st.form('watch_add'):
        s=st.selectbox('Add symbol',symbols) if symbols else st.text_input('Symbol');ok=st.form_submit_button('Add')
    if ok and s:e.store.execute('INSERT OR IGNORE INTO watchlist VALUES(?,?)',(s,time.time()));st.rerun()
    w=e.store.rows('SELECT symbol FROM watchlist ORDER BY added DESC')
    if w:
        x=pd.DataFrame(w).merge(d,on='symbol',how='left') if not d.empty else pd.DataFrame(w);table(x,['symbol','company','price','change_pct','daily_signal','rsi14'])
        rm=st.selectbox('Remove', [r['symbol'] for r in w]);
        if st.button('Remove selected'):e.store.execute('DELETE FROM watchlist WHERE symbol=?',(rm,));st.rerun()
    else:st.info('Watchlist empty')
def page_portfolio(d):
    st.subheader('Portfolio');st.caption('CSV columns: symbol, broker, quantity, buy_price')
    f=st.file_uploader('Import holdings CSV',type='csv')
    if f and st.button('Import / replace'):
        try:
            p=pd.read_csv(f);p.columns=[x.lower().strip() for x in p.columns];need={'symbol','broker','quantity','buy_price'}
            if not need.issubset(p):raise ValueError('Missing required columns')
            if len(p)>2000:raise ValueError('Maximum 2000 rows')
            p['quantity']=pd.to_numeric(p.quantity,errors='raise');p['buy_price']=pd.to_numeric(p.buy_price,errors='raise')
            if (p.quantity<=0).any() or (p.buy_price<=0).any():raise ValueError('Quantity and buy price must be positive')
            e.store.execute('DELETE FROM portfolio');e.store.many('INSERT INTO portfolio(broker,symbol,quantity,buy_price,added) VALUES(?,?,?,?,?)',[(str(r.broker),str(r.symbol).upper(),float(r.quantity),float(r.buy_price),time.time()) for r in p.itertuples()]);st.success('Portfolio imported');st.rerun()
        except Exception as ex:st.error(str(ex))
    p=pd.DataFrame(e.store.rows('SELECT broker,symbol,quantity,buy_price FROM portfolio'))
    if p.empty:st.info('No holdings');return
    if not d.empty:p=p.merge(d[['symbol','price']],on='symbol',how='left')
    p['invested']=p.quantity*p.buy_price;p['market_value']=p.quantity*p.price;p['pnl']=p.market_value-p.invested
    a,b,c=st.columns(3);a.metric('Invested',f"₹{p.invested.sum():,.0f}");b.metric('Market value',f"₹{p.market_value.sum():,.0f}");c.metric('Unrealised P&L',f"₹{p.pnl.sum():,.0f}");table(p)
def page_paper(d):
    st.subheader('Paper trading')
    with st.form('paper_order'):
        syms=sorted(d.symbol.unique()) if not d.empty else ['NIFTY'];sym=st.selectbox('Symbol',syms);side=st.selectbox('Side',['BUY','SELL']);qty=st.number_input('Quantity',1,100000,1);available=d.loc[d.symbol==sym,'price'].dropna() if not d.empty else pd.Series(dtype=float);default=float(available.iloc[0]) if len(available) else 0.;price=st.number_input('Price',min_value=0.0,value=default);note=st.text_input('Note');ok=st.form_submit_button('Record paper trade')
    if ok and price>0:e.store.execute('INSERT INTO paper_trades(ts,symbol,side,quantity,price,note) VALUES(?,?,?,?,?,?)',(time.time(),sym,side,qty,price,note));st.success('Recorded')
    table(pd.DataFrame(e.store.rows("SELECT datetime(ts,'unixepoch','localtime') time,symbol,side,quantity,price,note FROM paper_trades ORDER BY ts DESC LIMIT 500")))
def page_telegram():
    st.subheader('Telegram ideas inbox');st.caption('Import exported channel messages / curated CSV. No automated Telegram scraping in this release.')
    f=st.file_uploader('Telegram ideas CSV',type='csv')
    if f and st.button('Import Telegram ideas'):
        try:
            x=pd.read_csv(f);x.columns=[c.lower().strip() for c in x.columns]
            if 'symbol' not in x:raise ValueError('symbol column required')
            for c in ['source','cmp','target','stop','post_url']:
                if c not in x:x[c]=''
            e.store.many('INSERT INTO telegram_ideas(ts,source,symbol,cmp,target,stop,post_url,status) VALUES(?,?,?,?,?,?,?,?)',[(time.time(),str(r.source),str(r.symbol).upper(),pd.to_numeric(r.cmp,errors='coerce'),pd.to_numeric(r.target,errors='coerce'),pd.to_numeric(r.stop,errors='coerce'),str(r.post_url),'Imported') for r in x.itertuples()]);st.success('Imported');st.rerun()
        except Exception as ex:st.error(str(ex))
    table(pd.DataFrame(e.store.rows("SELECT datetime(ts,'unixepoch','localtime') time,source,symbol,cmp,target,stop,post_url,status FROM telegram_ideas ORDER BY ts DESC LIMIT 500")))
def page_five(d):
    st.subheader('5-minute ST + UT agreement scanner');st.caption('Independent intraday scan. Only matching ST + UT BUY/SELL is displayed; conflicting and standalone signals are suppressed.')
    wl=[r['symbol'] for r in e.store.rows('SELECT symbol FROM watchlist ORDER BY added DESC')];candidates=wl or (sorted(d.symbol.head(20).tolist()) if not d.empty else []);selected=st.multiselect('Scan symbols',candidates,default=candidates[:10])
    if st.button('Run 5-minute scan',disabled=(not bool(token()) or e.client is None)):
        out=[]
        for sym in selected:
            try:
                key=e.store.one('SELECT instrument_key FROM instruments WHERE symbol=?',(sym,))['instrument_key'];bars=e.client.intraday5(key);v=enrich(bars)
                if v.get('supertrend')==v.get('ut') and v.get('ut') in ('BUY','SELL'):out.append({'symbol':sym,'signal':'STRONG '+v['ut'],'close':v.get('close'),'rsi14':v.get('rsi14'),'asof':v.get('asof')})
            except Exception as ex:st.caption(f'{sym}: unavailable — {str(ex)[:90]}')
        st.session_state['five_scan']=out
    table(pd.DataFrame(st.session_state.get('five_scan',[])))
def main():
    st.markdown('<div class="hero"><h1>📈 Market Terminal</h1><div class="muted">New architecture · mobile-first · Upstox Full Feed · independent history and indicator services</div></div>',unsafe_allow_html=True)
    with st.sidebar:
        st.title('Market Terminal V2');st.caption('Clean rebuild · no legacy engine')
        st.caption('Token read from server secrets / environment only. Do not paste token into browser or chat.')
        st.caption('Default universe: all mapped NSE EQ. Upload a CSV with a symbol column to restrict the universe (e.g. your 749-stock list).')
        universe_file=st.file_uploader('Optional custom universe CSV',type=['csv'],key='universe_csv')
        universe_df=None
        if universe_file is not None:
            try:
                universe_df=pd.read_csv(universe_file);universe_df.columns=[str(c).strip().lower() for c in universe_df.columns]
                if 'symbol' not in universe_df:st.error('Universe CSV needs a symbol column.');universe_df=None
                else:st.caption(f"Custom universe selected: {universe_df.symbol.nunique()} symbols")
            except Exception as ex:st.error(f'Universe CSV: {ex}');universe_df=None
        if st.button('▶ Start / reconnect data engine',use_container_width=True):
            r=e.start(token(),universe_df)
            st.success('Startup accepted. Instrument mapping and feed connection continue in the background.') if r.get('ok') else st.error(r.get('error','Startup failed'))
        if st.button('■ Stop data engine',use_container_width=True):e.stop();st.warning('Stopped')
        page=st.radio('Navigation',['Market','Today’s trades','Telegram','Market insights','Sectors','Screeners','Market movers','Signals','Create screen','All stocks','Custom screener','Quick filters','Mover radar','ST / UT signals','ST + UT 5m','Trend changes','Intraday','F&O stocks','Portfolio','Paper Trading','Mutual Funds','Watchlist'])
    if token() and e.state=='not_configured':e.start(token(),universe_df)
    render_page(page)

@st.fragment(run_every='10s')
def render_page(page):
    d=e.dataframe()
    if page=='Market':page_market(d)
    elif page in ('Today’s trades','Signals','Mover radar','ST / UT signals','Trend changes'):page_ideas(d)
    elif page=='Telegram':page_telegram()
    elif page=='Market insights':page_insight(d)
    elif page=='Sectors':page_sectors(d)
    elif page in ('Screeners','Market movers','All stocks','Custom screener','Quick filters','F&O stocks'):page_screener(d)
    elif page=='Create screen':st.subheader('Create screen');st.info('Use Custom screener for search, sector and daily ST/UT filters. More advanced user-defined rule builder is planned as a separate module.')
    elif page in ('ST + UT 5m','Intraday'):page_five(d)
    elif page=='Portfolio':page_portfolio(d)
    elif page=='Paper Trading':page_paper(d)
    elif page=='Watchlist':page_watch(d)
    elif page=='Mutual Funds':st.subheader('Mutual Fund Terminal');st.info('Mutual funds are intentionally isolated from equity quotes. AMFI / MFapi connector is not enabled in this first runnable release; no NAV or return data is fabricated.')
    with st.expander('Data diagnostics'):status()
    st.caption('Research and paper trading only. No broker order placement. Quotes are withheld when session/freshness checks fail.')
if __name__=='__main__':main()
