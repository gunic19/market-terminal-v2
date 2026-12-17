import sys,tempfile
from pathlib import Path
import pandas as pd
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from core.store import Store
from core.indicators import enrich

def test_store_and_cache():
    db=Store(tempfile.mktemp('.sqlite3'))
    db.execute('INSERT INTO instruments VALUES(?,?,?,?,?,?,?)',('ABC','ABC Ltd','','Tech','Software','NSE_EQ|INE000000000',1))
    assert db.one('SELECT symbol FROM instruments WHERE symbol=?',('ABC',))['symbol']=='ABC'

def test_indicators_and_signal_contract():
    close=[100+i*.2 for i in range(230)]
    frame=pd.DataFrame({'Open':close,'High':[x+1 for x in close],'Low':[x-1 for x in close],'Close':close,'Volume':[10000]*len(close)},index=pd.date_range('2025-01-01',periods=len(close)))
    out=enrich(frame)
    assert out['sma20'] is not None and out['sma50'] is not None and out['sma200'] is not None
    assert out['supertrend'] in ('BUY','SELL') and out['ut'] in ('BUY','SELL','NA')
    assert out['daily_signal'] in ('STRONG BUY','STRONG SELL','NEUTRAL')
