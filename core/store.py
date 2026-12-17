from __future__ import annotations
import sqlite3, json, threading, time
from contextlib import closing
from pathlib import Path
class Store:
    def __init__(self,path='data/market_terminal.sqlite3'):
        self.path=Path(path);self.path.parent.mkdir(parents=True,exist_ok=True);self.lock=threading.RLock()
        with closing(self.connect()) as c:c.executescript('''PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS instruments(symbol TEXT PRIMARY KEY,company TEXT,isin TEXT,sector TEXT,industry TEXT,instrument_key TEXT,updated REAL); CREATE TABLE IF NOT EXISTS daily(symbol TEXT,date TEXT,open REAL,high REAL,low REAL,close REAL,volume REAL,source TEXT,updated REAL,PRIMARY KEY(symbol,date)); CREATE INDEX IF NOT EXISTS ix_daily_symbol_date ON daily(symbol,date); CREATE TABLE IF NOT EXISTS quotes(symbol TEXT PRIMARY KEY,ltp REAL,prev_close REAL,change_pct REAL,source_ms INTEGER,received REAL,source TEXT); CREATE TABLE IF NOT EXISTS indicators(symbol TEXT PRIMARY KEY,data_json TEXT,updated REAL); CREATE TABLE IF NOT EXISTS watchlist(symbol TEXT PRIMARY KEY,added REAL); CREATE TABLE IF NOT EXISTS portfolio(id INTEGER PRIMARY KEY AUTOINCREMENT,broker TEXT,symbol TEXT,quantity REAL,buy_price REAL,added REAL); CREATE TABLE IF NOT EXISTS paper_trades(id INTEGER PRIMARY KEY AUTOINCREMENT,ts REAL,symbol TEXT,side TEXT,quantity REAL,price REAL,note TEXT); CREATE TABLE IF NOT EXISTS telegram_ideas(id INTEGER PRIMARY KEY AUTOINCREMENT,ts REAL,source TEXT,symbol TEXT,cmp REAL,target REAL,stop REAL,post_url TEXT,status TEXT); CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT,updated REAL);''');c.commit()
    def connect(self):
        c=sqlite3.connect(self.path,timeout=30,check_same_thread=False);c.row_factory=sqlite3.Row;return c
    def execute(self,sql,args=()):
        with self.lock,closing(self.connect()) as c:c.execute(sql,args);c.commit()
    def many(self,sql,rows):
        with self.lock,closing(self.connect()) as c:c.executemany(sql,rows);c.commit()
    def rows(self,sql,args=()):
        with self.lock,closing(self.connect()) as c:return [dict(x) for x in c.execute(sql,args).fetchall()]
    def one(self,sql,args=()):
        with self.lock,closing(self.connect()) as c:
            x=c.execute(sql,args).fetchone();return dict(x) if x else None
    def set_meta(self,key,value):self.execute('INSERT INTO meta VALUES(?,?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated=excluded.updated',(key,json.dumps(value),time.time()))
    def get_meta(self,key,default=None):
        x=self.one('SELECT value FROM meta WHERE key=?',(key,))
        if not x:return default
        try:return json.loads(x['value'])
        except Exception:return default
