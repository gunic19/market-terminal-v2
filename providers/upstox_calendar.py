"""Experimental provider calendar gate for regular NSE 5-minute history.

Input is a freshly received, current-year Upstox holidays response plus one
Upstox timings response for EVERY date in the requested range. It is not an
exchange-certified calendar, does not establish actual candle finality, and
has only synthetic tests. Special sessions, year boundaries and ambiguous
closures fail closed. Never expose it as a production/live guarantee.
"""
from datetime import date,datetime,timedelta
import re
from copy import deepcopy
import pandas as pd
import upstox_data as u
import upstox_session as session

MAX_DAYS=30
MAX_AGE_SECONDS=6*60*60

def _fresh(received,now):
    received=session.aware(received);now=session.aware(now)
    if received>now or (now-received).total_seconds()>MAX_AGE_SECONDS:raise u.UpstoxError('Stale or future calendar response')
    return received

def _holiday_flags(rows,year):
    if not isinstance(rows,list) or not rows or len(rows)>500:raise u.UpstoxError('Holiday list unavailable')
    by_day={}
    for r in rows:
        if not isinstance(r,dict):raise u.UpstoxError('Invalid holiday record')
        raw=r.get('date');kind=r.get('holiday_type');closed=r.get('closed_exchanges');opened=r.get('open_exchanges')
        if not isinstance(raw,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',raw):raise u.UpstoxError('Invalid holiday date')
        try:d=date.fromisoformat(raw)
        except ValueError:raise u.UpstoxError('Invalid holiday date') from None
        if d.year!=year or kind not in ('TRADING_HOLIDAY','SETTLEMENT_HOLIDAY','SPECIAL_TIMING') or not isinstance(closed,list) or not all(isinstance(x,str) for x in closed) or not isinstance(opened,list):raise u.UpstoxError('Invalid holiday response')
        opens=[]
        for x in opened:
            if not isinstance(x,dict) or not isinstance(x.get('exchange'),str):raise u.UpstoxError('Invalid holiday exchange')
            opens.append(x['exchange'])
        if len(opens)!=len(set(opens)) or len(closed)!=len(set(closed)) or set(opens)&set(closed):raise u.UpstoxError('Conflicting holiday response')
        flags=by_day.setdefault(d,{'closed':False,'special':False})
        if kind=='TRADING_HOLIDAY' and 'NSE' in closed:flags['closed']=True
        if kind=='SPECIAL_TIMING' and ('NSE' in opens or 'NSE' in closed):flags['special']=True
        if kind=='TRADING_HOLIDAY' and 'NSE' in opens:flags['special']=True
    return by_day

class CalendarSnapshot:
    """Experimental snapshot; construction validates every date."""
    __slots__=('_days','_open','_received','_year','_all_starts')
    def __init__(self,start,end,holidays,holidays_received,timings_by_day,now):
        now=session.aware(now);_fresh(holidays_received,now)
        if any(not isinstance(x,date) or isinstance(x,datetime) for x in (start,end)) or start>end or end>now.date() or start.year!=end.year or end.year!=now.year or (end-start).days>=MAX_DAYS:raise u.UpstoxError('Unsupported calendar range')
        flags=_holiday_flags(holidays,now.year)
        days=tuple(start+timedelta(days=i) for i in range((end-start).days+1))
        if not isinstance(timings_by_day,dict) or set(timings_by_day)!=set(days):raise u.UpstoxError('Missing or unexpected date timings')
        opens=[];received=[session.aware(holidays_received)]
        for day in days:
            item=timings_by_day[day]
            if not isinstance(item,(tuple,list)) or len(item)!=2 or not isinstance(item[0],list):raise u.UpstoxError('Invalid timing response')
            rows,at=item;received.append(_fresh(at,now))
            if any(not isinstance(x,dict) or not isinstance(x.get('exchange'),str) for x in rows):raise u.UpstoxError('Malformed timing row')
            nse=[r for r in rows if r['exchange']=='NSE'];dayflags=flags.get(day,{'closed':False,'special':False})
            if dayflags['special']:raise u.UpstoxError('Special sessions unsupported')
            if nse:
                if day.weekday()>=5 or dayflags['closed']:raise u.UpstoxError('Conflicting or special session')
                session.regular_session(day,rows);opens.append(day)
            elif day.weekday()<5 and not dayflags['closed']:
                raise u.UpstoxError('Unconfirmed weekday closure')
        self._days=days;self._open=tuple(opens);self._received=tuple(received);self._year=now.year
        # Immutable 5-minute grid: starts() is called repeatedly by quote and
        # intraday workers. Precompute once instead of rebuilding 75+ pandas
        # timestamps on every validity check.
        self._all_starts=tuple(
            pd.Timestamp(day,tz=session.TZ)+pd.Timedelta(hours=9,minutes=15+5*i)
            for day in self._open for i in range(75)
        )
    @property
    def open_days(self):return self._open
    def starts(self,now):
        now=session.aware(now)
        if now.year!=self._year or now.date()!=self._days[-1]:raise u.UpstoxError('Calendar does not cover current date')
        for received in self._received:_fresh(received,now)
        # The tuple is immutable and sorted. Filter only by the current time;
        # calendar validity/freshness checks above remain unchanged.
        cutoff=now-pd.Timedelta(minutes=5)
        return tuple(t for t in self._all_starts if t<=cutoff)

class CalendarCollector:
    """Bounded, explicit-step REST collection. No background scheduling.

    A step makes at most max_calls requests, shares the client's rate limiter,
    and stops on any error. A 401/403/429 never triggers an automatic retry.
    Caller may discard the collector and explicitly start again after fixing
    the underlying problem. No token or provider response is exposed in status.
    """
    def __init__(self,client,start,end,clock):
        from threading import Lock
        now=session.aware(clock())
        if any(not isinstance(x,date) or isinstance(x,datetime) for x in (start,end)) or start>end or end>now.date() or start.year!=end.year or end.year!=now.year or (end-start).days>=MAX_DAYS:raise u.UpstoxError('Unsupported calendar range')
        self._client=client;self._start=start;self._end=end;self._clock=clock;self._lock=Lock();self._holidays=None;self._holiday_at=None;self._timings={}
        self._pending=[start+timedelta(days=i) for i in range((end-start).days+1)];self._state='ready_to_collect';self._reason=''
    def status(self):
        return {'state':self._state,'dates_collected':len(self._timings),'dates_total':(self._end-self._start).days+1,'holidays_collected':self._holidays is not None,'reason':self._reason,'production_ready':False}
    def step(self,max_calls=1):
        if type(max_calls) is not int or not 1<=max_calls<=5:raise u.UpstoxError('Invalid calendar step size')
        if not self._lock.acquire(blocking=False):raise u.UpstoxError('Calendar collection already running')
        try:
            if self._state in ('paused','unavailable','complete'):return self.status()
            for _ in range(max_calls):
                try:
                    now=session.aware(self._clock())
                    if now.date()!=self._end or now.year!=self._end.year:raise u.UpstoxError('Calendar date changed')
                    if self._holidays is None:
                        rows=self._client.nse_holidays();at=session.aware(self._clock())
                        _fresh(now,at);_holiday_flags(rows,at.year)
                        self._holidays=deepcopy(rows);self._holiday_at=at
                    elif self._pending:
                        day=self._pending[0];rows=self._client.nse_timings(day);at=session.aware(self._clock())
                        _fresh(now,at)
                        if not isinstance(rows,list):raise u.UpstoxError('Invalid timing response')
                        self._timings[day]=(deepcopy(rows),at);self._pending.pop(0)
                    if self._holidays is not None and not self._pending:
                        CalendarSnapshot(self._start,self._end,self._holidays,self._holiday_at,self._timings,self._clock())
                        self._state='complete';break
                    self._state='collecting'
                except u.UpstoxError as e:
                    message=str(e)
                    self._state='paused' if any(x in message for x in ('HTTP 401','HTTP 403','HTTP 429')) else 'unavailable'
                    self._reason='authentication or rate limit; restart only after resolving' if self._state=='paused' else 'calendar unavailable or invalid';break
                except Exception:
                    self._state='unavailable';self._reason='calendar unavailable or invalid';break
            return self.status()
        finally:self._lock.release()
    def snapshot(self):
        if self._state!='complete':raise u.UpstoxError('Calendar collection incomplete')
        return CalendarSnapshot(self._start,self._end,self._holidays,self._holiday_at,self._timings,self._clock())
