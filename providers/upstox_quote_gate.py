"""Conservative experimental gate for displaying streaming quotes.

Calendar and market status are provider-reported, not independently certified.
The gate hides prices on stale, closed, unverified, special or CAS sessions.
It is not a guarantee of execution, timely prices, or data finality.
"""
from datetime import datetime
import threading
import upstox_data as u
import upstox_session as session
from upstox_calendar import CalendarSnapshot

class QuoteGate:
    def __init__(self,client,clock=None,stop=None,on_fatal=None):
        self.client=client;self.clock=clock or session.now_ist;self.stop=stop or threading.Event();self.on_fatal=on_fatal
        self.lock=threading.RLock();self.fatal_code='';self.failure_reason='';self.calendar=None;self.times=None;self.status_row=None;self.received=None;self.state='starting';self.thread=None
    def refresh(self):
        now=session.aware(self.clock(),'quote_gate.initial_clock');day=now.date()
        with self.lock:calendar=self.calendar
        if calendar is None or day not in calendar.open_days:
            holidays=self.client.nse_holidays();hat=session.aware(self.clock(),'quote_gate.after_nse_holidays');timings=self.client.nse_timings(day);tat=session.aware(self.clock(),'quote_gate.after_nse_timings');now=session.aware(self.clock(),'quote_gate.calendar_snapshot_clock')
            calendar=CalendarSnapshot(day,day,holidays,hat,{day:(timings,tat)},now)
            if day not in calendar.open_days:raise u.UpstoxError('Market closed')
            times=session.regular_session(day,timings)
        else:
            try:calendar.starts(now)
            except u.UpstoxError:
                with self.lock:self.calendar=None;self.times=None
                raise
            with self.lock:times=self.times
        data=self.client.nse_status();received=session.aware(self.clock(),'quote_gate.after_nse_status');now=session.aware(self.clock(),'quote_gate.market_status_clock')
        if self.stop.is_set():return
        with self.lock:
            self.calendar=calendar;self.times=times;self.status_row=data;self.received=received
            self.state='open' if session.market_open(now,times,data,received) else 'closed_or_unverified'
    def valid(self):
        try:
            now=session.aware(self.clock(),'quote_gate.validity_clock')
            with self.lock:
                if self.stop.is_set() or self.calendar is None or self.times is None:return False
                self.calendar.starts(now)
                return bool(session.market_open(now,self.times,self.status_row,self.received))
        except (u.UpstoxError,ValueError,TypeError):return False
    def start(self):
        with self.lock:
            if self.thread and self.thread.is_alive():return
            self.thread=threading.Thread(target=self._run,name='upstox-quote-gate',daemon=True);self.thread.start()
    def _run(self):
        while not self.stop.is_set():
            try:self.refresh()
            except u.UpstoxError as e:
                fatal=any(x in str(e) for x in ('HTTP 401','HTTP 403','HTTP 429'))
                with self.lock:
                    self.state='paused' if fatal else 'unavailable';self.failure_reason=str(e)[:180];self.status_row=None;self.received=None
                    self.fatal_code=('rate_limit' if 'HTTP 429' in str(e) else 'auth' if fatal else '')
                if fatal:
                    if self.on_fatal:self.on_fatal()
                    return
            except Exception:
                with self.lock:self.state='unavailable';self.status_row=None;self.received=None
            if self.stop.wait(30):return
    def snapshot(self):
        valid=self.valid()
        with self.lock:return {'state':self.state if valid else ('paused' if self.state=='paused' else 'unavailable'),'market_verified':valid,'reason':self.failure_reason}
