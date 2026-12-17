"""Offline-tested, fail-closed NSE regular-session gate for pilot only.

Does not determine historical holidays, daily candle finality, or CAS stock
eligibility. The upstream status response must be fetched by the caller and
its reception timestamp must come from the same trustworthy local clock.
"""
from datetime import date, datetime
from zoneinfo import ZoneInfo
import pandas as pd
import upstox_data as u

TZ='Asia/Kolkata'
IST=ZoneInfo(TZ)

def now_ist():
    # Trusted internal wall clock; always explicitly timezone-aware.
    return datetime.now(IST)

def aware(value, source='timestamp'):
    try:
        ts=pd.Timestamp(value)
        if pd.isna(ts) or ts.tzinfo is None:raise ValueError()
        return ts.tz_convert(TZ)
    except (ValueError,TypeError,OverflowError):
        tz=getattr(value,'tzinfo',None)
        kind=type(value).__name__
        tz_name=type(tz).__name__ if tz is not None else 'none'
        raise u.UpstoxError(f'Timezone-aware clock required at {source} (type={kind}, tzinfo={tz_name})') from None

def from_ms(value):
    if isinstance(value,bool) or not isinstance(value,int):raise u.UpstoxError('Invalid timestamp')
    try:
        if value<=0:raise ValueError()
        t=pd.Timestamp(value,unit='ms',tz='UTC').tz_convert(TZ)
        if pd.isna(t):raise ValueError()
        return t
    except (ValueError,TypeError,OverflowError):raise u.UpstoxError('Invalid timestamp') from None

def regular_session(day,timings):
    """Accept exactly one normal NSE 09:15–15:30 session for that date.

    Explicitly reject unknown/duplicate/missing/special sessions: the current
    5m aggregation code cannot safely process special-session rules.
    """
    if not isinstance(day,date) or isinstance(day,datetime) or not isinstance(timings,list):raise u.UpstoxError('Invalid market timings')
    rows=[row for row in timings if isinstance(row,dict) and row.get('exchange')=='NSE']
    if len(rows)!=1:raise u.UpstoxError('NSE market timings unavailable or ambiguous')
    start=from_ms(rows[0].get('start_time'));end=from_ms(rows[0].get('end_time'))
    normal_start=pd.Timestamp(day,tz=TZ)+pd.Timedelta(hours=9,minutes=15)
    normal_end=pd.Timestamp(day,tz=TZ)+pd.Timedelta(hours=15,minutes=30)
    if start!=normal_start or end!=normal_end:raise u.UpstoxError('Nonstandard market session unsupported')
    return start,end

def market_open(now,session,status,received_at,max_age_seconds=90):
    """Require recent response, same-day NORMAL_OPEN and no active CAS phase.

    Upstox last_updated is a status *transition* time, not response freshness;
    freshness uses local received_at. Before the 2026-12-07 schedule change,
    keep the conservative CAS cutoff. Thereafter allow normal trading until
    15:30, still rejecting reported auction, closed or unverified status.
    """
    try:
        now=aware(now);received=aware(received_at)
        if type(max_age_seconds) is not int or not 1<=max_age_seconds<=120:return False
        if now<received or (now-received).total_seconds()>max_age_seconds:return False
        if not isinstance(session,tuple) or len(session)!=2:return False
        start,end=map(aware,session)
        if start.date()!=now.date() or end.date()!=now.date() or received.date()!=now.date():return False
        if start!=now.normalize()+pd.Timedelta(hours=9,minutes=15) or end!=now.normalize()+pd.Timedelta(hours=15,minutes=30):return False
        if not start<=now<end:return False
        if now.date()<date(2026,12,7) and now>=end-pd.Timedelta(minutes=15):return False
        if not isinstance(status,dict) or status.get('exchange')!='NSE' or status.get('status')!='NORMAL_OPEN':return False
        changed=from_ms(status.get('last_updated'))
        if changed<start or changed>received+pd.Timedelta(seconds=5):return False
        # Some eligible segments report a separate NORMAL_OPEN even before
        # the auction. Accept only that explicitly documented state; reject
        # malformed, stale-date, future, or any auction/pre-open phase.
        cas=status.get('cas_eligible_status')
        if cas is not None:
            if not isinstance(cas,dict) or cas.get('status')!='NORMAL_OPEN':return False
            cas_changed=from_ms(cas.get('last_updated'))
            if cas_changed<start or cas_changed>received+pd.Timedelta(seconds=5):return False
        return True
    except (u.UpstoxError,ValueError,TypeError,OverflowError):return False
