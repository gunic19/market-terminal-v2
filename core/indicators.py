from __future__ import annotations
import numpy as np,pandas as pd
def enrich(frame):
    if frame is None or len(frame)<2:return {}
    x=frame.copy().sort_index();c=x['Close'];h=x['High'];l=x['Low'];out={'close':float(c.iloc[-1]),'asof':str(x.index[-1])}
    for n in (20,50,200):out[f'sma{n}']=float(c.rolling(n,min_periods=n).mean().iloc[-1]) if len(x)>=n else None
    d=c.diff();g=d.clip(lower=0).ewm(alpha=1/14,adjust=False,min_periods=14).mean();loss=(-d.clip(upper=0)).ewm(alpha=1/14,adjust=False,min_periods=14).mean();rs=g/loss.replace(0,np.nan);rv=100-100/(1+rs);out['rsi14']=float(rv.iloc[-1]) if pd.notna(rv.iloc[-1]) else None
    tr=pd.concat([h-l,(h-c.shift()).abs(),(l-c.shift()).abs()],axis=1).max(axis=1);atr=tr.ewm(alpha=1/10,adjust=False,min_periods=10).mean();mid=(h+l)/2;upper=mid+3*atr;lower=mid-3*atr;st=[np.nan]*len(x);direction=1
    for i in range(1,len(x)):
        if pd.isna(upper.iloc[i]) or pd.isna(lower.iloc[i]):continue
        prev=st[i-1]
        if direction==1:
            st[i]=max(lower.iloc[i],prev) if np.isfinite(prev) else lower.iloc[i]
            if c.iloc[i]<st[i]:direction=-1;st[i]=upper.iloc[i]
        else:
            st[i]=min(upper.iloc[i],prev) if np.isfinite(prev) else upper.iloc[i]
            if c.iloc[i]>st[i]:direction=1;st[i]=lower.iloc[i]
    out['supertrend']='BUY' if direction==1 else 'SELL'
    loss_line=atr;stop=np.full(len(x),np.nan)
    for i in range(len(x)):
        if not np.isfinite(loss_line.iloc[i]):continue
        p=c.iloc[i-1] if i else c.iloc[i];old=stop[i-1] if i else np.nan
        if not np.isfinite(old):stop[i]=c.iloc[i]-loss_line.iloc[i]
        elif c.iloc[i]>old and p>old:stop[i]=max(old,c.iloc[i]-loss_line.iloc[i])
        elif c.iloc[i]<old and p<old:stop[i]=min(old,c.iloc[i]+loss_line.iloc[i])
        else:stop[i]=c.iloc[i]-loss_line.iloc[i] if c.iloc[i]>old else c.iloc[i]+loss_line.iloc[i]
    out['ut']='BUY' if np.isfinite(stop[-1]) and c.iloc[-1]>stop[-1] else 'SELL' if np.isfinite(stop[-1]) else 'NA'
    out['daily_signal']='STRONG BUY' if out['supertrend']==out['ut']=='BUY' else 'STRONG SELL' if out['supertrend']==out['ut']=='SELL' else 'NEUTRAL'
    sma50=c.rolling(50,min_periods=50).mean();sma200=c.rolling(200,min_periods=200).mean()
    out['trend_change']='BULLISH' if len(x)>=201 and sma50.iloc[-2]<=sma200.iloc[-2] and sma50.iloc[-1]>sma200.iloc[-1] else 'BEARISH' if len(x)>=201 and sma50.iloc[-2]>=sma200.iloc[-2] and sma50.iloc[-1]<sma200.iloc[-1] else None
    return out
