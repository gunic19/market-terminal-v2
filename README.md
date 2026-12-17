# Market Terminal V2 — Clean Architecture

A new Streamlit application. It does not import the old `legacy.py`, old Streamlit UI, or old session engine. The Upstox read-only provider protocol modules are isolated under `providers/`; the application, SQLite store, data lifecycle, and indicators are new.

## Run

```bash
pip install -r requirements.txt
export UPSTOX_ANALYTICS_TOKEN="your_upstox_access_token"
streamlit run streamlit_app.py
```

Streamlit Community Cloud → App settings → Secrets:

```toml
UPSTOX_ANALYTICS_TOKEN = "your_access_token"
```

Never commit or share the token. It is read only on the server.

## Architecture

- Upstox Full Feed V3 WebSocket is the live quote source. A session/quote freshness gate withholds unverified live prices.
- Daily OHLCV history loads in a separate background worker and persists in SQLite. History failures do not terminate the WebSocket worker.
- At/after 15:30 IST on weekdays, a separate Yahoo Finance EOD worker starts for the entire mapped universe. It accepts only rows whose date matches the current IST date, and labels close finality as unverified. Holidays and Yahoo publication delays naturally produce missing rows rather than relabelling yesterday as today.
- SQLite stores instruments, daily candles, live quotes, watchlist, holdings, paper trades and imported Telegram ideas.
- Technical indicators are pure calculations over dated OHLCV. Daily ST/UT and the separate 5-minute agreement scanner are isolated.
- The 5-minute scanner emits only matching Supertrend + UT BUY or SELL results. It is deliberately batch-limited to the selected symbols to respect provider rate limits.
- No broker order placement and no stale quote promotion.

## First runnable feature set

Market overview, daily movers, daily ST/UT signals, stock screener, stock insight, sector view, watchlist, CSV portfolio import, paper-trading ledger, Telegram ideas CSV inbox, and separate 5-minute ST+UT scan. Navigation preserves the major reference app sections. Mutual Funds has a separate landing module, but its AMFI/MFapi connector is not yet implemented; no synthetic NAV data is shown.

## Operational limitations

- Included NSE industry master is dated reference data; replace it when exchange universe changes.
- Full-universe daily history warm-up is sequential and provider-rate-limited. The WebSocket starts independently.
- Yahoo EOD refresh uses bounded batches and may be delayed or rate-limited; a date match does not certify exchange close finality. It starts when the app is active after 15:30 IST.
- Streamlit Cloud local disk can be ephemeral. Use persistent volume or managed Postgres for durable data across redeploys.
- Live tests require the user's server-side Upstox token and deployed runtime. No credentials are included in this archive.
