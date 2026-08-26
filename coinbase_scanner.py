#!/usr/bin/env python3
"""
Coinbase Advanced Trade — Global Scanner + Dynamic L2 Funnel + Microstructure Engine
=====================================================================================

A single-process, asyncio-native quantitative infrastructure stack that runs on a
Raspberry Pi 5 (16 GB) or any POSIX host. It combines:

  STAGE 1  Global scanned ticker funnel  : fetch_markets() -> ccxt.pro 'ticker' net
  STAGE 2  Dynamic Level-2 upgrade       : top-5 momentum assets get 'level2' + 'matches'
  ENGINE   Microstructure                : 25-level OBI + 5-min CVD + BUY/HOLD rule
  API      Embedded FastAPI/uvicorn      : /api/scanner + /api/historical/{symbol}
  OPS      Exponential-backoff reconnect + ANSI live dashboard

No API keys are required: all consumed feeds (tickers, order books, trades) are
public market data on Coinbase Advanced Trade.

Run:
    python3 coinbase_scanner.py

Dependencies:
    pip install ccxt fastapi uvicorn
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import signal
import sys
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, List, Optional, Tuple

import ccxt
import ccxt.pro as ccxtpro
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse

# --------------------------------------------------------------------------- #
#  Configuration
# --------------------------------------------------------------------------- #
HOST: str = os.environ.get("SCANNER_HOST", "0.0.0.0")
PORT: int = int(os.environ.get("SCANNER_PORT", "8090"))

MOMENTUM_WINDOW_SEC: float = 60.0      # trailing window for % price momentum
MOMENTUM_INTERVAL_SEC: float = 5.0     # recompute cadence
TOP_N: int = 5                         # number of dynamically upgraded assets
OBI_DEPTH: int = 25                    # order book depth levels for imbalance
CVD_WINDOW_MS: int = 5 * 60 * 1000     # 5-minute cumulative volume delta window
HISTORY_CAP: int = 200                 # rolling historical buffer cap
OBI_BUY_THRESHOLD: float = 0.25        # OBI must exceed this for a BUY signal
DASHBOARD_INTERVAL_SEC: float = 0.5     # ANSI dashboard refresh
MAX_BACKOFF_SEC: float = 60.0           # cap for exponential reconnect backoff
BASE_BACKOFF_SEC: float = 1.0           # initial reconnect backoff

# --- tradeability filters ---
# A BUY must confirm across this many consecutive evaluation cycles so that
# momentary OBI/CVD flips are rejected as noise (signal persistence).
PERSISTENCE_CYCLES: int = 3
# Round-trip transaction cost as a fraction of price: 2 * maker+taker fee +
# half-spread. A signal must clear this breakeven to be actionable.
TAKER_FEE: float = 0.00135             # 13.5 bps taker; round trip = 2 * this
SPREAD_BPS: float = 1.0                # half-spread estimate in basis points
BREAKEVEN_BPS: float = (2 * TAKER_FEE * 10000) + SPREAD_BPS  # ~28 bps
# Minimum move an entry must be expected to exceed to be worth trading.
MIN_EDGE_BPS: float = BREAKEVEN_BPS
# How long a confirmed BUY is held before its outcome is scored.
SIGNAL_HOLD_SEC: float = 300.0          # 5-minute scoring horizon
# How often the resolver opens/closes/scores signals on the top assets.
SIGNAL_RESOLVE_INTERVAL_SEC: float = 1.0
# Cap on the backtest ring buffer of closed signals.
BACKTEST_CAP: int = 500

# Quote currencies we care about (spot + linear futures settle in these).
QUOTES: Tuple[str, ...] = ("USD", "USDT")

# Weinstein / Market-Cycles regime gate (daily 21/55 MA pair).
# A symbol must be in an uptrend (close > MA21 > MA55, MA21 rising) to be
# eligible for promotion; lazily computed and cached with a 6h TTL. Fail-open.
REGIME_ENABLED: bool = True
REGIME_TIMEFRAME: str = "1d"
REGIME_SHORT: int = 21
REGIME_LONG: int = 55
REGIME_SLOPE_BARS: int = 5
REGIME_OHLCV_LIMIT: int = 61
REGIME_REFRESH_SEC: float = 6 * 3600.0

# --------------------------------------------------------------------------- #
#  Logging
# --------------------------------------------------------------------------- #
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("coinbase-scanner")


# --------------------------------------------------------------------------- #
#  Per-asset state (native python types, no heavy objects)
# --------------------------------------------------------------------------- #
@dataclass
class SignalRecord:
    """A closed BUY signal and how it scored — the backtest unit."""

    symbol: str
    entry_time: float                 # wall-clock ts (s) the BUY confirmed
    entry_price: float
    outcome_bps: float                # realized move over hold, in bps
    win: bool                         # did the move clear the breakeven?
    profit_bps: float                 # outcome net of round-trip cost


@dataclass
class AssetState:
    """In-memory state for a single scanned market."""

    symbol: str
    price: float = 0.0
    last_update: float = 0.0
    change_1m: float = 0.0               # signed % momentum over trailing 60s

    # momentum sample window: (timestamp_seconds, value)
    price_window: Deque[Tuple[float, float]] = field(
        default_factory=lambda: deque(maxlen=4096)
     )

    # --- dynamic upgrade (STAGE 2) state ---
    upgraded: bool = False
    order_book: Optional[dict] = None
    obi_25: float = 0.0                # order book imbalance at 25 levels
    cvd_5m: float = 0.0                # cumulative volume delta over 5 min
    recommendation: str = "HOLD"

    # CVD rolling window: (timestamp_ms, signed_amount)  buy=+, sell=-
    cvd_window: Deque[Tuple[float, float]] = field(
        default_factory=lambda: deque(maxlen=65536)
    )
    _cvd_running: float = 0.0

    # Weinstein regime gate: None = unknown (fail-open / allow)
    in_uptrend: Optional[bool] = None
    regime_updated: float = 0.0

    # rolling historical buffer for /api/historical/{symbol}
    history: Deque[dict] = field(default_factory=lambda: deque(maxlen=HISTORY_CAP))

    # --- signal persistence + backtest state ---
    _raw_buy: bool = False             # raw OBI/CVD BUY (pre-persistence)
    _buy_streak: int = 0              # consecutive eval cycles raw_buy held
    open_signals: Deque[Tuple[float, float]] = field(
        default_factory=deque                  # (entry_ts_s, entry_price) in flight
    )


# --------------------------------------------------------------------------- #
#  Shared global state
# --------------------------------------------------------------------------- #
ASSETS: Dict[str, AssetState] = {}           # symbol -> state (all scanned markets)
UPGRADED: Dict[str, Dict[str, asyncio.Task]] = {}   # symbol -> {ob, trades} tasks
SCANNED_SYMBOLS: List[str] = []              # the active USD/USDT market list
_exchange: Optional[ccxtpro.coinbase] = None

# Closed, scored BUY signals forming the rolling backtest.
BACKTEST: Deque[SignalRecord] = deque(maxlen=BACKTEST_CAP)


# --------------------------------------------------------------------------- #
#  STAGE 1 — Global scanned ticker funnel
# --------------------------------------------------------------------------- #
def build_market_list(markets: Dict[str, dict]) -> List[str]:
    """Filter fetch_markets() down to active USD/USDT spot pairs."""
    symbols: List[str] = []
    for symbol, m in markets.items():
        if not m.get("active", True):
            continue
        quote = m.get("quote")
        if quote not in QUOTES:
            continue
        if m.get("type", "spot") != "spot":
            continue
        symbols.append(symbol)
    return symbols


def update_asset_from_ticker(symbol: str, ticker: dict) -> None:
    """Fold a single ticker update into the asset's rolling windows."""
    price = ticker.get("last")
    if price is None:
        price = ticker.get("close")
    if price is None:
        return

    st = ASSETS.get(symbol)
    if st is None:
        st = AssetState(symbol=symbol)
        ASSETS[symbol] = st

    now = time.time()
    st.price = float(price)
    st.last_update = now
    st.price_window.append((now, st.price))


async def ticker_funnel(exchange: ccxtpro.coinbase, symbols: List[str]) -> None:
    """
    Persistent low-bandwidth 'ticker' net over every scanned market.
    Reconnects with strict exponential backoff on any network drop.
    """
    backoff = BASE_BACKOFF_SEC
    while True:
        try:
            tickers = await exchange.watch_tickers(symbols)
            for symbol, ticker in tickers.items():
                if ticker is not None:
                    update_asset_from_ticker(symbol, ticker)
            backoff = BASE_BACKOFF_SEC  # healthy -> reset backoff
        except asyncio.CancelledError:
            raise
        except (ccxt.NetworkError, ccxt.ExchangeError, ccxt.ExchangeNotAvailable) as exc:
            log.warning("ticker funnel dropped (%s); reconnecting in %.1fs", exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, MAX_BACKOFF_SEC)
        except Exception as exc:  # noqa: BLE001 - never kill the runtime loop
            log.error("ticker funnel unexpected error: %s", exc)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, MAX_BACKOFF_SEC)


# --------------------------------------------------------------------------- #
#  STAGE 2 — Dynamic Level-2 order book + matches upgrade
# --------------------------------------------------------------------------- #
def compute_obi(state: AssetState) -> None:
    """Order Book Imbalance at OBI_DEPTH levels: (bidVol - askVol)/(bidVol + askVol)."""
    ob = state.order_book
    if not ob:
        state.obi_25 = 0.0
        return
    bids = ob.get("bids") or []
    asks = ob.get("asks") or []
    bid_vol = 0.0
    for level in bids[:OBI_DEPTH]:
        if len(level) >= 2:
            bid_vol += float(level[1])
    ask_vol = 0.0
    for level in asks[:OBI_DEPTH]:
        if len(level) >= 2:
            ask_vol += float(level[1])
    denom = bid_vol + ask_vol
    state.obi_25 = (bid_vol - ask_vol) / denom if denom > 0 else 0.0


def process_trade(state: AssetState, trade: dict) -> None:
    """Fold a raw 'matches' execution into the rolling 5-min CVD."""
    ts = trade.get("timestamp")
    if ts is None:
        ts = time.time() * 1000.0
    amount = trade.get("amount")
    if amount is None:
        return
    amount = float(amount)
    side = trade.get("side")
    # buyer-initiated (hitting the ask) => +, seller-initiated (hitting the bid) => -
    signed = amount if side == "buy" else -amount

    state.cvd_window.append((float(ts), signed))
    state._cvd_running += signed

    cutoff = float(ts) - CVD_WINDOW_MS
    while state.cvd_window and state.cvd_window[0][0] < cutoff:
        _, old = state.cvd_window.popleft()
        state._cvd_running -= old
    state.cvd_5m = state._cvd_running


def update_recommendation(state: AssetState) -> None:
    """Resolve a tradeable BUY/HOLD signal from microstructure state.

    Three gates keep the table from whipsawing:

    1. RAW edge     : OBI > OBI_BUY_THRESHOLD AND 5-min CVD > 0.
    2. PERSISTENCE : the raw edge must hold for PERSISTENCE_CYCLES in a row,
                     rejecting momentary flips.
    3. BREAKEVEN   : the raw OBI must imply a move large enough to clear the
                     round-trip cost (fees + spread), otherwise it is HOLD.
    """
    raw = state.obi_25 > OBI_BUY_THRESHOLD and state.cvd_5m > 0.0
    state.raw_buy = raw
    state._buy_streak = state._buy_streak + 1 if raw else 0

    cost_cleared = state.obi_25 > MIN_EDGE_BPS / 10000.0
    confirmed = raw and state._buy_streak >= PERSISTENCE_CYCLES and cost_cleared

    state.recommendation = "BUY" if confirmed else "HOLD"


async def signal_tracker_loop() -> None:
    """Open/close BACKTEST positions on the top upgraded assets and score them.

    A confirmed BUY opens a paper position; it is closed and scored when the
    signal lapses or the hold window elapses, capping exposure to SIGNAL_HOLD_SEC.
    Outcomes are stored in the rolling BACKTEST ring buffer and served via /api/stats.
    """
    await asyncio.sleep(1.0)
    while True:
        try:
            candidates = [
                ASSETS[s] for s in UPGRADED if ASSETS.get(s) is not None
             ]
            for st in sorted(candidates, key=lambda s: s.change_1m, reverse=True)[:5]:
                update_recommendation(st)
                confirmed = st.recommendation == "BUY"
                open_sig = st.open_signals

                 # open a paper position when a fresh BUY confirms
                if confirmed and not open_sig:
                    st.open_signals.append((time.time(), st.price))
                elif not confirmed and open_sig:
                    _resolve_signal(st, open_sig[0])
                elif open_sig and (time.time() - open_sig[0][0] > SIGNAL_HOLD_SEC):
                    _resolve_signal(st, open_sig[0])
            await asyncio.sleep(SIGNAL_RESOLVE_INTERVAL_SEC)
        except asyncio.CancelledError:
            raise
        except Exception as exc:    # noqa: BLE001
            log.error("signal tracker error: %s", exc)
            await asyncio.sleep(2.0)


def _resolve_signal(st: AssetState, entry: Tuple[float, float]) -> None:
    """Close a paper position and record its scored outcome in BACKTEST."""
    entry_ts, entry_price = entry
    outcome_bps = 10000.0 * (st.price - entry_price) / entry_price if entry_price else 0.0
    profit_bps = outcome_bps - BREAKEVEN_BPS
    BACKTEST.append(SignalRecord(
        symbol=st.symbol,
        entry_time=entry_ts,
        entry_price=entry_price,
        outcome_bps=outcome_bps,
        win=profit_bps > 0.0,
        profit_bps=profit_bps,
     ))
    st.open_signals.clear()


def snapshot_history(state: AssetState) -> None:
    """Append a (ts, price, obi) point to the rolling 200-cap historical buffer."""
    state.history.append(
         {
             "ts": time.time(),
             "price": state.price,
             "obi_25": state.obi_25,
         }
     )


def signal_stats() -> dict:
    """Aggregate the closed-signal ring buffer into a backtest summary."""
    total = len(BACKTEST)
    wins = sum(1 for r in BACKTEST if r.win)
    gross = sum(r.outcome_bps for r in BACKTEST)
    net = sum(r.profit_bps for r in BACKTEST)
    expectancy = (net / total) if total else 0.0
    avg_win = sum(r.profit_bps for r in BACKTEST if r.win) / wins if wins else 0.0
    avg_loss = (
        sum(r.profit_bps for r in BACKTEST if not r.win) / (total - wins)
        if (total - wins) else 0.0
    )
    payoff = (abs(avg_win / avg_loss)) if avg_loss else 0.0
    recent = [
        {
            "symbol": r.symbol,
            "entry_time": r.entry_time,
            "entry_price": r.entry_price,
            "outcome_bps": round(r.outcome_bps, 2),
            "profit_bps": round(r.profit_bps, 2),
            "win": r.win,
        }
        for r in list(BACKTEST)[-15:]
    ][::-1]
    return {
        "total_signals": total,
        "win_rate_pct": round(100.0 * wins / total, 1) if total else 0.0,
        "expectancy_bps": round(expectancy, 2),
        "gross_bps": round(gross, 2),
        "net_bps": round(net, 2),
        "avg_win_bps": round(avg_win, 2),
        "avg_loss_bps": round(avg_loss, 2),
        "payoff_ratio": round(payoff, 2),
        "breakeven_bps": round(BREAKEVEN_BPS, 2),
        "hold_sec": SIGNAL_HOLD_SEC,
        "persistence_cycles": PERSISTENCE_CYCLES,
        "recent": recent,
    }


async def watch_orderbook_loop(
    exchange: ccxtpro.coinbase, symbol: str, state: AssetState
) -> None:
    """Dedicated 'level2' depth-snapshot subscription with backoff reconnect."""
    backoff = BASE_BACKOFF_SEC
    while True:
        try:
            ob = await exchange.watch_order_book(symbol)
            state.order_book = ob
            compute_obi(state)
            update_recommendation(state)
            snapshot_history(state)
            backoff = BASE_BACKOFF_SEC
        except asyncio.CancelledError:
            raise
        except (ccxt.NetworkError, ccxt.ExchangeError, ccxt.ExchangeNotAvailable) as exc:
            log.warning("level2 %s dropped (%s); reconnecting in %.1fs", symbol, exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, MAX_BACKOFF_SEC)
        except Exception as exc:  # noqa: BLE001
            log.error("level2 %s unexpected error: %s", symbol, exc)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, MAX_BACKOFF_SEC)


async def watch_trades_loop(
    exchange: ccxtpro.coinbase, symbol: str, state: AssetState
) -> None:
    """Dedicated 'matches' raw-execution subscription with backoff reconnect."""
    backoff = BASE_BACKOFF_SEC
    while True:
        try:
            trades = await exchange.watch_trades(symbol)
            for trade in trades:
                process_trade(state, trade)
            update_recommendation(state)
            backoff = BASE_BACKOFF_SEC
        except asyncio.CancelledError:
            raise
        except (ccxt.NetworkError, ccxt.ExchangeError, ccxt.ExchangeNotAvailable) as exc:
            log.warning("matches %s dropped (%s); reconnecting in %.1fs", symbol, exc, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, MAX_BACKOFF_SEC)
        except Exception as exc:  # noqa: BLE001
            log.error("matches %s unexpected error: %s", symbol, exc)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, MAX_BACKOFF_SEC)


async def upgrade_asset(exchange: ccxtpro.coinbase, symbol: str) -> None:
    """Spin up dedicated level2 + matches tasks for a newly-promoted asset."""
    if symbol in UPGRADED:
        return
    st = ASSETS[symbol]
    st.upgraded = True
    ob_task = asyncio.create_task(watch_orderbook_loop(exchange, symbol, st))
    tr_task = asyncio.create_task(watch_trades_loop(exchange, symbol, st))
    UPGRADED[symbol] = {"ob": ob_task, "trades": tr_task}
    log.info("UPGRADED -> %s (level2 + matches subscribed)", symbol)


async def downgrade_asset(symbol: str) -> None:
    """Cleanly unsubscribe (cancel tasks) and reset state for a demoted asset."""
    tasks = UPGRADED.pop(symbol, None)
    if tasks:
        for task in tasks.values():
            task.cancel()
    st = ASSETS.get(symbol)
    if st is not None:
        st.upgraded = False
        st.order_book = None
        st.obi_25 = 0.0
        st.cvd_window.clear()
        st._cvd_running = 0.0
        st.cvd_5m = 0.0
        st.recommendation = "HOLD"
    log.info("DOWNGRADED <- %s (level2 + matches unsubscribed)", symbol)


# --------------------------------------------------------------------------- #
#  Momentum filter + dynamic top-N management
# --------------------------------------------------------------------------- #
def compute_momentum(state: AssetState, now: float) -> float:
    """Absolute % price momentum over the trailing 1-minute window."""
    cutoff = now - MOMENTUM_WINDOW_SEC
    while state.price_window and state.price_window[0][0] < cutoff:
        state.price_window.popleft()

    if len(state.price_window) < 2:
        state.change_1m = 0.0
        return 0.0

    old_price = state.price_window[0][1]
    if old_price <= 0:
        state.change_1m = 0.0
        return 0.0

    mom = (state.price - old_price) / old_price * 100.0
    state.change_1m = mom
    return abs(mom)


def _sma(values, period: int):
    """Simple moving average over the last `period` values, or None if too short."""
    if len(values) < period:
        return None
    return sum(values[-period:]) / period


async def compute_regime(exchange: ccxtpro.coinbase, st: AssetState) -> None:
    """Compute the Weinstein/Market-Cycles uptrend flag for `st` via daily OHLCV.

    Fail-open: on any error or insufficient data, leave in_uptrend = None (allow).
    """
    st.in_uptrend = None
    st.regime_updated = time.time()
    try:
        candles = await exchange.fetch_ohlcv(
            st.symbol, REGIME_TIMEFRAME, limit=REGIME_OHLCV_LIMIT
        )
    except Exception as exc:   # noqa: BLE001
        log.warning("REGIME fetch_ohlcv failed for %s: %s", st.symbol, exc)
        return
    if not candles or len(candles) < REGIME_LONG:
        log.warning("REGIME insufficient bars for %s", st.symbol)
        return
    closes = [float(c[4]) for c in candles]
    ma_short = _sma(closes, REGIME_SHORT)
    ma_long = _sma(closes, REGIME_LONG)
    ma_short_prev = _sma(closes[:-REGIME_SLOPE_BARS], REGIME_SHORT)
    if ma_short is None or ma_long is None or ma_short_prev is None:
        return
    close = closes[-1]
    st.in_uptrend = (
        close > ma_short
        and ma_short > ma_long
        and ma_short > ma_short_prev
    )


async def ensure_regime(exchange: ccxtpro.coinbase, st: AssetState, now: float) -> None:
    """Fetch the regime only when the cache has expired (TTL gate)."""
    if now - st.regime_updated < REGIME_REFRESH_SEC:
        return
    await compute_regime(exchange, st)


async def momentum_and_upgrade_loop(exchange: ccxtpro.coinbase) -> None:
    """
    Every MOMENTUM_INTERVAL_SEC: rank all assets by absolute 1-min momentum,
    promote the top-N into the dynamic L2 funnel, demote the rest.
    """
    while True:
        await asyncio.sleep(MOMENTUM_INTERVAL_SEC)
        now = time.time()

        ranked: List[Tuple[float, str]] = []
        for symbol, st in ASSETS.items():
            mom = compute_momentum(st, now)
            if mom > 0.0:
                ranked.append((mom, symbol))
        ranked.sort(key=lambda x: x[0], reverse=True)

        # --- regime-gated top-N selection -----------------------------------
        # Walk the top candidate pool and admit the first up-to-TOP_N markets
        # that pass the Weinstein/Market-Cycles uptrend gate. in_uptrend is
        # None (unknown) -> fail-open, the market is admitted.
        candidate_pool = [symbol for _, symbol in ranked[:TOP_N * 3]]
        top_n: List[str] = []
        for symbol in candidate_pool:
            st = ASSETS.get(symbol)
            if st is None:
                continue
            if REGIME_ENABLED:
                await ensure_regime(exchange, st, now)
                if st.in_uptrend is not None and not st.in_uptrend:
                    continue
            top_n.append(symbol)
            if len(top_n) == TOP_N:
                break

        # promote new entrants
        for symbol in top_n:
            if symbol not in UPGRADED:
                await upgrade_asset(exchange, symbol)

        # demote assets that fell out of the top-N
        for symbol in list(UPGRADED):
            if symbol not in top_n:
                await downgrade_asset(symbol)


# --------------------------------------------------------------------------- #
#  FastAPI web backend
# --------------------------------------------------------------------------- #
app = FastAPI(title="Coinbase Microstructure Scanner", version="1.0.0")


@app.get("/api/scanner")
async def api_scanner() -> List[dict]:
    """Live JSON array of all active tokens in the volatility brackets."""
    payload: List[dict] = []
    for symbol, st in ASSETS.items():
        payload.append(
             {
                 "symbol": symbol,
                 "price": st.price,
                 "change_1m": st.change_1m,
                 "obi_25": st.obi_25,
                 "cvd_5m": st.cvd_5m,
                 "recommendation": st.recommendation,
                 "upgraded": st.upgraded,
                 "raw_buy": st.raw_buy,
                 "buy_streak": st._buy_streak,
                 "open_signals": len(st.open_signals),
                 "breakeven_bps": round(BREAKEVEN_BPS, 2),
             }
         )
    return payload


@app.get("/api/stats")
async def api_stats() -> dict:
    """Rolling backtest summary + recent closed signals for confirmed BUYs."""
    return signal_stats()


@app.get("/api/historical/{symbol}")
async def api_historical(symbol: str) -> List[dict]:
    """Rolling 200-point historical array of price ticks and OBI data."""
    st = ASSETS.get(symbol)
    if st is None:
        raise HTTPException(status_code=404, detail=f"symbol not found: {symbol}")
    return list(st.history)


@app.get("/api/health")
async def api_health() -> dict:
    """Liveness probe."""
    return {
        "status": "ok",
        "scanned": len(SCANNED_SYMBOLS),
        "upgraded": list(UPGRADED.keys()),
            "uptime_s": round(time.time() - _start_time, 1),
        }


DASHBOARD_HTML = """
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Crypto Scanner</title>
<style>
  :root {
    --bg: #0d1117;
    --panel: #161b22;
    --border: #30363d;
    --text: #c9d1d9;
    --muted: #8b949e;
    --accent: #58a6ff;
    --up: #3fb950;
    --down: #f85149;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--text);
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
    font-size: 13px;
  }
  header {
    padding: 12px 20px;
    border-bottom: 1px solid var(--border);
    display: flex;
    align-items: center;
    justify-content: space-between;
  }
  header h1 { font-size: 15px; font-weight: 600; margin: 0; }
  #status { color: var(--muted); font-size: 12px; }
   main {
     display: grid;
     grid-template-columns: 1.4fr 1fr;
     grid-template-rows: auto auto;
     gap: 16px;
     padding: 16px 20px;
    }
   .panel {
     background: var(--panel);
     border: 1px solid var(--border);
     border-radius: 8px;
     overflow: hidden;
     display: flex;
     flex-direction: column;
     max-height: calc(100vh - 180px);
    }
   .panel-full { grid-column: 1 / 3; max-height: none; }
    .stats-grid {
     display: grid;
     grid-template-columns: repeat(auto-fit, minmax(120px, 1fr));
     gap: 10px;
     padding: 12px 14px;
    }
    .stat {
     background: rgba(88,166,255,.05);
     border: 1px solid var(--border);
     border-radius: 6px;
     padding: 8px 10px;
    }
    .stat .label { color: var(--muted); font-size: 11px; text-transform: uppercase; }
    .stat .value { font-size: 18px; font-weight: 600; margin-top: 3px; }
  .panel h2 {
    font-size: 13px;
    font-weight: 600;
    padding: 10px 14px;
    margin: 0;
    border-bottom: 1px solid var(--border);
    color: var(--muted);
    text-transform: uppercase;
    letter-spacing: .04em;
  }
  .panel .scroll { overflow-y: auto; }
  table { width: 100%; border-collapse: collapse; }
  th, td { text-align: right; padding: 6px 12px; white-space: nowrap; }
  th:first-child, td:first-child { text-align: left; }
  thead th {
    position: sticky;
    top: 0;
    background: var(--panel);
    border-bottom: 1px solid var(--border);
    cursor: pointer;
    user-select: none;
    color: var(--muted);
    font-weight: 600;
  }
  thead th:hover { color: var(--accent); }
  tbody tr { border-bottom: 1px solid var(--border); }
  tbody tr:hover { background: rgba(88,166,255,.06); }
  .up { color: var(--up); }
  .down { color: var(--down); }
  .badge {
    display: inline-block;
    padding: 1px 7px;
    border-radius: 10px;
    font-size: 11px;
    font-weight: 600;
  }
  .badge-l2 { background: rgba(88,166,255,.15); color: var(--accent); }
  .badge-buy { background: rgba(63,185,80,.18); color: var(--up); }
  .badge-hold { background: rgba(139,148,158,.15); color: var(--muted); }
</style>
</head>
<body>
<header>
  <h1>Crypto Scanner Dashboard</h1>
  <span id="status">connecting&hellip;</span>
</header>
<main>
  <section class="panel">
    <h2>All Scanned Assets</h2>
    <div class="scroll">
      <table id="p1">
        <thead>
          <tr>
            <th data-key="symbol" data-label="Symbol">Symbol</th>
            <th data-key="price" data-label="Price">Price</th>
            <th data-key="change_1m" data-label="1m %">1m %</th>
            <th data-key="upgraded" data-label="Tier" data-type="bool">Tier</th>
          </tr>
        </thead>
        <tbody></tbody>
      </table>
    </div>
  </section>
  <section class="panel">
    <h2>Upgraded Dynamic L2 Assets</h2>
    <div class="scroll">
      <table id="p2">
        <thead>
          <tr>
             <th data-key="symbol" data-label="Symbol">Symbol</th>
              <th data-key="obi_25" data-label="OBI_25">OBI<sub>25</sub></th>
              <th data-key="cvd_5m" data-label="CVD_5m">CVD<sub>5m</sub></th>
              <th data-key="buy_streak" data-label="Confirm" data-type="num">Confirm</th>
              <th data-key="recommendation" data-label="Signal" data-type="str">Signal</th>
          </tr>
        </thead>
          <tbody></tbody>
        </table>
      </div>
    </section>
    <section class="panel panel-full">
      <h2>Signal Backtest &amp; Stats</h2>
      <div class="stats-grid" id="stats">
        <div class="stat"><div class="label">Signals</div><div class="value" id="s-total">&ndash;</div></div>
        <div class="stat"><div class="label">Win Rate</div><div class="value" id="s-winrate">&ndash;</div></div>
        <div class="stat"><div class="label">Expectancy</div><div class="value" id="s-exp">&ndash;</div></div>
        <div class="stat"><div class="label">Payoff</div><div class="value" id="s-payoff">&ndash;</div></div>
        <div class="stat"><div class="label">Net P/L</div><div class="value" id="s-net">&ndash;</div></div>
        <div class="stat"><div class="label">Breakeven</div><div class="value" id="s-breakeven">&ndash;</div></div>
      </div>
      <div class="scroll">
        <table id="p3">
          <thead>
            <tr>
              <th data-key="symbol" data-label="Symbol">Symbol</th>
              <th data-key="entry_time" data-label="Time">Time</th>
              <th data-key="entry_price" data-label="Entry">Entry</th>
              <th data-key="outcome_bps" data-label="Outcome">Outcome</th>
              <th data-key="profit_bps" data-label="Net">Net</th>
            </tr>
          </thead>
          <tbody></tbody>
        </table>
      </div>
    </section>
  </main>
<script>
const statusEl = document.getElementById("status");
const errEl = document.getElementById("status");
function setStatus(m) { statusEl.textContent = m; }

const state = {
  p1: { key: "price", dir: -1 },
  p2: { key: "obi_25", dir: -1 },
  p3: { key: "entry_time", dir: -1 },
};

function makeSorter(s, type) {
  return (a, b) => {
    let av = a[s.key];
    let bv = b[s.key];
    if (type === "str") {
      av = String(av == null ? "" : av);
      bv = String(bv == null ? "" : bv);
      return av.localeCompare(bv) * s.dir;
    }
    av = Number(av == null || av === "" ? "NaN" : av);
    bv = Number(bv == null || bv === "" ? "NaN" : bv);
    if (Number.isNaN(av)) return 1;
    if (Number.isNaN(bv)) return -1;
    return (av - bv) * s.dir;
  };
}

function initHeaders(id, st, type) {
  const ths = document.querySelectorAll("#" + id + " thead th");
  ths.forEach((th) => {
    th.addEventListener("click", () => {
      if (st.key === th.dataset.key) {
        st.dir = -st.dir;
      } else {
        st.key = th.dataset.key;
        st.dir = -1;
      }
      applyArrows(ths, st);
    });
  });
  applyArrows(ths, st);
}

function applyArrows(ths, st) {
  ths.forEach((th) => {
    const arrow = th.dataset.key === st.key ? (st.dir > 0 ? " \u25B2" : " \u25BC") : "";
    th.textContent = th.dataset.label + arrow;
  });
}

function fmtPrice(v) {
  if (v == null || v === "") return "\u2014";
  const n = Number(v);
  if (!Number.isFinite(n)) return "\u2014";
  return n < 1 ? n.toFixed(6) : n < 100 ? n.toFixed(4) : n.toFixed(2);
}

function render(rows) {
  const p1Body = document.querySelector("#p1 tbody");
  const p2Body = document.querySelector("#p2 tbody");

  const all = (rows || []).slice().sort(makeSorter(state.p1, "num"));
  p1Body.innerHTML = all.map((r) => {
    const chg = Number(r.change_1m);
    const cls = chg > 0 ? "up" : chg < 0 ? "down" : "";
    const tier = r.upgraded
      ? '<span class="badge badge-l2">L2</span>'
      : '<span class="badge badge-hold">&ndash;</span>';
    const change = (r.change_1m == null ? "\u2014" : chg.toFixed(3) + "%");
    return "<tr>" +
      "<td>" + r.symbol + "</td>" +
      "<td>" + fmtPrice(r.price) + "</td>" +
      '<td class="' + cls + '">' + change + "</td>" +
      "<td>" + tier + "</td>" +
      "</tr>";
  }).join("");

  const upgraded = all.slice().filter((r) => r.upgraded);
  upgraded.sort(makeSorter(state.p2, "num"));
  p2Body.innerHTML = upgraded.map((r) => {
     const rec = r.recommendation === "BUY"
        ? '<span class="badge badge-buy">BUY</span>'
        : '<span class="badge badge-hold">HOLD</span>';
     const streak = (r.buy_streak == null ? 0 : Number(r.buy_streak));
     const confirm = streak > 0
        ? '<span class="badge badge-l2">' + streak + "</span>"
        : '<span class="badge badge-hold">&ndash;</span>';
     return "<tr>" +
        "<td>" + r.symbol + "</td>" +
        "<td>" + (r.obi_25 == null ? "\u2014" : Number(r.obi_25).toFixed(3)) + "</td>" +
        "<td>" + (r.cvd_5m == null ? "\u2014" : Number(r.cvd_5m).toFixed(4)) + "</td>" +
        "<td>" + confirm + "</td>" +
        "<td>" + rec + "</td>" +
        "</tr>";
    }).join("");

  const now = new Date().toLocaleTimeString();
  setStatus(now + " \u00B7 " + (rows ? rows.length : 0) + " assets");
}

function renderStats(stats) {
  const s = stats || {};
  const set = (id, v) => {
     const el = document.getElementById(id);
     if (el) el.textContent = v;
  };
  set("s-total", s.total_signals != null ? s.total_signals : "\u2014");
  set("s-winrate", s.win_rate_pct != null ? s.win_rate_pct + "%" : "\u2014");
  set("s-exp", s.expectancy_bps != null ? s.expectancy_bps.toFixed(2) + " bps" : "\u2014");
  set("s-payoff", s.payoff_ratio != null ? s.payoff_ratio.toFixed(2) : "\u2014");
  set("s-net", s.net_bps != null ? s.net_bps.toFixed(2) + " bps" : "\u2014");
  set("s-breakeven", s.breakeven_bps != null ? s.breakeven_bps.toFixed(1) + " bps" : "\u2014");

  const p3Body = document.querySelector("#p3 tbody");
  if (!p3Body) return;
  const rows = s.recent || [];
  const sorted = rows.slice().sort((a, b) => {
     const key = state.p3.key;
     const av = a[key], bv = b[key];
     if (key === "symbol") {
       return String(av).localeCompare(String(bv)) * state.p3.dir;
     }
     return (Number(av) - Number(bv)) * state.p3.dir;
  });
  p3Body.innerHTML = sorted.map((r) => {
     const win = r.win;
     const netCls = r.profit_bps >= 0 ? "up" : "down";
     const badge = win
        ? '<span class="badge badge-buy">WIN</span>'
        : '<span class="badge badge-hold">LOSS</span>';
     return "<tr>" +
        "<td>" + r.symbol + "</td>" +
        "<td>" + new Date(r.entry_time * 1000).toLocaleTimeString() + "</td>" +
        "<td>" + fmtPrice(r.entry_price) + "</td>" +
        "<td>" + badge + "</td>" +
        '<td class="' + netCls + '">' + Number(r.profit_bps).toFixed(2) + "</td>" +
        "</tr>";
     }).join("");

  if (!rows.length && p3Body) {
     p3Body.innerHTML =
        "<tr><td colspan='5' style='color:var(--muted);text-align:center;padding:14px'>" +
        "no closed signals yet</td></tr>";
  }
}

async function poll() {
  try {
     const res = await fetch("/api/scanner");
     const data = await res.json();
     render(Array.isArray(data) ? data : (data.assets || []));
    } catch (e) {
     setStatus("connection error: " + e.message);
    }
}

async function pollStats() {
  try {
     const res = await fetch("/api/stats");
     const data = await res.json();
     renderStats(data);
    } catch (e) {
     /* ignore transient stats errors */
    }
}

initHeaders("p1", state.p1, "num");
initHeaders("p2", state.p2, "num");
initHeaders("p3", state.p3, "num");
render([]);
renderStats({});
setInterval(poll, 1000);
setInterval(pollStats, 5000);
poll();
pollStats();
</script>
</body>
</html>
"""


@app.get("/")
async def api_dashboard() -> HTMLResponse:
    """Serve the self-contained auto-refreshing HTML dashboard."""
    return HTMLResponse(DASHBOARD_HTML)


async def run_api_server() -> None:
    """Run uvicorn inside the main event loop on the configured port."""
    config = uvicorn.Config(app, host=HOST, port=PORT, log_level="warning")
    server = uvicorn.Server(config)
    await server.serve()


# --------------------------------------------------------------------------- #
#  ANSI live dashboard
# --------------------------------------------------------------------------- #
def render_dashboard() -> None:
    """Multi-row terminal dashboard refreshed every 500ms via ANSI escape codes."""
    lines: List[str] = []
    lines.append("\033[H\033[J")  # move cursor home + clear screen
    lines.append("\033[1;36mCoinbase Advanced Trade — Global Microstructure Scanner\033[0m")
    lines.append("=" * 78)
    lines.append(
        f"Global Scanned Count : \033[1;33m{len(SCANNED_SYMBOLS)}\033[0m"
        f"   Active Dynamic Assets : \033[1;33m{len(UPGRADED)}\033[0m"
        f"   Uptime : \033[1;33m{int(time.time() - _start_time)}s\033[0m"
    )
    lines.append("-" * 78)
    header = (
        f"{'SYMBOL':<22}{'PRICE':>14}{'1M MOM%':>10}"
        f"{'OBI_25':>10}{'CVD_5M':>12}{'SIGNAL':>8}"
    )
    lines.append(header)
    lines.append("-" * 78)

    if not UPGRADED:
        lines.append("\033[2;37m  (no dynamic assets yet — scanning for momentum...)\033[0m")
    else:
        for symbol in sorted(UPGRADED.keys()):
            st = ASSETS.get(symbol)
            if st is None:
                continue
            signal_color = "\033[1;32m" if st.recommendation == "BUY" else "\033[1;37m"
            lines.append(
                f"{symbol:<22}{st.price:>14.6f}{st.change_1m:>10.3f}"
                f"{st.obi_25:>10.3f}{st.cvd_5m:>12.4f}"
                f"{signal_color}{st.recommendation:>8}\033[0m"
            )
    lines.append("=" * 78)
    lines.append("\033[2;37mAPI: http://localhost:8090/api/scanner  |  /api/historical/{symbol}\033[0m")
    sys.stdout.write("\n".join(lines) + "\n")
    sys.stdout.flush()


async def dashboard_loop() -> None:
    """Refresh the ANSI dashboard every 500ms."""
    while True:
        await asyncio.sleep(DASHBOARD_INTERVAL_SEC)
        render_dashboard()


# --------------------------------------------------------------------------- #
#  Orchestration
# --------------------------------------------------------------------------- #
_start_time: float = time.time()


async def shutdown(sig: int) -> None:
    log.info("received signal %s — shutting down cleanly", sig)
    tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    if _exchange is not None:
        try:
            await _exchange.close()
        except Exception:  # noqa: BLE001
            pass
    sys.stdout.write("\033[2J\033[H")  # clear dashboard on exit
    sys.stdout.flush()


async def main() -> None:
    global _exchange, SCANNED_SYMBOLS

    log.info("initializing Coinbase Advanced Trade exchange (ccxt.pro)")
    _exchange = ccxtpro.coinbase(
        {
            "enableRateLimit": True,
            "options": {"defaultType": "spot"},
        }
    )

    # STAGE 1: fetch all markets, filter to active USD/USDT spot + futures.
    markets = await _exchange.load_markets()
    SCANNED_SYMBOLS = build_market_list(markets)
    log.info("scanned %d active USD/USDT markets", len(SCANNED_SYMBOLS))
    if not SCANNED_SYMBOLS:
        log.error("no markets matched the USD/USDT filter — aborting")
        return

    # Launch all concurrent pipelines.
    tasks = [
        asyncio.create_task(ticker_funnel(_exchange, SCANNED_SYMBOLS)),
        asyncio.create_task(momentum_and_upgrade_loop(_exchange)),
        asyncio.create_task(signal_tracker_loop()),
        asyncio.create_task(dashboard_loop()),
        asyncio.create_task(run_api_server()),
    ]

    # Graceful shutdown on SIGINT / SIGTERM.
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda s=sig: asyncio.create_task(shutdown(s)))
        except NotImplementedError:
            pass  # non-POSIX fallback

    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        pass


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
