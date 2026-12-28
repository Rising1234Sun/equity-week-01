"""Dual-source real-time market data feeds (TradingView America Scanner + CNBC Batch + 5m Bars)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
from typing import Any
from urllib.parse import quote
from urllib.request import Request, urlopen

from bot.config import BROWSER_USER_AGENT, PRICE_DIVERGENCE_MAX

TV_SCANNER_URL = "https://scanner.tradingview.com/america/scan"
CNBC_BATCH_URL = (
    "https://quote.cnbc.com/quote-html-webservice/restQuote/symbolType/symbol"
    "?symbols={symbols}&requestMethod=itv&noform=1&partnerId=2&fund=1&exthrs=1&output=json"
)
CNBC_5D_CHART_URL = "https://ts-api.cnbc.com/harmony/app/charts/5D.json?symbol={symbol}"

TV_COLUMNS = [
    "name", "close", "open", "high", "low", "change",
    "volume", "Value.Traded", "ATR", "VWAP",
    "relative_volume_10d_calc", "change|5", "change|15", "change|60",
    "RSI|5", "EMA10|5", "EMA20|5",
]


def _to_float(val: Any, default: float = 0.0) -> float:
    if val is None:
        return default
    if isinstance(val, (int, float)):
        return float(val) if math.isfinite(float(val)) else default
    s = str(val).strip().replace(",", "").replace("%", "").replace("+", "")
    if not s or s.lower() in ("unch", "n/a", "null", "none", "--"):
        return default
    try:
        num = float(s)
        return num if math.isfinite(num) else default
    except ValueError:
        return default


def _http_json(url: str, payload: dict[str, Any] | None = None, timeout: int = 18) -> Any:
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {"User-Agent": BROWSER_USER_AGENT, "Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method="POST" if data is not None else "GET")
    with urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


@dataclass
class Bar5m:
    bucket: int      # floor(unix_ts / 300)
    open: float
    high: float
    low: float
    close: float
    volume: float


@dataclass
class SymbolQuote:
    symbol: str
    price: float
    open_px: float
    high_px: float
    low_px: float
    vwap: float
    change_pct: float
    ret_5m: float
    ret_15m: float
    ret_30m: float
    ema6_5m: float
    ema14_5m: float
    rsi_5m: float
    atr_pct: float
    dollar_vol: float
    rvol: float
    bar_count: int
    source: str
    divergent: bool = False
    prior_high_px: float = 0.0


class IntradayBarStore:
    """Maintains session-scoped 5m OHLCV bars, session VWAP, EMA6 (30m), EMA14 (70m)."""

    def __init__(self) -> None:
        self.session_day: str = ""
        self.bars: dict[str, list[Bar5m]] = {}
        self._last_total_vol: dict[str, float] = {}

    def reset_for_day(self, day_yyyymmdd: str) -> None:
        self.session_day = day_yyyymmdd
        self.bars.clear()
        self._last_total_vol.clear()

    def bootstrap_symbol_cnbc(self, symbol: str, day_yyyymmdd: str, only_if_richer: bool = False) -> int:
        """Load today's regular-session 5m bars from CNBC 5D chart without losing live bars."""
        try:
            doc = _http_json(CNBC_5D_CHART_URL.format(symbol=quote(symbol, safe="")), timeout=12)
        except Exception:
            return len(self.bars.get(symbol, []))
        raw_bars = doc.get("barData", {}).get("priceBars", []) if isinstance(doc, dict) else []
        loaded: list[Bar5m] = []
        for b in raw_bars:
            tt = str(b.get("tradeTime", ""))
            if len(tt) < 14 or tt[:8] != day_yyyymmdd:
                continue
            hhmm = tt[8:12]
            if not ("0930" <= hhmm < "1600"):
                continue
            o = _to_float(b.get("open"))
            h = _to_float(b.get("high"))
            l = _to_float(b.get("low"))
            c = _to_float(b.get("close"))
            v = max(1.0, _to_float(b.get("volume"), 1.0))
            ms = int(_to_float(b.get("tradeTimeinMills"), 0.0))
            if o <= 0 or c <= 0 or ms <= 0:
                continue
            bucket = ms // 300_000
            loaded.append(Bar5m(bucket=bucket, open=o, high=h, low=l, close=c, volume=v))
        if loaded:
            loaded.sort(key=lambda x: x.bucket)
            dedup: list[Bar5m] = []
            for bar in loaded:
                if dedup and dedup[-1].bucket == bar.bucket:
                    dedup[-1] = bar
                else:
                    dedup.append(bar)
            existing = self.bars.get(symbol, [])
            if only_if_richer and existing:
                # Safe merge by bucket: preserve live tail bars if remote chart lags
                merged_map = {x.bucket: x for x in existing}
                for x in dedup:
                    merged_map[x.bucket] = x
                self.bars[symbol] = [merged_map[k] for k in sorted(merged_map.keys())]
            else:
                self.bars[symbol] = dedup
        return len(self.bars.get(symbol, []))

    def update_live(self, symbol: str, price: float, total_vol: float, now_ts: float) -> None:
        if price <= 0.0:
            return
        bucket = int(now_ts // 300)
        prev_tot = self._last_total_vol.get(symbol, 0.0)
        delta_vol = max(0.0, total_vol - prev_tot) if (prev_tot > 0 and total_vol >= prev_tot) else 0.0
        if total_vol > 0:
            self._last_total_vol[symbol] = total_vol

        arr = self.bars.setdefault(symbol, [])
        if not arr:
            arr.append(Bar5m(bucket=bucket, open=price, high=price, low=price, close=price, volume=max(delta_vol, 1.0)))
            return
        last = arr[-1]
        if last.bucket == bucket:
            last.high = max(last.high, price)
            last.low = min(last.low, price)
            last.close = price
            if delta_vol > 0:
                last.volume += delta_vol
        elif bucket > last.bucket:
            arr.append(Bar5m(bucket=bucket, open=price, high=price, low=price, close=price, volume=max(delta_vol, 1.0)))

    def indicators(self, symbol: str) -> tuple[float, float, float, float, int]:
        """Return (vwap, ema6, ema14, ret30m, bar_count) from 5m bars."""
        arr = self.bars.get(symbol, [])
        if not arr:
            return (0.0, 0.0, 0.0, 0.0, 0)
        cpv = 0.0
        cv = 0.0
        a6, a14 = 2.0 / 7.0, 2.0 / 15.0
        e6 = arr[0].close
        e14 = arr[0].close
        for b in arr:
            typ = (b.high + b.low + b.close) / 3.0
            vol = max(b.volume, 1.0)
            cpv += typ * vol
            cv += vol
            e6 = a6 * b.close + (1.0 - a6) * e6
            e14 = a14 * b.close + (1.0 - a14) * e14
        vw = cpv / cv if cv > 0 else arr[-1].close
        ref_idx = max(0, len(arr) - 7)
        ret30 = (arr[-1].close / arr[ref_idx].close - 1.0) if arr[ref_idx].close > 0 else 0.0
        return (vw, e6, e14, ret30, len(arr))

    def prior_session_high(self, symbol: str) -> float:
        """Return max high across all completed prior 5m bars (excludes current forming bar)."""
        arr = self.bars.get(symbol, [])
        if len(arr) >= 2:
            return max(b.high for b in arr[:-1])
        return arr[0].high if arr else 0.0


def fetch_tradingview_quotes(symbols: tuple[str, ...] | list[str]) -> dict[str, dict[str, float]]:
    """Batch-fetch live US equity data from TradingView America Scanner."""
    payload = {
        "filter": [{"left": "name", "operation": "in_range", "right": list(symbols)}],
        "options": {"lang": "en"},
        "symbols": {"query": {"types": []}},
        "columns": TV_COLUMNS,
        "sort": {"sortBy": "Value.Traded", "sortOrder": "desc"},
        "range": [0, max(100, len(symbols) * 3)],
    }
    doc = _http_json(TV_SCANNER_URL, payload=payload, timeout=18)
    out: dict[str, dict[str, float]] = {}
    for row in doc.get("data", []):
        vals = row.get("d") or []
        if len(vals) != len(TV_COLUMNS):
            continue
        rec = dict(zip(TV_COLUMNS, vals))
        sym = str(rec.get("name") or "").strip().upper()
        if not sym or sym in out:
            continue
        close_px = _to_float(rec.get("close"))
        if close_px <= 0.0:
            continue
        out[sym] = {
            "price": close_px,
            "open": _to_float(rec.get("open"), close_px),
            "high": _to_float(rec.get("high"), close_px),
            "low": _to_float(rec.get("low"), close_px),
            "change_pct": _to_float(rec.get("change")) / 100.0,
            "volume": _to_float(rec.get("volume")),
            "dollar_vol": _to_float(rec.get("Value.Traded")),
            "atr": _to_float(rec.get("ATR")),
            "vwap": _to_float(rec.get("VWAP"), close_px),
            "rvol": _to_float(rec.get("relative_volume_10d_calc"), 1.0),
            "ret_5m": _to_float(rec.get("change|5")) / 100.0,
            "ret_15m": _to_float(rec.get("change|15")) / 100.0,
            "ret_60m": _to_float(rec.get("change|60")) / 100.0,
            "rsi_5m": _to_float(rec.get("RSI|5"), 50.0),
            "ema10_5m": _to_float(rec.get("EMA10|5"), close_px),
            "ema20_5m": _to_float(rec.get("EMA20|5"), close_px),
        }
    return out


def fetch_cnbc_quotes(symbols: tuple[str, ...] | list[str]) -> dict[str, dict[str, float]]:
    """Batch-fetch real-time US equity quotes from CNBC."""
    out: dict[str, dict[str, float]] = {}
    sym_list = list(symbols)
    # Chunk by 25 symbols to keep URL compact
    for start in range(0, len(sym_list), 25):
        chunk = sym_list[start:start + 25]
        joined = "|".join(chunk)
        url = CNBC_BATCH_URL.format(symbols=quote(joined, safe=""))
        doc = _http_json(url, timeout=15)
        raw = doc.get("FormattedQuoteResult", {}).get("FormattedQuote", [])
        if isinstance(raw, dict):
            raw = [raw]
        for q in raw:
            sym = str(q.get("symbol") or "").strip().upper()
            px = _to_float(q.get("last"))
            if not sym or px <= 0.0:
                continue
            out[sym] = {
                "price": px,
                "open": _to_float(q.get("open"), px),
                "high": _to_float(q.get("high"), px),
                "low": _to_float(q.get("low"), px),
                "change_pct": _to_float(q.get("change_pct")) / 100.0,
                "volume": _to_float(q.get("volume")),
            }
    return out


class DualMarketFeed:
    """Combines TradingView America Scanner, CNBC Batch, and 5m BarStore with cross-validation."""

    def __init__(self, symbols: tuple[str, ...]) -> None:
        self.symbols = symbols
        self.bar_store = IntradayBarStore()

    def bootstrap_day(self, day_yyyymmdd: str, core_symbols: list[str], reset: bool = True) -> int:
        if reset:
            self.bar_store.reset_for_day(day_yyyymmdd)
        total = 0
        for sym in core_symbols:
            total += self.bar_store.bootstrap_symbol_cnbc(sym, day_yyyymmdd, only_if_richer=(not reset))
        return total

    def fetch_snapshot(self, now_utc: datetime | None = None) -> dict[str, SymbolQuote]:
        now = now_utc or datetime.now(timezone.utc)
        now_ts = now.timestamp()
        tv_map: dict[str, dict[str, float]] = {}
        cnbc_map: dict[str, dict[str, float]] = {}
        try:
            tv_map = fetch_tradingview_quotes(self.symbols)
        except Exception:
            tv_map = {}
        try:
            cnbc_map = fetch_cnbc_quotes(self.symbols)
        except Exception:
            cnbc_map = {}

        out: dict[str, SymbolQuote] = {}
        for sym in self.symbols:
            tv = tv_map.get(sym)
            cb = cnbc_map.get(sym)
            if not tv and not cb:
                continue

            divergent = False
            if tv and cb:
                tv_p, cb_p = tv["price"], cb["price"]
                diff = abs(tv_p - cb_p) / max(cb_p, 1e-9)
                divergent = diff > PRICE_DIVERGENCE_MAX
                # Prefer CNBC real-time last when both available; retain TV technicals & VWAP
                px = cb_p
                src = "dual"
            elif cb:
                px = cb["price"]
                src = "cnbc"
            else:
                px = tv["price"]
                src = "tv"

            vol = (cb["volume"] if cb and cb["volume"] > 0 else (tv["volume"] if tv else 0.0))
            self.bar_store.update_live(sym, px, vol, now_ts)
            b_vw, b_e6, b_e14, b_ret30, b_cnt = self.bar_store.indicators(sym)

            open_px = (cb["open"] if cb and cb["open"] > 0 else (tv["open"] if tv else px))
            high_px = max(px, cb["high"] if cb else px, tv["high"] if tv else px)
            low_px = min(px, cb["low"] if cb and cb["low"] > 0 else px, tv["low"] if tv and tv["low"] > 0 else px)
            prior_high_px = self.bar_store.prior_session_high(sym) or high_px
            # Use local 5m session VWAP when >= 6 bars available, else TV exchange VWAP
            vwap = b_vw if (b_cnt >= 6 and b_vw > 0) else (tv["vwap"] if tv and tv["vwap"] > 0 else open_px)
            # Blend 5m EMA6/EMA14 with TV EMA10|5 / EMA20|5 when bar history is young
            if b_cnt >= 10:
                ema6, ema14 = b_e6, b_e14
                ret_30m = b_ret30
            elif tv:
                ema6, ema14 = tv["ema10_5m"], tv["ema20_5m"]
                ret_30m = tv["ret_15m"] if abs(tv["ret_15m"]) > 0 else (px / open_px - 1.0 if open_px > 0 else 0.0)
            else:
                ema6, ema14 = b_e6 or px, b_e14 or px
                ret_30m = b_ret30

            dollar_vol = tv["dollar_vol"] if tv and tv["dollar_vol"] > 0 else vol * px
            atr_pct = (tv["atr"] / px) if (tv and tv["atr"] > 0 and px > 0) else 0.04
            out[sym] = SymbolQuote(
                symbol=sym,
                price=px,
                open_px=open_px,
                high_px=high_px,
                low_px=low_px,
                vwap=vwap,
                change_pct=cb["change_pct"] if cb else (tv["change_pct"] if tv else 0.0),
                ret_5m=tv["ret_5m"] if tv else 0.0,
                ret_15m=tv["ret_15m"] if tv else b_ret30,
                ret_30m=ret_30m,
                ema6_5m=ema6,
                ema14_5m=ema14,
                rsi_5m=tv["rsi_5m"] if tv else 50.0,
                atr_pct=atr_pct,
                dollar_vol=dollar_vol,
                rvol=tv["rvol"] if tv else 1.0,
                bar_count=b_cnt,
                source=src,
                divergent=divergent,
                prior_high_px=prior_high_px,
            )
        return out
