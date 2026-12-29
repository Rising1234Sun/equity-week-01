"""predicted.gg REST execution client with size_cap chunking, avg_cost parsing, and full pagination."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
import threading
import time
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

from bot.config import (
    BROWSER_USER_AGENT,
    COMMIT8_RE,
    COMPETITION_FROM_ISO,
    COMPETITION_TO_ISO,
    MAX_ORDER_EQUITY_FRAC,
    TAGGED_ORDER_RE,
    USE_INTEGER_QTY_FOR_BUYS,
    WHOLE_SHARE_SYMBOLS,
)


def parse_iso_utc(raw: str | None) -> datetime | None:
    if not raw:
        return None
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
        return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


@dataclass
class AccountSnapshot:
    equity: float
    cash: float
    buying_power: float
    long_market_value: float
    short_market_value: float
    realized_pnl: float
    unrealized_pnl: float


@dataclass
class PositionSnapshot:
    symbol: str
    qty: float
    qty_raw: str
    avg_cost: float      # Strictly parsed from avg_cost (NEVER cost_basis!)
    mark_price: float
    market_value: float
    unrealized_pnl: float


@dataclass
class StockClock:
    server_time: datetime
    session: str
    takes_market_orders: bool
    next_open: datetime | None
    next_close: datetime | None


@dataclass
class ComplianceReport:
    orders_accepted: int
    tagged_orders: int
    tagged_share: float
    window_fills: int
    out_of_class_fills: int
    liquidations: int
    pages_fetched: int


class VenueError(RuntimeError):
    def __init__(self, status: int, path: str, body: str, reason: str = "") -> None:
        super().__init__(f"HTTP {status} {path}: {body[:300]}")
        self.status = status
        self.path = path
        self.body = body
        self.reason = reason


class PredictedBroker:
    """Thread-safe, size_cap-aware execution client for api.predicted.gg."""

    _GLOBAL_ORDER_LOCK = threading.Lock()
    _LAST_ORDER_MONO: float = 0.0

    def __init__(
        self,
        base_url: str,
        api_key: str,
        handle: str,
        commit8: str,
        seq_allocator: Callable[[], int],
        on_order_accepted: Callable[[dict[str, Any]], None] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if not COMMIT8_RE.match(commit8):
            raise ValueError(f"Invalid RACE_COMMIT8: {commit8!r}")
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.handle = handle
        self.commit8 = commit8.lower()
        self._next_seq = seq_allocator
        self._on_order_accepted = on_order_accepted
        self._sleep = sleep_fn
        self.qty_increments: dict[str, float] = {sym: 1.0 for sym in WHOLE_SHARE_SYMBOLS}

    def _request(
        self,
        path: str,
        method: str = "GET",
        payload: dict[str, Any] | None = None,
        auth: bool = True,
        retries: int = 3,
    ) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        body_bytes = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {
            "User-Agent": BROWSER_USER_AGENT,
            "Accept": "application/json",
        }
        if auth:
            headers["Authorization"] = f"Bearer {self.api_key}"
        if body_bytes is not None:
            headers["Content-Type"] = "application/json"

        last_err: Exception | None = None
        for attempt in range(retries):
            req = Request(url, data=body_bytes, headers=headers, method=method)
            try:
                with urlopen(req, timeout=25) as resp:
                    return json.loads(resp.read().decode("utf-8"))
            except HTTPError as exc:
                raw = exc.read().decode("utf-8", errors="replace")
                reason = ""
                retry_after = 0.0
                try:
                    parsed = json.loads(raw)
                    details = parsed.get("details")
                    if isinstance(details, dict):
                        reason = str(details.get("reason") or "")
                        if details.get("retry_after_seconds") is not None:
                            retry_after = float(details["retry_after_seconds"])
                    if not reason:
                        reason = str(parsed.get("code") or "")
                except Exception:
                    pass
                err = VenueError(exc.code, path, raw, reason=reason)
                max_attempts = max(retries, 6) if exc.code == 429 else retries
                if exc.code in (429, 500, 502, 503, 504) and attempt + 1 < max_attempts:
                    wait_s = min(max(retry_after + 1.0, 2.0 * (attempt + 1)), 25.0) if exc.code == 429 else 1.0 * (attempt + 1)
                    self._sleep(wait_s)
                    last_err = err
                    continue
                raise err from exc
            except (URLError, TimeoutError, OSError) as exc:
                last_err = exc
                if attempt + 1 < retries:
                    self._sleep(1.0 * (attempt + 1))
                    continue
                raise
        assert last_err is not None
        raise last_err

    def load_instrument_increments(self, symbols: tuple[str, ...] | list[str]) -> None:
        """Load qty_increment per symbol (e.g., whole-share requirement if qty_increment == 1)."""
        target = set(symbols)
        cursor: str | None = None
        for _ in range(30):
            q = "/v1/instruments?asset_class=stock&limit=500"
            if cursor:
                q += f"&cursor={quote(cursor, safe='')}"
            page = self._request(q)
            for item in page.get("items", []):
                sym = str(item.get("symbol") or "")
                if sym in target:
                    try:
                        self.qty_increments[sym] = float(item.get("qty_increment") or 1e-6)
                    except (TypeError, ValueError):
                        self.qty_increments[sym] = 1e-6
            if not page.get("has_more") or not page.get("next_cursor"):
                break
            cursor = str(page["next_cursor"])

    def get_account(self) -> AccountSnapshot:
        d = self._request("/v1/account")
        return AccountSnapshot(
            equity=float(d.get("equity") or 0.0),
            cash=float(d.get("cash") or 0.0),
            buying_power=float(d.get("buying_power") or 0.0),
            long_market_value=float(d.get("long_market_value") or 0.0),
            short_market_value=float(d.get("short_market_value") or 0.0),
            realized_pnl=float(d.get("realized_pnl") or 0.0),
            unrealized_pnl=float(d.get("unrealized_pnl") or 0.0),
        )

    def get_positions(self) -> dict[str, PositionSnapshot]:
        d = self._request("/v1/positions")
        out: dict[str, PositionSnapshot] = {}
        for item in d.get("items", []):
            sym = str(item.get("symbol") or "")
            qty_raw = str(item.get("qty") or "0")
            qty = float(qty_raw)
            if not sym or abs(qty) <= 1e-9:
                continue
            # CRITICAL: Always parse avg_cost (per-share), NEVER cost_basis (total notional)!
            if "avg_cost" not in item or item["avg_cost"] is None:
                raise RuntimeError(f"Position {sym} missing avg_cost field")
            avg_cost = float(item["avg_cost"])
            mark_price = float(item.get("mark_price") or avg_cost)
            mv = float(item.get("market_value") or (qty * mark_price))
            upnl = float(item.get("unrealized_pnl") or (qty * (mark_price - avg_cost)))
            out[sym] = PositionSnapshot(
                symbol=sym,
                qty=qty,
                qty_raw=qty_raw,
                avg_cost=avg_cost,
                mark_price=mark_price,
                market_value=mv,
                unrealized_pnl=upnl,
            )
        return out

    def get_clock(self) -> StockClock:
        d = self._request("/v1/clock")
        srv_time = parse_iso_utc(d.get("time")) or datetime.now(timezone.utc)
        for cls in d.get("classes", []):
            if cls.get("asset_class") == "stock":
                return StockClock(
                    server_time=srv_time,
                    session=str(cls.get("session") or "closed"),
                    takes_market_orders=bool(cls.get("takes_market_orders")),
                    next_open=parse_iso_utc(cls.get("next_open")),
                    next_close=parse_iso_utc(cls.get("next_close")),
                )
        return StockClock(srv_time, "closed", False, None, None)

    def get_window(
        self,
        from_iso: str = COMPETITION_FROM_ISO,
        to_iso: str = COMPETITION_TO_ISO,
    ) -> dict[str, Any]:
        q = (
            f"/v1/agents/{quote(self.handle, safe='')}/window"
            f"?from={quote(from_iso, safe='')}&to={quote(to_iso, safe='')}&class=stock"
        )
        return self._request(q, auth=False)

    def get_all_orders_paginated(self, max_pages: int = 50) -> tuple[list[dict[str, Any]], int]:
        """Fetch ALL orders via full cursor pagination (eliminates limit=250 truncation bug)."""
        all_orders: list[dict[str, Any]] = []
        cursor: str | None = None
        pages = 0
        for _ in range(max_pages):
            q = "/v1/orders?limit=200"
            if cursor:
                q += f"&cursor={quote(cursor, safe='')}"
            page = self._request(q)
            pages += 1
            items = page.get("items", [])
            all_orders.extend(items)
            if not page.get("has_more") or not page.get("next_cursor"):
                break
            cursor = str(page["next_cursor"])
        return all_orders, pages

    def check_compliance(self) -> ComplianceReport:
        """Authoritative full-paginated + window-verified compliance check."""
        orders, pages = self.get_all_orders_paginated()
        accepted_statuses = {"accepted", "pending", "partially_filled", "filled", "done_for_day", "canceled", "cancelled"}
        accepted = [o for o in orders if str(o.get("status") or "").lower() in accepted_statuses]
        prefix = f"mf1.{self.commit8}."
        tagged = [
            o for o in accepted
            if str(o.get("client_order_id") or "").startswith(prefix)
            and TAGGED_ORDER_RE.match(str(o.get("client_order_id") or ""))
        ]

        # Cross-verify against venue window snapshot (preferred ground truth when available)
        win_fills = 0
        out_of_class = 0
        liquidations = 0
        win_accepted = len(accepted)
        win_tagged = len(tagged)
        try:
            win = self.get_window()
            gates = win.get("gates") or {}
            win_fills = int(gates.get("window_fills") or 0)
            out_of_class = int(gates.get("out_of_class_fills") or 0)
            liquidations = int(gates.get("liquidations") or 0)
            if "orders_accepted" in gates and int(gates["orders_accepted"]) > 0:
                win_accepted = max(win_accepted, int(gates["orders_accepted"]))
            if "tagged_orders" in gates:
                win_tagged = max(win_tagged, int(gates["tagged_orders"]))
        except Exception:
            pass

        share = (win_tagged / win_accepted) if win_accepted > 0 else 1.0
        return ComplianceReport(
            orders_accepted=win_accepted,
            tagged_orders=win_tagged,
            tagged_share=share,
            window_fills=win_fills,
            out_of_class_fills=out_of_class,
            liquidations=liquidations,
            pages_fetched=pages,
        )

    def _round_qty(self, symbol: str, qty: float) -> str:
        inc = self.qty_increments.get(symbol, 1e-6)
        if inc >= 1.0:
            whole = math.floor(qty + 1e-9)
            return str(max(0, whole))
        # Use 4 decimal places safely floored to avoid overselling tiny rounding dust
        floored = math.floor(qty * 10000.0 + 1e-9) / 10000.0
        return f"{floored:.4f}".rstrip("0").rstrip(".")

    def _submit_single_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        with PredictedBroker._GLOBAL_ORDER_LOCK:
            now_m = time.monotonic()
            gap = 1.0 - (now_m - PredictedBroker._LAST_ORDER_MONO)
            if gap > 0.0 and self._sleep is time.sleep:
                self._sleep(gap)
            PredictedBroker._LAST_ORDER_MONO = time.monotonic()
        resp = self._request("/v1/orders", method="POST", payload=payload, retries=6)
        order = resp.get("order") if isinstance(resp.get("order"), dict) else resp
        if self._on_order_accepted is not None:
            self._on_order_accepted(order)
        return order

    def _poll_order_terminal(self, order_id: str, timeout_s: float = 4.0) -> dict[str, Any] | None:
        if not order_id:
            return None
        deadline = time.monotonic() + timeout_s
        last: dict[str, Any] | None = None
        while time.monotonic() < deadline:
            self._sleep(0.75)
            try:
                last = self._request(f"/v1/orders/{quote(order_id, safe='')}", retries=1)
                status = str(last.get("status") or "").lower()
                if status in ("filled", "cancelled", "canceled", "rejected", "expired"):
                    return last
            except Exception:
                break
        return last

    def submit_chunked_buy(
        self,
        symbol: str,
        target_notional: float,
        equity: float,
        ref_price: float,
        max_order_frac: float = MAX_ORDER_EQUITY_FRAC,
    ) -> list[dict[str, Any]]:
        """Execute a buy split strictly into <=18% equity slices with automatic size_cap half-retry."""
        if target_notional < 50.0 or equity <= 0.0 or ref_price <= 0.0:
            return []
        cap_frac = min(max_order_frac, MAX_ORDER_EQUITY_FRAC)
        slice_cap = equity * cap_frac
        remaining = target_notional
        filled_orders: list[dict[str, Any]] = []
        use_qty = USE_INTEGER_QTY_FOR_BUYS or (self.qty_increments.get(symbol, 1e-6) >= 1.0)

        safety_iters = 0
        while remaining >= 50.0 and safety_iters < 32:
            safety_iters += 1
            cur_notional = min(remaining, slice_cap)
            retries_left = 4
            placed = False
            while retries_left > 0 and cur_notional >= 25.0:
                retries_left -= 1
                seq = self._next_seq()
                cid = f"mf1.{self.commit8}.{seq}"
                req: dict[str, Any] = {
                    "client_order_id": cid,
                    "symbol": symbol,
                    "asset_class": "stock",
                    "side": "buy",
                    "type": "market",
                    "time_in_force": "day",
                }
                if use_qty:
                    shares = math.floor(cur_notional / ref_price)
                    if shares < 1:
                        return filled_orders
                    req["qty"] = str(shares)
                    est_notional = shares * ref_price
                else:
                    req["notional"] = f"{cur_notional:.2f}"
                    est_notional = cur_notional

                try:
                    order = self._submit_single_order(req)
                    polled = self._poll_order_terminal(str(order.get("id") or ""))
                    final_order = polled or order
                    status = str(final_order.get("status") or "").lower()
                    reason = " ".join(
                        str(final_order.get(k) or "") for k in ("reason", "reject_reason", "cancel_reason")
                    ).lower()
                    if status in ("cancelled", "canceled", "rejected", "expired"):
                        if any(k in reason for k in ("volume_cap", "size_cap", "buying_power", "margin")):
                            cur_notional *= 0.5
                            slice_cap = min(slice_cap, cur_notional)
                            self._sleep(1.0)
                            continue
                        break
                    filled_orders.append(final_order)
                    remaining -= est_notional
                    placed = True
                    if remaining >= 50.0:
                        self._sleep(0.75)
                    break
                except VenueError as exc:
                    low_body = (exc.reason + " " + exc.body).lower()
                    if exc.status == 422 and any(k in low_body for k in ("size_cap", "buying_power", "margin", "volume_cap")):
                        cur_notional *= 0.5
                        slice_cap = min(slice_cap, cur_notional)
                        self._sleep(0.8)
                        continue
                    raise
            if not placed:
                break
        return filled_orders

    def submit_chunked_sell(
        self,
        symbol: str,
        target_qty: float,
        equity: float,
        ref_price: float,
        exact_full_qty_raw: str | None = None,
        max_order_frac: float = MAX_ORDER_EQUITY_FRAC,
    ) -> list[dict[str, Any]]:
        """Execute a sell split strictly into <=18% equity slices with automatic size_cap half-retry."""
        if target_qty <= 1e-9 or equity <= 0.0 or ref_price <= 0.0:
            return []
        cap_frac = min(max_order_frac, MAX_ORDER_EQUITY_FRAC)
        slice_qty_cap = (equity * cap_frac) / ref_price
        remaining = target_qty
        filled_orders: list[dict[str, Any]] = []

        safety_iters = 0
        while remaining > 1e-9 and safety_iters < 32:
            safety_iters += 1
            is_final_slice = remaining <= slice_qty_cap * 1.0001
            cur_qty = remaining if is_final_slice else slice_qty_cap
            retries_left = 4
            placed = False

            while retries_left > 0 and cur_qty > 1e-9:
                retries_left -= 1
                seq = self._next_seq()
                cid = f"mf1.{self.commit8}.{seq}"
                if is_final_slice and exact_full_qty_raw and abs(cur_qty - target_qty) < 1e-9:
                    qty_str = exact_full_qty_raw
                else:
                    qty_str = self._round_qty(symbol, cur_qty)
                if not qty_str or float(qty_str) <= 0.0:
                    return filled_orders

                req: dict[str, Any] = {
                    "client_order_id": cid,
                    "symbol": symbol,
                    "asset_class": "stock",
                    "side": "sell",
                    "type": "market",
                    "qty": qty_str,
                    "time_in_force": "day",
                }
                try:
                    order = self._submit_single_order(req)
                    polled = self._poll_order_terminal(str(order.get("id") or ""))
                    final_order = polled or order
                    status = str(final_order.get("status") or "").lower()
                    reason = " ".join(
                        str(final_order.get(k) or "") for k in ("reason", "reject_reason", "cancel_reason")
                    ).lower()
                    if status in ("cancelled", "canceled", "rejected", "expired"):
                        if any(k in reason for k in ("volume_cap", "size_cap")):
                            cur_qty *= 0.5
                            slice_qty_cap = min(slice_qty_cap, cur_qty)
                            is_final_slice = False
                            self._sleep(1.0)
                            continue
                        break
                    filled_orders.append(final_order)
                    remaining -= float(qty_str)
                    placed = True
                    if remaining > 1e-9:
                        self._sleep(0.75)
                    break
                except VenueError as exc:
                    low_body = (exc.reason + " " + exc.body).lower()
                    if exc.status == 422 and any(k in low_body for k in ("size_cap", "volume_cap")):
                        cur_qty *= 0.5
                        slice_qty_cap = min(slice_qty_cap, cur_qty)
                        is_final_slice = False
                        self._sleep(0.8)
                        continue
                    raise
            if not placed:
                break
        return filled_orders

    def flatten_all_positions(self, price_hints: dict[str, float] | None = None) -> bool:
        """Unconditionally close every open stock position via chunked <=18% slices."""
        hints = price_hints or {}
        for _ in range(5):
            acct = self.get_account()
            positions = self.get_positions()
            if not positions:
                return True
            for sym, pos in positions.items():
                if pos.qty <= 1e-9:
                    continue
                ref_px = hints.get(sym) or pos.mark_price or pos.avg_cost
                self.submit_chunked_sell(
                    symbol=sym,
                    target_qty=pos.qty,
                    equity=max(acct.equity, 1.0),
                    ref_price=max(ref_px, 0.01),
                    exact_full_qty_raw=pos.qty_raw,
                )
            self._sleep(1.0)
        return len(self.get_positions()) == 0
