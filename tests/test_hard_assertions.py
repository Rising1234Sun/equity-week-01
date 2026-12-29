"""Hard assertion unit tests encoding every safety, execution, and strategy invariant."""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import re
import tempfile
import unittest

from bot.broker import AccountSnapshot, PositionSnapshot, PredictedBroker, StockClock, VenueError
from bot.config import (
    BANNED_SYMBOLS,
    EXECUTION_PAIRS,
    FLATTEN_MINUTES_BEFORE_CLOSE,
    MAX_ORDER_EQUITY_FRAC,
    MONITOR_UNIVERSE,
    compute_mppm,
)
from bot.engine import StateStore, TradingEngine
from bot.feeds import DualMarketFeed, SymbolQuote
from bot.leaderboard import count_remaining_sessions, select_mode
from bot.preflight import run_preflight_assertions
from bind import build_bind_nonce
from main import verify_and_copy


class FakeBroker(PredictedBroker):
    """Deterministic mock venue for testing size_cap 422, pagination, avg_cost, and halts."""

    def __init__(self, commit8: str = "a1b2c3d4") -> None:
        self._seq_val = 100
        super().__init__(
            base_url="https://api.predicted.gg",
            api_key="test-key-not-real",
            handle="mock-desk",
            commit8=commit8,
            seq_allocator=self._alloc,
            sleep_fn=lambda _s: None,
        )
        self.equity = 100_000.0
        self.cash = 100_000.0
        self.buying_power = 200_000.0
        self.mock_positions: list[dict] = []
        self.mock_orders_pages: list[dict] = []
        self.mock_window: dict = {"splits": [], "gates": {"window_fills": 0, "orders_accepted": 0, "tagged_orders": 0}}
        self.clock = StockClock(
            server_time=datetime(2026, 12, 24, 15, 30, 0, tzinfo=timezone.utc),
            session="regular",
            takes_market_orders=True,
            next_open=datetime(2026, 12, 24, 14, 30, 0, tzinfo=timezone.utc),
            next_close=datetime(2026, 12, 24, 18, 0, 0, tzinfo=timezone.utc),
        )
        self.submitted_orders: list[dict] = []
        self.reject_size_cap_above: float = 25_000.0  # Default 25% venue cap
        self.ref_prices: dict[str, float] = {"SOXL": 40.0, "TQQQ": 50.0, "SPY": 700.0}

    def _alloc(self) -> int:
        self._seq_val += 1
        return self._seq_val

    def _request(self, path: str, method: str = "GET", payload=None, auth: bool = True, retries: int = 3):
        if path == "/v1/account":
            return {
                "equity": str(self.equity),
                "cash": str(self.cash),
                "buying_power": str(self.buying_power),
                "long_market_value": "0",
                "short_market_value": "0",
                "realized_pnl": "0",
                "unrealized_pnl": "0",
            }
        if path == "/v1/positions":
            return {"items": list(self.mock_positions)}
        if path == "/v1/clock":
            return {
                "time": self.clock.server_time.isoformat(),
                "classes": [{
                    "asset_class": "stock",
                    "session": self.clock.session,
                    "takes_market_orders": self.clock.takes_market_orders,
                    "next_open": self.clock.next_open.isoformat() if self.clock.next_open else None,
                    "next_close": self.clock.next_close.isoformat() if self.clock.next_close else None,
                }],
            }
        if path.startswith("/v1/instruments"):
            from bot.config import WHOLE_SHARE_SYMBOLS
            return {
                "items": [
                    {"symbol": s, "qty_increment": "1" if s in WHOLE_SHARE_SYMBOLS else "0.000000001"}
                    for s in MONITOR_UNIVERSE
                ],
                "has_more": False,
            }
        if path.startswith("/v1/orders?"):
            cursor = None
            if "cursor=" in path:
                cursor = path.split("cursor=", 1)[1].split("&", 1)[0]
            idx = int(cursor) if cursor else 0
            return self.mock_orders_pages[idx]
        if path.startswith("/v1/orders/") and method == "GET":
            return {"id": path.rsplit("/", 1)[-1], "status": "filled"}
        if "/window?" in path:
            return self.mock_window
        if path == "/v1/orders" and method == "POST":
            sym = payload["symbol"]
            px = self.ref_prices.get(sym, 40.0)
            notl = float(payload["notional"]) if "notional" in payload else float(payload["qty"]) * px
            if notl > self.reject_size_cap_above:
                raise VenueError(422, path, '{"code":"order_refused","details":{"reason":"size_cap"}}', reason="size_cap")
            self.submitted_orders.append(payload)
            # Update mock positions
            if payload["side"] == "sell":
                sell_q = float(payload["qty"])
                for p in list(self.mock_positions):
                    if p["symbol"] == sym:
                        rem = float(p["qty"]) - sell_q
                        if rem <= 1e-6:
                            self.mock_positions.remove(p)
                        else:
                            p["qty"] = f"{rem:.6f}"
                            p["market_value"] = f"{rem * px:.2f}"
            else:
                buy_q = notl / px
                found = False
                for p in self.mock_positions:
                    if p["symbol"] == sym:
                        old_q = float(p["qty"])
                        p["qty"] = f"{old_q + buy_q:.6f}"
                        p["market_value"] = f"{(old_q + buy_q) * px:.2f}"
                        found = True
                if not found:
                    self.mock_positions.append({
                        "symbol": sym,
                        "qty": f"{buy_q:.6f}",
                        "avg_cost": f"{px:.4f}",
                        "cost_basis": f"{notl:.2f}",
                        "mark_price": f"{px:.4f}",
                        "market_value": f"{notl:.2f}",
                        "unrealized_pnl": "0",
                    })
            return {"order": {"id": f"ord_{len(self.submitted_orders)}", "status": "filled", **payload}}
        raise AssertionError(f"Unexpected mock request: {method} {path}")


class FakeFeed(DualMarketFeed):
    def __init__(self, quotes: dict[str, SymbolQuote]) -> None:
        super().__init__(MONITOR_UNIVERSE)
        self._quotes = quotes

    def bootstrap_day(self, day_yyyymmdd: str, core_symbols: list[str], reset: bool = True) -> int:
        return len(core_symbols)

    def fetch_snapshot(self, now_utc=None) -> dict[str, SymbolQuote]:
        return dict(self._quotes)


def _bull_quotes() -> dict[str, SymbolQuote]:
    out = {}
    for s, px, vw, r30 in [
        ("SPY", 740.0, 735.0, 0.008),
        ("QQQ", 685.0, 678.0, 0.011),
        ("SMH", 460.0, 452.0, 0.015),
        ("NVDA", 145.0, 141.0, 0.020),
        ("MU", 760.0, 748.0, 0.018),
        ("SNDK", 88.0, 86.5, 0.016),
        ("AMD", 480.0, 474.0, 0.012),
        ("SOXL", 41.0, 40.2, 0.032),
        ("SOXS", 34.0, 35.5, -0.032),
        ("TQQQ", 55.0, 54.1, 0.025),
        ("SQQQ", 37.0, 38.2, -0.025),
        ("SPXL", 230.0, 227.5, 0.018),
        ("SPXS", 26.0, 26.8, -0.018),
        ("NVDL", 12.0, 11.75, 0.035),
        ("NVD", 4.5, 4.75, -0.035),
        ("MUU", 13.8, 13.5, 0.030),
        ("MUZ", 6.2, 6.45, -0.030),
        ("SNXX", 15.2, 14.9, 0.028),
        ("SNDQ", 25.0, 25.8, -0.028),
        ("AMDL", 37.5, 36.8, 0.024),
        ("DAMD", 7.2, 7.45, -0.024),
    ]:
        out[s] = SymbolQuote(
            symbol=s, price=px, open_px=vw, high_px=px * 1.005, low_px=vw * 0.995,
            vwap=vw, change_pct=r30, ret_5m=0.004, ret_15m=r30 * 0.6, ret_30m=r30,
            ema6_5m=px * 0.999, ema14_5m=vw, rsi_5m=65.0, atr_pct=0.06,
            dollar_vol=500_000_000.0, rvol=1.1, bar_count=15, source="dual", divergent=False,
        )
    return out


class TestHardAssertions(unittest.TestCase):
    def test_preflight_passes_cleanly(self) -> None:
        checks = run_preflight_assertions()
        self.assertGreaterEqual(len(checks), 12)

    def test_avg_cost_never_confused_with_cost_basis(self) -> None:
        broker = FakeBroker()
        broker.mock_positions = [{
            "symbol": "SOXL",
            "qty": "1000",
            "avg_cost": "40.25",
            "cost_basis": "40250.00",
            "mark_price": "41.00",
            "market_value": "41000.00",
            "unrealized_pnl": "750.00",
        }]
        pos = broker.get_positions()["SOXL"]
        self.assertAlmostEqual(pos.avg_cost, 40.25, places=4)
        self.assertNotAlmostEqual(pos.avg_cost, 40250.0, places=1)

    def test_size_cap_chunking_and_422_half_retry_buy_and_sell(self) -> None:
        broker = FakeBroker()
        # Simulate stricter venue cap ($10k) to verify 422 half-retry works on BOTH buy and sell
        broker.reject_size_cap_above = 10_000.0
        buys = broker.submit_chunked_buy("SOXL", 36_000.0, equity=100_000.0, ref_price=40.0)
        self.assertGreaterEqual(len(buys), 4)
        for o in broker.submitted_orders:
            self.assertRegex(o["client_order_id"], r"^mf1\.a1b2c3d4\.[0-9]+$")
            self.assertNotIn("notional", o, "V8 buys must send integer qty for 2.0x marginability")
            self.assertTrue(o["qty"].isdigit() and int(o["qty"]) >= 1)
            self.assertLessEqual(float(o["qty"]) * 40.0, 10_000.0 + 1e-6)

        # Now flatten that entire $36k position under the same $10k size_cap!
        ok = broker.flatten_all_positions({"SOXL": 40.0})
        self.assertTrue(ok)
        self.assertEqual(broker.get_positions(), {})

    def test_full_pagination_immune_to_limit250_bug(self) -> None:
        broker = FakeBroker()
        # Build 3 pages (600 orders total: 599 tagged + 1 bind order = 99.83% tagged!)
        p0 = [{"id": f"o{i}", "status": "filled", "client_order_id": f"mf1.a1b2c3d4.{i}"} for i in range(200)]
        p1 = [{"id": f"o{i}", "status": "filled", "client_order_id": f"mf1.a1b2c3d4.{i}"} for i in range(200, 400)]
        p2 = [{"id": f"o{i}", "status": "filled", "client_order_id": f"mf1.a1b2c3d4.{i}"} for i in range(400, 599)]
        p2.append({"id": "bind", "status": "accepted", "client_order_id": "mf1:abc"})
        broker.mock_orders_pages = [
            {"items": p0, "has_more": True, "next_cursor": "1"},
            {"items": p1, "has_more": True, "next_cursor": "2"},
            {"items": p2, "has_more": False, "next_cursor": None},
        ]
        broker.mock_window = {"gates": {"window_fills": 600, "orders_accepted": 600, "tagged_orders": 599}}
        report = broker.check_compliance()
        self.assertEqual(report.pages_fetched, 3)
        self.assertEqual(report.orders_accepted, 600)
        self.assertEqual(report.tagged_orders, 599)
        self.assertGreater(report.tagged_share, 0.99)

    def test_christmas_eve_half_day_pre_close_flatten(self) -> None:
        broker = FakeBroker()
        broker.mock_positions = [{
            "symbol": "SOXL", "qty": "2000", "avg_cost": "40.0", "cost_basis": "80000",
            "mark_price": "41.5", "market_value": "83000", "unrealized_pnl": "3000",
        }]
        broker.equity = 103_000.0
        # 17:55 UTC = 5 minutes before Dec 24 18:00 UTC early close!
        broker.clock.server_time = datetime(2026, 12, 24, 17, 55, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            eng = TradingEngine(broker, FakeFeed(_bull_quotes()), StateStore(Path(td) / "st.json"), log_fn=lambda _: None)
            eng.state.session_day = "2026-12-24"
            eng.state.day_open_equity = 100_000.0
            eng.state.day_status = "ACTIVE"
            eng.state.bootstrapped_day = "20261224"
            eng._last_lb_refresh_ts = broker.clock.server_time.timestamp()
            status = eng.step()
            self.assertTrue(status.startswith("PRE_CLOSE_FLAT"))
            self.assertEqual(broker.get_positions(), {})
            self.assertEqual(eng.state.day_status, "PRE_CLOSE_FLAT")

    def test_daily_hard_stop_halts_day_and_blocks_reentry(self) -> None:
        broker = FakeBroker()
        broker.mock_positions = [{
            "symbol": "SOXL", "qty": "1500", "avg_cost": "40.0", "cost_basis": "60000",
            "mark_price": "38.7", "market_value": "58050", "unrealized_pnl": "-1950",
        }]
        broker.equity = 98_050.0  # -1.95% breaches -1.80% daily hard stop!
        broker.clock.server_time = datetime(2026, 12, 24, 16, 0, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            eng = TradingEngine(broker, FakeFeed(_bull_quotes()), StateStore(Path(td) / "st.json"), log_fn=lambda _: None)
            eng.state.session_day = "2026-12-24"
            eng.state.day_open_equity = 100_000.0
            eng.state.day_status = "ACTIVE"
            eng.state.bootstrapped_day = "20261224"
            eng._last_lb_refresh_ts = broker.clock.server_time.timestamp()
            st1 = eng.step()
            self.assertEqual(st1, "DAY_HALTED_STOP")
            self.assertEqual(broker.get_positions(), {})
            orders_after_stop = len(broker.submitted_orders)
            # Subsequent tick must NOT re-enter or fire micro-orders
            st2 = eng.step()
            self.assertTrue(st2.startswith("DAY_HALTED_STOP"))
            self.assertEqual(len(broker.submitted_orders), orders_after_stop)

    def test_pyramid_partial_bank_and_hard_profit_lock(self) -> None:
        broker = FakeBroker()
        # 15:35 UTC = 65m into Dec 24 session (after unified 60m institutional open wait!)
        broker.clock.server_time = datetime(2026, 12, 24, 15, 35, 0, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as td:
            eng = TradingEngine(broker, FakeFeed(_bull_quotes()), StateStore(Path(td) / "st.json"), log_fn=lambda _: None)
            eng.state.session_day = "2026-12-24"
            eng.state.day_open_equity = 100_000.0
            eng.state.peak_equity = 100_000.0
            eng.state.day_status = "ACTIVE"
            eng.state.bootstrapped_day = "20261224"
            eng.state.resynced_post_open_day = "20261224"
            eng._last_lb_refresh_ts = broker.clock.server_time.timestamp()

            # 1. Tick 1 must confirm (1/2) without entering on a single-tick wick spike!
            st0 = eng.step()
            self.assertTrue(st0.startswith("CONFIRM("), f"Expected CONFIRM(1/2), got {st0}")
            self.assertEqual(eng.state.entries_today, 0)

            # 1b. Tick 2 confirms persistence -> Entry T1 (must select proven 2.0x Tier-1 leader, NEVER 1.0x NVDL!)
            st1 = eng.step()
            self.assertTrue(st1.startswith("ENTERED("), f"Expected ENTERED, got {st1}")
            self.assertIn(eng.state.active_symbol, ("SOXL", "SOXS", "SNXX", "SNDQ"))
            self.assertNotEqual(eng.state.active_symbol, "NVDL")
            self.assertEqual(eng.state.pyramid_stage, 1)

            # 2. Fast confirmation PYR2 at +0.6% -> scales to ~1.37x
            broker.equity = 100_650.0
            broker.clock.server_time = datetime(2026, 12, 24, 15, 50, 0, tzinfo=timezone.utc)
            sym = eng.state.active_symbol
            broker.mock_positions[0]["avg_cost"] = f"{_bull_quotes()[sym].price * 0.985:.4f}"
            st2 = eng.step()
            self.assertTrue(st2.startswith("PYR2("), f"Expected PYR2, got {st2}")

            # 3. Full championship PYR3 at +1.5% -> scales to 1.85x
            broker.equity = 101_500.0
            broker.clock.server_time = datetime(2026, 12, 24, 16, 5, 0, tzinfo=timezone.utc)
            st2b = eng.step()
            self.assertTrue(st2b.startswith("PYR3("), f"Expected PYR3, got {st2b}")

            # 4. In SPRINT_PURSUIT partial_bank_frac == 0 -> +10% stays full 1.85x runner!
            broker.equity = 110_000.0
            broker.clock.server_time = datetime(2026, 12, 24, 16, 25, 0, tzinfo=timezone.utc)
            st3 = eng.step()
            self.assertTrue(st3.startswith("HOLD("), f"Expected full runner HOLD at +10%, got {st3}")

            # 5. Profit hits +22.5% -> Hard MPPM profit lock -> 100% cash
            broker.equity = 122_500.0
            broker.clock.server_time = datetime(2026, 12, 24, 16, 45, 0, tzinfo=timezone.utc)
            st4 = eng.step()
            self.assertEqual(st4, "DAY_LOCKED_PROFIT")
            self.assertEqual(broker.get_positions(), {})

    def test_whole_share_integer_rounding_and_chunked_sell(self) -> None:
        broker = FakeBroker()
        broker.ref_prices["SNDQ"] = 25.0
        # Even before load_instrument_increments(), SNDQ/MUZ/DAMD must enforce whole shares!
        buys = broker.submit_chunked_buy("SNDQ", 50_000.0, equity=100_000.0, ref_price=25.0)
        self.assertGreaterEqual(len(buys), 3)
        for o in broker.submitted_orders:
            self.assertNotIn("notional", o, "Whole-share symbol must use integer qty, never notional")
            self.assertTrue(o["qty"].isdigit() and int(o["qty"]) >= 1)
        ok = broker.flatten_all_positions({"SNDQ": 25.0})
        self.assertTrue(ok)
        self.assertEqual(broker.get_positions(), {})
        for o in broker.submitted_orders:
            if o["side"] == "sell":
                self.assertTrue(o["qty"].isdigit() and int(o["qty"]) >= 1)

    def test_tier1_priority_and_anti_chasing_blocks_weak_underlying(self) -> None:
        broker = FakeBroker()
        q = _bull_quotes()
        # Simulate Dec 24 trap: SMH stalled at +0.17% (below 0.20% anti-chase floor), all Tier-1 semis flat
        for u in ("SMH", "NVDA", "MU", "SNDK", "AMD"):
            q[u].ret_30m = 0.0017
        with tempfile.TemporaryDirectory() as td:
            eng = TradingEngine(broker, FakeFeed(q), StateStore(Path(td) / "st.json"), log_fn=lambda _: None)
            # At 10:40 ET (70m post-open): Tier-1 fails anti-chase, Tier-2 TQQQ must NOT steal early slot!
            pick_early = eng.select_best_entry(q, mins_since_open=70.0, mins_to_close=250.0)
            self.assertIsNone(pick_early, "Must reject weak semi chase and block early Tier-2 slot stealing")
            # At 11:50 ET (140m post-open): Tier-2 TQQQ unlocks cleanly as macro fallback!
            pick_late = eng.select_best_entry(q, mins_since_open=140.0, mins_to_close=180.0)
            self.assertIsNotNone(pick_late)
            self.assertIn(pick_late[0], ("TQQQ", "SPXL"))

    def test_v7_blocks_dec28_gap_down_dead_cat_bounce_and_faded_high(self) -> None:
        broker = FakeBroker()
        # Reproduce Dec 28 10:34 ET dead-cat bounce: SPY/QQQ red vs prev close, MU -3.0% red, MUU above intraday VWAP
        q = _bull_quotes()
        q["SPY"].change_pct = -0.0040
        q["QQQ"].change_pct = -0.0065
        q["MU"].change_pct = -0.0300
        q["MUU"].change_pct = -0.0600
        with tempfile.TemporaryDirectory() as td:
            eng = TradingEngine(broker, FakeFeed(q), StateStore(Path(td) / "st.json"), log_fn=lambda _: None)
            self.assertIsNone(eng.select_best_entry(q, mins_since_open=65.0, mins_to_close=325.0))

        # Even if SPY/QQQ turn green, an ETF faded >1% below its prior session high must be blocked
        q2 = _bull_quotes()
        for sym in ("SOXL", "NVDL", "MUU", "SNXX", "AMDL", "TQQQ", "SPXL"):
            q2[sym].prior_high_px = q2[sym].price * 1.020
            q2[sym].high_px = q2[sym].price * 1.020
        with tempfile.TemporaryDirectory() as td:
            eng = TradingEngine(broker, FakeFeed(q2), StateStore(Path(td) / "st.json"), log_fn=lambda _: None)
            self.assertIsNone(eng.select_best_entry(q2, mins_since_open=65.0, mins_to_close=325.0))

    def test_v7_single_tick_wick_resets_without_entry(self) -> None:
        broker = FakeBroker()
        broker.clock.server_time = datetime(2026, 12, 24, 15, 35, 0, tzinfo=timezone.utc)
        q_ok = _bull_quotes()
        q_dead = _bull_quotes()
        q_dead["SPY"].change_pct = -0.005
        q_dead["QQQ"].change_pct = -0.007
        feed = FakeFeed(q_ok)
        with tempfile.TemporaryDirectory() as td:
            eng = TradingEngine(broker, feed, StateStore(Path(td) / "st.json"), log_fn=lambda _: None)
            eng.state.session_day = "2026-12-24"
            eng.state.day_open_equity = 100_000.0
            eng.state.peak_equity = 100_000.0
            eng.state.day_status = "ACTIVE"
            eng.state.bootstrapped_day = "20261224"
            eng.state.resynced_post_open_day = "20261224"
            eng._last_lb_refresh_ts = broker.clock.server_time.timestamp()

            # Tick 1 fires CONFIRM 1/2
            self.assertTrue(eng.step().startswith("CONFIRM("))
            # Tick 2 fades -> must reset to SCAN_FLAT with ZERO orders placed!
            feed._quotes = q_dead
            self.assertTrue(eng.step().startswith("SCAN_FLAT("))
            self.assertEqual(eng.state.pending_entry_ticks, 0)
            self.assertEqual(len(broker.submitted_orders), 0)

    def test_lagged_dev_board_never_forces_premature_defense(self) -> None:
        # Even if dev board claims we are #2 at MPPM=3.0 (lagged field!), must stay SPRINT_PURSUIT!
        m_low, _ = select_mode(3.0, 2, 4.0, 2.5, 2.0, 1.0, remaining_days=2, window_fills=20, tagged_share=0.95)
        self.assertEqual(m_low, "SPRINT_PURSUIT")

    def test_zero_lag_mtm_stop_triggers_even_when_venue_equity_lags(self) -> None:
        broker = FakeBroker()
        # Venue mark_price & equity still show 0% (-0%), while live CNBC/TV quote dropped 2.5% -> -2.0% portfolio!
        broker.mock_positions = [{
            "symbol": "SOXL", "qty": "2000", "avg_cost": "40.0", "cost_basis": "80000",
            "mark_price": "40.0", "market_value": "80000", "unrealized_pnl": "0",
        }]
        broker.equity = 100_000.0
        broker.clock.server_time = datetime(2026, 12, 24, 16, 10, 0, tzinfo=timezone.utc)
        q = _bull_quotes()
        q["SOXL"].price = 39.0  # -$2,000 live MTM -> -2.0% breaches -1.85% stop immediately!
        with tempfile.TemporaryDirectory() as td:
            eng = TradingEngine(broker, FakeFeed(q), StateStore(Path(td) / "st.json"), log_fn=lambda _: None)
            eng.state.session_day = "2026-12-24"
            eng.state.day_open_equity = 100_000.0
            eng.state.peak_equity = 100_000.0
            eng.state.day_status = "ACTIVE"
            eng.state.bootstrapped_day = "20261224"
            eng.state.resynced_post_open_day = "20261224"
            eng._last_lb_refresh_ts = broker.clock.server_time.timestamp()
            st = eng.step()
            self.assertEqual(st, "DAY_HALTED_STOP")
            self.assertEqual(broker.get_positions(), {})

    def test_leaderboard_state_machine_modes(self) -> None:
        m1, _ = select_mode(0.0, None, 34.7, 21.5, 21.4, 12.5, remaining_days=4, window_fills=0, tagged_share=1.0)
        self.assertEqual(m1, "SPRINT_PURSUIT")

        m2, _ = select_mode(18.0, 5, 25.0, 21.0, 19.5, 11.0, remaining_days=2, window_fills=20, tagged_share=0.95)
        self.assertEqual(m2, "NORMAL_COMPOUND")

        m3, _ = select_mode(22.0, 2, 25.0, 20.0, 18.0, 11.0, remaining_days=2, window_fills=24, tagged_share=0.96)
        self.assertEqual(m3, "DEFEND_PODIUM")

        m4, _ = select_mode(24.0, 2, 26.0, 20.0, 17.0, 10.0, remaining_days=1, window_fills=28, tagged_share=0.96)
        self.assertEqual(m4, "LOCK_CASH_FINISH")

        # Day-5 cannot lock cash if fills < 10
        m5, _ = select_mode(24.0, 2, 26.0, 20.0, 17.0, 10.0, remaining_days=1, window_fills=6, tagged_share=0.96)
        self.assertEqual(m5, "DEFEND_PODIUM")

        self.assertEqual(count_remaining_sessions(datetime(2026, 12, 24, 10, 0, 0, tzinfo=timezone.utc)), 4)
        self.assertEqual(count_remaining_sessions(datetime(2026, 12, 30, 15, 0, 0, tzinfo=timezone.utc)), 1)

    def test_bind_nonce_and_sandbox_entrypoint(self) -> None:
        nonce = build_bind_nonce("predicted-stocks-week-01", "acc-1", "agt_123")
        self.assertRegex(nonce, r"^mf1:[a-z2-7]{40}$")
        with tempfile.TemporaryDirectory() as td:
            src = Path(td) / "PREDICTED.json"
            dst = Path(td) / "out" / "PREDICTED.json"
            src.write_text(json.dumps({"handle": "demo", "order": {}, "receipt": {}}), encoding="utf-8")
            verify_and_copy(src, dst)
            self.assertEqual(src.read_bytes(), dst.read_bytes())

    def test_v8_session_bracket_entry_topup_hard_lock_and_pre_close_flatten(self) -> None:
        broker = FakeBroker()
        broker.ref_prices.update({"SOXL": 41.0, "SOXS": 34.0, "SNXX": 15.2, "SNDQ": 25.0})
        q = _bull_quotes()
        with tempfile.TemporaryDirectory() as td:
            eng = TradingEngine(
                broker, FakeFeed(q), StateStore(Path(td) / "st.json"),
                log_fn=lambda _: None, desk_profile_name="soxl_bs",
            )
            eng.state.bootstrapped_day = "20261229"
            eng._last_lb_refresh_ts = datetime(2026, 12, 29, 14, 30, 0, tzinfo=timezone.utc).timestamp()

            # Day 4 (Dec 29) 14:31 UTC (1m after open) -> WAIT_BELL
            broker.clock = StockClock(
                server_time=datetime(2026, 12, 29, 14, 31, 0, tzinfo=timezone.utc),
                session="regular", takes_market_orders=True,
                next_open=datetime(2026, 12, 29, 14, 30, 0, tzinfo=timezone.utc),
                next_close=datetime(2026, 12, 29, 21, 0, 0, tzinfo=timezone.utc),
            )
            self.assertTrue(eng.step().startswith("WAIT_BELL("))

            # Day 4 14:32:30 UTC -> enters SOXL at ~1.92x via integer qty <= 18% slices
            broker.clock.server_time = datetime(2026, 12, 29, 14, 32, 30, tzinfo=timezone.utc)
            st_in = eng.step()
            self.assertTrue(st_in.startswith("ENTERED_BRACKET(SOXL"), f"Got {st_in}")
            pos = broker.get_positions()["SOXL"]
            self.assertGreater(pos.market_value, 180_000.0)
            for o in broker.submitted_orders:
                self.assertNotIn("notional", o)
                self.assertTrue(o["qty"].isdigit())

            # Simulate partial fill (e.g. volume_cap left only $120k) at 14:38 UTC -> TOPUP fills rest!
            broker.mock_positions[0]["qty"] = "3000"
            broker.mock_positions[0]["market_value"] = f"{3000 * 41.0:.2f}"
            broker.buying_power = 77_000.0
            broker.clock.server_time = datetime(2026, 12, 29, 14, 38, 0, tzinfo=timezone.utc)
            st_top = eng.step()
            self.assertTrue(st_top.startswith("TOPUP(SOXL"), f"Got {st_top}")

            # Simulate +28.5% rally -> hard barrier lock flattens cleanly!
            broker.equity = 128_500.0
            broker.clock.server_time = datetime(2026, 12, 29, 17, 0, 0, tzinfo=timezone.utc)
            st_lock = eng.step()
            self.assertEqual(st_lock, "DAY_LOCKED_PROFIT")
            self.assertEqual(broker.get_positions(), {})

            # Day 5 (Dec 30) 14:33 UTC -> soxl_bs switches to SOXS!
            broker.equity = 128_500.0
            broker.buying_power = 257_000.0
            broker.reject_size_cap_above = 32_000.0
            broker.clock = StockClock(
                server_time=datetime(2026, 12, 30, 14, 33, 0, tzinfo=timezone.utc),
                session="regular", takes_market_orders=True,
                next_open=datetime(2026, 12, 30, 14, 30, 0, tzinfo=timezone.utc),
                next_close=datetime(2026, 12, 30, 21, 0, 0, tzinfo=timezone.utc),
            )
            eng.state.bootstrapped_day = "20261230"
            eng._last_lb_refresh_ts = broker.clock.server_time.timestamp()
            st_d5 = eng.step()
            self.assertTrue(st_d5.startswith("ENTERED_BRACKET(SOXS"), f"Got {st_d5}")

            # Day 5 20:54:30 UTC (T-5.5m) -> mandatory pre-close zero-overnight flatten!
            broker.clock.server_time = datetime(2026, 12, 30, 20, 54, 30, tzinfo=timezone.utc)
            st_flat = eng.step()
            self.assertTrue(st_flat.startswith("PRE_CLOSE_FLAT("), f"Got {st_flat}")
            self.assertEqual(broker.get_positions(), {})

    def test_v8_alpha_semi_2x_excludes_1x_nvdl_and_uses_integer_qty(self) -> None:
        broker = FakeBroker()
        q = _bull_quotes()
        # Give NVDA/NVDL huge fake momentum so a broken filter would try to pick 1.0x NVDL
        q["NVDA"].ret_30m = 0.08
        q["NVDL"].ret_30m = 0.16
        with tempfile.TemporaryDirectory() as td:
            eng = TradingEngine(
                broker, FakeFeed(q), StateStore(Path(td) / "st.json"),
                log_fn=lambda _: None, desk_profile_name="alpha_semi_2x",
            )
            pick = eng.select_best_entry(q, mins_since_open=70.0, mins_to_close=250.0)
            self.assertIsNotNone(pick)
            self.assertNotEqual(pick[0], "NVDL")
            self.assertIn(pick[0], ("SOXL", "SNXX"))

    def test_v8_all_10_desk_profiles_and_fleet_module_import(self) -> None:
        import bot.fleet as fleet_mod
        from bot.config import DESK_PROFILES
        self.assertTrue(callable(fleet_mod.main))
        self.assertEqual(len(DESK_PROFILES), 10)
        broker = FakeBroker()
        q = _bull_quotes()
        with tempfile.TemporaryDirectory() as td:
            for pname in DESK_PROFILES:
                eng = TradingEngine(
                    broker, FakeFeed(q), StateStore(Path(td) / f"{pname}.json"),
                    log_fn=lambda _: None, desk_profile_name=pname,
                )
                self.assertEqual(eng.desk_profile.name, pname)

    def test_zero_secrets_committed_in_repo(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        secret_patterns = [
            re.compile(r"pk_live_[A-Za-z0-9]{16,}"),
            re.compile(r"sk_live_[A-Za-z0-9]{16,}"),
            re.compile(r"af_[A-Za-z0-9]{20,}"),
            re.compile(r"gho_[A-Za-z0-9]{20,}"),
            re.compile(r"claim_code[\"']?\s*[:=]\s*[\"'][A-Za-z0-9_-]{12,}"),
        ]
        for p in repo_root.rglob("*"):
            if not p.is_file() or ".git" in p.parts or "__pycache__" in p.parts:
                continue
            text = p.read_text(encoding="utf-8", errors="ignore")
            for pat in secret_patterns:
                self.assertIsNone(pat.search(text), f"Potential secret pattern matched in {p}")


if __name__ == "__main__":
    unittest.main()
