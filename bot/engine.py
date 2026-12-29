"""Core live trading engine: regime breadth scan, volatility-matched pyramid ladder, MPPM barrier lock."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
from typing import Any, Callable

from bot.broker import AccountSnapshot, PositionSnapshot, PredictedBroker, StockClock
from bot.config import (
    DEFAULT_DESK_PROFILE,
    DESK_PROFILES,
    DeskProfile,
    ENTRY_CONFIRM_TICKS,
    EXECUTION_PAIRS,
    FALLBACK_SESSIONS_UTC,
    FLATTEN_MINUTES_BEFORE_CLOSE,
    FRESH_HIGH_PROXIMITY,
    IDX_DAY_CHG_GUARD,
    LEADERBOARD_REFRESH_SECONDS,
    LeveragedPair,
    MAX_GROSS_EQUITY_MULT,
    MAX_ORDER_EQUITY_FRAC,
    MIN_DOLLAR_VOLUME_USD,
    MIN_HOLD_SECONDS,
    MODE_PROFILES,
    ModeProfile,
    MONITOR_UNIVERSE,
    UNDERLYING_DAY_CHG_GUARD,
)
from bot.feeds import DualMarketFeed, SymbolQuote
from bot.leaderboard import RaceStandings, evaluate_standings


@dataclass
class PersistedState:
    order_seq: int = 100
    session_day: str = ""             # YYYY-MM-DD (UTC)
    day_open_equity: float = 0.0
    peak_equity: float = 0.0
    day_status: str = "IDLE"          # IDLE, ACTIVE, DAY_HALTED_STOP, DAY_LOCKED_PROFIT, PRE_CLOSE_FLAT
    entries_today: int = 0
    active_symbol: str = ""
    entry_ts: float = 0.0
    pyramid_stage: int = 0            # 0=flat, 1=T1, 2=PYR2, 3=PYR3
    partial_banked: bool = False
    mode_name: str = "SPRINT_PURSUIT"
    bootstrapped_day: str = ""
    resynced_post_open_day: str = ""
    accepted_orders_local: int = 0
    tagged_orders_local: int = 0
    pending_entry_symbol: str = ""
    pending_entry_ticks: int = 0
    last_reason: str = ""
    notes: dict[str, Any] = field(default_factory=dict)


class StateStore:
    """Atomic JSON persistence so restarts preserve seq, day_open_equity, and risk locks."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def load(self) -> PersistedState:
        if not self.path.exists():
            return PersistedState()
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            st = PersistedState()
            for k, v in raw.items():
                if hasattr(st, k):
                    setattr(st, k, v)
            return st
        except Exception:
            return PersistedState()

    def save(self, state: PersistedState) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(asdict(state), indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, self.path)


def session_bounds_utc(clock: StockClock) -> tuple[datetime, datetime]:
    """Resolve current regular NYSE session open & close in UTC from /v1/clock + fallback."""
    now = clock.server_time
    day_str = now.strftime("%Y-%m-%d")
    fb_open_hms, fb_close_hms = FALLBACK_SESSIONS_UTC.get(day_str, ("14:30:00", "21:00:00"))
    fb_open = datetime.fromisoformat(f"{day_str}T{fb_open_hms}+00:00")
    fb_close = datetime.fromisoformat(f"{day_str}T{fb_close_hms}+00:00")

    close_dt = fb_close
    if clock.next_close and clock.next_close.strftime("%Y-%m-%d") == day_str:
        close_dt = clock.next_close
    open_dt = fb_open
    if clock.next_open and clock.next_open.strftime("%Y-%m-%d") == day_str and clock.next_open < close_dt:
        open_dt = clock.next_open
    return open_dt, close_dt


class TradingEngine:
    """Deterministic live execution engine implementing the V4 MPPM optimal-stopping ladder."""

    def __init__(
        self,
        broker: PredictedBroker,
        feed: DualMarketFeed,
        state_store: StateStore,
        log_fn: Callable[[str], None] = print,
        desk_profile_name: str | None = None,
    ) -> None:
        self.broker = broker
        self.feed = feed
        self.state_store = state_store
        self.state = state_store.load()
        self.log = log_fn
        prof_name = (desk_profile_name or os.environ.get("DESK_PROFILE") or DEFAULT_DESK_PROFILE).strip()
        self.desk_profile: DeskProfile = DESK_PROFILES.get(prof_name, DESK_PROFILES[DEFAULT_DESK_PROFILE])
        self.mode: ModeProfile = MODE_PROFILES.get(self.state.mode_name, MODE_PROFILES["SPRINT_PURSUIT"])
        self.last_standings: RaceStandings | None = None
        self._last_lb_refresh_ts: float = 0.0
        self._instruments_loaded: bool = False
        self._pair_by_etf: dict[str, tuple[LeveragedPair, int]] = {}
        for p in EXECUTION_PAIRS:
            self._pair_by_etf[p.bull] = (p, 1)
            self._pair_by_etf[p.bear] = (p, -1)

    def allocate_seq(self) -> int:
        self.state.order_seq += 1
        self.state_store.save(self.state)
        return self.state.order_seq

    def record_accepted_order(self, order: dict[str, Any]) -> None:
        cid = str(order.get("client_order_id") or "")
        self.state.accepted_orders_local += 1
        if cid.startswith(f"mf1.{self.broker.commit8}."):
            self.state.tagged_orders_local += 1
        self.state_store.save(self.state)

    def sync_seq_floor(self) -> None:
        """Ensure persisted seq strictly exceeds any existing remote orders on startup."""
        try:
            orders, _ = self.broker.get_all_orders_paginated()
            max_remote = 0
            prefix = f"mf1.{self.broker.commit8}."
            for o in orders:
                cid = str(o.get("client_order_id") or "")
                if cid.startswith(prefix):
                    tail = cid[len(prefix):]
                    if tail.isdigit():
                        max_remote = max(max_remote, int(tail))
            floor_seq = max(max_remote, len(orders) + 50)
            if self.state.order_seq <= floor_seq:
                self.state.order_seq = floor_seq + 10
                self.state_store.save(self.state)
        except Exception as exc:
            self.log(f"[WARN] seq floor sync failed (using local seq={self.state.order_seq}): {exc}")

    def _refresh_leaderboard_if_due(self, now_ts: float, now_utc: datetime) -> None:
        if now_ts - self._last_lb_refresh_ts < LEADERBOARD_REFRESH_SECONDS and self.last_standings is not None:
            return
        win_snap = None
        try:
            win_snap = self.broker.get_window()
        except Exception:
            pass
        mode, standings = evaluate_standings(self.broker.handle, win_snap, now_utc=now_utc)
        self.mode = mode
        self.last_standings = standings
        self.state.mode_name = mode.name
        self._last_lb_refresh_ts = now_ts
        self.log(
            f"[RACE] mode={mode.name} rank={standings.our_rank} our_mppm={standings.our_mppm:.2f} "
            f"#1={standings.top1_mppm:.2f} #3={standings.top3_mppm:.2f} #25={standings.top25_mppm:.2f} "
            f"rem_days={standings.remaining_trading_days} | {standings.reason}"
        )

    def _init_new_session_if_needed(self, day_str: str, acct: AccountSnapshot, positions: dict[str, PositionSnapshot]) -> None:
        if not self._instruments_loaded:
            try:
                self.broker.load_instrument_increments(MONITOR_UNIVERSE)
                self._instruments_loaded = True
            except Exception as exc:
                self.log(f"[WARN] instrument metadata fetch failed: {exc}")

        if self.state.session_day != day_str:
            self.state.session_day = day_str
            self.state.day_open_equity = acct.equity
            self.state.peak_equity = acct.equity
            self.state.day_status = "ACTIVE"
            self.state.entries_today = 1 if positions else 0
            self.state.active_symbol = next(iter(positions.keys()), "") if positions else ""
            self.state.entry_ts = time.time() if positions else 0.0
            self.state.pyramid_stage = 1 if positions else 0
            self.state.partial_banked = False
            self.state.pending_entry_symbol = ""
            self.state.pending_entry_ticks = 0
            self.state.last_reason = "new_session_init"
            self.state_store.save(self.state)
            self.log(
                f"[SESSION] New NYSE session {day_str} | day_open_equity=${acct.equity:,.2f} "
                f"cash=${acct.cash:,.2f} bp=${acct.buying_power:,.2f}"
            )

        day_compact = day_str.replace("-", "")
        if self.state.bootstrapped_day != day_compact:
            core_syms = [
                "SPY", "QQQ", "SMH", "NVDA", "MU", "SNDK", "AMD",
                "SOXL", "SOXS", "NVDL", "NVD", "MUU", "MUZ", "SNXX", "SNDQ", "AMDL", "DAMD",
                "TQQQ", "SQQQ", "SPXL", "SPXS", "QLD", "QID", "SSO", "SDS",
            ]
            loaded = self.feed.bootstrap_day(day_compact, core_syms)
            self.state.bootstrapped_day = day_compact
            self.state_store.save(self.state)
            self.log(f"[FEED] Bootstrapped {loaded} intraday 5m bars for {day_compact}")

    def select_best_entry(
        self,
        quotes: dict[str, SymbolQuote],
        mins_since_open: float = 60.0,
        mins_to_close: float = 180.0,
    ) -> tuple[str, LeveragedPair, float, str] | None:
        """Evaluate broad market breadth + underlying + high-beta leveraged ETF conviction."""
        # Core index breadth across SPY, QQQ, SMH + previous-close macro regime guard
        idx_guard = self.desk_profile.idx_chg_guard
        u_guard = self.desk_profile.u_chg_guard
        vw_ext_max = self.desk_profile.vw_ext_max
        fresh_prox = self.desk_profile.fresh_high_prox
        allowed_set = set(self.desk_profile.allowed_symbols)

        bull_b = 0
        bear_b = 0
        red_idx = 0
        green_idx = 0
        for bm in ("SPY", "QQQ", "SMH"):
            q = quotes.get(bm)
            if not q or q.price <= 0 or q.vwap <= 0:
                continue
            if q.price > q.vwap and q.ema6_5m > q.ema14_5m:
                bull_b += 1
            elif q.price < q.vwap and q.ema6_5m < q.ema14_5m:
                bear_b += 1
            if bm in ("SPY", "QQQ") and idx_guard > 0:
                if q.change_pct < -idx_guard:
                    red_idx += 1
                elif q.change_pct > idx_guard:
                    green_idx += 1

        # Extended 10-symbol mega-cap/semi breadth diagnostic
        pos_broad = sum(
            1 for s in ("SPY", "QQQ", "IWM", "SMH", "NVDA", "MU", "SNDK", "AMD", "AAPL", "MSFT")
            if s in quotes and quotes[s].price > quotes[s].vwap
        )

        whitelisted_etfs = {
            "SOXL", "SOXS", "NVDL", "NVD", "MUU", "MUZ", "SNXX", "SNDQ", "AMDL", "DAMD",
            "TQQQ", "SQQQ", "SPXL", "SPXS", "QLD", "QID", "SSO", "SDS",
        }
        allow_tier2_fallback = (
            (not self.mode.defensive_pairs_only)
            and mins_since_open >= 135.0
            and mins_to_close >= 90.0
        )

        tier1_cands: list[tuple[float, str, LeveragedPair, str]] = []
        tier2_cands: list[tuple[float, str, LeveragedPair, str]] = []

        for pair in EXECUTION_PAIRS:
            if self.mode.defensive_pairs_only:
                if not pair.defensive_ok:
                    continue
            else:
                if pair.tier == 2 and (not allow_tier2_fallback or pair.leverage < 3.0):
                    continue

            uq = quotes.get(pair.underlying)
            if not uq or uq.price <= 0 or uq.vwap <= 0 or uq.divergent:
                continue

            for side_dir, etf_sym in ((1, pair.bull), (-1, pair.bear)):
                if allowed_set and etf_sym not in allowed_set:
                    continue
                eq = quotes.get(etf_sym)
                if not eq or eq.price <= 0 or eq.vwap <= 0 or eq.divergent:
                    continue
                if eq.dollar_vol > 0 and eq.dollar_vol < MIN_DOLLAR_VOLUME_USD * 0.25 and etf_sym not in whitelisted_etfs:
                    continue

                # Asymmetric breadth filter: Bull >= 2/3, Bear == 3/3 unanimous breakdown
                aligned_b = bull_b if side_dir == 1 else bear_b
                req_b = 2 if side_dir == 1 else 3
                if aligned_b < req_b:
                    continue

                # V7/V8 Macro & own-underlying previous-close alignment
                if side_dir == 1:
                    if idx_guard > 0 and red_idx >= 2:
                        continue
                    if u_guard > 0 and uq.change_pct < -u_guard:
                        continue
                else:
                    if idx_guard > 0 and green_idx >= 2:
                        continue
                    if u_guard > 0 and uq.change_pct > u_guard:
                        continue

                # Underlying trend confirmation (stricter anti-stall floor + non-rolling 15m momentum)
                if side_dir == 1 and not (uq.price > uq.vwap and uq.ema6_5m > uq.ema14_5m and uq.ret_30m >= 0.0020 and uq.ret_15m >= 0.0):
                    continue
                if side_dir == -1 and not (uq.price < uq.vwap and uq.ema6_5m < uq.ema14_5m and uq.ret_30m <= -0.0025 and uq.ret_15m <= 0.0):
                    continue

                # ETF trend, anti-chasing, and fresh-session-high proximity filter
                vwap_ext = eq.price / eq.vwap - 1.0
                if vwap_ext < 0.0015 or vwap_ext > vw_ext_max:
                    continue
                if eq.ema6_5m <= eq.ema14_5m:
                    continue
                if eq.ret_30m < 0.0045:
                    continue
                if eq.ret_5m < -0.006 or eq.rsi_5m > 86.0:
                    continue
                prior_hi = eq.prior_high_px if eq.prior_high_px > 0 else eq.high_px
                if fresh_prox > 0 and prior_hi > 0 and eq.price < prior_hi * fresh_prox:
                    continue
                if eq.high_px > 0 and eq.price < eq.high_px * 0.990:
                    continue

                score = (abs(uq.ret_30m) * 100.0 + eq.ret_30m * 28.0) * pair.liq_weight
                if aligned_b == 3:
                    score *= 1.15
                reason = (
                    f"T{pair.tier} dir={'BULL' if side_dir==1 else 'BEAR'} breadth={aligned_b}/3 broad={pos_broad}/10 "
                    f"u={pair.underlying}(day={uq.change_pct*100:+.1f}%,r30={uq.ret_30m*100:+.2f}%) "
                    f"vw_ext={vwap_ext*100:+.2f}% r30={eq.ret_30m*100:+.2f}% score={score:.2f}"
                )
                if pair.tier == 1:
                    tier1_cands.append((score, etf_sym, pair, reason))
                else:
                    tier2_cands.append((score, etf_sym, pair, reason))

        # Strictly prioritize Tier-1 high-beta semi/memory core; use Tier-2 only in defensive mode or late fallback
        pool = tier1_cands if tier1_cands else tier2_cands
        if not pool:
            return None
        pool.sort(key=lambda x: x[0], reverse=True)
        best_score, best_sym, best_pair, best_reason = pool[0]
        return (best_sym, best_pair, best_score, best_reason)

    def _run_final_day_compliance_if_needed(
        self,
        day_str: str,
        mins_to_close: float,
        acct: AccountSnapshot,
        positions: dict[str, PositionSnapshot],
        quotes: dict[str, SymbolQuote],
    ) -> None:
        """Strictly bounded Day-5 safety net ONLY if window_fills < 10 or tagged_share < 0.85."""
        if day_str != "2026-12-30" or positions:
            return
        if not (10.0 <= mins_to_close <= 60.0):
            return
        comp = self.broker.check_compliance()
        if comp.window_fills >= 10 and comp.tagged_share >= 0.85:
            return
        # Never fire in halted/locked state if already compliant; only fill exact shortfall on final hour
        spy_px = quotes["SPY"].price if "SPY" in quotes else 600.0
        needed_pairs = max(1, (12 - comp.window_fills + 1) // 2)
        if comp.orders_accepted > 0 and comp.tagged_share < 0.85:
            needed_pairs = max(needed_pairs, 2)
        needed_pairs = min(needed_pairs, 6)
        self.log(
            f"[COMPLIANCE] Day-5 shortfall detected (fills={comp.window_fills}, "
            f"tagged={comp.tagged_orders}/{comp.orders_accepted}={comp.tagged_share:.2%}); "
            f"executing {needed_pairs} micro SPY round-trips"
        )
        for _ in range(needed_pairs):
            self.broker.submit_chunked_buy("SPY", 500.0, acct.equity, spy_px)
            time.sleep(1.5)
            self.broker.flatten_all_positions({"SPY": spy_px})
            time.sleep(1.0)
            comp = self.broker.check_compliance()
            if comp.window_fills >= 10 and comp.tagged_share >= 0.85:
                break

    def _resolve_bracket_symbol(self, day_str: str) -> str:
        for d, sym in self.desk_profile.day_schedule:
            if d == day_str:
                return sym
        if self.desk_profile.day_schedule:
            return self.desk_profile.day_schedule[-1][1]
        return self.desk_profile.allowed_symbols[0]

    def _step_session_bracket(
        self,
        day_str: str,
        now_ts: float,
        mins_since_open: float,
        mins_to_close: float,
        acct: AccountSnapshot,
        positions: dict[str, PositionSnapshot],
        quotes: dict[str, SymbolQuote],
        price_hints: dict[str, float],
        day_ret: float,
        risk_day_ret: float,
        gain_day_ret: float,
        peak_ret: float,
    ) -> str:
        """V8 Session Bracket Ladder: 2.0x buying-power integer-qty execution, hard barrier lock, T-6m flatten."""
        sym = self._resolve_bracket_symbol(day_str)
        target_gross = min(self.desk_profile.target_gross, MAX_GROSS_EQUITY_MULT)

        if positions:
            # Catastrophe liquidation guard (prevents ruin floor -100 under flash crash)
            if risk_day_ret <= -self.desk_profile.daily_stop:
                ok = self.broker.flatten_all_positions(price_hints)
                self.state.day_status = "DAY_HALTED_STOP"
                self.state.active_symbol = ""
                self.state.pyramid_stage = 0
                self.state.last_reason = f"catastrophe_stop({risk_day_ret*100:+.2f}%)"
                self.state_store.save(self.state)
                self.log(f"[STOP] Catastrophe guard triggered at {risk_day_ret*100:+.2f}% flat_ok={ok}")
                return "DAY_HALTED_STOP"

            # Hard optimal-stopping barrier lock (+28% / +32% single-day win)
            if gain_day_ret >= self.desk_profile.hard_lock:
                ok = self.broker.flatten_all_positions(price_hints)
                self.state.day_status = "DAY_LOCKED_PROFIT"
                self.state.active_symbol = ""
                self.state.pyramid_stage = 0
                self.state.last_reason = f"bracket_hard_lock({gain_day_ret*100:+.2f}%)"
                self.state_store.save(self.state)
                self.log(f"[LOCK] Bracket hard profit barrier hit at {gain_day_ret*100:+.2f}%! Locked in cash. flat_ok={ok}")
                return "DAY_LOCKED_PROFIT"

            # Auto-top-up across ticks during first 45m if minute-1 volume_cap or rate limit deferred slices
            if self.state.day_status == "ACTIVE" and mins_since_open <= 45.0 and mins_to_close >= 60.0 and sym in positions:
                q = quotes.get(sym)
                ref_px = q.price if (q and q.price > 0) else positions[sym].mark_price
                cur_mv = abs(positions[sym].market_value)
                desired_notl = acct.equity * target_gross
                # On 100%-initial-margin leveraged ETFs, bp=2*cash while usable notional is ~1*cash
                eff_bp = acct.buying_power * 0.94
                if acct.cash > 0 and abs(acct.buying_power - 2.0 * acct.cash) <= max(50.0, acct.equity * 0.01) and cur_mv >= acct.equity * 0.40:
                    eff_bp = min(eff_bp, acct.cash * 0.97)
                add_notl = min(desired_notl - cur_mv, max(0.0, eff_bp))
                if ref_px > 0 and cur_mv < desired_notl * 0.93 and add_notl >= acct.equity * 0.06:
                    orders = self.broker.submit_chunked_buy(sym, add_notl, acct.equity, ref_px)
                    if orders:
                        self.state.pyramid_stage = 2
                        self.state.last_reason = f"topup_{sym}"
                        self.state_store.save(self.state)
                        self.log(f"[TOPUP] Added ${add_notl:,.0f} to {sym} @ ~${ref_px:.2f} chunks={len(orders)}")
                        return f"TOPUP({sym}, {len(orders)})"

            held = next(iter(positions.keys()))
            return f"HOLD_BRACKET({held} ret={day_ret*100:+.2f}% pk={peak_ret*100:+.2f}% T-{mins_to_close:.0f}m)"

        # Flat state
        self._run_final_day_compliance_if_needed(day_str, mins_to_close, acct, positions, quotes)
        if self.state.day_status != "ACTIVE":
            return f"{self.state.day_status}(ret={day_ret*100:+.2f}%, T-{mins_to_close:.0f}m)"
        if not self.mode.allow_new_entries:
            return f"CASH_LOCK({self.mode.name}, ret={day_ret*100:+.2f}%)"
        if self.state.entries_today >= 1:
            return f"DONE_TODAY(ret={day_ret*100:+.2f}%, T-{mins_to_close:.0f}m)"
        if mins_since_open < self.desk_profile.min_open_wait:
            return f"WAIT_BELL({mins_since_open:.1f}/{self.desk_profile.min_open_wait:.0f}m)"
        if mins_to_close < 50.0:
            return f"LATE_NO_NEW_ENTRY(T-{mins_to_close:.0f}m)"

        q = quotes.get(sym)
        if not q or q.price <= 0:
            return f"WAIT_QUOTE({sym})"

        target_notional = min(acct.equity * target_gross, acct.buying_power * 0.96)
        if target_notional < 500.0:
            return "SKIP_LOW_BP"
        orders = self.broker.submit_chunked_buy(sym, target_notional, acct.equity, q.price)
        if orders:
            self.state.entries_today += 1
            self.state.active_symbol = sym
            self.state.entry_ts = now_ts
            self.state.pyramid_stage = 1
            self.state.partial_banked = False
            self.state.last_reason = f"bracket_open_{sym}"
            self.state_store.save(self.state)
            self.log(
                f"[ENTRY] BRACKET BUY {sym} target=${target_notional:,.0f} ({target_gross:.2f}x) @ ~${q.price:.2f} "
                f"chunks={len(orders)} profile={self.desk_profile.name}"
            )
            return f"ENTERED_BRACKET({sym}, {len(orders)})"
        return f"ENTRY_RETRY({sym})"

    def step(
        self,
        shared_clock: StockClock | None = None,
        shared_quotes: dict[str, SymbolQuote] | None = None,
    ) -> str:
        """Execute one full live strategy cycle. Returns concise status tag."""
        clock = shared_clock or self.broker.get_clock()
        now_utc = clock.server_time
        now_ts = now_utc.timestamp()

        if clock.session != "regular" or not clock.takes_market_orders:
            return f"CLOSED(session={clock.session}, next_open={clock.next_open})"

        day_str = now_utc.strftime("%Y-%m-%d")
        open_dt, close_dt = session_bounds_utc(clock)
        mins_since_open = (now_utc - open_dt).total_seconds() / 60.0
        mins_to_close = (close_dt - now_utc).total_seconds() / 60.0

        acct = self.broker.get_account()
        if acct.equity <= 0.0:
            raise RuntimeError("Account equity is non-positive")
        positions = self.broker.get_positions()

        self._init_new_session_if_needed(day_str, acct, positions)
        self._refresh_leaderboard_if_due(now_ts, now_utc)

        quotes = shared_quotes if shared_quotes is not None else self.feed.fetch_snapshot(now_utc)
        price_hints = {s: q.price for s, q in quotes.items()}

        # Compute zero-lag live mark-to-market equity cross-check (protects against 60s venue mark lag)
        live_mtm_eq = acct.equity
        if positions:
            delta_mtm = 0.0
            for sym, pos in positions.items():
                q = quotes.get(sym)
                if q and (not q.divergent) and q.price > 0 and pos.mark_price > 0:
                    if abs(q.price - pos.mark_price) / pos.mark_price <= 0.04:
                        delta_mtm += pos.qty * (q.price - pos.mark_price)
            candidate_eq = acct.equity + delta_mtm
            if candidate_eq > 0 and abs(candidate_eq - acct.equity) / max(acct.equity, 1.0) <= 0.04:
                live_mtm_eq = candidate_eq

        risk_eq = min(acct.equity, live_mtm_eq)
        gain_eq = max(acct.equity, live_mtm_eq)

        if gain_eq > self.state.peak_equity:
            self.state.peak_equity = gain_eq
            self.state_store.save(self.state)

        day_open_eq = self.state.day_open_equity or acct.equity
        day_ret = acct.equity / day_open_eq - 1.0
        risk_day_ret = risk_eq / day_open_eq - 1.0
        gain_day_ret = gain_eq / day_open_eq - 1.0
        peak_ret = self.state.peak_equity / day_open_eq - 1.0

        # PRIORITY 1: Mandatory pre-close flatten (staggered per desk profile to prevent IP rate-limit collisions!)
        flatten_min = max(FLATTEN_MINUTES_BEFORE_CLOSE, self.desk_profile.flatten_before_close_min)
        if mins_to_close <= flatten_min:
            if positions:
                ok = self.broker.flatten_all_positions(price_hints)
                self.log(
                    f"[PRE_CLOSE] Flattened before close (T-{mins_to_close:.1f}m) "
                    f"day_ret={day_ret*100:+.2f}% flat_ok={ok}"
                )
            if self.state.day_status != "PRE_CLOSE_FLAT":
                self.state.day_status = "PRE_CLOSE_FLAT"
                self.state.active_symbol = ""
                self.state.pyramid_stage = 0
                self.state.last_reason = "pre_close_flat"
                self.state_store.save(self.state)
            return f"PRE_CLOSE_FLAT(ret={day_ret*100:+.2f}%)"

        if self.desk_profile.kind == "session_bracket":
            return self._step_session_bracket(
                day_str, now_ts, mins_since_open, mins_to_close,
                acct, positions, quotes, price_hints,
                day_ret, risk_day_ret, gain_day_ret, peak_ret,
            )

        # ------------------------------------------------------------------
        # PRIORITY 2: Active position risk management (Hard Stop / Barrier / Trail / Pyramid)
        # ------------------------------------------------------------------
        if positions:
            # 2a. Hard daily drawdown circuit breaker (MPPM gamma=10 shield; zero-lag MTM protected)
            eff_daily_stop = min(self.mode.daily_stop, self.desk_profile.daily_stop) if self.desk_profile.kind == "signal" else self.mode.daily_stop
            if self.desk_profile.daily_stop > self.mode.daily_stop and self.mode.name == "SPRINT_PURSUIT":
                eff_daily_stop = self.desk_profile.daily_stop
            if risk_day_ret <= -eff_daily_stop:
                ok = self.broker.flatten_all_positions(price_hints)
                self.state.day_status = "DAY_HALTED_STOP"
                self.state.active_symbol = ""
                self.state.pyramid_stage = 0
                self.state.last_reason = f"daily_hard_stop({risk_day_ret*100:+.2f}%)"
                self.state_store.save(self.state)
                self.log(f"[STOP] Daily hard stop triggered at {risk_day_ret*100:+.2f}% (acct={day_ret*100:+.2f}%, limit=-{eff_daily_stop*100:.2f}%) flat_ok={ok}")
                return "DAY_HALTED_STOP"

            # 2b. Breakeven shield once peak profit cleared be_arm
            if peak_ret >= self.mode.be_arm and risk_day_ret <= self.mode.be_floor:
                ok = self.broker.flatten_all_positions(price_hints)
                self.state.day_status = "DAY_LOCKED_PROFIT"
                self.state.active_symbol = ""
                self.state.pyramid_stage = 0
                self.state.last_reason = f"breakeven_shield(pk={peak_ret*100:+.2f}%,ret={risk_day_ret*100:+.2f}%)"
                self.state_store.save(self.state)
                self.log(f"[LOCK] Breakeven shield triggered (pk={peak_ret*100:+.2f}% -> {risk_day_ret*100:+.2f}%) flat_ok={ok}")
                return "DAY_LOCKED_PROFIT"

            # 2c. Hard optimal-stopping profit barrier lock
            if gain_day_ret >= self.mode.hard_lock:
                ok = self.broker.flatten_all_positions(price_hints)
                self.state.day_status = "DAY_LOCKED_PROFIT"
                self.state.active_symbol = ""
                self.state.pyramid_stage = 0
                self.state.last_reason = f"hard_profit_lock({gain_day_ret*100:+.2f}%)"
                self.state_store.save(self.state)
                self.log(f"[LOCK] Hard MPPM profit barrier hit at {gain_day_ret*100:+.2f}%! Locked in cash. flat_ok={ok}")
                return "DAY_LOCKED_PROFIT"

            # 2d. Partial profit bank (only when mode configures partial_bank_frac > 0)
            if (
                (not self.state.partial_banked)
                and self.mode.partial_bank_frac > 0.0
                and gain_day_ret >= self.mode.partial_bank_pnl
            ):
                for sym, pos in positions.items():
                    trim_qty = pos.qty * self.mode.partial_bank_frac
                    ref_px = price_hints.get(sym) or pos.mark_price or pos.avg_cost
                    self.broker.submit_chunked_sell(sym, trim_qty, acct.equity, ref_px)
                self.state.partial_banked = True
                self.state.last_reason = f"partial_bank({gain_day_ret*100:+.2f}%)"
                self.state_store.save(self.state)
                self.log(f"[BANK] Trimmed {self.mode.partial_bank_frac*100:.0f}% at {gain_day_ret*100:+.2f}% to lock daily split gain")
                return f"PARTIAL_BANK(ret={gain_day_ret*100:+.2f}%)"

            # 2e. Volatility-aware trailing profit lock (never micro-trail!)
            hold_secs = max(0.0, now_ts - (self.state.entry_ts or now_ts))
            if peak_ret >= self.mode.trail_arm and hold_secs >= MIN_HOLD_SECONDS:
                active_dd = self.mode.trail_tight_dd if peak_ret >= self.mode.trail_tight_arm else self.mode.trail_dd
                if risk_eq <= self.state.peak_equity * (1.0 - active_dd):
                    ok = self.broker.flatten_all_positions(price_hints)
                    self.state.day_status = "DAY_LOCKED_PROFIT"
                    self.state.active_symbol = ""
                    self.state.pyramid_stage = 0
                    self.state.last_reason = f"trail_lock(pk={peak_ret*100:+.2f}%,ret={risk_day_ret*100:+.2f}%)"
                    self.state_store.save(self.state)
                    self.log(f"[LOCK] Trailing profit lock (pk={peak_ret*100:+.2f}% -> {risk_day_ret*100:+.2f}%, dd={active_dd*100:.2f}%) flat_ok={ok}")
                    return "DAY_LOCKED_PROFIT"

            # 2f. House-money pyramiding (PYR2 at +1.0%, PYR3 at +2.4% — only when healthy above avg_cost & VWAP)
            if (
                self.state.day_status == "ACTIVE"
                and (not self.state.partial_banked)
                and mins_to_close >= 45.0
                and self.state.active_symbol in positions
            ):
                sym = self.state.active_symbol
                pos = positions[sym]
                q = quotes.get(sym)
                pair_info = self._pair_by_etf.get(sym)
                if q and pair_info and not q.divergent:
                    pair, _ = pair_info
                    target_stage = 0
                    if self.state.pyramid_stage < 3 and day_ret >= self.mode.pyr2_pnl:
                        target_stage = 3
                    elif self.state.pyramid_stage < 2 and day_ret >= self.mode.pyr1_pnl:
                        target_stage = 2

                    if target_stage > 0 and q.price > pos.avg_cost * 1.002 and q.price > q.vwap and q.ema6_5m >= q.ema14_5m:
                        max_g = min(pair.max_gross, self.mode.max_gross_cap, MAX_GROSS_EQUITY_MULT)
                        stage_frac = 0.74 if target_stage == 2 else 1.00
                        desired_notional = acct.equity * max_g * stage_frac
                        cur_notional = abs(pos.market_value)
                        # Respect venue buying power cushion
                        max_add_bp = max(0.0, acct.buying_power * 0.94)
                        add_notional = min(desired_notional - cur_notional, max_add_bp)
                        if add_notional >= acct.equity * 0.12:
                            orders = self.broker.submit_chunked_buy(sym, add_notional, acct.equity, q.price)
                            if orders:
                                self.state.pyramid_stage = target_stage
                                self.state.last_reason = f"pyr{target_stage}_{sym}"
                                self.state_store.save(self.state)
                                self.log(
                                    f"[PYR{target_stage}] Added ${add_notional:,.0f} to {sym} @ ~${q.price:.2f} "
                                    f"(day_ret={day_ret*100:+.2f}%, chunks={len(orders)})"
                                )
                                return f"PYR{target_stage}({sym})"

            return (
                f"HOLD({self.state.active_symbol or next(iter(positions.keys()))} "
                f"stage={self.state.pyramid_stage} ret={day_ret*100:+.2f}% pk={peak_ret*100:+.2f}% T-{mins_to_close:.0f}m)"
            )

        # ------------------------------------------------------------------
        # PRIORITY 3: Flat state — check compliance safety net & new entries
        # ------------------------------------------------------------------
        self._run_final_day_compliance_if_needed(day_str, mins_to_close, acct, positions, quotes)

        if self.state.day_status != "ACTIVE":
            return f"{self.state.day_status}(ret={day_ret*100:+.2f}%, T-{mins_to_close:.0f}m)"

        if not self.mode.allow_new_entries:
            return f"CASH_LOCK({self.mode.name}, ret={day_ret*100:+.2f}%)"

        if self.state.entries_today >= 1:
            return f"DONE_TODAY(ret={day_ret*100:+.2f}%, T-{mins_to_close:.0f}m)"

        # Unified 60-min post-open institutional wait (10:30 ET) on BOTH full days & half-days:
        # Strictly avoids 09:30-10:15 ET stop-runs & 10:00 ET macro release whipsaws.
        min_open_wait = self.desk_profile.min_open_wait
        if mins_since_open < min_open_wait:
            return f"OBSERVE_OPEN({mins_since_open:.0f}/{min_open_wait:.0f}m, quotes={len(quotes)})"

        # Safely merge exact exchange 5m bars from CNBC once right when entry window opens (never wipes live bars!)
        day_compact = day_str.replace("-", "")
        if self.state.resynced_post_open_day != day_compact:
            core_syms = [
                "SPY", "QQQ", "SMH", "NVDA", "MU", "SNDK", "AMD",
                "SOXL", "SOXS", "NVDL", "NVD", "MUU", "MUZ", "SNXX", "SNDQ", "AMDL", "DAMD",
                "TQQQ", "SQQQ", "SPXL", "SPXS",
            ]
            loaded = self.feed.bootstrap_day(day_compact, core_syms, reset=False)
            self.state.resynced_post_open_day = day_compact
            self.state_store.save(self.state)
            self.log(f"[FEED] Post-open 5m bar safe-merge: {loaded} bars for {day_compact}")
            quotes = self.feed.fetch_snapshot(now_utc)

        if mins_to_close < 50.0:
            return f"LATE_NO_NEW_ENTRY(T-{mins_to_close:.0f}m)"

        pick = self.select_best_entry(quotes, mins_since_open=mins_since_open, mins_to_close=mins_to_close)
        if pick is None:
            if self.state.pending_entry_ticks > 0:
                self.state.pending_entry_symbol = ""
                self.state.pending_entry_ticks = 0
                self.state_store.save(self.state)
            return f"SCAN_FLAT(quotes={len(quotes)}, T-{mins_to_close:.0f}m)"

        etf_sym, pair, score, reason = pick
        # V7 2-tick live persistence confirmation: prevents single-tick intrabar wick snipes
        if self.state.pending_entry_symbol == etf_sym:
            self.state.pending_entry_ticks += 1
        else:
            self.state.pending_entry_symbol = etf_sym
            self.state.pending_entry_ticks = 1
        if self.state.pending_entry_ticks < ENTRY_CONFIRM_TICKS:
            self.state_store.save(self.state)
            self.log(f"[CONFIRM {self.state.pending_entry_ticks}/{ENTRY_CONFIRM_TICKS}] Candidate {etf_sym} | {reason}")
            return f"CONFIRM({etf_sym}, {self.state.pending_entry_ticks}/{ENTRY_CONFIRM_TICKS})"

        q = quotes[etf_sym]
        t1_gross = min(pair.t1_gross * self.mode.t1_scale, self.mode.max_gross_cap, MAX_GROSS_EQUITY_MULT)
        target_notional = min(acct.equity * t1_gross, acct.buying_power * 0.94)
        if target_notional < 500.0:
            return "SKIP_LOW_BP"

        orders = self.broker.submit_chunked_buy(etf_sym, target_notional, acct.equity, q.price)
        if orders:
            self.state.entries_today += 1
            self.state.active_symbol = etf_sym
            self.state.entry_ts = now_ts
            self.state.pyramid_stage = 1
            self.state.partial_banked = False
            self.state.pending_entry_symbol = ""
            self.state.pending_entry_ticks = 0
            self.state.last_reason = f"open_{etf_sym}"
            self.state_store.save(self.state)
            self.log(
                f"[ENTRY] BUY {etf_sym} T1 notional=${target_notional:,.0f} ({t1_gross:.2f}x) @ ~${q.price:.2f} "
                f"chunks={len(orders)} | {reason}"
            )
            return f"ENTERED({etf_sym}, {t1_gross:.2f}x)"

        return f"ENTRY_FAILED({etf_sym})"
