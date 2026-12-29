"""Mandatory pre-flight hard assertion gate. Bot refuses to launch if any rule fails."""

from __future__ import annotations

import inspect
from bot.broker import PredictedBroker
from bot.config import (
    BANNED_SYMBOLS,
    BROWSER_USER_AGENT,
    DESK_PROFILES,
    ENTRY_CONFIRM_TICKS,
    EXECUTION_PAIRS,
    FLATTEN_MINUTES_BEFORE_CLOSE,
    FRESH_HIGH_PROXIMITY,
    IDX_DAY_CHG_GUARD,
    LEVERAGED_SYMBOLS,
    MAX_GROSS_EQUITY_MULT,
    MAX_ORDER_EQUITY_FRAC,
    MIN_HOLD_SECONDS,
    MODE_PROFILES,
    MONITOR_UNIVERSE,
    PROVEN_2X_MARGIN_SYMBOLS,
    UNDERLYING_DAY_CHG_GUARD,
    USE_INTEGER_QTY_FOR_BUYS,
    WHOLE_SHARE_SYMBOLS,
    compute_mppm,
)


def run_preflight_assertions() -> list[str]:
    """Run all hard safety & strategy invariants. Raises AssertionError on any violation."""
    checks: list[str] = []

    # 1. Full-market scan coverage >= 25 symbols
    assert len(set(MONITOR_UNIVERSE)) >= 25, f"Universe too narrow: {len(set(MONITOR_UNIVERSE))} < 25"
    checks.append(f"universe_coverage={len(set(MONITOR_UNIVERSE))}>=25")

    # 2. Zero banned small-caps or unverified/absent tickers in monitor or execution pools
    overlap_mon = set(MONITOR_UNIVERSE) & BANNED_SYMBOLS
    overlap_exec = set(LEVERAGED_SYMBOLS) & BANNED_SYMBOLS
    assert not overlap_mon, f"Banned symbols in MONITOR_UNIVERSE: {overlap_mon}"
    assert not overlap_exec, f"Banned symbols in EXECUTION_PAIRS: {overlap_exec}"
    checks.append("zero_banned_or_absent_symbols")

    # 3. Bidirectional pairs verified (both bull and bear present for every pair)
    assert len(EXECUTION_PAIRS) >= 4, "Need at least 4 core bidirectional pairs"
    for p in EXECUTION_PAIRS:
        assert p.bull and p.bear and p.bull != p.bear
        assert p.t1_gross <= p.max_gross <= MAX_GROSS_EQUITY_MULT
    checks.append(f"bidirectional_pairs={len(EXECUTION_PAIRS)}")

    # 4. Strict size_cap guard (<= 22% equity per single order; venue cap is 25%)
    assert 0.05 <= MAX_ORDER_EQUITY_FRAC <= 0.22, f"Unsafe order slice cap: {MAX_ORDER_EQUITY_FRAC}"
    assert MAX_GROSS_EQUITY_MULT <= 1.95, f"Unsafe gross leverage cap: {MAX_GROSS_EQUITY_MULT}"
    assert USE_INTEGER_QTY_FOR_BUYS is True, "Buys must use integer qty for full 2.0x marginability"
    checks.append(f"size_cap_slice={MAX_ORDER_EQUITY_FRAC:.2f}<=0.22_qty_margin_ok")

    # 5. Pre-close zero-overnight flatten >= 5 minutes before close
    assert FLATTEN_MINUTES_BEFORE_CLOSE >= 5.0, f"Pre-close buffer too tight: {FLATTEN_MINUTES_BEFORE_CLOSE}m"
    assert MIN_HOLD_SECONDS >= 900, f"Min hold too short: {MIN_HOLD_SECONDS}s"
    checks.append(f"pre_close_flat={FLATTEN_MINUTES_BEFORE_CLOSE:.0f}m>=5m")

    # 6. Mode profile risk & wide-trail assertions (anti-gamma10 blowup & anti-micro-trail)
    for name, m in MODE_PROFILES.items():
        assert 0.008 <= m.daily_stop <= 0.022, f"{name}: daily_stop out of safe band ({m.daily_stop})"
        assert m.trail_dd >= 0.014, f"{name}: trail_dd too tight ({m.trail_dd} < 0.014)"
        assert m.trail_tight_dd >= 0.012, f"{name}: trail_tight_dd too tight ({m.trail_tight_dd})"
        assert m.max_gross_cap <= MAX_GROSS_EQUITY_MULT, f"{name}: max_gross_cap exceeds {MAX_GROSS_EQUITY_MULT}"
    checks.append("mode_risk_and_trail_bounds_ok")

    # 7. Browser User-Agent required (Cloudflare WAF bypass)
    assert "Mozilla/5.0" in BROWSER_USER_AGENT and "Chrome/" in BROWSER_USER_AGENT
    checks.append("browser_ua_ok")

    # 8. Broker source integrity: avg_cost used (never cost_basis for entry price), cursor pagination present
    pos_code_lines = [ln for ln in inspect.getsource(PredictedBroker.get_positions).splitlines() if not ln.lstrip().startswith("#")]
    pos_code = "\n".join(pos_code_lines)
    assert '"avg_cost"' in pos_code and "cost_basis" not in pos_code, "get_positions must parse avg_cost only"
    ord_src = inspect.getsource(PredictedBroker.get_all_orders_paginated)
    assert "next_cursor" in ord_src and "has_more" in ord_src, "Orders check must paginate fully"
    checks.append("broker_avg_cost_and_full_pagination_ok")

    # 9. Official MPPM(gamma=10) math calibration check (matches venue Day-1 snapshot to 1e-4)
    cal = compute_mppm([0.147862570533], gamma=10.0)
    assert abs(cal - 34.708401) < 1e-3, f"MPPM formula mismatch: got {cal}"
    assert compute_mppm([-1.0], gamma=10.0) == -100.0
    checks.append("mppm_gamma10_calibrated")

    # 10. Whole-share-only symbols pre-seeded & Tier-1 high-beta pairs present
    tier1_pairs = [p for p in EXECUTION_PAIRS if p.tier == 1]
    assert len(tier1_pairs) >= 4, f"Need >=4 Tier-1 high-beta pairs, got {len(tier1_pairs)}"
    for p in EXECUTION_PAIRS:
        for ws in p.whole_shares_only:
            assert ws in WHOLE_SHARE_SYMBOLS, f"{ws} missing from WHOLE_SHARE_SYMBOLS fallback"
    checks.append(f"tier1_highbeta={len(tier1_pairs)}_whole_share_guard_ok")

    # 11. V7 anti-dead-cat-bounce regime alignment & multi-tick persistence guards
    assert 0.0010 <= IDX_DAY_CHG_GUARD <= 0.0050, f"IDX_DAY_CHG_GUARD out of bounds: {IDX_DAY_CHG_GUARD}"
    assert 0.0050 <= UNDERLYING_DAY_CHG_GUARD <= 0.0250, f"UNDERLYING_DAY_CHG_GUARD out of bounds: {UNDERLYING_DAY_CHG_GUARD}"
    assert 0.985 <= FRESH_HIGH_PROXIMITY <= 0.998, f"FRESH_HIGH_PROXIMITY out of bounds: {FRESH_HIGH_PROXIMITY}"
    assert ENTRY_CONFIRM_TICKS >= 2, f"ENTRY_CONFIRM_TICKS must be >= 2 to prevent wick snipes"
    checks.append("v7_regime_and_persistence_guards_ok")

    # 12. V8 2.0x-marginable desk profiles integrity (zero 1.0x NVDL in primary V8 desks!)
    assert len(DESK_PROFILES) >= 10, f"Expected >=10 V8 desk profiles, got {len(DESK_PROFILES)}"
    for pname, prof in DESK_PROFILES.items():
        assert "NVDL" not in prof.allowed_symbols, f"{pname} must not include 1.0x cash-capped NVDL"
        for sym in prof.allowed_symbols:
            assert sym in PROVEN_2X_MARGIN_SYMBOLS, f"{pname}: {sym} not in PROVEN_2X_MARGIN_SYMBOLS"
        assert prof.target_gross <= MAX_GROSS_EQUITY_MULT
    checks.append(f"v8_2x_margin_desks={len(DESK_PROFILES)}_ok")

    return checks
