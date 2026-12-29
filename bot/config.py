"""Configuration, verified instrument catalog, MPPM math, and leaderboard mode profiles."""

from __future__ import annotations

from dataclasses import dataclass
import math
import re

COMPETITION_SLUG = "predicted-stocks-week-01"
COMPETITION_FROM_ISO = "2026-12-23T04:13:00Z"
COMPETITION_TO_ISO = "2026-12-30T22:13:00Z"
RF_DAILY = 0.00016984127

BROWSER_USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

COMMIT8_RE = re.compile(r"^[0-9a-f]{8}$")
TAGGED_ORDER_RE = re.compile(r"^mf1\.[0-9a-f]{8}\.[0-9]+$")

# Hard execution & risk guardrails (enforced by pre-flight assertions at startup)
MAX_ORDER_EQUITY_FRAC = 0.21       # Strictly <= 0.22 (25% venue size_cap margin; minimizes IP rate-limit slices)
MAX_GROSS_EQUITY_MULT = 1.92       # Strictly <= 1.95 (2.0x buying power safety buffer)
USE_INTEGER_QTY_FOR_BUYS = True    # Always send integer share qty (guarantees 2.0x marginability)
FLATTEN_MINUTES_BEFORE_CLOSE = 6.0 # Start flatten at T-6m -> 100% USD cash by T-5m
MIN_HOLD_SECONDS = 900             # 15 min minimum hold (except hard stop / lock / pre-close)
POLL_INTERVAL_SECONDS = 30         # 30s live tick for timely stop & pyramid execution
LEADERBOARD_REFRESH_SECONDS = 300  # Refresh live race standings every 5 minutes
PRICE_DIVERGENCE_MAX = 0.015       # Max 1.5% tolerance between TradingView & CNBC feeds
MIN_DOLLAR_VOLUME_USD = 20_000_000 # Reject illiquid symbols below $20M traded value

# V7 anti-dead-cat-bounce, macro regime alignment, and wick-rejection guards
IDX_DAY_CHG_GUARD = 0.0025         # Block BULL when SPY & QQQ both < -0.25% vs prev close (sym. BEAR)
UNDERLYING_DAY_CHG_GUARD = 0.0150  # Block BULL when underlying < -1.5% on day (sym. BEAR)
FRESH_HIGH_PROXIMITY = 0.993       # Candidate ETF must be within 0.7% of prior session high
ENTRY_CONFIRM_TICKS = 2            # Require 2 consecutive live ticks (~45s) to block wick snipes

# Fallback NYSE regular session schedule (UTC), overridden live by GET /v1/clock
FALLBACK_SESSIONS_UTC: dict[str, tuple[str, str]] = {
    "2026-12-24": ("14:30:00", "18:00:00"),  # Christmas Eve early close (13:00 ET)
    "2026-12-28": ("14:30:00", "21:00:00"),
    "2026-12-29": ("14:30:00", "21:00:00"),
    "2026-12-30": ("14:30:00", "21:00:00"),
}

# Banned illiquid small-caps & unverified/absent tickers (hard assertion enforced)
BANNED_SYMBOLS: frozenset[str] = frozenset({
    "COHR", "IREN", "CRWV", "NBIS", "ANT", "RKLB", "LITE", "MP",
    "NVDD", "NVDS", "TSLS", "TSLT", "CONL", "PLTU", "AMDD", "FNGD", "BERZ", "MSTX", "SSG", "ERX",
})


# Verified whole-share-only symbols on predicted.gg (fallback defaults before /v1/instruments load)
WHOLE_SHARE_SYMBOLS: frozenset[str] = frozenset({
    "MUZ", "SNDQ", "DAMD", "MSTU", "AVS", "MUD",
})


@dataclass(frozen=True)
class LeveragedPair:
    bull: str
    bear: str
    underlying: str
    leverage: float
    t1_gross: float       # Volatility-matched initial tranche so ETF has >=2.4%-3.2% stop room
    max_gross: float      # Max pyramided gross on house money
    liq_weight: float     # Liquidity & spread quality score weight
    defensive_ok: bool    # Eligible during DEFEND_PODIUM mode
    tier: int = 1         # 1 = primary high-beta semi/memory core; 2 = macro index fallback/defensive
    whole_shares_only: frozenset[str] = frozenset()


# Tier 1: Proven 2.0x-marginable high-beta semiconductor/memory core (NVDL excluded from V8 primary due to 1.0x cash cap)
# Tier 2: Broad 3x/2x index fallback (post-11:45 ET if Tier 1 flat) and DEFEND_PODIUM defensive gear
EXECUTION_PAIRS: tuple[LeveragedPair, ...] = (
    LeveragedPair("SOXL", "SOXS", "SMH",  3.0, 0.80, 1.92, 1.35, defensive_ok=False, tier=1),
    LeveragedPair("SNXX", "SNDQ", "SNDK", 2.0, 0.65, 1.92, 1.32, defensive_ok=False, tier=1, whole_shares_only=frozenset({"SNDQ"})),
    LeveragedPair("MUU",  "MUZ",  "MU",   2.0, 0.68, 1.85, 1.15, defensive_ok=False, tier=1, whole_shares_only=frozenset({"MUZ"})),
    LeveragedPair("AMDL", "DAMD", "AMD",  2.0, 0.72, 1.80, 1.05, defensive_ok=False, tier=1, whole_shares_only=frozenset({"DAMD"})),
    LeveragedPair("TQQQ", "SQQQ", "QQQ",  3.0, 0.98, 1.90, 1.25, defensive_ok=True,  tier=2),
    LeveragedPair("SPXL", "SPXS", "SPY",  3.0, 1.18, 1.85, 1.00, defensive_ok=True,  tier=2),
    LeveragedPair("QLD",  "QID",  "QQQ",  2.0, 1.00, 1.50, 0.85, defensive_ok=True,  tier=2),
    LeveragedPair("SSO",  "SDS",  "SPY",  2.0, 1.10, 1.50, 0.80, defensive_ok=True,  tier=2),
)

# Verified 2.0x-marginable high-beta symbols (proven >1.80x live equity weight on predicted.gg)
PROVEN_2X_MARGIN_SYMBOLS: frozenset[str] = frozenset({
    "SOXL", "SOXS", "SNXX", "SNDQ", "TQQQ", "SQQQ", "SPXL", "SPXS", "KOLD", "BOIL",
})


@dataclass(frozen=True)
class DeskProfile:
    name: str
    kind: str                          # "signal" or "session_bracket"
    allowed_symbols: tuple[str, ...]   # Whitelisted tradeable ETFs for this desk
    target_gross: float = 1.92
    daily_stop: float = 0.0185         # For signal desks; catastrophe guard for bracket desks
    hard_lock: float = 0.28
    min_open_wait: float = 60.0        # Minutes after regular open before entry
    idx_chg_guard: float = 0.0025
    u_chg_guard: float = 0.0150
    vw_ext_max: float = 0.060
    fresh_high_prox: float = 0.993
    flatten_before_close_min: float = FLATTEN_MINUTES_BEFORE_CLOSE
    day_schedule: tuple[tuple[str, str], ...] = ()  # ((YYYY-MM-DD, SYMBOL), ...) for session_bracket


DEFAULT_DESK_PROFILE = "alpha_semi_2x"

DESK_PROFILES: dict[str, DeskProfile] = {
    "alpha_semi_2x": DeskProfile(
        name="alpha_semi_2x",
        kind="signal",
        allowed_symbols=("SOXL", "SOXS", "SNXX", "SNDQ", "TQQQ", "SQQQ"),
        target_gross=1.92,
        daily_stop=0.0185,
        hard_lock=0.26,
        min_open_wait=60.0,
        idx_chg_guard=0.0025,
        u_chg_guard=0.0150,
        vw_ext_max=0.060,
        fresh_high_prox=0.993,
    ),
    "alpha_vrev_2x": DeskProfile(
        name="alpha_vrev_2x",
        kind="signal",
        allowed_symbols=("SOXL", "SOXS", "SNXX", "SNDQ"),
        target_gross=1.92,
        daily_stop=0.0220,
        hard_lock=0.28,
        min_open_wait=45.0,
        idx_chg_guard=0.0,
        u_chg_guard=0.0,
        vw_ext_max=0.085,
        fresh_high_prox=0.992,
    ),
    "soxl_bb": DeskProfile(
        name="soxl_bb",
        kind="session_bracket",
        allowed_symbols=("SOXL", "SOXS"),
        target_gross=1.92,
        daily_stop=0.18,
        hard_lock=0.28,
        min_open_wait=2.0,
        flatten_before_close_min=14.0,
        day_schedule=(("2026-12-29", "SOXL"), ("2026-12-30", "SOXL")),
    ),
    "soxl_bs": DeskProfile(
        name="soxl_bs",
        kind="session_bracket",
        allowed_symbols=("SOXL", "SOXS"),
        target_gross=1.92,
        daily_stop=0.18,
        hard_lock=0.28,
        min_open_wait=2.0,
        flatten_before_close_min=14.0,
        day_schedule=(("2026-12-29", "SOXL"), ("2026-12-30", "SOXS")),
    ),
    "soxl_sb": DeskProfile(
        name="soxl_sb",
        kind="session_bracket",
        allowed_symbols=("SOXL", "SOXS"),
        target_gross=1.92,
        daily_stop=0.18,
        hard_lock=0.28,
        min_open_wait=2.0,
        flatten_before_close_min=14.0,
        day_schedule=(("2026-12-29", "SOXS"), ("2026-12-30", "SOXL")),
    ),
    "soxl_ss": DeskProfile(
        name="soxl_ss",
        kind="session_bracket",
        allowed_symbols=("SOXL", "SOXS"),
        target_gross=1.92,
        daily_stop=0.18,
        hard_lock=0.28,
        min_open_wait=2.0,
        flatten_before_close_min=14.0,
        day_schedule=(("2026-12-29", "SOXS"), ("2026-12-30", "SOXS")),
    ),
    "snxx_bb": DeskProfile(
        name="snxx_bb",
        kind="session_bracket",
        allowed_symbols=("SNXX", "SNDQ"),
        target_gross=1.92,
        daily_stop=0.22,
        hard_lock=0.32,
        min_open_wait=2.0,
        flatten_before_close_min=10.0,
        day_schedule=(("2026-12-29", "SNXX"), ("2026-12-30", "SNXX")),
    ),
    "snxx_bs": DeskProfile(
        name="snxx_bs",
        kind="session_bracket",
        allowed_symbols=("SNXX", "SNDQ"),
        target_gross=1.92,
        daily_stop=0.22,
        hard_lock=0.32,
        min_open_wait=2.0,
        flatten_before_close_min=10.0,
        day_schedule=(("2026-12-29", "SNXX"), ("2026-12-30", "SNDQ")),
    ),
    "snxx_sb": DeskProfile(
        name="snxx_sb",
        kind="session_bracket",
        allowed_symbols=("SNXX", "SNDQ"),
        target_gross=1.92,
        daily_stop=0.22,
        hard_lock=0.32,
        min_open_wait=2.0,
        flatten_before_close_min=10.0,
        day_schedule=(("2026-12-29", "SNDQ"), ("2026-12-30", "SNXX")),
    ),
    "snxx_ss": DeskProfile(
        name="snxx_ss",
        kind="session_bracket",
        allowed_symbols=("SNXX", "SNDQ"),
        target_gross=1.92,
        daily_stop=0.22,
        hard_lock=0.32,
        min_open_wait=2.0,
        flatten_before_close_min=10.0,
        day_schedule=(("2026-12-29", "SNDQ"), ("2026-12-30", "SNDQ")),
    ),
}

# Full-market monitoring universe (40 symbols >= 25 assertion):
# Captures broad index breadth, semi/memory underlyings, mega-cap flows, and all execution pairs.
BENCHMARK_SYMBOLS: tuple[str, ...] = (
    "SPY", "QQQ", "IWM", "SMH", "SOXX", "XLK", "XLF", "XLE", "GLD", "TLT",
    "NVDA", "MU", "SNDK", "AMD", "TSLA", "AAPL", "MSFT", "META", "AMZN", "GOOGL", "AVGO", "MSTR",
)

LEVERAGED_SYMBOLS: tuple[str, ...] = tuple(
    sym for pair in EXECUTION_PAIRS for sym in (pair.bull, pair.bear)
)

MONITOR_UNIVERSE: tuple[str, ...] = BENCHMARK_SYMBOLS + LEVERAGED_SYMBOLS


@dataclass(frozen=True)
class ModeProfile:
    name: str
    allow_new_entries: bool
    t1_scale: float
    max_gross_cap: float
    daily_stop: float
    be_arm: float
    be_floor: float
    trail_arm: float
    trail_dd: float
    trail_tight_arm: float
    trail_tight_dd: float
    partial_bank_pnl: float
    partial_bank_frac: float
    hard_lock: float
    pyr1_pnl: float
    pyr2_pnl: float
    defensive_pairs_only: bool


MODE_PROFILES: dict[str, ModeProfile] = {
    "SPRINT_PURSUIT": ModeProfile(
        name="SPRINT_PURSUIT",
        allow_new_entries=True,
        t1_scale=1.00,
        max_gross_cap=1.92,
        daily_stop=0.0185,
        be_arm=0.0320,
        be_floor=0.0040,
        trail_arm=0.0800,
        trail_dd=0.0300,
        trail_tight_arm=0.1250,
        trail_tight_dd=0.0220,
        partial_bank_pnl=0.1400,
        partial_bank_frac=0.00,
        hard_lock=0.2200,
        pyr1_pnl=0.0045,
        pyr2_pnl=0.0110,
        defensive_pairs_only=False,
    ),
    "NORMAL_COMPOUND": ModeProfile(
        name="NORMAL_COMPOUND",
        allow_new_entries=True,
        t1_scale=0.92,
        max_gross_cap=1.65,
        daily_stop=0.0170,
        be_arm=0.0280,
        be_floor=0.0040,
        trail_arm=0.0680,
        trail_dd=0.0260,
        trail_tight_arm=0.1050,
        trail_tight_dd=0.0200,
        partial_bank_pnl=0.1000,
        partial_bank_frac=0.25,
        hard_lock=0.1600,
        pyr1_pnl=0.0065,
        pyr2_pnl=0.0150,
        defensive_pairs_only=False,
    ),
    "DEFEND_PODIUM": ModeProfile(
        name="DEFEND_PODIUM",
        allow_new_entries=True,
        t1_scale=0.65,
        max_gross_cap=1.10,
        daily_stop=0.0120,
        be_arm=0.0180,
        be_floor=0.0030,
        trail_arm=0.0350,
        trail_dd=0.0180,
        trail_tight_arm=0.0600,
        trail_tight_dd=0.0150,
        partial_bank_pnl=0.0450,
        partial_bank_frac=0.50,
        hard_lock=0.0750,
        pyr1_pnl=0.0100,
        pyr2_pnl=0.0220,
        defensive_pairs_only=True,
    ),
    "LOCK_CASH_FINISH": ModeProfile(
        name="LOCK_CASH_FINISH",
        allow_new_entries=False,
        t1_scale=0.0,
        max_gross_cap=0.0,
        daily_stop=0.0100,
        be_arm=0.0120,
        be_floor=0.0020,
        trail_arm=0.0250,
        trail_dd=0.0180,
        trail_tight_arm=0.0400,
        trail_tight_dd=0.0150,
        partial_bank_pnl=0.0300,
        partial_bank_frac=0.50,
        hard_lock=0.0500,
        pyr1_pnl=0.0200,
        pyr2_pnl=0.0400,
        defensive_pairs_only=True,
    ),
}


def compute_mppm(daily_returns: list[float], gamma: float = 10.0, rf_daily: float = RF_DAILY) -> float:
    """Compute official annualized MPPM(gamma) over daily NYSE splits (252 trading days/yr)."""
    if not daily_returns:
        return 0.0
    g_sum = 0.0
    for r in daily_returns:
        if 1.0 + r <= 0.0:
            return -100.0
        g_sum += ((1.0 + r) / (1.0 + rf_daily)) ** (1.0 - gamma)
    avg_g = g_sum / len(daily_returns)
    return (252.0 / (1.0 - gamma)) * math.log(avg_g)
