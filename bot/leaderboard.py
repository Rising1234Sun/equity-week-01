"""Leaderboard and race-clock aware mode selector for MPPM(gamma=10) 5-day competition."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from typing import Any
from urllib.request import Request, urlopen

from bot.config import (
    BROWSER_USER_AGENT,
    COMPETITION_SLUG,
    FALLBACK_SESSIONS_UTC,
    MODE_PROFILES,
    ModeProfile,
    compute_mppm,
)

MAKEFUN_LB_URL = f"https://make.fun/api/competitions/{COMPETITION_SLUG}/leaderboard"


@dataclass
class RaceStandings:
    as_of_utc: str
    top1_mppm: float
    top3_mppm: float
    top4_mppm: float
    top10_mppm: float
    top25_mppm: float
    our_mppm: float
    our_rank: int | None
    our_splits_count: int
    remaining_trading_days: int
    mode_name: str
    reason: str


def count_remaining_sessions(now_utc: datetime) -> int:
    """Return number of regular NYSE sessions remaining (including today if before close)."""
    today_iso = now_utc.strftime("%Y-%m-%d")
    now_hms = now_utc.strftime("%H:%M:%S")
    rem = 0
    for day_str, (_, close_hms) in sorted(FALLBACK_SESSIONS_UTC.items()):
        if day_str > today_iso:
            rem += 1
        elif day_str == today_iso and now_hms < close_hms:
            rem += 1
    return rem


def fetch_makefun_leaderboard(timeout: int = 15) -> list[dict[str, Any]]:
    req = Request(
        MAKEFUN_LB_URL,
        headers={"User-Agent": BROWSER_USER_AGENT, "Accept": "application/json"},
        method="GET",
    )
    with urlopen(req, timeout=timeout) as resp:
        doc = json.loads(resp.read().decode("utf-8"))
    entries = doc.get("entries")
    return entries if isinstance(entries, list) else []


def select_mode(
    our_mppm: float,
    our_rank: int | None,
    top1_mppm: float,
    top3_mppm: float,
    top4_mppm: float,
    top10_mppm: float,
    remaining_days: int,
    window_fills: int,
    tagged_share: float,
) -> tuple[str, str]:
    """Game-theoretic state machine guarded against lagged dev leaderboards.

    Never lets a stale dev leaderboard trick us into premature defense or low-upside lock:
    requires absolute championship MPPM floors alongside live rank before stepping down.
    """
    compliant = window_fills >= 10 and tagged_share >= 0.85

    # Final trading day & holding a genuinely dominant top-3 podium spot above stealth-field floor
    if remaining_days <= 1 and compliant and our_rank is not None and our_rank <= 3:
        cushion = our_mppm - top4_mppm
        if our_mppm >= 13.0 and cushion >= max(2.0, abs(top4_mppm) * 0.20):
            return ("LOCK_CASH_FINISH", f"Day5 podium lock (rank=#{our_rank}, mppm={our_mppm:.2f}, cushion={cushion:+.2f})")

    # Holding Top 3 on Day 4-5 with strong absolute MPPM -> protect gamma=10 against single-day reversal
    if our_rank is not None and our_rank <= 3 and our_mppm >= 10.0:
        if remaining_days <= 2:
            return ("DEFEND_PODIUM", f"Protect podium (rank=#{our_rank}, mppm={our_mppm:.2f}, rem={remaining_days}d)")
        return ("NORMAL_COMPOUND", f"Top-3 mid-race compound (rank=#{our_rank}, mppm={our_mppm:.2f})")

    # Inside Top 10 with solid positive MPPM & close to Top 3 -> disciplined high-beta compounding
    if our_rank is not None and our_rank <= 10 and our_mppm >= max(7.5, top3_mppm * 0.78):
        return ("NORMAL_COMPOUND", f"Close to podium (rank=#{our_rank}, gap_to_#3={top3_mppm - our_mppm:+.2f})")

    # Default / pursuing podium -> full volatility-matched 3x pyramid ladder (capped by -1.85% stop)
    gap = top3_mppm - our_mppm
    return (
        "SPRINT_PURSUIT",
        f"Pursuing top-3 (our={our_mppm:.2f}, #3={top3_mppm:.2f}, gap={gap:+.2f}, rem={remaining_days}d)",
    )


def evaluate_standings(
    our_handle: str,
    window_snapshot: dict[str, Any] | None,
    now_utc: datetime | None = None,
) -> tuple[ModeProfile, RaceStandings]:
    now = now_utc or datetime.now(timezone.utc)
    rem_days = count_remaining_sessions(now)

    # Extract our live splits & gates from predicted.gg window
    our_mppm = 0.0
    our_splits_cnt = 0
    win_fills = 0
    tagged_share = 1.0
    if isinstance(window_snapshot, dict):
        splits = window_snapshot.get("splits") or []
        our_splits_cnt = len(splits)
        rets = [float(s.get("return") or 0.0) for s in splits]
        if rets:
            our_mppm = compute_mppm(rets, gamma=10.0)
        else:
            summary = window_snapshot.get("summary") or {}
            our_mppm = float(summary.get("mppm_gamma10") or 0.0)
        gates = window_snapshot.get("gates") or {}
        win_fills = int(gates.get("window_fills") or 0)
        acc = int(gates.get("orders_accepted") or 0)
        tag = int(gates.get("tagged_orders") or 0)
        tagged_share = (tag / acc) if acc > 0 else 1.0

    top1, top3, top4, top10, top25 = 25.0, 15.0, 12.0, 8.0, 4.0
    our_rank: int | None = None

    try:
        entries = fetch_makefun_leaderboard()
        valid_scores: list[float] = []
        for idx, e in enumerate(entries):
            vals = e.get("values") or {}
            if int(vals.get("valid") or 0) != 1:
                continue
            sc = float(vals.get("mppm_gamma10") or 0.0)
            valid_scores.append(sc)
            link = str(e.get("entry_link_url") or "")
            if link.endswith(f"/{our_handle}"):
                our_rank = int(e.get("rank") or (idx + 1))
        valid_scores.sort(reverse=True)
        if valid_scores:
            top1 = valid_scores[0]
            top3 = valid_scores[min(2, len(valid_scores) - 1)]
            top4 = valid_scores[min(3, len(valid_scores) - 1)]
            top10 = valid_scores[min(9, len(valid_scores) - 1)]
            top25 = valid_scores[min(24, len(valid_scores) - 1)]
            if our_rank is None and our_splits_cnt > 0:
                our_rank = 1 + sum(1 for x in valid_scores if x > our_mppm)
    except Exception:
        pass

    mode_name, reason = select_mode(
        our_mppm=our_mppm,
        our_rank=our_rank,
        top1_mppm=top1,
        top3_mppm=top3,
        top4_mppm=top4,
        top10_mppm=top10,
        remaining_days=rem_days,
        window_fills=win_fills,
        tagged_share=tagged_share,
    )
    standings = RaceStandings(
        as_of_utc=now.isoformat(),
        top1_mppm=top1,
        top3_mppm=top3,
        top4_mppm=top4,
        top10_mppm=top10,
        top25_mppm=top25,
        our_mppm=our_mppm,
        our_rank=our_rank,
        our_splits_count=our_splits_cnt,
        remaining_trading_days=rem_days,
        mode_name=mode_name,
        reason=reason,
    )
    return MODE_PROFILES[mode_name], standings
