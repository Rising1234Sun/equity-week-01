"""Unified low-overhead multi-desk live runner for the V8 2.0x-margin fleet.

Shares a single /v1/clock and 40-symbol DualMarketFeed poll per 30s tick across all desks,
while strictly isolating each desk's API key, commit8 order-tag namespace, profile, and state file.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import signal
import sys
import threading
import time
import traceback

from bot.broker import PredictedBroker
from bot.config import MONITOR_UNIVERSE, POLL_INTERVAL_SECONDS
from bot.engine import StateStore, TradingEngine
from bot.feeds import DualMarketFeed
from bot.preflight import run_preflight_assertions

_STOP = False
_LOG_LOCK = threading.Lock()


def _on_signal(signum: int, _frame: object) -> None:
    global _STOP
    _STOP = True


def _ts() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _log(msg: str) -> None:
    with _LOG_LOCK:
        print(f"[{_ts()}] {msg}", flush=True)


def main() -> int:
    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    checks = run_preflight_assertions()
    _log(f"[PREFLIGHT] PASS ({len(checks)} checks): {', '.join(checks)}")

    manifest_path = Path(os.environ.get("FLEET_MANIFEST", ".fleet_manifest.json"))
    state_dir = Path(os.environ.get("FLEET_STATE_DIR", ".fleet_states"))
    state_dir.mkdir(parents=True, exist_ok=True)
    poll_sec = int(os.environ.get("POLL_INTERVAL_SEC", str(POLL_INTERVAL_SECONDS)))
    base_url = os.environ.get("PREDICTED_API_URL", "https://api.predicted.gg").strip()

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    desks_cfg = manifest.get("desks") or []
    if not desks_cfg:
        raise RuntimeError("Empty fleet manifest")

    shared_feed = DualMarketFeed(MONITOR_UNIVERSE)
    engines: list[tuple[str, TradingEngine]] = []

    for d in desks_cfg:
        desk_id = str(d["desk_id"])
        handle = str(d["handle"])
        api_key = str(d["api_key"])
        commit8 = str(d["commit8"])
        profile = str(d["profile"])
        store = StateStore(state_dir / f"{desk_id}.json")
        holder: dict[str, TradingEngine] = {}

        def _make_alloc(h: dict[str, TradingEngine]):
            return lambda: h["eng"].allocate_seq()

        def _make_rec(h: dict[str, TradingEngine]):
            return lambda o: h["eng"].record_accepted_order(o)

        broker = PredictedBroker(
            base_url=base_url,
            api_key=api_key,
            handle=handle,
            commit8=commit8,
            seq_allocator=_make_alloc(holder),
            on_order_accepted=_make_rec(holder),
        )
        eng = TradingEngine(
            broker=broker,
            feed=shared_feed,
            state_store=store,
            log_fn=lambda m, did=desk_id: _log(f"[{did}] {m}"),
            desk_profile_name=profile,
        )
        holder["eng"] = eng
        eng.sync_seq_floor()
        engines.append((desk_id, eng))

    _log(f"[FLEET_START] {len(engines)} V8 desks online (poll={poll_sec}s, universe={len(MONITOR_UNIVERSE)})")

    last_hb = 0.0
    bootstrapped_day = ""
    resynced_1015_day = ""
    resynced_1030_day = ""

    with ThreadPoolExecutor(max_workers=max(1, len(engines))) as pool:
        while not _STOP:
            t0 = time.monotonic()
            try:
                clk = engines[0][1].broker.get_clock()
                now_utc = clk.server_time
                if clk.session != "regular" or not clk.takes_market_orders:
                    if time.monotonic() - last_hb >= 900.0:
                        _log(f"[FLEET_CLOSED] session={clk.session} next_open={clk.next_open} desks={len(engines)}")
                        last_hb = time.monotonic()
                    sleep_for = 120.0
                    if clk.next_open:
                        sec_to_open = (clk.next_open - now_utc).total_seconds()
                        if 0 < sec_to_open <= 600:
                            sleep_for = min(15.0, max(3.0, sec_to_open / 4.0))
                    _sleep_interruptible(sleep_for)
                    continue

                day_compact = now_utc.strftime("%Y%m%d")
                core_syms = [
                    "SPY", "QQQ", "SMH", "NVDA", "MU", "SNDK", "AMD",
                    "SOXL", "SOXS", "SNXX", "SNDQ", "MUU", "MUZ", "AMDL", "DAMD",
                    "TQQQ", "SQQQ", "SPXL", "SPXS",
                ]
                if bootstrapped_day != day_compact:
                    n_bars = shared_feed.bootstrap_day(day_compact, core_syms, reset=True)
                    bootstrapped_day = day_compact
                    for _, eng in engines:
                        eng.state.bootstrapped_day = day_compact
                        eng.state_store.save(eng.state)
                    _log(f"[FLEET_FEED] Bootstrapped {n_bars} shared 5m bars for {day_compact}")

                # Safe merge at 10:15 ET (15:15 UTC) for 45m desk and 10:30 ET (15:30 UTC) for 60m desk
                now_mins = now_utc.hour * 60 + now_utc.minute
                if resynced_1015_day != day_compact and now_mins >= 15 * 60 + 15:
                    n_bars = shared_feed.bootstrap_day(day_compact, core_syms, reset=False)
                    resynced_1015_day = day_compact
                    for _, eng in engines:
                        eng.state.resynced_post_open_day = day_compact
                        eng.state_store.save(eng.state)
                    _log(f"[FLEET_FEED] 10:15 ET safe-merge {n_bars} shared 5m bars for {day_compact}")

                if resynced_1030_day != day_compact and now_mins >= 15 * 60 + 30:
                    n_bars = shared_feed.bootstrap_day(day_compact, core_syms, reset=False)
                    resynced_1030_day = day_compact
                    _log(f"[FLEET_FEED] 10:30 ET safe-merge {n_bars} shared 5m bars for {day_compact}")

                shared_quotes = shared_feed.fetch_snapshot(now_utc)
                order_idx = {did: i for i, (did, _) in enumerate(engines)}
                results: list[tuple[int, str]] = []

                def _run_desk(did: str, eng: TradingEngine) -> str:
                    try:
                        return f"{did}:{eng.step(shared_clock=clk, shared_quotes=shared_quotes)}"
                    except Exception as exc:
                        _log(f"[{did}] [ERROR] step failed: {exc}")
                        return f"{did}:ERR"

                futs = {pool.submit(_run_desk, did, eng): did for did, eng in engines}
                for fut in as_completed(futs):
                    did = futs[fut]
                    results.append((order_idx[did], fut.result()))
                results.sort(key=lambda x: x[0])

                _log("[FLEET_TICK] " + " | ".join(s for _, s in results))
                elapsed = time.monotonic() - t0
                _sleep_interruptible(max(5.0, poll_sec - elapsed))
            except Exception as exc:
                _log(f"[FLEET_ERROR] cycle failed: {exc}\n{traceback.format_exc(limit=2).strip()}")
                _sleep_interruptible(20.0)

    _log("[FLEET_STOP] V8 fleet runner exiting cleanly.")
    return 0


def _sleep_interruptible(seconds: float) -> None:
    end = time.monotonic() + max(0.0, seconds)
    while not _STOP and time.monotonic() < end:
        time.sleep(min(1.0, end - time.monotonic()))


if __name__ == "__main__":
    raise SystemExit(main())
