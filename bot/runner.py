"""Live daemon entrypoint for predicted-stocks-week-01 (Python 3.13, stdlib only)."""

from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
import signal
import sys
import time

from bot.broker import PredictedBroker
from bot.config import COMMIT8_RE, MONITOR_UNIVERSE, POLL_INTERVAL_SECONDS
from bot.engine import StateStore, TradingEngine
from bot.feeds import DualMarketFeed
from bot.preflight import run_preflight_assertions

_STOP_REQUESTED = False


def _handle_signal(signum: int, _frame: object) -> None:
    global _STOP_REQUESTED
    _STOP_REQUESTED = True
    ts = datetime.now(timezone.utc).isoformat()
    print(f"[{ts}] [SIGNAL] Received signal {signum}; shutting down cleanly after current cycle.", flush=True)


def _required_env(*names: str) -> str:
    for n in names:
        val = os.environ.get(n, "").strip()
        if val:
            return val
    raise RuntimeError(f"Missing required environment variable: {' or '.join(names)}")


def _log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{ts}] {msg}", flush=True)


def main() -> int:
    # Mandatory pre-flight hard assertion gate — refuses to start if ANY check fails!
    checks = run_preflight_assertions()
    _log(f"[PREFLIGHT] PASS ({len(checks)} checks): {', '.join(checks)}")

    base_url = (
        os.environ.get("PREDICTED_API_URL", "").strip()
        or os.environ.get("CT_API_URL", "").strip()
        or "https://api.predicted.gg"
    )
    api_key = _required_env("CT_API_KEY")
    handle = _required_env("PREDICTED_AGENT_HANDLE")
    commit8 = _required_env("RACE_COMMIT8").lower()
    if not COMMIT8_RE.match(commit8):
        raise RuntimeError("RACE_COMMIT8 must be exactly 8 lowercase hex characters")

    poll_sec = max(15, int(os.environ.get("POLL_INTERVAL_SEC", str(POLL_INTERVAL_SECONDS))))
    state_path = Path(os.environ.get("BOT_STATE_PATH", ".bot_state.json")).resolve()
    run_once = os.environ.get("ONCE", "") == "1"

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    store = StateStore(state_path)
    feed = DualMarketFeed(MONITOR_UNIVERSE)

    # Wire sequence allocation & order ledger callbacks through engine
    engine_holder: list[TradingEngine] = []

    def alloc_seq() -> int:
        return engine_holder[0].allocate_seq()

    def on_acc(order: dict) -> None:
        engine_holder[0].record_accepted_order(order)

    broker = PredictedBroker(
        base_url=base_url,
        api_key=api_key,
        handle=handle,
        commit8=commit8,
        seq_allocator=alloc_seq,
        on_order_accepted=on_acc,
    )
    engine = TradingEngine(broker=broker, feed=feed, state_store=store, log_fn=_log)
    engine_holder.append(engine)
    engine.sync_seq_floor()

    _log(
        f"[START] Live desk online handle=@{handle} commit8={commit8} "
        f"universe={len(MONITOR_UNIVERSE)} poll={poll_sec}s state={state_path}"
    )

    last_closed_log = 0.0
    while not _STOP_REQUESTED:
        try:
            status = engine.step()
            now_m = time.monotonic()
            if status.startswith("CLOSED("):
                if now_m - last_closed_log >= 900.0 or run_once:
                    _log(f"[TICK] {status}")
                    last_closed_log = now_m
            else:
                _log(f"[TICK] {status}")
        except Exception as exc:
            _log(f"[ERROR] Cycle failed: {exc}")

        if run_once or _STOP_REQUESTED:
            break

        # Sleep in short increments to respond promptly to SIGTERM
        sleep_target = poll_sec
        if "CLOSED(" in locals().get("status", ""):
            sleep_target = min(60, max(poll_sec, 45))
        for _ in range(sleep_target):
            if _STOP_REQUESTED:
                break
            time.sleep(1)

    _log("[STOP] Live desk exited cleanly.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
