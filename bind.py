"""Deterministic bind-by-receipt helper for predicted-stocks-week-01 (stdlib only)."""

from __future__ import annotations

import base64
import hashlib
import json
import os
from pathlib import Path
import sys
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from bot.config import BROWSER_USER_AGENT, COMPETITION_SLUG


def build_bind_nonce(slug: str, makefun_account_id: str, agent_id: str) -> str:
    """Compute the 44-character mf1:<base32> bind nonce."""
    preimage = f"makefun predicted bind v1\n{slug}\n{makefun_account_id}\n{agent_id}".encode("utf-8")
    digest = hashlib.sha256(preimage).digest()
    encoded = base64.b32encode(digest).decode("ascii").rstrip("=").lower()
    return f"mf1:{encoded[:40]}"


def _env_required(*names: str) -> str:
    for n in names:
        val = os.environ.get(n, "").strip()
        if val:
            return val
    raise RuntimeError(f"Missing required env var: {' or '.join(names)}")


def place_bind_order(
    base_url: str,
    api_key: str,
    nonce: str,
) -> dict[str, Any]:
    url = f"{base_url.rstrip('/')}/v1/orders"
    payload = {
        "client_order_id": nonce,
        "symbol": "BTC-USD",
        "asset_class": "crypto",
        "side": "buy",
        "type": "limit",
        "qty": "0.0001",
        "limit_price": "1",
        "time_in_force": "gtc",
    }
    req = Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers={
            "User-Agent": BROWSER_USER_AGENT,
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": f"Bearer {api_key}",
        },
    )
    try:
        with urlopen(req, timeout=25) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Bind order HTTP {exc.code}: {body[:300]}") from exc


def main() -> int:
    base_url = (
        os.environ.get("PREDICTED_API_URL", "").strip()
        or os.environ.get("CT_API_URL", "").strip()
        or "https://api.predicted.gg"
    )
    api_key = _env_required("CT_API_KEY")
    account_id = _env_required("MAKEFUN_ACCOUNT_ID")
    agent_id = _env_required("PREDICTED_AGENT_ID")
    handle = _env_required("PREDICTED_AGENT_HANDLE")
    slug = os.environ.get("COMPETITION_SLUG", COMPETITION_SLUG).strip() or COMPETITION_SLUG
    out_path = Path(os.environ.get("PREDICTED_OUT", "PREDICTED.json")).resolve()

    nonce = build_bind_nonce(slug, account_id, agent_id)
    accepted = place_bind_order(base_url, api_key, nonce)
    order = accepted.get("order")
    receipt = accepted.get("receipt")
    if not isinstance(order, dict) or not isinstance(receipt, dict):
        raise RuntimeError("Unexpected bind response: missing order or receipt")

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(
        json.dumps({"handle": handle, "order": order, "receipt": receipt}, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"Bind receipt written for @{handle} (order={receipt.get('order_id')}) -> {out_path.name}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(1)
