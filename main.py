"""Offline sandbox entrypoint for predicted-stocks-week-01 (Python 3.13, stdlib only).

Reads and validates /bot/PREDICTED.json and writes byte-identical JSON to /output/PREDICTED.json.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
import sys


def verify_and_copy(src: Path, dst: Path) -> None:
    if not src.is_file():
        raise FileNotFoundError(f"Missing bind receipt file: {src}")
    raw = src.read_bytes()
    if len(raw) == 0 or len(raw) > 16_384:
        raise ValueError(f"Invalid PREDICTED.json size: {len(raw)} bytes")
    doc = json.loads(raw.decode("utf-8"))
    if not isinstance(doc, dict):
        raise ValueError("PREDICTED.json must contain a JSON object")
    for key in ("handle", "order", "receipt"):
        if key not in doc:
            raise ValueError(f"PREDICTED.json missing required field: {key}")
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_bytes(raw)


def main() -> int:
    bot_dir = Path(os.environ.get("MAKEFUN_BOT_DIR", "/bot"))
    output_dir = Path(os.environ.get("MAKEFUN_OUTPUT_DIR", "/output"))
    try:
        verify_and_copy(bot_dir / "PREDICTED.json", output_dir / "PREDICTED.json")
    except Exception as exc:
        print(f"Sandbox export error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
