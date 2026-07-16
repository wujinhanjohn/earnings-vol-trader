"""Persistent open-position state (step 4).

One JSON file holds every position this tool has entered. The entry
pipeline appends a record on fill; the exit monitor (exit_monitor.py)
reads the file to know which positions exist and - via `armed` - which
ones it may close automatically. `armed` is set ONLY at entry time, by
the second typed-ticker confirmation; nothing in this module or in the
monitor may flip it to True afterwards (update_position refuses it).

Writes are atomic (temp file + os.replace) so a crash mid-write can never
corrupt the book the exit monitor depends on.
"""

import json
import os
import tempfile
from dataclasses import asdict, dataclass


@dataclass
class PositionRecord:
    """One entered calendar-spread position, as the exit monitor sees it."""
    symbol: str
    right: str               # "C" or "P"
    strike: float
    front_expiry: str        # ISO date of the SOLD front leg
    back_expiry: str         # ISO date of the BOUGHT back leg
    front_conId: int
    back_conId: int
    quantity: int            # spreads actually filled
    entry_limit: float       # approved limit (net debit) per spread
    avg_fill_price: float    # actual average fill per spread
    order_id: int
    earnings_date: str       # ISO date driving the time exit
    armed: bool              # True = automated exit pre-authorized at entry
    status: str = "open"     # "open" | "closed" (the exit monitor updates it)
    opened_at: str = ""
    legs: str = ""
    # ---- filled in by the exit monitor (defaults keep older files loading)
    closed_at: str = ""
    exit_reason: str = ""    # trigger that closed (or last reduced) the position
    exit_price: float = 0.0  # average exit fill per spread (most recent exit)
    realized_pnl: float = 0.0  # cumulative realized $ on this record


def load_positions(path):
    """All recorded positions; an absent file is an empty book."""
    if not os.path.exists(path):
        return []
    with open(path) as f:
        data = json.load(f)
    return [PositionRecord(**row) for row in data.get("positions", [])]


def save_positions(path, records):
    """Atomically rewrite the whole book."""
    payload = {"positions": [asdict(r) for r in records]}
    directory = os.path.dirname(os.path.abspath(path))
    fd, tmp = tempfile.mkstemp(dir=directory, suffix=".tmp")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(payload, f, indent=2)
        os.replace(tmp, path)
    except Exception:
        if os.path.exists(tmp):
            os.remove(tmp)
        raise


def add_position(path, record):
    """Append one newly filled position and return the updated book."""
    records = load_positions(path)
    records.append(record)
    save_positions(path, records)
    return records


def update_position(path, order_id, **fields):
    """Update one record in place, matched by its entry order_id, and
    return it. Used by the exit monitor to mark a close or reduce the
    open quantity after a partial exit.

    `armed` may NEVER be set True here: arming happens only at entry, by
    the second typed-ticker confirmation (CLAUDE.md rule 3)."""
    if fields.get("armed") is True:
        raise ValueError(
            "a position can only be armed at entry, never afterwards"
        )
    records = load_positions(path)
    for record in records:
        if record.order_id == order_id:
            for key in fields:
                if not hasattr(record, key):
                    raise AttributeError(f"PositionRecord has no field {key!r}")
            for key, value in fields.items():
                setattr(record, key, value)
            save_positions(path, records)
            return record
    raise KeyError(f"no tracked position with order_id {order_id}")
