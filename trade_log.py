"""Append-only CSV audit trail for the trading side (step 4).

Every order event - constructed, risk_blocked, approved, approval_declined,
armed, arm_declined, filled, partial_fill, rejected, unfilled, error, and
later the exit monitor's events - lands here as one row, so there is a
complete record of what the tool did and why.
"""

import csv
import os
from datetime import datetime

FIELDS = ["timestamp", "symbol", "event", "legs", "quantity", "price", "reason"]


def log_event(path, symbol, event, legs="", quantity="", price="", reason=""):
    """Append one event row, creating the file with a header on first use."""
    is_new = not os.path.exists(path) or os.path.getsize(path) == 0
    with open(path, "a", newline="") as f:
        writer = csv.writer(f)
        if is_new:
            writer.writerow(FIELDS)
        writer.writerow([
            datetime.now().isoformat(timespec="seconds"),
            symbol, event, legs, quantity, price, reason,
        ])
