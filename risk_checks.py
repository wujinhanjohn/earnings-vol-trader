"""Pre-trade risk checks for the earnings volatility tool (step 3).

Each check is a small function returning a CheckResult that either passes
or blocks with a clear human-readable reason. run_entry_checks composes
all of them for a constructed (NOT submitted) OrderTicket and returns a
RiskDecision. Every limit comes from trade_config.TradeConfig.

Position sizing is max-loss FIRST: order_builder.position_size is the one
and only primary sizer (quantity = floor(max_loss_per_trade / dollar debit
per spread)). The %-of-equity cap applied in size_position can only ever
CLAMP that quantity DOWN - it never raises it and never sizes on its own.

READ-ONLY: this module never places, modifies, or cancels an order. Any
error, missing value, or NaN input blocks the trade (fail closed).
"""

import math
from dataclasses import dataclass

from calculator_ibkr import _iv_source, _mid_price
from ibkr_client import _valid
from order_builder import OrderRefused, _leg_vega, position_size
from trade_config import DEFAULTS

# secTypes that count as an option position for the concurrency limit
OPTION_SEC_TYPES = ("OPT", "FOP", "BAG")


# ------------------------------------------------------------------ results

@dataclass(frozen=True)
class CheckResult:
    """Outcome of one risk check: pass or block, always with a reason."""
    name: str
    passed: bool
    reason: str

    def __str__(self):
        return f"{'PASS ' if self.passed else 'BLOCK'} {self.name}: {self.reason}"


def _ok(name, reason):
    return CheckResult(name, True, reason)


def _block(name, reason):
    return CheckResult(name, False, reason)


def _bad_number(x):
    """True when a numeric input is unusable (None or NaN)."""
    return x is None or (isinstance(x, float) and math.isnan(x))


# ------------------------------------------------------------------- sizing

def size_position(debit_per_spread, equity, cfg=DEFAULTS):
    """Size one calendar-spread entry, max-loss FIRST.

    Primary sizer (always runs first, never uses equity):
        quantity = floor(max_loss_per_trade / (debit_per_spread x 100))
    A single spread whose debit alone exceeds max_loss_per_trade is
    rejected outright.

    The %-of-equity cap (cfg.max_position_pct) is then applied strictly as
    a CLAMP: it may lower the quantity, never raise it. Invalid equity or
    a cap below one spread's debit blocks (fail closed).

    Returns (quantity, [CheckResult, ...]); quantity is 0 when blocked.
    """
    try:
        qty = position_size(debit_per_spread, cfg)
    except OrderRefused as e:
        return 0, [_block("max_loss_per_trade", str(e))]
    per_spread = debit_per_spread * 100.0
    results = [_ok(
        "max_loss_per_trade",
        f"quantity {qty} = floor(${cfg.max_loss_per_trade:.2f} / "
        f"${per_spread:.2f} per spread); total risk ${per_spread * qty:.2f}",
    )]

    if _bad_number(equity) or equity <= 0:
        results.append(_block(
            "max_position",
            f"invalid account equity {equity!r}; cannot verify the "
            f"{cfg.max_position_pct:.0%} equity cap",
        ))
        return 0, results

    cap_dollars = equity * cfg.max_position_pct
    cap_qty = math.floor(cap_dollars / per_spread)
    if cap_qty < 1:
        results.append(_block(
            "max_position",
            f"{cfg.max_position_pct:.0%} of equity ${equity:,.2f} is "
            f"${cap_dollars:,.2f}, below one spread's debit ${per_spread:.2f}",
        ))
        return 0, results
    if cap_qty < qty:
        results.append(_ok(
            "max_position",
            f"quantity clamped {qty} -> {cap_qty} by the "
            f"{cfg.max_position_pct:.0%} equity cap (${cap_dollars:,.2f})",
        ))
        return cap_qty, results
    results.append(_ok(
        "max_position",
        f"quantity {qty} (${per_spread * qty:,.2f}) within the "
        f"{cfg.max_position_pct:.0%} equity cap (${cap_dollars:,.2f})",
    ))
    return qty, results


# ------------------------------------------------------------- other checks

def open_option_symbols(client):
    """Distinct underlying symbols with a nonzero option position.

    One earnings trade = one symbol's calendar spread, so its two legs
    count as ONE concurrent position. Stock positions are not counted."""
    return sorted({
        p.contract.symbol
        for p in client.open_positions()
        if getattr(p.contract, "secType", "") in OPTION_SEC_TYPES
    })


def check_concurrent_positions(client, symbol, cfg=DEFAULTS):
    """Block when entering `symbol` would exceed max_concurrent_positions,
    or when the symbol already has an open option position (this tool
    never adds to an existing position)."""
    name = "max_concurrent_positions"
    try:
        symbols = open_option_symbols(client)
    except Exception as e:
        return _block(
            name,
            f"could not read open positions ({type(e).__name__}: {e}); "
            "failing closed",
        )
    symbol = symbol.strip().upper()
    if symbol in symbols:
        return _block(
            name,
            f"already an open option position in {symbol}; "
            "refusing to add to an existing position",
        )
    if len(symbols) + 1 > cfg.max_concurrent_positions:
        return _block(
            name,
            f"{len(symbols)} open position(s) ({', '.join(symbols)}); entering "
            f"{symbol} would exceed the limit of {cfg.max_concurrent_positions}",
        )
    return _ok(
        name,
        f"{len(symbols)} open position(s); {symbol} would make "
        f"{len(symbols) + 1} of max {cfg.max_concurrent_positions}",
    )


def check_daily_loss(daily_pnl, cfg=DEFAULTS):
    """Kill switch: block ALL new entries once today's realized loss has
    reached daily_loss_kill_switch. daily_pnl is today's realized P&L in
    dollars (negative = loss); an unavailable value blocks (fail closed)."""
    name = "daily_loss_kill_switch"
    if _bad_number(daily_pnl):
        return _block(name, f"today's P&L is unavailable ({daily_pnl!r}); failing closed")
    if daily_pnl <= -cfg.daily_loss_kill_switch:
        return _block(
            name,
            f"today's loss ${-daily_pnl:,.2f} has reached the "
            f"${cfg.daily_loss_kill_switch:,.2f} kill switch; "
            "all new entries are blocked for the day",
        )
    return _ok(
        name,
        f"today's P&L ${daily_pnl:+,.2f} is inside the "
        f"${cfg.daily_loss_kill_switch:,.2f} kill switch",
    )


def check_leg_data(front_ticker, back_ticker):
    """Stale-data rejection: any missing/None/NaN quote or greek on either
    leg blocks the trade. Uses the same quote/greek fallbacks as the
    builder (_mid_price, _iv_source, _leg_vega)."""
    problems = []
    for leg, tkr in (("front", front_ticker), ("back", back_ticker)):
        if tkr is None:
            problems.append(f"{leg} leg: no market data snapshot")
            continue
        if _mid_price(tkr) is None:
            problems.append(f"{leg} leg: no usable quote (bid/ask and last/close all missing)")
        iv, _ = _iv_source(tkr)
        if iv is None:
            problems.append(f"{leg} leg: implied vol missing or NaN")
        if _leg_vega(tkr) is None:
            problems.append(f"{leg} leg: vega missing or NaN")
    if problems:
        return _block("stale_data", "; ".join(problems))
    return _ok("stale_data", "both legs have a live quote and valid greeks")


# ---------------------------------------------------------------- composite

@dataclass(frozen=True)
class RiskDecision:
    """Aggregate of every pre-trade check for one entry ticket."""
    approved: bool
    quantity: int      # final (possibly clamped) quantity; 0 when blocked
    results: tuple     # every CheckResult, passes and blocks alike

    @property
    def blocks(self):
        return tuple(r for r in self.results if not r.passed)


def run_entry_checks(client, ticket, daily_pnl, cfg=DEFAULTS):
    """Run every pre-trade check for a constructed OrderTicket.

    Read-only: takes fresh leg snapshots and reads account state; never
    places an order. All checks run so every reason gets reported; the
    entry is approved only when every single one passes.

    The returned quantity is the final max-loss-first size after the
    equity clamp - when the clamp lowered it, step 4 must submit that
    quantity, not ticket.quantity.
    """
    results = [
        check_daily_loss(daily_pnl, cfg),
        check_concurrent_positions(client, ticket.symbol, cfg),
    ]

    try:
        tickers = {
            t.contract.conId: t
            for t in client.snapshot_tickers(ticket.front_contract, ticket.back_contract)
        }
        results.append(check_leg_data(
            tickers.get(ticket.front_contract.conId),
            tickers.get(ticket.back_contract.conId),
        ))
    except Exception as e:
        results.append(_block(
            "stale_data",
            f"leg snapshot failed ({type(e).__name__}: {e}); failing closed",
        ))

    try:
        equity = client.account_equity()
    except Exception as e:
        results.append(_block(
            "max_position",
            f"could not read account equity ({type(e).__name__}: {e}); failing closed",
        ))
        equity = None  # size_position also blocks on invalid equity
    qty, sizing_results = size_position(ticket.debit_per_spread, equity, cfg)
    results.extend(sizing_results)

    approved = qty >= 1 and all(r.passed for r in results)
    return RiskDecision(
        approved=approved,
        quantity=qty if approved else 0,
        results=tuple(results),
    )


def format_decision(decision):
    """Human-readable report of every check, for review before approval."""
    head = "RISK CHECKS: " + ("APPROVED" if decision.approved else "BLOCKED")
    if decision.approved:
        head += f" (quantity {decision.quantity})"
    return "\n".join([head] + [f"  {r}" for r in decision.results])
