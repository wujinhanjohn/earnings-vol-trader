"""ENTRY pipeline for the earnings volatility tool (step 4).

One flow per ticker:

    screen -> build ticket -> risk checks
      -> any block: print every reason, NO order
      -> all pass:  print the full ticket + risk summary
                    typed APPROVAL (user types the ticker)     [gate 1]
                    full exit rules displayed from trade_config
                    typed ARMING  (user types the ticker again) [gate 2]
                    submit the combo to PAPER IBKR
                    persist the position + log every event to CSV

Safety properties (CLAUDE.md rules 2-5):
- No order that OPENS a position is ever placed without the user typing
  the ticker at gate 1. There is no flag, mode, env var, or config that
  skips it; input_fn is parameterized ONLY so tests can play the human.
- Declining gate 2 does NOT cancel the entry: the position is entered
  UNARMED and every later exit for it stays gated behind a typed ticker.
  Only a position armed at gate 2 may be closed automatically.
- Paper only: IBKRClient re-checks the port whitelist at placement.
- Fail closed: any screen failure, construction refusal, risk block, or
  submission error means no order (or a pulled order) plus a clear
  printed and logged reason. Nothing is retried silently.
"""

import argparse
import math
from dataclasses import dataclass
from datetime import date, datetime

from ib_async import LimitOrder

from calculator_ibkr import compute_recommendation
from ibkr_client import IBKRClient
from order_builder import OrderRefused, build_entry_ticket, format_ticket
from position_store import PositionRecord, add_position
from risk_checks import format_decision, run_entry_checks
from trade_config import DEFAULTS
from trade_log import log_event

DEAD_STATUSES = {"Cancelled", "ApiCancelled", "Inactive"}


# ------------------------------------------------------------------ results

@dataclass
class EntryResult:
    """Outcome of one paper submission attempt."""
    status: str              # filled | partial | rejected | unfilled | error
    filled_quantity: int = 0
    avg_fill_price: float = 0.0
    reason: str = ""
    trade: object = None


@dataclass
class EntryOutcome:
    """Outcome of the whole pipeline for one ticker."""
    stage: str               # screen | construct | risk | approval | done
    entered: bool = False    # True when at least one spread filled
    armed: bool = False      # what the user chose at gate 2
    status: str = ""         # EntryResult.status when submission ran
    quantity: int = 0        # spreads filled
    avg_fill_price: float = 0.0
    reason: str = ""
    record: object = None    # the persisted PositionRecord, if any


# ------------------------------------------------------------- typed gates

def _typed_confirmation(symbol, prompt, input_fn, print_fn):
    """THE gate: returns True only when the user types the ticker symbol
    (case-insensitive). EOF/interrupt/anything else declines - fail closed."""
    try:
        typed = input_fn(prompt)
    except (EOFError, KeyboardInterrupt):
        print_fn("(input aborted - treating as declined)")
        return False
    return typed.strip().upper() == symbol.strip().upper()


def format_exit_rules(ticket, earnings_date, cfg=DEFAULTS):
    """The full exit rules that will govern THIS position, straight from
    trade_config values. Must be shown before the arming confirmation."""
    target = ticket.limit_price * (1 + cfg.profit_target_pct)
    stop = ticket.limit_price * (1 - cfg.stop_loss_pct)
    return "\n".join([
        "-" * 74,
        f"EXIT RULES for {ticket.symbol} (current values from trade_config.py):",
        f"  time exit       first regular market open after earnings ({earnings_date})"
        f" + {cfg.settle_delay_min} min settle delay",
        f"  profit target   close at combo mid >= entry debit +{cfg.profit_target_pct:.0%}"
        f"  ({ticket.limit_price:.2f} -> {target:.2f})",
        f"  stop loss       close at combo mid <= entry debit -{cfg.stop_loss_pct:.0%}"
        f"  ({ticket.limit_price:.2f} -> {stop:.2f})",
        f"  guard           force an exit when the SOLD front leg is <= "
        f"{cfg.guard_front_dte} day(s) to expiry",
        f"  order type      LIMIT priced off the live combo mid, "
        f"slippage allowance ${cfg.exit_slippage:.2f}",
        "  scope           an armed exit may only CLOSE/REDUCE this exact position",
        "                  on the PAPER account - never open or add exposure - and",
        "                  every action is logged with its trigger reason",
        "  if UNARMED      the monitor only alerts and prepares the unwind ticket;",
        "                  submitting it requires this ticker typed again",
        "-" * 74,
    ])


# --------------------------------------------------------------- submission

def _trade_reason(trade):
    """Last broker log message on a trade, if any."""
    entries = getattr(trade, "log", None) or []
    messages = [e.message for e in entries if getattr(e, "message", "")]
    return messages[-1] if messages else ""


def _terminal_result(trade):
    """EntryResult when the trade reached a terminal state, else None."""
    st = trade.orderStatus
    if st.status == "Filled":
        return EntryResult(
            "filled", int(st.filled), float(st.avgFillPrice), trade=trade
        )
    if st.status in DEAD_STATUSES:
        filled = int(st.filled or 0)
        reason = _trade_reason(trade) or f"order {st.status}"
        if filled > 0:
            return EntryResult(
                "partial", filled, float(st.avgFillPrice), reason=reason, trade=trade
            )
        return EntryResult("rejected", reason=reason, trade=trade)
    return None


def submit_entry(client, ticket, quantity, cfg=DEFAULTS, print_fn=print):
    """Submit the approved combo to the PAPER account and wait for a fill.

    Called ONLY after gate 1. Submits `quantity` (the post-clamp
    RiskDecision quantity, which may be below ticket.quantity) at the
    ticket's limit debit, then polls order status. On timeout the order
    is cancelled - an entry is never left resting unattended. Fail
    closed: any exception is reported with whatever fill state is known,
    and nothing is retried automatically."""
    order = LimitOrder("BUY", quantity, ticket.limit_price)
    order.tif = "DAY"
    try:
        trade = client.place_order(ticket.contract, order)
    except Exception as e:
        return EntryResult(
            "error", reason=f"submission failed ({type(e).__name__}: {e})"
        )

    polls = max(1, math.ceil(cfg.entry_fill_timeout_sec / cfg.entry_poll_interval_sec))
    try:
        for _ in range(polls):
            result = _terminal_result(trade)
            if result:
                return result
            client.sleep(cfg.entry_poll_interval_sec)
        result = _terminal_result(trade)
        if result:
            return result

        print_fn(
            f"  no fill within {cfg.entry_fill_timeout_sec:.0f}s; "
            "cancelling the remainder (never left resting unattended)"
        )
        client.cancel_order(trade.order)
        client.sleep(cfg.entry_poll_interval_sec)
        st = trade.orderStatus
        filled = int(st.filled or 0)
        if filled > 0:
            return EntryResult(
                "partial", filled, float(st.avgFillPrice),
                reason="fill timeout; remainder cancelled", trade=trade,
            )
        return EntryResult(
            "unfilled", reason="fill timeout; order cancelled", trade=trade
        )
    except Exception as e:
        st = getattr(trade, "orderStatus", None)
        filled = int(getattr(st, "filled", 0) or 0)
        avg = float(getattr(st, "avgFillPrice", 0.0) or 0.0)
        return EntryResult(
            "error", filled, avg,
            reason=(
                f"{type(e).__name__}: {e} - connection/order state is uncertain; "
                "VERIFY THE ORDER IN TWS BEFORE DOING ANYTHING ELSE"
            ),
            trade=trade,
        )


# ----------------------------------------------------------------- pipeline

def run_entry(client, symbol, cfg=DEFAULTS, daily_pnl=None, earnings_date=None,
              input_fn=input, print_fn=print):
    """The full entry flow for one ticker. See the module docstring.

    daily_pnl: today's account P&L in dollars; fetched from the broker
    when None is passed (and a fetch failure blocks - fail closed).
    earnings_date: drives the time exit; defaults to the front expiry."""
    symbol = symbol.strip().upper()

    def log(event, **kw):
        log_event(cfg.trade_log_csv, symbol, event, **kw)

    # 1. screen (read-only)
    res = compute_recommendation(symbol, ib=client)
    if not isinstance(res, dict):
        print_fn(str(res))
        log("screen_failed", reason=str(res))
        return EntryOutcome(stage="screen", reason=str(res))
    print_fn(
        f"{symbol} screen -> {res['rating']} "
        f"(spot {res['spot']}, expected move {res['expected_move']})"
    )
    if res["rating"] != "Recommended":
        reason = f"screen rating is {res['rating']}, not Recommended"
        print_fn(f"  no entry: {reason}")
        log("screen_failed", reason=reason)
        return EntryOutcome(stage="screen", reason=reason)

    # 2. construct (dry-run; never submits)
    try:
        ticket = build_entry_ticket(client, symbol, cfg)
    except OrderRefused as e:
        print_fn(f"ORDER REFUSED for {symbol}: {e}")
        log("refused", reason=str(e))
        return EntryOutcome(stage="construct", reason=str(e))
    log("constructed", legs=ticket.legs, quantity=ticket.quantity,
        price=ticket.debit_per_spread)

    # 3. risk checks (read-only) - ANY block means no order
    if daily_pnl is None:
        daily_pnl = client.daily_pnl()  # None on failure -> the check blocks
    decision = run_entry_checks(client, ticket, daily_pnl, cfg)
    if not decision.approved:
        print_fn(f"NO ORDER for {symbol} - risk checks blocked the entry:")
        print_fn(format_decision(decision))
        log("risk_blocked", legs=ticket.legs, quantity=0,
            reason="; ".join(b.reason for b in decision.blocks))
        return EntryOutcome(
            stage="risk", reason="; ".join(b.reason for b in decision.blocks)
        )

    # 4. full ticket + risk summary, with the POST-CLAMP quantity explicit
    quantity = decision.quantity
    print_fn(format_ticket(ticket))
    if quantity != ticket.quantity:
        print_fn(
            f"NOTE: the risk checks clamped the quantity {ticket.quantity} -> "
            f"{quantity}; {quantity} spread(s) will be submitted."
        )
    print_fn(format_decision(decision))

    # 5. gate 1: typed APPROVAL to enter
    print_fn("")
    print_fn(f"ENTRY APPROVAL - this order OPENS a new position in {symbol}.")
    approved = _typed_confirmation(
        symbol,
        f"Type {symbol} to APPROVE this entry (anything else cancels): ",
        input_fn, print_fn,
    )
    if not approved:
        print_fn(f"Entry NOT approved; no order placed for {symbol}.")
        log("approval_declined", legs=ticket.legs, quantity=quantity)
        return EntryOutcome(stage="approval", reason="entry approval declined")
    log("approved", legs=ticket.legs, quantity=quantity, price=ticket.limit_price)

    # 6. gate 2: full exit rules, then typed ARMING (declining does NOT
    #    cancel the entry - the position just stays gated)
    earnings = earnings_date or ticket.front_expiry
    if earnings_date is None:
        print_fn(
            f"  (no earnings date given; assuming the front expiration "
            f"{earnings} - pass --earnings to override)"
        )
    print_fn(format_exit_rules(ticket, earnings, cfg))
    armed = _typed_confirmation(
        symbol,
        f"Type {symbol} AGAIN to ARM automated exit under the rules above "
        "(anything else leaves it UNARMED; the entry still proceeds): ",
        input_fn, print_fn,
    )
    if armed:
        print_fn(f"Automated exit ARMED for {symbol}.")
        log("armed", legs=ticket.legs, quantity=quantity,
            reason="automated exit pre-authorized at entry")
    else:
        print_fn(
            f"{symbol} stays UNARMED: entering anyway, but every exit will "
            "require this ticker typed again."
        )
        log("arm_declined", legs=ticket.legs, quantity=quantity,
            reason="position entered UNARMED; exits stay gated")

    # 7. submit to PAPER
    print_fn(f"Submitting {quantity} spread(s) to paper IBKR...")
    result = submit_entry(client, ticket, quantity, cfg, print_fn)

    # 8. persist + log the outcome
    record = None
    if result.filled_quantity > 0:
        record = PositionRecord(
            symbol=symbol,
            right=ticket.right,
            strike=ticket.strike,
            front_expiry=ticket.front_expiry.isoformat(),
            back_expiry=ticket.back_expiry.isoformat(),
            front_conId=ticket.front_contract.conId,
            back_conId=ticket.back_contract.conId,
            quantity=result.filled_quantity,
            entry_limit=ticket.limit_price,
            avg_fill_price=result.avg_fill_price,
            order_id=getattr(getattr(result.trade, "order", None), "orderId", 0) or 0,
            earnings_date=earnings.isoformat(),
            armed=armed,
            status="open",
            opened_at=datetime.now().isoformat(timespec="seconds"),
            legs=ticket.legs,
        )
        add_position(cfg.positions_file, record)

    event = {
        "filled": "filled", "partial": "partial_fill", "rejected": "rejected",
        "unfilled": "unfilled", "error": "error",
    }[result.status]
    log(event, legs=ticket.legs,
        quantity=result.filled_quantity or quantity,
        price=result.avg_fill_price or ticket.limit_price,
        reason=result.reason)

    flag = "ARMED" if armed else "UNARMED"
    if result.status == "filled":
        print_fn(
            f"FILLED: {result.filled_quantity} spread(s) at avg "
            f"{result.avg_fill_price:.2f} (paper). Position recorded ({flag})."
        )
    elif result.status == "partial":
        print_fn(
            f"PARTIAL FILL: {result.filled_quantity} of {quantity} spread(s) at "
            f"avg {result.avg_fill_price:.2f}; remainder cancelled. "
            f"Position recorded ({flag})."
        )
    elif result.status == "rejected":
        print_fn(f"REJECTED by broker: {result.reason}. No position recorded.")
    elif result.status == "unfilled":
        print_fn(f"NOT FILLED: {result.reason}. No position recorded.")
    else:
        print_fn(f"ERROR during submission: {result.reason}")
        if result.filled_quantity > 0:
            print_fn(
                "  fills seen before the error WERE recorded; verify in TWS "
                "that the book matches."
            )

    return EntryOutcome(
        stage="done",
        entered=result.filled_quantity > 0,
        armed=armed,
        status=result.status,
        quantity=result.filled_quantity,
        avg_fill_price=result.avg_fill_price,
        reason=result.reason,
        record=record,
    )


# ---------------------------------------------------------------------- CLI

def main(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "ENTRY pipeline (PAPER ONLY): screen -> risk checks -> typed "
            "approval -> exit rules + typed arming -> paper submission. "
            "Every entry requires the ticker typed by a human."
        )
    )
    parser.add_argument("symbols", nargs="+", help="ticker(s) to run the flow for")
    parser.add_argument("--host", default=None)
    parser.add_argument(
        "--port", type=int, default=None,
        help="paper ports only (7497 TWS / 4002 Gateway)",
    )
    parser.add_argument("--data-type", type=int, choices=[1, 3, 4], default=None)
    parser.add_argument(
        "--earnings", default=None,
        help="earnings date YYYY-MM-DD applied to every symbol given "
             "(default: each ticket's front expiration)",
    )
    args = parser.parse_args(argv)
    earnings = date.fromisoformat(args.earnings) if args.earnings else None

    try:
        # readonly=False so the post-approval submission can route; nothing
        # is placed before the typed gates. Paper ports only, as always.
        client = IBKRClient(
            host=args.host, port=args.port, data_type=args.data_type,
            readonly=False,
        ).connect()
    except Exception as e:
        print(f"Could not connect: {e}")
        return 1
    try:
        for sym in args.symbols:
            print()
            run_entry(client, sym, earnings_date=earnings)
    finally:
        client.disconnect()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
