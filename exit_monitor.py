"""EXIT monitor / position management for the earnings volatility tool (step 5).

Watches every position recorded in positions.json and unwinds each one -
BUY back the SOLD front leg, SELL the BOUGHT back leg, as ONE combo - when
the FIRST of these triggers fires:

  time (primary)   the first regular-session open AFTER the position's
                   earnings date, plus cfg.settle_delay_min minutes of
                   settle delay (never act in the open's first minutes)
  profit target    combo mid >= entry debit * (1 + cfg.profit_target_pct)
  stop loss        combo mid <= entry debit * (1 - cfg.stop_loss_pct)
  guard            the SOLD front leg is ITM with <= cfg.guard_front_dte
                   day(s) to expiry, OR the legs' QUOTES come back
                   stale/None/NaN - close immediately. Missing greeks
                   (IV/vega) are ADVISORY only - printed and logged, never
                   a trigger: no exit decision consumes them, and greeks
                   absence is a routine quote-independent IBKR transient

ARMED vs UNARMED (CLAUDE.md rule 3)
-----------------------------------
Only a position whose `armed` flag was set by the second typed-ticker
confirmation AT ENTRY is ever closed automatically. An UNARMED position
gets the exact same trigger evaluation, but the monitor only prints/logs
an alert with the prepared unwind and WAITS for the ticker to be typed;
anything else leaves it open (and the alert repeats while the trigger
holds). A position not present in positions.json is never touched at all.

Exit orders
-----------
Always LIMIT, priced off the CURRENT combo mid (valued from API quote
snapshots, never a GUI) minus cfg.exit_slippage, and submitted through
IBKRClient.place_order - the tool's single gated order surface, which
re-checks the paper-port whitelist at the moment of submission. The order
is polled to cfg.exit_fill_timeout_sec, then the remainder is cancelled,
exactly like the entry flow; a partial fill reduces the stored quantity so
only the remaining spreads are retried on a later cycle and nothing is
ever double-exited. assert_reduce_only() refuses, in code, any order that
is not exactly "SELL the recorded combo, ratio 1/1, quantity <= what is
still open" - an exit can only ever CLOSE or REDUCE the tracked position.

Fail closed
-----------
Any evaluation error, unusable combo mid, or book mismatch means NO order
this cycle (logged as monitor_error / exit_blocked) and the position is
retried on the next cycle. The one deliberate asymmetry: the stale-data
GUARD is itself a close trigger (data you cannot trust near an event is a
reason to leave), but even then the exit still needs a priceable combo
mid - with no usable quote at all the monitor alerts instead of
submitting, because a blind market order is never allowed.

Loop vs resting orders (reliance)
---------------------------------
This monitor is a persistent in-process LOOP polling every
cfg.monitor_poll_interval_sec seconds; it does NOT park resting orders
with IBKR. Rationale: the profit/stop levels apply to the COMBO mid and
the time trigger is a clock event - mapping those onto native resting
order types for a BAG would leave standing orders at the broker that
could fire outside these rules while nobody is watching. The trade-off is
that the monitor must be RUNNING to fire, which is handled by the STARTUP
RECONCILE: the first cycle treats any position whose time-exit moment
passed while the monitor was down as due NOW (armed -> closed
immediately, unarmed -> alerted) rather than skipping it.

Regular sessions are approximated as Mon-Fri at cfg.market_open_hour /
cfg.market_open_minute on the machine's local clock (run the tool in the
exchange's timezone); exchange holidays are not modeled - on a holiday
the exit order simply rests unfilled, is cancelled at the poll timeout,
and is retried on the next cycle/session.

Every trigger, alert, submission, fill, block, and realized P&L lands in
the same trade_log.csv audit trail as the entry pipeline.
"""

import argparse
import math
from dataclasses import dataclass
from datetime import date, datetime, time as dtime, timedelta

from ib_async import ComboLeg, Contract, LimitOrder, Option, Stock

from calculator_ibkr import _iv_source, _mid_price
from ibkr_client import IBKRClient, _valid
from order_builder import _leg_vega
from position_store import load_positions, update_position
from trade_config import DEFAULTS
from trade_entry import _terminal_result, _typed_confirmation
from trade_log import log_event


class ExitRefused(Exception):
    """Raised (fail closed) whenever an exit order may not be submitted."""


# ------------------------------------------------------------------ results

@dataclass
class ExitTrigger:
    """One fired exit rule for one position."""
    kind: str          # time | profit_target | stop_loss | guard_itm | guard_stale
    reason: str        # human-readable; logged with every action it causes
    combo_mid: float   # current combo mid, or None when unpriceable


@dataclass
class ExitResult:
    """Outcome of acting (or refusing to act) on one trigger."""
    status: str        # closed | partial | rejected | unfilled | error | blocked | declined
    filled_quantity: int = 0
    avg_exit_price: float = 0.0
    realized_pnl: float = 0.0
    reason: str = ""


@dataclass
class ExitTicket:
    """One constructed (NOT yet submitted) unwind order."""
    record: object     # the PositionRecord being closed
    combo_mid: float
    limit_price: float
    quantity: int
    contract: object   # the BAG combo, legs identical to entry
    order: object      # SELL LimitOrder: selling the entry combo = closing


# ------------------------------------------------------------ time trigger

def first_regular_open_after(earnings_date, cfg=DEFAULTS):
    """First regular-session open strictly AFTER the earnings date.

    Weekends are skipped; exchange holidays are NOT modeled (see module
    docstring) - firing on a holiday is harmless because the limit order
    just times out unfilled and the trigger re-fires next session."""
    day = earnings_date + timedelta(days=1)
    while day.weekday() >= 5:  # 5=Sat, 6=Sun
        day += timedelta(days=1)
    return datetime.combine(
        day, dtime(cfg.market_open_hour, cfg.market_open_minute)
    )


def time_exit_due_at(record, cfg=DEFAULTS):
    """The moment the time exit becomes due: first regular open after the
    position's earnings date + the configured settle delay."""
    earnings = date.fromisoformat(record.earnings_date)
    return first_regular_open_after(earnings, cfg) + timedelta(
        minutes=cfg.settle_delay_min
    )


# -------------------------------------------------------------- valuation

def leg_contracts(record):
    """The two legs, pinned to the exact conIds captured at entry, so
    quotes (and therefore exits) can only ever reference that position."""
    def leg(expiry_iso, con_id):
        opt = Option(
            record.symbol,
            date.fromisoformat(expiry_iso).strftime("%Y%m%d"),
            record.strike, record.right, "SMART",
        )
        opt.conId = con_id
        return opt
    return (
        leg(record.front_expiry, record.front_conId),
        leg(record.back_expiry, record.back_conId),
    )


def combo_quote(client, record):
    """(combo mid, pricing problems, greeks problems) for one position,
    valued strictly from API snapshots of the two recorded legs (never a
    GUI). combo mid = back mid - front mid (the net debit the spread is
    worth); it is None unless BOTH leg mids are usable AND fresh.

    The two problem lists are deliberately separate because they have
    different consequences (see evaluate_position):

    PRICING problems - missing snapshot, unpriceable mid, or a bid/ask
    pair that did not arrive in THIS window (client.quote_age; carried-in
    or last-only data is never used to price an exit). These gate the
    exit: guard_stale fires, and with no priceable mid the close blocks.

    GREEKS problems - IV or vega missing/NaN. ADVISORY only: no exit
    decision consumes IV or vega (pricing, profit/stop, and the
    reduce-only ticket need only the combo mid), and measured IBKR
    behaviour shows greeks absence is a routine, quote-independent
    transient of the computation farm - not a reason to force-close a
    position mid-thesis.

    require='iv+quote' holds the streaming window open until each leg has
    greeks and a bid/ask pair (greeks-only readiness would break on the
    first check with zero event-loop time, so fresh ticks could never
    arrive on reused cached Tickers); on a greeks straggle the window
    simply runs to the timeout and returns with whatever arrived."""
    front, back = leg_contracts(record)
    try:
        tickers = {
            t.contract.conId: t
            for t in client.snapshot_tickers(front, back, require="iv+quote")
        }
    except Exception as e:
        return None, [f"leg snapshot failed ({type(e).__name__}: {e})"], []

    pricing_problems, greeks_problems, mids = [], [], {}
    for name, leg in (("front", front), ("back", back)):
        tkr = tickers.get(leg.conId)
        if tkr is None:
            pricing_problems.append(f"{name} leg: no market data snapshot")
            continue
        mid = _mid_price(tkr)
        if mid is None:
            pricing_problems.append(f"{name} leg: no usable quote")
        elif client.quote_age(leg.conId) is None:
            pricing_problems.append(
                f"{name} leg: quote did not arrive in this snapshot window "
                "(carried-in/last-only data is never used to price an exit)"
            )
        else:
            mids[name] = mid
        iv, _ = _iv_source(tkr)
        if iv is None:
            greeks_problems.append(f"{name} leg: implied vol missing or NaN")
        if _leg_vega(tkr) is None:
            greeks_problems.append(f"{name} leg: vega missing or NaN")

    combo_mid = round(mids["back"] - mids["front"], 2) if len(mids) == 2 else None
    return combo_mid, pricing_problems, greeks_problems


def _entry_basis(record):
    """Cost basis per spread: the actual average fill, falling back to the
    approved entry limit for records without a usable fill price."""
    return record.avg_fill_price if _valid(record.avg_fill_price) else record.entry_limit


def front_leg_guard(client, record, today, cfg=DEFAULTS):
    """ITM-near-expiry guard for the SOLD front leg: a reason string when
    the guard fires, else None. An unreadable spot this close to expiry is
    itself a guard condition (stale data near the event -> leave)."""
    front_exp = date.fromisoformat(record.front_expiry)
    dte = (front_exp - today).days
    if dte > cfg.guard_front_dte:
        return None
    try:
        stock = Stock(record.symbol, "SMART", "USD")
        client.qualify(stock)
        spot = client.spot_price(stock)
    except Exception as e:
        return (
            f"guard: cannot read spot for {record.symbol} with the SOLD front "
            f"leg {dte} day(s) to expiry ({type(e).__name__}: {e})"
        )
    itm = spot > record.strike if record.right == "C" else spot < record.strike
    if itm:
        return (
            f"guard: SOLD front leg {record.front_expiry} "
            f"{record.strike:g}{record.right} is ITM (spot {spot:.2f}) with "
            f"{dte} day(s) to expiry"
        )
    return None


# ---------------------------------------------------------------- triggers

def evaluate_position(client, record, now, cfg=DEFAULTS, startup=False,
                      print_fn=print):
    """The first trigger that fires for one OPEN position, else None.

    Evaluation order: time -> stale guard (PRICING problems only) ->
    profit target -> stop -> ITM guard. Time needs no market data, so a
    dead feed can never mask the primary exit; the stale guard runs
    before profit/stop because those cannot be trusted on stale QUOTES.
    Greeks problems (missing IV/vega) never trigger and never
    short-circuit - profit/stop stay reachable on any fresh-mid cycle -
    but each occurrence is printed and logged as an advisory so a
    persistent greeks outage stays visible."""
    combo_mid, pricing_problems, greeks_problems = combo_quote(client, record)

    if greeks_problems:
        note = "greeks advisory (never a trigger): " + "; ".join(greeks_problems)
        print_fn(f"NOTE {record.symbol} #{record.order_id}: {note}")
        log_event(cfg.trade_log_csv, record.symbol, "greeks_advisory",
                  legs=record.legs, reason=note)

    due = time_exit_due_at(record, cfg)
    if now >= due:
        reason = (
            f"time exit: first regular open after earnings "
            f"{record.earnings_date} + {cfg.settle_delay_min} min settle "
            f"delay (due {due:%Y-%m-%d %H:%M})"
        )
        if startup and (now - due).total_seconds() > cfg.monitor_poll_interval_sec:
            reason += ("; due time passed while the monitor was down - "
                       "reconciled at startup")
        return ExitTrigger("time", reason, combo_mid)

    if pricing_problems:
        return ExitTrigger(
            "guard_stale",
            "guard: stale/unusable market data: " + "; ".join(pricing_problems),
            combo_mid,
        )

    entry = _entry_basis(record)
    target = round(entry * (1 + cfg.profit_target_pct), 2)
    stop = round(entry * (1 - cfg.stop_loss_pct), 2)
    if combo_mid >= target:
        return ExitTrigger(
            "profit_target",
            f"profit target: combo mid {combo_mid:.2f} >= {target:.2f} "
            f"(entry {entry:.2f} +{cfg.profit_target_pct:.0%})",
            combo_mid,
        )
    if combo_mid <= stop:
        return ExitTrigger(
            "stop_loss",
            f"stop loss: combo mid {combo_mid:.2f} <= {stop:.2f} "
            f"(entry {entry:.2f} -{cfg.stop_loss_pct:.0%})",
            combo_mid,
        )

    guard = front_leg_guard(client, record, now.date(), cfg)
    if guard:
        return ExitTrigger("guard_itm", guard, combo_mid)
    return None


# ------------------------------------------------------------ unwind ticket

def assert_reduce_only(record, contract, order):
    """Refuse, in code, any 'exit' that could do anything but close or
    reduce the tracked position (CLAUDE.md rule 3). SELLING the entry
    combo - whose legs are SELL front / BUY back - buys back the short
    front leg and sells the long back leg; every other shape is refused."""
    if getattr(record, "status", "") != "open":
        raise ExitRefused(
            f"position {record.symbol} #{record.order_id} is not open "
            f"(status {record.status!r}); nothing may be exited twice"
        )
    if getattr(order, "action", "") != "SELL":
        raise ExitRefused(
            f"an exit must SELL the entry combo; action "
            f"{getattr(order, 'action', None)!r} could open or add exposure"
        )
    if getattr(order, "orderType", "") != "LMT":
        raise ExitRefused(
            f"exit orders must be LIMIT, got {getattr(order, 'orderType', None)!r}"
        )
    quantity = int(getattr(order, "totalQuantity", 0) or 0)
    if not 1 <= quantity <= record.quantity:
        raise ExitRefused(
            f"exit quantity {quantity} is outside 1..{record.quantity}; an "
            "exit may only close or reduce the open spreads"
        )
    legs = list(getattr(contract, "comboLegs", None) or [])
    shape = [
        (getattr(l, "conId", None), getattr(l, "action", None),
         getattr(l, "ratio", None))
        for l in legs
    ]
    expected = [(record.front_conId, "SELL", 1), (record.back_conId, "BUY", 1)]
    if shape != expected:
        raise ExitRefused(
            f"combo legs {shape} do not exactly match the tracked position "
            f"{expected}; refusing to touch anything but the recorded legs"
        )


def build_exit_ticket(record, combo_mid, cfg=DEFAULTS):
    """Construct the unwind for everything still open on one record:
    SELL the entry combo (= BUY back the SOLD front leg, SELL the BOUGHT
    back leg), LIMIT at combo mid - cfg.exit_slippage. Fail closed on any
    unpriceable mid - a market order is never an option."""
    if not _valid(combo_mid):
        raise ExitRefused(
            f"no usable combo mid ({combo_mid}); an exit limit cannot be "
            "priced and market orders are never allowed"
        )
    quantity = int(record.quantity)
    limit = max(round(combo_mid - cfg.exit_slippage, 2), 0.01)

    bag = Contract(symbol=record.symbol, secType="BAG", currency="USD",
                   exchange="SMART")
    bag.comboLegs = [
        ComboLeg(conId=record.front_conId, ratio=1, action="SELL", exchange="SMART"),
        ComboLeg(conId=record.back_conId, ratio=1, action="BUY", exchange="SMART"),
    ]
    order = LimitOrder("SELL", quantity, limit)
    order.tif = "DAY"
    assert_reduce_only(record, bag, order)
    return ExitTicket(
        record=record, combo_mid=combo_mid, limit_price=limit,
        quantity=quantity, contract=bag, order=order,
    )


def format_exit_ticket(ticket, trigger):
    """Human-readable unwind, printed before any submission."""
    r = ticket.record
    entry = _entry_basis(r)
    est = (ticket.limit_price - entry) * 100.0 * ticket.quantity
    return "\n".join([
        "-" * 74,
        f"EXIT TICKET {r.symbol} #{r.order_id}   trigger: {trigger.reason}",
        f"  unwind     BUY back front {r.front_expiry} {r.strike:g}{r.right} / "
        f"SELL back {r.back_expiry} {r.strike:g}{r.right}",
        f"             submitted as: SELL {ticket.quantity} x entry combo "
        f"(reduce-only, enforced in code)",
        f"  combo mid  {ticket.combo_mid:.2f}   limit {ticket.limit_price:.2f} "
        f"(mid - {ticket.combo_mid - ticket.limit_price:.2f} slippage), DAY",
        f"  entry      {entry:.2f} avg -> est realized P&L ${est:+,.2f} at the limit",
        "-" * 74,
    ])


# --------------------------------------------------------------- submission

def _to_exit_result(entry_result):
    """Map trade_entry's terminal poll result onto an ExitResult."""
    status = {"filled": "closed", "partial": "partial",
              "rejected": "rejected"}[entry_result.status]
    return ExitResult(
        status, entry_result.filled_quantity, entry_result.avg_fill_price,
        reason=entry_result.reason,
    )


def submit_exit(client, ticket, cfg=DEFAULTS, print_fn=print):
    """Submit one constructed unwind to the PAPER account and wait for a
    fill, mirroring the entry flow: poll to cfg.exit_fill_timeout_sec,
    then cancel the remainder (never left resting unattended).

    The tracked book is re-read at this last moment: the record must
    still exist and be open, and assert_reduce_only re-runs against that
    fresh state - a double exit or an untracked position is refused."""
    record = ticket.record
    fresh = next(
        (r for r in load_positions(cfg.positions_file)
         if r.order_id == record.order_id and r.symbol == record.symbol),
        None,
    )
    if fresh is None:
        raise ExitRefused(
            f"{record.symbol} #{record.order_id} is not in the tracked book; "
            "the monitor never acts on an untracked position"
        )
    assert_reduce_only(fresh, ticket.contract, ticket.order)

    try:
        trade = client.place_order(ticket.contract, ticket.order)
    except Exception as e:
        return ExitResult(
            "error", reason=f"submission failed ({type(e).__name__}: {e})"
        )

    polls = max(1, math.ceil(cfg.exit_fill_timeout_sec / cfg.exit_poll_interval_sec))
    try:
        for _ in range(polls):
            result = _terminal_result(trade)
            if result:
                return _to_exit_result(result)
            client.sleep(cfg.exit_poll_interval_sec)
        result = _terminal_result(trade)
        if result:
            return _to_exit_result(result)

        print_fn(
            f"  exit not filled within {cfg.exit_fill_timeout_sec:.0f}s; "
            "cancelling the remainder (never left resting unattended)"
        )
        client.cancel_order(trade.order)
        client.sleep(cfg.exit_poll_interval_sec)
        st = trade.orderStatus
        filled = int(st.filled or 0)
        if filled > 0:
            return ExitResult(
                "partial", filled, float(st.avgFillPrice),
                reason="fill timeout; remainder cancelled",
            )
        return ExitResult(
            "unfilled",
            reason="fill timeout; exit order cancelled (retried next cycle)",
        )
    except Exception as e:
        st = getattr(trade, "orderStatus", None)
        filled = int(getattr(st, "filled", 0) or 0)
        avg = float(getattr(st, "avgFillPrice", 0.0) or 0.0)
        return ExitResult(
            "error", filled, avg,
            reason=(
                f"{type(e).__name__}: {e} - connection/order state is uncertain; "
                "VERIFY THE ORDER IN TWS BEFORE DOING ANYTHING ELSE"
            ),
        )


def close_position(client, record, trigger, cfg=DEFAULTS, print_fn=print):
    """Build, submit, and book one exit. Every outcome is logged to the
    CSV with the trigger reason; the book is updated on fills so the same
    spreads can never be exited twice."""
    def log(event, **kw):
        log_event(cfg.trade_log_csv, record.symbol, event, **kw)

    try:
        ticket = build_exit_ticket(record, trigger.combo_mid, cfg)
        print_fn(format_exit_ticket(ticket, trigger))
        result = submit_exit(client, ticket, cfg, print_fn)
    except ExitRefused as e:
        print_fn(f"EXIT BLOCKED for {record.symbol}: {e} (no order; retried next cycle)")
        log("exit_blocked", legs=record.legs, quantity=record.quantity,
            reason=f"{trigger.reason} | {e}")
        return ExitResult("blocked", reason=str(e))

    if result.filled_quantity > 0:
        entry = _entry_basis(record)
        pnl = round((result.avg_exit_price - entry) * 100.0 * result.filled_quantity, 2)
        result.realized_pnl = pnl
        now_iso = datetime.now().isoformat(timespec="seconds")
        if result.filled_quantity >= record.quantity:
            update_position(
                cfg.positions_file, record.order_id,
                status="closed", closed_at=now_iso, exit_reason=trigger.reason,
                exit_price=result.avg_exit_price,
                realized_pnl=round(record.realized_pnl + pnl, 2),
            )
            log("exited", legs=record.legs, quantity=result.filled_quantity,
                price=result.avg_exit_price,
                reason=f"{trigger.reason}; realized P&L ${pnl:+,.2f}")
            print_fn(
                f"CLOSED {record.symbol}: {result.filled_quantity} spread(s) at "
                f"avg {result.avg_exit_price:.2f}; realized P&L ${pnl:+,.2f} (paper)"
            )
        else:
            remaining = record.quantity - result.filled_quantity
            update_position(
                cfg.positions_file, record.order_id,
                quantity=remaining, exit_reason=trigger.reason,
                exit_price=result.avg_exit_price,
                realized_pnl=round(record.realized_pnl + pnl, 2),
            )
            log("exit_partial", legs=record.legs, quantity=result.filled_quantity,
                price=result.avg_exit_price,
                reason=(f"{trigger.reason}; {result.reason}; {remaining} "
                        f"spread(s) still open (retried next cycle); "
                        f"realized P&L ${pnl:+,.2f}"))
            print_fn(
                f"PARTIAL EXIT {record.symbol}: {result.filled_quantity} of "
                f"{record.quantity} spread(s) at avg {result.avg_exit_price:.2f}; "
                f"{remaining} still open (retried next cycle); realized P&L "
                f"${pnl:+,.2f}"
            )
    else:
        event = {"rejected": "exit_rejected", "unfilled": "exit_unfilled",
                 "error": "exit_error"}.get(result.status, "exit_error")
        log(event, legs=record.legs, quantity=0,
            reason=f"{trigger.reason} | {result.reason}")
        print_fn(
            f"EXIT {result.status.upper()} for {record.symbol}: {result.reason}; "
            "position stays open and is retried next cycle"
        )
        if result.status == "error":
            print_fn("  VERIFY THE ORDER IN TWS BEFORE DOING ANYTHING ELSE")
    return result


def alert_and_wait(client, record, trigger, cfg=DEFAULTS, input_fn=input,
                   print_fn=print):
    """UNARMED (arming declined at entry) position hit a trigger: NEVER
    auto-submit. Print/log the alert with the prepared unwind and wait
    for the ticker to be typed; anything else leaves the position open."""
    def log(event):
        log_event(cfg.trade_log_csv, record.symbol, event, legs=record.legs,
                  quantity=record.quantity, reason=trigger.reason)

    mid_txt = (
        f"{trigger.combo_mid:.2f}" if trigger.combo_mid is not None else "unavailable"
    )
    print_fn("!" * 74)
    print_fn(f"EXIT ALERT (UNARMED) {record.symbol} #{record.order_id}: {trigger.reason}")
    print_fn(f"  position   {record.legs}")
    print_fn(
        f"  combo mid  {mid_txt}   proposed exit: SELL {record.quantity} @ "
        f"LIMIT (mid - {cfg.exit_slippage:.2f} slippage)"
    )
    print_fn("  this position was NOT armed at entry: nothing is submitted "
             "without the ticker typed here.")
    print_fn("!" * 74)
    log("exit_alert")

    approved = _typed_confirmation(
        record.symbol,
        f"Type {record.symbol} to SUBMIT this exit now (anything else leaves "
        "it open): ",
        input_fn, print_fn,
    )
    if not approved:
        print_fn(
            f"Exit NOT submitted for {record.symbol}; the position stays open "
            "and the alert repeats while the trigger holds."
        )
        log("exit_declined")
        return ExitResult("declined", reason="typed confirmation declined")
    return close_position(client, record, trigger, cfg, print_fn)


# ----------------------------------------------------------------- monitor

def check_positions(client, cfg=DEFAULTS, now=None, input_fn=input,
                    print_fn=print, startup=False):
    """One monitoring pass over positions.json. Returns
    [(record, ExitResult)] for every position that hit a trigger.

    Only records in the book are ever considered (untracked broker
    positions are invisible here by construction); records not marked
    "open" are skipped, so nothing is exited twice. An evaluation error
    fails closed: logged, no order, retried next cycle."""
    now = now or datetime.now()
    outcomes = []
    for record in load_positions(cfg.positions_file):
        if record.status != "open":
            continue
        try:
            trigger = evaluate_position(client, record, now, cfg,
                                        startup=startup, print_fn=print_fn)
        except Exception as e:
            msg = (
                f"could not evaluate {record.symbol} #{record.order_id} "
                f"({type(e).__name__}: {e}); failing closed - no order"
            )
            print_fn(f"MONITOR ERROR: {msg}")
            log_event(cfg.trade_log_csv, record.symbol, "monitor_error",
                      legs=record.legs, reason=msg)
            continue
        if trigger is None:
            continue
        print_fn(
            f"TRIGGER {record.symbol} #{record.order_id} "
            f"[{'ARMED' if record.armed else 'UNARMED'}]: {trigger.reason}"
        )
        if record.armed:
            outcomes.append(
                (record, close_position(client, record, trigger, cfg, print_fn))
            )
        else:
            outcomes.append(
                (record,
                 alert_and_wait(client, record, trigger, cfg, input_fn, print_fn))
            )
    return outcomes


def run_monitor(client, cfg=DEFAULTS, input_fn=input, print_fn=print,
                now_fn=datetime.now, max_cycles=None):
    """The persistent exit loop (see module docstring for the loop-vs-
    resting-orders rationale). The FIRST cycle is the startup reconcile:
    a time exit whose due moment passed while the monitor was down is
    handled immediately instead of being skipped. max_cycles exists for
    tests and --once; None runs until interrupted."""
    open_records = [r for r in load_positions(cfg.positions_file)
                    if r.status == "open"]
    armed = sum(1 for r in open_records if r.armed)
    print_fn(
        f"exit monitor: {len(open_records)} open position(s) ({armed} armed, "
        f"{len(open_records) - armed} unarmed); polling every "
        f"{cfg.monitor_poll_interval_sec:.0f}s; reconciling missed exits now"
    )
    cycles = 0
    startup = True
    while True:
        try:
            client.ensure_connected()
            check_positions(client, cfg, now=now_fn(), input_fn=input_fn,
                            print_fn=print_fn, startup=startup)
        except Exception as e:
            print_fn(
                f"MONITOR ERROR: cycle failed ({type(e).__name__}: {e}); "
                "no orders this cycle"
            )
        startup = False
        cycles += 1
        if max_cycles is not None and cycles >= max_cycles:
            return
        client.sleep(cfg.monitor_poll_interval_sec)


# --------------------------------------------------------------------- CLI

def main(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "EXIT monitor (PAPER ONLY): watches positions.json and closes "
            "ARMED positions on the time / profit-target / stop / guard "
            "triggers; UNARMED positions only alert and wait for a typed "
            "ticker. Runs as a persistent loop; the first cycle reconciles "
            "any time exit missed while the monitor was down."
        )
    )
    parser.add_argument("--host", default=None)
    parser.add_argument(
        "--port", type=int, default=None,
        help="paper ports only (7497 TWS / 4002 Gateway)",
    )
    parser.add_argument("--data-type", type=int, choices=[1, 3, 4], default=None)
    parser.add_argument(
        "--once", action="store_true",
        help="run a single reconcile + check pass, then exit",
    )
    args = parser.parse_args(argv)

    try:
        # readonly=False so armed/confirmed exits can route; every order
        # still passes place_order's paper-port re-check.
        client = IBKRClient(
            host=args.host, port=args.port, data_type=args.data_type,
            readonly=False,
        ).connect()
    except Exception as e:
        print(f"Could not connect: {e}")
        return 1
    try:
        run_monitor(client, max_cycles=1 if args.once else None)
    except KeyboardInterrupt:
        print("\nexit monitor stopped (no orders in flight are left resting: "
              "unfilled exits are cancelled at each poll timeout)")
    finally:
        client.disconnect()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
