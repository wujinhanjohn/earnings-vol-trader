"""Tests for exit_monitor.py (step 5).

Each trigger in isolation (profit target, stop, time, guard ITM, guard
stale), the unarmed alert-and-wait path, the startup reconcile of a missed
time exit, double-exit prevention, partial fills, rejects, disconnects,
and the reduce-only assertion. Same FakeIB pattern as the other suites -
no live IBKR socket. Run: python3 test_exit_monitor.py
"""

import os
from datetime import date, datetime
from types import SimpleNamespace

from test_screener import FMT, FakeTicker, d
from test_trader import (
    Capture, FakeEntryIB, no_input_allowed, opt_position, read_log,
    scripted_input, tmp_cfg,
)

import exit_monitor as em
import position_store as ps
from ibkr_client import IBKRClient
from trade_config import TradeConfig

NOW = datetime.now()


def exit_cfg(**kw):
    """tmp_cfg with instant exit polling and no loop delay."""
    return tmp_cfg(
        exit_fill_timeout_sec=3.0, exit_poll_interval_sec=1.0,
        monitor_poll_interval_sec=0.0, **kw,
    )


def make_record(**kw):
    """One tracked calendar position; defaults are neutral (no trigger):
    entry 1.50, mids 3.00/4.50 -> combo mid 1.50, earnings in the future,
    front leg comfortably outside the guard window."""
    base = dict(
        symbol="AAPL", right="C", strike=100.0,
        front_expiry=d(7).isoformat(), back_expiry=d(14).isoformat(),
        front_conId=101, back_conId=102, quantity=1,
        entry_limit=1.5, avg_fill_price=1.5, order_id=901,
        earnings_date=d(7).isoformat(), armed=True, status="open",
        opened_at="2026-07-10T10:00:00",
        legs="SELL 1 AAPL front / BUY 1 AAPL back",
    )
    base.update(kw)
    return ps.PositionRecord(**base)


def one_outcome(client, cfg, **kw):
    """Run one monitor pass expecting exactly one trigger outcome."""
    kw.setdefault("now", NOW)
    kw.setdefault("input_fn", no_input_allowed)
    kw.setdefault("print_fn", Capture())
    [(record, result)] = em.check_positions(client, cfg, **kw)
    return record, result


# ---------------------------------------------------------- time mechanics

def test_first_regular_open_after():
    cfg = TradeConfig()
    # Friday earnings -> Monday open; weekend earnings date -> Monday too
    assert em.first_regular_open_after(date(2026, 7, 10), cfg) == datetime(2026, 7, 13, 9, 30)
    assert em.first_regular_open_after(date(2026, 7, 11), cfg) == datetime(2026, 7, 13, 9, 30)
    # midweek earnings -> next morning's open
    assert em.first_regular_open_after(date(2026, 7, 14), cfg) == datetime(2026, 7, 15, 9, 30)
    # the settle delay lands on top of the open
    rec = make_record(earnings_date="2026-07-10")
    assert em.time_exit_due_at(rec, cfg) == datetime(2026, 7, 13, 10, 0)
    print("first regular open after earnings OK")


def test_time_trigger_respects_settle_delay():
    client = IBKRClient(ib=FakeEntryIB())
    cfg = exit_cfg()
    rec = make_record(earnings_date="2026-07-09")  # due Fri 2026-07-10 10:00
    assert em.evaluate_position(client, rec, datetime(2026, 7, 10, 9, 59), cfg) is None, \
        "must not act inside the settle delay"
    trig = em.evaluate_position(client, rec, datetime(2026, 7, 10, 10, 0), cfg)
    assert trig is not None and trig.kind == "time"
    assert "settle" in trig.reason and trig.combo_mid == 1.5
    print("time trigger respects the settle delay OK")


# ------------------------------------------------------ triggers, isolated

def test_profit_target_closes_armed():
    # combo mid 4.90 - 3.00 = 1.90 >= entry 1.50 * 1.25 -> profit target
    fake = FakeEntryIB(mid_by_days={7: 3.0, 14: 4.9})
    client = IBKRClient(ib=fake)
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])

    record, result = one_outcome(client, cfg)
    assert result.status == "closed" and result.filled_quantity == 1
    assert result.avg_exit_price == 1.85, "limit = mid 1.90 - 0.05 slippage"
    assert result.realized_pnl == 35.0, "(1.85 - 1.50) x 100"

    # exactly one SELL of the exact recorded combo, via place_order
    [(contract, order)] = fake.place_calls
    assert order.action == "SELL" and order.totalQuantity == 1
    assert order.lmtPrice == 1.85 and order.orderType == "LMT" and order.tif == "DAY"
    assert [(l.conId, l.action) for l in contract.comboLegs] == \
        [(101, "SELL"), (102, "BUY")], "BUY back front / SELL back, as one combo"

    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed" and rec.exit_price == 1.85
    assert rec.realized_pnl == 35.0 and "profit target" in rec.exit_reason
    [row] = read_log(cfg)
    assert row["event"] == "exited"
    assert "profit target" in row["reason"] and "+35.00" in row["reason"]
    print("profit target closes armed position OK")


def test_stop_loss_closes_armed():
    # combo mid 3.70 - 3.00 = 0.70 <= entry 1.50 * 0.50 -> stop
    fake = FakeEntryIB(mid_by_days={7: 3.0, 14: 3.7})
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])
    record, result = one_outcome(IBKRClient(ib=fake), cfg)
    assert result.status == "closed" and result.avg_exit_price == 0.65
    assert result.realized_pnl == -85.0
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed" and "stop loss" in rec.exit_reason
    assert [r["event"] for r in read_log(cfg)] == ["exited"]
    print("stop loss closes armed position OK")


def test_time_exit_closes_armed():
    # neutral mids; earnings a week ago -> the time exit is long overdue
    fake = FakeEntryIB()
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record(earnings_date=d(-7).isoformat())])
    record, result = one_outcome(IBKRClient(ib=fake), cfg)
    assert result.status == "closed" and result.avg_exit_price == 1.45
    assert result.realized_pnl == -5.0
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed" and "time exit" in rec.exit_reason
    assert "reconciled" not in rec.exit_reason, "plain cycle, not a startup reconcile"
    print("time exit closes armed position OK")


def test_guard_itm_near_expiry_closes():
    # front leg 1 DTE and strike 95 vs spot 100 -> the SOLD call is ITM;
    # mids keep profit/stop silent (combo 0.80, stop level 0.75)
    fake = FakeEntryIB(
        exp_days=(1, 14, 30, 50, 80),
        iv_by_days={1: 0.60, 14: 0.52, 30: 0.45, 50: 0.40, 80: 0.38},
        mid_by_days={1: 5.2, 14: 6.0},
        vega_by_days={1: 0.05, 14: 0.09},
    )
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [
        make_record(strike=95.0, front_expiry=d(1).isoformat()),
    ])
    record, result = one_outcome(IBKRClient(ib=fake), cfg)
    assert result.status == "closed" and result.avg_exit_price == 0.75
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed"
    assert "ITM" in rec.exit_reason and "guard" in rec.exit_reason
    print("guard (front leg ITM near expiry) OK")


def test_profit_target_fires_with_absent_greeks():
    # fresh quotes with the mid AT target, but greeks straggle (a routine,
    # quote-independent IBKR farm transient - measured 5/22 contracts in
    # one batch): no exit decision consumes IV/vega, so the profit target
    # must fire and close at the quotes-priced limit - NOT guard_stale
    # force-closing "for staleness" on data the exit never needed
    fake = FakeEntryIB(greeks=False, mid_by_days={7: 3.0, 14: 4.9})
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])
    record, result = one_outcome(IBKRClient(ib=fake), cfg)
    assert result.status == "closed" and result.avg_exit_price == 1.85
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed"
    assert "profit target" in rec.exit_reason, rec.exit_reason
    assert "stale" not in rec.exit_reason, rec.exit_reason
    # the greeks gap is still surfaced - as an advisory, not a trigger
    events = [r["event"] for r in read_log(cfg)]
    assert "greeks_advisory" in events and "exited" in events, events
    print("profit target fires despite absent greeks (advisory only) OK")


def test_stale_greeks_advisory_no_trigger():
    # greeks missing, quotes fine, mid neutral (1.50 = entry): NO trigger
    # fires and no order is placed; the greeks gap is printed and logged
    # as an advisory only
    fake = FakeEntryIB(greeks=False)
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])
    cap = Capture()
    outcomes = em.check_positions(IBKRClient(ib=fake), cfg, now=NOW,
                                  input_fn=no_input_allowed, print_fn=cap)
    assert outcomes == [] and fake.place_calls == []
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "open"
    assert any("greeks advisory" in line for line in cap.lines), cap.lines
    assert [r["event"] for r in read_log(cfg)] == ["greeks_advisory"]
    print("absent greeks alone: advisory, no trigger, no order OK")


def test_stale_quote_still_guards():
    # a leg with only a LAST tick - no fresh bid/ask pair this window - is
    # a PRICING problem: guard_stale still fires, and with no priceable
    # mid the exit blocks (an exit limit is never priced off leftovers)
    class LastOnlyIB(FakeEntryIB):
        def reqTickers(self, *contracts):
            out = super().reqTickers(*contracts)
            for t in out:
                if getattr(t.contract, "secType", "") == "OPT":
                    t.last = (t.bid + t.ask) / 2.0
                    t.bid = t.ask = float("nan")
            return out

    fake = LastOnlyIB()
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])
    record, result = one_outcome(IBKRClient(ib=fake), cfg)
    assert result.status == "blocked", result
    assert fake.place_calls == [], "a stale-quote guard must never submit"
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "open"
    blocked = [r for r in read_log(cfg) if r["event"] == "exit_blocked"]
    assert blocked and "snapshot window" in blocked[0]["reason"], blocked
    print("stale quote (last-only) still fires the guard and blocks OK")


def test_unpriceable_exit_fails_closed():
    # no usable quote AT ALL: the guard fires but no limit can be priced,
    # and a market order is never allowed -> blocked, no order, retried
    class DeadQuotesIB(FakeEntryIB):
        def reqTickers(self, *contracts):
            return [FakeTicker(c) for c in contracts]  # all NaN, no greeks

    fake = DeadQuotesIB()
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])
    record, result = one_outcome(IBKRClient(ib=fake), cfg)
    assert result.status == "blocked" and "combo mid" in result.reason
    assert fake.place_calls == [], "an unpriceable exit must never submit"
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "open", "stays tracked for the next cycle"
    # all-NaN tickers also lack greeks: that part is advisory-logged,
    # while the missing QUOTES drive the guard and the block
    assert [r["event"] for r in read_log(cfg)] == \
        ["greeks_advisory", "exit_blocked"]
    print("unpriceable exit fails closed (no market orders) OK")


class SessionCachedEntryIB(FakeEntryIB):
    """FakeEntryIB with ib_async's REAL market-data semantics, which the
    plain fakes gloss over:
    - one session-cached Ticker per contract (Wrapper.startTicker): a
      resubscription returns the SAME object with all old fields intact;
    - a fresh subscription starts EMPTY, and data is only delivered while
      the event loop runs, i.e. during sleep() with the line subscribed.
    This is the environment where greeks-only readiness breaks the poll on
    the first check with zero sleeps, freezing the monitor's data."""

    def __init__(self, **kw):
        super().__init__(**kw)
        self.wrapper = SimpleNamespace(tickers={})

    def reqMktData(self, contract, genericTickList="", snapshot=False,
                   regulatorySnapshot=False, mktDataOptions=None):
        assert snapshot is False and genericTickList == ""
        self.mkt_data_requests += 1
        self.mkt_data_active.append(contract)
        self.mkt_data_max_active = max(
            self.mkt_data_max_active, len(self.mkt_data_active)
        )
        key = hash(contract)
        ticker = self.wrapper.tickers.get(key)
        if ticker is None:
            ticker = FakeTicker(contract)  # empty: NaN quotes, no greeks
            self.wrapper.tickers[key] = ticker
        return ticker

    def sleep(self, seconds):
        super().sleep(seconds)  # keep the fill-script machinery working
        # event loop runs: deliver current data to ACTIVE subscriptions only
        for contract in self.mkt_data_active:
            ticker = self.wrapper.tickers.get(hash(contract))
            if ticker is None:
                continue
            if getattr(contract, "secType", "") == "STK":
                ticker.bid, ticker.ask = self.spot - 0.1, self.spot + 0.1
                continue
            exp = contract.lastTradeDateOrContractMonth
            mid = self.mid_by_exp.get(exp, 3.0)
            ticker.bid, ticker.ask = mid - 0.1, mid + 0.1
            iv = self.iv_by_exp.get(exp) if self.greeks else None
            if iv:
                ticker.modelGreeks = SimpleNamespace(
                    impliedVol=iv, vega=self.vega_by_exp.get(exp)
                )


def test_monitor_cycle2_prices_fresh_and_fires_profit_target():
    # Regression guard: cycle 1 subscribes fresh (neutral mids, no trigger)
    # and leaves the legs' Tickers in the session cache. On cycle 2 the
    # monitor gets those cached Tickers back and must STILL hold the window
    # open, receive the NEW quotes, price the combo, and fire the profit
    # target - not break instantly on cached greeks with reset quotes and
    # stay blocked forever.
    fake = SessionCachedEntryIB()  # mids 3.0 / 4.5 -> combo mid 1.50
    client = IBKRClient(ib=fake)
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])

    out1 = em.check_positions(client, cfg, now=NOW,
                              input_fn=no_input_allowed, print_fn=Capture())
    assert out1 == [], "neutral mids must not trigger on cycle 1"

    # the market moves: combo mid 4.90 - 3.00 = 1.90 >= 1.50 * 1.25
    fake.mid_by_exp[d(14).strftime(FMT)] = 4.9
    record, result = one_outcome(client, cfg)
    assert result.status == "closed" and result.filled_quantity == 1, result
    assert result.avg_exit_price == 1.85, "limit = fresh mid 1.90 - 0.05"
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed" and "profit target" in rec.exit_reason
    assert fake.mkt_data_active == [], "no leaked subscriptions"
    print("monitor cycle 2 prices fresh data and fires profit target OK")


def test_no_trigger_no_order():
    fake = FakeEntryIB()  # neutral mids, future earnings, far expiries
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])
    outcomes = em.check_positions(
        IBKRClient(ib=fake), cfg, now=NOW,
        input_fn=no_input_allowed, print_fn=Capture(),
    )
    assert outcomes == [] and fake.place_calls == []
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "open"
    assert not os.path.exists(cfg.trade_log_csv), "nothing to log"
    print("no trigger -> no order OK")


# --------------------------------------------------------- unarmed gating

def test_unarmed_alerts_and_waits():
    fake = FakeEntryIB(mid_by_days={7: 3.0, 14: 4.9})  # profit trigger
    client = IBKRClient(ib=fake)
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record(armed=False)])

    # trigger fires, but anything other than the ticker leaves it open
    cap = Capture()
    record, result = one_outcome(client, cfg, input_fn=scripted_input(["nah"]),
                                 print_fn=cap)
    assert result.status == "declined"
    assert fake.place_calls == [], "an UNARMED position must never be auto-closed"
    assert "EXIT ALERT" in cap.text and "UNARMED" in cap.text
    assert "profit target" in cap.text
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "open"
    assert [r["event"] for r in read_log(cfg)] == ["exit_alert", "exit_declined"]

    # the typed ticker (any case) releases exactly this one exit
    record, result = one_outcome(client, cfg, input_fn=scripted_input(["aapl"]))
    assert result.status == "closed" and len(fake.place_calls) == 1
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed"
    assert [r["event"] for r in read_log(cfg)] == \
        ["exit_alert", "exit_declined", "exit_alert", "exited"]
    print("unarmed position alerts and waits for a typed ticker OK")


# ------------------------------------------------------ resilience & book

def test_startup_reconcile_missed_time_exit():
    # the time exit came due days ago while the monitor was down; the
    # first loop cycle must close it (annotated), not skip it
    fake = FakeEntryIB()
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record(earnings_date=d(-7).isoformat())])
    cap = Capture()
    em.run_monitor(IBKRClient(ib=fake), cfg, input_fn=no_input_allowed,
                   print_fn=cap, max_cycles=1)
    assert len(fake.place_calls) == 1
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed"
    assert "time exit" in rec.exit_reason
    assert "reconciled at startup" in rec.exit_reason
    assert "reconciling missed exits now" in cap.text
    print("startup reconcile of a missed time exit OK")


def test_closed_position_never_exited_twice():
    fake = FakeEntryIB(mid_by_days={7: 3.0, 14: 4.9})
    client = IBKRClient(ib=fake)
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])
    record, result = one_outcome(client, cfg)
    assert result.status == "closed" and len(fake.place_calls) == 1

    # further cycles see the closed record and do nothing
    for _ in range(3):
        assert em.check_positions(client, cfg, now=NOW,
                                  input_fn=no_input_allowed,
                                  print_fn=Capture()) == []
    assert len(fake.place_calls) == 1
    assert [r["event"] for r in read_log(cfg)] == ["exited"]

    # a record already marked closed in the book is skipped outright
    cfg2 = exit_cfg()
    fake2 = FakeEntryIB(mid_by_days={7: 3.0, 14: 4.9})
    ps.save_positions(cfg2.positions_file, [make_record(status="closed")])
    assert em.check_positions(IBKRClient(ib=fake2), cfg2, now=NOW,
                              input_fn=no_input_allowed,
                              print_fn=Capture()) == []
    assert fake2.place_calls == []
    print("closed position never exited twice OK")


def test_partial_exit_reduces_book_and_retries():
    # 2 spreads on; only 1 fills before the timeout -> remainder cancelled,
    # the book drops to 1 open spread, next cycle retries just that one
    fake = FakeEntryIB(mid_by_days={7: 3.0, 14: 4.9},
                       fill_script=[("Submitted", 1, 1.86)])
    client = IBKRClient(ib=fake)
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record(quantity=2)])

    record, result = one_outcome(client, cfg)
    assert result.status == "partial" and result.filled_quantity == 1
    assert result.avg_exit_price == 1.86 and result.realized_pnl == 36.0
    assert len(fake.cancel_calls) == 1, "the unfilled remainder must be pulled"
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "open" and rec.quantity == 1
    assert rec.realized_pnl == 36.0
    assert [r["event"] for r in read_log(cfg)] == ["exit_partial"]

    fake.fill_script = [("Filled", None, None)]
    record, result = one_outcome(client, cfg)
    assert result.status == "closed" and result.filled_quantity == 1
    _, order2 = fake.place_calls[1]
    assert order2.totalQuantity == 1, "an exit may never exceed what is still open"
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed" and rec.realized_pnl == 71.0, "36 + 35 cumulative"
    assert [r["event"] for r in read_log(cfg)] == ["exit_partial", "exited"]
    print("partial exit reduces the book and retries the remainder OK")


def test_exit_reject_keeps_position_open():
    fake = FakeEntryIB(mid_by_days={7: 3.0, 14: 4.9},
                       fill_script=[("Cancelled", 0, None)],
                       reject_message="exchange closed")
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])
    record, result = one_outcome(IBKRClient(ib=fake), cfg)
    assert result.status == "rejected" and "exchange closed" in result.reason
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "open", "a rejected exit stays tracked for retry"
    [row] = read_log(cfg)
    assert row["event"] == "exit_rejected"
    assert "profit target" in row["reason"] and "exchange closed" in row["reason"]
    print("broker reject keeps the position open OK")


def test_exit_submit_error_fails_closed():
    class BoomIB(FakeEntryIB):
        def placeOrder(self, contract, order):
            raise ConnectionError("socket dropped")

    fake = BoomIB(mid_by_days={7: 3.0, 14: 4.9})
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record()])
    record, result = one_outcome(IBKRClient(ib=fake), cfg)
    assert result.status == "error" and "socket dropped" in result.reason
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "open", "an errored exit must stay tracked for retry"
    assert [r["event"] for r in read_log(cfg)] == ["exit_error"]
    print("submission error fails closed OK")


# ------------------------------------------------------------ hard limits

def test_reduce_only_assertion():
    from ib_async import ComboLeg, Contract, LimitOrder

    rec = make_record(quantity=2)

    def bag(front=101, back=102, fa="SELL", ba="BUY"):
        c = Contract(symbol="AAPL", secType="BAG", currency="USD", exchange="SMART")
        c.comboLegs = [
            ComboLeg(conId=front, ratio=1, action=fa, exchange="SMART"),
            ComboLeg(conId=back, ratio=1, action=ba, exchange="SMART"),
        ]
        return c

    def order(action="SELL", qty=2, price=1.0):
        o = LimitOrder(action, qty, price)
        o.tif = "DAY"
        return o

    em.assert_reduce_only(rec, bag(), order())       # exact unwind passes
    em.assert_reduce_only(rec, bag(), order(qty=1))  # reducing passes

    cases = [
        (rec, bag(), order(action="BUY"), "SELL"),           # would add exposure
        (rec, bag(), order(qty=3), "1..2"),                  # over-close
        (rec, bag(), order(qty=0), "1..2"),
        (rec, bag(front=999), order(), "legs"),              # foreign contract
        (rec, bag(fa="BUY", ba="SELL"), order(), "legs"),    # flipped legs
        (make_record(status="closed"), bag(), order(qty=1), "twice"),
    ]
    for record, contract, o, needle in cases:
        try:
            em.assert_reduce_only(record, contract, o)
            raise AssertionError(f"must refuse: {needle}")
        except em.ExitRefused as e:
            assert needle in str(e), (needle, str(e))

    mkt = order()
    mkt.orderType = "MKT"
    try:
        em.assert_reduce_only(rec, bag(), mkt)
        raise AssertionError("a market order must be refused")
    except em.ExitRefused as e:
        assert "LIMIT" in str(e)
    print("reduce-only assertion OK")


def test_untracked_positions_never_touched():
    # the broker shows a position, but the book is empty: nothing happens
    fake = FakeEntryIB(positions=[opt_position("MSFT")],
                       mid_by_days={7: 3.0, 14: 4.9})
    cfg = exit_cfg()
    assert em.check_positions(IBKRClient(ib=fake), cfg, now=NOW,
                              input_fn=no_input_allowed,
                              print_fn=Capture()) == []
    assert fake.place_calls == []

    # submission re-verifies the tracked book at the last moment
    ticket = em.build_exit_ticket(make_record(), combo_mid=1.9, cfg=cfg)
    try:
        em.submit_exit(IBKRClient(ib=fake), ticket, cfg, print_fn=Capture())
        raise AssertionError("an exit for an untracked position must be refused")
    except em.ExitRefused as e:
        assert "untracked" in str(e)
    assert fake.place_calls == []

    # the monitor routes orders ONLY through IBKRClient.place_order
    src = open("exit_monitor.py").read()
    assert "placeOrder" not in src, "raw broker order calls are forbidden"
    assert "MarketOrder" not in src, "market orders are forbidden"
    print("untracked positions never touched OK")


def test_update_position_guards():
    cfg = exit_cfg()
    ps.save_positions(cfg.positions_file, [make_record(armed=False)])
    try:
        ps.update_position(cfg.positions_file, 901, armed=True)
        raise AssertionError("re-arming after entry must be refused")
    except ValueError as e:
        assert "entry" in str(e)
    try:
        ps.update_position(cfg.positions_file, 999, status="closed")
        raise AssertionError("an unknown order_id must raise")
    except KeyError:
        pass
    try:
        ps.update_position(cfg.positions_file, 901, bogus_field=1)
        raise AssertionError("an unknown field must raise")
    except AttributeError:
        pass
    updated = ps.update_position(cfg.positions_file, 901,
                                 status="closed", realized_pnl=12.5)
    assert updated.status == "closed"
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed" and rec.realized_pnl == 12.5
    assert rec.armed is False, "the armed flag must be untouched"
    print("position store update guards OK")


if __name__ == "__main__":
    test_first_regular_open_after()
    test_time_trigger_respects_settle_delay()
    test_profit_target_closes_armed()
    test_stop_loss_closes_armed()
    test_time_exit_closes_armed()
    test_guard_itm_near_expiry_closes()
    test_profit_target_fires_with_absent_greeks()
    test_stale_greeks_advisory_no_trigger()
    test_stale_quote_still_guards()
    test_unpriceable_exit_fails_closed()
    test_monitor_cycle2_prices_fresh_and_fires_profit_target()
    test_no_trigger_no_order()
    test_unarmed_alerts_and_waits()
    test_startup_reconcile_missed_time_exit()
    test_closed_position_never_exited_twice()
    test_partial_exit_reduces_book_and_retries()
    test_exit_reject_keeps_position_open()
    test_exit_submit_error_fails_closed()
    test_reduce_only_assertion()
    test_untracked_positions_never_touched()
    test_update_position_guards()
    print("\nAll exit-monitor tests passed.")
