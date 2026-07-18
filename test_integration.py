"""End-to-end integration tests for the whole tool (step 6).

Chains the REAL modules through the main.py CLI handlers against the fake
broker - screen -> size (with the equity clamp) -> risk checks -> typed
approval + arming -> paper fill -> positions.json -> exit monitor ->
trigger -> limit-order close -> book update - with nothing re-stubbed in
between. The point is proving the handoffs, especially the positions.json
contract between trade_entry.py and exit_monitor.py.

Also covers the CLI itself: watchlist parsing, the batch screen summary,
and the parse-time refusal of non-paper ports. No live IBKR socket.
Run: python3 test_integration.py
"""

import contextlib
import io
import os
import tempfile
from datetime import date

from test_screener import FMT, d
from test_trader import (
    Capture, FakeEntryIB, no_input_allowed, read_log, scripted_input, tmp_cfg,
)

import main as cli
import position_store as ps
from ibkr_client import IBKRClient


def e2e_cfg():
    """tmp_cfg with instant exit polling and no monitor loop delay."""
    return tmp_cfg(
        exit_fill_timeout_sec=3.0, exit_poll_interval_sec=1.0,
        monitor_poll_interval_sec=0.0,
    )


def cli_args(*argv):
    return cli.build_parser().parse_args(list(argv))


# ------------------------------------------------------------ full lifecycle

def test_e2e_armed_lifecycle_through_cli():
    # One fake broker session carries the whole life of the trade:
    # $1.20 debit -> max-loss quantity 2, clamped to 1 by 2% of $10k equity;
    # earnings a week ago -> the monitor's startup reconcile owes a time exit.
    fake = FakeEntryIB(
        mid_by_days={7: 3.0, 14: 4.2, 30: 5.5, 50: 6.0, 80: 6.5},
        equity=10_000.0,
        fill_script=[("Filled", None, None), ("Filled", None, None)],
    )
    client = IBKRClient(ib=fake)
    cfg = e2e_cfg()
    earnings = d(-7)

    # --- enter: screen passes, clamp applies, both typed gates confirmed
    cap = Capture()
    rc = cli.cmd_enter(
        cli_args("enter", "aapl", "--earnings", earnings.isoformat()),
        client=client, cfg=cfg,
        input_fn=scripted_input(["AAPL", "aapl"]), print_fn=cap,
    )
    assert rc == 0
    assert "Recommended" in cap.text, "the real screen must have run"
    assert "clamped the quantity 2 -> 1" in cap.text, "equity clamp exercised"
    assert cap.text.index("EXIT RULES") < cap.text.index("ARMED"), \
        "exit rules shown before the arming confirmation"

    [(contract, order)] = fake.place_calls
    assert order.action == "BUY" and order.totalQuantity == 1
    assert order.lmtPrice == 1.2
    assert [leg.action for leg in contract.comboLegs] == ["SELL", "BUY"]

    # --- the persisted record IS the contract the monitor consumes
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.symbol == "AAPL" and rec.armed is True and rec.status == "open"
    assert rec.quantity == 1 and rec.avg_fill_price == 1.2
    assert rec.earnings_date == earnings.isoformat()
    assert rec.front_conId and rec.back_conId and rec.front_conId != rec.back_conId
    entry_order_id = rec.order_id

    # --- monitor: startup reconcile fires the overdue time exit, closes it
    mon = Capture()
    rc = cli.cmd_monitor(
        cli_args("monitor", "--once"),
        client=client, cfg=cfg, input_fn=no_input_allowed, print_fn=mon,
    )
    assert rc == 0
    assert "reconciling missed exits now" in mon.text
    assert len(fake.place_calls) == 2
    exit_contract, exit_order = fake.place_calls[1]
    assert exit_order.action == "SELL" and exit_order.totalQuantity == 1
    assert exit_order.orderType == "LMT" and exit_order.lmtPrice == 1.15, \
        "limit = combo mid 1.20 - 0.05 slippage, never a market order"
    assert [(l.conId, l.action) for l in exit_contract.comboLegs] == \
        [(rec.front_conId, "SELL"), (rec.back_conId, "BUY")], \
        "the exit unwinds exactly the recorded legs"

    [closed] = ps.load_positions(cfg.positions_file)
    assert closed.order_id == entry_order_id, "same record, updated in place"
    assert closed.status == "closed" and closed.exit_price == 1.15
    assert closed.realized_pnl == -5.0, "(1.15 - 1.20) x 100 x 1"
    assert "time exit" in closed.exit_reason
    assert "reconciled at startup" in closed.exit_reason

    # --- closed means closed: further monitor passes place nothing
    rc = cli.cmd_monitor(
        cli_args("monitor", "--once"),
        client=client, cfg=cfg, input_fn=no_input_allowed, print_fn=Capture(),
    )
    assert rc == 0 and len(fake.place_calls) == 2, "never double-exited"

    # --- one continuous CSV audit trail across both pipelines
    events = [row["event"] for row in read_log(cfg)]
    assert events == ["constructed", "approved", "armed", "filled", "exited"]
    print("E2E armed lifecycle (enter -> positions.json -> monitor -> close) OK")


def test_e2e_unarmed_monitor_alerts_not_closes():
    # Same chain, but arming is declined at gate 2: the monitor must only
    # alert on the trigger and wait for a typed ticker, never auto-close.
    fake = FakeEntryIB(
        fill_script=[("Filled", None, None), ("Filled", None, None)],
    )
    client = IBKRClient(ib=fake)
    cfg = e2e_cfg()
    earnings = d(-7)  # time exit already due

    rc = cli.cmd_enter(
        cli_args("enter", "MSFT", "--earnings", earnings.isoformat()),
        client=client, cfg=cfg,
        input_fn=scripted_input(["MSFT", "no thanks"]), print_fn=Capture(),
    )
    assert rc == 0 and len(fake.place_calls) == 1
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.armed is False and rec.status == "open"

    # trigger fires, alert prints, wrong input leaves the position open
    mon = Capture()
    rc = cli.cmd_monitor(
        cli_args("monitor", "--once"),
        client=client, cfg=cfg,
        input_fn=scripted_input(["not the ticker"]), print_fn=mon,
    )
    assert rc == 0
    assert "EXIT ALERT" in mon.text and "UNARMED" in mon.text
    assert "time exit" in mon.text
    assert len(fake.place_calls) == 1, "an UNARMED position is never auto-closed"
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "open"

    # the typed ticker releases exactly this one exit
    rc = cli.cmd_monitor(
        cli_args("monitor", "--once"),
        client=client, cfg=cfg,
        input_fn=scripted_input(["msft"]), print_fn=Capture(),
    )
    assert rc == 0 and len(fake.place_calls) == 2
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.status == "closed"

    events = [row["event"] for row in read_log(cfg)]
    assert events == ["constructed", "approved", "arm_declined", "filled",
                      "exit_alert", "exit_declined", "exit_alert", "exited"]
    print("E2E unarmed run (monitor alerts, typed ticker releases) OK")


# -------------------------------------------------------------------- screen

def test_screen_batch_through_cli():
    client = IBKRClient(ib=FakeEntryIB())
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = cli.cmd_screen(
            cli_args("screen", "aapl", "MSFT", "--earnings", "2026-08-05"),
            client=client,
        )
    out = buf.getvalue()
    assert rc == 0
    assert "SCREEN SUMMARY: 2 of 2 ticker(s) passed" in out
    assert "PASS  AAPL" in out and "PASS  MSFT" in out
    assert "enter AAPL --earnings 2026-08-05" in out, \
        "each pass must print the exact enter command to run next"
    print("batch screen through the CLI OK")


def test_screen_skips_partial_greeks_ticker():
    # one ticker whose greeks resolve only partially is SKIPPED - visibly
    # distinct from a gate FAIL - and must not kill the rest of the run
    class PartialGreeksIB(FakeEntryIB):
        def reqTickers(self, *contracts):
            out = super().reqTickers(*contracts)
            for t in out:
                c = t.contract
                if (getattr(c, "secType", "") == "OPT"
                        and c.symbol == "MSFT"
                        and c.lastTradeDateOrContractMonth == d(14).strftime(FMT)):
                    t.modelGreeks = None  # one expiration never resolves IV
            return out

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = cli.cmd_screen(
            cli_args("screen", "AAPL", "MSFT", "NVDA", "--earnings", "2026-08-05"),
            client=IBKRClient(ib=PartialGreeksIB()),
        )
    out = buf.getvalue()
    assert rc == 0, "one aborted ticker must not kill the run"
    assert "SCREEN SUMMARY: 2 of 3 ticker(s) passed, 1 skipped" in out, out
    assert "SKIP  MSFT" in out and "PASS  AAPL" in out and "PASS  NVDA" in out
    assert "FAIL  MSFT" not in out, "a skipped ticker is not a rejected ticker"
    assert "1 of 4" in out and "re-run" in out, \
        "the refusal must name the miss count and say it is transient"
    assert "enter AAPL" in out and "enter NVDA" in out
    print("screen skips a partial-greeks ticker and completes the rest OK")


def test_screen_watchlist_file():
    tmpdir = tempfile.mkdtemp(prefix="straddle_test_")
    path = os.path.join(tmpdir, "watchlist.txt")
    with open(path, "w") as f:
        f.write(
            "# symbol  earnings\n"
            "aapl 2026-08-05\n"
            "MSFT, 2026-08-06\n"
            "\n"
            "NVDA   # date supplied via --earnings instead\n"
        )
    assert cli.parse_watchlist(path) == [
        ("AAPL", date(2026, 8, 5)),
        ("MSFT", date(2026, 8, 6)),
        ("NVDA", None),
    ]

    # a malformed line fails closed instead of screening the wrong thing
    bad = os.path.join(tmpdir, "bad.txt")
    with open(bad, "w") as f:
        f.write("AAPL not-a-date\n")
    try:
        cli.parse_watchlist(bad)
        raise AssertionError("a bad earnings date must stop the run")
    except SystemExit as e:
        assert "bad earnings date" in str(e)

    # per-symbol dates win; --earnings fills the gaps (NVDA)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = cli.cmd_screen(
            cli_args("screen", "--watchlist", path, "--earnings", "2026-09-01"),
            client=IBKRClient(ib=FakeEntryIB()),
        )
    out = buf.getvalue()
    assert rc == 0
    assert "SCREEN SUMMARY: 3 of 3 ticker(s) passed" in out
    assert "enter AAPL --earnings 2026-08-05" in out
    assert "enter NVDA --earnings 2026-09-01" in out
    print("watchlist file parsing + screen OK")


# ------------------------------------------------------------------ CLI gates

def test_cli_refuses_non_paper_ports_before_connecting():
    # parser.error exits with code 2 BEFORE any connection attempt (a real
    # socket attempt would return 1 from the could-not-connect path instead)
    cases = [
        ["check", "AAPL", "--port", "7496"],
        ["screen", "AAPL", "--port", "4001"],
        ["enter", "AAPL", "--earnings", "2026-08-05", "--port", "7496"],
        ["monitor", "--port", "1234"],
    ]
    for argv in cases:
        try:
            with contextlib.redirect_stderr(io.StringIO()):
                cli.main(argv)
            raise AssertionError(f"{argv} must be refused at parse time")
        except SystemExit as e:
            assert e.code == 2, argv
    print("CLI refuses non-paper ports before connecting OK")


def test_enter_requires_earnings_date():
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            cli.main(["enter", "AAPL"])
        raise AssertionError("enter without --earnings must be refused")
    except SystemExit as e:
        assert e.code == 2
    # a malformed date is refused too, before anything runs
    fake = FakeEntryIB()
    rc = cli.cmd_enter(
        cli_args("enter", "AAPL", "--earnings", "sometime"),
        client=IBKRClient(ib=fake), cfg=e2e_cfg(),
        input_fn=no_input_allowed, print_fn=Capture(),
    )
    assert rc == 2 and fake.place_calls == []
    print("enter requires a valid --earnings date OK")


def test_main_source_routes_no_orders():
    src = open("main.py").read()
    assert "placeOrder" not in src, "main.py must never touch broker order calls"
    assert "MarketOrder" not in src, "market orders are forbidden everywhere"
    print("main.py routes no orders itself OK")


if __name__ == "__main__":
    test_e2e_armed_lifecycle_through_cli()
    test_e2e_unarmed_monitor_alerts_not_closes()
    test_screen_batch_through_cli()
    test_screen_skips_partial_greeks_ticker()
    test_screen_watchlist_file()
    test_cli_refuses_non_paper_ports_before_connecting()
    test_enter_requires_earnings_date()
    test_main_source_routes_no_orders()
    print("\nAll integration tests passed.")
