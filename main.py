"""Single CLI entrypoint for the earnings volatility trading tool (step 6).

    python main.py check   SYMBOL                   connection/data diagnostics
    python main.py screen  SYMBOL [SYMBOL...]       batch-screen tickers
    python main.py screen  --watchlist FILE         ... or a symbol->earnings file
    python main.py enter   SYMBOL --earnings DATE   the full gated entry flow
    python main.py monitor [--once]                 the automated exit monitor

Every mode is PAPER ONLY (CLAUDE.md rule 1): the port defaults to the TWS
paper port, and any non-paper --port is refused at argument parsing, before
a connection is ever attempted. IBKRClient re-checks the same whitelist at
connect time and again at every order submission.

Entering requires the ticker typed by a human (rule 2), and automated exits
run only for positions armed by the second typed confirmation at entry
(rule 3). This module wires the existing pipeline together; it never touches
broker order calls itself - all order routing stays in IBKRClient.
See README.md for the full safety model and workflow.
"""

import argparse
from datetime import date

from calculator_ibkr import (
    INCOMPLETE_GREEKS_PREFIX, _print_result, compute_recommendation, run_check,
)
from exit_monitor import run_monitor
from ibkr_client import HOST, PAPER_PORTS, PORT, IBKRClient
from trade_config import DEFAULTS
from trade_entry import run_entry


# ------------------------------------------------------------------ helpers

def parse_watchlist(path):
    """Parse a watchlist file into [(symbol, earnings_date_or_None), ...].

    One entry per line: SYMBOL, optionally followed by its earnings date as
    YYYY-MM-DD (separated by whitespace or a comma). Blank lines and '#'
    comments are ignored. Any malformed line stops the run (fail closed)
    rather than silently screening the wrong thing."""
    entries = []
    with open(path) as f:
        for lineno, raw in enumerate(f, 1):
            line = raw.split("#", 1)[0].strip()
            if not line:
                continue
            parts = line.replace(",", " ").split()
            if len(parts) > 2:
                raise SystemExit(
                    f"{path}:{lineno}: expected 'SYMBOL [YYYY-MM-DD]', "
                    f"got {raw.strip()!r}"
                )
            earnings = None
            if len(parts) == 2:
                try:
                    earnings = date.fromisoformat(parts[1])
                except ValueError:
                    raise SystemExit(
                        f"{path}:{lineno}: bad earnings date {parts[1]!r} "
                        "(need YYYY-MM-DD)"
                    )
            entries.append((parts[0].upper(), earnings))
    if not entries:
        raise SystemExit(f"{path}: watchlist is empty")
    return entries


def _connect_or_report(args, readonly):
    """Open the paper-only session for a subcommand, or print why not.
    IBKRClient raises on any non-paper port before a socket is opened
    (main() already refused it at parse time as well)."""
    try:
        return IBKRClient(
            host=args.host, port=args.port, data_type=args.data_type,
            readonly=readonly,
        ).connect()
    except Exception as e:
        print(
            f"Could not connect to TWS/IB Gateway on "
            f"{args.host or HOST}:{args.port or PORT}: {e}"
        )
        print("Is it running, logged in, and is the API enabled?")
        return None


# --------------------------------------------------------------- subcommands
# Each takes an optional injected client (the FakeIB test pattern) plus the
# input_fn/print_fn seams the pipeline modules already use; production runs
# pass nothing and get a real paper session and the real console.

def cmd_check(args):
    """Connection/data diagnostics for one ticker (read-only)."""
    return run_check(args.symbol, args)


def cmd_screen(args, client=None):
    """Batch-screen a watchlist (read-only), printing pass/fail per ticker
    and, for each pass, the exact `enter` command to run next."""
    try:
        default_earnings = (
            date.fromisoformat(args.earnings) if args.earnings else None
        )
    except ValueError:
        print(f"bad --earnings date {args.earnings!r} (need YYYY-MM-DD)")
        return 2
    entries = parse_watchlist(args.watchlist) if args.watchlist else []
    entries += [(s.upper(), None) for s in args.symbols]
    entries = [(sym, earn or default_earnings) for sym, earn in entries]
    if not entries:
        print("screen: give at least one SYMBOL or --watchlist FILE")
        return 2

    own_conn = client is None
    if own_conn:
        client = _connect_or_report(args, readonly=True)
        if client is None:
            return 1
    rows = []
    try:
        for symbol, earnings in entries:
            res = compute_recommendation(symbol, ib=client)
            _print_result(res)
            if earnings:
                print(f"  earnings           {earnings}")
            # a partial-greeks abort is a SKIP, not a gate verdict: the
            # ticker was never screened, so it must not read as rejected
            if isinstance(res, dict):
                rating = res["rating"]
            elif res.startswith(INCOMPLETE_GREEKS_PREFIX):
                rating = "Skipped (incomplete greeks - transient, re-run)"
            else:
                rating = "Error"
            rows.append((symbol, earnings, rating))
    finally:
        if own_conn:
            client.disconnect()

    passes = [(s, e) for s, e, rating in rows if rating == "Recommended"]
    skipped = [s for s, e, rating in rows if rating.startswith("Skipped")]
    print()
    print("=" * 74)
    summary = f"SCREEN SUMMARY: {len(passes)} of {len(rows)} ticker(s) passed"
    if skipped:
        summary += f", {len(skipped)} skipped (incomplete data - re-run)"
    print(summary)
    for symbol, earnings, rating in rows:
        if rating == "Recommended":
            mark = "PASS"
        elif rating.startswith("Skipped"):
            mark = "SKIP"
        else:
            mark = "FAIL"
        print(f"  {mark}  {symbol:<6} {rating}")
    for symbol, earnings in passes:
        print(
            f"  next: python main.py enter {symbol} "
            f"--earnings {earnings or 'YYYY-MM-DD'}"
        )
    print("=" * 74)
    return 0


def cmd_enter(args, client=None, cfg=DEFAULTS, input_fn=input, print_fn=print):
    """The full gated entry flow for one ticker: screen -> ticket -> risk
    checks -> typed APPROVAL -> exit rules + typed ARMING -> paper submit."""
    try:
        earnings = date.fromisoformat(args.earnings)
    except ValueError:
        print_fn(f"bad --earnings date {args.earnings!r} (need YYYY-MM-DD)")
        return 2

    own_conn = client is None
    if own_conn:
        # readonly=False so the post-approval submission can route; nothing
        # is placed before the typed gates.
        client = _connect_or_report(args, readonly=False)
        if client is None:
            return 1
    try:
        out = run_entry(
            client, args.symbol, cfg=cfg, earnings_date=earnings,
            input_fn=input_fn, print_fn=print_fn,
        )
    finally:
        if own_conn:
            client.disconnect()
    return 0 if out.entered else 1


def cmd_monitor(args, client=None, cfg=DEFAULTS, input_fn=input, print_fn=print):
    """The persistent exit-monitor loop, starting with the reconcile of any
    time exit that came due while the monitor was down."""
    own_conn = client is None
    if own_conn:
        # readonly=False so armed/confirmed exits can route; every order
        # still passes place_order's paper-port re-check.
        client = _connect_or_report(args, readonly=False)
        if client is None:
            return 1
    try:
        run_monitor(
            client, cfg, input_fn=input_fn, print_fn=print_fn,
            max_cycles=1 if args.once else None,
        )
    except KeyboardInterrupt:
        print_fn(
            "\nexit monitor stopped (nothing is left resting: unfilled exits "
            "are cancelled at each poll timeout)"
        )
    finally:
        if own_conn:
            client.disconnect()
    return 0


# ---------------------------------------------------------------- entrypoint

def build_parser():
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--host", default=None)
    common.add_argument(
        "--port", type=int, default=None,
        help="paper ports only: 7497 (TWS) / 4002 (Gateway); default 7497",
    )
    common.add_argument(
        "--data-type", type=int, choices=[1, 3, 4], default=None,
        help="1=live (default), 3=delayed, 4=delayed-frozen",
    )

    parser = argparse.ArgumentParser(
        prog="main.py",
        description=(
            "Earnings volatility trading tool (PAPER ONLY). Screens tickers, "
            "enters ATM calendar spreads behind typed approval + arming, and "
            "automatically exits armed positions. See README.md."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser(
        "check", parents=[common],
        help="connection/data diagnostics for one ticker (read-only)",
    )
    p.add_argument("symbol", help="ticker to diagnose")

    p = sub.add_parser(
        "screen", parents=[common],
        help="batch-screen tickers, printing pass/fail per ticker (read-only)",
    )
    p.add_argument("symbols", nargs="*", help="ticker(s) to screen")
    p.add_argument(
        "--earnings", default=None,
        help="earnings date YYYY-MM-DD for every symbol without its own date",
    )
    p.add_argument(
        "--watchlist", default=None,
        help="file of 'SYMBOL [YYYY-MM-DD]' lines ('#' comments allowed)",
    )

    p = sub.add_parser(
        "enter", parents=[common],
        help="full entry flow: typed approval + arming, then paper submit",
    )
    p.add_argument("symbol", help="ticker to enter")
    p.add_argument(
        "--earnings", required=True,
        help="earnings date YYYY-MM-DD (required: the time exit keys off it)",
    )

    p = sub.add_parser(
        "monitor", parents=[common],
        help="exit monitor loop (auto-closes ARMED positions only)",
    )
    p.add_argument(
        "--once", action="store_true",
        help="one reconcile + check pass, then exit",
    )
    return parser


def main(argv=None):
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.port is not None and args.port not in PAPER_PORTS:
        allowed = ", ".join(f"{p} ({name})" for p, name in PAPER_PORTS.items())
        parser.error(
            f"port {args.port} refused: this tool is PAPER ONLY. "
            f"Allowed ports: {allowed}."
        )
    handlers = {
        "check": cmd_check, "screen": cmd_screen,
        "enter": cmd_enter, "monitor": cmd_monitor,
    }
    return handlers[args.command](args)


if __name__ == "__main__":
    raise SystemExit(main())
