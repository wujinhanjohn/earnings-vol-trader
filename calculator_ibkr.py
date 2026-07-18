"""
Earnings volatility screener - Interactive Brokers edition (v2).

Port of the original yfinance calculator to the IBKR API via ib_async,
now with a CLI, diagnostics, logging, and a testable core.

Modes
-----
GUI (original workflow):        python calculator_ibkr.py
Terminal screen (1+ tickers):   python calculator_ibkr.py AAPL MSFT NVDA
Connection/data diagnostics:    python calculator_ibkr.py --check AAPL
Options:                        --host 127.0.0.1  --port 7497  --data-type 1

Same three gates and thresholds as the original:

  avg_volume     30-day average share volume        >= 1,500,000
  iv30_rv30      30d implied vol / Yang-Zhang RV    >= 1.25
  ts_slope_0_45  IV term-structure slope to 45 DTE  <= -0.00406

Prerequisites
-------------
1. IB Gateway or Trader Workstation running and logged in
   (paper account strongly recommended).
2. API enabled in TWS/Gateway: File > Global Configuration > API >
   Settings > "Enable ActiveX and Socket Clients". Ports:
       TWS paper: 7497      TWS live: 7496
       Gateway paper: 4002  Gateway live: 4001
3. US options market-data permissions (OPRA). The default
   MARKET_DATA_TYPE = 1 (live) is required for option greeks: they arrive
   only on streaming live requests (see debug_greeks.py / README).

First run: `python calculator_ibkr.py --check AAPL` and compare the
reported 30-day average volume against any quote site to confirm
VOLUME_LOT_SIZE is right for your account.

The connection is opened read-only: this script can never place orders.

DISCLAIMER:
This software is provided solely for educational and research purposes.
It is not intended to provide investment advice, and no investment
recommendations are made herein. The developers are not financial advisors
and accept no responsibility for any financial decisions or losses
resulting from the use of this software. Always consult a professional
financial advisor before making any investment decisions.
"""

import argparse
import logging
import threading
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
from scipy.interpolate import interp1d

from ib_async import Stock, Option

from ibkr_client import HOST, MARKET_DATA_TYPE, PORT, IBKRClient, _valid  # noqa: F401

# ------------------------------------------------------------------ settings

# IBKR historical bars have traditionally reported US stock volume in lots
# of 100 shares. Run --check once and compare against a quote site;
# if the adjusted figure is ~100x too HIGH, set this to 1.
VOLUME_LOT_SIZE = 1

ATM_STRIKE_ATTEMPTS = 3    # nearest strikes to try when qualifying ATM pairs

MIN_AVG_VOLUME = 1_500_000
MIN_IV30_RV30 = 1.25
MAX_TS_SLOPE = -0.00406

# Distinct refusal prefix for a screen ABORTED on partial greeks data
# (some screened expirations resolved, others did not - a transient IBKR
# condition). Consumers (main.py screen) key on this prefix to report the
# ticker as SKIPPED, never as gate-FAILED: a verdict was never computed.
INCOMPLETE_GREEKS_PREFIX = "Refused: incomplete option greeks"

LOG_FILE = "screener.log"
logger = logging.getLogger("screener")


def _setup_logging():
    if logger.handlers:
        return
    logger.setLevel(logging.INFO)
    handler = logging.FileHandler(LOG_FILE)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    logger.addHandler(handler)


# ------------------------------------------------- analytics (unchanged math)

def filter_expirations(expirations):
    """Sort IB-style 'YYYYMMDD' expirations and keep everything after today,
    up to and including the first expiry 45+ calendar days out.
    Returns datetime.date objects."""
    today = datetime.today().date()
    cutoff = today + timedelta(days=45)

    dates = sorted(datetime.strptime(e, "%Y%m%d").date() for e in expirations)

    selected = []
    for d in dates:
        if d <= today:
            continue
        selected.append(d)
        if d >= cutoff:
            return selected

    raise ValueError("No expiration date 45 or more days in the future found.")


def yang_zhang(price_data, window=30, trading_periods=252, return_last_only=True):
    log_ho = (price_data["High"] / price_data["Open"]).apply(np.log)
    log_lo = (price_data["Low"] / price_data["Open"]).apply(np.log)
    log_co = (price_data["Close"] / price_data["Open"]).apply(np.log)

    log_oc = (price_data["Open"] / price_data["Close"].shift(1)).apply(np.log)
    log_oc_sq = log_oc**2

    log_cc = (price_data["Close"] / price_data["Close"].shift(1)).apply(np.log)
    log_cc_sq = log_cc**2

    rs = log_ho * (log_ho - log_co) + log_lo * (log_lo - log_co)

    close_vol = log_cc_sq.rolling(window=window, center=False).sum() * (
        1.0 / (window - 1.0)
    )
    open_vol = log_oc_sq.rolling(window=window, center=False).sum() * (
        1.0 / (window - 1.0)
    )
    window_rs = rs.rolling(window=window, center=False).sum() * (
        1.0 / (window - 1.0)
    )

    k = 0.34 / (1.34 + ((window + 1) / (window - 1)))
    result = (open_vol + k * close_vol + (1 - k) * window_rs).apply(np.sqrt) * np.sqrt(
        trading_periods
    )

    if return_last_only:
        return result.iloc[-1]
    return result.dropna()


def build_term_structure(days, ivs):
    days = np.array(days)
    ivs = np.array(ivs)

    sort_idx = days.argsort()
    days = days[sort_idx]
    ivs = ivs[sort_idx]

    spline = interp1d(days, ivs, kind="linear", fill_value="extrapolate")

    def term_spline(dte):
        if dte < days[0]:
            return float(ivs[0])
        elif dte > days[-1]:
            return float(ivs[-1])
        else:
            return float(spline(dte))

    return term_spline


# ---------------------------------------------------------------- primitives
# (_valid lives in ibkr_client and is re-exported above for existing callers)

def _bars_to_df(bars):
    """Daily bars -> DataFrame with the column names yang_zhang expects."""
    return pd.DataFrame(
        {
            "Open": [b.open for b in bars],
            "High": [b.high for b in bars],
            "Low": [b.low for b in bars],
            "Close": [b.close for b in bars],
            "Volume": [b.volume for b in bars],
        }
    )


def _iv_source(ticker):
    """Best available implied vol from a snapshot, with its source label.
    Falls back: model greeks -> mid of bid/ask greeks -> last-trade greeks."""
    if ticker is None:
        return None, "none"
    mg = ticker.modelGreeks
    if mg and _valid(mg.impliedVol):
        return mg.impliedVol, "model"
    bg, ag = ticker.bidGreeks, ticker.askGreeks
    if bg and ag and _valid(bg.impliedVol) and _valid(ag.impliedVol):
        return (bg.impliedVol + ag.impliedVol) / 2.0, "bid/ask"
    lg = ticker.lastGreeks
    if lg and _valid(lg.impliedVol):
        return lg.impliedVol, "last"
    return None, "none"


def _mid_price(ticker):
    """Bid/ask midpoint, falling back to marketPrice() (last/close) so the
    expected-move still resolves outside market hours."""
    if ticker is None:
        return None
    if _valid(ticker.bid) and _valid(ticker.ask):
        return (ticker.bid + ticker.ask) / 2.0
    mp = ticker.marketPrice()
    return mp if _valid(mp) else None


# --------------------------------------------------------------- IBKR access

def _new_ib_connection(host=None, port=None, data_type=None):
    """Connect to TWS/Gateway read-only via IBKRClient (paper ports only).
    Returns a connected IBKRClient."""
    return IBKRClient(host=host, port=port, data_type=data_type).connect()


def _as_client(ib):
    """Accept either an IBKRClient or a raw IB-like object (FakeIB in tests)
    and return an IBKRClient wrapping it."""
    return ib if isinstance(ib, IBKRClient) else IBKRClient(ib=ib)


def _qualify_atm_pairs(client, symbol, exp_dates, strikes, spot, trading_class):
    """One near-ATM (call, put) pair per expiration.

    First pass batch-qualifies the nearest strike for every expiry in a
    single round trip; expiries where a leg fails fall back to the next
    nearest strikes (the union strike list can contain strikes that don't
    exist for a particular expiry)."""
    ranked = sorted(strikes, key=lambda s: abs(s - spot))[:ATM_STRIKE_ATTEMPTS]
    if not ranked:
        return {}

    candidates, batch = {}, []
    for exp in exp_dates:
        exp_str = exp.strftime("%Y%m%d")
        c = Option(symbol, exp_str, ranked[0], "C", "SMART", tradingClass=trading_class)
        p = Option(symbol, exp_str, ranked[0], "P", "SMART", tradingClass=trading_class)
        candidates[exp] = (c, p)
        batch += [c, p]
    client.qualify(*batch)

    pairs = {}
    for exp, (c, p) in candidates.items():
        if c.conId and p.conId:
            pairs[exp] = (c, p)
            continue
        exp_str = exp.strftime("%Y%m%d")
        for strike in ranked[1:]:
            c2 = Option(symbol, exp_str, strike, "C", "SMART", tradingClass=trading_class)
            p2 = Option(symbol, exp_str, strike, "P", "SMART", tradingClass=trading_class)
            client.qualify(c2, p2)
            if c2.conId and p2.conId:
                pairs[exp] = (c2, p2)
                break
    return pairs


# ------------------------------------------------------------------ screener

def _rating(r):
    if r["avg_volume_pass"] and r["iv30_rv30_pass"] and r["ts_slope_pass"]:
        return "Recommended"
    if r["ts_slope_pass"] and (r["avg_volume_pass"] != r["iv30_rv30_pass"]):
        return "Consider"
    return "Avoid"


def compute_recommendation(symbol, ib=None, host=None, port=None, data_type=None):
    """Screen one ticker. Returns a result dict, or an error string.

    Pass an existing `ib` connection to reuse it (batch mode / tests) -
    either an IBKRClient or a raw IB-like object; otherwise a connection
    is opened and closed for this call."""
    symbol = symbol.strip().upper()
    if not symbol:
        return "No stock symbol provided."

    _setup_logging()
    own_conn = ib is None
    client = None
    try:
        if own_conn:
            try:
                client = _new_ib_connection(host, port, data_type)
            except Exception as e:
                msg = (
                    f"Error: could not connect to TWS/IB Gateway on "
                    f"{host or HOST}:{port or PORT} ({e}). Is it running, "
                    "logged in, and is the API enabled?"
                )
                logger.warning("%s: %s", symbol, msg)
                return msg
        else:
            client = _as_client(ib)

        stock = Stock(symbol, "SMART", "USD")
        if not client.qualify(stock):
            return f"Error: could not resolve stock symbol '{symbol}'."

        chains = client.sec_def_opt_params(stock)
        chain = next((c for c in chains if c.exchange == "SMART"), None)
        if chain is None or not chain.expirations or not chain.strikes:
            return f"Error: No options found for stock symbol '{symbol}'."

        try:
            exp_dates = filter_expirations(chain.expirations)
        except ValueError:
            return "Error: Not enough option data (no expiration 45+ days out)."

        try:
            underlying_price = client.spot_price(stock)
        except Exception:
            return "Error: Unable to retrieve underlying stock price."

        pairs = _qualify_atm_pairs(
            client, symbol, exp_dates, sorted(chain.strikes),
            underlying_price, chain.tradingClass,
        )
        if not pairs:
            return "Error: could not qualify any ATM option contracts."

        contracts = [c for pair in pairs.values() for c in pair]
        tickers = {t.contract.conId: t for t in client.snapshot_tickers(*contracts)}

        today = datetime.today().date()
        atm_iv, straddle = {}, None
        for i, (exp, (call, put)) in enumerate(sorted(pairs.items())):
            call_iv, _ = _iv_source(tickers.get(call.conId))
            put_iv, _ = _iv_source(tickers.get(put.conId))
            if call_iv is None or put_iv is None:
                continue
            atm_iv[exp] = (call_iv + put_iv) / 2.0

            if i == 0:
                call_mid = _mid_price(tickers.get(call.conId))
                put_mid = _mid_price(tickers.get(put.conId))
                if call_mid is not None and put_mid is not None:
                    straddle = call_mid + put_mid

        if not atm_iv:
            return (
                "Error: no option greeks received. Check market data permissions "
                "(delayed data must be enabled, or subscribe to OPRA)."
            )

        # HARD FAIL on partial greeks: IV30 and the 45-DTE slope computed
        # from whichever expirations happened to resolve give the same
        # stock different gate verdicts run to run (measured: 1-6 of 11
        # expirations missing in roughly half of live runs). A verdict is
        # only ever produced from the COMPLETE screened term structure.
        missing = [exp for exp in sorted(pairs) if exp not in atm_iv]
        if missing:
            missing_txt = ", ".join(
                f"{exp.isoformat()} ({(exp - today).days} DTE)" for exp in missing
            )
            msg = (
                f"{INCOMPLETE_GREEKS_PREFIX}: {len(missing)} of {len(pairs)} "
                f"screened expiration(s) returned no usable IV ({missing_txt}); "
                "refusing to compute gate values on a partial term structure. "
                "This is a transient IBKR data condition - re-run the screen."
            )
            logger.warning("%s screen ABORTED (not gate-failed): %s", symbol, msg)
            return msg

        dtes = [(exp - today).days for exp in atm_iv]
        ivs = list(atm_iv.values())
        term_spline = build_term_structure(dtes, ivs)

        denom = 45 - dtes[0]
        ts_slope_0_45 = (
            (term_spline(45) - term_spline(dtes[0])) / denom if denom else 0.0
        )

        bars = client.historical_bars(stock, duration="3 M")
        if not bars or len(bars) < 31:
            return "Error: not enough price history (need 31+ daily bars)."
        price_history = _bars_to_df(bars)
        price_history["Volume"] = price_history["Volume"] * VOLUME_LOT_SIZE

        rv30 = yang_zhang(price_history)
        if not _valid(rv30):
            return "Error: could not compute realized volatility from history."
        iv30_rv30 = term_spline(30) / rv30
        avg_volume = price_history["Volume"].rolling(30).mean().dropna().iloc[-1]
        expected_move = (
            str(round(straddle / underlying_price * 100, 2)) + "%" if straddle else None
        )

        result = {
            "symbol": symbol,
            "spot": round(float(underlying_price), 2),
            "avg_volume": float(avg_volume),
            "avg_volume_pass": bool(avg_volume >= MIN_AVG_VOLUME),
            "iv30_rv30": float(iv30_rv30),
            "iv30_rv30_pass": bool(iv30_rv30 >= MIN_IV30_RV30),
            "ts_slope_0_45": float(ts_slope_0_45),
            "ts_slope_pass": bool(ts_slope_0_45 <= MAX_TS_SLOPE),
            "expected_move": expected_move,
        }
        result["rating"] = _rating(result)
        logger.info(
            "%s -> %s | vol=%.0f iv/rv=%.2f slope=%.5f move=%s",
            symbol, result["rating"], result["avg_volume"],
            result["iv30_rv30"], result["ts_slope_0_45"], expected_move,
        )
        return result

    except Exception as e:
        logger.warning("%s failed: %s: %s", symbol, type(e).__name__, e)
        return f"Error: {type(e).__name__}: {e}"
    finally:
        if own_conn and client is not None:
            client.disconnect()


# ----------------------------------------------------------------- CLI modes

def _print_result(res):
    if isinstance(res, str):
        print(res)
        return
    print(
        f"\n{res['symbol']}  ->  {res['rating']}"
        f"    (spot {res['spot']}, expected move {res['expected_move']})"
    )
    print(
        f"  avg_volume     {'PASS' if res['avg_volume_pass'] else 'FAIL'}"
        f"   {res['avg_volume']:>14,.0f}"
    )
    print(
        f"  iv30_rv30      {'PASS' if res['iv30_rv30_pass'] else 'FAIL'}"
        f"   {res['iv30_rv30']:>14.2f}"
    )
    print(
        f"  ts_slope_0_45  {'PASS' if res['ts_slope_pass'] else 'FAIL'}"
        f"   {res['ts_slope_0_45']:>14.5f}"
    )


def run_cli(symbols, args):
    _setup_logging()
    try:
        client = _new_ib_connection(args.host, args.port, args.data_type)
    except Exception as e:
        print(
            f"Could not connect to TWS/IB Gateway on "
            f"{args.host or HOST}:{args.port or PORT}: {e}"
        )
        print("Is it running, logged in, and is the API enabled?")
        return 1
    try:
        for sym in symbols:
            _print_result(compute_recommendation(sym, ib=client))
    finally:
        client.disconnect()
    return 0


def run_check(symbol, args):
    """Connection + data diagnostics for one ticker: verifies every input the
    screener depends on and prints raw numbers to eyeball against a quote site."""
    _setup_logging()
    symbol = symbol.strip().upper()
    print(f"-- IBKR diagnostics for {symbol} --")
    try:
        client = _new_ib_connection(args.host, args.port, args.data_type)
    except Exception as e:
        print(f"CONNECT   FAIL  {args.host or HOST}:{args.port or PORT} ({e})")
        print("Is TWS/IB Gateway running, logged in, with the API enabled?")
        return 1
    print(
        f"CONNECT   OK    {args.host or HOST}:{args.port or PORT} "
        f"(data type {args.data_type or MARKET_DATA_TYPE}, read-only)"
    )
    try:
        stock = Stock(symbol, "SMART", "USD")
        if not client.qualify(stock):
            print(f"SYMBOL    FAIL  could not resolve '{symbol}'")
            return 1
        print(f"SYMBOL    OK    conId {stock.conId}")

        spot = client.spot_price(stock)
        print(f"SPOT      OK    {spot:.2f}")

        chains = client.sec_def_opt_params(stock)
        chain = next((c for c in chains if c.exchange == "SMART"), None)
        if chain is None or not chain.expirations:
            print("OPTIONS   FAIL  no option chain")
            return 1
        exp_dates = filter_expirations(chain.expirations)
        print(
            f"OPTIONS   OK    {len(chain.expirations)} expirations, "
            f"screening {len(exp_dates)} (out to first >= 45 DTE)"
        )

        pairs = _qualify_atm_pairs(
            client, symbol, exp_dates, sorted(chain.strikes), spot, chain.tradingClass
        )
        contracts = [c for pair in pairs.values() for c in pair]
        tickers = (
            {t.contract.conId: t for t in client.snapshot_tickers(*contracts)}
            if contracts else {}
        )
        today = datetime.today().date()
        for exp, (call, put) in sorted(pairs.items()):
            civ, csrc = _iv_source(tickers.get(call.conId))
            piv, psrc = _iv_source(tickers.get(put.conId))
            dte = (exp - today).days
            if civ and piv:
                print(
                    f"GREEKS    OK    {exp} ({dte:>3} DTE)  strike {call.strike:g}  "
                    f"IV {((civ + piv) / 2):.4f}  (call:{csrc} put:{psrc})"
                )
            else:
                print(
                    f"GREEKS    MISS  {exp} ({dte:>3} DTE)  strike {call.strike:g}  "
                    f"(call:{csrc} put:{psrc})"
                )
        if pairs:
            first_exp = min(pairs)
            call, put = pairs[first_exp]
            cm = _mid_price(tickers.get(call.conId))
            pm = _mid_price(tickers.get(put.conId))
            ok = cm is not None and pm is not None
            print(f"STRADDLE  {'OK  ' if ok else 'MISS'}  call mid {cm}, put mid {pm}")

        bars = client.historical_bars(stock, duration="3 M")
        if not bars:
            print("HISTORY   FAIL  no daily bars")
            return 1
        df = _bars_to_df(bars)
        raw_avg = df["Volume"].rolling(30).mean().dropna().iloc[-1]
        print(f"HISTORY   OK    {len(bars)} daily bars, last close {bars[-1].close}")
        print(
            f"VOLUME    raw 30d avg: {raw_avg:,.0f}   "
            f"x{VOLUME_LOT_SIZE} (current setting): {raw_avg * VOLUME_LOT_SIZE:,.0f}"
        )
        print(
            f"          Compare the x{VOLUME_LOT_SIZE} figure with a quote site's "
            f"30-day average volume for {symbol}."
        )
        print("          If it's ~100x too HIGH, set VOLUME_LOT_SIZE = 1 at the top of this file.")
        return 0
    except Exception as e:
        print(f"ERROR     {type(e).__name__}: {e}")
        return 1
    finally:
        client.disconnect()


# ----------------------------------------------------------------------- GUI

def gui(args=None):
    import FreeSimpleGUI as sg  # imported here so CLI/tests run headless

    host = getattr(args, "host", None)
    port = getattr(args, "port", None)
    data_type = getattr(args, "data_type", None)

    title_colors = {
        "Recommended": "#006600",
        "Consider": "#ff9900",
        "Avoid": "#800000",
    }

    main_layout = [
        [sg.Text("Enter Stock Symbol:"), sg.Input(key="stock", size=(20, 1), focus=True)],
        [sg.Button("Submit", bind_return_key=True), sg.Button("Exit")],
        [sg.Text("", key="recommendation", size=(60, 1))],
    ]
    window = sg.Window("Earnings Position Checker (IBKR)", main_layout)

    while True:
        event, values = window.read()
        if event in (sg.WINDOW_CLOSED, "Exit"):
            break

        if event == "Submit":
            window["recommendation"].update("")
            symbol = values.get("stock", "")

            loading_layout = [
                [sg.Text("Contacting IBKR...", key="loading", justification="center")]
            ]
            loading_window = sg.Window(
                "Loading", loading_layout, modal=True, finalize=True, size=(275, 200)
            )

            result_holder = {}

            def worker():
                try:
                    result_holder["result"] = compute_recommendation(
                        symbol, host=host, port=port, data_type=data_type
                    )
                except Exception as e:
                    result_holder["error"] = str(e)

            thread = threading.Thread(target=worker, daemon=True)
            thread.start()
            while thread.is_alive():
                event_load, _ = loading_window.read(timeout=100)
                if event_load == sg.WINDOW_CLOSED:
                    break
            thread.join(timeout=1)
            loading_window.close()

            result = result_holder.get("result")
            error = result_holder.get("error")

            if error:
                window["recommendation"].update(f"Error: {error}")
            elif isinstance(result, str):
                window["recommendation"].update(result)
            elif isinstance(result, dict):
                r = result
                title = r["rating"]
                result_layout = [
                    [sg.Text(title, text_color=title_colors[title], font=("Helvetica", 16))],
                    [sg.Text(
                        f"avg_volume: {'PASS' if r['avg_volume_pass'] else 'FAIL'}"
                        f"  ({r['avg_volume']:,.0f})",
                        text_color="#006600" if r["avg_volume_pass"] else "#800000",
                    )],
                    [sg.Text(
                        f"iv30_rv30: {'PASS' if r['iv30_rv30_pass'] else 'FAIL'}"
                        f"  ({r['iv30_rv30']:.2f})",
                        text_color="#006600" if r["iv30_rv30_pass"] else "#800000",
                    )],
                    [sg.Text(
                        f"ts_slope_0_45: {'PASS' if r['ts_slope_pass'] else 'FAIL'}"
                        f"  ({r['ts_slope_0_45']:.5f})",
                        text_color="#006600" if r["ts_slope_pass"] else "#800000",
                    )],
                    [sg.Text(f"Expected Move: {r['expected_move']}", text_color="blue")],
                    [sg.Button("OK")],
                ]
                result_window = sg.Window(
                    "Recommendation", result_layout, modal=True, finalize=True,
                    size=(340, 240),
                )
                while True:
                    ev, _ = result_window.read(timeout=100)
                    if ev in (sg.WINDOW_CLOSED, "OK"):
                        break
                result_window.close()

    window.close()


# ---------------------------------------------------------------- entrypoint

def main(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "Earnings volatility screener (IBKR). "
            "No symbols -> GUI; symbols -> terminal output."
        )
    )
    parser.add_argument("symbols", nargs="*", help="ticker(s) to screen in the terminal")
    parser.add_argument(
        "--check", metavar="SYMBOL",
        help="run connection/data diagnostics for one ticker",
    )
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument(
        "--data-type", type=int, choices=[1, 3, 4], default=None,
        help="1=live (default), 3=delayed, 4=delayed-frozen",
    )
    args = parser.parse_args(argv)

    if args.check:
        return run_check(args.check, args)
    if args.symbols:
        return run_cli([s.upper() for s in args.symbols], args)
    gui(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
