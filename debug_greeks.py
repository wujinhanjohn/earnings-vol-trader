"""Standalone market-data diagnostic for the greeks/quotes problem.

Symptom: TWS shows the AAPL option chain fine (bid/ask, ATM IV ~29.6%),
but API snapshots return modelGreeks=None and bid/ask=None for every
option contract, with IBKR errors 10089 (stock) / 10091 (options):
"Part of requested market data requires additional subscription for API."

This script connects to PAPER TWS (port 7497, read-only) and, for a single
AAPL ATM call, tries five market-data request variants in sequence,
printing the full raw ticker and every IBKR error for each:

  1. reqMarketDataType(1)  live            + reqTickers (snapshot)
  2. reqMarketDataType(3)  delayed         + reqTickers (snapshot)
  3. reqMarketDataType(4)  delayed-frozen  + reqTickers (snapshot)  <- current behavior
  4. reqMarketDataType(1)  live + streaming reqMktData genericTickList='106',
     polling up to ~10s for modelGreeks to arrive
  5. same as 4 but genericTickList=''

Hypotheses under test:
  (a) the account now has a live OPRA entitlement, so delayed requests
      (types 3/4) are refused with 10089/10091;
  (b) reqTickers issues a snapshot, and option computation ticks
      (modelGreeks) usually need a streaming reqMktData plus a wait.

Read-only diagnostics: no orders are constructed or placed anywhere here.
"""

import math
from datetime import datetime

from ib_async import Option, Stock

from ibkr_client import IBKRClient, _valid

SYMBOL = "AAPL"
STREAM_WAIT_SECONDS = 15

# Errors captured from ib.errorEvent, cleared before each variant.
errors = []


def on_error(*args):
    """Collect IBKR errors. Signature varies across ib_async versions, so
    parse positionally: reqId first, then the first int is the error code."""
    req_id = args[0] if args else None
    code = next((a for a in args[1:] if isinstance(a, int)), None)
    msg = next((a for a in args[1:] if isinstance(a, str)), "")
    errors.append((req_id, code, msg))
    print(f"    [errorEvent] reqId={req_id} code={code} msg={msg}")


def fmt(x):
    if x is None:
        return "None"
    if isinstance(x, float) and math.isnan(x):
        return "nan"
    return f"{x}"


def greeks_line(name, g):
    if g is None:
        return f"    {name:<12} None"
    return (
        f"    {name:<12} impliedVol={fmt(g.impliedVol)} delta={fmt(g.delta)} "
        f"gamma={fmt(g.gamma)} vega={fmt(g.vega)} theta={fmt(g.theta)} "
        f"undPrice={fmt(g.undPrice)}"
    )


def usable_iv(ticker):
    """Best usable implied vol on the ticker: model, then bid/ask mid, then last."""
    if ticker is None:
        return None, "none"
    mg = ticker.modelGreeks
    if mg and _valid(mg.impliedVol):
        return mg.impliedVol, "modelGreeks"
    bg, ag = ticker.bidGreeks, ticker.askGreeks
    if bg and ag and _valid(bg.impliedVol) and _valid(ag.impliedVol):
        return (bg.impliedVol + ag.impliedVol) / 2.0, "bid/askGreeks"
    lg = ticker.lastGreeks
    if lg and _valid(lg.impliedVol):
        return lg.impliedVol, "lastGreeks"
    return None, "none"


def dump_ticker(ticker):
    if ticker is None:
        print("    ticker is None")
        return
    print(f"    marketDataType(ack on ticker) = {fmt(ticker.marketDataType)}")
    print(
        f"    bid={fmt(ticker.bid)} ask={fmt(ticker.ask)} last={fmt(ticker.last)} "
        f"close={fmt(ticker.close)} volume={fmt(ticker.volume)}"
    )
    print(f"    impliedVolatility (tick 106 field) = "
          f"{fmt(getattr(ticker, 'impliedVolatility', None))}")
    print(greeks_line("modelGreeks", ticker.modelGreeks))
    print(greeks_line("bidGreeks", ticker.bidGreeks))
    print(greeks_line("askGreeks", ticker.askGreeks))
    print(greeks_line("lastGreeks", ticker.lastGreeks))
    iv, src = usable_iv(ticker)
    print(f"    usable impliedVol: {fmt(iv)} (source: {src})")
    print(f"    raw ticker repr:\n      {ticker!r}")


def populated_fields(ticker):
    """Short one-line status of which fields hold usable values."""
    if ticker is None:
        return "no ticker"
    parts = []
    for name in ("bid", "ask", "last", "close", "impliedVolatility"):
        if _valid(getattr(ticker, name, None)):
            parts.append(name)
    for name in ("modelGreeks", "bidGreeks", "askGreeks", "lastGreeks"):
        g = getattr(ticker, name)
        if g is not None:
            iv_ok = _valid(g.impliedVol)
            parts.append(f"{name}(iv={'ok' if iv_ok else fmt(g.impliedVol)})")
    return ", ".join(parts) if parts else "nothing populated"


def set_data_type(ib, data_type):
    print(f"    calling reqMarketDataType({data_type})")
    ib.reqMarketDataType(data_type)
    ib.sleep(1)  # let TWS acknowledge / switch before the request goes out


def run_snapshot_variant(ib, contracts, data_type, label):
    """contracts: list of (name, contract). Returns {name: (iv, src)}."""
    print(f"\n=== VARIANT: {label} ===")
    errors.clear()
    set_data_type(ib, data_type)
    results = {}
    for name, contract in contracts:
        print(f"  -- {name}: reqTickers (snapshot) --")
        try:
            tickers = ib.reqTickers(contract)
            ticker = tickers[0] if tickers else None
        except Exception as e:
            print(f"    reqTickers raised: {type(e).__name__}: {e}")
            ticker = None
        ib.sleep(1)  # drain any late error messages
        dump_ticker(ticker)
        results[name] = usable_iv(ticker)
    print(f"    errors during variant: {errors or 'none'}")
    return results


def run_streaming_variant(ib, contracts, generic_ticks, label):
    """contracts: list of (name, contract). Streams all at once, polls up to
    STREAM_WAIT_SECONDS printing arrivals each second. Returns {name: (iv, src)}."""
    print(f"\n=== VARIANT: {label} ===")
    errors.clear()
    set_data_type(ib, 1)
    tickers = {}
    for name, contract in contracts:
        print(
            f"    {name}: reqMktData(genericTickList='{generic_ticks}', snapshot=False)"
        )
        tickers[name] = ib.reqMktData(
            contract, generic_ticks, snapshot=False, regulatorySnapshot=False
        )
    try:
        for second in range(1, STREAM_WAIT_SECONDS + 1):
            ib.sleep(1)
            for name, ticker in tickers.items():
                print(f"    t={second:>2}s  {name:<7} {populated_fields(ticker)}")
        for name, ticker in tickers.items():
            print(f"  -- {name}: final state after {STREAM_WAIT_SECONDS}s --")
            dump_ticker(ticker)
        print(f"    errors during variant: {errors or 'none'}")
    finally:
        for _, contract in contracts:
            ib.cancelMktData(contract)
        ib.sleep(1)
    return {name: usable_iv(t) for name, t in tickers.items()}


def pick_atm_contract(client, ib):
    """Qualify AAPL, find spot via last daily close (immune to the market-data
    problem being diagnosed), and qualify the nearest-strike front-month call.
    Returns (stock, option)."""
    stock = Stock(SYMBOL, "SMART", "USD")
    if not client.qualify(stock):
        raise SystemExit(f"could not qualify stock {SYMBOL}")
    print(f"stock qualified: conId={stock.conId}")

    spot = None
    for attempt in range(3):
        try:
            bars = client.historical_bars(stock, duration="2 D")
        except Exception as e:
            print(f"    historical_bars raised: {type(e).__name__}: {e}")
            bars = None
        if bars:
            spot = bars[-1].close
            print(f"spot via last daily close: {spot}")
            break
        print(f"    no historical bars (attempt {attempt + 1}/3), retrying in 3s")
        ib.sleep(3)
    if spot is None:
        # Last resort: snapshot the stock in each data type and take any
        # usable price so the diagnostic can still pick an ATM strike.
        for dt in (1, 3, 4):
            set_data_type(ib, dt)
            [tkr] = ib.reqTickers(stock)
            mp = tkr.marketPrice()
            for candidate in (mp, tkr.close, tkr.last):
                if _valid(candidate):
                    spot = candidate
                    print(f"spot via stock snapshot (data type {dt}): {spot}")
                    break
            if spot is not None:
                break
    if spot is None:
        raise SystemExit("could not determine spot from history or snapshots")

    chains = client.sec_def_opt_params(stock)
    chain = next((c for c in chains if c.exchange == "SMART"), None)
    if chain is None:
        raise SystemExit("no SMART option chain")

    today = datetime.today().date()
    expirations = sorted(
        e for e in chain.expirations
        if datetime.strptime(e, "%Y%m%d").date() > today
    )
    if not expirations:
        raise SystemExit("no future expirations")
    front = expirations[0]

    for strike in sorted(chain.strikes, key=lambda s: abs(s - spot))[:5]:
        opt = Option(SYMBOL, front, strike, "C", "SMART",
                     tradingClass=chain.tradingClass)
        client.qualify(opt)
        if opt.conId:
            print(
                f"option qualified: {SYMBOL} {front} {strike}C "
                f"conId={opt.conId} tradingClass={chain.tradingClass}"
            )
            return stock, opt
    raise SystemExit("could not qualify any near-ATM call")


def main():
    print(f"-- debug_greeks: {SYMBOL} market-data variants --")
    print(f"run time: {datetime.now()}")

    # data_type here only sets the initial mode; each variant overrides it.
    client = IBKRClient(port=7497, data_type=1, readonly=True).connect()
    ib = client.ib
    ib.errorEvent += on_error
    try:
        print(f"managedAccounts: {ib.managedAccounts()}")
        print(f"serverVersion: {ib.client.serverVersion()}")

        stock, option = pick_atm_contract(client, ib)
        contracts = [("stock", stock), ("option", option)]

        results = {}
        results["1: live + reqTickers"] = run_snapshot_variant(
            ib, contracts, 1, "1) reqMarketDataType(1) live + reqTickers")
        results["2: delayed + reqTickers"] = run_snapshot_variant(
            ib, contracts, 3, "2) reqMarketDataType(3) delayed + reqTickers")
        results["3: delayed-frozen + reqTickers"] = run_snapshot_variant(
            ib, contracts, 4, "3) reqMarketDataType(4) delayed-frozen + reqTickers (current behavior)")
        results["4: live + streaming '106'"] = run_streaming_variant(
            ib, contracts, "106", "4) reqMarketDataType(1) live + streaming reqMktData genericTickList='106'")
        results["5: live + streaming ''"] = run_streaming_variant(
            ib, contracts, "", "5) reqMarketDataType(1) live + streaming reqMktData genericTickList=''")

        print("\n=== SUMMARY (option contract implied vol) ===")
        for label, per_contract in results.items():
            iv, src = per_contract.get("option", (None, "none"))
            status = f"IV={iv:.4f} via {src}" if iv is not None else "NO usable IV"
            print(f"  {label:<35} {status}")
    finally:
        client.disconnect()


if __name__ == "__main__":
    main()
