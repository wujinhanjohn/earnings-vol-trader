"""Tests for calculator_ibkr.py.

Covers the pure analytics plus the full screening pipeline run against a
fake in-memory broker (FakeIB) - i.e. everything except a real IBKR socket.
Run: python3 test_screener.py
"""
import math
from datetime import datetime, timedelta
from types import SimpleNamespace

import numpy as np
import pandas as pd

import calculator_ibkr as calc

TODAY = datetime.today().date()
FMT = "%Y%m%d"


def d(days):
    return TODAY + timedelta(days=days)


# ----------------------------------------------------------- pure analytics

def test_filter_expirations():
    exps = [d(x).strftime(FMT) for x in (0, 7, 14, 30, 50, 80)]
    out = calc.filter_expirations(exps)
    assert out == sorted(out)
    assert (out[0] - TODAY).days == 7, "today must be excluded"
    assert (out[-1] - TODAY).days == 50, "stop at first expiry >= 45d"
    assert len(out) == 4
    try:
        calc.filter_expirations([d(10).strftime(FMT)])
        raise AssertionError("should raise when nothing >= 45d")
    except ValueError:
        pass
    print("filter_expirations OK")


def test_term_structure():
    ts = calc.build_term_structure([7, 14, 30, 50], [0.60, 0.50, 0.42, 0.38])
    assert abs(ts(7) - 0.60) < 1e-9 and abs(ts(50) - 0.38) < 1e-9
    assert abs(ts(3) - 0.60) < 1e-9 and abs(ts(100) - 0.38) < 1e-9, "clamps"
    assert 0.38 < ts(40) < 0.42, "interpolates"
    assert (ts(45) - ts(7)) / (45 - 7) < 0, "backwardation -> negative slope"
    print("build_term_structure OK")


def test_yang_zhang():
    rng = np.random.default_rng(42)
    n = 90
    rets = rng.normal(0, 0.01, n)
    close = 100 * np.exp(np.cumsum(rets))
    openp = np.roll(close, 1) * np.exp(rng.normal(0, 0.002, n))
    openp[0] = 100
    high = np.maximum(openp, close) * np.exp(abs(rng.normal(0, 0.004, n)))
    low = np.minimum(openp, close) * np.exp(-abs(rng.normal(0, 0.004, n)))
    df = pd.DataFrame({"Open": openp, "High": high, "Low": low, "Close": close})
    rv = calc.yang_zhang(df)
    assert 0.05 < rv < 0.5 and not math.isnan(rv)
    print(f"yang_zhang OK (annualized RV = {float(rv):.4f})")


def test_valid():
    assert calc._valid(1.5)
    for bad in (None, float("nan"), -1, 0):
        assert not calc._valid(bad)
    print("_valid OK")


def test_rating():
    base = {"avg_volume_pass": True, "iv30_rv30_pass": True, "ts_slope_pass": True}
    assert calc._rating(base) == "Recommended"
    assert calc._rating({**base, "iv30_rv30_pass": False}) == "Consider"
    assert calc._rating({**base, "avg_volume_pass": False}) == "Consider"
    assert calc._rating({**base, "ts_slope_pass": False}) == "Avoid"
    assert calc._rating(
        {"avg_volume_pass": False, "iv30_rv30_pass": False, "ts_slope_pass": True}
    ) == "Avoid"
    print("_rating OK")


# ------------------------------------------------------------- fake broker

class FakeTicker:
    def __init__(self, contract, bid=float("nan"), ask=float("nan"),
                 model_iv=None):
        self.contract = contract
        self.bid, self.ask = bid, ask
        self.modelGreeks = (
            SimpleNamespace(impliedVol=model_iv) if model_iv else None
        )
        self.bidGreeks = self.askGreeks = self.lastGreeks = None

    def marketPrice(self):
        """Mirrors ib_async 2.1.0 Ticker.marketPrice exactly: last if within
        bid/ask (or no bid/ask), else the midpoint - and NO close fallback.
        The real method returns nan when nothing has streamed; the fake must
        never be more permissive than the broker."""
        last = getattr(self, "last", float("nan"))
        if not math.isnan(self.bid) and not math.isnan(self.ask):
            if self.bid <= last <= self.ask:
                return last
            return (self.bid + self.ask) / 2.0
        return last


class FakeIB:
    """Just enough of ib_async.IB for compute_recommendation."""

    def __init__(self, spot=100.0, exp_days=(7, 14, 30, 50, 80),
                 iv_by_days=None, volume=3_000_000, greeks=True, missing=()):
        self.spot = spot
        self.exps = [d(x).strftime(FMT) for x in exp_days]
        self.strikes = [float(s) for s in range(50, 155, 5)]
        iv_by_days = iv_by_days or {7: 0.60, 14: 0.52, 30: 0.45, 50: 0.40, 80: 0.38}
        self.iv_by_exp = {d(k).strftime(FMT): v for k, v in iv_by_days.items()}
        self.volume = volume
        self.greeks = greeks
        self.missing = set(missing)  # (exp_str, strike) combos that fail to qualify
        self._next_id = 100
        # streaming market-data bookkeeping (leak / line-budget assertions)
        self.mkt_data_active = []    # currently subscribed contracts
        self.mkt_data_requests = 0   # total reqMktData calls
        self.mkt_data_max_active = 0 # high-water mark of simultaneous lines

    def qualifyContracts(self, *contracts):
        out = []
        for c in contracts:
            if getattr(c, "secType", "") == "STK":
                c.conId = 1
                out.append(c)
            else:
                key = (c.lastTradeDateOrContractMonth, float(c.strike))
                if (
                    c.lastTradeDateOrContractMonth in self.exps
                    and float(c.strike) in self.strikes
                    and key not in self.missing
                ):
                    self._next_id += 1
                    c.conId = self._next_id
                    out.append(c)
        return out

    def reqSecDefOptParams(self, symbol, fut, secType, conId):
        return [SimpleNamespace(
            exchange="SMART",
            tradingClass=symbol,
            expirations=set(self.exps),
            strikes=set(self.strikes),
        )]

    def reqTickers(self, *contracts):
        out = []
        for c in contracts:
            if getattr(c, "secType", "") == "STK":
                out.append(FakeTicker(c, bid=self.spot - 0.1, ask=self.spot + 0.1))
            else:
                iv = (
                    self.iv_by_exp.get(c.lastTradeDateOrContractMonth)
                    if self.greeks else None
                )
                out.append(FakeTicker(c, bid=2.90, ask=3.10, model_iv=iv))
        return out

    def reqMktData(self, contract, genericTickList="", snapshot=False,
                   regulatorySnapshot=False, mktDataOptions=None):
        """Streaming subscription; ticker content delegates to reqTickers
        so subclasses only ever override reqTickers to shape the data."""
        assert snapshot is False, "snapshot_tickers must stream, never snapshot"
        assert genericTickList == "", \
            "generic tick '106' suppresses OptionComputation ticks; must be empty"
        self.mkt_data_requests += 1
        self.mkt_data_active.append(contract)
        self.mkt_data_max_active = max(
            self.mkt_data_max_active, len(self.mkt_data_active)
        )
        [ticker] = self.reqTickers(contract)
        return ticker

    def cancelMktData(self, contract):
        if contract in self.mkt_data_active:
            self.mkt_data_active.remove(contract)

    def sleep(self, seconds):
        pass  # streamed fake data is complete instantly; never wait for real

    def reqHistoricalData(self, contract, endDateTime="", durationStr="",
                          barSizeSetting="", whatToShow="", useRTH=True):
        rng = np.random.default_rng(7)
        n = 66
        rets = rng.normal(0, 0.01, n)
        close = self.spot * np.exp(np.cumsum(rets))
        openp = np.roll(close, 1) * np.exp(rng.normal(0, 0.002, n))
        openp[0] = self.spot
        high = np.maximum(openp, close) * np.exp(abs(rng.normal(0, 0.004, n)))
        low = np.minimum(openp, close) * np.exp(-abs(rng.normal(0, 0.004, n)))
        return [
            SimpleNamespace(open=float(o), high=float(h), low=float(l),
                            close=float(cl), volume=float(self.volume))
            for o, h, l, cl in zip(openp, high, low, close)
        ]

    def isConnected(self):
        return True

    def disconnect(self):
        pass


# ------------------------------------------------------- pipeline (FakeIB)

def test_bars_to_df():
    df = calc._bars_to_df(FakeIB().reqHistoricalData(None))
    assert list(df.columns) == ["Open", "High", "Low", "Close", "Volume"]
    assert len(df) == 66
    print("_bars_to_df OK")


def test_pipeline_happy():
    res = calc.compute_recommendation("AAPL", ib=FakeIB())
    assert isinstance(res, dict), res
    assert res["rating"] == "Recommended", res
    assert res["avg_volume"] == 3_000_000, \
        "fake bars carry real share volume (VOLUME_LOT_SIZE = 1)"
    assert res["avg_volume_pass"] and res["iv30_rv30_pass"] and res["ts_slope_pass"]
    assert res["expected_move"].startswith("6.0"), res["expected_move"]
    assert res["spot"] == 100.0
    assert res["ts_slope_0_45"] < 0
    print(
        "pipeline happy path OK "
        f"(iv/rv={res['iv30_rv30']:.2f}, slope={res['ts_slope_0_45']:.5f}, "
        f"move={res['expected_move']})"
    )


def test_pipeline_streams_and_cancels_market_data():
    # the screen must use streaming reqMktData (snapshots carry no greeks
    # on the real account) and cancel every subscription it opened
    fake = FakeIB()
    res = calc.compute_recommendation("AAPL", ib=fake)
    assert isinstance(res, dict), res
    assert fake.mkt_data_requests > 0, "screen must stream via reqMktData"
    assert fake.mkt_data_active == [], "every subscription must be cancelled"

    # the timeout path (greeks never arrive) must not leak either
    fake2 = FakeIB(greeks=False)
    calc.compute_recommendation("AAPL", ib=fake2)
    assert fake2.mkt_data_requests > 0
    assert fake2.mkt_data_active == [], "timeout must still cancel everything"
    print("pipeline streams + cancels market data (no leaks) OK")


def test_stream_diag_observes_without_changing_results():
    # IBKR_STREAM_DIAG=1 must only add a printed table: same tickers back,
    # same subscription bookkeeping, and it must tolerate a broker with no
    # errorEvent/wrapper (FakeIB) and tickers that never turn usable
    import os

    import ibkr_client

    os.environ["IBKR_STREAM_DIAG"] = "1"
    try:
        fake = FakeIB()
        client = ibkr_client.IBKRClient(ib=fake)
        [stock] = fake.qualifyContracts(
            SimpleNamespace(secType="STK", symbol="AAPL")
        )
        opt = SimpleNamespace(
            secType="OPT", symbol="AAPL", right="C", strike=100.0,
            lastTradeDateOrContractMonth=fake.exps[0],
        )
        [opt] = fake.qualifyContracts(opt)
        tickers = client.snapshot_tickers(stock, opt)
        assert [t.contract for t in tickers] == [stock, opt]
        assert fake.mkt_data_active == [], "diag must not leak subscriptions"

        # timeout path: greeks never arrive but quotes did, so the diag
        # straggler retry fires (cancel + resubscribe = 2nd reqMktData).
        # It must stay observation-only: caller still gets the ORIGINAL
        # ticker, and the teardown cancels the retried line too (no leak).
        fake2 = FakeIB(greeks=False)
        client2 = ibkr_client.IBKRClient(ib=fake2, stream_timeout=0.5)
        opt2 = SimpleNamespace(
            secType="OPT", symbol="AAPL", right="P", strike=100.0,
            lastTradeDateOrContractMonth=fake2.exps[0],
        )
        [opt2] = fake2.qualifyContracts(opt2)
        [tkr] = client2.snapshot_tickers(opt2)
        assert tkr.modelGreeks is None
        assert fake2.mkt_data_requests == 2, "straggler retry must resubscribe"
        assert fake2.mkt_data_active == [], "retry must not leak a subscription"
    finally:
        del os.environ["IBKR_STREAM_DIAG"]
    print("stream diag observes without changing results OK")


def test_snapshot_require_modes():
    # greeks and quotes stream independently and race; require='iv' (the
    # screener's criterion) must be unchanged - break on greeks alone -
    # while require='iv+quote' (the entry path) must hold the window open
    # past greeks-ready until a usable bid/ask pair lands
    import ibkr_client

    class LateQuoteIB(FakeIB):
        """Option greeks arrive instantly; bid/ask only after 3 polls."""

        def __init__(self, **kw):
            super().__init__(**kw)
            self.sleeps = 0
            self.live = []

        def reqMktData(self, contract, genericTickList="", snapshot=False,
                       regulatorySnapshot=False, mktDataOptions=None):
            t = super().reqMktData(contract, genericTickList, snapshot,
                                   regulatorySnapshot, mktDataOptions)
            if getattr(contract, "secType", "") == "OPT":
                t.bid = t.ask = float("nan")
            self.live.append(t)
            return t

        def sleep(self, seconds):
            self.sleeps += 1
            if self.sleeps >= 3:
                for t in self.live:
                    if getattr(t.contract, "secType", "") == "OPT":
                        t.bid, t.ask = 2.90, 3.10

    def qualified_option(fake):
        opt = SimpleNamespace(secType="OPT", symbol="AAPL", right="C",
                              strike=100.0,
                              lastTradeDateOrContractMonth=fake.exps[0])
        [opt] = fake.qualifyContracts(opt)
        return opt

    fake = LateQuoteIB()
    client = ibkr_client.IBKRClient(ib=fake)
    opt = qualified_option(fake)
    [tkr] = client.snapshot_tickers(opt)
    assert fake.sleeps == 0, "require='iv' must break on greeks alone"
    assert math.isnan(tkr.bid) and math.isnan(tkr.ask)
    assert client.quote_age(opt.conId) is None
    assert fake.mkt_data_active == []

    fake2 = LateQuoteIB()
    client2 = ibkr_client.IBKRClient(ib=fake2)
    opt2 = qualified_option(fake2)
    [tkr2] = client2.snapshot_tickers(opt2, require="iv+quote")
    assert fake2.sleeps >= 3, "iv+quote must keep polling until quotes land"
    assert tkr2.bid == 2.90 and tkr2.ask == 3.10
    age = client2.quote_age(opt2.conId)
    assert age is not None and age >= 0
    assert fake2.mkt_data_active == []

    try:
        client2.snapshot_tickers(opt2, require="quotes")
        assert False, "unknown require mode must raise"
    except ValueError:
        pass
    print("snapshot require modes (iv unchanged / iv+quote waits) OK")


def test_pipeline_partial_greeks_aborts():
    # greeks misses are nondeterministic (measured live: 1-6 of 11
    # expirations in roughly half of runs), so computing IV30 / the 45-DTE
    # slope from whichever expirations happened to resolve gives the same
    # stock different gate verdicts run to run. Partial data must ABORT
    # the screen with a distinct refusal, never screen silently.
    fake = FakeIB(iv_by_days={7: 0.60, 30: 0.45, 50: 0.40, 80: 0.38})  # 14d: no IV
    res = calc.compute_recommendation("AAPL", ib=fake)
    assert isinstance(res, str), f"partial greeks must not produce a verdict: {res}"
    assert res.startswith(calc.INCOMPLETE_GREEKS_PREFIX), res
    assert "1 of 4" in res, res
    assert d(14).isoformat() in res, "must name the missing expiration(s)"
    assert "re-run" in res, "must tell the user the condition is transient"

    # a fully resolved chain still screens normally
    ok = calc.compute_recommendation("AAPL", ib=FakeIB())
    assert isinstance(ok, dict), ok
    print("partial greeks abort (full chain still screens) OK")


def test_pipeline_no_greeks():
    res = calc.compute_recommendation("AAPL", ib=FakeIB(greeks=False))
    assert isinstance(res, str) and "greeks" in res, res
    print("pipeline missing-greeks OK")


def test_pipeline_no_options():
    res = calc.compute_recommendation("AAPL", ib=FakeIB(exp_days=()))
    assert isinstance(res, str) and "No options" in res, res
    print("pipeline no-options OK")


def test_pipeline_strike_fallback():
    exp7 = d(7).strftime(FMT)
    res = calc.compute_recommendation("AAPL", ib=FakeIB(missing={(exp7, 100.0)}))
    assert isinstance(res, dict) and res["rating"] == "Recommended", res
    print("pipeline strike-fallback OK")


def test_pipeline_low_volume():
    res = calc.compute_recommendation("AAPL", ib=FakeIB(volume=500_000))
    assert isinstance(res, dict)
    assert res["avg_volume"] == 500_000 and not res["avg_volume_pass"]
    assert res["rating"] == "Consider", res  # slope+ivrv pass, volume fails
    print("pipeline low-volume OK")


if __name__ == "__main__":
    test_filter_expirations()
    test_term_structure()
    test_yang_zhang()
    test_valid()
    test_rating()
    test_bars_to_df()
    test_pipeline_happy()
    test_pipeline_streams_and_cancels_market_data()
    test_stream_diag_observes_without_changing_results()
    test_snapshot_require_modes()
    test_pipeline_partial_greeks_aborts()
    test_pipeline_no_greeks()
    test_pipeline_no_options()
    test_pipeline_strike_fallback()
    test_pipeline_low_volume()
    print("\nAll tests passed - full pipeline verified against the fake broker.")
