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
                 model_iv=None, close=None):
        self.contract = contract
        self.bid, self.ask = bid, ask
        self.modelGreeks = (
            SimpleNamespace(impliedVol=model_iv) if model_iv else None
        )
        self.bidGreeks = self.askGreeks = self.lastGreeks = None
        self._close = close

    def marketPrice(self):
        if not math.isnan(self.bid) and not math.isnan(self.ask):
            return (self.bid + self.ask) / 2.0
        return self._close if self._close is not None else float("nan")


class FakeIB:
    """Just enough of ib_async.IB for compute_recommendation."""

    def __init__(self, spot=100.0, exp_days=(7, 14, 30, 50, 80),
                 iv_by_days=None, volume=30_000, greeks=True, missing=()):
        self.spot = spot
        self.exps = [d(x).strftime(FMT) for x in exp_days]
        self.strikes = [float(s) for s in range(50, 155, 5)]
        iv_by_days = iv_by_days or {7: 0.60, 14: 0.52, 30: 0.45, 50: 0.40, 80: 0.38}
        self.iv_by_exp = {d(k).strftime(FMT): v for k, v in iv_by_days.items()}
        self.volume = volume
        self.greeks = greeks
        self.missing = set(missing)  # (exp_str, strike) combos that fail to qualify
        self._next_id = 100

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
    assert res["avg_volume"] == 3_000_000, "volume lot adjustment (x100)"
    assert res["avg_volume_pass"] and res["iv30_rv30_pass"] and res["ts_slope_pass"]
    assert res["expected_move"].startswith("6.0"), res["expected_move"]
    assert res["spot"] == 100.0
    assert res["ts_slope_0_45"] < 0
    print(
        "pipeline happy path OK "
        f"(iv/rv={res['iv30_rv30']:.2f}, slope={res['ts_slope_0_45']:.5f}, "
        f"move={res['expected_move']})"
    )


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
    res = calc.compute_recommendation("AAPL", ib=FakeIB(volume=5_000))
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
    test_pipeline_no_greeks()
    test_pipeline_no_options()
    test_pipeline_strike_fallback()
    test_pipeline_low_volume()
    print("\nAll tests passed - full pipeline verified against the fake broker.")
