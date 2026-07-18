"""Tests for the trading-side modules.

Step 1: ibkr_client.IBKRClient
Step 2: order_builder (dry-run construction, sizing, vega assertion)
Step 3: risk_checks (pre-trade checks, max-loss-first sizing + equity clamp)
Step 4: trade_entry (typed gates, paper submission, state file, CSV log)

Follows the FakeIB pattern from test_screener.py - no live IBKR socket.
Run: python3 test_trader.py
"""

import csv
import os
import tempfile
from types import SimpleNamespace

from test_screener import FMT, FakeIB, FakeTicker, d

import calculator_ibkr as calc
import order_builder as ob
import position_store as ps
import risk_checks as rc
import trade_entry as te
from ibkr_client import PAPER_PORTS, IBKRClient
from trade_config import DEFAULTS, TradeConfig


# ------------------------------------------------------------- IBKRClient

def test_client_rejects_live_ports():
    for bad_port in (7496, 4001, 1234):
        client = IBKRClient(port=bad_port)
        try:
            client.connect()
            raise AssertionError(f"port {bad_port} must be refused")
        except ValueError as e:
            assert "PAPER ONLY" in str(e), e
    assert set(PAPER_PORTS) == {7497, 4002}
    print("client rejects live/unknown ports OK")


def test_client_defaults_read_only_paper():
    client = IBKRClient()
    assert client.port == 7497 and client.readonly is True
    print("client defaults (paper port, read-only) OK")


def test_client_wraps_injected_fake():
    fake = FakeIB()
    client = IBKRClient(ib=fake)
    assert client.connect() is client and client.ib is fake, "connect() must not replace an injected fake"
    assert client.ensure_connected() is client and client.ib is fake
    assert client.is_connected()
    client.disconnect()  # must not close an injected connection
    assert client.is_connected()

    from ib_async import Stock
    stock = Stock("AAPL", "SMART", "USD")
    assert client.qualify(stock), "qualify should delegate to the fake"
    chains = client.sec_def_opt_params(stock)
    assert chains and chains[0].exchange == "SMART"
    [tkr] = client.snapshot_tickers(stock)
    assert tkr.contract is stock
    assert client.spot_price(stock) == 100.0
    assert len(client.historical_bars(stock)) == 66
    print("client delegates to injected fake OK")


def test_screener_accepts_client_or_raw_fake():
    res_raw = calc.compute_recommendation("AAPL", ib=FakeIB())
    res_client = calc.compute_recommendation("AAPL", ib=IBKRClient(ib=FakeIB()))
    assert isinstance(res_raw, dict) and isinstance(res_client, dict)
    assert res_raw == res_client, "same screen result either way"
    assert res_client["rating"] == "Recommended"
    print("compute_recommendation accepts IBKRClient and raw fake OK")


def test_snapshot_tickers_batches_and_cancels():
    from ib_async import Option

    fake = FakeIB()
    client = IBKRClient(ib=fake, line_budget=4)
    contracts = [
        Option("AAPL", exp, 100.0, right, "SMART")
        for exp in fake.exps for right in ("C", "P")
    ]
    client.qualify(*contracts)
    assert all(c.conId for c in contracts)

    tickers = client.snapshot_tickers(*contracts)
    assert len(tickers) == len(contracts) == 10
    assert all(t.contract is c for t, c in zip(tickers, contracts)), \
        "tickers must come back one per contract, in order"
    assert fake.mkt_data_requests == 10
    assert fake.mkt_data_max_active <= 4, \
        "line_budget must cap simultaneous market data lines"
    assert fake.mkt_data_active == [], "every batch must be fully cancelled"

    # a subscribe failure mid-batch must still cancel what was opened
    class BoomMktDataIB(FakeIB):
        def reqMktData(self, contract, *args, **kw):
            if len(self.mkt_data_active) == 2:
                raise ConnectionError("dropped mid-batch")
            return super().reqMktData(contract, *args, **kw)

    fake_boom = BoomMktDataIB()
    try:
        IBKRClient(ib=fake_boom, line_budget=4).snapshot_tickers(*contracts[:4])
        raise AssertionError("the subscribe failure must propagate")
    except ConnectionError:
        pass
    assert fake_boom.mkt_data_requests == 2
    assert fake_boom.mkt_data_active == [], \
        "subscriptions opened before the failure must be cancelled"
    print("snapshot_tickers batching + cancellation (no leaks) OK")


def test_benign_error_filter():
    # allowlisted IBKR error codes are suppressed from default output but
    # print under IBKR_STREAM_DIAG=1; anything unlisted always passes; the
    # counts feed a one-line summary that disconnect() prints and resets
    import logging

    import ibkr_client

    def record(msg, level=logging.ERROR):
        return logging.LogRecord(
            "ib_async.wrapper", level, __file__, 0, msg, (), None
        )

    filt = ibkr_client._benign_error_filter
    filt.counts = {}
    assert "IBKR_STREAM_DIAG" not in os.environ

    benign = record(
        "Error 10091, reqId 12: Part of requested market data "
        "requires additional subscription"
    )
    assert filt.filter(benign) is False, "allowlisted code must be suppressed"
    assert filt.filter(benign) is False
    assert filt.filter(record("Error 10089, reqId 7: not subscribed")) is False
    assert filt.filter(record("Error 300, reqId 7: Can't find EId")) is False
    assert filt.filter(record("Error 200, reqId 9: No security definition")), \
        "codes off the allowlist must keep printing"
    assert filt.filter(record("Peer closed connection.")), \
        "non-IBKR-error lines must pass untouched"

    os.environ["IBKR_STREAM_DIAG"] = "1"
    try:
        assert filt.filter(benign) is True, \
            "diag mode must print suppressed codes"
    finally:
        del os.environ["IBKR_STREAM_DIAG"]

    summary = ibkr_client.consume_suppressed_error_summary()
    assert summary == "suppressed: 10091 x3, 10089 x1, 300 x1", summary
    assert ibkr_client.consume_suppressed_error_summary() is None, \
        "consuming the summary must reset the counts"

    # disconnect() ends the run's accounting by printing the summary line
    import contextlib
    import io

    filt.counts = {10091: 22, 10089: 1, 300: 1}
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        IBKRClient(ib=FakeIB()).disconnect()
    assert out.getvalue().strip() == "suppressed: 10091 x22, 10089 x1, 300 x1"
    out2 = io.StringIO()
    with contextlib.redirect_stdout(out2):
        IBKRClient(ib=FakeIB()).disconnect()
    assert out2.getvalue() == "", "no summary line when nothing was suppressed"

    # the filter must be attached to the logger ib_async actually uses
    ibkr_client.install_benign_error_filter()
    ibkr_client.install_benign_error_filter()
    wrapper_logger = logging.getLogger("ib_async.wrapper")
    assert wrapper_logger.filters.count(filt) == 1, "install must be idempotent"
    print("benign error filter (suppress/diag/summary) OK")


class FakeErrorEvent:
    """Minimal ib.errorEvent stand-in: += / -= subscription plus emit."""

    def __init__(self):
        self.handlers = []

    def __iadd__(self, handler):
        self.handlers.append(handler)
        return self

    def __isub__(self, handler):
        self.handlers.remove(handler)
        return self

    def emit(self, *args):
        for handler in list(self.handlers):
            handler(*args)


def test_spot_10089_skips_wait_and_falls_back():
    # a 10089-refused subscription never delivers a tick; the streaming
    # wait must stop for that reqId immediately so spot_price goes straight
    # to the daily-close fallback instead of burning the full window
    from ib_async import Stock

    class NoDataIB(FakeIB):
        """Stock ticker that never receives any quote or close."""

        def __init__(self, **kw):
            super().__init__(**kw)
            self.sleeps = 0

        def reqTickers(self, *contracts):
            return [FakeTicker(c) for c in contracts]

        def sleep(self, seconds):
            self.sleeps += 1

    class RefusedTopOfBookIB(NoDataIB):
        """Same, but IBKR refuses the subscription with 10089 (mapped to
        its reqId via a wrapper.reqId2Ticker like ib_async's)."""

        def __init__(self, **kw):
            super().__init__(**kw)
            self.errorEvent = FakeErrorEvent()
            self.wrapper = SimpleNamespace(reqId2Ticker={})
            self._req_seq = 900

        def reqMktData(self, contract, *args, **kw):
            ticker = super().reqMktData(contract, *args, **kw)
            self._req_seq += 1
            self.wrapper.reqId2Ticker[self._req_seq] = ticker
            self.errorEvent.emit(
                self._req_seq, 10089,
                "Requested market data requires additional subscription",
                contract,
            )
            return ticker

    fake = RefusedTopOfBookIB()
    client = IBKRClient(ib=fake)
    [stock] = fake.qualifyContracts(Stock("AAPL", "SMART", "USD"))
    price = client.spot_price(stock)
    assert price == fake.reqHistoricalData(stock)[-1].close, \
        "refused spot must resolve from the daily-close fallback"
    assert fake.sleeps == 0, "10089 must stop the streaming wait immediately"
    assert fake.mkt_data_active == [], "the refused line must still be cancelled"
    assert len(fake.errorEvent.handlers) == 0, \
        "the errorEvent handler must be detached at teardown"

    # without a 10089 the full window still runs (only an explicit refusal
    # may cut the wait short)
    fake2 = NoDataIB()
    client2 = IBKRClient(ib=fake2, stream_timeout=1.0, stream_poll=0.25)
    [stock2] = fake2.qualifyContracts(Stock("MSFT", "SMART", "USD"))
    price2 = client2.spot_price(stock2)
    assert price2 == fake2.reqHistoricalData(stock2)[-1].close
    assert fake2.sleeps == 4, "no refusal: the wait must run to the deadline"
    print("spot 10089 refusal skips the wait, daily-close fallback OK")


def test_10089_refusal_exempts_only_its_own_contract():
    """A 10089 refusal exempts ONLY its own contract from the readiness
    set; it must never truncate the streaming window for the rest of the
    batch.

    This pins the per-element folding in _stream_batch's poll-loop exit
    test, which is load-bearing and easy to break in a refactor:

        all(_ticker_ready(t, require)
            or (req_ids[i] is not None and req_ids[i] in refused_req_ids)
            for i, t in enumerate(tickers))

    Each ticker passes if it is ready OR ITS OWN reqId was refused; the
    batch only exits early once every ticker individually passes. Turning
    the refusal into any batch-wide break would starve stragglers - real
    greeks have been measured resolving as late as 26s into the window.

    Mixed two-contract batch: the stock is refused with 10089 at subscribe
    time, the option only receives usable IV on the Nth sleep. Exactly N
    sleeps proves both directions at once: the loop kept polling for the
    straggler past the refusal (>= N, no truncation), and it stopped once
    only the refused contract was left pending (<= N, exemption works -
    otherwise it would burn all 40 polls waiting on the dead stock line)."""
    from ib_async import Stock

    LATE_AFTER = 3  # sleeps before the option's IV arrives

    class MixedBatchIB(FakeIB):
        def __init__(self, **kw):
            super().__init__(**kw)
            self.errorEvent = FakeErrorEvent()
            self.wrapper = SimpleNamespace(reqId2Ticker={})
            self.sleeps = 0
            self.late_tickers = []
            self._req_seq = 900

        def reqTickers(self, *contracts):
            out = []
            for c in contracts:
                if getattr(c, "secType", "") == "STK":
                    out.append(FakeTicker(c))  # refused: no data, ever
                else:
                    out.append(FakeTicker(c, bid=2.90, ask=3.10))  # IV late
            return out

        def reqMktData(self, contract, *args, **kw):
            ticker = super().reqMktData(contract, *args, **kw)
            self._req_seq += 1
            self.wrapper.reqId2Ticker[self._req_seq] = ticker
            if getattr(contract, "secType", "") == "STK":
                self.errorEvent.emit(
                    self._req_seq, 10089,
                    "Requested market data requires additional subscription",
                    contract,
                )
            else:
                self.late_tickers.append(ticker)
            return ticker

        def sleep(self, seconds):
            self.sleeps += 1
            if self.sleeps >= LATE_AFTER:
                for ticker in self.late_tickers:
                    ticker.modelGreeks = SimpleNamespace(impliedVol=0.45)

    fake = MixedBatchIB()
    client = IBKRClient(ib=fake)  # default 10s window = 40 polls
    [stock] = fake.qualifyContracts(Stock("AAPL", "SMART", "USD"))
    opt = SimpleNamespace(
        secType="OPT", symbol="AAPL", right="C", strike=100.0,
        lastTradeDateOrContractMonth=fake.exps[0],
    )
    [opt] = fake.qualifyContracts(opt)

    stock_tkr, opt_tkr = client.snapshot_tickers(stock, opt)
    assert fake.sleeps == LATE_AFTER, (
        f"expected exactly {LATE_AFTER} sleeps, got {fake.sleeps}: fewer "
        "means the refusal truncated the straggler's window, more means "
        "the refused contract was not exempted from readiness"
    )
    assert opt_tkr.modelGreeks is not None \
        and opt_tkr.modelGreeks.impliedVol == 0.45, \
        "the late contract must come back resolved"
    assert stock_tkr.contract is stock, "refused ticker still returned, in order"
    assert fake.mkt_data_active == [], "both lines must be cancelled"
    print("10089 refusal exempts only its own contract (no batch starvation) OK")


# ------------------------------------------------- fake broker (trading side)

def opt_position(symbol, qty=1.0, sec_type="OPT"):
    """One broker position record, shaped like ib_async.Position."""
    return SimpleNamespace(
        account="DU123456",
        contract=SimpleNamespace(symbol=symbol, secType=sec_type),
        position=qty,
        avgCost=150.0,
    )


class FakeTradeIB(FakeIB):
    """FakeIB + per-expiry option mids, vega greeks, whatIfOrder, and the
    read-only account surface (positions, account summary).
    There is deliberately NO placeOrder here: construction must never call it."""

    def __init__(self, mid_by_days=None, vega_by_days=None, positions=None,
                 equity=100_000.0, **kw):
        super().__init__(**kw)
        mid_by_days = mid_by_days or {7: 3.0, 14: 4.5, 30: 5.5, 50: 6.0, 80: 6.5}
        vega_by_days = (
            {7: 0.05, 14: 0.09, 30: 0.12, 50: 0.15, 80: 0.18}
            if vega_by_days is None else vega_by_days
        )
        self.mid_by_exp = {d(k).strftime(FMT): v for k, v in mid_by_days.items()}
        self.vega_by_exp = {d(k).strftime(FMT): v for k, v in vega_by_days.items()}
        self.what_if_calls = []
        self._positions = list(positions or [])
        self.equity = equity

    def positions(self, account=""):
        return list(self._positions)

    def accountSummary(self, account=""):
        return [SimpleNamespace(account="DU123456", tag="NetLiquidation",
                                value=str(self.equity), currency="USD")]

    def reqTickers(self, *contracts):
        out = []
        for c in contracts:
            if getattr(c, "secType", "") == "STK":
                out.append(FakeTicker(c, bid=self.spot - 0.1, ask=self.spot + 0.1))
                continue
            exp = c.lastTradeDateOrContractMonth
            mid = self.mid_by_exp.get(exp, 3.0)
            iv = self.iv_by_exp.get(exp) if self.greeks else None
            t = FakeTicker(c, bid=mid - 0.1, ask=mid + 0.1, model_iv=iv)
            vega = self.vega_by_exp.get(exp)
            if vega is not None:
                if t.modelGreeks is None:
                    t.modelGreeks = SimpleNamespace(impliedVol=None)
                t.modelGreeks.vega = vega
            out.append(t)
        return out

    def whatIfOrder(self, contract, order):
        self.what_if_calls.append((contract, order))
        return SimpleNamespace(
            initMarginChange="1200.0", maintMarginChange="1100.0", commission=2.5
        )


# --------------------------------------------------- order builder (step 2)

def test_build_ticket_happy():
    fake = FakeTradeIB()
    t = ob.build_entry_ticket(IBKRClient(ib=fake), "aapl")
    assert t.symbol == "AAPL" and t.strategy == "atm_calendar" and t.right == "C"
    assert t.strike == 100.0, "ATM strike nearest spot 100"
    assert t.front_expiry == d(7) and t.back_expiry == d(14), "front=dtes[0], back=next out"
    assert t.front_dte == 7 and t.back_dte == 14
    assert t.front_mid == 3.0 and t.back_mid == 4.5
    assert t.debit_per_spread == 1.5 and t.limit_price == 1.5
    assert t.quantity == 1, "floor(250 / 150)"
    assert t.est_max_loss == 150.0
    assert abs(t.net_vega_per_spread - 0.04) < 1e-9

    legs = t.contract.comboLegs
    assert [leg.action for leg in legs] == ["SELL", "BUY"], "SELL front, BUY back"
    assert legs[0].conId == t.front_contract.conId
    assert legs[1].conId == t.back_contract.conId
    assert t.order.action == "BUY" and t.order.totalQuantity == 1
    assert t.order.lmtPrice == 1.5 and t.order.tif == "DAY"

    assert len(fake.what_if_calls) == 1, "whatIfOrder must run exactly once"
    assert t.what_if.initMarginChange == "1200.0" and t.what_if_error is None

    text = ob.format_ticket(t)
    assert "DRY-RUN" in text and "SELL" in text and "BUY" in text
    assert "1200.0" in text, "margin check shown on the ticket"
    print("build ticket happy path OK")


def test_build_ticket_put_config():
    t = ob.build_entry_ticket(
        IBKRClient(ib=FakeTradeIB()), "AAPL", cfg=TradeConfig(right="P")
    )
    assert t.right == "P"
    assert t.front_contract.right == "P" and t.back_contract.right == "P"
    assert [leg.action for leg in t.contract.comboLegs] == ["SELL", "BUY"], \
        "direction is independent of the call/put config flag"
    print("put-leg config OK")


def test_position_size_max_loss_first():
    assert ob.position_size(2.50) == 1, "floor(250/250)"
    assert ob.position_size(0.50) == 5, "floor(250/50)"
    assert ob.position_size(1.10, TradeConfig(max_loss_per_trade=500.0)) == 4
    for bad in (None, float("nan"), 0.0, -1.0):
        try:
            ob.position_size(bad)
            raise AssertionError(f"debit {bad} must be refused")
        except ob.OrderRefused:
            pass
    try:
        ob.position_size(3.00)  # $300/spread > $250 cap
        raise AssertionError("over-cap single spread must be refused")
    except ob.OrderRefused as e:
        assert "max_loss_per_trade" in str(e)
    print("position sizing (max-loss first) OK")


def test_vega_assertion_enforces_direction():
    assert abs(ob.assert_net_long_vega("SELL", "BUY", 0.05, 0.09) - 0.04) < 1e-9
    cases = [
        (("BUY", "SELL", 0.05, 0.09), "leg direction"),   # flipped legs
        (("SELL", "SELL", 0.05, 0.09), "leg direction"),
        (("SELL", "BUY", 0.09, 0.05), "net long vega"),   # net short vega
        (("SELL", "BUY", 0.05, 0.05), "net long vega"),   # zero net vega
        (("SELL", "BUY", None, 0.09), "vega"),
        (("SELL", "BUY", 0.05, float("nan")), "vega"),
    ]
    for args, needle in cases:
        try:
            ob.assert_net_long_vega(*args)
            raise AssertionError(f"{args} must be refused")
        except ob.OrderRefused as e:
            assert needle in str(e), (args, str(e))
    print("net-long-vega assertion OK")


def test_build_refusals():
    def refused(fake, needle, cfg=DEFAULTS):
        try:
            ob.build_entry_ticket(IBKRClient(ib=fake), "AAPL", cfg=cfg)
            raise AssertionError(f"expected refusal containing {needle!r}")
        except ob.OrderRefused as e:
            assert needle in str(e), (needle, str(e))

    # not a net debit: front mid above back mid
    refused(FakeTradeIB(mid_by_days={7: 5.0, 14: 4.0}), "net debit")
    # one spread over the per-trade loss cap ($300 > $250)
    refused(FakeTradeIB(mid_by_days={7: 3.0, 14: 6.0}), "max_loss_per_trade")
    # missing vegas (stale greeks)
    refused(FakeTradeIB(vega_by_days={}), "vega")
    # net short vega even with correct actions
    refused(FakeTradeIB(vega_by_days={7: 0.10, 14: 0.05}), "net long vega")
    # only one usable expiration: no "next expiration out"
    refused(FakeTradeIB(exp_days=(50,)), "next expiration")
    # bad right config
    refused(FakeTradeIB(), "right", cfg=TradeConfig(right="X"))
    print("build refusals (fail closed) OK")


def test_entry_refused_on_absent_quotes():
    # option greeks stream but a bid/ask pair never arrives: the entry must
    # refuse, naming the leg, rather than price off marketPrice fallbacks
    class NoQuoteFakeIB(FakeTradeIB):
        def reqTickers(self, *contracts):
            out = super().reqTickers(*contracts)
            for t in out:
                if getattr(t.contract, "secType", "") == "OPT":
                    t.bid = t.ask = float("nan")
            return out

    fake = NoQuoteFakeIB()
    try:
        ob.build_entry_ticket(IBKRClient(ib=fake), "AAPL")
        raise AssertionError("absent quotes must refuse the entry")
    except ob.OrderRefused as e:
        msg = str(e)
        assert "front leg" in msg and "no bid/ask" in msg, msg
        assert "stale" not in msg, msg
    assert fake.mkt_data_active == [], "refusal must not leak subscriptions"
    print("entry refused on absent quotes OK")


class CachedQuoteFakeIB(FakeTradeIB):
    """Mimics ib_async's session-level Ticker cache (Wrapper.startTicker):
    reqMktData for an already-subscribed OPTION contract returns the SAME
    Ticker object, old bid/ask intact, and no fresh quote ticks arrive on
    the reuse. conIds are stable across qualifications, like real IBKR."""

    def __init__(self, **kw):
        super().__init__(**kw)
        self.wrapper = SimpleNamespace(tickers={})
        self._stable_ids = {}

    def qualifyContracts(self, *contracts):
        out = super().qualifyContracts(*contracts)
        for c in out:
            if getattr(c, "secType", "") != "STK":
                key = (c.lastTradeDateOrContractMonth, float(c.strike), c.right)
                c.conId = self._stable_ids.setdefault(
                    key, 1000 + len(self._stable_ids)
                )
        return out

    def reqMktData(self, contract, genericTickList="", snapshot=False,
                   regulatorySnapshot=False, mktDataOptions=None):
        if getattr(contract, "secType", "") != "STK":
            cached = self.wrapper.tickers.get(hash(contract))
            if cached is not None:
                self.mkt_data_requests += 1
                self.mkt_data_active.append(contract)
                self.mkt_data_max_active = max(
                    self.mkt_data_max_active, len(self.mkt_data_active)
                )
                return cached
        ticker = super().reqMktData(contract, genericTickList, snapshot,
                                    regulatorySnapshot, mktDataOptions)
        if getattr(contract, "secType", "") != "STK":
            self.wrapper.tickers[hash(contract)] = ticker
        return ticker


def test_entry_refused_on_stale_cached_quotes():
    # first entry subscribes fresh and must succeed, with quote ages on the
    # ticket; a second entry for the same legs gets the cached Tickers with
    # the first entry's bid/ask - live-looking but minutes stale - and must
    # refuse instead of pricing off them
    fake = CachedQuoteFakeIB()
    client = IBKRClient(ib=fake)

    t1 = ob.build_entry_ticket(client, "AAPL")
    assert t1.front_quote_age_s is not None and t1.front_quote_age_s >= 0
    assert t1.back_quote_age_s is not None and t1.back_quote_age_s >= 0
    assert "quote" in ob.format_ticket(t1), "ticket must show quote age"

    try:
        ob.build_entry_ticket(client, "AAPL")
        raise AssertionError("stale cached quotes must refuse the entry")
    except ob.OrderRefused as e:
        msg = str(e)
        assert "stale" in msg and "front leg" in msg, msg
    assert fake.mkt_data_active == [], "refusal must not leak subscriptions"
    print("entry refused on stale cached quotes OK")


def test_construction_cannot_submit():
    fake = FakeTradeIB()
    assert not hasattr(fake, "placeOrder"), "fake must not offer placeOrder"
    ob.build_entry_ticket(IBKRClient(ib=fake), "AAPL")  # would raise if it tried
    # ibkr_client.py now hosts the ONE gated submission surface (place_order,
    # step 4); every other module must still route through it, never raw.
    for path in ("order_builder.py", "trade_config.py", "risk_checks.py",
                 "trade_entry.py", "trade_log.py", "position_store.py"):
        src = open(path).read()
        assert "placeOrder" not in src, f"{path} must not reference placeOrder"
    print("construction cannot submit OK")


# ----------------------------------------------------- risk checks (step 3)

def test_sizing_is_max_loss_first():
    # $1.20 net debit = $120/spread; quantity = floor($250 / $120) = 2.
    qty, results = rc.size_position(1.20, equity=100_000.0)
    assert qty == 2, "quantity must be driven by max loss, not equity"
    assert all(r.passed for r in results), [str(r) for r in results]
    assert results[0].name == "max_loss_per_trade" and "floor" in results[0].reason
    # 2% of $100k = $2,000 would afford 16 spreads; equity must never size up.
    qty_rich, _ = rc.size_position(1.20, equity=100_000_000.0)
    assert qty_rich == 2, "the equity cap can only clamp, never raise quantity"
    # higher max_loss config moves the quantity; equity unchanged
    qty_cfg, _ = rc.size_position(
        1.20, equity=100_000.0, cfg=TradeConfig(max_loss_per_trade=500.0)
    )
    assert qty_cfg == 4, "floor(500/120)"
    print("sizing max-loss-first OK")


def test_equity_cap_only_clamps_down():
    # primary size: floor($250 / $100) = 2 spreads
    qty, _ = rc.size_position(1.00, equity=100_000.0)
    assert qty == 2
    # 2% of $5,000 = $100 -> cap allows 1 -> clamped 2 -> 1 (still a pass)
    qty, results = rc.size_position(1.00, equity=5_000.0)
    assert qty == 1
    cap = next(r for r in results if r.name == "max_position")
    assert cap.passed and "clamped 2 -> 1" in cap.reason
    # 2% of $2,000 = $40 -> below one spread's debit -> block
    qty, results = rc.size_position(1.00, equity=2_000.0)
    assert qty == 0 and not results[-1].passed
    assert "below one spread" in results[-1].reason
    # unusable equity fails closed
    for bad in (None, float("nan"), 0.0, -5.0):
        qty, results = rc.size_position(1.00, equity=bad)
        assert qty == 0 and not results[-1].passed, f"equity {bad} must block"
    print("equity cap clamps down only OK")


def test_single_spread_over_max_loss_rejected():
    # $3.00 debit = $300/spread > the $250 per-trade cap: rejected outright
    qty, results = rc.size_position(3.00, equity=1_000_000.0)
    assert qty == 0 and len(results) == 1
    assert not results[0].passed and "max_loss_per_trade" in results[0].reason
    # invalid debit also blocks
    for bad in (None, float("nan"), 0.0, -1.0):
        qty, results = rc.size_position(bad, equity=100_000.0)
        assert qty == 0 and not results[0].passed, f"debit {bad} must block"
    print("single spread over max loss rejected OK")


def test_check_concurrent_positions():
    def client_with(*symbols, extra=()):
        positions = [opt_position(s) for s in symbols] + list(extra)
        return IBKRClient(ib=FakeTradeIB(positions=positions))

    r = rc.check_concurrent_positions(client_with("MSFT", "NVDA"), "AAPL")
    assert r.passed, r.reason  # 2 open + this entry = 3 <= max 3
    r = rc.check_concurrent_positions(client_with("MSFT", "NVDA", "AMD"), "AAPL")
    assert not r.passed and "exceed" in r.reason
    # already holding the symbol blocks even below the limit
    r = rc.check_concurrent_positions(client_with("AAPL"), "AAPL")
    assert not r.passed and "already" in r.reason
    # the two legs of one calendar (same symbol) count as ONE position
    r = rc.check_concurrent_positions(client_with("MSFT", "MSFT", "NVDA"), "AAPL")
    assert r.passed, r.reason
    # stock positions don't count against the option-position limit
    r = rc.check_concurrent_positions(
        client_with("MSFT", "NVDA", extra=[opt_position("SPY", sec_type="STK")]),
        "AAPL",
    )
    assert r.passed, r.reason
    # a zero-quantity (closed) position is ignored
    r = rc.check_concurrent_positions(
        client_with("MSFT", "NVDA", extra=[opt_position("AMD", qty=0.0)]), "AAPL"
    )
    assert r.passed, r.reason
    # broker error while reading positions fails closed
    class BoomIB(FakeTradeIB):
        def positions(self, account=""):
            raise RuntimeError("boom")
    r = rc.check_concurrent_positions(IBKRClient(ib=BoomIB()), "AAPL")
    assert not r.passed and "failing closed" in r.reason
    print("max concurrent positions OK")


def test_check_daily_loss():
    assert rc.check_daily_loss(0.0).passed
    assert rc.check_daily_loss(250.0).passed
    assert rc.check_daily_loss(-499.99).passed, "loss below the switch passes"
    for pnl in (-500.0, -750.0):
        r = rc.check_daily_loss(pnl)
        assert not r.passed and "kill switch" in r.reason, f"pnl {pnl} must block"
    for bad in (None, float("nan")):
        r = rc.check_daily_loss(bad)
        assert not r.passed and "failing closed" in r.reason
    assert not rc.check_daily_loss(
        -100.0, cfg=TradeConfig(daily_loss_kill_switch=100.0)
    ).passed, "threshold must come from config"
    print("daily loss kill switch OK")


def leg_ticker(mid=3.0, iv=0.5, vega=0.1, quote=True):
    """A leg snapshot for the stale-data check; degrade via the kwargs."""
    nan = float("nan")
    t = FakeTicker(
        SimpleNamespace(conId=1),
        bid=(mid - 0.1) if quote else nan,
        ask=(mid + 0.1) if quote else nan,
        model_iv=iv,
    )
    if vega is not None:
        if t.modelGreeks is None:
            t.modelGreeks = SimpleNamespace(impliedVol=iv)
        t.modelGreeks.vega = vega
    return t


def test_check_leg_data_stale_rejection():
    assert rc.check_leg_data(leg_ticker(), leg_ticker()).passed

    r = rc.check_leg_data(None, leg_ticker())
    assert not r.passed and "front leg: no market data" in r.reason
    r = rc.check_leg_data(leg_ticker(), leg_ticker(vega=None))
    assert not r.passed and "back leg" in r.reason and "vega" in r.reason
    r = rc.check_leg_data(leg_ticker(vega=float("nan")), leg_ticker())
    assert not r.passed and "front leg" in r.reason and "vega" in r.reason
    r = rc.check_leg_data(leg_ticker(iv=None), leg_ticker())
    assert not r.passed and "implied vol" in r.reason
    r = rc.check_leg_data(leg_ticker(), leg_ticker(quote=False))
    assert not r.passed and "no usable quote" in r.reason
    # multiple problems are all reported
    r = rc.check_leg_data(None, leg_ticker(vega=None, iv=None))
    assert "front leg" in r.reason and "back leg" in r.reason
    print("stale-data rejection OK")


def test_run_entry_checks_end_to_end():
    # happy path: default fake = $100k equity, no positions, live greeks
    fake = FakeTradeIB()
    client = IBKRClient(ib=fake)
    ticket = ob.build_entry_ticket(client, "AAPL")
    dec = rc.run_entry_checks(client, ticket, daily_pnl=0.0)
    assert dec.approved and dec.quantity == 1, rc.format_decision(dec)
    assert dec.blocks == ()
    assert {r.name for r in dec.results} == {
        "daily_loss_kill_switch", "max_concurrent_positions",
        "stale_data", "max_loss_per_trade", "max_position",
    }
    text = rc.format_decision(dec)
    assert "APPROVED" in text and "PASS" in text and "BLOCK" not in text

    # kill switch tripped -> blocked, quantity forced to 0
    dec = rc.run_entry_checks(client, ticket, daily_pnl=-600.0)
    assert not dec.approved and dec.quantity == 0
    assert any(b.name == "daily_loss_kill_switch" for b in dec.blocks)
    assert "BLOCKED" in rc.format_decision(dec)

    # concurrency limit reached -> blocked
    full = IBKRClient(ib=FakeTradeIB(
        positions=[opt_position(s) for s in ("MSFT", "NVDA", "AMD")]
    ))
    dec = rc.run_entry_checks(full, ob.build_entry_ticket(full, "AAPL"), 0.0)
    assert not dec.approved
    assert any(b.name == "max_concurrent_positions" for b in dec.blocks)

    # equity too small for even one spread -> blocked by the cap
    poor = IBKRClient(ib=FakeTradeIB(equity=2_000.0))
    dec = rc.run_entry_checks(poor, ob.build_entry_ticket(poor, "AAPL"), 0.0)
    assert not dec.approved and dec.quantity == 0
    assert any(b.name == "max_position" for b in dec.blocks)

    # equity clamp lowers the max-loss quantity (2 -> 1) but still approves
    fake_clamp = FakeTradeIB(
        mid_by_days={7: 3.0, 14: 4.2, 30: 5.5, 50: 6.0, 80: 6.5},
        equity=10_000.0,
    )
    clamp_client = IBKRClient(ib=fake_clamp)
    t2 = ob.build_entry_ticket(clamp_client, "AAPL")
    assert t2.quantity == 2, "max-loss-first size: floor(250/120)"
    dec = rc.run_entry_checks(clamp_client, t2, daily_pnl=0.0)
    assert dec.approved and dec.quantity == 1, "2% of $10k = $200 -> 1 spread"

    # greeks going stale between construction and the check -> blocked
    fake_stale = FakeTradeIB()
    stale_client = IBKRClient(ib=fake_stale)
    t3 = ob.build_entry_ticket(stale_client, "AAPL")
    fake_stale.vega_by_exp = {}
    dec = rc.run_entry_checks(stale_client, t3, daily_pnl=0.0)
    assert not dec.approved
    assert any(b.name == "stale_data" and "vega" in b.reason for b in dec.blocks)

    # unreadable account equity fails closed
    class NoAccountIB(FakeTradeIB):
        def accountSummary(self, account=""):
            raise RuntimeError("account summary unavailable")
    na = IBKRClient(ib=NoAccountIB())
    dec = rc.run_entry_checks(na, ob.build_entry_ticket(na, "AAPL"), 0.0)
    assert not dec.approved and dec.quantity == 0
    assert any(b.name == "max_position" and "failing closed" in b.reason
               for b in dec.blocks)
    print("run_entry_checks end-to-end OK")


# ------------------------------------------------ fake broker (entry, step 4)

class FakeTrade:
    """Shaped like ib_async.Trade: order, orderStatus, broker log entries."""

    def __init__(self, contract, order):
        self.contract, self.order = contract, order
        self.orderStatus = SimpleNamespace(
            status="Submitted", filled=0,
            remaining=order.totalQuantity, avgFillPrice=0.0,
        )
        self.log = []


class FakeEntryIB(FakeTradeIB):
    """FakeTradeIB + the order surface the entry pipeline uses.

    fill_script is a list of (status, filled, avg_fill) steps: the first
    step applies at placeOrder, each later step on the next sleep().
    An exhausted script leaves the status as-is (lets timeouts happen)."""

    def __init__(self, fill_script=None, reject_message=None,
                 daily_pnl_value=0.0, **kw):
        super().__init__(**kw)
        self.fill_script = list(fill_script or [("Filled", None, None)])
        self.reject_message = reject_message
        self.daily_pnl_value = daily_pnl_value
        self.place_calls, self.cancel_calls, self.trades = [], [], []
        self._next_order_id = 900

    def placeOrder(self, contract, order):
        self._next_order_id += 1
        order.orderId = self._next_order_id
        trade = FakeTrade(contract, order)
        self.place_calls.append((contract, order))
        self.trades.append(trade)
        self._apply_step(trade)
        return trade

    def _apply_step(self, trade):
        if not self.fill_script or trade.orderStatus.status in ("Filled", "Cancelled"):
            return
        status, filled, avg = self.fill_script.pop(0)
        st = trade.orderStatus
        st.status = status
        if filled is not None:
            st.filled = filled
            st.remaining = trade.order.totalQuantity - filled
        if avg is not None:
            st.avgFillPrice = avg
        if status == "Filled" and filled is None:
            st.filled, st.remaining = trade.order.totalQuantity, 0
            if not st.avgFillPrice:
                st.avgFillPrice = trade.order.lmtPrice
        if status in te.DEAD_STATUSES and self.reject_message:
            trade.log.append(SimpleNamespace(message=self.reject_message))

    def sleep(self, seconds):
        for trade in self.trades:
            self._apply_step(trade)

    def cancelOrder(self, order):
        self.cancel_calls.append(order)
        for trade in self.trades:
            if trade.order is order and trade.orderStatus.status != "Filled":
                trade.orderStatus.status = "Cancelled"

    def managedAccounts(self):
        return ["DU123456"]

    def reqPnL(self, account=""):
        return SimpleNamespace(dailyPnL=self.daily_pnl_value)

    def cancelPnL(self, account=""):
        pass


# ------------------------------------------------------- entry-test helpers

def tmp_cfg(**kw):
    """A TradeConfig whose log/state files live in a fresh temp dir and
    whose fill wait is 3 instant polls."""
    tmpdir = tempfile.mkdtemp(prefix="straddle_test_")
    return TradeConfig(
        trade_log_csv=os.path.join(tmpdir, "trade_log.csv"),
        positions_file=os.path.join(tmpdir, "positions.json"),
        entry_fill_timeout_sec=3.0,
        entry_poll_interval_sec=1.0,
        **kw,
    )


def scripted_input(answers):
    """input_fn that plays the human typing the scripted answers."""
    answers = list(answers)

    def fake_input(prompt=""):
        assert answers, "pipeline asked for more input than the test scripted"
        return answers.pop(0)
    return fake_input


def no_input_allowed(prompt=""):
    raise AssertionError("approval input requested on a path that must not reach it")


class Capture:
    """print_fn that records everything for assertions."""

    def __init__(self):
        self.lines = []

    def __call__(self, *args):
        self.lines.append(" ".join(str(a) for a in args))

    @property
    def text(self):
        return "\n".join(self.lines)


def read_log(cfg):
    with open(cfg.trade_log_csv) as f:
        return list(csv.DictReader(f))


# --------------------------------------------------------- entry (step 4)

def test_entry_full_flow_approve_arm_fill():
    fake = FakeEntryIB()
    client = IBKRClient(ib=fake)
    cfg = tmp_cfg()
    out_print = Capture()
    out = te.run_entry(
        client, "aapl", cfg=cfg, daily_pnl=0.0,
        input_fn=scripted_input(["AAPL", "aapl"]),  # typed ticker, any case
        print_fn=out_print,
    )
    assert out.stage == "done" and out.entered and out.armed
    assert out.status == "filled" and out.quantity == 1
    assert out.avg_fill_price == 1.5

    # exactly one order, built from the ticket, at the decision quantity
    assert len(fake.place_calls) == 1
    contract, order = fake.place_calls[0]
    assert [leg.action for leg in contract.comboLegs] == ["SELL", "BUY"]
    assert order.action == "BUY" and order.totalQuantity == 1
    assert order.lmtPrice == 1.5 and order.tif == "DAY"

    # the full exit rules were displayed BEFORE the position was armed
    assert "EXIT RULES" in out_print.text
    assert "+25%" in out_print.text and "-50%" in out_print.text
    assert out_print.text.index("EXIT RULES") < out_print.text.index("ARMED")

    # position persisted for the exit monitor
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.symbol == "AAPL" and rec.armed is True and rec.status == "open"
    assert rec.quantity == 1 and rec.entry_limit == 1.5 and rec.avg_fill_price == 1.5
    assert rec.front_conId and rec.back_conId and rec.front_conId != rec.back_conId
    assert rec.earnings_date == d(7).isoformat(), "defaults to the front expiry"
    assert rec.order_id == 901

    # complete CSV audit trail
    events = [row["event"] for row in read_log(cfg)]
    assert events == ["constructed", "approved", "armed", "filled"]
    print("entry full flow (approve -> arm -> fill) OK")


def test_entry_risk_block_places_no_order():
    fake = FakeEntryIB()
    cfg = tmp_cfg()
    out = te.run_entry(
        IBKRClient(ib=fake), "AAPL", cfg=cfg, daily_pnl=-600.0,  # kill switch
        input_fn=no_input_allowed, print_fn=Capture(),
    )
    assert out.stage == "risk" and not out.entered
    assert "kill switch" in out.reason
    assert fake.place_calls == [], "a risk block must never reach placeOrder"
    assert ps.load_positions(cfg.positions_file) == []
    events = [row["event"] for row in read_log(cfg)]
    assert events == ["constructed", "risk_blocked"]
    print("risk block -> no order OK")


def test_entry_screen_fail_stops_before_ticket():
    fake = FakeEntryIB(volume=5_000)  # screen rating: Consider
    cfg = tmp_cfg()
    out = te.run_entry(
        IBKRClient(ib=fake), "AAPL", cfg=cfg, daily_pnl=0.0,
        input_fn=no_input_allowed, print_fn=Capture(),
    )
    assert out.stage == "screen" and not out.entered
    assert fake.place_calls == []
    assert [row["event"] for row in read_log(cfg)] == ["screen_failed"]
    print("screen fail -> no ticket, no order OK")


def test_entry_approval_declined_places_no_order():
    for wrong in ("", "no", "AAPLL", "MSFT"):
        fake = FakeEntryIB()
        cfg = tmp_cfg()
        out = te.run_entry(
            IBKRClient(ib=fake), "AAPL", cfg=cfg, daily_pnl=0.0,
            input_fn=scripted_input([wrong]), print_fn=Capture(),
        )
        assert out.stage == "approval" and not out.entered, wrong
        assert fake.place_calls == [], f"{wrong!r} must not approve an entry"
        assert ps.load_positions(cfg.positions_file) == []
        events = [row["event"] for row in read_log(cfg)]
        assert events == ["constructed", "approval_declined"]
    print("approval declined -> no order OK")


def test_entry_unarmed_still_enters():
    fake = FakeEntryIB()
    cfg = tmp_cfg()
    out = te.run_entry(
        IBKRClient(ib=fake), "AAPL", cfg=cfg, daily_pnl=0.0,
        input_fn=scripted_input(["AAPL", "no thanks"]),  # approve, decline arm
        print_fn=Capture(),
    )
    assert out.stage == "done" and out.entered and out.status == "filled"
    assert out.armed is False, "declined arming must not cancel the entry"
    assert len(fake.place_calls) == 1
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.armed is False and rec.quantity == 1
    events = [row["event"] for row in read_log(cfg)]
    assert events == ["constructed", "approved", "arm_declined", "filled"]
    print("unarmed path (entry proceeds, flagged UNARMED) OK")


def test_entry_broker_reject_records_no_position():
    fake = FakeEntryIB(
        fill_script=[("Cancelled", 0, None)], reject_message="margin rejected"
    )
    cfg = tmp_cfg()
    out = te.run_entry(
        IBKRClient(ib=fake), "AAPL", cfg=cfg, daily_pnl=0.0,
        input_fn=scripted_input(["AAPL", "AAPL"]), print_fn=Capture(),
    )
    assert out.stage == "done" and not out.entered
    assert out.status == "rejected" and "margin rejected" in out.reason
    assert ps.load_positions(cfg.positions_file) == []
    rows = read_log(cfg)
    assert [r["event"] for r in rows] == ["constructed", "approved", "armed", "rejected"]
    assert "margin rejected" in rows[-1]["reason"]
    print("broker reject -> logged, no position OK")


def test_entry_partial_fill_cancels_remainder():
    # $1.20 debit -> max-loss quantity 2; only 1 lot ever fills
    fake = FakeEntryIB(
        mid_by_days={7: 3.0, 14: 4.2, 30: 5.5, 50: 6.0, 80: 6.5},
        fill_script=[("Submitted", 1, 1.18)],
    )
    cfg = tmp_cfg()
    out = te.run_entry(
        IBKRClient(ib=fake), "AAPL", cfg=cfg, daily_pnl=0.0,
        input_fn=scripted_input(["AAPL", "AAPL"]), print_fn=Capture(),
    )
    assert out.stage == "done" and out.entered and out.status == "partial"
    assert out.quantity == 1 and out.avg_fill_price == 1.18
    assert len(fake.cancel_calls) == 1, "the unfilled remainder must be pulled"
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.quantity == 1, "persist what actually filled"
    assert rec.avg_fill_price == 1.18 and rec.armed is True
    events = [row["event"] for row in read_log(cfg)]
    assert events == ["constructed", "approved", "armed", "partial_fill"]
    print("partial fill -> remainder cancelled, filled part recorded OK")


def test_entry_timeout_unfilled_cancels():
    fake = FakeEntryIB(fill_script=[("Submitted", 0, None)])  # never fills
    cfg = tmp_cfg()
    out = te.run_entry(
        IBKRClient(ib=fake), "AAPL", cfg=cfg, daily_pnl=0.0,
        input_fn=scripted_input(["AAPL", "AAPL"]), print_fn=Capture(),
    )
    assert out.stage == "done" and not out.entered and out.status == "unfilled"
    assert len(fake.cancel_calls) == 1
    assert ps.load_positions(cfg.positions_file) == []
    assert [r["event"] for r in read_log(cfg)][-1] == "unfilled"
    print("timeout -> order cancelled, no position OK")


def test_entry_submit_error_fails_closed():
    class BoomEntryIB(FakeEntryIB):
        def placeOrder(self, contract, order):
            raise ConnectionError("socket dropped")

    fake = BoomEntryIB()
    cfg = tmp_cfg()
    out = te.run_entry(
        IBKRClient(ib=fake), "AAPL", cfg=cfg, daily_pnl=0.0,
        input_fn=scripted_input(["AAPL", "AAPL"]), print_fn=Capture(),
    )
    assert out.stage == "done" and not out.entered and out.status == "error"
    assert "socket dropped" in out.reason
    assert ps.load_positions(cfg.positions_file) == []
    assert [r["event"] for r in read_log(cfg)][-1] == "error"
    print("submission error fails closed OK")


def test_entry_uses_clamped_risk_quantity():
    # $1.20 debit -> ticket quantity 2, but 2% of $10k clamps to 1
    fake = FakeEntryIB(
        mid_by_days={7: 3.0, 14: 4.2, 30: 5.5, 50: 6.0, 80: 6.5},
        equity=10_000.0,
    )
    cfg = tmp_cfg()
    capture = Capture()
    out = te.run_entry(
        IBKRClient(ib=fake), "AAPL", cfg=cfg, daily_pnl=0.0,
        input_fn=scripted_input(["AAPL", "AAPL"]), print_fn=capture,
    )
    assert out.entered and out.quantity == 1
    _, order = fake.place_calls[0]
    assert order.totalQuantity == 1, "must submit RiskDecision.quantity, not ticket's"
    assert "clamped the quantity 2 -> 1" in capture.text
    [rec] = ps.load_positions(cfg.positions_file)
    assert rec.quantity == 1
    print("clamped RiskDecision.quantity submitted OK")


def test_entry_fetches_daily_pnl_when_not_given():
    # daily_pnl=None -> fetched from the broker; a $600 loss trips the switch
    fake = FakeEntryIB(daily_pnl_value=-600.0)
    cfg = tmp_cfg()
    out = te.run_entry(
        IBKRClient(ib=fake), "AAPL", cfg=cfg, daily_pnl=None,
        input_fn=no_input_allowed, print_fn=Capture(),
    )
    assert out.stage == "risk" and "kill switch" in out.reason
    assert fake.place_calls == []

    # a broken P&L feed returns None and the check fails closed
    class NoPnlIB(FakeEntryIB):
        def reqPnL(self, account=""):
            raise RuntimeError("no pnl subscription")

    assert IBKRClient(ib=NoPnlIB()).daily_pnl() is None
    out = te.run_entry(
        IBKRClient(ib=NoPnlIB()), "AAPL", cfg=tmp_cfg(), daily_pnl=None,
        input_fn=no_input_allowed, print_fn=Capture(),
    )
    assert out.stage == "risk" and "unavailable" in out.reason
    print("daily P&L fetch + fail-closed OK")


def test_place_order_paper_only_defense_in_depth():
    client = IBKRClient(port=7496)   # live TWS port, never allowed
    client.ib = FakeEntryIB()        # simulate a mis-wired session (not injected)
    try:
        client.place_order(object(), object())
        raise AssertionError("place_order must refuse a non-paper port")
    except ValueError as e:
        assert "PAPER ONLY" in str(e), e
    assert client.ib.place_calls == []
    assert IBKRClient(ib=FakeEntryIB(daily_pnl_value=-123.0)).daily_pnl() == -123.0
    print("place_order paper-only defense in depth OK")


def test_position_store_roundtrip():
    cfg = tmp_cfg()
    rec = ps.PositionRecord(
        symbol="AAPL", right="C", strike=100.0,
        front_expiry=d(7).isoformat(), back_expiry=d(14).isoformat(),
        front_conId=101, back_conId=102, quantity=1,
        entry_limit=1.5, avg_fill_price=1.48, order_id=901,
        earnings_date=d(7).isoformat(), armed=True,
        opened_at="2026-07-13T10:00:00", legs="SELL 1 ... / BUY 1 ...",
    )
    assert ps.load_positions(cfg.positions_file) == [], "absent file = empty book"
    ps.add_position(cfg.positions_file, rec)
    second = ps.PositionRecord(**{**ps.asdict(rec), "symbol": "MSFT", "armed": False})
    ps.add_position(cfg.positions_file, second)
    loaded = ps.load_positions(cfg.positions_file)
    assert loaded == [rec, second], "records must round-trip exactly"
    assert loaded[0].armed is True and loaded[1].armed is False
    print("position store round-trip OK")


if __name__ == "__main__":
    test_client_rejects_live_ports()
    test_client_defaults_read_only_paper()
    test_client_wraps_injected_fake()
    test_screener_accepts_client_or_raw_fake()
    test_snapshot_tickers_batches_and_cancels()
    test_benign_error_filter()
    test_spot_10089_skips_wait_and_falls_back()
    test_10089_refusal_exempts_only_its_own_contract()
    test_build_ticket_happy()
    test_build_ticket_put_config()
    test_position_size_max_loss_first()
    test_vega_assertion_enforces_direction()
    test_build_refusals()
    test_entry_refused_on_absent_quotes()
    test_entry_refused_on_stale_cached_quotes()
    test_construction_cannot_submit()
    test_sizing_is_max_loss_first()
    test_equity_cap_only_clamps_down()
    test_single_spread_over_max_loss_rejected()
    test_check_concurrent_positions()
    test_check_daily_loss()
    test_check_leg_data_stale_rejection()
    test_run_entry_checks_end_to_end()
    test_entry_full_flow_approve_arm_fill()
    test_entry_risk_block_places_no_order()
    test_entry_screen_fail_stops_before_ticket()
    test_entry_approval_declined_places_no_order()
    test_entry_unarmed_still_enters()
    test_entry_broker_reject_records_no_position()
    test_entry_partial_fill_cancels_remainder()
    test_entry_timeout_unfilled_cancels()
    test_entry_submit_error_fails_closed()
    test_entry_uses_clamped_risk_quantity()
    test_entry_fetches_daily_pnl_when_not_given()
    test_place_order_paper_only_defense_in_depth()
    test_position_store_roundtrip()
    print("\nAll trader tests passed.")
