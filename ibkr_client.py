"""Reusable IBKR connection wrapper for the earnings volatility tool.

IBKRClient owns exactly one connection to TWS/IB Gateway and exposes the
small read-only data surface the screener needs (qualify contracts,
snapshot tickers/greeks, historical bars, spot price) plus, since step 4,
the tool's ONE order-routing surface: place_order / cancel_order. All
broker access goes through this class; no other module may open an IB
connection or route an order directly.

Hard safety rule (see CLAUDE.md): only the PAPER ports are accepted -
7497 (TWS paper) and 4002 (IB Gateway paper). Any other port raises
before a socket is ever opened, and place_order re-checks the whitelist
at the moment of submission. There is no live-trading code path.

Connections default to read-only; the entry pipeline opens its session
with readonly=False but places nothing until its typed-approval gate.
"""

import asyncio
import logging
import math
import os
import random
import re
import time

from ib_async import IB

HOST = "127.0.0.1"
PORT = 7497            # TWS paper
MARKET_DATA_TYPE = 1   # 1=live | 3=delayed | 4=delayed-frozen. Live is the
                       # default: debug_greeks.py showed TWS acks type 1 on
                       # this session and ignores 3/4, and option greeks only
                       # stream under live data.

# Streaming market-data settings (see snapshot_tickers). All overridable
# per client via the IBKRClient constructor.
STREAM_TIMEOUT_SEC = 10.0        # max wait for a batch's data to turn usable
STREAM_POLL_SEC = 0.25           # readiness poll cadence within that wait
MARKET_DATA_LINE_BUDGET = 90     # max simultaneous subscriptions per batch
                                 # (IBKR's default account limit is ~100)

# Set IBKR_STREAM_DIAG=1 to print a per-contract timing table after every
# snapshot_tickers call (see _print_stream_diag). Diagnostics are pure
# observation: they never change subscription order, polling, or timeouts.
STREAM_DIAG_ENV = "IBKR_STREAM_DIAG"

# Diagnostic-only straggler retry, gated behind the same env var: after the
# normal poll window, option contracts that received quotes but no usable IV
# are cancelled, paused, and resubscribed with identical params to test
# whether a FRESH subscription recovers greeks. Pure observation - callers
# still receive the original tickers, and batch teardown still cancels
# every line, retried or not.
STREAM_DIAG_RETRY_PAUSE_SEC = 1.0
STREAM_DIAG_RETRY_TIMEOUT_SEC = 10.0

PAPER_PORTS = {7497: "TWS paper", 4002: "IB Gateway paper"}

logger = logging.getLogger("screener")


def _valid(x):
    """True for a usable positive float (filters None, NaN, and -1 sentinels)."""
    return x is not None and not math.isnan(x) and x > 0


def _has_usable_iv(ticker):
    """True once any greeks source on the ticker carries a usable implied
    vol, mirroring the fallback order of calculator_ibkr._iv_source."""
    mg = getattr(ticker, "modelGreeks", None)
    if mg and _valid(mg.impliedVol):
        return True
    bg = getattr(ticker, "bidGreeks", None)
    ag = getattr(ticker, "askGreeks", None)
    if bg and ag and _valid(bg.impliedVol) and _valid(ag.impliedVol):
        return True
    lg = getattr(ticker, "lastGreeks", None)
    return bool(lg and _valid(lg.impliedVol))


SNAPSHOT_REQUIRE_MODES = ("iv", "iv+quote")


def _ticker_ready(ticker, require="iv"):
    """True once a streamed ticker holds the data its callers need. Used
    only to END the streaming wait early - a ticker that never turns ready
    is still returned at the timeout.

    For option contracts, readiness depends on `require`:
      'iv'       - a usable implied vol (the screener's need)
      'iv+quote' - usable implied vol AND a usable bid/ask pair (the entry
                   path's need: greeks and quotes stream independently, so
                   greeks-only readiness can tear down the subscription
                   before quotes ever land)
    Non-option contracts are ready on any usable price field."""
    contract = getattr(ticker, "contract", None)
    if getattr(contract, "secType", "") in ("OPT", "FOP"):
        ready = _has_usable_iv(ticker)
        if require == "iv+quote":
            ready = (
                ready
                and _valid(getattr(ticker, "bid", None))
                and _valid(getattr(ticker, "ask", None))
            )
        return ready
    return any(
        _valid(getattr(ticker, field, None))
        for field in ("bid", "ask", "last", "close")
    )


# ------------------------------------------------- streaming diagnostics
# Off unless IBKR_STREAM_DIAG is set (to anything but "0"). Records, per
# streamed contract: when the first quote tick and the first usable
# modelGreeks arrived relative to its own reqMktData call, what was present
# at give-up, and any IBKR errors tagged to its reqId. Resolution of the
# timings is one stream_poll interval, since state is only observed at the
# existing poll points.

def _stream_diag_enabled():
    return os.environ.get(STREAM_DIAG_ENV, "").strip() not in ("", "0")


def _diag_scan(records):
    """Record first-seen times on each poll. Reads ticker state only."""
    now = time.monotonic()
    for rec in records:
        tkr = rec["ticker"]
        if rec["first_tick_s"] is None and any(
            _valid(getattr(tkr, field, None)) for field in ("bid", "ask", "last")
        ):
            rec["first_tick_s"] = now - rec["t0"]
        if rec["first_greeks_s"] is None:
            mg = getattr(tkr, "modelGreeks", None)
            if mg is not None and _valid(mg.impliedVol):
                rec["first_greeks_s"] = now - rec["t0"]


def _diag_finalize(rec, errors_by_req_id, require="iv"):
    """Capture the give-up state of one subscription (runs at teardown,
    before cancelMktData)."""
    tkr = rec["ticker"]
    contract = rec["contract"]
    rec["final"] = {
        "bid": _valid(getattr(tkr, "bid", None)),
        "ask": _valid(getattr(tkr, "ask", None)),
        "last": _valid(getattr(tkr, "last", None)),
        "modelGreeks": getattr(tkr, "modelGreeks", None) is not None,
    }
    rec["errors"] = errors_by_req_id.get(rec["req_id"], [])
    rec["con_id"] = getattr(contract, "conId", None)
    rec["expiry"] = getattr(contract, "lastTradeDateOrContractMonth", "") or ""
    rec["right"] = getattr(contract, "right", "") or ""
    # miss == the ticker never became usable for its caller, under the
    # same readiness criterion (require mode) this batch's poll used
    rec["miss"] = not _ticker_ready(tkr, require)


def _print_stream_diag(records):
    """Summary table for one snapshot_tickers call, in request order."""

    def fmt_s(value):
        return "-" if value is None else f"{value:.2f}"

    print(
        f"\n[stream-diag] {len(records)} contracts in request order "
        "(times in seconds from that contract's reqMktData; "
        "greeks = modelGreeks with usable IV; resolution = one poll)"
    )
    print(
        f"{'#':>3} {'batch':>5} {'pos':>3} {'reqId':>6} {'conId':>10} "
        f"{'expiry':>9} {'rt':>2} {'tick_s':>7} {'greeks_s':>8} "
        f"{'final b/a/l/g':>13} {'miss':>4}  errors"
    )
    for i, rec in enumerate(records):
        final = "/".join(
            "Y" if rec["final"][key] else "-"
            for key in ("bid", "ask", "last", "modelGreeks")
        )
        errors = "; ".join(
            f"{code}: {str(msg)[:60]}" for code, msg in rec["errors"]
        ) or "-"
        print(
            f"{i:>3} {rec['batch']:>5} {rec['pos']:>3} "
            f"{rec['req_id'] if rec['req_id'] is not None else '-':>6} "
            f"{rec['con_id'] if rec['con_id'] is not None else '-':>10} "
            f"{rec['expiry'] or '-':>9} {rec['right'] or '-':>2} "
            f"{fmt_s(rec['first_tick_s']):>7} {fmt_s(rec['first_greeks_s']):>8} "
            f"{final:>13} {'MISS' if rec['miss'] else 'ok':>4}  {errors}"
        )
    misses = sum(1 for rec in records if rec["miss"])
    print(f"[stream-diag] {misses}/{len(records)} unresolved at give-up")

    retried = [rec for rec in records if "retry_req_id" in rec]
    if retried:
        print(
            f"[stream-diag] straggler retry: cancelMktData + "
            f"{STREAM_DIAG_RETRY_PAUSE_SEC:g}s pause + fresh reqMktData, "
            f"polled up to {STREAM_DIAG_RETRY_TIMEOUT_SEC:g}s "
            "(recovered = usable IV on the retry; ivInPause = IV arrived "
            "between cancel and resubscribe, credit the OLD subscription)"
        )
        print(
            f"{'conId':>10} {'expiry':>9} {'rt':>2} {'oldReq':>6} {'newReq':>6} "
            f"{'sameTkrObj':>10} {'ivInPause':>9} {'retry_s':>7} "
            f"{'recovered':>9}  retry errors"
        )
        for rec in retried:
            errors = "; ".join(
                f"{code}: {str(msg)[:40]}" for code, msg in rec["retry_errors"]
            ) or "-"
            print(
                f"{rec['con_id'] if rec['con_id'] is not None else '-':>10} "
                f"{rec['expiry'] or '-':>9} {rec['right'] or '-':>2} "
                f"{rec['req_id'] if rec['req_id'] is not None else '-':>6} "
                f"{rec['retry_req_id'] if rec['retry_req_id'] is not None else '-':>6} "
                f"{'Y' if rec['retry_same_ticker'] else 'n':>10} "
                f"{'Y' if rec['retry_iv_during_pause'] else '-':>9} "
                f"{fmt_s(rec['retry_greeks_s']):>7} "
                f"{'YES' if rec['retry_greeks_s'] is not None else 'no':>9}  {errors}"
            )
    print()


# --------------------------------------------- benign IBKR error suppression
# ib_async logs every TWS error through the "ib_async.wrapper" logger; with
# no console handler configured, Python's last-resort handler prints each one
# to stderr, so a normal check run spews dozens of lines for conditions that
# are known-cosmetic on this account. Those exact codes are routed to a
# suppressed channel instead:
#   - hidden from default console output,
#   - still printed when IBKR_STREAM_DIAG=1 (the filter passes them through),
#   - always counted, so disconnect() prints one "suppressed: ..." line per
#     run instead of per-contract spam,
#   - still delivered to ib.errorEvent unchanged - Wrapper.error emits the
#     event after logging, and this filter only touches the LOG line - so the
#     stream-diag table's per-reqId errors column loses nothing.
#
# Suppression is by EXACT code from this allowlist. Any code not listed
# prints exactly as before; do not widen this into a pattern filter.
BENIGN_ERROR_CODES = {
    # "Part of requested market data requires additional subscription":
    # fires once per option reqMktData (22x in a normal check run) about
    # top-of-book display entitlements, while greeks and quotes stream
    # through regardless - observed on every option contract that resolved,
    # including all 21 resolvers of a clean run.
    10091: "per-option entitlement warning; greeks/quotes stream anyway",
    # Top-of-book for the STOCK leg is refused via API on this account
    # (once per run). spot_price's daily-close fallback has produced the
    # correct spot on every observed run.
    10089: "stock top-of-book refused; daily-close fallback covers spot",
    # "Can't find EId with tickerId": batch teardown cancels the
    # 10089-refused stock line, which TWS never established, so the cancel
    # finds nothing. A pure echo of the 10089 refusal above.
    300: "cancel of the never-established (10089-refused) stock line",
}

# Wrapper.error's log lines always start "Error {code}, reqId {id}: ..."
# (or "Warning ..." for its warning set). Anything else passes untouched.
_IBKR_ERROR_LINE_RE = re.compile(r"(?:Error|Warning) (\d+), reqId -?\d+:")


class _BenignErrorLogFilter(logging.Filter):
    """Counts and suppresses allowlisted benign IBKR error log lines.

    A record that doesn't parse as an IBKR error line, or whose code is not
    in BENIGN_ERROR_CODES, always passes through. Allowlisted codes are
    counted and suppressed - unless stream diagnostics are on, in which
    case they print as before (diagnostic output loses nothing)."""

    def __init__(self):
        super().__init__()
        self.counts = {}

    def filter(self, record):
        match = _IBKR_ERROR_LINE_RE.match(record.getMessage())
        if not match:
            return True
        code = int(match.group(1))
        if code not in BENIGN_ERROR_CODES:
            return True
        self.counts[code] = self.counts.get(code, 0) + 1
        return _stream_diag_enabled()


_benign_error_filter = _BenignErrorLogFilter()


def install_benign_error_filter():
    """Attach the suppression filter to ib_async's wrapper logger (the
    source of the 'Error NNN, reqId N: ...' console lines). Idempotent."""
    wrapper_logger = logging.getLogger("ib_async.wrapper")
    if _benign_error_filter not in wrapper_logger.filters:
        wrapper_logger.addFilter(_benign_error_filter)


def consume_suppressed_error_summary():
    """One-line summary of the benign errors counted since the last call,
    e.g. 'suppressed: 10091 x22, 10089 x1, 300 x1' (allowlist order), or
    None when nothing was suppressed. Resets the counts."""
    counts = _benign_error_filter.counts
    if not counts:
        return None
    _benign_error_filter.counts = {}
    return "suppressed: " + ", ".join(
        f"{code} x{counts[code]}" for code in BENIGN_ERROR_CODES if code in counts
    )


class IBKRClient:
    """One TWS/Gateway session (or an injected fake broker in tests).

    Pass `ib=` to wrap an existing connection-like object (the FakeIB test
    pattern); the client then never opens, reconnects, or closes a socket.
    Otherwise call connect() to open a fresh read-only paper session.
    """

    def __init__(self, host=None, port=None, data_type=None,
                 readonly=True, timeout=10, ib=None,
                 stream_timeout=None, stream_poll=None, line_budget=None):
        self.host = host or HOST
        self.port = port or PORT
        self.data_type = data_type or MARKET_DATA_TYPE
        self.readonly = readonly
        self.timeout = timeout
        self.stream_timeout = (
            STREAM_TIMEOUT_SEC if stream_timeout is None else stream_timeout
        )
        self.stream_poll = STREAM_POLL_SEC if stream_poll is None else stream_poll
        self.line_budget = line_budget or MARKET_DATA_LINE_BUDGET
        self.ib = ib
        self._injected = ib is not None
        # Quote-freshness bookkeeping (always on, see _stream_batch):
        # conId -> monotonic time a usable bid/ask pair FIRST appeared in
        # that contract's most recent streaming window, and the conIds
        # whose carried-in quotes were reset at that window's start.
        self._quote_arrival = {}
        self._quote_reset = set()

    # ------------------------------------------------------------ lifecycle

    def connect(self):
        """Open the session. Refuses any non-paper port. Creates a fresh
        asyncio loop for this thread so it works from GUI worker threads."""
        if self._injected:
            return self
        if self.port not in PAPER_PORTS:
            allowed = ", ".join(f"{p} ({name})" for p, name in PAPER_PORTS.items())
            raise ValueError(
                f"Refusing port {self.port}: this phase is PAPER ONLY. "
                f"Allowed ports: {allowed}."
            )
        install_benign_error_filter()
        asyncio.set_event_loop(asyncio.new_event_loop())
        ib = IB()
        ib.connect(
            self.host,
            self.port,
            clientId=random.randint(1000, 999_999),
            readonly=self.readonly,
            timeout=self.timeout,
        )
        ib.reqMarketDataType(self.data_type)
        self.ib = ib
        logger.info(
            "connected %s:%s (readonly=%s, data type %s)",
            self.host, self.port, self.readonly, self.data_type,
        )
        return self

    def is_connected(self):
        return self.ib is not None and self.ib.isConnected()

    def ensure_connected(self):
        """Reconnect (fresh clientId) if the session dropped. No-op when the
        session is healthy or when a fake was injected."""
        if self._injected or self.is_connected():
            return self
        if self.ib is not None:
            try:
                self.ib.disconnect()
            except Exception:
                pass
            self.ib = None
            logger.warning("connection to %s:%s lost; reconnecting", self.host, self.port)
        return self.connect()

    def disconnect(self):
        """Close the session if we own one. Safe to call repeatedly.
        Ends the run's error accounting: prints the one-line summary of
        benign IBKR errors suppressed since the last summary, if any."""
        if not self._injected and self.is_connected():
            self.ib.disconnect()
        summary = consume_suppressed_error_summary()
        if summary:
            print(summary)

    # ------------------------------------------------------ read-only data

    def qualify(self, *contracts):
        """Resolve contracts to conIds. Returns the qualified subset."""
        return self.ib.qualifyContracts(*contracts)

    def sec_def_opt_params(self, stock):
        """Option chain metadata (expirations/strikes) for a qualified stock."""
        return self.ib.reqSecDefOptParams(stock.symbol, "", stock.secType, stock.conId)

    def snapshot_tickers(self, *contracts, require="iv"):
        """Quote/greeks for the given qualified contracts: one Ticker per
        contract, in order.

        `require` sets each batch's readiness criterion for OPTION
        contracts (see _ticker_ready): 'iv' (default - usable implied vol,
        the screener's need) or 'iv+quote' (usable implied vol AND a fresh
        bid/ask pair - the entry path's need). Freshness is enforced by
        construction: ib_async reuses one session-cached Ticker object per
        contract, so at subscribe time any carried-in bid/ask/last (reset
        to NaN) and greeks (reset to None) from an earlier subscription are
        erased; a field that is present when the batch returns therefore
        arrived DURING this window, and quote_age()/quote_was_stale()
        report per-contract quote-arrival state.

        Implemented as bounded STREAMING requests, not snapshots: IBKR
        snapshot responses (reqTickers) do not carry the option computation
        ticks that hold modelGreeks - on this account they never arrive at
        all, regardless of market data type (see debug_greeks.py) - while a
        streaming reqMktData under live data delivers them within ~1s. The
        generic tick list must stay EMPTY: '106' suppresses the
        OptionComputation ticks and only fills a flat impliedVolatility.

        Each batch is polled until every ticker is usable (greeks for
        options, a price otherwise) or stream_timeout elapses, and every
        subscription is ALWAYS cancelled before returning - IBKR allows
        only ~100 simultaneous market data lines, so leaked subscriptions
        would exhaust the account. Requests beyond line_budget contracts
        are split into batches, each torn down before the next opens. At
        the timeout the tickers are returned with whatever arrived;
        callers already fail closed on missing greeks.

        IBKR emits error 10091 ("requires additional subscription for
        API") on every option request here even while greeks stream
        through; it is a warning, never treated as a failure, and is
        suppressed from default console output by the BENIGN_ERROR_CODES
        allowlist (visible again under IBKR_STREAM_DIAG=1). Error 10089 on
        a contract additionally stops the poll from waiting on it (see
        _stream_batch)."""
        if require not in SNAPSHOT_REQUIRE_MODES:
            raise ValueError(
                f"unknown snapshot require mode {require!r}; "
                f"expected one of {SNAPSHOT_REQUIRE_MODES}"
            )
        diag = [] if _stream_diag_enabled() else None
        results = []
        budget = max(1, int(self.line_budget))
        for batch_index, start in enumerate(range(0, len(contracts), budget)):
            results.extend(self._stream_batch(
                contracts[start:start + budget],
                batch_index=batch_index, diag=diag, require=require,
            ))
        if diag is not None:
            _print_stream_diag(diag)
        return results

    def _cached_ticker(self, contract):
        """The session-cached Ticker ib_async would reuse for this contract
        (Wrapper.startTicker keys its cache by hash(contract), which for a
        qualified contract is its conId), or None when the broker keeps no
        such cache (FakeIB) or the contract is unhashable."""
        tickers_map = getattr(getattr(self.ib, "wrapper", None), "tickers", None)
        if not tickers_map:
            return None
        try:
            return tickers_map.get(hash(contract))
        except TypeError:
            return None

    def _scan_quote_arrival(self, tickers):
        """Always-on freshness tracking: record when a usable bid/ask pair
        first appears for each contract in the current window. Carried-in
        quotes are reset at subscribe time, so presence here proves the
        quote arrived during this window."""
        now = time.monotonic()
        for ticker in tickers:
            con_id = getattr(getattr(ticker, "contract", None), "conId", None)
            if con_id is None or con_id in self._quote_arrival:
                continue
            if (_valid(getattr(ticker, "bid", None))
                    and _valid(getattr(ticker, "ask", None))):
                self._quote_arrival[con_id] = now

    def quote_age(self, con_id):
        """Seconds since a usable bid/ask pair for this conId first arrived
        in its most recent streaming window, or None if none arrived there
        (which, thanks to the subscribe-time reset, also covers quotes that
        were only carried in stale from an earlier subscription)."""
        arrived = self._quote_arrival.get(con_id)
        return None if arrived is None else time.monotonic() - arrived

    def quote_was_stale(self, con_id):
        """True when this conId entered its most recent streaming window
        with carried-in quote fields from an earlier subscription (a reused
        session-cached Ticker) that had to be reset."""
        return con_id in self._quote_reset

    def _req_id_for(self, ticker):
        """reqId of a live subscription via ib_async's wrapper mapping;
        None when the broker (e.g. FakeIB) doesn't expose one."""
        mapping = getattr(getattr(self.ib, "wrapper", None), "reqId2Ticker", None)
        if not mapping:
            return None
        for req_id, mapped in mapping.items():
            if mapped is ticker:
                return req_id
        return None

    def _stream_batch(self, batch, batch_index=0, diag=None, require="iv"):
        """Subscribe one batch of contracts, wait (bounded) for usable
        data under the `require` readiness criterion, and always cancel
        exactly the subscriptions it opened.

        Freshness: ib_async returns the SAME session-cached Ticker object
        on resubscription, old fields intact, which lets minutes-old
        bid/ask masquerade as live data and lets stale greeks satisfy
        readiness before a single event-loop iteration has run. So
        immediately after each reqMktData - before any tick can be
        delivered - carried-in quote fields AND greeks on a reused cached
        Ticker are erased. From then on, presence of a field means it
        arrived during THIS window; _scan_quote_arrival records quote
        arrival per conId.

        Subscriptions IBKR REFUSES with error 10089 ("requires additional
        subscription") never deliver a tick, so the poll loop stops waiting
        on those reqIds instead of burning the whole window - the refused
        ticker is still returned as-is (empty), and its caller's fallback
        (e.g. spot_price's daily close) runs immediately. Errors are
        watched via ib.errorEvent whenever the broker exposes one; the
        per-reqId capture also feeds the diag table.

        When `diag` (a list) is passed, one record per contract is appended
        to it at teardown; observation only, the polling is unchanged."""
        tickers = []
        req_ids = []
        records = []
        errors_by_req_id = {}
        refused_req_ids = set()
        on_error = None
        error_event = getattr(self.ib, "errorEvent", None)
        if error_event is not None:
            def on_error(req_id, error_code, error_string, contract=None, *extra):
                errors_by_req_id.setdefault(req_id, []).append(
                    (error_code, error_string)
                )
                if error_code == 10089:
                    refused_req_ids.add(req_id)
            error_event += on_error
        try:
            for position, contract in enumerate(batch):
                con_id = getattr(contract, "conId", None)
                self._quote_arrival.pop(con_id, None)
                self._quote_reset.discard(con_id)
                cached = self._cached_ticker(contract)
                ticker = self.ib.reqMktData(contract, "", False, False)
                if ticker is cached:
                    # carried-in QUOTES would let minutes-old bid/ask pose
                    # as live; carried-in GREEKS would satisfy 'iv'
                    # readiness on the first check with zero sleeps, so no
                    # event-loop time runs and no fresh tick can ever be
                    # processed. Erase both: this window's data must have
                    # arrived in this window.
                    if any(_valid(getattr(ticker, f, None))
                           for f in ("bid", "ask", "last")):
                        ticker.bid = ticker.ask = ticker.last = float("nan")
                        self._quote_reset.add(con_id)
                    if any(getattr(ticker, g, None) is not None for g in
                           ("modelGreeks", "bidGreeks", "askGreeks",
                            "lastGreeks")):
                        ticker.modelGreeks = ticker.bidGreeks = None
                        ticker.askGreeks = ticker.lastGreeks = None
                tickers.append(ticker)
                req_ids.append(self._req_id_for(ticker))
                if diag is not None:
                    records.append({
                        "batch": batch_index,
                        "pos": position,
                        "req_id": req_ids[-1],
                        "contract": contract,
                        "ticker": ticker,
                        "t0": time.monotonic(),
                        "first_tick_s": None,
                        "first_greeks_s": None,
                    })
            polls = max(1, math.ceil(self.stream_timeout / self.stream_poll))
            for _ in range(polls):
                self._scan_quote_arrival(tickers)
                _diag_scan(records)
                # a 10089-refused subscription will never turn ready; stop
                # waiting on it so the batch doesn't burn the full window
                if all(
                    _ticker_ready(t, require)
                    or (req_ids[i] is not None and req_ids[i] in refused_req_ids)
                    for i, t in enumerate(tickers)
                ):
                    break
                self.sleep(self.stream_poll)
            self._scan_quote_arrival(tickers)
            _diag_scan(records)
            # freeze the first-window outcome (the table's miss column)
            # BEFORE the diagnostic retry can change ticker state
            for rec in records:
                _diag_finalize(rec, errors_by_req_id, require)
            self._diag_retry_stragglers(records, errors_by_req_id)
            return tickers
        finally:
            if on_error is not None:
                error_event -= on_error
            for rec in records:
                if "final" not in rec:  # exception path: not yet finalized
                    _diag_finalize(rec, errors_by_req_id, require)
                diag.append(rec)
            # batch[:len(tickers)] == the contracts whose reqMktData succeeded
            for contract in batch[:len(tickers)]:
                try:
                    self.ib.cancelMktData(contract)
                except Exception:
                    logger.warning("cancelMktData failed for %s", contract)

    def _diag_retry_stragglers(self, records, errors_by_req_id):
        """DIAGNOSTIC ONLY (records is empty unless IBKR_STREAM_DIAG is on):
        for option contracts that ended the normal window with quotes but no
        usable IV, cancel the subscription, pause, resubscribe with the same
        params (empty generic tick list, same market data type), and poll up
        to STREAM_DIAG_RETRY_TIMEOUT_SEC more for greeks.

        Observation only: the batch's returned tickers are untouched, and
        _stream_batch's finally still cancels every contract - after a
        resubscribe that cancel tears down the NEW subscription, so no
        market data line leaks. IV that lands during the pause is recorded
        separately (it belongs to the OLD subscription, not the retry)."""
        stragglers = [
            rec for rec in records
            if rec["miss"]
            and getattr(rec["contract"], "secType", "") in ("OPT", "FOP")
            and rec["first_tick_s"] is not None
        ]
        if not stragglers:
            return
        for rec in stragglers:
            try:
                self.ib.cancelMktData(rec["contract"])
            except Exception:
                logger.warning(
                    "diag retry: cancelMktData failed for %s", rec["contract"]
                )
        self.sleep(STREAM_DIAG_RETRY_PAUSE_SEC)
        for rec in stragglers:
            rec["retry_iv_during_pause"] = _has_usable_iv(rec["ticker"])
            ticker = self.ib.reqMktData(rec["contract"], "", False, False)
            rec["retry_req_id"] = self._req_id_for(ticker)
            rec["retry_same_ticker"] = ticker is rec["ticker"]
            rec["retry_ticker"] = ticker
            rec["retry_t0"] = time.monotonic()
            rec["retry_greeks_s"] = None
        polls = max(1, math.ceil(STREAM_DIAG_RETRY_TIMEOUT_SEC / self.stream_poll))
        for _ in range(polls):
            now = time.monotonic()
            pending = False
            for rec in stragglers:
                if rec["retry_greeks_s"] is None:
                    if _has_usable_iv(rec["retry_ticker"]):
                        rec["retry_greeks_s"] = now - rec["retry_t0"]
                    else:
                        pending = True
            if not pending:
                break
            self.sleep(self.stream_poll)
        for rec in stragglers:
            rec["retry_errors"] = errors_by_req_id.get(rec["retry_req_id"], [])

    def historical_bars(self, contract, duration="3 M", bar_size="1 day",
                        what_to_show="TRADES", use_rth=True):
        """Historical bars, defaulting to the screener's 3 months of dailies."""
        return self.ib.reqHistoricalData(
            contract,
            endDateTime="",
            durationStr=duration,
            barSizeSetting=bar_size,
            whatToShow=what_to_show,
            useRTH=use_rth,
        )

    def what_if_order(self, contract, order):
        """Margin/commission simulation via IB's whatIf mechanism.
        This is a simulation only: it never routes an order."""
        return self.ib.whatIfOrder(contract, order)

    def open_positions(self):
        """Current nonzero portfolio positions (read-only)."""
        return [p for p in self.ib.positions() if getattr(p, "position", 0)]

    def account_equity(self):
        """Account net liquidation value in dollars (read-only)."""
        for row in self.ib.accountSummary():
            if row.tag == "NetLiquidation":
                value = float(row.value)
                if _valid(value):
                    return value
        raise ValueError("no valid NetLiquidation value in the account summary")

    def daily_pnl(self):
        """Today's account P&L (realized + unrealized) via reqPnL.
        Returns a float, or None when unavailable in ANY way - callers
        must treat None as a blocking condition (fail closed)."""
        try:
            accounts = self.ib.managedAccounts()
            account = accounts[0] if accounts else ""
            pnl = self.ib.reqPnL(account)
            self.sleep(1.0)  # let the subscription deliver a value
            value = getattr(pnl, "dailyPnL", None)
            try:
                self.ib.cancelPnL(account)
            except Exception:
                pass
            if value is None or (isinstance(value, float) and math.isnan(value)):
                return None
            return float(value)
        except Exception as e:
            logger.warning("daily_pnl unavailable: %s: %s", type(e).__name__, e)
            return None

    def sleep(self, seconds):
        """Wait while the ib_async event loop keeps processing messages;
        falls back to time.sleep for objects without a sleep (fakes)."""
        ib_sleep = getattr(self.ib, "sleep", None)
        if callable(ib_sleep):
            ib_sleep(seconds)
        else:
            time.sleep(seconds)

    # -------------------------------------------------------------- orders
    # The ONLY order-routing surface in the tool. Callers gate every
    # position-OPENING submission behind the typed-ticker approval
    # (CLAUDE.md rule 2); the exit monitor may only close armed positions.

    def place_order(self, contract, order):
        """Submit an order to the PAPER session.

        Defense in depth: the paper-port whitelist is re-checked here, at
        the moment of submission, so even a mis-wired client object can
        never route to a live port. Injected fakes (tests) have no socket
        and are exempt from the port check."""
        if not self._injected and self.port not in PAPER_PORTS:
            allowed = ", ".join(f"{p} ({name})" for p, name in PAPER_PORTS.items())
            raise ValueError(
                f"Refusing to place an order on port {self.port}: this phase "
                f"is PAPER ONLY. Allowed ports: {allowed}."
            )
        trade = self.ib.placeOrder(contract, order)
        logger.info(
            "order placed: %s %s x%s @ %s (%s)",
            getattr(order, "action", "?"), getattr(contract, "symbol", "?"),
            getattr(order, "totalQuantity", "?"), getattr(order, "lmtPrice", "?"),
            getattr(order, "orderType", "?"),
        )
        return trade

    def cancel_order(self, order):
        """Cancel a working order (used to pull unfilled entry remainders)."""
        logger.info("cancelling order id %s", getattr(order, "orderId", "?"))
        return self.ib.cancelOrder(order)

    def spot_price(self, stock_contract):
        """Underlying price: live/delayed market price, falling back to the
        last daily close so it still resolves outside market hours."""
        [tkr] = self.snapshot_tickers(stock_contract)
        price = tkr.marketPrice()
        if _valid(price):
            return price
        bars = self.historical_bars(stock_contract, duration="2 D")
        if bars:
            return bars[-1].close
        raise ValueError("No market price found.")
