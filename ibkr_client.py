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
import random
import time

from ib_async import IB

HOST = "127.0.0.1"
PORT = 7497            # TWS paper
MARKET_DATA_TYPE = 4   # 1=live | 3=delayed | 4=delayed-frozen (best free default)

PAPER_PORTS = {7497: "TWS paper", 4002: "IB Gateway paper"}

logger = logging.getLogger("screener")


def _valid(x):
    """True for a usable positive float (filters None, NaN, and -1 sentinels)."""
    return x is not None and not math.isnan(x) and x > 0


class IBKRClient:
    """One TWS/Gateway session (or an injected fake broker in tests).

    Pass `ib=` to wrap an existing connection-like object (the FakeIB test
    pattern); the client then never opens, reconnects, or closes a socket.
    Otherwise call connect() to open a fresh read-only paper session.
    """

    def __init__(self, host=None, port=None, data_type=None,
                 readonly=True, timeout=10, ib=None):
        self.host = host or HOST
        self.port = port or PORT
        self.data_type = data_type or MARKET_DATA_TYPE
        self.readonly = readonly
        self.timeout = timeout
        self.ib = ib
        self._injected = ib is not None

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
        """Close the session if we own one. Safe to call repeatedly."""
        if not self._injected and self.is_connected():
            self.ib.disconnect()

    # ------------------------------------------------------ read-only data

    def qualify(self, *contracts):
        """Resolve contracts to conIds. Returns the qualified subset."""
        return self.ib.qualifyContracts(*contracts)

    def sec_def_opt_params(self, stock):
        """Option chain metadata (expirations/strikes) for a qualified stock."""
        return self.ib.reqSecDefOptParams(stock.symbol, "", stock.secType, stock.conId)

    def snapshot_tickers(self, *contracts):
        """Quote/greeks snapshot for the given qualified contracts."""
        return self.ib.reqTickers(*contracts)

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
