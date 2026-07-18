"""Dry-run order construction for the earnings volatility tool.

Builds the default entry structure: a single at-the-money calendar
spread, net debit, defined strictly by leg direction:

    SELL 1 option at the FRONT expiration (the nearest one, dtes[0])
    BUY  1 option at the NEXT expiration out, SAME strike (nearest spot)

Call vs put legs come from TradeConfig.right. The direction is enforced
in code by assert_net_long_vega(): any combination that is net short
vega is refused, so no config value can produce the reversed structure.

Position sizing is max-loss first:
    quantity = floor(max_loss_per_trade / dollar debit per spread)
The %-of-equity cap is verified afterwards by the risk checks; equity is
never used to size.

THIS MODULE NEVER SUBMITS AN ORDER. The only IB order call here is
whatIfOrder, a margin simulation that does not route.
"""

import argparse
import math
from dataclasses import dataclass, field
from datetime import datetime, date

from ib_async import ComboLeg, Contract, LimitOrder, Option, Stock

from calculator_ibkr import (
    ATM_STRIKE_ATTEMPTS,
    _mid_price,
    _print_result,
    compute_recommendation,
    filter_expirations,
)
from ibkr_client import IBKRClient, _valid
from trade_config import DEFAULTS, TradeConfig

# The one and only leg direction this tool constructs. assert_net_long_vega
# refuses anything else, so these are enforced, not merely conventional.
FRONT_ACTION = "SELL"
BACK_ACTION = "BUY"


class OrderRefused(Exception):
    """Raised (fail closed) whenever a valid ticket cannot be constructed."""


# ------------------------------------------------------------------ ticket

@dataclass
class OrderTicket:
    """Everything about one constructed (NOT submitted) entry order."""
    symbol: str
    strategy: str
    right: str
    strike: float
    front_expiry: date
    back_expiry: date
    front_dte: int
    back_dte: int
    front_mid: float
    back_mid: float
    quantity: int
    debit_per_spread: float
    limit_price: float
    est_max_loss: float
    net_vega_per_spread: float
    legs: str
    front_contract: object
    back_contract: object
    contract: object            # the BAG combo
    order: object               # the LimitOrder (never placed by this module)
    what_if: object = None      # ib OrderState from whatIfOrder, if it ran
    what_if_error: str = None
    front_quote_age_s: float = None  # seconds from the leg's bid/ask pair
    back_quote_age_s: float = None   # arriving to the ticket being built
    created_at: datetime = field(default_factory=datetime.now)


# ------------------------------------------------------- construction rules

def _require_fresh_quote(client, leg_name, contract, ticker, cfg):
    """Fail closed unless this leg holds a usable bid/ask pair that arrived
    during the entry's OWN streaming window.

    The client resets carried-in quote fields on reused session-cached
    Tickers at subscribe time, so a missing bid/ask here means no fresh
    quote arrived - stale-looking data from an earlier subscription (e.g.
    the screening pass minutes ago) can never price the entry. Raises
    OrderRefused naming the leg and the reason."""
    strike = getattr(contract, "strike", None)
    label = (
        f"{leg_name} leg "
        f"{getattr(contract, 'lastTradeDateOrContractMonth', '?')} "
        f"{strike:g} {cfg.right}" if strike is not None
        else f"{leg_name} leg"
    )
    if ticker is None:
        raise OrderRefused(f"{label}: no ticker returned for the contract")
    missing = [
        name for name in ("bid", "ask")
        if not _valid(getattr(ticker, name, None))
    ]
    if missing:
        window = f"{client.stream_timeout:g}s streaming window"
        if client.quote_was_stale(contract.conId):
            raise OrderRefused(
                f"{label}: stale quote - carried-in bid/ask from an earlier "
                f"subscription were discarded and no fresh "
                f"{'/'.join(missing)} arrived within the {window}; "
                "refusing to price the entry"
            )
        raise OrderRefused(
            f"{label}: no {'/'.join(missing)} arrived within the {window}; "
            "refusing to price the entry"
        )
    if client.quote_age(contract.conId) is None:
        raise OrderRefused(
            f"{label}: cannot confirm the bid/ask arrived during this "
            "entry's streaming window; refusing to price the entry"
        )


def assert_net_long_vega(front_action, back_action, front_vega, back_vega):
    """Enforce the structure direction in code, not just config.

    The combo must be net LONG vega: SELL front / BUY back, with
    back_vega > front_vega. Refuses flipped legs and None/NaN/non-positive
    vegas. Returns the net vega per spread."""
    if front_action != FRONT_ACTION or back_action != BACK_ACTION:
        raise OrderRefused(
            f"leg direction must be {FRONT_ACTION} front / {BACK_ACTION} back, "
            f"got {front_action} front / {back_action} back"
        )
    for name, v in (("front", front_vega), ("back", back_vega)):
        if not _valid(v):
            raise OrderRefused(f"stale/invalid {name} leg vega: {v}")
    net = back_vega - front_vega
    if net <= 0:
        raise OrderRefused(
            f"net vega per spread is {net:+.4f} (front {front_vega:.4f}, "
            f"back {back_vega:.4f}); combo must be net long vega"
        )
    return net


def position_size(debit_per_spread, cfg=DEFAULTS):
    """Max-loss-first sizing: floor(max_loss_per_trade / dollar debit per
    spread). Refuses when even one spread exceeds the per-trade loss cap.
    The %-equity cap is verified afterwards by the risk checks."""
    if not _valid(debit_per_spread):
        raise OrderRefused(f"invalid debit per spread: {debit_per_spread}")
    per_spread_loss = debit_per_spread * 100.0
    qty = math.floor(cfg.max_loss_per_trade / per_spread_loss)
    if qty < 1:
        raise OrderRefused(
            f"one spread risks ${per_spread_loss:.2f} which exceeds "
            f"max_loss_per_trade ${cfg.max_loss_per_trade:.2f}"
        )
    return qty


def _leg_vega(ticker):
    """Best available vega from a snapshot, mirroring _iv_source's fallback:
    model greeks -> mid of bid/ask greeks -> last-trade greeks."""
    if ticker is None:
        return None
    mg = ticker.modelGreeks
    if mg is not None and _valid(getattr(mg, "vega", None)):
        return mg.vega
    bg, ag = ticker.bidGreeks, ticker.askGreeks
    if (bg and ag and _valid(getattr(bg, "vega", None))
            and _valid(getattr(ag, "vega", None))):
        return (bg.vega + ag.vega) / 2.0
    lg = ticker.lastGreeks
    if lg is not None and _valid(getattr(lg, "vega", None)):
        return lg.vega
    return None


def select_calendar_contracts(client, symbol, spot, cfg=DEFAULTS):
    """Pick the two legs: front = nearest expiration, back = the next one
    out, at the same strike nearest to spot that qualifies for BOTH
    expirations. Returns (front_option, back_option, front_exp, back_exp)."""
    stock = Stock(symbol, "SMART", "USD")
    if not client.qualify(stock):
        raise OrderRefused(f"could not resolve stock symbol '{symbol}'")
    chains = client.sec_def_opt_params(stock)
    chain = next((c for c in chains if c.exchange == "SMART"), None)
    if chain is None or not chain.expirations or not chain.strikes:
        raise OrderRefused(f"no options found for '{symbol}'")
    try:
        exp_dates = filter_expirations(chain.expirations)
    except ValueError as e:
        raise OrderRefused(str(e))
    if len(exp_dates) < 2:
        raise OrderRefused(
            "need a front AND a next expiration; only "
            f"{len(exp_dates)} usable expiration(s) found"
        )
    front_exp, back_exp = exp_dates[0], exp_dates[1]

    ranked = sorted(chain.strikes, key=lambda s: abs(s - spot))[:ATM_STRIKE_ATTEMPTS]
    for strike in ranked:
        f = Option(symbol, front_exp.strftime("%Y%m%d"), strike, cfg.right,
                   "SMART", tradingClass=chain.tradingClass)
        b = Option(symbol, back_exp.strftime("%Y%m%d"), strike, cfg.right,
                   "SMART", tradingClass=chain.tradingClass)
        client.qualify(f, b)
        if f.conId and b.conId:
            return f, b, front_exp, back_exp
    raise OrderRefused(
        f"no strike near spot {spot:g} qualifies at both {front_exp} and {back_exp}"
    )


# ------------------------------------------------------------ build (dry-run)

def build_entry_ticket(client, symbol, cfg=DEFAULTS):
    """Construct the default ATM calendar entry for a screened symbol.

    Dry-run only: builds the combo, sizes it, runs the whatIfOrder margin
    simulation, and returns an OrderTicket. Raises OrderRefused with a
    clear reason on any problem (fail closed). NEVER submits."""
    symbol = symbol.strip().upper()
    if cfg.right not in ("C", "P"):
        raise OrderRefused(f"config right must be 'C' or 'P', got {cfg.right!r}")

    stock = Stock(symbol, "SMART", "USD")
    if not client.qualify(stock):
        raise OrderRefused(f"could not resolve stock symbol '{symbol}'")
    try:
        spot = client.spot_price(stock)
    except Exception as e:
        raise OrderRefused(f"unable to retrieve underlying price: {e}")

    front, back, front_exp, back_exp = select_calendar_contracts(
        client, symbol, spot, cfg
    )

    # 'iv+quote' holds the streaming window open until each leg has BOTH
    # usable greeks and a usable bid/ask pair (greeks and quotes stream
    # independently and race; greeks-only readiness can tear the
    # subscription down before quotes land)
    tickers = {t.contract.conId: t for t in client.snapshot_tickers(
        front, back, require="iv+quote")}
    f_tkr, b_tkr = tickers.get(front.conId), tickers.get(back.conId)
    _require_fresh_quote(client, "front", front, f_tkr, cfg)
    _require_fresh_quote(client, "back", back, b_tkr, cfg)
    front_mid, back_mid = _mid_price(f_tkr), _mid_price(b_tkr)
    if front_mid is None or back_mid is None:
        raise OrderRefused(
            f"no usable quote for a leg (front mid {front_mid}, back mid {back_mid})"
        )

    debit = round(back_mid - front_mid, 2)
    if debit <= 0:
        raise OrderRefused(
            f"combo is not a net debit (back mid {back_mid:.2f} - front mid "
            f"{front_mid:.2f} = {debit:.2f}); refusing"
        )

    net_vega = assert_net_long_vega(
        FRONT_ACTION, BACK_ACTION, _leg_vega(f_tkr), _leg_vega(b_tkr)
    )
    qty = position_size(debit, cfg)

    bag = Contract(symbol=symbol, secType="BAG", currency="USD", exchange="SMART")
    bag.comboLegs = [
        ComboLeg(conId=front.conId, ratio=1, action=FRONT_ACTION, exchange="SMART"),
        ComboLeg(conId=back.conId, ratio=1, action=BACK_ACTION, exchange="SMART"),
    ]
    # Buying the combo as defined above = paying the net debit.
    order = LimitOrder("BUY", qty, debit)
    order.tif = "DAY"

    what_if, what_if_err = None, None
    try:
        what_if = client.what_if_order(bag, order)
    except Exception as e:
        what_if_err = f"{type(e).__name__}: {e}"

    today = datetime.today().date()
    return OrderTicket(
        symbol=symbol,
        strategy=cfg.strategy,
        right=cfg.right,
        strike=float(front.strike),
        front_expiry=front_exp,
        back_expiry=back_exp,
        front_dte=(front_exp - today).days,
        back_dte=(back_exp - today).days,
        front_mid=front_mid,
        back_mid=back_mid,
        quantity=qty,
        debit_per_spread=debit,
        limit_price=debit,
        est_max_loss=round(debit * 100.0 * qty, 2),
        net_vega_per_spread=net_vega,
        legs=(
            f"{FRONT_ACTION} {qty} {symbol} {front_exp} {front.strike:g}{cfg.right} / "
            f"{BACK_ACTION} {qty} {symbol} {back_exp} {back.strike:g}{cfg.right}"
        ),
        front_contract=front,
        back_contract=back,
        contract=bag,
        order=order,
        what_if=what_if,
        what_if_error=what_if_err,
        front_quote_age_s=client.quote_age(front.conId),
        back_quote_age_s=client.quote_age(back.conId),
    )


def _quote_age_str(age_s):
    """Display form of a leg's quote age at ticket-build time."""
    return "quote age n/a" if age_s is None else f"quote {age_s:.1f}s old"


def format_ticket(t):
    """Full human-readable ticket for review before any approval step."""
    lines = [
        "=" * 74,
        f"DRY-RUN ORDER TICKET (nothing submitted)   built {t.created_at:%Y-%m-%d %H:%M:%S}",
        "=" * 74,
        f"{t.symbol}   {t.strategy}   (net debit, {FRONT_ACTION} front / {BACK_ACTION} next)",
        f"  LEG 1: {FRONT_ACTION:<4} {t.quantity}  {t.symbol} {t.front_expiry} "
        f"{t.strike:g} {t.right}   ({t.front_dte:>3} DTE)  mid {t.front_mid:.2f}  "
        f"({_quote_age_str(t.front_quote_age_s)})",
        f"  LEG 2: {BACK_ACTION:<4} {t.quantity}  {t.symbol} {t.back_expiry} "
        f"{t.strike:g} {t.right}   ({t.back_dte:>3} DTE)  mid {t.back_mid:.2f}  "
        f"({_quote_age_str(t.back_quote_age_s)})",
        f"  quantity          {t.quantity} spread(s)",
        f"  limit (debit)     {t.limit_price:.2f} per spread, DAY",
        f"  est max loss      ${t.est_max_loss:,.2f}  (debit x 100 x qty)",
        f"  net vega/spread   {t.net_vega_per_spread:+.4f}",
    ]
    if t.what_if is not None:
        ws = t.what_if
        lines.append("  margin check (whatIfOrder):")
        lines.append(f"    init margin change    {getattr(ws, 'initMarginChange', 'n/a')}")
        lines.append(f"    maint margin change   {getattr(ws, 'maintMarginChange', 'n/a')}")
        lines.append(f"    commission            {getattr(ws, 'commission', 'n/a')}")
    else:
        lines.append(f"  margin check      UNAVAILABLE ({t.what_if_error})")
    lines.append("=" * 74)
    return "\n".join(lines)


# ------------------------------------------------------------------ dry-run CLI

def main(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "DRY RUN: screen ticker(s), and for each one that passes, build "
            "the default ATM calendar ticket and run the whatIfOrder margin "
            "check. Nothing is ever submitted by this tool."
        )
    )
    parser.add_argument("symbols", nargs="+", help="ticker(s) to screen and build for")
    parser.add_argument("--host", default=None)
    parser.add_argument("--port", type=int, default=None, help="paper ports only")
    parser.add_argument("--data-type", type=int, choices=[1, 3, 4], default=None)
    args = parser.parse_args(argv)

    try:
        client = IBKRClient(
            host=args.host, port=args.port, data_type=args.data_type
        ).connect()
    except Exception as e:
        print(f"Could not connect: {e}")
        return 1
    try:
        for sym in args.symbols:
            res = compute_recommendation(sym, ib=client)
            _print_result(res)
            if not isinstance(res, dict) or res["rating"] != "Recommended":
                print(f"  -> no ticket built for {sym.upper()} (screen did not pass)")
                continue
            try:
                print(format_ticket(build_entry_ticket(client, sym)))
            except OrderRefused as e:
                print(f"  -> ORDER REFUSED for {sym.upper()}: {e}")
    finally:
        client.disconnect()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
