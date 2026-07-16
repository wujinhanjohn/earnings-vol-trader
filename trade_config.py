"""All tunable parameters for the trading side (entry structure, sizing,
risk limits). Screener thresholds stay in calculator_ibkr.py.

Values approved by the user on 2026-07-12.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class TradeConfig:
    # ---- entry structure --------------------------------------------------
    # A single at-the-money calendar spread, net debit, defined strictly by
    # leg direction (enforced in order_builder.assert_net_long_vega):
    #   SELL 1 option at the FRONT expiration (nearest, dtes[0])
    #   BUY  1 option at the NEXT expiration out, SAME strike (nearest spot)
    strategy: str = "atm_calendar"
    right: str = "C"          # "C" or "P": which legs the calendar uses

    # ---- position sizing (max-loss FIRST; equity is never used to size) ---
    # quantity = floor(max_loss_per_trade / dollar debit per spread), then
    # the %-equity cap below is VERIFIED afterwards by the risk checks.
    max_loss_per_trade: float = 250.0      # $ per trade
    max_position_pct: float = 0.02         # max position as fraction of paper equity
    max_concurrent_positions: int = 3
    daily_loss_kill_switch: float = 500.0  # $ realized+unrealized loss per day

    # ---- entry submission (step 4) ----------------------------------------
    entry_fill_timeout_sec: float = 60.0   # give up waiting for a fill after this
    entry_poll_interval_sec: float = 1.0   # order-status poll cadence

    # ---- record keeping ----------------------------------------------------
    trade_log_csv: str = "trade_log.csv"    # append-only audit trail of every event
    positions_file: str = "positions.json"  # open-position state the exit monitor reads

    # ---- exit rules (displayed in full at arming; enforced by
    # ---- exit_monitor.py, step 5) -------------------------------------------
    profit_target_pct: float = 0.25   # close when combo mid >= entry debit * (1 + this)
    stop_loss_pct: float = 0.50       # close when combo mid <= entry debit * (1 - this)
    settle_delay_min: int = 30        # minutes past the first regular open after earnings
    exit_slippage: float = 0.05       # $ allowance off the live combo mid on exit limits
    guard_front_dte: int = 1          # guard: exit when the SOLD front leg is <= this many DTE

    # ---- exit monitor (step 5) ----------------------------------------------
    monitor_poll_interval_sec: float = 30.0  # trigger-evaluation cadence of the loop
    exit_fill_timeout_sec: float = 60.0      # cancel the exit remainder after this
    exit_poll_interval_sec: float = 1.0      # exit order-status poll cadence
    market_open_hour: int = 9                # regular-session open on the local clock
    market_open_minute: int = 30             #   (run the tool in the exchange's timezone)


DEFAULTS = TradeConfig()
