# CLAUDE.md — Earnings Volatility Trading Tool

## What this project is
A semi-automated options trading tool built on top of an existing, tested
IBKR earnings-volatility **screener**. It screens tickers, constructs an
options order for the ones that pass, runs risk checks, and submits the
order to Interactive Brokers. **Entering** a position requires explicit
typed approval; that same approval step also **arms** the position's
automated exit. Only armed positions are exited automatically (see rules).

Current phase: **PAPER TRADING ONLY.** Live trading is intentionally not
built yet. Do not add it unless explicitly asked in a future session.

## Files already in this directory (read before writing anything)
- `calculator_ibkr.py` — the screener + `IBKRClient` wiring. Reuse unchanged.
- `ibkr_client.py` — `IBKRClient` session wrapper (paper-only port whitelist).
- `test_screener.py` — screener tests, including the `FakeIB` fake broker.
- `test_trader.py` — trading-layer tests. Extend this mocking pattern;
  never require a live IBKR socket in any test.
- `requirements_ibkr.txt` — dependencies.

## Reuse, don't reinvent
Use these from `calculator_ibkr.py` as-is:
- The three gates: `avg_volume`, `iv30_rv30`, `ts_slope_0_45`
- `yang_zhang`, `build_term_structure`, `filter_expirations`
- `_iv_source`, `_qualify_atm_pairs`, `_valid`, `_bars_to_df`
- `compute_recommendation` — accepts an injected `ib`/client; reuse that
  injection pattern everywhere so code stays testable against `FakeIB`.
Use `IBKRClient` (from `ibkr_client.py`) for all broker access; do not open
raw IB connections elsewhere.

## Hard safety rules (non-negotiable, apply every session)

1. **Paper only.** The IB connection must only ever use the paper port
   (7497 for TWS, 4002 for Gateway). Any other port must raise before a
   socket is opened. Do not implement a live-trading code path in this
   phase. No port 7496/4001 anywhere yet.

2. **Human approval on every ENTRY.** No order that OPENS a position is ever
   placed without the user typing that order's ticker symbol to confirm.
   There must be no auto-execute mode, flag, env var, or config that
   bypasses approval for *entries* — not even "for testing." If any request
   seems to ask for unattended *entry*, refuse and keep the gate.

3. **Exits are automated, but ONLY for positions explicitly armed at entry.**
   - At entry approval the user types the ticker TWICE: once to approve the
     ENTRY, and once to explicitly pre-authorize (arm) automated exit for
     that specific position. Before the second confirmation, the full exit
     rules that will govern that position — the time / profit-target / stop /
     guard triggers and their current values from `trade_config.py` — must be
     displayed in full.
   - Only positions armed at entry may be closed automatically by the exit
     monitor, without further typed confirmation. This is the ONLY order type
     allowed to bypass per-order approval.
   - A position that was NOT armed (or whose arming was declined) stays fully
     gated: the monitor may construct the unwind ticket and alert, but must
     wait for a typed ticker before submitting.
   - Every automated exit must still: only ever *close/reduce* the specific
     armed position (never open or increase exposure, never act on a
     different or unknown position); use limit orders priced off the current
     combo mid (never blind market orders); respect the paper-only rule; and
     log every action with its trigger reason.
   - An "exit" that would open or add to a position, or act on an
     unarmed/unknown position, is forbidden and must fail closed.

4. **Read-only until an order step.** All screening/data/construction runs
   read-only. Only entry submission (post-approval) and the exit monitor
   (armed positions only) may place orders.

5. **Fail closed.** Any error, stale/None/NaN greek, or failed risk check
   blocks the order with a clear printed reason. Never submit on uncertainty.

## How to work
- Build in small phases; stop after each so the user can review and run tests.
- Keep existing tests green. Add tests (against `FakeIB`) for every new
  order-construction, risk-check, and exit-trigger function. No live socket
  in tests.
- Keep dependencies minimal. Put all tunables in `trade_config.py`.
- Position sizing is **max-loss-first**: quantity = floor(max_loss_per_trade
  / debit_per_spread), then verify against the %-equity cap — never size off
  equity first.
- The exit monitor must be resilient: it has to actually be running to fire
  time-based exits. Document whether it runs as a persistent loop or places
  resting orders with IBKR, and handle the tool not running at the intended
  exit moment — e.g., on startup, reconcile any armed positions that should
  already have been closed. Keep all exit params in `trade_config.py`.
- Log every constructed / approved / armed / rejected / filled / exited
  order to CSV.

## Default trade structure (calendar spread)
Single at-the-money calendar spread, **net debit**, defined strictly by leg
direction — never named "short calendar" in code:
- SELL 1 option at the FRONT expiration (earnings/nearest expiration, `dtes[0]`)
- BUY 1 option at the NEXT expiration out, SAME strike (nearest to spot)
Config flag for call vs put legs. Assert the net position is never short
front vega (enforce direction in code, not just config).

## Risk defaults (in trade_config.py, all tunable)
- max_loss_per_trade: $250
- max_position: 2% of paper equity
- max_concurrent_positions: 3
- daily_loss_kill_switch: $500
- exit: profit_target_pct 25%, stop_loss_pct 50%, time-exit at first regular
  open after earnings (after a configurable settle delay), configurable
  limit-order slippage off combo mid.

## Definition of done for this phase
Runs against a **paper** account: screens tickers, builds the default
calendar spread, passes risk checks, asks for typed confirmation to ENTER
and a second typed confirmation to ARM the exit, submits to paper IBKR on
approval, automatically exits armed positions per the triggers above, and
records everything to CSV. Verified with paper fills and a passing test
suite. Live trading remains unbuilt.
