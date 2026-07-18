# Earnings Volatility Trading Tool (PAPER ONLY)

A semi-automated options trading tool built on an IBKR earnings-volatility screener.
It screens tickers through three gates, constructs a single at-the-money calendar spread (net debit) for the ones that pass, runs risk checks, and submits the order to a paper Interactive Brokers account after explicit typed approval.
That same approval step can also arm the position's automated exit; only armed positions are ever exited automatically.

**This phase is paper trading only. Live trading is intentionally not built.**

## Safety model

- **Paper only.**
  Only the paper ports are accepted: 7497 (TWS paper) and 4002 (IB Gateway paper).
  Any other port is refused three times over: at CLI argument parsing before a connection is attempted, in `IBKRClient.connect()` before a socket is opened, and again in `IBKRClient.place_order()` at the moment of submission.
  There is no live-trading code path.
- **Typed approval on every entry.**
  No position-opening order is ever placed without you typing the ticker symbol at the prompt.
  There is no auto-execute mode, flag, or config that bypasses this.
- **Arming is a second, separate typed confirmation.**
  After approving the entry, the full exit rules that will govern the position (with the current values from `trade_config.py`) are displayed, and you type the ticker a second time to pre-authorize (arm) automated exit for that specific position.
  Declining does not cancel the entry; the position is entered unarmed and every later exit stays gated behind a typed ticker.
  Arming can only happen at entry; nothing can flip a position to armed afterwards (`position_store.update_position` refuses it in code).
- **Exits are reduce-only, limit-only.**
  An automated exit can only close or reduce the exact recorded position (enforced by `assert_reduce_only`, checked at ticket build and re-checked against the fresh book at submission).
  Exit orders are always limits priced off the current combo mid minus a configured slippage allowance; market orders are refused in code.
- **Fail closed.**
  Any error, stale/None/NaN quote or greek, or failed risk check blocks the order with a printed reason, and every event is logged to `trade_log.csv`.

## Prerequisites

1. **IB Gateway or Trader Workstation**, running and logged in to a **paper** account.
2. **API settings** in TWS/Gateway (File > Global Configuration > API > Settings):
   - Enable "ActiveX and Socket Clients".
   - Confirm the socket port is 7497 (TWS paper) or 4002 (Gateway paper).
   - Uncheck "Read-Only API", otherwise the paper account will reject the entry and exit orders.
   - Trusted IP 127.0.0.1 (or accept the incoming connection prompt).
3. **Python environment:**

   ```
   python3 -m venv .venv
   .venv/bin/pip install -r requirements_ibkr.txt
   ```

### Market data: OPRA is effectively required

The strategy depends on live options implied volatility and greeks, which come from the OPRA (US options) market data subscription.
OPRA cannot be subscribed on a standalone paper account: you need a funded live account with the OPRA subscription, whose market data permissions mirror to its linked paper account.
Free delayed data does **not** include options greeks, so without OPRA the screener cannot evaluate `iv30_rv30` or the term-structure slope and the tool cannot screen real tickers.
Run `python main.py check SYMBOL` first: if the `GREEKS` lines report `MISS`, your data permissions are not sufficient yet.

### Benign IBKR errors and stream diagnostics

A few IBKR error codes are cosmetic on this setup and would otherwise flood every run.
`ibkr_client.py` keeps an explicit allowlist (`BENIGN_ERROR_CODES`), with the evidence for each code documented next to it:

- `10091` fires once per option subscription about top-of-book entitlements, while greeks and quotes stream through regardless.
- `10089` refuses top-of-book for the stock leg via the API; the spot price falls back to the last daily close.
- `300` is the teardown echo of cancelling the `10089`-refused stock line that was never established.

Allowlisted codes are hidden from default output and counted; the run ends with a single summary line such as `suppressed: 10091 x22, 10089 x1, 300 x1`.
Any code not on the allowlist prints exactly as before.
The filter matches exact codes only and is deliberately never widened into a pattern, so anything new still surfaces.

A subscription refused with `10089` also stops the streaming wait for that contract only, so the spot lookup falls back to the daily close immediately instead of burning the full streaming window.
The refusal never shortens the window for the other contracts in the batch; late-resolving greeks still get the full wait.

Set `IBKR_STREAM_DIAG=1` to see everything: the suppressed error lines print again, and every `snapshot_tickers` call is followed by a per-contract timing table (first tick, first greeks, final state, per-reqId errors) plus a diagnostic straggler-retry probe.
Diagnostics are pure observation and never change subscription order, polling, or timeouts.

## Running the tool

All commands accept `--host`, `--port` (paper ports only), and `--data-type` (1=live, 3=delayed, 4=delayed-frozen).

### 1. `check` - connection and data diagnostics

```
python main.py check AAPL
```

Verifies the connection, symbol resolution, option chain, greeks per expiration, straddle mids, and price history, and helps you calibrate `VOLUME_LOT_SIZE`.
Run this first on any new setup.

### 2. `screen` - batch-screen a watchlist

```
python main.py screen AAPL MSFT NVDA --earnings 2026-08-05
python main.py screen --watchlist watchlist.txt
```

Prints the three gates (30-day average volume, IV30/RV30, term-structure slope) and pass/fail per ticker, then a summary with the exact `enter` command for each pass.
A watchlist file has one `SYMBOL [YYYY-MM-DD]` entry per line (the date is that symbol's earnings date); `#` comments and blank lines are ignored, and `--earnings` fills in symbols without their own date.

### 3. `enter` - the full gated entry flow

```
python main.py enter AAPL --earnings 2026-08-05
```

Screens the ticker, builds the calendar-spread ticket (SELL front expiration, BUY next expiration, same ATM strike), sizes it max-loss-first with the equity-cap clamp, runs every risk check, then:

1. shows the full ticket and risk summary and asks you to type the ticker to **approve** the entry;
2. shows the full exit rules and asks you to type the ticker again to **arm** automated exit (optional; declining enters unarmed);
3. submits the combo limit order to the paper account, polls for the fill, cancels any unfilled remainder, records the position to `positions.json`, and logs everything to `trade_log.csv`.

### 4. `monitor` - the automated exit loop

```
python main.py monitor          # persistent loop
python main.py monitor --once   # single reconcile + check pass
```

Watches every open position in `positions.json` and evaluates the exit triggers each cycle: time exit (first regular open after earnings plus a settle delay), profit target, stop loss, and the stale-data / front-leg-ITM guards.
Armed positions are closed automatically with a reduce-only limit order; unarmed positions only produce an alert and wait for the ticker to be typed.
The first cycle is a startup reconcile: any time exit that came due while the monitor was down is handled immediately.

## The earnings-date caveat

The time exit keys off the earnings date you supply, and there is no earnings-calendar source built in.
You must supply the date per trade (`--earnings` or the watchlist file) and it must be correct, or the exit fires on the wrong day.
`main.py enter` therefore requires `--earnings`.
The lower-level `trade_entry.py` CLI can fall back to the front expiration as the earnings date; never trust that default for real trades.

## Known limits

- **The monitor must be running to fire exits.**
  It is a persistent in-process loop, not resting orders parked with IBKR, so nothing fires while it is down.
  The startup reconcile covers gaps ("laptop was asleep"), but a position sits unmanaged until the monitor runs again.
  Decide how you will keep it running (a terminal left open, or a scheduled/supervised process) before entering real paper trades.
- **The stale-data and ITM guards cannot fire on a dead feed.**
  Both guards fail closed: with no priceable combo mid, no limit order can be built and a blind market order is never allowed, so the monitor alerts instead of submitting.
  In a genuine data outage the time exit is the real backstop, which is why it is evaluated first and needs no market data.
- **No holiday calendar.**
  Sessions are approximated as Mon-Fri at the configured open time on the local clock (run the tool in the exchange's timezone).
  A time exit firing on a holiday is harmless: the limit order rests unfilled, is cancelled at the poll timeout, and re-fires next session.

## Validation workflow

This tool finds setups; it does not prove an edge.
Before considering real capital:

1. Run it in paper with real OPRA data across 30 to 50 earnings events.
2. Log every result, including the losers (`trade_log.csv` records all of it automatically).
3. Only consider real capital if the logged P&L is positive **after** commissions and slippage.

## Files

| File | Role |
| --- | --- |
| `main.py` | single CLI entrypoint: `check`, `screen`, `enter`, `monitor` |
| `calculator_ibkr.py` | the screener: three gates, diagnostics, GUI |
| `ibkr_client.py` | the one IBKR session wrapper and the only order-routing surface |
| `order_builder.py` | dry-run calendar-spread ticket construction and sizing |
| `risk_checks.py` | pre-trade checks: kill switch, concurrency, stale data, equity clamp |
| `trade_entry.py` | the gated entry pipeline (typed approval + arming) |
| `exit_monitor.py` | the exit trigger loop for recorded positions |
| `position_store.py` | `positions.json` book shared by entry and monitor |
| `trade_log.py` | append-only `trade_log.csv` audit trail |
| `trade_config.py` | every tunable: sizing, risk limits, exit rules, paths |

## Tests

No test needs a live IBKR socket; everything runs against an in-memory fake broker.

```
.venv/bin/python test_screener.py       # screener math + pipeline
.venv/bin/python test_trader.py         # client, builder, risk checks, entry
.venv/bin/python test_exit_monitor.py   # every exit trigger and guard
.venv/bin/python test_integration.py    # end-to-end: enter -> positions.json -> monitor -> close
```

## Disclaimer

This software is for educational and research purposes only and is not investment advice.
Paper trade it, measure it, and consult a professional before risking real money.
