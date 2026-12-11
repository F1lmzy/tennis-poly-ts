# Plan — time-series market data per event (both outcomes)

**Status:** proposal, not implemented
**Goal:** for each of the 42,109 events in `tennis_events_normalized.parquet`, produce
a price/market time series for **both outcome tokens** — the `player_a` token and
the `player_b` token — covering the window from market open to resolution.

> Naming note: for tennis moneyline markets Polymarket's outcomes are the two
> player names, not literal "Yes"/"No". "Yes" = `outcome_index 0` = `player_a`
> (`clob_token_id_a`); "No" = `outcome_index 1` = `player_b` (`clob_token_id_b`).

---

## 1. What we verified before planning (all measured, not assumed)

| Finding | Evidence |
|---|---|
| **CLOB `/prices-history` is unusable for closed markets** | 0 points for 2024/mid-2026 markets at any `interval`/`fidelity`; only the current day's market returned data (96 points). `interval=30d`/`1y` → HTTP 400. |
| **No bars/candles endpoint on data-api** | `/prices-history`, `/candlesticks`, `/timeseries` → 404 |
| **`data-api /trades` is the source of truth** | Works for every era (2024 → today) |
| **Trade fields are rich** | `price`, `size`, `side` (BUY/SELL), `timestamp` (unix), `asset` (token id), `outcome`, `outcomeIndex`, `conditionId`, `transactionHash`, `proxyWallet` |
| **Page size is large** | `limit=10000` accepted (not capped at 100 like Gamma) |
| **`offset` is capped at 10,000** | `offset=10,000` OK; `offset=10,400` → HTTP 400. Reaching 10,000+limit per query. |
| **`start` and `end` ARE honoured** (unix seconds) | `start=<future>` → 0 rows; `end=<past>` → 0 rows; windowed query returned a strict subset. **This is what removes the offset cap.** |
| **`side=BUY/SELL` works** | Secondary splitter if a single time window still overflows |
| **Scale** | ~477 trades/event mean over a 25-event random sample → **~20M trades** (lower bound; high-volume events were truncated in the sample) |

Recorded examples: the 2024 Australian Open final has trades from
`1706445882`; a 2026-06 event has **>12,278** trades.

---

## 2. Proposed outputs (4 files, Parquet)

### 2.1 `tennis_trades.parquet` — raw ticks (long, ~20M rows)
Partitioned by `year=YYYY/month=MM` (from `event_date`).

| Column | Type | Notes |
|---|---|---|
| `event_id`, `record_key` | string | join to the normalized table |
| `condition_id` | string | |
| `token_id` | string | matches `clob_token_id_a/b` |
| `outcome_index` | int8 | 0 = player_a, 1 = player_b |
| `outcome_raw` | string | name as Polymarket returned it at fetch time |
| `ts` | int64 | unix seconds |
| `ts_utc` | timestamp | |
| `side` | string | `BUY` / `SELL` |
| `price` | float32 | 0..1 |
| `size` | float64 | shares |
| `notional` | float64 | `price * size` |
| `proxy_wallet` | string | drop if wallet-level data isn't wanted |
| `transaction_hash` | string | |

### 2.2 `tennis_price_bars.parquet` — OHLCV (long, ~8.4M rows at 1h)
Per `event × token × granularity`.

| Column | Notes |
|---|---|
| `event_id`, `token_id`, `outcome_index` | |
| `granularity` | `1h` and `1d` |
| `bar_start_utc` | |
| `open`, `high`, `low`, `close` | last-trade prices within the bar |
| `vwap` | `sum(notional)/sum(size)` |
| `volume` | sum of size |
| `trade_count` | |

### 2.3 `tennis_event_series.parquet` — wide, analysis-ready (~4.2M rows at 1h)
One row per `event × bar_start_utc`, both outcomes side by side.

| Column | Notes |
|---|---|
| `event_id`, `granularity`, `bar_start_utc` | |
| `price_a`, `price_b` | forward-filled last trade price per token |
| `implied_b` | `1 - price_a` — cross-check against `price_b` |
| `volume_a`, `volume_b`, `trade_count` | |
| `has_trade_a`, `has_trade_b` | distinguishes forward-filled from observed |

### 2.4 `tennis_trade_coverage.parquet` — audit (1 row/event)
This is the table that makes the dataset trustworthy — it records what was
actually retrieved per event.

| Column | Notes |
|---|---|
| `event_id`, `condition_id`, `status` | `resolved` / `void` |
| `n_trades`, `n_buy`, `n_sell` | |
| `first_trade_utc`, `last_trade_utc` | |
| `window_start`, `window_end` | requested window |
| `fetch_mode` | `window` / `side-split` / `bisect` |
| `truncated` | **true if any window hit the offset cap** |
| `error` | |
| `fetched_at` | |

---

## 3. Fetch strategy

### 3.1 Windowed pagination (primary)
`offset ≤ 10,000` makes naive pagination lossy for high-volume events. Time
windows bypass it because a tennis match produces far fewer than 20,000 trades
per 6-hour window.

```
windows = split(event.start_time_utc - 24h, closed_time_utc + 1h, step=6h)
for w0, w1 in windows:
    rows = GET /trades?market=<condition_id>&start=w0&end=w1&limit=10000&offset=0
    if len(rows) == 10000:
        rows += GET ...&offset=10000          # second page
        if len(rows) == 20000:
            bisect(w0, w1)                    # window still overflowing
```

**Completeness rule:** a window is complete when a page returns fewer rows than
the limit. If `offset` would exceed 10,000, bisect the window in half and retry.
This makes the result correct even if the undocumented cap changes.

### 3.2 Secondary splitter
If bisecting becomes pathological (e.g. a single second with >10,000 trades),
split by `side=BUY` and `side=SELL`.

### 3.3 Dedupe
`transactionHash` is **not** guaranteed unique per fill — one tx can contain
multiple fills. Dedupe on
`(transaction_hash, token_id, ts, price, size, side, proxy_wallet)`.

### 3.4 Operational
- Concurrency 4–8; `User-Agent` header required.
- Exponential backoff on 429/5xx; treat HTTP 400 on `offset` as "bisect", not error.
- Per-event checkpoint (`data/trades_state.json`) so the run resumes.
- ~20M trades at `limit=10,000` ⇒ roughly 2,000–4,000 requests; expect **1–2 hours**.

---

## 4. Alignment and semantics

- All timestamps stored UTC; unix seconds retained for lossless joins.
- Build the bar grid from `start_time_utc - 24h` → `closed_time_utc`, so
  pre-match trading is captured.
- **Forward-fill** `last price` only *after* a token's first trade; before that,
  null (`has_trade=false`). Do not fabricate a 0.5 open.
- `price_a` and `price_b` come from each token's own trades. Add
  `implied_b = 1 - price_a` and a QA metric `|price_a + price_b - 1|`; persistent
  deviation indicates stale one-sided trading, not an error to correct.
- A resolved market's last price should be ~1/0; assert `close_a` ∈ {[0,0.05] ∪ [0.95,1]} for resolved non-void rows as a sanity check.

---

## 5. Edge cases

| Case | Handling |
|---|---|
| **`void` matches (1,179)** | Keep; expect flat 0.5/0.5 or no trades. Flag in coverage. |
| **Zero-trade events** (4/25 in the sample) | Empty series; `has_trade=false` throughout; flagged. |
| **Single-trade / illiquid events** | One bar; forward-fill is a long constant — mark it. |
| **Doubles (3,424)** | Same treatment; each side is a pair, not a player. |
| **Mis-tagged college rows (2)** | Exclude from the series build; keep in the main table. |
| **Pre-market window** | Include `start_time_utc - 24h`; most trades happen close to the match. |

---

## 6. Phases

| Phase | Deliverable | Exit test |
|---|---|---|
| **0. Capability check** | Script that runs the windowed fetch on 100 events across eras | Every event achieves the same trade count as an independent full pagination; zero windows hit the cap |
| **1. Fetcher** | `fetch_trade_history.py` + checkpoint + coverage table | Resume works; a killed run restarts without duplicating |
| **2. Aggregation** | `build_price_bars.py` → bars + wide series | One row per event×bar; `price_a`/`price_b` fill rates match coverage |
| **3. Validation** | See §7 | All assertions pass |
| **4. Docs** | README section + AGENTS.md update | A user can fetch one event's series from the docs alone |

Estimated effort: Phase 0–1 the bulk (fetcher + edge cases); 2–4 are short.

---

## 7. Validation (must pass before calling it done)

```python
# 1. coverage accounted for: every event has a coverage row
assert set(df.event_id) == set(cov.event_id)

# 2. no silent truncation
assert not cov.truncated.any(), cov[cov.truncated]

# 3. trades are inside the requested window
merged = trades.merge(cov[['event_id','window_start','window_end']], on='event_id')
assert (merged.ts >= merged.window_start).all()
assert (merged.ts <= merged.window_end).all()

# 4. prices are probabilities
assert trades.price.between(0, 1).all()

# 5. both outcomes present where the event traded
assert cov[cov.n_trades > 0].shape[0] > 0.95 * len(cov)   # most events traded

# 6. resolved (non-void) events close near 0/1
assert bars[bars.outcome_index == 0].groupby('event_id').close.last().between(0, 1).all()

# 7. bar integrity
assert bars.sort_values(['event_id','outcome_index','bar_start_utc'])
assert bars.trade_count.sum() == len(trades)   # at 1h granularity, if every trade maps to a bar
```

Also spot-check 3 events against the Polymarket UI (a 2024 Grand Slam, a void
match, and a high-volume 2026 event).

---

## 8. Decisions needed before implementation

1. **Granularity** — ship raw ticks + 1h + 1d (recommended), or skip raw ticks to
   save ~2 GB?
2. **Wallet data** — keep `proxy_wallet` (enables flow analysis, adds size) or drop it?
3. **Pre-market window** — 24h before `start_time_utc` (recommended), or from first trade?
4. **Storage** — partitioned Parquet under `data/trades/` (recommended) vs one file.
5. **Scope** — all 42,109 events, or only `status='resolved'` (40,930) for v1?

---

## 9. Risks

- **`start`/`end` are undocumented.** Mitigated by the completeness rule and
  window bisection, which degrade gracefully if the behaviour changes.
- **Rate limiting is unmeasured** at this request volume. Start at 4 workers and
  watch for 429s.
- **~20M rows** is a materially larger artifact than the 19 MB dataset; budget
  disk (~2–4 GB raw) and load time.
- **Trade-level prices ≠ mid price.** For illiquid ITF events, a single stale
  trade can imply a misleading price; `has_trade` and `trade_count` make this visible.
