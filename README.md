# Polymarket Tennis Dataset

Load the Parquet tables now, or open the interactive marimo explorer:

```bash
.venv/bin/marimo edit notebooks/explore_tennis.py --mcp --no-token --port 2718
```

```python
import pandas as pd

events = pd.read_parquet("data/processed/tennis_events_normalized.parquet")
series = pd.read_parquet("data/processed/tennis_event_series.parquet")
players = pd.read_parquet("data/processed/tennis_players.parquet")
enrichment = pd.read_parquet("data/processed/tennis_match_enrichment.parquet")
```

Time to first query: under 10 seconds. Polymarket serves all market data publicly without an API key.

---

## Tables ready on disk

All tables in `data/processed/` cover `2024-01-28` through `2026-12-11` and join on `event_id` or `player_name`.

| Table (`data/processed/`) | Rows | Size | Contents |
|---|---:|---:|---|
| `tennis_events_normalized.parquet` | 62,977 | 28 MB | Head-to-head matches, winners, volume, on-chain IDs (72 columns) |
| `tennis_event_series.parquet` | 2,617,349 | 60 MB | Wide `5m` and `1h` odds series (`price_a`, `price_b`, `implied_b`) |
| `tennis_price_bars.parquet` | 3,608,980 | 87 MB | Long `5m` and `1h` OHLCV and VWAP bars per outcome token |
| `tennis_trade_coverage.parquet` | 62,977 | 6.8 MB | Per-event trade audit (`55,414` traded, `0` truncated, `0` errors) |
| `tennis_players.parquet` | 9,553 | 675 KB | Singles player bios, rankings, and surface Elo |
| `tennis_match_enrichment.parquet` | 62,977 | 1.5 MB | Surface, round, scores, serve stats, Pinnacle and Betfair odds |

Raw audit trails live in `data/raw/` (gitignored):

- `data/raw/trades/year=YYYY/month=MM/part-0.parquet` (859 MB): 17,801,514 raw fills across 27 months.
- `data/raw/tennis_events_raw.csv` (204 MB): Raw Gamma API export of all 63,269 events, including outrights.
- `data/raw/raw_summary.json`: Summary counts from the latest raw event fetch.

---

## Install the environment

Time: about 1 minute. Requires Python 3.14 and `uv`.

1. Create the virtual environment:
   ```bash
   uv venv .venv --python 3.14
   ```
2. Install the dependencies (`requests`, `pandas`, `pyarrow`, `marimo[mcp]`, `openpyxl`):
   ```bash
   uv pip install --python .venv/bin/python -r requirements.txt
   ```

---

## Common queries

### Filter matches and join odds

```python
import pandas as pd

events = pd.read_parquet("data/processed/tennis_events_normalized.parquet")
series = pd.read_parquet("data/processed/tennis_event_series.parquet")

resolved = events[events.status == "resolved"]
sinner = resolved[(resolved.player_a == "Jannik Sinner") | (resolved.player_b == "Jannik Sinner")]
eid = sinner.sort_values("event_date").iloc[-1].event_id
odds_5m = series[(series.event_id == eid) & (series.granularity == "5m")]
```

### Filter on provenance

Every recoverable column carries a `*_source` column. Filter on provenance instead of guessing.

```python
events = pd.read_parquet("data/processed/tennis_events_normalized.parquet")

# Keep only high-confidence abbreviations and known nationalities
strict = events[
    (events.player_a_abbr_source != "directory_surname")
    & (events.player_a_country_source != "unavailable")
]
```

### Compare Polymarket odds against sportsbook closing lines

```python
events = pd.read_parquet("data/processed/tennis_events_normalized.parquet")
enr = pd.read_parquet("data/processed/tennis_match_enrichment.parquet")

bench = events.merge(enr, on=["event_id", "record_key"])
bench = bench[bench.betfair_prob_a.notna()]  # 5,778 matches (1,486 with Pinnacle)
```

---

## Rebuild the data

Run commands from the repository root. All fetchers write checkpoints and resume after interruption.

### Stage 1: Events and player directory (~36 minutes total)

1. Snapshot the Polymarket `/teams` directory (~40 seconds):
   ```bash
   .venv/bin/python scripts/snapshot_teams.py
   ```
2. Fetch all closed tennis events from Gamma (~35 minutes):
   ```bash
   .venv/bin/python scripts/fetch_tennis_events.py --refresh-ids --no-resume
   ```
3. Normalize events into Parquet (~15 seconds, no network):
   ```bash
   .venv/bin/python scripts/normalize_tennis_events.py
   ```

### Stage 2: Historical odds time series (~48 minutes total)

1. Fetch raw fills from Data API v2 `/v2/trades` (~47 minutes; resumes from `.cache/trades_checkpoint.sqlite`):
   ```bash
   .venv/bin/python scripts/fetch_trade_history.py
   ```
2. Aggregate `5m` and `1h` bars and wide event series (~30 seconds, no network):
   ```bash
   .venv/bin/python scripts/build_price_bars.py
   ```

### Stage 3: External player and match enrichment (~80 seconds total)

1. Download public tennis datasets into `.cache/external/` (~35 seconds):
   ```bash
   .venv/bin/python scripts/fetch_external_tennis.py
   ```
2. Build `tennis_players.parquet` and `tennis_match_enrichment.parquet` (~45 seconds, no network):
   ```bash
   .venv/bin/python scripts/enrich_tennis_data.py
   ```

---

## Key caveats

Read these five facts before you model or backtest:

1. **The match table excludes outrights.** It keeps only head-to-head moneyline markets (`62,977` rows, `100%` `condition_id` coverage).
2. **`void` matches stay in the table.** Filter out `1,819` cancelled or unresolved matches with `events[events.status == "resolved"]`.
3. **Player names switch format on `2026-02-26`.** The normalizer expands all `8,090` earlier surname slots (`0` unresolved). Post-boundary rows stay unchanged.
4. **Live-only fields stay empty on closed rows.** Do not use `liquidity` or `volume_24hr` as historical signals.
5. **External match box scores stop before December.** `tennis-data.co.uk` covers ATP and WTA through `2026-11-22`. Sackmann Archive covers all tiers through `2026-06-08`.

Additional notes on keys and APIs:

- **Join keys:** Query `https://data-api.polymarket.com/v2/trades?condition=<id>` with `condition_id` (up to 20 IDs per request). Legacy v1 endpoints return `HTTP 410`.
- **Non-player names:** Doubles pairs (`Cabral/Miedler`), Davis Cup countries (`Spain`), and two mis-tagged college games stay untouched.
- **Country coverage:** `97.5%` of rows contain `player_a_abbr`. `50.8%` contain `player_a_country` because Polymarket stores an unknown flag on many ITF rows.

---

## Repository layout

- `data/processed/`: Canonical Parquet tables ready for analysis.
- `data/raw/`: Raw Gamma CSV and partitioned trade ticks (gitignored audit trails).
- `scripts/`: Seven pipeline scripts for fetching, normalizing, aggregating, and enriching.
- `notebooks/explore_tennis.py`: Interactive marimo explorer for matches, odds curves, player bios, and bookmaker benchmarks.
- `AGENTS.md`: Architecture, non-negotiable invariants, API traps, and the validation checklist.

---

## Next step

Run the notebook explorer and inspect a match odds curve (under 1 minute):

```bash
.venv/bin/marimo edit notebooks/explore_tennis.py --mcp --no-token --port 2718
```
