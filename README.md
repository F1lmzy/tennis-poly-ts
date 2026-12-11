# Polymarket Tennis Dataset

**Every tennis match Polymarket has ever listed, cleaned into one analysis-ready table.**

Polymarket publishes tennis markets through its Gamma API, but the raw data is
awkward to analyse: it is paginated in a way that hides everything past ~5,000
events, the shape of the records has changed several times since 2024, and older
rows store player surnames where newer rows store full names.

This project solves that. It collects every event, reconciles the old and new
formats, and writes a single table you can load directly — with a record of
where each value came from, so you know what to trust.

---

## What you get

| | |
|---|---|
| **42,109 matches** | 2024-01-28 → 2026-10-09 |
| **72 columns** | matchups, players, tournaments, dates, winners, volume, on-chain IDs |
| **9,554 players** | 1,417 tournaments — ATP, WTA, ITF, doubles, Grand Slams, Davis Cup |
| **CSV + Parquet** | `tennis_events_normalized.csv` / `.parquet` |
| **100% on-chain IDs** | every row can be joined back to Polymarket for historical trades |

Only **head-to-head matches** are included. Tournament-winner markets
("Who will win Wimbledon?") are excluded, because they aren't matches.

---

## Why you'd use it

- **Analyse tennis markets** without writing a scraper or fighting pagination.
- **Backtest strategies** against resolved outcomes and trading volume.
- **Retrieve historical prices** for any match using the on-chain IDs included
  on every row.
- **Join to your own data** via stable keys (`record_key`, `condition_id`) that
  don't change between runs.

---

## Quick start

```bash
uv venv .venv --python 3.14
uv pip install --python .venv/bin/python -r requirements.txt

# rebuild everything from scratch (~6 minutes; needs network)
.venv/bin/python snapshot_teams.py          # player directory
.venv/bin/python fetch_tennis_events.py     # collect all events
.venv/bin/python normalize_tennis_events.py # clean + write CSV/Parquet
```

To use the data you don't need to run anything — just load the Parquet:

```python
import pandas as pd

df = pd.read_parquet("tennis_events_normalized.parquet")

# most recent resolved matches
df[df.status == "resolved"].sort_values("event_date").tail()

# every match a player featured in
df[(df.player_a == "Jannik Sinner") | (df.player_b == "Jannik Sinner")]
```

---

## What's in the data

The most useful columns, grouped. The full list of 72 is in the Parquet schema.

### Identify a match

| Column | Example |
|---|---|
| `record_key` | `pm:1156898` — stable ID for this row |
| `event_id`, `event_slug`, `event_url` | Gamma ID, slug, and a link back to Polymarket |
| `event_date` | `2026-10-09` |
| `start_time_utc` | `2026-10-09T16:00:00Z` |
| `status` | `resolved` or `void` (see caveats) |
| `tournament` | `W35 Las Vegas, NV` |
| `tour` | `ITF`, `ATP Tour`, `WTA Tour`, `Grand Slam`, … |

### Who played

| Column | Example |
|---|---|
| `matchup` | `Emma Kamper vs Diletta Cherubini` |
| `player_a`, `player_b` | `Emma Kamper`, `Diletta Cherubini` |
| `player_a_abbr`, `player_b_abbr` | `kamper1`, `cherub1` |
| `player_a_country`, `player_b_country` | `usa`, `ita` |
| `winner`, `loser`, `winner_price` | `Emma Kamper`, `Diletta Cherubini`, `1` |
| `is_doubles` | `False` — doubles pairs are kept as one value: `Cabral/Miedler` |

### Market activity

| Column | Example |
|---|---|
| `volume` | total traded, in USD |
| `volume_1wk`, `volume_1mo` | trailing volume |
| `moneyline_outcomes`, `moneyline_prices` | `["Emma Kamper", "Diletta Cherubini"]`, `["1", "0"]` |
| `market_count`, `market_types` | how many markets the event had, and their types |

### Re-query Polymarket later

| Column | Use |
|---|---|
| `condition_id` | `data-api.polymarket.com/trades?market=<id>` |
| `clob_token_id_a` / `_b` | CLOB price history |
| `event_id` | `gamma-api.polymarket.com/events/<id>` |

---

## How much to trust each value

Polymarket's older records are incomplete. Rather than silently filling gaps or
leaving you guessing, every recoverable value carries a companion `*_source`
column saying where it came from.

| `player_a_name_source` | Meaning |
|---|---|
| `original` | already a full name — nothing needed |
| `canonical_event_text` | expanded using the event's own description — most reliable |
| `canonical_abbr` | matched via Polymarket's player slug |
| `canonical_surname` | inferred from surname only — plausible, lower confidence |
| *(any)* | **never** `unresolved`: all 8,090 pre-2026 name slots are resolved |

| `player_a_abbr_source` | Meaning |
|---|---|
| `event.teams` | came with the event |
| `directory_exact` | matched exactly in the player directory |
| `directory_surname` | matched by surname — plausible, lower confidence |
| `unavailable` | not recoverable — left empty rather than guessed |

**Coverage at a glance:** player names are complete; abbreviations 93%,
countries 61%. Country is lower because Polymarket stores unknown nationalities
as a literal "unknown" flag — `player_a_country_source` distinguishes
"couldn't find it" from "unknown upstream".

### Filtering on provenance

```python
import pandas as pd
df = pd.read_parquet("tennis_events_normalized.parquet")

# strict analysis: drop inferred values
df = df[df.player_a_abbr_source != "directory_surname"]

# country only where it's genuinely known
df = df[df.player_a_country_source != "unavailable"]
```

Player *names* need no filtering — every slot is resolved, so
`player_a_name_source` is only useful for auditing how a name was derived.

---

## Getting historical prices

`condition_id` is the key that keeps working. Verified on the oldest rows:

```bash
# 2024 French Open — 390 trades
curl "https://data-api.polymarket.com/trades?market=0x...&limit=500"
```

⚠️ The CLOB `/prices-history` endpoint returns **no points for closed markets**,
so reconstruct historical prices from `data-api /trades` instead.

---

## Things to know before analysing

- **Three formats exist.** Polymarket changed its records over time; the `era`
  column marks them:
  - `pre_match_launch` (before 2025-08-24) — mostly tournament markets, plus a
    2024 US Open batch. No player attributes.
  - `match_launch` (2025-08-24 → 2025-12-31) — head-to-head matches begin.
  - `full_metadata` (2026-01-01 onward) — full tour and tournament data.
- **Player names switch format on 2026-02-26.** Before that date outcomes are
  surnames (`Shelton`); after, full names (`Ben Shelton`). Earlier rows are
  rewritten to the full-name form so both eras are directly comparable.
- **`void` matches are kept.** 1,179 matches were cancelled or never resolved;
  they have `status = "void"` and an empty `winner`. Filter them out with
  `df[df.status == "resolved"]`.
- **Some names are teams, not players.** A few US college matches are tagged as
  tennis upstream and use team names (`Furman` vs `Campbell`), and Davis Cup
  rows use countries (`Spain` vs `Germany`). Doubles pairs stay as one value.
- **`liquidity` and `volume_24hr` are live-only fields** and are near-empty for
  closed matches. Don't read them as history.

---

## How it works

1. **Enumerate** every `tennis`-tagged event. Deep pagination requires
   Polymarket's keyset endpoint — the standard one refuses to go past ~5,000
   events.
2. **Hydrate** each event's full record in batches of 100.
3. **Reconcile** old and new formats: expand surnames to full names, infer tour
   and tournament, back-fill players from Polymarket's public directory, and
   record the source of everything.
4. **Write** one CSV and one Parquet.

Building on the codebase? See **[AGENTS.md](AGENTS.md)** for architecture, API
traps, known pitfalls, and the validation checklist.

---

## Files

| Path | What it is |
|---|---|
| `tennis_events_normalized.parquet` | **the dataset** — use this |
| `tennis_events_normalized.csv` | same data as CSV |
| `data/tennis_events_raw.csv` | untouched API export (138 MB, all 42,384 events) |
| `teams_directory.csv` | Polymarket's player directory snapshot |
| `snapshot_teams.py` | fetches the player directory |
| `fetch_tennis_events.py` | collects events from the API |
| `normalize_tennis_events.py` | cleans and reconciles them |
| `AGENTS.md` | contributor/agent documentation |

## Requirements

Python 3.14 with `requests`, `pandas`, `pyarrow` (`uv` recommended; system
Python is externally managed). No API key is needed — Polymarket's market data
is public.
