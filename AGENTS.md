# AGENTS.md

Operating guide for AI agents working on this repository.
For the public description of the dataset, see `README.md`.
For the change log and why the design looks like this, see **§13**.

---

## 1. What this project is

A two-stage pipeline that pulls **every tennis event Polymarket has ever listed**
from the Gamma API and flattens it into one analysis-ready table, with explicit
provenance so every recovered value records where it came from.

The hard part is not fetching. It is that Polymarket's payload has changed shape
several times, so "old" and "new" rows differ in *coverage*, not schema. Most of
the code exists to reconcile those eras without inventing data.

---

## 2. Current state (verified)

| | |
|---|---|
| Output | `data/processed/tennis_events_normalized.parquet` |
| Shape | **62,977 rows × 72 columns** |
| Date range | 2024-01-28 → 2026-12-11 |
| `schema_version` | `3.1.0` |
| `normalizer_version` | `normalize-3.1.0` |
| Scope | moneyline (head-to-head) events only; outrights dropped |
| Distinct players | 12,491 · Tournaments 1,152 |
| `condition_id` coverage | **100%** |
| Players with `abbr` / `country` | 97.5% / 50.8% |

| Path | Role |
|---|---|
| `scripts/snapshot_teams.py` | `/teams` player directory snapshot → `.cache/teams_directory.json` |
| `scripts/fetch_tennis_events.py` | enumerate + hydrate + extract → `data/raw/tennis_events_raw.csv` |
| `scripts/normalize_tennis_events.py` | filter + reconcile + provenance → `data/processed/tennis_events_normalized.parquet` |
| `data/raw/tennis_events_raw.csv` | 204 MB superset, all 63,269 events incl. outrights — **audit trail, do not hand-edit** |
| `data/processed/tennis_events_normalized.parquet` | canonical output |
| `scripts/fetch_trade_history.py` | Data API v2 `/v2/trades` tick fetcher → `data/raw/trades/` + `data/processed/tennis_trade_coverage.parquet` |
| `scripts/build_price_bars.py` | month-streaming OHLCV/VWAP + wide odds series builder |
| `data/raw/trades/year=*/month=*/part-0.parquet` | 859 MB partitioned raw ticks (17,801,514 trades across 27 months, gitignored) |
| `data/processed/tennis_trade_coverage.parquet` | 6.8 MB audit table (62,977 rows; 55,414 traded, 0 truncated, 0 errors) |
| `data/processed/tennis_price_bars.parquet` | 100 MB long OHLCV+VWAP bars (`5m`: 2,761,078 + `1h`: 847,902 = 3,608,980 rows) |
| `data/processed/tennis_event_series.parquet` | 71 MB wide side-by-side odds series (`5m`: 2,041,886 + `1h`: 575,463 = 2,617,349 rows) |
| `scripts/fetch_external_tennis.py` | downloads public Sackmann / TML / `tennis-data.co.uk` / Tennis Abstract Elo / WTA API → `.cache/external/` |
| `scripts/enrich_tennis_data.py` | joins external player bios, Elo, rankings, match stats, and sportsbook odds with provenance |
| `data/processed/tennis_players.parquet` | 674 KB player dimension table (9,553 singles players; 66.1% bio matched, 95–99% match-weighted on ATP/WTA/GS) |
| `data/processed/tennis_match_enrichment.parquet` | 1.5 MB match enrichment (62,977 rows; 12,859 enriched: 6,460 `tennis-data.co.uk` + 10,214 Sackmann, 5,778 Betfair / 1,486 Pinnacle odds, 9,940 serve box scores) |
| `.cache/event_ids_tennis_closed.json` | enumerated event ids (63,269) |
| `.cache/teams_directory.json` | 12,913 player records |
| `.cache/state_tennis_events_raw.json` | fetch batch checkpoint (resume) |
| `.cache/trades_checkpoint.sqlite` | resumable trade backfill checkpoint |

> These figures are a **snapshot**. Re-run the snippet below after any pipeline
> change — stale numbers here are the easiest way to mislead a future agent.

```bash
.venv/bin/python - <<'PY'
import pandas as pd
df = pd.read_parquet('data/processed/tennis_events_normalized.parquet')
print('shape      ', df.shape)
print('dates      ', df.event_date.min(), '->', df.event_date.max())
print('versions   ', df.schema_version.iloc[0], '/', df.normalizer_version.iloc[0])
print('players    ', len(set(df.player_a) | set(df.player_b)), '| tournaments', df.tournament_key.nunique())
print('condition_id', f"{df.condition_id.ne('').mean():.1%}")
print('abbr/country', f"{df.player_a_abbr.ne('').mean():.1%}", f"{df.player_a_country.ne('').mean():.1%}")
PY
```

---

## 3. Non-negotiable invariants

Break any of these and the dataset becomes untrustworthy. They are all
load-bearing; each was added after a real defect (see §8).

1. **Never invent data.** A value that cannot be recovered stays empty and its
   `*_source` column says `unavailable` / `unresolved`. Do not fabricate a
   plausible name, date, or country to raise coverage.
2. **Raise coverage by adding evidence, never by relaxing a guard.** When
   coverage is low, find a new authoritative source (this is how the
   `description` field took name coverage from 87.9% → 100%).
3. **Every recoverable value carries a `*_source` column.** If you add a
   recoverable field, add its provenance column in the same change.
4. **Name rewrites are set-wide.** `player_a`, `player_b`, `matchup`,
   `moneyline_outcomes`, `winner`, `loser` must always agree. Never rewrite one
   without the others.
5. **Moneyline only.** Rows without a moneyline market are dropped in
   `normalize_tennis_events.py`. This is what makes `condition_id` 100%.
6. **Post-boundary rows are read-only.** Rows with
   `event_date >= 2026-02-26` must come out byte-identical. They are the
   reference naming standard the older rows are rewritten *to*.
7. **Parquet join keys are strings.** `record_key`, `event_id`, `condition_id`,
   `clob_token_id_a/b`, `question_id`, `sports_game_id`, `moneyline_market_id`
   are listed in `STRING_FIELDS` so they survive round-trips as text, not floats.
8. **The raw CSV is the audit trail.** It retains original values (surnames,
   descriptions) that the normalised output overwrites. Never edit it by hand.

---

## 4. Architecture / data flow

```
snapshot_teams.py  ──►  .cache/teams_directory.json      (12,913 players)
                              │
fetch_tennis_events.py        │
  1. /events/keyset  ─────────┼──► 63,269 event ids      (.cache/event_ids_*.json)
  2. /events?id=..   ─────────┤    batched hydration (100/req)
  3. extract_row()   ─────────┴──► data/tennis_events_raw.csv   (72 col superset)
                                          │
normalize_tennis_events.py                │
  A. drop non-moneyline  ─────────────────┤  63,269 → 62,977
  B. classify (event_type, status, era)   │
  C. derive tour / tournament             │
  D. directory back-fill (abbr, country)  │
  E. name canonicalisation                │
  F. provenance + Parquet typing  ────────┴──► tennis_events_normalized.{csv,parquet}
```

Stages are independently re-runnable. `normalize` is seconds and hits no
network; only `fetch` is slow (~5 min).

---

## 5. Commands

```bash
# one-time setup
uv venv .venv --python 3.14
uv pip install --python .venv/bin/python -r requirements.txt

# full rebuild
.venv/bin/python scripts/snapshot_teams.py                # ~80 req,  ~40s
.venv/bin/python scripts/fetch_tennis_events.py           # 633 req, ~35min
.venv/bin/python scripts/normalize_tennis_events.py       # no network, seconds
.venv/bin/python scripts/fetch_trade_history.py           # ~21k req, ~47min (resumable)
.venv/bin/python scripts/build_price_bars.py              # no network, ~30s
.venv/bin/python scripts/fetch_external_tennis.py         # downloads public tennis sources, ~35s
.venv/bin/python scripts/enrich_tennis_data.py            # no network, ~45s

# iterate on normalisation only (the common case — no refetch)
.venv/bin/python scripts/normalize_tennis_events.py

# re-extract after changing scripts/fetch_tennis_events.py
.venv/bin/python scripts/fetch_tennis_events.py --no-resume  # --no-resume is REQUIRED
```

Useful flags:

| Flag | Effect |
|---|---|
| `--max-events N` | sample run, e.g. `--max-events 500` |
| `--all` | include open/upcoming events (default: closed only) |
| `--refresh-ids` | re-enumerate the id cache |
| `--no-resume` | ignore the batch checkpoint and start fresh |
| `--keep-non-moneyline` | keep outrights (breaks invariant 5) |
| `--no-name-canonicalisation` | skip step E |
| `--no-directory-backfill` | skip step D |

**Trap:** `fetch` resumes from `.cache/state_<outstem>.json`. If you change
`extract_row()` and re-run without `--no-resume`, it will silently do nothing.
Always pass `--no-resume` after editing the extractor.

---

## 6. Data model

**Join keys** (use these to retrieve historical data from Polymarket later):

| Column | Endpoint |
|---|---|
| `condition_id` | `https://data-api.polymarket.com/v2/trades?condition=<id>` — cursor-paginated, up to 20 comma-separated conditions per request |
| `clob_token_id_a/b` | `https://data-api.polymarket.com/v2/prices-history?token_id=<token>` (5m for last ~21d, 3h–12h for older matches) |
| `event_id` / `record_key` | `https://gamma-api.polymarket.com/events/{id}` |

`clob_token_id_a` is aligned to `player_a` (both are outcome index 0).

**Provenance columns** — the trust interface. Filter on these instead of guessing:

| Column | Values |
|---|---|
| `player_a_abbr_source` | `event.teams` · `directory_exact` · `directory_surname` · `unavailable` |
| `player_a_country_source` | same value space |
| `player_a_name_source` | `original` · `canonical_event_text` · `canonical_event_text_fuzzy` · `canonical_abbr` · `canonical_surname` · `canonical_token` |
| `tour_source` | `api` · `teams_directory` · `tournament_map` · `inferred` · `unavailable` |
| `tournament_source` | `api` · `title` · `none` |

`directory_surname` means "inferred from a surname match" — plausible, lower
confidence than `directory_exact`. `country` is deliberately sparser than `abbr`
because Polymarket stores unknown nationalities as a literal `un` flag.

Full column dictionary: `README.md` §"What's in the data".

---

## 7. API traps (each of these cost real time)

1. **`/events?offset=` fails past ~5,000** with
   `"offset too large, use /events/keyset for deeper pagination"`. Deep
   enumeration *must* use `/events/keyset` with `next_cursor` → `after_cursor`.
2. **Keyset responses are lighter** — they omit `sport`, `teams`,
   `eventMetadata`, `seriesSlug`. Ids must be re-hydrated via
   `GET /events?id=..&id=..` (100 ids per request works; ~949-char URLs).
3. **`limit` is capped at 100** on `/events`, `/events/keyset` and `/teams`
   regardless of the value passed.
4. **`/teams` is the player directory** and is fully enumerable per league:
   atp 1700 · wta 815 · itf 6828 · utr 630 · atp-doubles 2013 · wta-doubles 877 ·
   daviscup 50. `bjkcup`/`wimbledon` return 0. It contains *no* rallies or
   history — only identity attributes.
5. **`description` is the name-ground-truth.** The moneyline description states
   the resolution criteria and names the exact player
   (`"...between Rada Zolotareva and Jana Kovackova..."`). It is more
   authoritative than any global surname index and is required for step E.
6. **Legacy v1 CLOB/Data API endpoints are HTTP 410 Gone** (`clob.polymarket.com/prices-history`
   and `data-api.polymarket.com/trades`). Use Data API v2:
   - `GET /v2/trades?condition=<id1,id2,...>&limit=1000&cursor=<next_cursor>` (max 20
     comma-separated conditions, no offset cap, full tick fidelity across all eras).
   - `GET /v2/prices-history?token_id=<token>` returns 5m buckets only for the last ~21 days
     and downsamples older matches to 3h–12h buckets.
   - Upstream `/v2/trades` occasionally emits corrupt `price > 1` dust fills (2 out of 17.8M ticks);
     keep raw ticks untouched in `data/trades/` and filter `price.between(0, 1)` in `build_price_bars.py`.
7. A `User-Agent` header is required; bare `urllib` gets HTTP 403.

---

## 8. Bugs already fixed — do NOT reintroduce

Each of these shipped at some point and produced wrong data.

| Bug | Mechanism | Fix |
|---|---|---|
| **633 matches mislabelled `futures`** | heuristic matched the literal `" vs "` but 2024/25 US Open titles use `"vs."` | `VS_RE = re.compile(r"\s+vs\.?\s+\|\s+v\s+", re.I)` |
| **Wrong-person rewrites** (`Musetti` → *Costanza* Musetti) | `collapse_variants` treated "same surname" as "same person" | collapse only along **token-subset chains**; different given names ⇒ ambiguous |
| **Sentence fragments as names** (`"Kudermetova are scheduled to"`) | regex `[^\W\d_]` matches **lowercase** letters too | every name token must start with an **uppercase** letter (`_CAP`) |
| **`Washington` → *Washington Cardoso de Matos Junior*** | "any token" tier fired on a place name | restrict the token tier to single-token → exactly-2-token names |
| **Tour filter blocking valid matches** | tour constraint applied to the event-text tier, rejecting cross-tour exhibitions (Sabalenka vs Kyrgios sits under a WTA tag) | tour filter applies to **global tiers only** |
| **`De Minaur` not expanded** | compound surname; `norm_name` collapsed to `first last` | preserve all tokens; match on last token |
| **`Austria`-style diacritics missed** (`Carballés`, `Cerúndolo`) | ASCII-only `[a-zA-Z]` character class | Unicode-aware `[^\W\d_]` |
| **Single-token names shadowing** (`Cerundolo` left unresolved) | single-token directory names polluted the "already a full name" set | only multi-token names count as full names |
| **abbr tier overriding the event text** | tier order put the slug first | event text is **tier 0**; the slug is tier 1 |
| **`Rada Zolotareva` reverted to `Anastasia`** | "prefer the pool spelling" tie-break fired on *different people* | gate the tie-break on `same_person_variant` (given-name similarity ≥ 0.7) |
| **1,416 matchup titles leaked into `tournament`** (`"UTR: A vs. B"`, `"ATP Toronto – A vs. B"`) | `_split_title` checked literal `" vs "` and `:` only | split on `:` or spaced dash (`–`/`—`/`-`) using `VS_RE` in both fetcher and normaliser |

---

## 9. Validation — run before claiming any change is done

```bash
.venv/bin/python - <<'PY'
import json, pandas as pd
df = pd.read_parquet('data/processed/tennis_events_normalized.parquet')

# invariants
assert df.event_type.eq('match').all(),            'non-moneyline rows present'
assert df.has_moneyline.all(),                     'row without a moneyline market'
assert df.record_key.is_unique,                    'duplicate record_key'
assert df.condition_id.ne('').all(),               'missing condition_id'
assert not (df.player_a_name_source.eq('unresolved').any()
            or df.player_b_name_source.eq('unresolved').any()), 'unresolved player name'

# name rewrite consistency
o = df.moneyline_outcomes.map(json.loads)
assert (o.map(lambda v: v[0] if v else None) == df.player_a).all(), 'outcome[0] != player_a'
assert df.winner.eq('').where(df.status.eq('void'), True).all(),   'void row has a winner'
assert df.apply(lambda r: r.winner in json.loads(r.moneyline_outcomes)
                if r.winner else True, axis=1).all(),               'winner not in outcomes'

# post-boundary rows must be untouched (compare against the raw export)
raw = pd.read_csv('data/raw/tennis_events_raw.csv', dtype=str, keep_default_na=False)
post = df[df.event_date >= '2026-02-26'].merge(
    raw[['event_id','player_a','player_b']], on='event_id', suffixes=('','_r'))
assert (post.player_a == post.player_a_r).all(), 'post-boundary player_a changed'
assert (post.player_b == post.player_b_r).all(), 'post-boundary player_b changed'

# no garbage leaked into names
bad = (' vs ', 'against', 'scheduled', ' if ', ' are ', ' the ', ' and ', 'market')
leak = df[df.player_a.map(lambda n: any(w in f' {n} ' for w in bad))]
assert leak.empty, f'sentence fragment leaked: {leak.player_a.head().tolist()}'

print('all invariants hold:', len(df), 'rows')
PY
```

Also check `normalize_tennis_events.py`'s own summary output: `unresolved` must
be absent/zero, and `canonical_event_text` should dominate name rewrites. If
`canonical_abbr` suddenly dominates, Polymarket likely changed the description
wording — investigate before trusting the output.

---

## 10. How to extend

**Add a field to the output**
1. Add it to `CSV_FIELDS` and `extract_row()` in `fetch_tennis_events.py`.
2. Add it to `NORMALIZED_FIELDS` (and `NUMERIC_FIELDS` / `BOOL_FIELDS` /
   `STRING_FIELDS` if it needs a Parquet type) in `normalize_tennis_events.py`.
3. Add its `*_source` column if the value can be missing (invariant 3).
4. Re-run fetch with `--no-resume`, then normalize.
5. Update `README.md` §"What's in the data" and bump `SCHEMA_VERSION`.

**Cover a different sport**
`--tag <slug>` on `fetch_tennis_events.py`. But `NON_TENNIS_TOURS`,
`LEAGUE_TO_TOUR`, `TOURNAMENT_TOUR` and `NAME_FORMAT_BOUNDARY` in the normaliser
are tennis-specific and will need review.

**Change the name-canonicalisation rules**
Everything lives in `NameCanonicalizer` (`normalize_tennis_events.py`). The tier
order is in `_resolve_tiered()`. Any change must keep the §9 validation green
and must not reduce `player_*_name_source` coverage.

---

## 11. Open items

- **106 non-player name slots** stay on the single-name basis by design:
  doubles pairs, Davis Cup country teams, and US college teams mis-tagged `ITF`.
  Filling them would change what those rows mean — decide the semantics first.
- **Only 4,045 rows predate the name boundary.** Low absolute impact; if the
  effort is worth it, an `aliases.json` for residual source typos is the honest
  way to close the last few rather than loosening fuzzy matching.
- **`liquidity` / `volume_24hr`** are live-only fields, near-empty for closed
  events. Do not treat them as meaningful history.
- **Historical price reconstruction** is implemented via `fetch_trade_history.py`
  and `build_price_bars.py` (migrated to Data API v2 `/v2/trades`; see §2 and §7).
- **No git repo.** Consider `git init` so future changes have real history
  instead of relying on this document. Until then, §13 is the change log.

---

## 12. Environment

- Python **3.14**, managed with `uv` (system Python is externally managed —
  plain `pip install` fails with PEP 668).
- `requirements.txt`: `requests`, `pandas`, `pyarrow` (Parquet engine).
- `tennis_events_raw.csv` is 204 MB and the Parquet 27 MB; mind context and disk
  when reading whole files. Prefer the Parquet with `pandas` over the CSV.

---

## 13. Project history & decisions

Chronology for anyone picking this up cold. There is no git history, so this is
the change log. §8 records defects; this section records *why the design is what
it is*.

### Phases

1. **Discovery.** Confirmed the Gamma API shape and immediately hit the
   `offset` cap (~5,000), which is what forces keyset enumeration.
2. **v1 export** (38 columns, 42,384 events). Reached the data but had three
   flaws: 633 matches mislabelled `futures`, no on-chain join keys, and no
   player attributes. **Superseded and deleted.**
3. **Reconciliation research.** Established that the payload is a *superset*
   with uneven coverage, measured the three era boundaries, and found three
   unused sources: `conditionId`/`clobTokenIds` (present even on 2024 rows),
   the `/teams` player directory, and the event `description`.
4. **v2 extraction.** Superset extractor (72 columns) + directory snapshot +
   normaliser with provenance columns; CSV and Parquet outputs.
5. **Scope and column cleanup.** Dropped the two redundant
   `player_*_source` columns (derivable from the abbreviation tier), renamed
   `*_directory_match` → `*_abbr_source`, and restricted the dataset to
   moneyline events — which lifted `condition_id` coverage from 99.4% to 100%.
6. **Name canonicalisation, three attempts.** abbr-first reached 87.9% but
   produced *wrong people*; event-text-first reached 100% and **corrected**
   errors the abbr tier had introduced.
7. **Documentation.** Public `README.md`, operator `AGENTS.md`, v1 artifacts
   removed.

### The name-canonicalisation story (87.9% → 100%)

The goal: rows before 2026-02-26 store surnames (`Shelton`); rewrite them to full
names **without introducing wrong people**. This took six attempts. Coverage was
never the constraint — *validated* coverage was.

**Attempt 1 — one global index** (`abbr` → surname → token).
Reached **96.3%** of 8,090 slots with only 31 unresolved. Validation then found it
was confidently wrong:

| lookup | produced | should be |
|---|---|---|
| `Musetti` | *Costanza* Musetti | *Lorenzo* Musetti |
| `Nakashima` | Bryce Nakashima Nakashima | Brandon Nakashima |
| `Washington` | Washington Cardoso de Matos Junior | *(a place, not a player)* |

Three mechanisms: variant collapsing treated "same surname" as "same person";
single-token directory names counted as "already a full name"; and the token tier
fired on place names.

**Attempt 2 — make it correct.** Collapse only along token-subset chains; only
multi-token names count as full; token tier restricted to single-token →
exactly-2-token. Coverage **fell to 84.5%** (1,162 unresolved). Accepted
knowingly: wrong data is worse than missing data.

**Attempt 3 — use the evidence already present.** Filter candidates by tour
*before* collapsing (a shared surname resolves when the tour leaves one person),
and add a second pass that borrows the partner's league on Grand Slam rows.
**87.9%**, 893 unresolved — but only **115 distinct surnames** caused all of them,
and every one existed elsewhere in the dataset. Discovery was not the problem;
disambiguation was.

**Attempt 4 — the unlock: the event `description`.** The moneyline description
states the resolution criteria and names the exact player the market resolves on.
Added as tier 0. **98.4%**, 35 unresolved. It also *corrected* our errors:
"Anastasia Zolotareva" was really **Rada Zolotareva**, and we had conflated the
Kudermetova sisters.

**Attempt 5 — the last mile.** Unicode-aware tokens (`Carballés`, `Cerúndolo`),
lowercase nobiliary particles (`de Jong`, `de Minaur`), surname-first matching
(`Wu Yibing`), and positional pairing from `"between A and B"` (the only
discriminator when both players share a surname, e.g. Matilde vs Francisca Jorge).
Two self-inflicted regressions, both caught by validation: a "prefer the pool
spelling" tie-break silently reverted the Zolotareva fix (gated on given-name
similarity), and the Unicode regex `[^\W\d_]` matched **lowercase** letters, so
it captured `"Kudermetova are scheduled to"` (gated on uppercase token start).
Also dropped the tour filter from tier 0 — it was rejecting valid cross-tour
exhibitions. **7 unresolved** → **1** (the source typo `Frtiz`).

**Attempt 6 — the typo tier.** Guarded fuzzy match restricted to the event's own
names: surname ≥4 characters, similarity ≥0.8, and clearly ahead of the runner-up.
`Frtiz` → `Taylor Fritz`. **0 unresolved.**

**Result: 100% of player slots.** The 106 remaining single-name values are not
players (doubles pairs, Davis Cup countries, mis-tagged college teams) and are
left untouched by design.

The decisive validation was cross-checking event text against the abbreviation
index: **99.4% agreement (7,024 / 7,068)**, and the disagreements were the abbr
index being wrong. That is why event text outranks it in the tier order.

**Lesson worth carrying forward:** an index that is 96% confident and confidently
wrong is more dangerous than one that is 84% honest. Validate with an independent
source before trusting a coverage number.

### Decisions and rejected alternatives

| Decision | Why | Rejected alternative |
|---|---|---|
| Keyset pagination | `offset` is capped at ~5,000 | date-window paging (fragile, misses events) |
| Batch hydration via `?id=` | keyset payloads omit `sport`/`teams`/`eventMetadata` | one GET per event (42k requests) |
| Moneyline events only | it is the analysable unit, and it makes `condition_id` 100% | keep outrights (dilutes coverage, no join key) |
| `*_source` provenance columns | older rows are patchy; analysis needs a trust interface | imputing values (invents data) |
| Drop `player_*_source` | fully derivable from `*_abbr_source` | keep both (redundant, drifts) |
| Event text as name tier 0 | it states the market's own resolution criteria | global surname index (produced wrong people) |
| Refuse ambiguity | correctness beats coverage | fuzzy-match everything (rejected as unsafe) |
| Doubles kept as one column | pairs are not two independent players | split into 4 player columns |
| Post-boundary rows immutable | they are the naming standard to converge on | rewrite both eras to a new scheme |

### Picking this up cold

1. Read §3 (invariants) and §8 (defects) — they are the expensive knowledge.
2. Run the §9 validation to confirm the current data is sane.
3. Refresh §2 with its snippet before quoting any figure.
4. Most changes only need `normalize_tennis_events.py` (seconds, no network).
