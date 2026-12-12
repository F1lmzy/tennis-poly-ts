#!/usr/bin/env python3
"""
Normalise the raw Gamma tennis export into one analysis-ready table.

Inputs
------
  data/tennis_events_raw.csv      superset extract from fetch_tennis_events.py
  .cache/teams_directory.json     snapshot from snapshot_teams.py

Outputs
-------
  tennis_events_normalized.csv
  tennis_events_normalized.parquet

What this pass does
-------------------
1. Keeps only moneyline (head-to-head) events; outright/futures rows are dropped.
2. Fixes classification defects (match vs outright, void matches).
3. Fills derivable fields (series_slug, market_types, tour, dates).
4. Back-fills participant attributes from the /teams directory.
5. Canonicalises participant names: every event before NAME_FORMAT_BOUNDARY uses
   a single-name basis ("Shelton", "De Minaur", "Qinwen") while later events use
   the full display name ("Ben Shelton"). Pre-boundary rows are rewritten to the
   full-name form so the two eras can be compared directly.
6. Records WHERE each recoverable value came from, so analysis can filter on
   trust level instead of guessing.

Nothing is invented: a value that cannot be recovered stays empty and its
`*_source` column says `unavailable` / `unresolved`.

    python3 normalize_tennis_events.py
    python3 normalize_tennis_events.py --no-directory-backfill
    python3 normalize_tennis_events.py --keep-non-moneyline
    python3 normalize_tennis_events.py --no-name-canonicalisation
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import unicodedata
from collections import Counter, defaultdict
from datetime import datetime, timezone
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any

SCHEMA_VERSION = "3.1.0"
NORMALIZER_VERSION = "normalize-3.1.0"
VOID_PRICES = '["0.5", "0.5"]'
REPO_ROOT = Path(__file__).resolve().parent.parent

# Observed boundaries in Polymarket's payload coverage.
MATCH_LAUNCH_DATE = "2025-08-24"      # head-to-head matches start appearing
FULL_METADATA_DATE = "2026-01-01"     # sport/tour present on ~all events
NAME_FORMAT_BOUNDARY = "2026-02-26"   # participants switch to full display names

# Team competitions use country names in the participant slot, not players.
TEAM_COMPETITIONS = {"Davis Cup", "Billie Jean King Cup"}
# non-tennis events mis-tagged `tennis` upstream
NON_TENNIS_TOURS = {"College Football"}

TOURNAMENT_TOUR: dict[str, tuple[str, str]] = {
    "us open": ("Grand Slam", "grandslam"),
    "us open winner (m)": ("Grand Slam", "grandslam"),
    "us open winner (w)": ("Grand Slam", "grandslam"),
    "wimbledon": ("Grand Slam", "grandslam"),
    "french open": ("Grand Slam", "grandslam"),
    "french open winner": ("Grand Slam", "grandslam"),
    "australian open": ("Grand Slam", "grandslam"),
    "laver cup": ("Exhibition", "exhibition"),
    "six kings slam": ("Exhibition", "exhibition"),
    "six kings slam winner": ("Exhibition", "exhibition"),
    "davis cup": ("Davis Cup", "daviscup"),
    "davis cup quarterfinals": ("Davis Cup", "daviscup"),
    "davis cup semi finals": ("Davis Cup", "daviscup"),
    "korea open": ("WTA Tour", "wta"),
    "singles tennis winner (m)": ("Olympics", "olympics"),
    "doubles tennis winner (m)": ("Olympics", "olympics"),
}

LEAGUE_TO_TOUR = {
    "atp": ("ATP Tour", "atp"),
    "wta": ("WTA Tour", "wta"),
    "itf": ("ITF", "itf"),
    "utr": ("UTR", "utr"),
    "atp-doubles": ("ATP Doubles", "atp-doubles"),
    "wta-doubles": ("WTA Doubles", "wta-doubles"),
    "daviscup": ("Davis Cup", "daviscup"),
    "bjkcup": ("Billie Jean King Cup", "bjkcup"),
    "challenger": ("ATP Challenger Tour", "challenger"),
}

# /teams stores doubles pairs ("Cobolli/Shelton") beside the individuals, so pair
# entries must not win a singles lookup by surname alone.
DOUBLES_LEAGUES = {"atp-doubles", "wta-doubles"}
# the same person is often listed under several leagues (atp + daviscup + itf)
LEAGUE_RANK = {"atp": 0, "wta": 0, "daviscup": 1, "bjkcup": 1, "challenger": 1,
               "itf": 2, "utr": 2, "atp-doubles": 3, "wta-doubles": 3}

NORMALIZED_FIELDS = [
    # identity / rejoin keys
    "record_key",
    "event_id",
    "event_slug",
    "event_url",
    "condition_id",
    "clob_token_id_a",
    "clob_token_id_b",
    "question_id",
    "moneyline_market_id",
    "sports_game_id",
    "optic_fixture_id",
    # classification
    "event_type",
    "status",
    "has_moneyline",
    "is_doubles",
    "era",
    "cohort",
    # tournament / tour
    "tour",
    "tour_id",
    "tour_source",
    "series_slug",
    "tournament",
    "tournament_key",
    "tournament_source",
    "event_format",
    # participants
    "matchup",
    "player_a",
    "player_b",
    "player_a_abbr",
    "player_b_abbr",
    "player_a_alias",
    "player_b_alias",
    "player_a_country",
    "player_b_country",
    "player_a_provider_id",
    "player_b_provider_id",
    "player_a_pm_team_id",
    "player_b_pm_team_id",
    "player_a_abbr_source",
    "player_b_abbr_source",
    "player_a_country_source",
    "player_b_country_source",
    "player_a_name_source",
    "player_b_name_source",
    # dates
    "event_date",
    "start_time_utc",
    "game_start_time_utc",
    "end_date",
    "closed_time_utc",
    # state
    "closed",
    "active",
    "archived",
    "uma_resolution_status",
    "resolved_by",
    # economics
    "volume",
    "volume_24hr",
    "volume_1wk",
    "volume_1mo",
    "liquidity",
    "open_interest",
    # markets / outcome
    "market_count",
    "market_types",
    "moneyline_outcomes",
    "moneyline_prices",
    "winner",
    "winner_price",
    "loser",
    # meta
    "title",
    "tags",
    "schema_version",
    "normalizer_version",
    "normalized_at",
]

NUMERIC_FIELDS = ["volume", "volume_24hr", "volume_1wk", "volume_1mo",
                  "liquidity", "open_interest", "winner_price", "market_count"]
BOOL_FIELDS = ["has_moneyline", "is_doubles", "closed", "active", "archived"]
# rejoin keys must survive Parquet round-trips (and Excel) as text, not numbers
STRING_FIELDS = ["record_key", "event_id", "condition_id", "clob_token_id_a",
                 "clob_token_id_b", "question_id", "sports_game_id", "moneyline_market_id"]


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
def norm_tokens(name: str) -> str:
    """Fold a name to lowercase ASCII tokens, preserving every token."""
    text = unicodedata.normalize("NFKD", name or "")
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = re.sub(r"[^a-z0-9 ]", " ", text.lower())
    return re.sub(r"\s+", " ", text).strip()


# Unicode-aware name tokens: must handle "Carballés", "Cerúndolo", "Auger-Aliassime",
# and every token must START with an uppercase letter so that sentence fragments
# such as "Kudermetova are scheduled to" are never captured.
_CAP = r"[^\W\d_a-z]"
_TOKEN = rf"{_CAP}[^\W\d_'\-]*(?:['\-][^\W\d_]+)*"
# lowercase nobiliary particles that appear mid-name: "Jesper de Jong", "Alex de Minaur"
_PARTICLE = (r"(?:de|van|der|den|von|del|della|da|dos|das|la|le|di|du|ter|ten|mac|bin|ibn|of)")
_NAME_SEQ = rf"{_TOKEN}(?:\s+(?:{_PARTICLE}\s+)?{_TOKEN}){{0,3}}"
EVENT_NAME_RE = re.compile(rf"\b({_NAME_SEQ})\b")
# the description states the pairing directly: "... match between A and B in the ..."
BETWEEN_RE = re.compile(rf"\bbetween\s+({_NAME_SEQ})\s+and\s+({_NAME_SEQ})\b")

_TEXT_FIELDS = ("description", "moneyline_description", "title", "moneyline_question")
VS_RE = re.compile(r"\s+vs\.?\s+|\s+v\s+", re.I)
DASH_SEP_RE = re.compile(r"\s+[–—-]\s+")


def split_title(title: str) -> tuple[str, str]:
    """Return (tournament, matchup) from 'Tournament: A vs[.] B' or 'Tournament – A vs[.] B'."""
    if not title:
        return "", ""
    head, sep, tail = title.partition(":")
    if sep and VS_RE.search(tail):
        return head.strip(), tail.strip()
    match = DASH_SEP_RE.search(title)
    if match:
        left, right = title[:match.start()].strip(), title[match.end():].strip()
        if VS_RE.search(right) and not VS_RE.search(left):
            return left, right
        if VS_RE.search(left) and not VS_RE.search(right):
            return right, left
    if VS_RE.search(title):
        return "", title.strip()
    return title.strip(), ""


def extract_event_names(row: dict[str, str]) -> set[str]:
    """Full names named by the event's own resolution text.

    The moneyline description states the resolution criteria, e.g.
    "This market refers on the tennis match between Rada Zolotareva and Jana
    Kovackova ... This market will resolve to 'Rada Zolotareva' if ...". That is
    the most authoritative naming source available: it identifies the *exact*
    player the market is about, unlike a global surname index.
    """
    names: set[str] = set()
    for field in _TEXT_FIELDS:
        text = row.get(field)
        if not text:
            continue
        for match in EVENT_NAME_RE.findall(str(text)):
            if len(norm_tokens(match).split()) >= 2:
                names.add(match.strip())
    return names


def extract_ordered_participants(row: dict[str, str]) -> list[str]:
    """Participants in declared order from "between A and B".

    Position is the only discriminator when both players share a surname
    ("Matilde Jorge vs Francisca Jorge"), and the description lists them in the
    same order as the moneyline outcomes.
    """
    for field in _TEXT_FIELDS:
        text = row.get(field)
        if not text:
            continue
        match = BETWEEN_RE.search(str(text))
        if match:
            return [match.group(1).strip(), match.group(2).strip()]
    return []


def tournament_key(name: str) -> str:
    text = unicodedata.normalize("NFKD", name or "")
    text = "".join(ch for ch in text if not unicodedata.combining(ch)).lower()
    text = re.sub(r"^itf\s+", "", text)
    text = re.sub(r"\s+winner.*$", "", text)
    return re.sub(r"[^a-z0-9]+", "-", text).strip("-")


def truthy(value: Any) -> bool:
    return str(value).strip().lower() in {"true", "1", "yes"}


def to_float(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def same_person_variant(a: str, b: str) -> bool:
    """True when two names are spelling variants of one person.

    "Francis Tiafoe" / "Frances Tiafoe" -> True (market text typo)
    "Tomas Martin Etcheverry" / "Tomas Etcheverry" -> True
    "Rada Zolotareva" / "Anastasia Zolotareva" -> False (different people)
    "Veronika Kudermetova" / "Polina Kudermetova" -> False
    """
    ta, tb = norm_tokens(a).split(), norm_tokens(b).split()
    if not ta or not tb or ta[-1] != tb[-1]:
        return False
    given_a, given_b = " ".join(ta[:-1]), " ".join(tb[:-1])
    if given_a == given_b:
        return True
    if not given_a or not given_b:
        return False
    return SequenceMatcher(None, given_a, given_b).ratio() >= 0.7


def collapse_variants(names: set[str]) -> str | None:
    """Pick one display name from variants that share a key.

    Variants are only collapsed when their token sets form a subset chain, i.e.
    one is the same person written with fewer tokens:
        {Anastasia Zolotareva, Zolotareva}      -> Anastasia Zolotareva
    Different people who merely share a surname must stay ambiguous:
        {Brandon Nakashima, Bryce Nakashima}    -> None
        {Lorenzo Musetti, COSTANZA MUSETTI}     -> None
    """
    if len(names) == 1:
        return next(iter(names))
    token_sets = {name: frozenset(norm_tokens(name).split()) for name in names}
    token_sets = {name: ts for name, ts in token_sets.items() if ts}
    if not token_sets:
        return None
    maximal = [name for name, ts in token_sets.items()
               if not any(ts < other for other in token_sets.values())]
    distinct = {token_sets[name] for name in maximal}
    if len(distinct) != 1:
        return None
    target = next(iter(distinct))
    return max((n for n in maximal if token_sets[n] == target),
               key=lambda n: len(norm_tokens(n).split()))


# --------------------------------------------------------------------------- #
# /teams directory
# --------------------------------------------------------------------------- #
class Directory:
    """Polymarket /teams snapshot with tiered name matching.

    Events before the sports `teams[]` block existed often carry surnames only
    ("Shelton", "De Minaur"), so a full-name index is not enough. Three buckets
    are consulted in decreasing confidence; a candidate is accepted only when
    unique, optionally after narrowing by the event's tour.
    """

    def __init__(self, path: Path) -> None:
        self.by_full: dict[str, list[dict[str, Any]]] = {}
        self.by_first_last: dict[str, list[dict[str, Any]]] = {}
        self.by_surname: dict[str, list[dict[str, Any]]] = {}
        self.records: list[dict[str, Any]] = []
        self.count = 0
        if not path.exists():
            return
        self.records = json.loads(path.read_text())
        for record in self.records:
            tokens = norm_tokens(record.get("name") or "").split()
            if not tokens:
                continue
            flag = ""
            match = re.search(r"country-flags/([a-z]{2,3})\.png", str(record.get("logo") or ""), re.I)
            if match:
                flag = match.group(1).lower()
            full = " ".join(tokens)
            entry = {
                "name": str(record.get("name") or ""),
                "name_key": full,
                "league": str(record.get("league") or ""),
                "abbreviation": str(record.get("abbreviation") or ""),
                "alias": str(record.get("alias") or ""),
                "provider_id": str(record.get("providerId") or ""),
                "pm_team_id": str(record.get("id") or ""),
                "country": "" if flag in ("", "un") else flag,
            }
            self.by_full.setdefault(full, []).append(entry)
            first_last = f"{tokens[0]} {tokens[-1]}"
            if first_last != full:
                self.by_first_last.setdefault(first_last, []).append(entry)
            self.by_surname.setdefault(tokens[-1], []).append(entry)
            self.count += 1

    @staticmethod
    def _pick(candidates: list[dict[str, Any]], tour_id: str) -> dict[str, Any] | None:
        """Collapse duplicate identities, then accept a unique candidate."""
        best: dict[str, dict[str, Any]] = {}
        for candidate in candidates:
            key = candidate["name_key"]
            current = best.get(key)
            if current is None or LEAGUE_RANK.get(candidate["league"], 9) < LEAGUE_RANK.get(current["league"], 9):
                best[key] = candidate
        pool = list(best.values())
        if len(pool) == 1:
            return pool[0]
        preferred = LEAGUE_TO_TOUR.get(tour_id, (None, None))[1]
        if preferred:
            narrowed = [c for c in pool if c["league"] == preferred]
            if len(narrowed) == 1:
                return narrowed[0]
            if narrowed:
                pool = narrowed
        if tour_id not in DOUBLES_LEAGUES:
            singles = [c for c in pool if c["league"] not in DOUBLES_LEAGUES]
            if len(singles) == 1:
                return singles[0]
            if singles:
                pool = singles
        return pool[0] if len(pool) == 1 else None

    def resolve(self, name: str, tour_id: str) -> tuple[dict[str, Any] | None, str]:
        tokens = norm_tokens(name).split()
        if not tokens:
            return None, "miss"
        full = " ".join(tokens)
        first_last = f"{tokens[0]} {tokens[-1]}"
        surname = tokens[-1]
        saw_candidate = False
        for key, bucket, tier in ((full, self.by_full, "exact"),
                                  (first_last, self.by_first_last, "exact"),
                                  (surname, self.by_surname, "surname")):
            candidates = bucket.get(key)
            if not candidates:
                continue
            chosen = self._pick(candidates, tour_id)
            if chosen:
                return chosen, tier
            saw_candidate = True
        return None, "ambiguous" if saw_candidate else "miss"


# --------------------------------------------------------------------------- #
# participant-name canonicalisation
# --------------------------------------------------------------------------- #
class NameCanonicalizer:
    """Rewrite single-name-basis participants to the post-2026 full display name.

    Built from the post-boundary era (Polymarket's own current naming) plus the
    /teams directory. Lookups are tiered: abbreviation (strongest, it is
    Polymarket's own player slug) -> surname -> any token (covers the
    given-name-first ordering Polymarket uses for some Chinese players).
    """

    def __init__(self) -> None:
        self._by_abbr: dict[str, set[str]] = defaultdict(set)
        self._by_surname: dict[str, set[str]] = defaultdict(set)
        self._by_token: dict[str, set[str]] = defaultdict(set)
        self._leagues: dict[str, set[str]] = defaultdict(set)
        self.full_names: set[str] = set()
        self.by_abbr: dict[str, str] = {}
        self.by_surname: dict[str, str] = {}
        self.by_token: dict[str, str] = {}

    def add(self, name: str, abbr: str = "", league: str = "") -> None:
        name = (name or "").strip()
        if not name or "/" in name:
            return
        tokens = norm_tokens(name).split()
        if not tokens:
            return
        # only multi-token names count as "already a full display name"; single
        # tokens are surnames even when the upstream directory stores them alone
        if len(tokens) > 1:
            self.full_names.add(norm_tokens(name))
        if league:
            self._leagues[name].add(league)
        if abbr.strip():
            self._by_abbr[abbr.strip()].add(name)
        self._by_surname[tokens[-1]].add(name)
        for token in tokens:
            self._by_token[token].add(name)

    def build(self) -> None:
        self.by_abbr = {k: c for k in self._by_abbr if (c := collapse_variants(self._by_abbr[k]))}
        self.by_surname = {k: c for k in self._by_surname if (c := collapse_variants(self._by_surname[k]))}
        self.by_token = {k: c for k in self._by_token if (c := collapse_variants(self._by_token[k]))}

    def _tour_allows(self, name: str, tour_id: str) -> bool:
        """Reject a candidate whose league contradicts the event's tour."""
        expected = LEAGUE_TO_TOUR.get(tour_id, (None, None))[1]
        if not expected:
            return True
        leagues = self._leagues.get(name)
        return not leagues or expected in leagues

    def _lookup(self, bucket: dict[str, set[str]], key: str, tour_id: str) -> str:
        """Filter candidates by tour FIRST, then collapse; ambiguity yields ""."""
        candidates = bucket.get(key)
        if not candidates:
            return ""
        allowed = {c for c in candidates if self._tour_allows(c, tour_id)}
        if not allowed:
            return ""
        return collapse_variants(allowed) or ""

    def tour_hint(self, name: str) -> str:
        """League of a resolved name, used to retry the partner's lookup."""
        leagues = self._leagues.get(name) or set()
        for preferred in ("atp", "wta", "daviscup", "bjkcup", "itf"):
            if preferred in leagues:
                return preferred
        return ""

    def resolve(self, name: str, abbr: str = "", tour_id: str = "",
                event_names: set[str] | None = None,
                preferred: list[str] | None = None) -> tuple[str, str]:
        """Return (canonical_name_or_empty, source). A no-op rewrite reports
        `original` so the source column only ever marks real changes."""
        name = (name or "").strip()
        if not name or "/" in name:
            return "", "original"
        found, source = self._resolve_tiered(name, abbr, tour_id,
                                             event_names or set(), preferred or [])
        if found and norm_tokens(found) == norm_tokens(name):
            return "", "original"
        return found, source

    def _in_pool(self, name: str) -> bool:
        return norm_tokens(name) in self.full_names

    def _resolve_tiered(self, name: str, abbr: str, tour_id: str,
                        event_names: set[str], preferred: list[str]) -> tuple[str, str]:
        tokens = norm_tokens(name).split()
        if not tokens:
            return "", "original"

        # ---- tier 0: the event's own resolution text ---------------------- #
        # No tour filter here: the market text names the exact player, and
        # exhibitions / mixed events legitimately cross tours (Sabalenka vs
        # Kyrgios sits under a WTA tag but resolves on an ATP player).
        event_ans = ""
        for candidate in preferred:
            cand_tokens = norm_tokens(candidate).split()
            if cand_tokens and cand_tokens[-1] == tokens[-1]:
                event_ans = candidate
                break
        if not event_ans and event_names:
            last = {n for n in event_names
                    if (t := norm_tokens(n).split()) and t[-1] == tokens[-1]}
            if not last and len(tokens) == 1:
                # surname written first ("Wu Yibing") or a compound surname with
                # the given name omitted elsewhere in the text ("Carballes" ->
                # "Roberto Carballés Baena"); collapse picks the fullest variant
                last = {n for n in event_names
                        if tokens[0] in (t := norm_tokens(n).split())}
            if last:
                event_ans = collapse_variants(last) or ""
        # last resort: the source occasionally misspells a surname ("Frtiz" for
        # "Fritz"). Match fuzzily but only against this event's own names, only
        # for surnames long enough to be distinctive, and only when clearly ahead
        # of the runner-up.
        if not event_ans and event_names and len(tokens[-1]) >= 4:
            scored = sorted(((SequenceMatcher(None, tokens[-1], t[-1]).ratio(), n)
                             for n in event_names
                             if len(t := norm_tokens(n).split()) >= 2), reverse=True)
            if scored:
                runner_up = scored[1][0] if len(scored) > 1 else 0.0
                if scored[0][0] >= 0.8 and runner_up < 0.8:
                    return scored[0][1], "canonical_event_text_fuzzy"

        # ---- tier 1: Polymarket's own player slug ------------------------- #
        abbr_ans = self._lookup(self._by_abbr, abbr, tour_id) if abbr else ""

        if event_ans and abbr_ans:
            te, ta = set(norm_tokens(event_ans).split()), set(norm_tokens(abbr_ans).split())
            if te < ta:
                return abbr_ans, "canonical_abbr"
            if ta < te:
                return event_ans, "canonical_event_text"
            if te != ta:
                # same person spelled differently -> prefer the canonical pool
                # spelling; genuinely different people -> trust the market's own
                # text, which names the player the market actually resolves on
                if (same_person_variant(event_ans, abbr_ans)
                        and not self._in_pool(event_ans) and self._in_pool(abbr_ans)):
                    return abbr_ans, "canonical_abbr"
            return event_ans, "canonical_event_text"
        if event_ans:
            return event_ans, "canonical_event_text"
        if abbr_ans:
            return abbr_ans, "canonical_abbr"

        if len(tokens) > 1 and norm_tokens(name) in self.full_names:
            return "", "original"
        found = self._lookup(self._by_surname, tokens[-1], tour_id)
        if found:
            return found, "canonical_surname"
        # given-name-first ordering ("Qinwen" -> "Qinwen Zheng"): only for a bare
        # single token resolving to a two-token name, so place names such as
        # "Washington" cannot match "Washington Cardoso de Matos Junior"
        if len(tokens) == 1:
            found = self._lookup(self._by_token, tokens[0], tour_id)
            if found and len(norm_tokens(found).split()) == 2:
                return found, "canonical_token"
        return "", "unresolved"


# --------------------------------------------------------------------------- #
# per-row derivation
# --------------------------------------------------------------------------- #
def derive_tour(row: dict[str, str], dir_a: dict[str, Any] | None,
                dir_b: dict[str, Any] | None, tournament: str = "") -> tuple[str, str, str]:
    if row.get("tour") and row.get("tour_id"):
        return row["tour"], row["tour_id"], "api"
    tourn_name = tournament or str(row.get("tournament") or "")
    mapped = TOURNAMENT_TOUR.get(tourn_name.strip().lower())
    if mapped:
        return mapped[0], mapped[1], "tournament_map"
    for candidate in (dir_a, dir_b):
        league = (candidate or {}).get("league") or ""
        if league in LEAGUE_TO_TOUR:
            name, key = LEAGUE_TO_TOUR[league]
            return name, key, "teams_directory"
    if row.get("tour_id"):
        return row.get("tour", ""), row["tour_id"], "inferred"
    return "", "", "unavailable"


def derive_status(row: dict[str, str]) -> str:
    if row.get("winner"):
        return "resolved"
    if str(row.get("moneyline_prices") or "").strip() == VOID_PRICES:
        return "void"
    if not truthy(row.get("closed")):
        return "open"
    return "closed_unresolved"


def derive_era(row: dict[str, str]) -> str:
    """Coarse API-coverage era, purely descriptive (kept separate from event_type)."""
    date = str(row.get("event_date") or "")
    if not date:
        return "unknown"
    if date < MATCH_LAUNCH_DATE:
        return "pre_match_launch"
    if date < FULL_METADATA_DATE:
        return "match_launch"
    return "full_metadata"


def derive_cohort(row: dict[str, str]) -> str:
    if row.get("event_type") == "futures":
        return "futures"
    if truthy(row.get("teams_present")):
        return "rich"
    if row.get("sport_key") or row.get("tour_id"):
        return "sport_only"
    return "bare"


def normalize_row(row: dict[str, str], directory: Directory, canonicalizer: NameCanonicalizer,
                  backfill: bool, canonicalise: bool) -> dict[str, Any]:
    tour_id_raw = row.get("tour_id") or ""

    # ---- participant attribute back-fill ---------------------------------- #
    dir_a = dir_b = None
    tier_a = tier_b = ""
    if backfill:
        # attempt the directory whenever the event payload lacks the attribute,
        # including "rich" events whose teams[] entry did not match the outcome name
        if not str(row.get("player_a_abbr") or "").strip():
            dir_a, tier_a = directory.resolve(row.get("player_a") or "", tour_id_raw)
        if not str(row.get("player_b_abbr") or "").strip():
            dir_b, tier_b = directory.resolve(row.get("player_b") or "", tour_id_raw)
        # second pass: a resolved partner tells us the tour, which disambiguates
        # surnames on Grand Slam rows where the tournament carries no gender
        if dir_a is None and dir_b is not None and dir_b.get("league"):
            dir_a, tier_a = directory.resolve(row.get("player_a") or "", dir_b["league"])
        if dir_b is None and dir_a is not None and dir_a.get("league"):
            dir_b, tier_b = directory.resolve(row.get("player_b") or "", dir_a["league"])

    def attribute(side: str, key: str) -> tuple[str, str]:
        """Return (value, source), preferring the event payload over the directory."""
        raw_key = {"abbr": f"player_{side}_abbr", "alias": f"player_{side}_alias",
                   "country": f"player_{side}_country",
                   "provider_id": f"player_{side}_provider_id",
                   "pm_team_id": f"player_{side}_pm_team_id"}[key]
        raw = str(row.get(raw_key) or "").strip()
        if raw and raw != "un":
            return raw, "event.teams"
        candidate, tier = (dir_a, tier_a) if side == "a" else (dir_b, tier_b)
        if candidate:
            directory_key = {"abbr": "abbreviation", "alias": "alias", "country": "country",
                             "provider_id": "provider_id", "pm_team_id": "pm_team_id"}[key]
            value = str(candidate.get(directory_key) or "").strip()
            if value and value != "un":
                return value, f"directory_{tier}"
        return "", "unavailable"

    abbr_a, abbr_a_src = attribute("a", "abbr")
    abbr_b, abbr_b_src = attribute("b", "abbr")
    alias_a, _ = attribute("a", "alias")
    alias_b, _ = attribute("b", "alias")
    country_a, country_a_src = attribute("a", "country")
    country_b, country_b_src = attribute("b", "country")
    provider_a, _ = attribute("a", "provider_id")
    provider_b, _ = attribute("b", "provider_id")
    pm_team_a, _ = attribute("a", "pm_team_id")
    pm_team_b, _ = attribute("b", "pm_team_id")

    league = str(row.get("tournament_league") or "").strip()
    if league:
        tournament = league
        tournament_source = "api"
    else:
        tournament = split_title(str(row.get("title") or ""))[0]
        tournament_source = "title" if tournament else "none"

    tour, tour_id, tour_source = derive_tour(row, dir_a, dir_b, tournament)

    # ---- participant name canonicalisation -------------------------------- #
    player_a = str(row.get("player_a") or "")
    player_b = str(row.get("player_b") or "")
    name_src_a = name_src_b = "original"
    is_doubles = "/" in player_a or "/" in player_b
    outcomes: list[str] = []
    prices: list[str] = []
    try:
        outcomes = [str(o).strip() for o in json.loads(row.get("moneyline_outcomes") or "[]")]
        prices = [str(p).strip() for p in json.loads(row.get("moneyline_prices") or "[]")]
    except (json.JSONDecodeError, TypeError):
        outcomes, prices = [], []

    eligible = (canonicalise and row.get("event_date", "") < NAME_FORMAT_BOUNDARY
                and not is_doubles and tour not in TEAM_COMPETITIONS
                and tour not in NON_TENNIS_TOURS
                and not str(row.get("event_slug") or "").startswith("cfb-"))
    if eligible:
        event_names = extract_event_names(row)
        ordered = extract_ordered_participants(row)
        preferred_a = ordered[:1]
        preferred_b = ordered[1:2]
        new_a, src_a = canonicalizer.resolve(player_a, abbr_a, tour_id, event_names, preferred_a)
        new_b, src_b = canonicalizer.resolve(player_b, abbr_b, tour_id, event_names, preferred_b)
        # second pass: a resolved partner identifies the tour, which disambiguates
        # shared surnames ("Paul", "Navarro", "Musetti") on rows whose own
        # tournament carries no gender/tour information
        if not new_a and new_b:
            hint = canonicalizer.tour_hint(new_b)
            if hint:
                retry, src = canonicalizer.resolve(player_a, abbr_a, hint, event_names, preferred_a)
                if retry:
                    new_a, src_a = retry, src
        if not new_b and new_a:
            hint = canonicalizer.tour_hint(new_a)
            if hint:
                retry, src = canonicalizer.resolve(player_b, abbr_b, hint, event_names, preferred_b)
                if retry:
                    new_b, src_b = retry, src
        name_src_a, name_src_b = src_a, src_b
        if new_a:
            player_a = new_a
        if new_b:
            player_b = new_b
        if len(outcomes) == 2:
            # outcomes are aligned to player_a/player_b at extraction time
            mapped = [player_a if new_a else outcomes[0], player_b if new_b else outcomes[1]]
            outcomes = mapped
            try:
                values = [float(p) for p in prices]
            except ValueError:
                values = []
            if len(values) == 2 and max(values) >= 0.99:
                top = max(range(2), key=lambda i: values[i])
                row = dict(row)
                row["winner"] = outcomes[top]
                row["loser"] = outcomes[1 - top]

    matchup = f"{player_a} vs {player_b}" if player_a and player_b else (row.get("matchup") or "")

    market_types = [t for t in str(row.get("market_types") or "").split("|") if t]
    has_moneyline = bool(row.get("moneyline_outcomes"))
    if has_moneyline and "moneyline" not in market_types:
        market_types = sorted(set(market_types) | {"moneyline"})

    return {
        "record_key": row.get("record_key") or f"pm:{row.get('event_id')}",
        "event_id": row.get("event_id") or "",
        "event_slug": row.get("event_slug") or "",
        "event_url": row.get("event_url") or "",
        "condition_id": row.get("condition_id") or "",
        "clob_token_id_a": row.get("clob_token_id_a") or "",
        "clob_token_id_b": row.get("clob_token_id_b") or "",
        "question_id": row.get("question_id") or "",
        "moneyline_market_id": row.get("moneyline_market_id") or "",
        "sports_game_id": row.get("sports_game_id") or "",
        "optic_fixture_id": row.get("optic_fixture_id") or "",
        "event_type": row.get("event_type") or "",
        "status": derive_status(row),
        "has_moneyline": has_moneyline,
        "is_doubles": is_doubles,
        "era": derive_era(row),
        "cohort": derive_cohort(row),
        "tour": tour,
        "tour_id": tour_id,
        "tour_source": tour_source,
        "series_slug": row.get("series_slug") or tour_id,
        "tournament": tournament,
        "tournament_key": tournament_key(tournament),
        "tournament_source": tournament_source,
        "event_format": row.get("event_format") or "",
        "matchup": matchup,
        "player_a": player_a,
        "player_b": player_b,
        "player_a_abbr": abbr_a,
        "player_b_abbr": abbr_b,
        "player_a_alias": alias_a,
        "player_b_alias": alias_b,
        "player_a_country": country_a,
        "player_b_country": country_b,
        "player_a_provider_id": provider_a,
        "player_b_provider_id": provider_b,
        "player_a_pm_team_id": pm_team_a,
        "player_b_pm_team_id": pm_team_b,
        "player_a_abbr_source": abbr_a_src,
        "player_b_abbr_source": abbr_b_src,
        "player_a_country_source": country_a_src,
        "player_b_country_source": country_b_src,
        "player_a_name_source": name_src_a,
        "player_b_name_source": name_src_b,
        "event_date": row.get("event_date") or "",
        "start_time_utc": row.get("start_time_utc") or "",
        "game_start_time_utc": row.get("game_start_time_utc") or "",
        "end_date": row.get("end_date") or "",
        "closed_time_utc": row.get("closed_time_utc") or "",
        "closed": truthy(row.get("closed")),
        "active": truthy(row.get("active")),
        "archived": truthy(row.get("archived")),
        "uma_resolution_status": row.get("uma_resolution_status") or "",
        "resolved_by": row.get("resolved_by") or "",
        "volume": to_float(row.get("volume")),
        "volume_24hr": to_float(row.get("volume_24hr")),
        "volume_1wk": to_float(row.get("volume_1wk")),
        "volume_1mo": to_float(row.get("volume_1mo")),
        "liquidity": to_float(row.get("liquidity")),
        "open_interest": to_float(row.get("open_interest")),
        "market_count": int(to_float(row.get("market_count")) or 0),
        "market_types": "|".join(market_types),
        "moneyline_outcomes": json.dumps(outcomes) if outcomes else "",
        "moneyline_prices": row.get("moneyline_prices") or "",
        "winner": row.get("winner") or "",
        "winner_price": to_float(row.get("winner_price")),
        "loser": row.get("loser") or "",
        "title": row.get("title") or "",
        "tags": row.get("tags") or "",
        "schema_version": SCHEMA_VERSION,
        "normalizer_version": NORMALIZER_VERSION,
        "normalized_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


# --------------------------------------------------------------------------- #
# main
# --------------------------------------------------------------------------- #
def build_canonicalizer(raw_rows: list[dict[str, str]], directory: Directory) -> NameCanonicalizer:
    canonicalizer = NameCanonicalizer()
    for row in raw_rows:
        if (row.get("event_date") or "") < NAME_FORMAT_BOUNDARY:
            continue
        canonicalizer.add(row.get("player_a") or "", row.get("player_a_abbr") or "")
        canonicalizer.add(row.get("player_b") or "", row.get("player_b_abbr") or "")
    for record in directory.records:
        canonicalizer.add(record.get("name") or "", record.get("abbreviation") or "",
                          record.get("league") or "")
    canonicalizer.build()
    return canonicalizer


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--raw", default=str(REPO_ROOT / "data/raw/tennis_events_raw.csv"))
    parser.add_argument("--directory", default=str(REPO_ROOT / ".cache/teams_directory.json"))
    parser.add_argument("--out", default="", help="optional CSV output path")
    parser.add_argument("--parquet", default=str(REPO_ROOT / "data/processed/tennis_events_normalized.parquet"))
    parser.add_argument("--no-directory-backfill", dest="backfill", action="store_false")
    parser.add_argument("--no-name-canonicalisation", dest="canonicalise", action="store_false")
    parser.add_argument("--keep-non-moneyline", dest="moneyline_only", action="store_false",
                        help="keep outright/futures rows (default: drop them)")
    args = parser.parse_args(argv)

    raw_path = Path(args.raw)
    if not raw_path.exists():
        print(f"Missing {raw_path}. Run fetch_tennis_events.py first.")
        return 1

    directory = Directory(Path(args.directory))
    print(f"teams directory: {directory.count:,} records, {len(directory.by_full):,} full names")
    if not args.backfill:
        print("directory back-fill disabled")

    with open(raw_path, newline="", encoding="utf-8") as handle:
        raw_rows = list(csv.DictReader(handle))
    total_raw = len(raw_rows)

    if args.moneyline_only:
        raw_rows = [r for r in raw_rows if str(r.get("moneyline_outcomes") or "").strip()]
        print(f"moneyline filter: {len(raw_rows):,} kept, {total_raw - len(raw_rows):,} non-moneyline dropped")
    print(f"raw rows: {len(raw_rows):,}")

    canonicalizer = build_canonicalizer(raw_rows, directory)
    print(f"name canonicaliser: {len(canonicalizer.by_abbr):,} abbr keys, "
          f"{len(canonicalizer.by_surname):,} surname keys, "
          f"{len(canonicalizer.by_token):,} token keys, "
          f"{len(canonicalizer.full_names):,} full names")

    out_rows = [normalize_row(row, directory, canonicalizer, args.backfill, args.canonicalise)
                for row in raw_rows]

    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with open(out_path, "w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=NORMALIZED_FIELDS, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(out_rows)
        print(f"CSV -> {out_path}")

    import pandas as pd

    frame = pd.DataFrame(out_rows, columns=NORMALIZED_FIELDS)
    for column in NUMERIC_FIELDS:
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    for column in BOOL_FIELDS:
        frame[column] = frame[column].astype("boolean")
    for column in STRING_FIELDS:
        frame[column] = frame[column].fillna("").astype("string")
    parquet_path = Path(args.parquet)
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(parquet_path, engine="pyarrow", index=False)
    print(f"Parquet -> {parquet_path}")

    # ---- report ---------------------------------------------------------- #
    def counts(field: str) -> str:
        return ", ".join(f"{k}={v:,}" for k, v in Counter(str(r[field]) for r in out_rows).most_common(5))

    pre = [r for r in out_rows if r["event_date"] < NAME_FORMAT_BOUNDARY]
    pre_slots = [r[f"player_{s}_name_source"] for r in pre for s in ("a", "b")]
    print("\nSummary")
    print(f"  rows            : {len(out_rows):,}")
    print(f"  event_type      : {counts('event_type')}")
    print(f"  status          : {counts('status')}")
    print(f"  era             : {counts('era')}")
    print(f"  cohort          : {counts('cohort')}")
    print(f"  tour_source     : {counts('tour_source')}")
    print(f"  abbr_source (a) : {counts('player_a_abbr_source')}")
    print(f"  join keys       : condition_id="
          f"{sum(1 for r in out_rows if r['condition_id']):,}/{len(out_rows):,}")
    print(f"  pre-{NAME_FORMAT_BOUNDARY} rows: {len(pre):,} (slots {len(pre_slots):,})")
    print(f"  name rewrites   : {dict(Counter(pre_slots))}")
    resolved = sum(1 for s in pre_slots if s.startswith("canonical"))
    print(f"  name coverage   : {resolved/max(len(pre_slots),1):.1%} rewritten to full names")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
