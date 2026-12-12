#!/usr/bin/env python3
"""
Discover tennis events on Polymarket's Gamma API and export them to CSV.

Pipeline
--------
1. Enumerate every event carrying the `tennis` tag using the keyset endpoint
   (`/events/keyset`), which supports cursor pagination past the ~5,000 item
   offset cap of `/events`.
2. Hydrate those ids in batches through `/events?id=...&id=...`, which returns
   the full event payload (sport metadata, participants, league, markets).
3. Write one CSV row per event with matchup, date, players, tournament, tour,
   winner and volume so the data can be analysed or joined elsewhere.

Usage
-----
    python3 fetch_tennis_events.py                      # all closed tennis events
    python3 fetch_tennis_events.py --all                # closed + active/upcoming
    python3 fetch_tennis_events.py --max-events 500     # quick sample run
    python3 fetch_tennis_events.py --summary            # describe existing CSV
    python3 fetch_tennis_events.py --refresh-ids        # re-enumerate the id cache
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

GAMMA = "https://gamma-api.polymarket.com"
EVENT_URL = "https://polymarket.com/event/{slug}"
REPO_ROOT = Path(__file__).resolve().parent.parent

USER_AGENT = "tennis-data-collector/1.0 (+https://polymarket.com)"
SESSION = requests.Session()
SESSION.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})

CSV_FIELDS = [
    # identity / rejoin keys
    "event_id",
    "event_slug",
    "event_url",
    "record_key",
    # classification
    "event_type",
    "title",
    "subtitle",
    "description",
    "moneyline_description",
    # tour / tournament
    "tour",
    "tour_id",
    "sport_key",
    "sport_name",
    "tournament",
    "tournament_league",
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
    "player_a_pm_team_id",
    "player_b_pm_team_id",
    "player_a_provider_id",
    "player_b_provider_id",
    "player_a_record",
    "player_b_record",
    "teams_present",
    # dates
    "event_date",
    "start_time_utc",
    "game_start_time_utc",
    "end_date",
    "closed_time_utc",
    "start_date_iso",
    "end_date_iso",
    # state
    "closed",
    "active",
    "archived",
    "resolved",
    "uma_resolution_status",
    "uma_end_date",
    "resolved_by",
    # economics
    "volume",
    "volume_24hr",
    "volume_1wk",
    "volume_1mo",
    "liquidity",
    "open_interest",
    # market structure
    "market_count",
    "market_types",
    "moneyline_market_id",
    "moneyline_slug",
    "moneyline_question",
    "moneyline_outcomes",
    "moneyline_prices",
    # on-chain join keys
    "condition_id",
    "clob_token_id_a",
    "clob_token_id_b",
    "question_id",
    "neg_risk",
    "neg_risk_market_id",
    # outcome
    "winner",
    "winner_price",
    "loser",
    # series / sports provider
    "series_slug",
    "sports_game_id",
    "optic_fixture_id",
    "optic_game_id",
    # taxonomy
    "tags",
    "tag_ids",
]

# Head-to-head separators appear as "vs", "vs." and "v" across eras.
VS_RE = re.compile(r"\s+vs\.?\s+|\s+v\s+", re.I)
DASH_SEP_RE = re.compile(r"\s+[–—-]\s+")

SLUG_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})$")
FLAG_RE = re.compile(r"country-flags/([a-z]{2,3})\.png", re.I)


# --------------------------------------------------------------------------- #
# HTTP helpers
# --------------------------------------------------------------------------- #
class RetryError(RuntimeError):
    pass


def get_json(url: str, params: dict[str, Any] | list[tuple[str, str]] | None = None,
             *, retries: int = 5, timeout: int = 45) -> Any:
    """GET with exponential backoff + jitter. Raises RetryError after retries."""
    last: Exception | None = None
    for attempt in range(retries):
        try:
            resp = SESSION.get(url, params=params, timeout=timeout)
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code in (429, 500, 502, 503, 504):
                raise RetryError(f"HTTP {resp.status_code}: {resp.text[:200]}")
            raise RetryError(f"HTTP {resp.status_code}: {resp.text[:200]}")
        except Exception as exc:  # noqa: BLE001 - network + decode errors
            last = exc
            if attempt == retries - 1:
                break
            time.sleep(min(30.0, (2 ** attempt) * 0.5) + random.random() * 0.3)
    raise RetryError(f"GET {url} failed after {retries} attempts: {last}")


# --------------------------------------------------------------------------- #
# Step 1 - enumerate event ids with the keyset cursor
# --------------------------------------------------------------------------- #
def enumerate_event_ids(tag_slug: str, closed: bool | None, limit: int = 100,
                        sleep: float = 0.1, verbose: bool = True) -> list[str]:
    """Walk /events/keyset until the cursor is exhausted; return ordered ids."""
    ids: list[str] = []
    cursor: str | None = None
    page = 0
    while True:
        params: list[tuple[str, str]] = [("tag_slug", tag_slug), ("limit", str(limit))]
        if closed is not None:
            params.append(("closed", "true" if closed else "false"))
        if cursor:
            params.append(("after_cursor", cursor))
        payload = get_json(f"{GAMMA}/events/keyset", params)
        events = payload.get("events") or []
        ids.extend(str(e["id"]) for e in events if e.get("id") is not None)
        page += 1
        if verbose and page % 10 == 0:
            print(f"  enumerated {len(ids):>7,} events ({page} pages)", flush=True)
        cursor = payload.get("next_cursor")
        if not events or not cursor:
            break
        if sleep:
            time.sleep(sleep)
    if verbose:
        print(f"  enumeration complete: {len(ids):,} event ids in {page} pages", flush=True)
    return ids


# --------------------------------------------------------------------------- #
# Step 2 - hydrate full event payloads
# --------------------------------------------------------------------------- #
def fetch_events_batch(ids: list[str]) -> list[dict[str, Any]]:
    params: list[tuple[str, str]] = [("id", i) for i in ids]
    params.append(("limit", str(max(len(ids), 1))))
    payload = get_json(f"{GAMMA}/events", params)
    if not isinstance(payload, list):
        raise RetryError(f"unexpected payload for batch of {len(ids)}: {str(payload)[:200]}")
    return payload


def hydrate_ids(ids: list[str], batch_size: int, workers: int,
                sleep: float, verbose: bool = True) -> list[list[dict[str, Any]]]:
    """Hydrate ids in parallel batches (used by tests/tools)."""
    batches = [ids[i:i + batch_size] for i in range(0, len(ids), batch_size)]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(fetch_events_batch, batches))
    if sleep:
        time.sleep(sleep)
    if verbose:
        print(f"  hydrated {len(batches)} batches -> {sum(len(r) for r in results)} events")
    return results


# --------------------------------------------------------------------------- #
# Step 3 - row extraction
# --------------------------------------------------------------------------- #
def _loads(value: Any) -> Any:
    if isinstance(value, str):
        try:
            return json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return None
    return value


def _clean(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        return round(value, 6)
    return value


def _iso(value: Any) -> str:
    """Normalise timestamps to YYYY-MM-DDTHH:MM:SSZ."""
    if not value:
        return ""
    text = str(value).strip()
    if not text:
        return ""
    text = text.replace(" ", "T").replace("+00", "Z")
    if text.endswith("Z"):
        text = text[:-1]
    if len(text) >= 19:
        return text[:19] + "Z"
    return text


def _flag(team: dict[str, Any] | None) -> str:
    if not team:
        return ""
    match = FLAG_RE.search(str(team.get("logo") or ""))
    return match.group(1).lower() if match else ""


def _moneyline(event: dict[str, Any]) -> dict[str, Any] | None:
    """Pick the head-to-head market: explicit sports type, else 2-outcome heuristic.

    Note the separator varies by era ("X vs Y", "X vs. Y"); an earlier version
    matched only the literal " vs " and silently mislabelled ~633 2024/25 US Open
    matches as futures.
    """
    markets = event.get("markets") or []
    for market in markets:
        if market.get("sportsMarketType") == "moneyline":
            return market
    title_has_vs = bool(VS_RE.search(str(event.get("title") or "")))
    for market in markets:
        outcomes = _loads(market.get("outcomes")) or []
        if len(outcomes) != 2:
            continue
        if [str(o).strip().lower() for o in outcomes] == ["yes", "no"]:
            continue
        question = str(market.get("question") or "")
        if VS_RE.search(question) or (title_has_vs and not str(market.get("groupItemTitle") or "").strip()):
            return market
    return None


def _resolved_futures_winner(event: dict[str, Any]) -> tuple[str, str]:
    """For outright events (e.g. 'French Open Winner') return the winning line."""
    for market in event.get("markets") or []:
        outcomes = _loads(market.get("outcomes")) or []
        prices = _loads(market.get("outcomePrices")) or []
        if len(outcomes) == 2 and [str(o).lower() for o in outcomes] == ["yes", "no"]:
            try:
                yes = float(prices[0])
            except (TypeError, ValueError, IndexError):
                continue
            if yes >= 0.99 and market.get("groupItemTitle"):
                return str(market["groupItemTitle"]), f"{yes:g}"
    return "", ""


def _split_title(title: str) -> tuple[str, str]:
    """Return (tournament, matchup) from 'Tournament: A vs B' or 'Tournament – A vs B'."""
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


def _title_matchup(title: str) -> tuple[str, str]:
    matchup = _split_title(title)[1]
    if not matchup:
        return "", ""
    parts = VS_RE.split(matchup, maxsplit=1)
    if len(parts) == 2:
        return parts[0].strip(), parts[1].strip()
    return "", ""


_ITF_LEVEL_RE = re.compile(r"\b([MW])\d{2}\b")


def _infer_tour(slug: str, title: str, tournament: str, sport: dict[str, Any]) -> tuple[str, str]:
    """Return (tour name, tour key). Prefer API metadata, then slug/title hints."""
    name = str(sport.get("name") or "")
    key = str(sport.get("sport") or "")
    if name:
        return name, key

    prefix = slug.split("-", 1)[0].lower()
    if prefix in {"atp", "wta", "itf", "challenger"}:
        return {"atp": "ATP Tour", "wta": "WTA Tour",
                "itf": "ITF", "challenger": "ATP Challenger Tour"}[prefix], prefix

    haystack = f"{title} {tournament}"
    if _ITF_LEVEL_RE.search(haystack):
        return "ITF", "itf"
    if re.search(r"\bchallenger\b", haystack, re.I):
        return "ATP Challenger Tour", "challenger"
    if re.search(r"\(W\)|\bwomen|\bwta\b", haystack, re.I):
        return "WTA Tour", "wta"
    if re.search(r"\bmen|\batp\b", haystack, re.I):
        return "ATP Tour", "atp"
    return "", ""


def _first_date(*values: Any) -> str:
    """Return the first YYYY-MM-DD available from the given values."""
    for value in values:
        text = _iso(value)
        if len(text) >= 10:
            return text[:10]
        if isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value.strip()):
            return value.strip()
    return ""


def extract_row(event: dict[str, Any]) -> dict[str, Any]:
    slug = str(event.get("slug") or "")
    title = str(event.get("title") or "")
    sport = event.get("sport") if isinstance(event.get("sport"), dict) else {}
    metadata = event.get("eventMetadata") if isinstance(event.get("eventMetadata"), dict) else {}
    teams = event.get("teams") if isinstance(event.get("teams"), list) else []

    league = str(metadata.get("league") or "").strip()
    tournament_from_title, matchup_from_title = _split_title(title)
    tournament = league or tournament_from_title.strip()

    market = _moneyline(event)
    outcomes: list[str] = []
    prices: list[str] = []
    game_start = ""
    market_closed = ""
    if market:
        outcomes = [str(o).strip() for o in (_loads(market.get("outcomes")) or [])]
        prices = [str(p).strip() for p in (_loads(market.get("outcomePrices")) or [])]
        game_start = _iso(market.get("gameStartTime"))
        market_closed = _iso(market.get("closedTime"))

    player_a = outcomes[0] if len(outcomes) == 2 else ""
    player_b = outcomes[1] if len(outcomes) == 2 else ""
    team_lookup = {str(t.get("name") or "").strip(): t for t in teams}
    team_a = team_lookup.get(player_a)
    team_b = team_lookup.get(player_b)
    if not player_a:
        names = [str(t.get("name") or "").strip() for t in teams if t.get("name")]
        if len(names) >= 2:
            player_a, player_b = names[0], names[1]
            team_a, team_b = teams[0], teams[1]
    if not player_a:
        player_a, player_b = _title_matchup(title)

    matchup = f"{player_a} vs {player_b}" if player_a and player_b else matchup_from_title

    winner = loser = winner_price = ""
    if market and len(outcomes) == 2 and len(prices) == 2:
        try:
            values = [float(p) for p in prices]
        except ValueError:
            values = []
        if values:
            top = max(range(2), key=lambda i: values[i])
            if values[top] >= 0.99:
                winner = outcomes[top]
                loser = outcomes[1 - top]
                winner_price = f"{values[top]:g}"
    if not market:
        winner, winner_price = _resolved_futures_winner(event)

    # A match is either an identified head-to-head market or an explicit "A vs B" title.
    event_type = "match" if (market or VS_RE.search(title)) else "futures"

    market_types = sorted({
        str(m.get("sportsMarketType")) for m in (event.get("markets") or [])
        if m.get("sportsMarketType")
    })

    slug_date = ""
    date_match = SLUG_DATE_RE.search(slug)
    if date_match:
        slug_date = date_match.group(1)

    event_date = _first_date(event.get("eventDate"), slug_date, game_start,
                             event.get("closedTime"), market_closed)
    start_time = _iso(event.get("startTime"))

    tour_name, tour_key = _infer_tour(slug, title, tournament, sport)

    tokens = _loads((market or {}).get("clobTokenIds")) or []
    token_a = str(tokens[0]) if len(tokens) == 2 else ""
    token_b = str(tokens[1]) if len(tokens) == 2 else ""
    tag_list = event.get("tags") if isinstance(event.get("tags"), list) else []

    def team_field(team: dict[str, Any] | None, key: str) -> str:
        value = (team or {}).get(key)
        return "" if value is None else str(value)

    return {
        "event_id": str(event.get("id") or ""),
        "event_slug": slug,
        "event_url": EVENT_URL.format(slug=slug) if slug else "",
        "record_key": f"pm:{event.get('id')}" if event.get("id") is not None else "",
        "event_type": event_type,
        "title": title,
        "subtitle": str(event.get("subtitle") or ""),
        "description": str(event.get("description") or ""),
        "moneyline_description": str((market or {}).get("description") or ""),
        "tour": tour_name,
        "tour_id": tour_key,
        "sport_key": str(sport.get("sport") or ""),
        "sport_name": str(sport.get("name") or ""),
        "tournament": tournament,
        "tournament_league": league,
        "event_format": str(metadata.get("format") or ""),
        "matchup": matchup,
        "player_a": player_a,
        "player_b": player_b,
        "player_a_abbr": team_field(team_a, "abbreviation"),
        "player_b_abbr": team_field(team_b, "abbreviation"),
        "player_a_alias": team_field(team_a, "alias"),
        "player_b_alias": team_field(team_b, "alias"),
        "player_a_country": _flag(team_a),
        "player_b_country": _flag(team_b),
        "player_a_pm_team_id": team_field(team_a, "id"),
        "player_b_pm_team_id": team_field(team_b, "id"),
        "player_a_provider_id": team_field(team_a, "providerId"),
        "player_b_provider_id": team_field(team_b, "providerId"),
        "player_a_record": team_field(team_a, "record"),
        "player_b_record": team_field(team_b, "record"),
        "teams_present": bool(teams),
        "event_date": event_date,
        "start_time_utc": start_time or game_start,
        "game_start_time_utc": game_start,
        "end_date": _iso(event.get("endDate")),
        "closed_time_utc": _iso(event.get("closedTime")) or market_closed,
        "start_date_iso": str((market or {}).get("startDateIso") or ""),
        "end_date_iso": str((market or {}).get("endDateIso") or ""),
        "closed": _clean(event.get("closed")),
        "active": _clean(event.get("active")),
        "archived": _clean(event.get("archived")),
        "resolved": "yes" if (market and market.get("closed")) or event.get("closedTime") else "",
        "uma_resolution_status": str((market or {}).get("umaResolutionStatus") or ""),
        "uma_end_date": _iso((market or {}).get("umaEndDate")),
        "resolved_by": str((market or {}).get("resolvedBy") or ""),
        "volume": _clean(event.get("volume")),
        "volume_24hr": _clean(event.get("volume24hr")),
        "volume_1wk": _clean(event.get("volume1wk")),
        "volume_1mo": _clean(event.get("volume1mo")),
        "liquidity": _clean(event.get("liquidity")),
        "open_interest": _clean(event.get("openInterest")),
        "market_count": len(event.get("markets") or []),
        "market_types": "|".join(market_types),
        "moneyline_market_id": str((market or {}).get("id") or ""),
        "moneyline_slug": str((market or {}).get("slug") or ""),
        "moneyline_question": str((market or {}).get("question") or ""),
        "moneyline_outcomes": json.dumps(outcomes) if outcomes else "",
        "moneyline_prices": json.dumps(prices) if prices else "",
        "condition_id": str((market or {}).get("conditionId") or ""),
        "clob_token_id_a": token_a,
        "clob_token_id_b": token_b,
        "question_id": str((market or {}).get("questionID") or ""),
        "neg_risk": _clean((market or {}).get("negRisk") if market else event.get("negRisk")),
        "neg_risk_market_id": str(event.get("negRiskMarketID") or ""),
        "winner": winner,
        "winner_price": winner_price,
        "loser": loser,
        "series_slug": str(event.get("seriesSlug") or ""),
        "sports_game_id": str(event.get("gameId") or ""),
        "optic_fixture_id": str(metadata.get("opticOddsFixtureId") or ""),
        "optic_game_id": str(metadata.get("opticOddsGameId") or ""),
        "tags": "|".join(str(t.get("slug") or "") for t in tag_list),
        "tag_ids": "|".join(str(t.get("id") or "") for t in tag_list),
    }


# --------------------------------------------------------------------------- #
# Cache / state helpers
# --------------------------------------------------------------------------- #
def ids_cache_path(cache_dir: Path, tag_slug: str, closed: bool | None) -> Path:
    tag = tag_slug if closed is None else f"{tag_slug}_{'closed' if closed else 'open'}"
    return cache_dir / f"event_ids_{tag}.json"


def load_or_enumerate_ids(cache_dir: Path, tag_slug: str, closed: bool | None,
                          refresh: bool, sleep: float) -> list[str]:
    path = ids_cache_path(cache_dir, tag_slug, closed)
    if path.exists() and not refresh:
        ids = json.loads(path.read_text())
        print(f"Using cached id list {path} ({len(ids):,} ids). Use --refresh-ids to re-enumerate.")
        return [str(i) for i in ids]
    print(f"Enumerating ids for tag_slug={tag_slug} closed={closed} ...")
    ids = enumerate_event_ids(tag_slug, closed, sleep=sleep)
    cache_dir.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(ids))
    print(f"Cached {len(ids):,} ids -> {path}")
    return ids


class Summary:
    def __init__(self) -> None:
        self.rows = 0
        self.matches = 0
        self.futures = 0
        self.winners = 0
        self.tours: dict[str, int] = {}
        self.lock = threading.Lock()

    def add(self, row: dict[str, Any]) -> None:
        with self.lock:
            self.rows += 1
            self.matches += row["event_type"] == "match"
            self.futures += row["event_type"] == "futures"
            self.winners += bool(row["winner"])
            tour = row["tour"] or "(unknown)"
            self.tours[tour] = self.tours.get(tour, 0) + 1

    def report(self) -> None:
        print("\nSummary")
        print(f"  rows written : {self.rows:,}")
        print(f"  match events : {self.matches:,}")
        print(f"  futures      : {self.futures:,}")
        print(f"  with winner  : {self.winners:,}")
        print("  by tour      : " + ", ".join(
            f"{k}={v:,}" for k, v in sorted(self.tours.items(), key=lambda kv: -kv[1])))


# --------------------------------------------------------------------------- #
# Main
# --------------------------------------------------------------------------- #
def run(args: argparse.Namespace) -> int:
    out_path = Path(args.out).expanduser().resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    cache_dir = Path(args.cache_dir).expanduser().resolve()
    closed_flag = None if args.all else True

    ids = load_or_enumerate_ids(cache_dir, args.tag, closed_flag, args.refresh_ids, args.sleep)
    if args.max_events:
        ids = ids[: args.max_events]
    if not ids:
        print("No event ids found.")
        return 1

    state_path = cache_dir / f"state_{out_path.stem}.json"
    start_batch = 0
    if args.resume and state_path.exists() and out_path.exists():
        try:
            start_batch = int(json.loads(state_path.read_text()).get("next_batch", 0))
            print(f"Resuming at batch {start_batch} (append mode).")
        except (json.JSONDecodeError, TypeError, ValueError):
            start_batch = 0

    batch_size = max(1, args.batch_size)
    batches = [ids[i:i + batch_size] for i in range(0, len(ids), batch_size)]
    summary = Summary()

    mode = "a" if start_batch else "w"
    write_header = not (start_batch and out_path.exists())
    with open(out_path, mode, newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_FIELDS, extrasaction="ignore")
        if write_header:
            writer.writeheader()

        pending = batches[start_batch:]
        print(f"Hydrating {len(pending):,} batches of up to {batch_size} events "
              f"({len(ids):,} events total, {args.workers} workers) ...")

        for offset, batch in enumerate(pending, start=start_batch):
            events = fetch_events_batch(batch)
            for event in events:
                row = extract_row(event)
                writer.writerow(row)
                summary.add(row)
            handle.flush()
            state_path.parent.mkdir(parents=True, exist_ok=True)
            state_path.write_text(json.dumps({"next_batch": offset + 1,
                                              "rows": summary.rows}))
            done = offset + 1
            if done % 10 == 0 or done == len(batches):
                print(f"  batch {done}/{len(batches)} - {summary.rows:,} rows", flush=True)
            if args.sleep:
                time.sleep(args.sleep)

    summary.report()
    print(f"\nCSV written to {out_path}")
    if args.summary_json:
        summary_path = Path(args.summary_json).expanduser()
        summary_path.parent.mkdir(parents=True, exist_ok=True)
        summary_path.write_text(json.dumps(
            {"rows": summary.rows, "matches": summary.matches, "futures": summary.futures,
             "with_winner": summary.winners, "tours": summary.tours,
             "generated_at": datetime.now(timezone.utc).isoformat()}, indent=2))
    return 0


def print_summary(csv_path: Path) -> int:
    with open(csv_path, newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    if not rows:
        print("CSV is empty.")
        return 1
    def count(field: str) -> dict[str, int]:
        out: dict[str, int] = {}
        for r in rows:
            out[r[field] or "(unknown)"] = out.get(r[field] or "(unknown)", 0) + 1
        return dict(sorted(out.items(), key=lambda kv: -kv[1]))
    print(f"{csv_path}: {len(rows):,} rows")
    print("  event_type:", count("event_type"))
    print("  tour      :", count("tour"))
    print("  columns   :", ", ".join(rows[0].keys()))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", default=str(REPO_ROOT / "data/raw/tennis_events_raw.csv"),
                        help="output CSV path (raw superset from Gamma)")
    parser.add_argument("--tag", default="tennis", help="Gamma tag slug to enumerate")
    parser.add_argument("--all", action="store_true",
                        help="include open/active events too (default: closed only)")
    parser.add_argument("--max-events", type=int, default=0, help="limit number of events")
    parser.add_argument("--batch-size", type=int, default=100, help="events per hydration request")
    parser.add_argument("--workers", type=int, default=4, help="parallel hydration requests")
    parser.add_argument("--sleep", type=float, default=0.1, help="seconds between requests")
    parser.add_argument("--cache-dir", default=str(REPO_ROOT / ".cache"), help="directory for id/state caches")
    parser.add_argument("--refresh-ids", action="store_true", help="re-enumerate the id cache")
    parser.add_argument("--no-resume", dest="resume", action="store_false",
                        help="ignore previous state and start a fresh CSV")
    parser.add_argument("--summary-json", default=str(REPO_ROOT / "data/raw/raw_summary.json"),
                        help="also write a JSON summary file")
    parser.add_argument("--summary", action="store_true",
                        help="just describe an existing CSV and exit")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.summary:
        return print_summary(Path(args.out).expanduser().resolve())
    try:
        return run(args)
    except KeyboardInterrupt:
        print("\nInterrupted - state saved, rerun to resume.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
