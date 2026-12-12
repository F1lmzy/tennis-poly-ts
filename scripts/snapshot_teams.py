#!/usr/bin/env python3
"""
Snapshot Polymarket's tennis player/team directory from Gamma `/teams`.

The directory carries `abbreviation`, `alias`, `providerId` and a country flag for
each participant. Events created before the sports `teams[]` block existed do not
carry those attributes, so the directory is used as a best-effort backfill source
(see `normalize_tennis_events.py`, `*_source='teams_directory'`).

    python3 snapshot_teams.py
    python3 snapshot_teams.py --out .cache/teams_directory.json
"""

from __future__ import annotations

import argparse
import csv
import json
import time
from pathlib import Path
from typing import Any

import requests

GAMMA = "https://gamma-api.polymarket.com"
USER_AGENT = "tennis-data-collector/1.0 (+https://polymarket.com)"
REPO_ROOT = Path(__file__).resolve().parent.parent

# Tennis leagues exposed by GET /sports (tag 864). Doubles leagues are separate.
TENNIS_LEAGUES = [
    "atp",
    "wta",
    "itf",
    "utr",
    "atp-doubles",
    "wta-doubles",
    "daviscup",
    "bjkcup",
    "wimbledon",
]

KEEP = ["id", "name", "league", "abbreviation", "alias", "providerId",
        "logo", "record", "color", "createdAt", "updatedAt"]

SESSION = requests.Session()
SESSION.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})


def fetch_league(session: requests.Session, league: str, page: int = 100,
                 sleep: float = 0.05) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    offset = 0
    while offset < 50_000:
        for attempt in range(4):
            try:
                resp = session.get(f"{GAMMA}/teams",
                                   params={"league": league, "limit": page, "offset": offset},
                                   timeout=45)
                resp.raise_for_status()
                batch = resp.json()
                break
            except Exception:  # noqa: BLE001
                if attempt == 3:
                    raise
                time.sleep(2 ** attempt * 0.5)
        if not isinstance(batch, list) or not batch:
            break
        out.extend(batch)
        offset += page
        if len(batch) < page:
            break
        time.sleep(sleep)
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", default=str(REPO_ROOT / ".cache/teams_directory.json"), help="JSON output path")
    parser.add_argument("--csv", default="", help="optional CSV output path")
    parser.add_argument("--leagues", default=",".join(TENNIS_LEAGUES))
    args = parser.parse_args(argv)

    leagues = [x.strip() for x in args.leagues.split(",") if x.strip()]
    records: list[dict[str, Any]] = []
    seen: set[str] = set()
    for league in leagues:
        batch = fetch_league(SESSION, league)
        new = 0
        for item in batch:
            key = str(item.get("id"))
            if key in seen:
                continue
            seen.add(key)
            records.append({k: item.get(k) for k in KEEP})
            new += 1
        print(f"  {league:<12} fetched {len(batch):>5}  new {new:>5}")

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(records, indent=1))
    print(f"\n{len(records):,} records -> {out_path}")

    if args.csv:
        csv_path = Path(args.csv)
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        with open(csv_path, "w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=KEEP, extrasaction="ignore")
            writer.writeheader()
            writer.writerows(records)
        print(f"CSV view -> {csv_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
