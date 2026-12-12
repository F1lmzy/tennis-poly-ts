#!/usr/bin/env python3
"""
Download and cache publicly available tennis datasets into `.cache/external/`
for joining with `tennis_events_normalized.parquet`.

Sources downloaded (all free, public, no API key):
1. Sackmann Archive (`Aneeshers/tennis-sackmann-archive`, GitHub):
   - ATP & WTA player bios (137k players), 2024-2026 matches (main tour,
     Challengers/Qualifying, ITF Futures/Qual), and 2026 rankings.
2. TML-Database (`Tennismylife/TML-Database`, GitHub):
   - `ATP_Database.csv` (7.6k ATP player bios incl. backhand, weight, turnedpro).
3. tennis-data.co.uk (`alldata.php`):
   - 2024, 2025, 2026 ATP & WTA Excel workbooks (surface, indoor/outdoor,
     round, rankings, set scores, Pinnacle / Bet365 / Betfair Exchange odds).
4. Tennis Abstract Elo (`tennisabstract.com/reports/{atp,wta}_elo_ratings.html`):
   - Overall + Hard/Clay/Grass Elo snapshots for top ~570 ATP & ~570 WTA players.
5. Official WTA Public API (`api.wtatennis.com/tennis/players/ranked`):
   - Real-time WTA singles player profiles (official WTA ID, DOB, country, rank, points).

Usage
-----
    .venv/bin/python fetch_external_tennis.py              # fetch missing files
    .venv/bin/python fetch_external_tennis.py --refresh    # re-download all files
"""

from __future__ import annotations

import argparse
import json
import re
import time
from pathlib import Path

import requests

USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"
REPO_ROOT = Path(__file__).resolve().parent.parent

SACKMANN_BASE = "https://raw.githubusercontent.com/Aneeshers/tennis-sackmann-archive/main"
SACKMANN_FILES = [
    "atp/atp_players.csv",
    "wta/wta_players.csv",
    "atp/atp_rankings_current.csv",
    "wta/wta_rankings_current.csv",
    "atp/atp_matches_2024.csv",
    "atp/atp_matches_2025.csv",
    "atp/atp_matches_2026.csv",
    "atp/atp_matches_qual_chall_2024.csv",
    "atp/atp_matches_qual_chall_2025.csv",
    "atp/atp_matches_qual_chall_2026.csv",
    "atp/atp_matches_futures_2024.csv",
    "atp/atp_matches_futures_2025.csv",
    "atp/atp_matches_futures_2026.csv",
    "wta/wta_matches_2024.csv",
    "wta/wta_matches_2025.csv",
    "wta/wta_matches_2026.csv",
    "wta/wta_matches_qual_itf_2024.csv",
    "wta/wta_matches_qual_itf_2025.csv",
    "wta/wta_matches_qual_itf_2026.csv",
]

TML_FILES = {
    "tml_atp_database.csv": "https://raw.githubusercontent.com/Tennismylife/TML-Database/master/ATP_Database.csv",
}

TA_ELO_FILES = {
    "ta_atp_elo.html": "https://tennisabstract.com/reports/atp_elo_ratings.html",
    "ta_wta_elo.html": "https://tennisabstract.com/reports/wta_elo_ratings.html",
}

TENNIS_DATA_INDEX = "http://www.tennis-data.co.uk/alldata.php"
WTA_API_URL = "https://api.wtatennis.com/tennis/players/ranked"


def make_session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": USER_AGENT})
    return s


def download_file(
    sess: requests.Session,
    url: str,
    dest: Path,
    *,
    refresh: bool,
    headers: dict[str, str] | None = None,
) -> bool:
    if dest.exists() and dest.stat().st_size > 0 and not refresh:
        return False
    dest.parent.mkdir(parents=True, exist_ok=True)
    for attempt in range(4):
        try:
            r = sess.get(url, headers=headers, timeout=45)
            r.raise_for_status()
            tmp = dest.with_suffix(dest.suffix + ".tmp")
            tmp.write_bytes(r.content)
            tmp.replace(dest)
            return True
        except Exception:  # noqa: BLE001
            if attempt == 3:
                raise
            time.sleep(2 ** attempt * 0.5)
    return False


def fetch_tennis_data_co_uk(sess: requests.Session, out_dir: Path, refresh: bool) -> None:
    print("Fetching tennis-data.co.uk (2024-2026 ATP & WTA) ...", flush=True)
    html = sess.get(TENNIS_DATA_INDEX, timeout=30).text
    ref_headers = {"Referer": TENNIS_DATA_INDEX}
    for yr in ("2024", "2025", "2026"):
        for suf, label in (("", "atp"), ("w", "wta")):
            m = re.search(rf'href="([^"]*{yr}{suf}/{yr}\.xlsx)"', html, re.I)
            if not m:
                print(f"  WARN: no link found on alldata.php for {yr}{suf}", flush=True)
                continue
            href = m.group(1)
            url = href if href.startswith("http") else f"http://www.tennis-data.co.uk/{href.lstrip('/')}"
            dest = out_dir / "tennis_data" / f"td_{label}_{yr}.xlsx"
            fetched = download_file(sess, url, dest, refresh=refresh, headers=ref_headers)
            tag = "downloaded" if fetched else "cached"
            print(f"  {dest.name:<22} ({tag}, {dest.stat().st_size/1024:>6.1f} KB)", flush=True)


def fetch_wta_api(sess: requests.Session, out_dir: Path, refresh: bool) -> None:
    dest = out_dir / "wta_api_ranked.json"
    if dest.exists() and dest.stat().st_size > 0 and not refresh:
        data = json.loads(dest.read_text())
        print(f"WTA API ranked players: cached ({len(data):,} records)", flush=True)
        return
    print("Fetching official WTA API ranked singles players ...", flush=True)
    records = []
    page = 0
    while page < 50:
        r = sess.get(
            WTA_API_URL,
            params={"page": page, "pageSize": 100, "type": "rankSingles", "sort": "asc", "metric": "SINGLES"},
            timeout=30,
        )
        r.raise_for_status()
        batch = r.json()
        if not isinstance(batch, list) or not batch:
            break
        records.extend(batch)
        if len(batch) < 100:
            break
        page += 1
        time.sleep(0.05)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(records))
    print(f"  wta_api_ranked.json    (downloaded, {len(records):,} players across {page+1} pages)", flush=True)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--cache-dir", default=str(REPO_ROOT / ".cache/external"), help="directory for cached external datasets")
    p.add_argument("--refresh", action="store_true", help="re-download all files even if cached")
    args = p.parse_args(argv)

    out_dir = Path(args.cache_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    sess = make_session()

    print("Fetching Sackmann archive CSVs ...", flush=True)
    for rel in SACKMANN_FILES:
        dest = out_dir / "sackmann" / rel
        fetched = download_file(sess, f"{SACKMANN_BASE}/{rel}", dest, refresh=args.refresh)
        tag = "downloaded" if fetched else "cached"
        print(f"  {rel:<38} ({tag}, {dest.stat().st_size/1024:>7.1f} KB)", flush=True)

    print("Fetching TML-Database player bios ...", flush=True)
    for name, url in TML_FILES.items():
        dest = out_dir / name
        fetched = download_file(sess, url, dest, refresh=args.refresh)
        tag = "downloaded" if fetched else "cached"
        print(f"  {name:<38} ({tag}, {dest.stat().st_size/1024:>7.1f} KB)", flush=True)

    print("Fetching Tennis Abstract Elo tables ...", flush=True)
    for name, url in TA_ELO_FILES.items():
        dest = out_dir / name
        fetched = download_file(sess, url, dest, refresh=args.refresh)
        tag = "downloaded" if fetched else "cached"
        print(f"  {name:<38} ({tag}, {dest.stat().st_size/1024:>7.1f} KB)", flush=True)

    fetch_tennis_data_co_uk(sess, out_dir, args.refresh)
    fetch_wta_api(sess, out_dir, args.refresh)
    print(f"\nAll external sources cached in {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
