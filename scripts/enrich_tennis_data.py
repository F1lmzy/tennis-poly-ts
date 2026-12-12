#!/usr/bin/env python3
"""
Enrich the Polymarket tennis dataset with publicly available player info,
match metadata, serve/return box scores, Elo ratings, and sportsbook closing odds.

Inputs
------
  tennis_events_normalized.parquet
  .cache/external/  (populated by `fetch_external_tennis.py`)

Outputs
-------
  tennis_players.parquet
      1 row per distinct singles player in `tennis_events_normalized.parquet`,
      enriched with Sackmann player bios (dob, hand, height, ioc, wikidata_id),
      TML ATP bios (backhand, weight, turned_pro, birthplace, coaches, atp_id),
      WTA official API rankings/bios, and Tennis Abstract Elo ratings.
  tennis_match_enrichment.parquet
      1 row per `event_id` in `tennis_events_normalized.parquet` (62,977 rows),
      enriched with `tennis-data.co.uk` (2024-2026 ATP/WTA surface, court, round,
      scores, rankings, Pinnacle/Bet365/Betfair Exchange closing odds) and
      Sackmann Archive (2024-Jun 2026 ATP/WTA/Challenger/ITF surface, round,
      rankings, and full serve/return box scores), ALL aligned to `player_a`
      and `player_b` (not winner/loser) with explicit `*_source` provenance.

Usage
-----
    .venv/bin/python enrich_tennis_data.py
"""

from __future__ import annotations

import argparse
import json
import os
import re
import time
import unicodedata
from collections import Counter, defaultdict
from datetime import date, datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

# Common ISO-3166-1 alpha-3 (Polymarket flag codes) -> IOC 3-letter tennis codes
ISO3_TO_IOC: dict[str, str] = {
    "dza": "ALG", "ago": "ANG", "atg": "ANT", "abw": "ARU", "bhs": "BAH",
    "bgd": "BAN", "brb": "BAR", "blz": "BIZ", "bmu": "BER", "btn": "BHU",
    "bwa": "BOT", "vgb": "IVB", "brn": "BRU", "bgr": "BUL", "bfa": "BUR",
    "khm": "CAM", "cym": "CAY", "tcd": "CHA", "chl": "CHI", "cog": "CGO",
    "cri": "CRC", "hrv": "CRO", "dnk": "DEN", "slv": "ESA", "gnq": "GEQ",
    "fji": "FIJ", "gmb": "GAM", "deu": "GER", "grc": "GRE", "grd": "GRN",
    "gtm": "GUA", "gin": "GUI", "gnb": "GBS", "hti": "HAI", "hnd": "HON",
    "idn": "INA", "irn": "IRI", "kwt": "KUW", "lva": "LAT", "lbn": "LBN",
    "lso": "LES", "lby": "LBA", "mdg": "MAD", "mwi": "MAW", "mys": "MAS",
    "mrt": "MTN", "mus": "MRI", "mco": "MON", "mng": "MGL", "mmr": "MYA",
    "npl": "NEP", "nld": "NED", "nic": "NCA", "ner": "NIG", "nga": "NGR",
    "omn": "OMA", "pse": "PLE", "pry": "PAR", "phl": "PHI", "prt": "POR",
    "pri": "PUR", "sau": "KSA", "syc": "SEY", "sgp": "SGP", "svn": "SLO",
    "slb": "SOL", "zaf": "RSA", "lka": "SRI", "sdn": "SUD", "che": "SUI",
    "twn": "TPE", "tza": "TAN", "tgo": "TOG", "ton": "TGA", "tto": "TTO",
    "are": "UAE", "ury": "URU", "vut": "VAN", "vnm": "VIE", "zmb": "ZAM",
    "zwe": "ZIM", "kos": "KOS", "gb": "GBR", "uk": "GBR",
}

TEAM_COMPETITIONS = {"Davis Cup", "Billie Jean King Cup"}
NON_TENNIS_TOURS = {"College Football"}
ITF_GENDER_RE = re.compile(r"\b([MW])\d{2,3}\b")
REPO_ROOT = Path(__file__).resolve().parent.parent


def norm_text(s: Any) -> str:
    text = unicodedata.normalize("NFKD", str(s or ""))
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    text = re.sub(r"[^a-z0-9 ]", " ", text.lower())
    return re.sub(r"\s+", " ", text).strip()


def to_ioc(code: Any) -> str:
    raw = str(code or "").strip().lower()
    if not raw or raw in ("un", "nan", "none"):
        return ""
    return ISO3_TO_IOC.get(raw, raw.upper())


def parse_dob(val: Any) -> str:
    s = str(val or "").strip()
    if not s or s.lower() in ("nan", "none"):
        return ""
    if s.endswith(".0"):
        s = s[:-2]
    if re.fullmatch(r"\d{8}", s):
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}.*", s):
        return s[:10]
    return ""


def safe_float(val: Any) -> float | None:
    try:
        v = float(val)
        return None if np.isnan(v) else v
    except (TypeError, ValueError):
        return None


def safe_int(val: Any) -> int | None:
    v = safe_float(val)
    return int(round(v)) if v is not None else None


def parse_date_obj(val: Any) -> date | None:
    s = str(val or "").strip()
    if not s or s.lower() in ("nan", "nat", "none"):
        return None
    if s.endswith(".0"):
        s = s[:-2]
    try:
        if re.fullmatch(r"\d{8}", s):
            return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
        return date.fromisoformat(s[:10])
    except ValueError:
        return None


# --------------------------------------------------------------------------- #
# Parsers for external cached files
# --------------------------------------------------------------------------- #
class _HTMLTableParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._in_cell = False
        self.rows: list[list[str]] = []
        self._row: list[str] = []
        self._buf: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in ("td", "th"):
            self._in_cell = True
            self._buf = []
        elif tag == "tr":
            self._row = []

    def handle_endtag(self, tag: str) -> None:
        if tag in ("td", "th") and self._in_cell:
            self._in_cell = False
            self._row.append("".join(self._buf).replace("\xa0", " ").strip())
        elif tag == "tr" and self._row:
            self.rows.append(self._row)

    def handle_data(self, data: str) -> None:
        if self._in_cell:
            self._buf.append(data)


def load_tennis_abstract_elo(path: Path, tour: str) -> dict[str, dict[str, Any]]:
    if not path.exists():
        return {}
    tp = _HTMLTableParser()
    tp.feed(path.read_text(encoding="utf-8", errors="ignore"))
    rows = [r for r in tp.rows if len(r) >= 14]
    if len(rows) < 2:
        return {}
    out: dict[str, dict[str, Any]] = {}
    for r in rows[1:]:
        # ['Elo Rank','Player','Age','Elo','','hElo Rank','hElo','cElo Rank','cElo','gElo Rank','gElo','','Peak Elo','Peak Month','','ATP/WTA Rank','Log diff']
        name = norm_text(r[1])
        if not name:
            continue
        out[name] = {
            "elo_rank": safe_int(r[0]),
            "elo_overall": safe_float(r[3]),
            "elo_hard": safe_float(r[6]),
            "elo_clay": safe_float(r[8]),
            "elo_grass": safe_float(r[10]),
            "elo_peak": safe_float(r[12]),
            "elo_peak_month": r[13].strip() if len(r) > 13 else "",
            "ta_rank": safe_int(r[15]) if len(r) > 15 else None,
            "tour": tour,
        }
    return out


def load_wta_api(path: Path) -> dict[str, dict[str, Any]]:
    if not path.exists():
        return {}
    raw = json.loads(path.read_text(encoding="utf-8"))
    out: dict[str, dict[str, Any]] = {}
    for item in raw:
        pl = item.get("player") or {}
        name = norm_text(pl.get("fullName") or f"{pl.get('firstName', '')} {pl.get('lastName', '')}")
        if not name:
            continue
        out[name] = {
            "wta_id": str(pl.get("id") or ""),
            "dob": parse_dob(pl.get("dateOfBirth")),
            "ioc": str(pl.get("countryCode") or "").upper(),
            "rank": safe_int(item.get("ranking")),
            "points": safe_int(item.get("points")),
            "ranked_at": str(item.get("rankedAt") or "")[:10],
        }
    return out


def load_tml_database(path: Path) -> dict[str, dict[str, Any]]:
    if not path.exists():
        return {}
    try:
        df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8")
    except UnicodeDecodeError:
        df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="latin1")
    out: dict[str, dict[str, Any]] = {}
    for row in df.to_dict("records"):
        rec = {
            "atp_id": row.get("id", "").strip(),
            "dob": parse_dob(row.get("birthdate")),
            "weight_kg": safe_int(row.get("weight")),
            "height_cm": safe_int(row.get("height")),
            "turned_pro": safe_int(row.get("turnedpro")),
            "birthplace": row.get("birthplace", "").strip(),
            "coaches": row.get("coaches", "").strip(),
            "hand": row.get("hand", "").strip().upper()[:1],
            "backhand": row.get("backhand", "").strip(),
            "ioc": row.get("ioc", "").strip().upper(),
        }
        for col in ("player", "atpname"):
            k = norm_text(row.get(col))
            if k and k not in out:
                out[k] = rec
    return out


def load_sackmann_rankings(ext_dir: Path) -> dict[tuple[str, str], tuple[int, int, str]]:
    """Return {(tour, sackmann_player_id): (latest_rank, latest_points, latest_date)}."""
    latest: dict[tuple[str, str], tuple[int, int, str]] = {}
    for tour, rel in (("atp", "atp/atp_rankings_current.csv"), ("wta", "wta/wta_rankings_current.csv")):
        p = ext_dir / "sackmann" / rel
        if not p.exists():
            continue
        df = pd.read_csv(p, dtype=str, keep_default_na=False)
        if df.empty:
            continue
        df = df.sort_values("ranking_date")
        last = df.drop_duplicates("player", keep="last")
        for r in last.itertuples(index=False):
            rk = safe_int(r.rank)
            pts = safe_int(r.points)
            dt = parse_dob(r.ranking_date)
            if rk is not None:
                latest[(tour, str(r.player).strip())] = (rk, pts or 0, dt)
    return latest


def load_sackmann_matches(ext_dir: Path) -> tuple[pd.DataFrame, set[tuple[str, str]]]:
    """Load 2024-2026 Sackmann matches across ATP/WTA/Chall/ITF and active player_ids."""
    files = [
        ("atp", "tour", "atp/atp_matches_2024.csv"),
        ("atp", "tour", "atp/atp_matches_2025.csv"),
        ("atp", "tour", "atp/atp_matches_2026.csv"),
        ("atp", "qual_chall", "atp/atp_matches_qual_chall_2024.csv"),
        ("atp", "qual_chall", "atp/atp_matches_qual_chall_2025.csv"),
        ("atp", "qual_chall", "atp/atp_matches_qual_chall_2026.csv"),
        ("atp", "futures", "atp/atp_matches_futures_2024.csv"),
        ("atp", "futures", "atp/atp_matches_futures_2025.csv"),
        ("atp", "futures", "atp/atp_matches_futures_2026.csv"),
        ("wta", "tour", "wta/wta_matches_2024.csv"),
        ("wta", "tour", "wta/wta_matches_2025.csv"),
        ("wta", "tour", "wta/wta_matches_2026.csv"),
        ("wta", "qual_itf", "wta/wta_matches_qual_itf_2024.csv"),
        ("wta", "qual_itf", "wta/wta_matches_qual_itf_2025.csv"),
        ("wta", "qual_itf", "wta/wta_matches_qual_itf_2026.csv"),
    ]
    frames = []
    active_ids: set[tuple[str, str]] = set()
    for tour, tier, rel in files:
        p = ext_dir / "sackmann" / rel
        if not p.exists():
            continue
        df = pd.read_csv(p, dtype=str, keep_default_na=False)
        df["_sm_tour"] = tour
        df["_sm_tier"] = tier
        for pid in df["winner_id"]:
            if pid:
                active_ids.add((tour, pid.strip()))
        for pid in df["loser_id"]:
            if pid:
                active_ids.add((tour, pid.strip()))
        frames.append(df)
    combined = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    return combined, active_ids


# --------------------------------------------------------------------------- #
# Part 1: Player dimension table (`tennis_players.parquet`)
# --------------------------------------------------------------------------- #
def infer_player_genders(events: pd.DataFrame) -> dict[str, str]:
    votes: dict[str, Counter[str]] = defaultdict(Counter)
    for r in events.itertuples(index=False):
        if r.is_doubles or r.tour in TEAM_COMPETITIONS or r.tour in NON_TENNIS_TOURS:
            continue
        g = ""
        if r.tour == "ATP Tour":
            g = "M"
        elif r.tour == "WTA Tour":
            g = "W"
        elif r.tour == "ITF":
            m = ITF_GENDER_RE.search(str(r.tournament or ""))
            if m:
                g = m.group(1)
        elif r.tour == "Grand Slam":
            t = str(r.title or "")
            if "(W)" in t or "Women" in t:
                g = "W"
            elif "(M)" in t or "Men" in t:
                g = "M"
        if g:
            votes[r.player_a][g] += 1
            votes[r.player_b][g] += 1
    out: dict[str, str] = {}
    for name, c in votes.items():
        if len(c) == 1:
            out[name] = next(iter(c))
        elif c["M"] >= 3 * c["W"]:
            out[name] = "M"
        elif c["W"] >= 3 * c["M"]:
            out[name] = "W"
    return out


class SackmannPlayerIndex:
    def __init__(self, ext_dir: Path, active_ids: set[tuple[str, str]], latest_ranks: dict[tuple[str, str], tuple[int, int, str]]) -> None:
        self.by_full: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        self.by_tokenset: dict[tuple[str, frozenset[str]], list[dict[str, Any]]] = defaultdict(list)
        self.by_first_last: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)

        for tour, rel in (("atp", "atp/atp_players.csv"), ("wta", "wta/wta_players.csv")):
            p = ext_dir / "sackmann" / rel
            if not p.exists():
                continue
            df = pd.read_csv(p, dtype=str, keep_default_na=False)
            for row in df.to_dict("records"):
                pid = row.get("player_id", "").strip()
                fn = row.get("name_first", "").strip()
                ln = row.get("name_last", "").strip()
                full = norm_text(f"{fn} {ln}")
                tokens = full.split()
                if not tokens:
                    continue
                is_active = (tour, pid) in active_ids or (tour, pid) in latest_ranks
                dob = parse_dob(row.get("dob"))
                rec = {
                    "sackmann_player_id": pid,
                    "sackmann_tour": tour,
                    "full_norm": full,
                    "dob": dob,
                    "hand": row.get("hand", "").strip().upper(),
                    "ioc": row.get("ioc", "").strip().upper(),
                    "height_cm": safe_int(row.get("height")),
                    "wikidata_id": row.get("wikidata_id", "").strip(),
                    "is_active": is_active,
                }
                self.by_full[(tour, full)].append(rec)
                self.by_tokenset[(tour, frozenset(tokens))].append(rec)
                if len(tokens) >= 2:
                    fl = f"{tokens[0]} {tokens[-1]}"
                    self.by_first_last[(tour, fl)].append(rec)

    @staticmethod
    def _pick(cands: list[dict[str, Any]], ioc: str) -> dict[str, Any] | None:
        if not cands:
            return None
        if len(cands) == 1:
            return cands[0]
        # 1. Prefer candidates active in 2024-2026 matches/rankings
        active = [c for c in cands if c["is_active"]]
        if len(active) == 1:
            return active[0]
        pool = active if active else cands
        # 2. Narrow by IOC country code
        if ioc:
            ioc_match = [c for c in pool if c["ioc"] == ioc]
            if len(ioc_match) == 1:
                return ioc_match[0]
            if ioc_match:
                pool = ioc_match
        # 3. Narrow to plausible active birth years (>= 1978) if legacy retired namesake exists
        modern = [c for c in pool if not c["dob"] or c["dob"] >= "1978-01-01"]
        if len(modern) == 1:
            return modern[0]
        return None

    def resolve(self, name: str, gender: str, ioc: str) -> tuple[dict[str, Any] | None, str]:
        full = norm_text(name)
        tokens = full.split()
        if not tokens:
            return None, "unavailable"
        tours = ("atp",) if gender == "M" else ("wta",) if gender == "W" else ("atp", "wta")

        # Tier 1: exact full name
        cands = [c for t in tours for c in self.by_full.get((t, full), ())]
        if cands:
            picked = self._pick(cands, ioc)
            if picked:
                return picked, "sackmann_exact"
            return None, "ambiguous"

        # Tier 2: unordered token set (handles Asian surname-first reversals e.g. Wu Yibing / Yibing Wu)
        if len(tokens) >= 2:
            ts = frozenset(tokens)
            cands = [c for t in tours for c in self.by_tokenset.get((t, ts), ())]
            if cands:
                picked = self._pick(cands, ioc)
                if picked:
                    return picked, "sackmann_token_order"

        # Tier 3: first + last token (for 3-token compound names) — require active or IOC match
        if len(tokens) >= 3:
            fl = f"{tokens[0]} {tokens[-1]}"
            cands = [c for t in tours for c in self.by_first_last.get((t, fl), ())]
            if ioc:
                cands = [c for c in cands if c["ioc"] == ioc]
            else:
                cands = [c for c in cands if c["is_active"]]
            if cands:
                picked = self._pick(cands, ioc)
                if picked:
                    return picked, "sackmann_first_last"

        return None, "unavailable"


def build_players_table(
    events: pd.DataFrame,
    ext_dir: Path,
    active_ids: set[tuple[str, str]],
    latest_ranks: dict[tuple[str, str], tuple[int, int, str]],
) -> pd.DataFrame:
    singles = events[
        (~events["is_doubles"])
        & (~events["tour"].isin(TEAM_COMPETITIONS))
        & (~events["tour"].isin(NON_TENNIS_TOURS))
    ]
    genders = infer_player_genders(singles)

    # Aggregate Polymarket-side stats per singles player
    agg: dict[str, dict[str, Any]] = {}
    for r in singles.itertuples(index=False):
        vol = float(r.volume) if pd.notna(r.volume) else 0.0
        for side, pname, abbr, country, team_id, prov_id in (
            ("a", r.player_a, r.player_a_abbr, r.player_a_country, r.player_a_pm_team_id, r.player_a_provider_id),
            ("b", r.player_b, r.player_b_abbr, r.player_b_country, r.player_b_pm_team_id, r.player_b_provider_id),
        ):
            if not pname or "/" in pname:
                continue
            st = agg.get(pname)
            if st is None:
                st = {
                    "player_name": pname,
                    "abbrs": Counter(),
                    "countries": Counter(),
                    "team_ids": Counter(),
                    "prov_ids": Counter(),
                    "tours": set(),
                    "matches": 0,
                    "resolved_matches": 0,
                    "wins": 0,
                    "total_volume": 0.0,
                    "first_match_date": r.event_date,
                    "last_match_date": r.event_date,
                }
                agg[pname] = st
            st["matches"] += 1
            if r.status == "resolved":
                st["resolved_matches"] += 1
                if r.winner == pname:
                    st["wins"] += 1
            st["total_volume"] += vol
            if r.tour:
                st["tours"].add(r.tour)
            if abbr:
                st["abbrs"][abbr] += 1
            if country:
                st["countries"][country] += 1
            if team_id:
                st["team_ids"][team_id] += 1
            if prov_id:
                st["prov_ids"][prov_id] += 1
            if r.event_date < st["first_match_date"]:
                st["first_match_date"] = r.event_date
            if r.event_date > st["last_match_date"]:
                st["last_match_date"] = r.event_date

    sm_idx = SackmannPlayerIndex(ext_dir, active_ids, latest_ranks)
    tml_db = load_tml_database(ext_dir / "tml_atp_database.csv")
    wta_api = load_wta_api(ext_dir / "wta_api_ranked.json")
    ta_atp = load_tennis_abstract_elo(ext_dir / "ta_atp_elo.html", "atp")
    ta_wta = load_tennis_abstract_elo(ext_dir / "ta_wta_elo.html", "wta")

    rows = []
    for pname, st in sorted(agg.items()):
        gender = genders.get(pname, "")
        pm_country = st["countries"].most_common(1)[0][0] if st["countries"] else ""
        pm_ioc = to_ioc(pm_country)
        nkey = norm_text(pname)

        sm, bio_src = sm_idx.resolve(pname, gender, pm_ioc)
        tml = tml_db.get(nkey) if gender != "W" else None
        wta = wta_api.get(nkey) if gender != "M" else None

        # Tennis Abstract Elo (respect gender to prevent cross-tour collisions)
        elo = None
        if gender == "M":
            elo = ta_atp.get(nkey)
        elif gender == "W":
            elo = ta_wta.get(nkey)
        else:
            e_a, e_w = ta_atp.get(nkey), ta_wta.get(nkey)
            if e_a and not e_w:
                elo = e_a
            elif e_w and not e_a:
                elo = e_w

        # Promote bio_source if Sackmann missed but TML or WTA API matched
        if sm is None:
            if tml is not None:
                bio_src = "tml_exact"
            elif wta is not None:
                bio_src = "wta_api_exact"

        dob = (sm or {}).get("dob") or (tml or {}).get("dob") or (wta or {}).get("dob") or ""
        hand_raw = (sm or {}).get("hand") or (tml or {}).get("hand") or ""
        hand = hand_raw if hand_raw in ("R", "L", "A") else ""
        height_cm = (sm or {}).get("height_cm") or (tml or {}).get("height_cm")
        ioc = (sm or {}).get("ioc") or (tml or {}).get("ioc") or (wta or {}).get("ioc") or pm_ioc

        # Latest rank: prefer real-time Dec 2026 WTA API, else Sackmann June 2026 rankings
        latest_rank = None
        latest_pts = None
        latest_rk_date = ""
        latest_rk_src = "unavailable"
        if wta and wta.get("rank") is not None:
            latest_rank = wta["rank"]
            latest_pts = wta["points"]
            latest_rk_date = wta["ranked_at"]
            latest_rk_src = "wta_api"
        elif sm is not None:
            rk_info = latest_ranks.get((sm["sackmann_tour"], sm["sackmann_player_id"]))
            if rk_info:
                latest_rank, latest_pts, latest_rk_date = rk_info
                latest_rk_src = "sackmann_rankings"
        if latest_rank is None and elo and elo.get("ta_rank") is not None:
            latest_rank = elo["ta_rank"]
            latest_rk_date = "2026-12-07"
            latest_rk_src = "tennis_abstract"

        # Infer gender from matched tour if previously unknown
        if not gender:
            if sm:
                gender = "M" if sm["sackmann_tour"] == "atp" else "W"
            elif tml:
                gender = "M"
            elif wta:
                gender = "W"

        rows.append({
            "player_name": pname,
            "gender": gender,
            "pm_abbr": st["abbrs"].most_common(1)[0][0] if st["abbrs"] else "",
            "pm_country": pm_country,
            "pm_team_id": st["team_ids"].most_common(1)[0][0] if st["team_ids"] else "",
            "pm_provider_id": st["prov_ids"].most_common(1)[0][0] if st["prov_ids"] else "",
            "tours": "|".join(sorted(st["tours"])),
            "matches": st["matches"],
            "resolved_matches": st["resolved_matches"],
            "wins": st["wins"],
            "win_rate": round(st["wins"] / st["resolved_matches"], 4) if st["resolved_matches"] else None,
            "total_volume": round(st["total_volume"], 2),
            "first_match_date": st["first_match_date"],
            "last_match_date": st["last_match_date"],
            "sackmann_player_id": (sm or {}).get("sackmann_player_id", ""),
            "sackmann_tour": (sm or {}).get("sackmann_tour", ""),
            "atp_id": (tml or {}).get("atp_id", ""),
            "wta_id": (wta or {}).get("wta_id", ""),
            "wikidata_id": (sm or {}).get("wikidata_id", ""),
            "dob": dob,
            "hand": hand,
            "backhand": (tml or {}).get("backhand", ""),
            "height_cm": height_cm,
            "weight_kg": (tml or {}).get("weight_kg"),
            "ioc": ioc,
            "turned_pro": (tml or {}).get("turned_pro"),
            "birthplace": (tml or {}).get("birthplace", ""),
            "coaches": (tml or {}).get("coaches", ""),
            "latest_rank": latest_rank,
            "latest_rank_points": latest_pts,
            "latest_rank_date": latest_rk_date,
            "latest_rank_source": latest_rk_src,
            "elo_overall": (elo or {}).get("elo_overall"),
            "elo_rank": (elo or {}).get("elo_rank"),
            "elo_hard": (elo or {}).get("elo_hard"),
            "elo_clay": (elo or {}).get("elo_clay"),
            "elo_grass": (elo or {}).get("elo_grass"),
            "elo_peak": (elo or {}).get("elo_peak"),
            "elo_peak_month": (elo or {}).get("elo_peak_month", ""),
            "elo_source": "tennis_abstract" if elo else "unavailable",
            "bio_source": bio_src,
            "tml_matched": tml is not None,
            "wta_api_matched": wta is not None,
            "elo_matched": elo is not None,
        })

    df_players = pd.DataFrame(rows)
    for col in ("player_name", "gender", "pm_abbr", "pm_country", "pm_team_id", "pm_provider_id",
                "tours", "first_match_date", "last_match_date", "sackmann_player_id", "sackmann_tour",
                "atp_id", "wta_id", "wikidata_id", "dob", "hand", "backhand", "ioc", "birthplace",
                "coaches", "latest_rank_date", "latest_rank_source", "elo_peak_month", "elo_source", "bio_source"):
        df_players[col] = df_players[col].fillna("").astype("string")
    for col in ("height_cm", "weight_kg", "turned_pro", "latest_rank", "latest_rank_points", "elo_rank"):
        df_players[col] = pd.to_numeric(df_players[col], errors="coerce").astype("Int64")
    return df_players


# --------------------------------------------------------------------------- #
# Part 2: Match enrichment table (`tennis_match_enrichment.parquet`)
# --------------------------------------------------------------------------- #
def parse_td_name(td_name: str) -> tuple[str, str]:
    """Parse 'Carballes Baena R.' -> ('carballes baena', 'r')."""
    raw = str(td_name or "").strip()
    if not raw:
        return "", ""
    # Strip trailing dotted initials like 'J.', 'J.M.', 'Zh.'
    m = re.match(r"^(.*?)\s+([A-Za-z][A-Za-z.\-]*\.)\s*$", raw)
    if m:
        surname = norm_text(m.group(1))
        init = norm_text(m.group(2))
        return surname, init[:1] if init else ""
    tokens = norm_text(raw).split()
    if len(tokens) >= 2:
        return " ".join(tokens[:-1]), tokens[-1][:1]
    return norm_text(raw), ""


def player_td_keys(full_name: str) -> set[tuple[str, str]]:
    """Generate candidate (surname, first_initial) keys for matching tennis-data.co.uk names."""
    tokens = norm_text(full_name).split()
    if len(tokens) < 2:
        return set()
    keys: set[tuple[str, str]] = set()
    # Standard: first token is given name, rest is surname
    keys.add((" ".join(tokens[1:]), tokens[0][0]))
    # Last token only as surname (e.g. 'Tomas Martin Etcheverry' -> ('etcheverry', 't'))
    keys.add((tokens[-1], tokens[0][0]))
    # Last two tokens as compound surname (e.g. 'Roberto Carballes Baena', 'Alex De Minaur')
    if len(tokens) >= 3:
        keys.add((" ".join(tokens[-2:]), tokens[0][0]))
        # Spanish/Latin first surname (e.g. 'Roberto Carballes Baena' -> ('carballes', 'r'))
        keys.add((tokens[1], tokens[0][0]))
    # Reversed Asian order (e.g. 'Wu Yibing' vs 'Yibing Wu')
    if len(tokens) == 2:
        keys.add((tokens[0], tokens[1][0]))
    return keys


def _td_score_str(row: dict[str, Any]) -> str:
    sets = []
    for i in range(1, 6):
        w, l = safe_int(row.get(f"W{i}")), safe_int(row.get(f"L{i}"))
        if w is not None and l is not None:
            sets.append(f"{w}-{l}")
    comment = str(row.get("Comment") or "").strip()
    s = " ".join(sets)
    if comment and comment.lower() != "completed":
        s = f"{s} ({comment})".strip()
    return s


def load_tennis_data_matches(
    ext_dir: Path,
) -> tuple[
    dict[tuple[tuple[str, str], tuple[str, str]], list[dict[str, Any]]],
    dict[tuple[str, str], list[dict[str, Any]]],
]:
    """Index tennis-data.co.uk 2024-2026 matches by (surname, initial) pair AND by surname-only pair."""
    idx: dict[tuple[tuple[str, str], tuple[str, str]], list[dict[str, Any]]] = defaultdict(list)
    surname_idx: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    td_dir = ext_dir / "tennis_data"
    for p in sorted(td_dir.glob("td_*.xlsx")):
        tour = "atp" if "_atp_" in p.name else "wta"
        df = pd.read_excel(p)
        for row in df.to_dict("records"):
            dt = parse_date_obj(row.get("Date"))
            if dt is None:
                continue
            wk = parse_td_name(row.get("Winner"))
            lk = parse_td_name(row.get("Loser"))
            if not wk[0] or not lk[0]:
                continue
            rec = {
                "td_tour": tour,
                "td_date": dt,
                "w_key": wk,
                "l_key": lk,
                "surface": str(row.get("Surface") or "").strip(),
                "court": str(row.get("Court") or "").strip(),
                "series_tier": str(row.get("Series") or row.get("Tier") or "").strip(),
                "round": str(row.get("Round") or "").strip(),
                "best_of": safe_int(row.get("Best of")),
                "comment": str(row.get("Comment") or "").strip(),
                "score": _td_score_str(row),
                "w_sets": safe_int(row.get("Wsets")),
                "l_sets": safe_int(row.get("Lsets")),
                "w_rank": safe_int(row.get("WRank")),
                "l_rank": safe_int(row.get("LRank")),
                "w_pts": safe_int(row.get("WPts")),
                "l_pts": safe_int(row.get("LPts")),
                "ps_w": safe_float(row.get("PSW")),
                "ps_l": safe_float(row.get("PSL")),
                "b365_w": safe_float(row.get("B365W")),
                "b365_l": safe_float(row.get("B365L")),
                "bfe_w": safe_float(row.get("BFEW")),
                "bfe_l": safe_float(row.get("BFEL")),
                "avg_w": safe_float(row.get("AvgW")),
                "avg_l": safe_float(row.get("AvgL")),
                "max_w": safe_float(row.get("MaxW")),
                "max_l": safe_float(row.get("MaxL")),
            }
            pair = tuple(sorted((wk, lk)))
            idx[pair].append(rec)
            spair = (wk[0], lk[0]) if wk[0] <= lk[0] else (lk[0], wk[0])
            surname_idx[spair].append(rec)
    return idx, surname_idx


def _player_name_variants(name: str) -> set[str]:
    """Full normalized name + token-sorted + first-last for Sackmann match joining."""
    full = norm_text(name)
    tokens = full.split()
    if not tokens:
        return set()
    out = {full}
    if len(tokens) == 2:
        out.add(f"{tokens[1]} {tokens[0]}")
    if len(tokens) >= 3:
        out.add(f"{tokens[0]} {tokens[-1]}")
        out.add(f"{tokens[0]} {tokens[1]}")
    return out


def build_sackmann_match_index(sm_df: pd.DataFrame) -> dict[tuple[str, str], list[dict[str, Any]]]:
    """Index Sackmann 2024-2026 matches by sorted pair of normalized player names."""
    idx: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    if sm_df.empty:
        return idx
    for row in sm_df.to_dict("records"):
        tdt = parse_date_obj(row.get("tourney_date"))
        if tdt is None:
            continue
        wn = norm_text(row.get("winner_name"))
        ln = norm_text(row.get("loser_name"))
        if not wn or not ln:
            continue
        rec = {
            "sm_tour": row["_sm_tour"],
            "sm_tier": row["_sm_tier"],
            "tourney_date": tdt,
            "tourney_id": row.get("tourney_id", "").strip(),
            "tourney_level": row.get("tourney_level", "").strip(),
            "surface": row.get("surface", "").strip(),
            "draw_size": safe_int(row.get("draw_size")),
            "round": row.get("round", "").strip(),
            "best_of": safe_int(row.get("best_of")),
            "score": row.get("score", "").strip(),
            "minutes": safe_int(row.get("minutes")),
            "wn": wn,
            "ln": ln,
            "w_id": row.get("winner_id", "").strip(),
            "l_id": row.get("loser_id", "").strip(),
            "w_rank": safe_int(row.get("winner_rank")),
            "l_rank": safe_int(row.get("loser_rank")),
            "w_pts": safe_int(row.get("winner_rank_points")),
            "l_pts": safe_int(row.get("loser_rank_points")),
            "w_age": safe_float(row.get("winner_age")),
            "l_age": safe_float(row.get("loser_age")),
            "w_seed": row.get("winner_seed", "").strip(),
            "l_seed": row.get("loser_seed", "").strip(),
            "w_entry": row.get("winner_entry", "").strip(),
            "l_entry": row.get("loser_entry", "").strip(),
            "w_ace": safe_int(row.get("w_ace")), "l_ace": safe_int(row.get("l_ace")),
            "w_df": safe_int(row.get("w_df")), "l_df": safe_int(row.get("l_df")),
            "w_svpt": safe_int(row.get("w_svpt")), "l_svpt": safe_int(row.get("l_svpt")),
            "w_1stIn": safe_int(row.get("w_1stIn")), "l_1stIn": safe_int(row.get("l_1stIn")),
            "w_1stWon": safe_int(row.get("w_1stWon")), "l_1stWon": safe_int(row.get("l_1stWon")),
            "w_2ndWon": safe_int(row.get("w_2ndWon")), "l_2ndWon": safe_int(row.get("l_2ndWon")),
            "w_SvGms": safe_int(row.get("w_SvGms")), "l_SvGms": safe_int(row.get("l_SvGms")),
            "w_bpSaved": safe_int(row.get("w_bpSaved")), "l_bpSaved": safe_int(row.get("l_bpSaved")),
            "w_bpFaced": safe_int(row.get("w_bpFaced")), "l_bpFaced": safe_int(row.get("l_bpFaced")),
        }
        # Index by canonical exact pair + first-last fallback
        w_vars = _player_name_variants(row.get("winner_name", ""))
        l_vars = _player_name_variants(row.get("loser_name", ""))
        seen_pairs: set[tuple[str, str]] = set()
        for wv in w_vars:
            for lv in l_vars:
                pair = (wv, lv) if wv <= lv else (lv, wv)
                if pair not in seen_pairs:
                    seen_pairs.add(pair)
                    idx[pair].append(rec)
    return idx


def _vig_free_prob(odds_a: float | None, odds_b: float | None) -> float | None:
    if odds_a is None or odds_b is None or odds_a <= 1.0 or odds_b <= 1.0:
        return None
    pa, pb = 1.0 / odds_a, 1.0 / odds_b
    return round(pa / (pa + pb), 6)


def build_match_enrichment(events: pd.DataFrame, ext_dir: Path, sm_df: pd.DataFrame) -> pd.DataFrame:
    td_idx, td_surname_idx = load_tennis_data_matches(ext_dir)
    sm_idx = build_sackmann_match_index(sm_df)

    out_rows = []
    for r in events.itertuples(index=False):
        ev_date = parse_date_obj(r.event_date)
        pa_name = str(r.player_a or "")
        pb_name = str(r.player_b or "")
        winner_name = str(r.winner or "")
        a_won_pm = (winner_name == pa_name) if (r.status == "resolved" and winner_name) else None

        # ---- 1. Match tennis-data.co.uk (ATP/WTA main tour, ±2 days) ---- #
        td_hit = None
        td_a_is_w = None
        if ev_date is not None and not r.is_doubles and pa_name and pb_name:
            ka_set = player_td_keys(pa_name)
            kb_set = player_td_keys(pb_name)
            cands = []
            seen_ids: set[int] = set()
            for ka in ka_set:
                for kb in kb_set:
                    pair = (ka, kb) if ka <= kb else (kb, ka)
                    for rec in td_idx.get(pair, ()):
                        if id(rec) in seen_ids:
                            continue
                        seen_ids.add(id(rec))
                        delta = abs((ev_date - rec["td_date"]).days)
                        if delta > 2:
                            continue
                        # Determine which side (player_a vs player_b) is winner in td
                        a_is_w = rec["w_key"] in ka_set and rec["l_key"] in kb_set
                        b_is_w = rec["w_key"] in kb_set and rec["l_key"] in ka_set
                        if a_is_w == b_is_w:
                            continue
                        if a_won_pm is not None and a_is_w != a_won_pm:
                            continue
                        cands.append((delta, rec, a_is_w))
            if cands:
                cands.sort(key=lambda x: x[0])
                if len(cands) == 1 or cands[0][0] < cands[1][0]:
                    td_hit, td_a_is_w = cands[0][1], cands[0][2]
            elif a_won_pm is not None:
                # Tier 2 (middle-name initial mismatch e.g. 'Gabriela Ruse' vs 'Ruse E.G.',
                # 'Tomas Barrios' vs 'Barrios M.'): require BOTH surnames + ±2d + exact winner match
                sa_set = {k[0] for k in ka_set}
                sb_set = {k[0] for k in kb_set}
                s_cands = []
                seen_s: set[int] = set()
                for sa in sa_set:
                    for sb in sb_set:
                        spair = (sa, sb) if sa <= sb else (sb, sa)
                        for rec in td_surname_idx.get(spair, ()):
                            if id(rec) in seen_s:
                                continue
                            seen_s.add(id(rec))
                            delta = abs((ev_date - rec["td_date"]).days)
                            if delta > 2:
                                continue
                            a_is_w = rec["w_key"][0] in sa_set and rec["l_key"][0] in sb_set
                            b_is_w = rec["w_key"][0] in sb_set and rec["l_key"][0] in sa_set
                            if a_is_w == b_is_w or a_is_w != a_won_pm:
                                continue
                            s_cands.append((delta, rec, a_is_w))
                if s_cands:
                    s_cands.sort(key=lambda x: x[0])
                    if len(s_cands) == 1 or s_cands[0][0] < s_cands[1][0]:
                        td_hit, td_a_is_w = s_cands[0][1], s_cands[0][2]

        # ---- 2. Match Sackmann Archive (all tours incl. ITF/Chall, tourney_date -3..+16 days) ---- #
        sm_hit = None
        sm_a_is_w = None
        if ev_date is not None and not r.is_doubles and pa_name and pb_name:
            va = _player_name_variants(pa_name)
            vb = _player_name_variants(pb_name)
            cands = []
            seen_ids = set()
            for a_v in va:
                for b_v in vb:
                    pair = (a_v, b_v) if a_v <= b_v else (b_v, a_v)
                    for rec in sm_idx.get(pair, ()):
                        if id(rec) in seen_ids:
                            continue
                        seen_ids.add(id(rec))
                        days_after = (ev_date - rec["tourney_date"]).days
                        if not (-3 <= days_after <= 16):
                            continue
                        a_is_w = rec["wn"] in va and rec["ln"] in vb
                        b_is_w = rec["wn"] in vb and rec["ln"] in va
                        if a_is_w == b_is_w:
                            # Fallback if variant matched via shortened form
                            w_v = _player_name_variants(rec["wn"])
                            l_v = _player_name_variants(rec["ln"])
                            a_is_w = bool(va & w_v) and bool(vb & l_v)
                            b_is_w = bool(vb & w_v) and bool(va & l_v)
                            if a_is_w == b_is_w:
                                continue
                        if a_won_pm is not None and a_is_w != a_won_pm:
                            continue
                        # Prefer closest plausible match inside tournament window
                        cands.append((abs(days_after - 3), rec, a_is_w))
            if cands:
                cands.sort(key=lambda x: x[0])
                if len(cands) == 1 or cands[0][0] < cands[1][0]:
                    sm_hit, sm_a_is_w = cands[0][1], cands[0][2]

        # Helper to map winner/loser -> player_a/player_b
        def align(rec: dict[str, Any] | None, a_is_w: bool | None, wk: str, lk: str) -> tuple[Any, Any]:
            if rec is None or a_is_w is None:
                return None, None
            return (rec[wk], rec[lk]) if a_is_w else (rec[lk], rec[wk])

        # Align tennis-data fields
        td_rank_a, td_rank_b = align(td_hit, td_a_is_w, "w_rank", "l_rank")
        td_pts_a, td_pts_b = align(td_hit, td_a_is_w, "w_pts", "l_pts")
        sets_a, sets_b = align(td_hit, td_a_is_w, "w_sets", "l_sets")
        odds_ps_a, odds_ps_b = align(td_hit, td_a_is_w, "ps_w", "ps_l")
        odds_b365_a, odds_b365_b = align(td_hit, td_a_is_w, "b365_w", "b365_l")
        odds_bfe_a, odds_bfe_b = align(td_hit, td_a_is_w, "bfe_w", "bfe_l")
        odds_avg_a, odds_avg_b = align(td_hit, td_a_is_w, "avg_w", "avg_l")
        odds_max_a, odds_max_b = align(td_hit, td_a_is_w, "max_w", "max_l")

        # Align Sackmann fields
        sm_id_a, sm_id_b = align(sm_hit, sm_a_is_w, "w_id", "l_id")
        sm_rank_a, sm_rank_b = align(sm_hit, sm_a_is_w, "w_rank", "l_rank")
        sm_pts_a, sm_pts_b = align(sm_hit, sm_a_is_w, "w_pts", "l_pts")
        age_a, age_b = align(sm_hit, sm_a_is_w, "w_age", "l_age")
        seed_a, seed_b = align(sm_hit, sm_a_is_w, "w_seed", "l_seed")
        entry_a, entry_b = align(sm_hit, sm_a_is_w, "w_entry", "l_entry")
        ace_a, ace_b = align(sm_hit, sm_a_is_w, "w_ace", "l_ace")
        df_a, df_b = align(sm_hit, sm_a_is_w, "w_df", "l_df")
        svpt_a, svpt_b = align(sm_hit, sm_a_is_w, "w_svpt", "l_svpt")
        f_in_a, f_in_b = align(sm_hit, sm_a_is_w, "w_1stIn", "l_1stIn")
        f_won_a, f_won_b = align(sm_hit, sm_a_is_w, "w_1stWon", "l_1stWon")
        s_won_a, s_won_b = align(sm_hit, sm_a_is_w, "w_2ndWon", "l_2ndWon")
        svgms_a, svgms_b = align(sm_hit, sm_a_is_w, "w_SvGms", "l_SvGms")
        bps_a, bps_b = align(sm_hit, sm_a_is_w, "w_bpSaved", "l_bpSaved")
        bpf_a, bpf_b = align(sm_hit, sm_a_is_w, "w_bpFaced", "l_bpFaced")

        # Unified coalesced columns with provenance
        if td_hit and td_hit["surface"]:
            surface, surface_src = td_hit["surface"], "tennis_data"
        elif sm_hit and sm_hit["surface"]:
            surface, surface_src = sm_hit["surface"], "sackmann"
        else:
            surface, surface_src = "", "unavailable"

        if sm_hit and sm_hit["round"]:
            rnd, rnd_src = sm_hit["round"], "sackmann"
        elif td_hit and td_hit["round"]:
            rnd, rnd_src = td_hit["round"], "tennis_data"
        else:
            rnd, rnd_src = "", "unavailable"

        if td_hit and td_hit["best_of"] is not None:
            best_of, bo_src = td_hit["best_of"], "tennis_data"
        elif sm_hit and sm_hit["best_of"] is not None:
            best_of, bo_src = sm_hit["best_of"], "sackmann"
        else:
            best_of, bo_src = None, "unavailable"

        if sm_hit and sm_hit["score"]:
            score, score_src = sm_hit["score"], "sackmann"
        elif td_hit and td_hit["score"]:
            score, score_src = td_hit["score"], "tennis_data"
        else:
            score, score_src = "", "unavailable"

        if td_hit and (td_rank_a is not None or td_rank_b is not None):
            rank_a, rank_b, pts_a, pts_b, rank_src = td_rank_a, td_rank_b, td_pts_a, td_pts_b, "tennis_data"
        elif sm_hit and (sm_rank_a is not None or sm_rank_b is not None):
            rank_a, rank_b, pts_a, pts_b, rank_src = sm_rank_a, sm_rank_b, sm_pts_a, sm_pts_b, "sackmann"
        else:
            rank_a, rank_b, pts_a, pts_b, rank_src = None, None, None, None, "unavailable"

        if td_hit and sm_hit:
            enr_src = "both"
        elif td_hit:
            enr_src = "tennis_data"
        elif sm_hit:
            enr_src = "sackmann"
        else:
            enr_src = "none"

        out_rows.append({
            "event_id": r.event_id,
            "record_key": r.record_key,
            "enrichment_sources": enr_src,
            "td_matched": td_hit is not None,
            "sackmann_matched": sm_hit is not None,
            # Coalesced match context + provenance
            "surface": surface,
            "surface_source": surface_src,
            "court": td_hit["court"] if td_hit else "",
            "series_tier": td_hit["series_tier"] if td_hit else "",
            "tourney_level": sm_hit["tourney_level"] if sm_hit else "",
            "draw_size": sm_hit["draw_size"] if sm_hit else None,
            "round": rnd,
            "round_source": rnd_src,
            "best_of": best_of,
            "best_of_source": bo_src,
            "score": score,
            "score_source": score_src,
            "completion_status": td_hit["comment"] if td_hit else "",
            "sets_a": sets_a,
            "sets_b": sets_b,
            "minutes": sm_hit["minutes"] if sm_hit else None,
            # Pre-match player context aligned to player_a / player_b
            "sackmann_id_a": sm_id_a or "",
            "sackmann_id_b": sm_id_b or "",
            "rank_a": rank_a,
            "rank_b": rank_b,
            "rank_points_a": pts_a,
            "rank_points_b": pts_b,
            "rank_source": rank_src,
            "age_a": age_a,
            "age_b": age_b,
            "seed_a": seed_a or "",
            "seed_b": seed_b or "",
            "entry_a": entry_a or "",
            "entry_b": entry_b or "",
            # Sportsbook closing odds aligned to player_a / player_b (tennis-data.co.uk)
            "odds_ps_a": odds_ps_a,
            "odds_ps_b": odds_ps_b,
            "pinnacle_prob_a": _vig_free_prob(odds_ps_a, odds_ps_b),
            "odds_b365_a": odds_b365_a,
            "odds_b365_b": odds_b365_b,
            "odds_bfe_a": odds_bfe_a,
            "odds_bfe_b": odds_bfe_b,
            "betfair_prob_a": _vig_free_prob(odds_bfe_a, odds_bfe_b),
            "odds_avg_a": odds_avg_a,
            "odds_avg_b": odds_avg_b,
            "odds_max_a": odds_max_a,
            "odds_max_b": odds_max_b,
            # Post-match serve/return box scores aligned to player_a / player_b (Sackmann)
            "stat_ace_a": ace_a, "stat_ace_b": ace_b,
            "stat_df_a": df_a, "stat_df_b": df_b,
            "stat_svpt_a": svpt_a, "stat_svpt_b": svpt_b,
            "stat_1st_in_a": f_in_a, "stat_1st_in_b": f_in_b,
            "stat_1st_won_a": f_won_a, "stat_1st_won_b": f_won_b,
            "stat_2nd_won_a": s_won_a, "stat_2nd_won_b": s_won_b,
            "stat_svgms_a": svgms_a, "stat_svgms_b": svgms_b,
            "stat_bp_saved_a": bps_a, "stat_bp_saved_b": bps_b,
            "stat_bp_faced_a": bpf_a, "stat_bp_faced_b": bpf_b,
            "sackmann_tourney_id": sm_hit["tourney_id"] if sm_hit else "",
            "sackmann_tier": sm_hit["sm_tier"] if sm_hit else "",
            "td_match_date": td_hit["td_date"].isoformat() if td_hit else "",
        })

    df_enr = pd.DataFrame(out_rows)
    str_cols = [
        "event_id", "record_key", "enrichment_sources", "surface", "surface_source",
        "court", "series_tier", "tourney_level", "round", "round_source", "best_of_source",
        "score", "score_source", "completion_status", "sackmann_id_a", "sackmann_id_b",
        "rank_source", "seed_a", "seed_b", "entry_a", "entry_b",
        "sackmann_tourney_id", "sackmann_tier", "td_match_date",
    ]
    for col in str_cols:
        df_enr[col] = df_enr[col].fillna("").astype("string")
    int_cols = [
        "draw_size", "best_of", "sets_a", "sets_b", "minutes",
        "rank_a", "rank_b", "rank_points_a", "rank_points_b",
        "stat_ace_a", "stat_ace_b", "stat_df_a", "stat_df_b",
        "stat_svpt_a", "stat_svpt_b", "stat_1st_in_a", "stat_1st_in_b",
        "stat_1st_won_a", "stat_1st_won_b", "stat_2nd_won_a", "stat_2nd_won_b",
        "stat_svgms_a", "stat_svgms_b", "stat_bp_saved_a", "stat_bp_saved_b",
        "stat_bp_faced_a", "stat_bp_faced_b",
    ]
    for col in int_cols:
        df_enr[col] = pd.to_numeric(df_enr[col], errors="coerce").astype("Int64")
    return df_enr


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--events", default=str(REPO_ROOT / "data/processed/tennis_events_normalized.parquet"))
    p.add_argument("--external-dir", default=str(REPO_ROOT / ".cache/external"))
    p.add_argument("--players-out", default=str(REPO_ROOT / "data/processed/tennis_players.parquet"))
    p.add_argument("--enrichment-out", default=str(REPO_ROOT / "data/processed/tennis_match_enrichment.parquet"))
    args = p.parse_args(argv)

    t0 = time.time()
    ext_dir = Path(args.external_dir)
    events = pd.read_parquet(args.events)
    print(f"Loaded {len(events):,} events from {args.events}", flush=True)

    sm_df, active_ids = load_sackmann_matches(ext_dir)
    latest_ranks = load_sackmann_rankings(ext_dir)
    print(f"Loaded {len(sm_df):,} Sackmann 2024-2026 matches ({len(active_ids):,} active player IDs, {len(latest_ranks):,} ranked)", flush=True)

    players_df = build_players_table(events, ext_dir, active_ids, latest_ranks)
    tmp_p = Path(args.players_out).with_suffix(".parquet.tmp")
    tmp_p.parent.mkdir(parents=True, exist_ok=True)
    players_df.to_parquet(tmp_p, engine="pyarrow", index=False)
    os.replace(tmp_p, args.players_out)
    print(f"Players -> {args.players_out} ({len(players_df):,} rows, {Path(args.players_out).stat().st_size/1024:.1f} KB)", flush=True)
    print("  bio_source:", players_df["bio_source"].value_counts().to_dict())
    print(
        f"  coverage: dob={players_df['dob'].ne('').mean():.1%} | hand={players_df['hand'].ne('').mean():.1%} "
        f"| height={players_df['height_cm'].notna().mean():.1%} | backhand={players_df['backhand'].ne('').mean():.1%} "
        f"| rank={players_df['latest_rank'].notna().mean():.1%} | elo={players_df['elo_matched'].mean():.1%}",
        flush=True,
    )

    enr_df = build_match_enrichment(events, ext_dir, sm_df)
    tmp_e = Path(args.enrichment_out).with_suffix(".parquet.tmp")
    tmp_e.parent.mkdir(parents=True, exist_ok=True)
    enr_df.to_parquet(tmp_e, engine="pyarrow", index=False)
    os.replace(tmp_e, args.enrichment_out)
    print(f"\nMatch enrichment -> {args.enrichment_out} ({len(enr_df):,} rows, {Path(args.enrichment_out).stat().st_size/1024/1024:.2f} MB)", flush=True)
    print("  enrichment_sources:", enr_df["enrichment_sources"].value_counts().to_dict())
    print(
        f"  td_matched={int(enr_df['td_matched'].sum()):,} | sackmann_matched={int(enr_df['sackmann_matched'].sum()):,} "
        f"| pinnacle_odds={int(enr_df['pinnacle_prob_a'].notna().sum()):,} "
        f"| betfair_odds={int(enr_df['betfair_prob_a'].notna().sum()):,} "
        f"| serve_stats={int(enr_df['stat_ace_a'].notna().sum()):,}",
        flush=True,
    )
    print(f"\nFinished in {time.time() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
