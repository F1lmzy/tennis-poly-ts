#!/usr/bin/env python3
"""
Fetch full historical trade ticks for every tennis match in
`tennis_events_normalized.parquet` using Polymarket's Data API v2 (`/v2/trades`).

Key design properties
---------------------
- Uses Data API v2 cursor pagination (`cursor=<next_cursor>`, `limit=1000`),
  which has no offset cap and works across all eras (2024 -> present).
- Batches low/medium-volume `condition_id`s (up to 20 per request, the API max)
  within each `year=YYYY/month=MM` partition for ~5-10x fewer HTTP requests,
  with automatic per-condition fallback on any batch error.
- Global token-bucket rate limiter + exponential backoff respecting `Retry-After`.
- Crash-safe & resumable: each completed batch writes an atomic Parquet chunk
  and records every covered `event_id` in `.cache/trades_checkpoint.sqlite`.
- Compacts each finished month into one deduplicated, zstd-compressed Parquet
  file `data/trades/year=YYYY/month=MM/part-0.parquet` and writes the audit
  table `tennis_trade_coverage.parquet`.

Usage
-----
    .venv/bin/python fetch_trade_history.py --max-events 50     # pilot run
    .venv/bin/python fetch_trade_history.py                     # full backfill
    .venv/bin/python fetch_trade_history.py --compact-only      # compact + write coverage
"""

from __future__ import annotations

import argparse
import hashlib
import os
import random
import sqlite3
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests

DATA_API_TRADES = "https://data-api.polymarket.com/v2/trades"
USER_AGENT = "tennis-data-collector/2.0 (+https://polymarket.com)"
REPO_ROOT = Path(__file__).resolve().parent.parent
MAX_CONDITIONS_PER_REQ = 20
PAGE_LIMIT = 1000
MAX_PAGES_PER_CALL = 250  # safety ceiling (250k trades per call)

TRADE_SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("record_key", pa.string()),
    ("condition_id", pa.string()),
    ("token_id", pa.string()),
    ("outcome_index", pa.int8()),
    ("outcome_raw", pa.string()),
    ("ts", pa.int64()),
    ("ts_utc", pa.timestamp("s", tz="UTC")),
    ("side", pa.string()),
    ("price", pa.float32()),
    ("size", pa.float64()),
    ("notional", pa.float64()),
    ("proxy_wallet", pa.string()),
    ("transaction_hash", pa.string()),
])

DEDUP_COLS = [
    "transaction_hash",
    "token_id",
    "ts",
    "price",
    "size",
    "side",
    "proxy_wallet",
]


# --------------------------------------------------------------------------- #
# Rate limiter & HTTP helpers
# --------------------------------------------------------------------------- #
class RateLimiter:
    """Thread-safe token-bucket rate limiter with dynamic 429 cooldown."""

    def __init__(self, rate_per_sec: float) -> None:
        self.interval = 1.0 / max(rate_per_sec, 0.1)
        self._lock = threading.Lock()
        self._next_slot = time.monotonic()

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            if now < self._next_slot:
                sleep_for = self._next_slot - now
                self._next_slot += self.interval
            else:
                sleep_for = 0.0
                self._next_slot = now + self.interval
        if sleep_for > 0:
            time.sleep(sleep_for)

    def backoff(self, seconds: float) -> None:
        with self._lock:
            target = time.monotonic() + seconds
            if target > self._next_slot:
                self._next_slot = target


_THREAD_LOCAL = threading.local()


def _session() -> requests.Session:
    sess = getattr(_THREAD_LOCAL, "session", None)
    if sess is None:
        sess = requests.Session()
        sess.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
        adapter = requests.adapters.HTTPAdapter(pool_connections=16, pool_maxsize=16)
        sess.mount("https://", adapter)
        _THREAD_LOCAL.session = sess
    return sess


def fetch_page(
    condition_param: str,
    cursor: str | None,
    limiter: RateLimiter,
    retries: int = 8,
    timeout: int = 45,
) -> dict[str, Any]:
    params: dict[str, Any] = {"condition": condition_param, "limit": PAGE_LIMIT}
    if cursor:
        params["cursor"] = cursor
    last_err: Exception | None = None
    sess = _session()
    for attempt in range(retries):
        limiter.wait()
        try:
            resp = sess.get(DATA_API_TRADES, params=params, timeout=timeout)
            if resp.status_code == 200:
                return resp.json()
            if resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                delay = float(retry_after) if retry_after and retry_after.replace(".", "", 1).isdigit() else min(30.0, (2 ** attempt) * 1.0)
                delay += random.random() * 0.5
                limiter.backoff(delay)
                last_err = RuntimeError(f"HTTP 429: {resp.text[:160]}")
                time.sleep(delay)
                continue
            if resp.status_code in (500, 502, 503, 504):
                delay = min(30.0, (2 ** attempt) * 0.75) + random.random() * 0.4
                last_err = RuntimeError(f"HTTP {resp.status_code}: {resp.text[:160]}")
                time.sleep(delay)
                continue
            raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:240]}")
        except requests.RequestException as exc:
            last_err = exc
            if attempt == retries - 1:
                break
            time.sleep(min(30.0, (2 ** attempt) * 0.75) + random.random() * 0.4)
    raise RuntimeError(f"GET {DATA_API_TRADES} failed after {retries} attempts: {last_err}")


def fetch_conditions_trades(
    condition_ids: list[str],
    limiter: RateLimiter,
) -> tuple[list[dict[str, Any]], int, bool]:
    """Walk all cursor pages for 1..20 condition IDs. Returns (raw_trades, pages, truncated)."""
    cond_param = ",".join(condition_ids)
    all_rows: list[dict[str, Any]] = []
    cursor: str | None = None
    pages = 0
    truncated = False
    while True:
        payload = fetch_page(cond_param, cursor, limiter)
        rows = payload.get("data") or []
        pages += 1
        all_rows.extend(rows)
        pag = payload.get("pagination") or {}
        cursor = pag.get("next_cursor")
        if not pag.get("has_more") or not cursor or not rows:
            break
        if pages >= MAX_PAGES_PER_CALL:
            truncated = True
            break
    return all_rows, pages, truncated


# --------------------------------------------------------------------------- #
# Checkpoint DB (SQLite WAL)
# --------------------------------------------------------------------------- #
def init_checkpoint(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=60.0)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS event_coverage (
            event_id TEXT PRIMARY KEY,
            record_key TEXT NOT NULL,
            condition_id TEXT NOT NULL,
            event_date TEXT NOT NULL,
            status TEXT NOT NULL,
            n_trades INTEGER NOT NULL,
            n_buy INTEGER NOT NULL,
            n_sell INTEGER NOT NULL,
            n_outcome_a INTEGER NOT NULL,
            n_outcome_b INTEGER NOT NULL,
            first_trade_ts INTEGER,
            last_trade_ts INTEGER,
            batch_size INTEGER NOT NULL,
            pages INTEGER NOT NULL,
            truncated INTEGER NOT NULL,
            error TEXT NOT NULL,
            fetched_at TEXT NOT NULL
        )
        """
    )
    conn.commit()
    return conn


def load_done_events(conn: sqlite3.Connection) -> set[str]:
    cur = conn.execute("SELECT event_id FROM event_coverage WHERE error = ''")
    return {row[0] for row in cur.fetchall()}


# --------------------------------------------------------------------------- #
# Normalization & Parquet I/O
# --------------------------------------------------------------------------- #
def normalize_batch_trades(
    raw_trades: list[dict[str, Any]],
    meta_by_cond: dict[str, dict[str, Any]],
) -> tuple[pa.Table | None, dict[str, dict[str, Any]]]:
    """Attach event metadata, align outcome_index to clob_token_id_a/b, and compute per-event stats."""
    stats: dict[str, dict[str, Any]] = {}
    for cond, meta in meta_by_cond.items():
        stats[cond] = {
            "n_trades": 0,
            "n_buy": 0,
            "n_sell": 0,
            "n_outcome_a": 0,
            "n_outcome_b": 0,
            "first_trade_ts": None,
            "last_trade_ts": None,
        }

    records: list[dict[str, Any]] = []
    seen_keys: set[tuple[Any, ...]] = set()
    for t in raw_trades:
        cond = str(t.get("condition_id") or "")
        meta = meta_by_cond.get(cond)
        if meta is None:
            continue
        token_id = str(t.get("token_id") or "")
        if token_id == meta["clob_token_id_a"]:
            out_idx = 0
        elif token_id == meta["clob_token_id_b"]:
            out_idx = 1
        else:
            raw_idx = t.get("outcome_index")
            out_idx = int(raw_idx) if raw_idx in (0, 1) else -1

        ts = int(t.get("timestamp") or 0)
        price = float(t.get("price") or 0.0)
        size = float(t.get("size") or 0.0)
        side = str(t.get("side") or "").upper()
        wallet = str(t.get("proxy_wallet") or "")
        tx_hash = str(t.get("transaction_hash") or "")

        dedup_key = (tx_hash, token_id, ts, round(price, 6), round(size, 6), side, wallet)
        if dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)

        records.append({
            "event_id": meta["event_id"],
            "record_key": meta["record_key"],
            "condition_id": cond,
            "token_id": token_id,
            "outcome_index": out_idx,
            "outcome_raw": str(t.get("outcome") or ""),
            "ts": ts,
            "ts_utc": datetime.fromtimestamp(ts, tz=timezone.utc),
            "side": side,
            "price": price,
            "size": size,
            "notional": price * size,
            "proxy_wallet": wallet,
            "transaction_hash": tx_hash,
        })

        st = stats[cond]
        st["n_trades"] += 1
        if side == "BUY":
            st["n_buy"] += 1
        elif side == "SELL":
            st["n_sell"] += 1
        if out_idx == 0:
            st["n_outcome_a"] += 1
        elif out_idx == 1:
            st["n_outcome_b"] += 1
        if st["first_trade_ts"] is None or ts < st["first_trade_ts"]:
            st["first_trade_ts"] = ts
        if st["last_trade_ts"] is None or ts > st["last_trade_ts"]:
            st["last_trade_ts"] = ts

    if not records:
        return None, stats

    df_out = pd.DataFrame(records).sort_values(["event_id", "ts", "transaction_hash"])
    table = pa.Table.from_pandas(df_out, schema=TRADE_SCHEMA, preserve_index=False)
    return table, stats


def write_parquet_atomic(table: pa.Table, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + f".tmp.{os.getpid()}.{threading.get_ident()}")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, path)


def build_batches(events_df: pd.DataFrame) -> list[tuple[str, list[dict[str, Any]]]]:
    """Group pending events by YYYY-MM and tier batch sizes by historical volume."""
    batches: list[tuple[str, list[dict[str, Any]]]] = []
    work = events_df.copy()
    work["ym"] = work["event_date"].astype(str).str.slice(0, 7)
    work["vol_num"] = pd.to_numeric(work["volume"], errors="coerce").fillna(0.0)

    for ym, grp in work.groupby("ym", sort=True):
        # Bucket by expected trade count so high-volume matches don't bloat multi-event cursors
        tiers = [
            (grp[grp["vol_num"] >= 100_000], 4),
            (grp[(grp["vol_num"] >= 10_000) & (grp["vol_num"] < 100_000)], 10),
            (grp[grp["vol_num"] < 10_000], MAX_CONDITIONS_PER_REQ),
        ]
        for tier_df, bsize in tiers:
            if tier_df.empty:
                continue
            rows = tier_df[
                ["event_id", "record_key", "condition_id", "clob_token_id_a",
                 "clob_token_id_b", "event_date", "status", "vol_num"]
            ].to_dict("records")
            for i in range(0, len(rows), bsize):
                batches.append((str(ym), rows[i:i + bsize]))
    return batches


def process_batch(
    ym: str,
    batch_rows: list[dict[str, Any]],
    out_root: Path,
    limiter: RateLimiter,
) -> tuple[list[tuple[Any, ...]], int, int]:
    """Fetch, normalize, and write one batch. Falls back to single-condition on batch error."""
    meta_by_cond = {str(r["condition_id"]): r for r in batch_rows}
    cids = list(meta_by_cond.keys())
    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    try:
        raw_trades, pages, truncated = fetch_conditions_trades(cids, limiter)
        table, stats = normalize_batch_trades(raw_trades, meta_by_cond)
        if table is not None and table.num_rows > 0:
            year, month = ym.split("-")
            batch_hash = hashlib.sha1(",".join(sorted(cids)).encode()).hexdigest()[:12]
            chunk_path = out_root / f"year={year}" / f"month={month}" / f"batch_{batch_hash}.parquet"
            write_parquet_atomic(table, chunk_path)
        cov_rows = []
        total_trades = 0
        for cid, meta in meta_by_cond.items():
            st = stats[cid]
            total_trades += st["n_trades"]
            cov_rows.append((
                meta["event_id"], meta["record_key"], cid, meta["event_date"], meta["status"],
                st["n_trades"], st["n_buy"], st["n_sell"], st["n_outcome_a"], st["n_outcome_b"],
                st["first_trade_ts"], st["last_trade_ts"],
                len(cids), pages, int(truncated), "", fetched_at,
            ))
        return cov_rows, total_trades, pages
    except Exception as batch_exc:  # noqa: BLE001
        if len(cids) == 1:
            meta = batch_rows[0]
            return [(
                meta["event_id"], meta["record_key"], cids[0], meta["event_date"], meta["status"],
                0, 0, 0, 0, 0, None, None, 1, 0, 0, str(batch_exc)[:300], fetched_at,
            )], 0, 0

        # Fallback: process each condition individually so one bad condition doesn't poison the batch
        cov_rows = []
        total_trades = 0
        total_pages = 0
        for single in batch_rows:
            sub_cov, sub_trades, sub_pages = process_batch(ym, [single], out_root, limiter)
            cov_rows.extend(sub_cov)
            total_trades += sub_trades
            total_pages += sub_pages
        return cov_rows, total_trades, total_pages


def compact_partitions(out_root: Path) -> tuple[int, int]:
    """Merge batch_*.parquet inside each year=YYYY/month=MM into one deduplicated part-0.parquet."""
    partitions = 0
    total_rows = 0
    for month_dir in sorted(out_root.glob("year=*/month=*")):
        batch_files = sorted(month_dir.glob("batch_*.parquet"))
        part_file = month_dir / "part-0.parquet"
        if not batch_files:
            if part_file.exists():
                total_rows += pq.read_metadata(part_file).num_rows
                partitions += 1
            continue
        files_to_read = ([part_file] if part_file.exists() else []) + batch_files
        tables = [pq.read_table(f) for f in files_to_read]
        combined = pa.concat_tables(tables)
        df = combined.to_pandas()
        before = len(df)
        df = df.drop_duplicates(subset=DEDUP_COLS, keep="first").sort_values(
            ["event_id", "ts", "transaction_hash"]
        )
        out_table = pa.Table.from_pandas(df, schema=TRADE_SCHEMA, preserve_index=False)
        write_parquet_atomic(out_table, part_file)
        for bf in batch_files:
            bf.unlink()
        partitions += 1
        total_rows += len(df)
        if before != len(df):
            print(f"  compacted {month_dir.parent.name}/{month_dir.name}: {len(df):,} rows (deduped {before - len(df):,})")
    return partitions, total_rows


def export_coverage(conn: sqlite3.Connection, out_path: Path) -> pd.DataFrame:
    df = pd.read_sql_query("SELECT * FROM event_coverage ORDER BY event_date, event_id", conn)
    df["first_trade_utc"] = pd.to_datetime(df["first_trade_ts"], unit="s", utc=True)
    df["last_trade_utc"] = pd.to_datetime(df["last_trade_ts"], unit="s", utc=True)
    df["truncated"] = df["truncated"].astype(bool)
    for col in ("event_id", "record_key", "condition_id", "event_date", "status", "error", "fetched_at"):
        df[col] = df[col].fillna("").astype("string")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_path.with_suffix(".parquet.tmp")
    df.to_parquet(tmp, engine="pyarrow", index=False)
    os.replace(tmp, out_path)
    return df


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--events", default=str(REPO_ROOT / "data/processed/tennis_events_normalized.parquet"), help="input normalized events Parquet")
    p.add_argument("--out-dir", default=str(REPO_ROOT / "data/raw/trades"), help="partitioned output directory for raw ticks")
    p.add_argument("--coverage", default=str(REPO_ROOT / "data/processed/tennis_trade_coverage.parquet"), help="output coverage audit Parquet")
    p.add_argument("--checkpoint", default=str(REPO_ROOT / ".cache/trades_checkpoint.sqlite"), help="SQLite checkpoint path")
    p.add_argument("--workers", type=int, default=8, help="concurrent HTTP workers")
    p.add_argument("--rate", type=float, default=14.0, help="global requests/sec ceiling (API limit ~20/s)")
    p.add_argument("--max-events", type=int, default=0, help="limit to N events (for pilot testing)")
    p.add_argument("--pilot-stratified", type=int, default=0,
                   help="sample N events stratified across eras/tours/volumes for testing")
    p.add_argument("--month", default="", help="only fetch events matching YYYY-MM prefix")
    p.add_argument("--compact-only", action="store_true", help="skip fetching; only compact partitions & export coverage")
    p.add_argument("--no-compact", action="store_true", help="skip final compaction step")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    out_root = Path(args.out_dir)
    cov_path = Path(args.coverage)
    conn = init_checkpoint(Path(args.checkpoint))

    try:
        if not args.compact_only:
            events = pd.read_parquet(args.events)
            if args.month:
                events = events[events["event_date"].str.startswith(args.month)]
            if args.pilot_stratified:
                # Stratified sample spanning 2024, 2025, 2026, void, low/med/high volume
                picks = []
                for sub in [
                    events[events["event_date"].str.startswith("2024")].head(5),
                    events[events["event_date"].str.startswith("2025")].head(10),
                    events[events["status"] == "void"].head(5),
                    events[events["tour"] == "UTR"].head(5),
                    events[events["tour"] == "ITF"].tail(10),
                    events.nlargest(5, "volume"),
                    events[events["event_date"].str.startswith("2026-12")].tail(10),
                ]:
                    picks.append(sub)
                events = pd.concat(picks).drop_duplicates("event_id").head(args.pilot_stratified)
            elif args.max_events:
                events = events.head(args.max_events)

            done = load_done_events(conn)
            pending = events[~events["event_id"].isin(done)]
            print(
                f"Events target: {len(events):,} | already done: {len(events) - len(pending):,} | pending: {len(pending):,}",
                flush=True,
            )

            if not pending.empty:
                batches = build_batches(pending)
                print(
                    f"Scheduled {len(batches):,} batches across {pending['event_date'].str.slice(0, 7).nunique()} months "
                    f"(workers={args.workers}, rate={args.rate}/s) ...",
                    flush=True,
                )
                limiter = RateLimiter(args.rate)
                t0 = time.time()
                done_batches = 0
                done_events = 0
                total_trades = 0
                total_pages = 0
                errors = 0
                insert_sql = (
                    "INSERT OR REPLACE INTO event_coverage "
                    "(event_id, record_key, condition_id, event_date, status, "
                    "n_trades, n_buy, n_sell, n_outcome_a, n_outcome_b, "
                    "first_trade_ts, last_trade_ts, batch_size, pages, truncated, error, fetched_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                )

                with ThreadPoolExecutor(max_workers=args.workers) as pool:
                    futures = {
                        pool.submit(process_batch, ym, rows, out_root, limiter): (ym, len(rows))
                        for ym, rows in batches
                    }
                    for fut in as_completed(futures):
                        cov_rows, b_trades, b_pages = fut.result()
                        conn.executemany(insert_sql, cov_rows)
                        conn.commit()
                        done_batches += 1
                        done_events += len(cov_rows)
                        total_trades += b_trades
                        total_pages += b_pages
                        errors += sum(1 for r in cov_rows if r[15])
                        if done_batches % 50 == 0 or done_batches == len(batches):
                            elapsed = time.time() - t0
                            ev_rate = done_events / max(elapsed, 0.1)
                            pg_rate = total_pages / max(elapsed, 0.1)
                            eta_min = (len(pending) - done_events) / max(ev_rate, 0.01) / 60.0
                            print(
                                f"  batches {done_batches:,}/{len(batches):,} | "
                                f"events {done_events:,}/{len(pending):,} | "
                                f"trades {total_trades:,} | pages {total_pages:,} ({pg_rate:.1f} req/s) | "
                                f"errors {errors} | ETA {eta_min:.1f}m",
                                flush=True,
                            )

                elapsed = time.time() - t0
                print(
                    f"Fetch finished in {elapsed/60:.1f}m: {done_events:,} events, "
                    f"{total_trades:,} trades, {total_pages:,} requests, {errors} errors.",
                    flush=True,
                )

        if not args.no_compact:
            print("Compacting monthly Parquet partitions ...", flush=True)
            n_parts, n_rows = compact_partitions(out_root)
            print(f"Compacted {n_parts} monthly partitions -> {n_rows:,} total raw ticks in {out_root}", flush=True)

        cov_df = export_coverage(conn, cov_path)
        n_traded = int((cov_df["n_trades"] > 0).sum())
        n_trunc = int(cov_df["truncated"].sum())
        n_err = int(cov_df["error"].ne("").sum())
        print(
            f"Coverage -> {cov_path}: {len(cov_df):,} events | traded={n_traded:,} "
            f"({n_traded/max(len(cov_df),1):.1%}) | total_trades={int(cov_df['n_trades'].sum()):,} "
            f"| truncated={n_trunc} | errors={n_err}",
            flush=True,
        )
        return 0 if n_err == 0 else 2
    except KeyboardInterrupt:
        print("\nInterrupted — checkpoint saved, rerun to resume.", file=sys.stderr)
        return 130
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
