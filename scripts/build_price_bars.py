#!/usr/bin/env python3
"""
Build OHLCV/VWAP price bars (`tennis_price_bars.parquet`) and wide side-by-side
event odds series (`tennis_event_series.parquet`) from the partitioned raw ticks
in `data/trades/year=YYYY/month=MM/`.

Processes one monthly partition at a time (each event lives in exactly one
partition keyed by `event_date`), keeping peak memory low even at tens of
millions of raw ticks.

Outputs
-------
  tennis_price_bars.parquet
      Long OHLCV + VWAP per (event_id, token_id, outcome_index, granularity, bar_start_utc)
      for granularities `5m` and `1h`.
  tennis_event_series.parquet
      Wide per (event_id, granularity, bar_start_utc) with `price_a`, `price_b`
      (forward-filled after first trade only), `implied_b = 1 - price_a`,
      `volume_a`, `volume_b`, `notional_a`, `notional_b`, `trade_count`,
      `has_trade_a`, `has_trade_b`.

Usage
-----
    .venv/bin/python build_price_bars.py
"""

from __future__ import annotations

import argparse
import os
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

GRANULARITIES: list[tuple[str, int]] = [
    ("5m", 300),
    ("1h", 3600),
]
REPO_ROOT = Path(__file__).resolve().parent.parent

BARS_SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("token_id", pa.string()),
    ("outcome_index", pa.int8()),
    ("granularity", pa.string()),
    ("bar_ts", pa.int64()),
    ("bar_start_utc", pa.timestamp("s", tz="UTC")),
    ("open", pa.float32()),
    ("high", pa.float32()),
    ("low", pa.float32()),
    ("close", pa.float32()),
    ("vwap", pa.float32()),
    ("volume", pa.float64()),
    ("notional", pa.float64()),
    ("trade_count", pa.int32()),
])

SERIES_SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("granularity", pa.string()),
    ("bar_ts", pa.int64()),
    ("bar_start_utc", pa.timestamp("s", tz="UTC")),
    ("price_a", pa.float32()),
    ("price_b", pa.float32()),
    ("implied_b", pa.float32()),
    ("volume_a", pa.float64()),
    ("volume_b", pa.float64()),
    ("notional_a", pa.float64()),
    ("notional_b", pa.float64()),
    ("trade_count", pa.int32()),
    ("has_trade_a", pa.bool_()),
    ("has_trade_b", pa.bool_()),
])


def aggregate_partition_bars(df: pd.DataFrame, gran: str, step_s: int) -> pd.DataFrame:
    """Aggregate one monthly partition of sorted raw ticks into OHLCV+VWAP bars."""
    work = df[df["outcome_index"].isin([0, 1]) & df["price"].between(0.0, 1.0)].copy()
    if work.empty:
        return pd.DataFrame()
    work["bar_ts"] = (work["ts"].to_numpy(dtype=np.int64) // step_s) * step_s

    grp = work.groupby(["event_id", "token_id", "outcome_index", "bar_ts"], sort=True, observed=True)
    bars = grp.agg(
        open=("price", "first"),
        high=("price", "max"),
        low=("price", "min"),
        close=("price", "last"),
        volume=("size", "sum"),
        notional=("notional", "sum"),
        trade_count=("price", "size"),
    ).reset_index()

    vol = bars["volume"].to_numpy(dtype=np.float64)
    notional = bars["notional"].to_numpy(dtype=np.float64)
    vwap = np.where(vol > 0, notional / vol, bars["close"].to_numpy(dtype=np.float64))
    bars["vwap"] = vwap.astype(np.float32)
    bars["granularity"] = gran
    bars["bar_start_utc"] = pd.to_datetime(bars["bar_ts"], unit="s", utc=True)
    bars["outcome_index"] = bars["outcome_index"].astype(np.int8)
    bars["trade_count"] = bars["trade_count"].astype(np.int32)
    for col in ("open", "high", "low", "close"):
        bars[col] = bars[col].astype(np.float32)

    return bars[[
        "event_id", "token_id", "outcome_index", "granularity", "bar_ts", "bar_start_utc",
        "open", "high", "low", "close", "vwap", "volume", "notional", "trade_count",
    ]]


def build_wide_series(bars: pd.DataFrame, gran: str) -> pd.DataFrame:
    """Pivot long bars into wide (price_a, price_b) with forward-fill after first trade only."""
    if bars.empty:
        return pd.DataFrame()

    a = bars[bars["outcome_index"] == 0][
        ["event_id", "bar_ts", "close", "volume", "notional", "trade_count"]
    ].rename(columns={
        "close": "close_a", "volume": "volume_a", "notional": "notional_a", "trade_count": "tc_a",
    })
    b = bars[bars["outcome_index"] == 1][
        ["event_id", "bar_ts", "close", "volume", "notional", "trade_count"]
    ].rename(columns={
        "close": "close_b", "volume": "volume_b", "notional": "notional_b", "trade_count": "tc_b",
    })

    wide = pd.merge(a, b, on=["event_id", "bar_ts"], how="outer").sort_values(["event_id", "bar_ts"])

    wide["has_trade_a"] = wide["close_a"].notna()
    wide["has_trade_b"] = wide["close_b"].notna()

    # Forward-fill ONLY after a token's first observed trade (never fabricate before first trade)
    wide["price_a"] = wide.groupby("event_id", sort=False)["close_a"].ffill().astype(np.float32)
    wide["price_b"] = wide.groupby("event_id", sort=False)["close_b"].ffill().astype(np.float32)
    wide["implied_b"] = (1.0 - wide["price_a"]).astype(np.float32)

    wide["volume_a"] = wide["volume_a"].fillna(0.0).astype(np.float64)
    wide["volume_b"] = wide["volume_b"].fillna(0.0).astype(np.float64)
    wide["notional_a"] = wide["notional_a"].fillna(0.0).astype(np.float64)
    wide["notional_b"] = wide["notional_b"].fillna(0.0).astype(np.float64)
    wide["trade_count"] = (wide["tc_a"].fillna(0) + wide["tc_b"].fillna(0)).astype(np.int32)
    wide["granularity"] = gran
    wide["bar_start_utc"] = pd.to_datetime(wide["bar_ts"], unit="s", utc=True)

    return wide[[
        "event_id", "granularity", "bar_ts", "bar_start_utc",
        "price_a", "price_b", "implied_b",
        "volume_a", "volume_b", "notional_a", "notional_b",
        "trade_count", "has_trade_a", "has_trade_b",
    ]]


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--trades-dir", default=str(REPO_ROOT / "data/raw/trades"), help="partitioned raw trades directory")
    p.add_argument("--bars-out", default=str(REPO_ROOT / "data/processed/tennis_price_bars.parquet"), help="output long OHLCV bars Parquet")
    p.add_argument("--series-out", default=str(REPO_ROOT / "data/processed/tennis_event_series.parquet"), help="output wide event series Parquet")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    trades_root = Path(args.trades_dir)
    part_files = sorted(trades_root.glob("year=*/month=*/*.parquet"))
    if not part_files:
        print(f"No Parquet files found under {trades_root}. Run fetch_trade_history.py first.")
        return 1

    # Group files by month directory so uncompacted batch_* files also work seamlessly
    month_dirs = sorted({p.parent for p in part_files})
    bars_out = Path(args.bars_out)
    series_out = Path(args.series_out)
    bars_out.parent.mkdir(parents=True, exist_ok=True)
    series_out.parent.mkdir(parents=True, exist_ok=True)
    bars_tmp = bars_out.with_suffix(".parquet.tmp")
    series_tmp = series_out.with_suffix(".parquet.tmp")

    t0 = time.time()
    total_ticks = 0
    invalid_price_ticks = 0
    total_bars = 0
    total_series = 0

    bars_writer = pq.ParquetWriter(bars_tmp, BARS_SCHEMA, compression="zstd", compression_level=9)
    series_writer = pq.ParquetWriter(series_tmp, SERIES_SCHEMA, compression="zstd", compression_level=9)
    try:
        for idx, mdir in enumerate(month_dirs, 1):
            files = sorted(mdir.glob("*.parquet"))
            tbl = pa.concat_tables([pq.read_table(f, columns=[
                "event_id", "token_id", "outcome_index", "ts", "price", "size", "notional",
            ]) for f in files])
            if tbl.num_rows == 0:
                continue
            df = tbl.to_pandas().sort_values(["event_id", "ts"], kind="mergesort")
            total_ticks += len(df)
            invalid_price_ticks += int((~df["price"].between(0.0, 1.0)).sum())

            for gran, step_s in GRANULARITIES:
                bars = aggregate_partition_bars(df, gran, step_s)
                if bars.empty:
                    continue
                bars_tbl = pa.Table.from_pandas(bars, schema=BARS_SCHEMA, preserve_index=False)
                bars_writer.write_table(bars_tbl)
                total_bars += bars_tbl.num_rows

                wide = build_wide_series(bars, gran)
                if not wide.empty:
                    wide_tbl = pa.Table.from_pandas(wide, schema=SERIES_SCHEMA, preserve_index=False)
                    series_writer.write_table(wide_tbl)
                    total_series += wide_tbl.num_rows

            if idx % 5 == 0 or idx == len(month_dirs):
                print(
                    f"  partition {idx}/{len(month_dirs)} ({mdir.parent.name}/{mdir.name}): "
                    f"ticks={total_ticks:,} bars={total_bars:,} series={total_series:,}",
                    flush=True,
                )
    finally:
        bars_writer.close()
        series_writer.close()

    os.replace(bars_tmp, bars_out)
    os.replace(series_tmp, series_out)

    dt = time.time() - t0
    bars_mb = bars_out.stat().st_size / (1024 * 1024)
    series_mb = series_out.stat().st_size / (1024 * 1024)
    print(
        f"\nDone in {dt:.1f}s (filtered {invalid_price_ticks:,} upstream out-of-[0,1] price ticks of {total_ticks:,}):\n"
        f"  {bars_out} -> {total_bars:,} rows ({bars_mb:.1f} MB)\n"
        f"  {series_out} -> {total_series:,} rows ({series_mb:.1f} MB)",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
