"""Gold ingest: silver 1m bars → resampled bars (+ optional features) → Delta.

Batch:
  ingest               resample, drop the window still open, optional
                       transform_gold + features, upsert
  update_ohlcv         incremental plain-OHLCV gold (ohlcv_gold.py): new
                       windows at the tail, history added at the head,
                       optional lookback rebuild

Live runners:
  rebuild_from_silver  rebuild gold for one symbol from all silver rows
                       (at startup of live scripts, with a fresh pipeline
                       so batch state doesn't contaminate live)
  warmup_pipeline      seed pipeline state with the last N stored gold
                       bars (so the first live bar isn't NaN)
  build_live_bar       poll-driven equivalent of live._emit_gold_bar: read
                       the just-closed window from silver, resample, apply
                       transform_gold + pipeline.update, save

rebuild_from_silver is the batch ingest() fed with the symbol's silver rows.
"""
from datetime import datetime, timedelta, timezone
from typing import Callable

import polars as pl
from oryon import FeaturePipeline

from datalake.config import GOLD_ROOT, SILVER_ROOT
from datalake.gold.ohlcv import bar_close, bar_open, compute_features, parse_timeframe, resample, update_features
from datalake.helper import TF_SECONDS
from datalake.storage import first_timestamp, last_timestamp, read_symbol, upsert

__all__ = [
    "ingest", "save", "update_ohlcv",
    "warmup_pipeline", "build_live_bar", "rebuild_from_silver",
]

TransformGold = Callable[[pl.DataFrame, str], pl.DataFrame]


# ── Batch path (historical) ────────────────────────────────────────────────

def ingest(
    df: pl.DataFrame,
    table_name: str,
    timeframe: str,
    pipeline: FeaturePipeline | None = None,
    transform_gold: TransformGold | None = None,
) -> pl.DataFrame:
    """Resample a silver OHLCV df, optionally transform + compute features, persist to gold.

    ``transform_gold`` is called per symbol, after resample and before features.
    """
    if df.is_empty():
        return df

    df = resample(df, timeframe)
    df = _drop_incomplete_tail(df, timeframe)
    if df.is_empty():
        return df

    if transform_gold is not None:
        df = pl.concat(
            [transform_gold(part, symbol) for (symbol,), part in df.group_by("symbol", maintain_order=True)]
        ).sort("timestamp")

    if pipeline is not None:
        df = compute_features(df, pipeline)

    now = datetime.now(timezone.utc)
    df = df.with_columns(
        bar_close(timeframe).alias("timestamp_close"),
        pl.lit(now).cast(pl.Datetime("us", "UTC")).alias("ingested_at"),
        pl.lit(None).cast(pl.Int64).alias("latency_ms"),
        pl.lit(False).alias("live"),
    )
    save(df, table_name, timeframe)
    return df


def save(df: pl.DataFrame, table_name: str, timeframe: str) -> None:
    """Upsert a pre-built gold df into its Delta table."""
    upsert(df, _gold_path(table_name, timeframe), update_matched=True)


# ── Plain OHLCV gold (incremental, read by alpha-quant) ────────────────────

def update_ohlcv(
    silver_table: str,
    gold_table: str,
    timeframe: str,
    symbol: str,
    lookback: timedelta | None = None,
) -> pl.DataFrame:
    """Extend gold/<gold_table>/<timeframe> for ``symbol`` with new silver bars, no features.

    Tail: reads silver from the last stored gold bar onward (that bar is
    rebuilt and overwritten) and writes only bars whose whole window is
    covered by silver: a bar is never built from minutes that haven't been
    ingested yet.
    Head: silver rows older than the first gold bar (history added at the
    start of silver after the gold was built, e.g. binance_um 2019 from
    REST) are built and written too; when there are none it costs one read
    pruned to the years up to the first gold bar.
    lookback: rebuild the tail from `lookback` before the last gold bar
    (from the open of the window holding that instant), for silvers whose
    last days get rewritten (multicharts ES_recent, re-adjusted after a roll).
    Re-running is safe. Returns the bars written.
    """
    gold_path = _gold_path(gold_table, timeframe)
    silver_path = str(SILVER_ROOT / silver_table)
    written = []

    first = first_timestamp(gold_path, symbol)
    if first is not None:
        head = read_symbol(silver_path, symbol, until=first)
        if head is not None and not head.is_empty():
            # head rows end before `first`, a window boundary: their windows are complete
            written.append(ingest(head, gold_table, timeframe))

    last = last_timestamp(gold_path, symbol)
    if last is not None and lookback is not None:
        start = pl.DataFrame({"timestamp": [last - lookback]}, schema={"timestamp": pl.Datetime("us", "UTC")})
        last = start.select(bar_open(timeframe)).item()
    df = read_symbol(silver_path, symbol, since=last)
    if df is not None and not df.is_empty():
        covered_until = df["timestamp"].max() + timedelta(minutes=1)
        window_end = bar_close(timeframe, "_open")
        df = df.with_columns(bar_open(timeframe).alias("_open")).filter(window_end <= covered_until).drop("_open")
        written.append(ingest(df, gold_table, timeframe))

    written = [w for w in written if not w.is_empty()]
    return pl.concat(written, how="diagonal_relaxed").sort("timestamp") if written else pl.DataFrame()


# ── Historical rebuild (live-script startup) ───────────────────────────────

def rebuild_from_silver(
    silver_table:   str,
    symbol:         str,
    gold_table:     str,
    timeframe:      str,
    pipeline:       FeaturePipeline | None = None,
    transform_gold: "TransformGold | None" = None,
) -> pl.DataFrame | None:
    """Rebuild gold for one symbol from all silver rows on disk.

    Reads silver for ``symbol``, resamples to ``timeframe``, applies
    ``transform_gold`` (for as-of joins onto other silvers), computes
    features via ``pipeline.run_research`` (batch mode), upserts to gold.

    Idempotent — the merge on (symbol, timestamp) overwrites existing
    gold rows with freshly-computed values. Live scripts should call
    this at startup so gold is pre-populated with historical bars
    (with proper feature warm-up) before the live stream begins.

    Pass a fresh pipeline instance: after this call, the pipeline's
    state sits at end-of-history. The live runner's own warmup then
    re-seeds its own pipeline instance from the stored gold.
    """
    df = read_symbol(str(SILVER_ROOT / silver_table), symbol)
    if df is None or df.is_empty():
        return None
    df = ingest(df, gold_table, timeframe, pipeline, transform_gold)
    return None if df.is_empty() else df


# ── Live path (poll-driven) ────────────────────────────────────────────────

def warmup_pipeline(
    pipeline: FeaturePipeline,
    gold_table: str,
    timeframe: str,
    symbol: str,
) -> None:
    """Seed pipeline state with the last warm_up_period stored gold bars.

    Without this, the first live ticks would return NaN for features with
    non-zero warmup (SMA/EMA windowed, etc.).
    """
    n = pipeline.warm_up_period()
    if n == 0:
        return
    df = read_symbol(_gold_path(gold_table, timeframe), symbol)
    if df is None or df.is_empty():
        return
    df = df.sort("timestamp").tail(n).select(pipeline.input_names())
    pipeline.run_research(df.to_numpy().tolist())


def build_live_bar(
    silver_table:   str,
    symbol:         str,
    gold_table:     str,
    timeframe:      str,
    pipeline:       FeaturePipeline | None = None,
    transform_gold: TransformGold | None = None,
) -> pl.DataFrame | None:
    """Build and persist the just-closed gold TF bar for ``symbol``.

    Used by the poll-driven live scripts (eth_data, wheat_stress, fx, macro).
    The WebSocket runner has its own emit path.
    """
    tf_sec = TF_SECONDS[timeframe]
    now = datetime.now(timezone.utc)
    bar_open  = datetime.fromtimestamp((int(now.timestamp()) // tf_sec - 1) * tf_sec, tz=timezone.utc)
    bar_close = bar_open + timedelta(seconds=tf_sec)

    last_gold = last_timestamp(_gold_path(gold_table, timeframe), symbol)
    if last_gold is not None and last_gold >= bar_open:
        return None

    silver_df = read_symbol(str(SILVER_ROOT / silver_table), symbol)
    if silver_df is None:
        return None
    window_1m = (
        silver_df
        .filter((pl.col("timestamp") >= bar_open) & (pl.col("timestamp") < bar_close))
        .sort("timestamp")
    )
    if window_1m.is_empty():
        return None

    tf_df = resample(window_1m, timeframe)
    if tf_df.is_empty():
        return None

    if transform_gold is not None:
        tf_df = transform_gold(tf_df, symbol)

    if pipeline is not None:
        tf_df = update_features(tf_df, pipeline)

    now_ts = datetime.now(timezone.utc)
    tf_df = tf_df.with_columns(
        (pl.col("timestamp") + pl.duration(seconds=tf_sec)).alias("timestamp_close"),
        pl.lit(now_ts).cast(pl.Datetime("us", "UTC")).alias("ingested_at"),
        pl.lit(True).alias("live"),
    ).with_columns(
        ((pl.lit(now_ts).cast(pl.Datetime("us", "UTC")) - pl.col("timestamp_close"))
         .dt.total_seconds() * 1000).cast(pl.Int64).alias("latency_ms"),
    )

    save(tf_df, gold_table, timeframe)
    return tf_df


# ── Helpers ────────────────────────────────────────────────────────────────

def _gold_path(gold_table: str, timeframe: str) -> str:
    return str(GOLD_ROOT / gold_table / timeframe)


def _drop_incomplete_tail(df: pl.DataFrame, timeframe: str) -> pl.DataFrame:
    """Keep bars whose window has closed (in wall-clock time)."""
    try:
        parse_timeframe(timeframe)
    except ValueError:
        return df
    now = datetime.now(timezone.utc).replace(microsecond=0)
    return df.filter(bar_close(timeframe) <= pl.lit(now).cast(pl.Datetime("us", "UTC")))
