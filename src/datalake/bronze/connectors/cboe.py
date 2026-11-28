"""CBOE public data: volatility indices (daily).

The free CDN (cdn.cboe.com) rejects requests without a browser User-Agent.
The SPX option chain is not here any more: since 28/11/2026 it lives in cboe-gex
(snapshots, EM 0DTE, session context).

CBOEIndexDailyConnector
    Daily OHLC history of CBOE indices (VIX, VIX9D, VIX1D, VIX3M...).
    One CSV per index: {BASE}/us_indices/daily_prices/{SYMBOL}_History.csv
    Each row is stamped at 16:15 US Eastern (index settlement, DST-aware)
    and converted to UTC, so a daily value is never visible before the
    close that produced it.

"""
from datetime import datetime

import httpx
import polars as pl

from datalake.bronze.base import HistoricalConnector
from datalake.helper import to_utc

_BASE = "https://cdn.cboe.com/api/global"
_HEADERS = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126 Safari/537.36"}


def _get(url: str, timeout: float = 60) -> httpx.Response:
    with httpx.Client(timeout=timeout, headers=_HEADERS, follow_redirects=True) as client:
        resp = client.get(url)
        resp.raise_for_status()
        return resp


class CBOEIndexDailyConnector(HistoricalConnector):
    """Daily OHLC of a CBOE index. symbol = 'VIX', 'VIX9D', 'VIX1D', 'VIX3M'."""

    TABLE_NAME = "cboe_index_daily"
    SETTLE_TIME_ET = "16:15"

    def fetch(self, symbol: str, start: datetime, end: datetime) -> pl.DataFrame:
        text = _get(f"{_BASE}/us_indices/daily_prices/{symbol}_History.csv").text
        df = pl.read_csv(text.encode(), infer_schema_length=0)
        df = df.rename({c: c.strip().lower() for c in df.columns})
        df = df.select(
            (pl.col("date") + f" {self.SETTLE_TIME_ET}")
            .str.to_datetime(format="%m/%d/%Y %H:%M", time_zone="America/New_York")
            .dt.convert_time_zone("UTC")
            .cast(pl.Datetime("us", "UTC"))
            .alias("timestamp"),
            *[pl.col(c).cast(pl.Float64) for c in ("open", "high", "low", "close")],
        )
        return df.filter(
            (pl.col("timestamp") >= to_utc(start)) & (pl.col("timestamp") <= to_utc(end))
        ).sort("timestamp")
