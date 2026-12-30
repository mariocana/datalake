"""Dukascopy historical minute OHLCV connector.

Fetches bid + ask minute candles from Dukascopy's public datafeed
(https://datafeed.dukascopy.com) and merges them into the canonical mid + spread
schema.

Dukascopy publishes daily files per instrument in a lightly compressed binary
format (.bi5, LZMA). The URL pattern is:
    {BASE}/{INSTR}/{YYYY}/{MM-1:02d}/{DD:02d}/BID_candles_min_1.bi5
(the month is 0-indexed, classic gotcha)

Each file holds exactly 1440 records of 24 bytes:
    >IIIIIf = t_sec_from_day_start, open*scale, close*scale, low*scale, high*scale, volume

USD majors use a *1e5 scale (5 decimals); JPY pairs, metals and indices use *1e3 (3 decimals).

The server is slow to open a connection (TLS: up to 20-30 s) and limits the requests (429): connections are
kept alive and shared, one pause is shared by all the threads, and after too many refusals in a row the run
stops (ServerRefuses) instead of insisting.
"""
import lzma
import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import httpx
import polars as pl

from datalake.bronze.base import HistoricalConnector
from datalake.helper import empty_ohlcv_df, to_utc

_BASE = "https://datafeed.dukascopy.com/datafeed"
_RECORD = struct.Struct(">IIIIIf")
_DROP_ZERO_VOLUME = False
_RETRY_STATUS = (429, 500, 502, 503, 504)


class FetchError(Exception):
    """One file (or day) could not be downloaded: it stays missing and is retried at the next run."""


class ServerRefuses(Exception):
    """The server keeps refusing: stop the whole run."""


class DukascopyOHLCVConnector(HistoricalConnector):
    """Fetches 1-minute OHLCV from the Dukascopy public datafeed."""

    TABLE_NAME = "dukascopy_ohlcv"

    def __init__(
        self,
        price_scale: float = 100_000.0,
        max_workers: int = 2,
        base_url: str = _BASE,
        tries: int = 5,
        pause: float = 1.0,          # minimum seconds between the start of two requests
        backoff: float = 15.0,       # first wait after an error, doubled every time
        max_wait: float = 300.0,
        max_refusals: int = 8,       # 429/503/403 in a row, with no good answer in between
        timeout: float = 90.0,
        price_range: tuple[float, float] | None = None,
    ):
        self.price_scale = price_scale
        self.price_range = price_range
        self.max_workers = max_workers
        self.base_url = base_url
        self.tries = tries
        self.pause = pause
        self.backoff = backoff
        self.max_wait = max_wait
        self.max_refusals = max_refusals
        self.requests = 0
        self._refusals = 0
        self._next = 0.0             # monotonic time before which nobody sends
        self._lock = threading.Lock()
        self.stop = threading.Event()  # set = no more requests
        self.why_stopped = "giro fermato"
        self._client = httpx.Client(
            timeout=httpx.Timeout(timeout, connect=60.0),
            limits=httpx.Limits(max_connections=max_workers, max_keepalive_connections=max_workers,
                                keepalive_expiry=300.0),
        )

    def fetch(self, symbol: str, start: datetime, end: datetime) -> pl.DataFrame:
        """Everything in memory, for short ranges; a day that fails raises.
        The history is downloaded by datalake.bronze.dukascopy_sync, which saves and resumes."""
        start_utc, end_utc = to_utc(start), to_utc(end)
        with ThreadPoolExecutor(max_workers=self.max_workers) as ex:
            days = trading_days(start_utc.date(), end_utc.date())
            parts = [df for df in ex.map(lambda d: self.fetch_day(symbol, d), days) if df is not None]
        if not parts:
            return empty_ohlcv_df()
        return (
            pl.concat(parts, how="diagonal")
            .unique(subset=["timestamp"])
            .filter(pl.col("timestamp").is_between(pl.lit(start_utc), pl.lit(end_utc)))
            .sort("timestamp")
        )

    def fetch_day(self, symbol: str, d: date, cache: Path | None = None) -> Optional[pl.DataFrame]:
        """One day, bid + ask. None = no data (404 or empty file on both sides). FetchError otherwise.
        With `cache`, every file downloaded is kept there until the caller has saved the day."""
        blobs = {side: self._side(symbol, d, side, cache) for side in ("BID", "ASK")}
        if not any(blobs.values()):
            return None
        if not all(blobs.values()):
            raise FetchError(f"c'è solo il lato {'BID' if blobs['BID'] else 'ASK'}")

        bid = _parse_candles(blobs["BID"], d, self.price_scale).rename({
            "open": "o_b", "high": "h_b", "low": "l_b", "close": "c_b", "volume": "v_b",
        })
        ask = _parse_candles(blobs["ASK"], d, self.price_scale).rename({
            "open": "o_a", "high": "h_a", "low": "l_a", "close": "c_a", "volume": "v_a",
        })
        df = bid.join(ask, on="timestamp", how="inner").select(
            pl.col("timestamp"),
            ((pl.col("o_b") + pl.col("o_a")) / 2).alias("open"),
            ((pl.col("h_b") + pl.col("h_a")) / 2).alias("high"),
            ((pl.col("l_b") + pl.col("l_a")) / 2).alias("low"),
            ((pl.col("c_b") + pl.col("c_a")) / 2).alias("close"),
            (pl.col("v_b") + pl.col("v_a")).alias("volume"),
            (pl.col("o_a") - pl.col("o_b")).alias("spread_open"),
            (pl.col("c_a") - pl.col("c_b")).alias("spread_close"),
        ).sort("timestamp")
        if df.is_empty():
            raise FetchError("BID e ASK senza minuti in comune")
        if self.price_range:
            lo, hi = self.price_range
            seen_lo, seen_hi = df["low"].min(), df["high"].max()
            if seen_lo < lo or seen_hi > hi:
                for side in blobs:
                    if cache:
                        (cache / f"{d}_{side}.bi5").unlink(missing_ok=True)
                raise FetchError(f"prezzi fuori scala ({seen_lo:g} - {seen_hi:g}, attesi {lo:g} - {hi:g})")
        return df

    def url(self, instrument: str, d: date, side: str) -> str:
        # Note: Dukascopy uses 0-indexed months in URL paths.
        return f"{self.base_url}/{instrument}/{d.year:04d}/{d.month - 1:02d}/{d.day:02d}/{side}_candles_min_1.bi5"

    def _side(self, symbol: str, d: date, side: str, cache: Path | None) -> bytes:
        kept = cache / f"{d}_{side}.bi5" if cache else None
        if kept and kept.exists():
            try:
                return _decompress(kept.read_bytes())
            except (lzma.LZMAError, ValueError):
                kept.unlink()
        raw, blob = self._get(self.url(symbol, d, side))
        if kept and raw:
            kept.parent.mkdir(parents=True, exist_ok=True)
            tmp = kept.with_suffix(".tmp")
            tmp.write_bytes(raw)
            tmp.replace(kept)
        return blob

    def _get(self, url: str) -> tuple[bytes, bytes]:
        """(compressed, decompressed); both empty on 404 or empty file."""
        why = ""
        for attempt in range(self.tries):
            self._wait_turn()
            wait = min(self.backoff * 2 ** attempt, self.max_wait)
            try:
                r = self._client.get(url)
                self.requests += 1
                if r.status_code == 404:
                    self._refusals = 0
                    return b"", b""
                if r.status_code == 200:
                    self._refusals = 0
                    return r.content, _decompress(r.content)
                why = f"HTTP {r.status_code}"
                if r.status_code in (403, 429, 503):
                    self._refused(why, _retry_after(r) or wait, slower=r.status_code == 429)
                if r.status_code not in _RETRY_STATUS:
                    break
            except (httpx.HTTPError, lzma.LZMAError, ValueError) as e:
                why = f"{type(e).__name__}: {e}"[:120]
            if attempt + 1 < self.tries:
                self._sleep(wait)
        raise FetchError(f"{why} ({url.rsplit('/', 1)[-1][:3]})")

    def _refused(self, why: str, wait: float, slower: bool) -> None:
        with self._lock:
            self._refusals += 1
            if self._refusals >= self.max_refusals:
                self.why_stopped = f"{why} per {self._refusals} volte di fila"
                self.stop.set()
                raise ServerRefuses(self.why_stopped)
            if slower:
                self.pause = min(self.pause * 2, 10.0)
            if time.monotonic() + wait > self._next:
                self._next = time.monotonic() + wait
                print(f"server: {why}, pausa di {wait:.0f} s", flush=True)

    def _wait_turn(self) -> None:
        while True:
            if self.stop.is_set():
                raise ServerRefuses(self.why_stopped)
            with self._lock:
                left = self._next - time.monotonic()
                if left <= 0:
                    self._next = time.monotonic() + self.pause
                    return
            self._sleep(left)

    def _sleep(self, seconds: float) -> None:
        if self.stop.wait(min(seconds, self.max_wait)):
            raise ServerRefuses(self.why_stopped)


def trading_days(start: date, end: date) -> list[date]:
    days = (start + timedelta(days=i) for i in range((end - start).days + 1))
    return [d for d in days if d.weekday() != 5]  # FX closed Saturdays


def _retry_after(r: httpx.Response) -> float | None:
    try:
        return max(float(r.headers["Retry-After"]), 0.0)
    except (KeyError, ValueError):
        return None


def _decompress(raw: bytes) -> bytes:
    if not raw:
        return b""
    blob = lzma.decompress(raw, format=lzma.FORMAT_AUTO)
    if len(blob) % _RECORD.size:
        raise ValueError(f"file rovinato: {len(blob)} byte")
    return blob


def _parse_candles(blob: bytes, day: date, price_scale: float) -> pl.DataFrame:
    n = len(blob) // _RECORD.size
    day_start_s = int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())

    ts, op, hi, lo, cl, vo = [], [], [], [], [], []
    for i in range(n):
        t, o, c, l, h, v = _RECORD.unpack_from(blob, i * _RECORD.size)
        if _DROP_ZERO_VOLUME and v == 0.0:
            continue
        ts.append(day_start_s + t)
        op.append(o / price_scale); hi.append(h / price_scale)
        lo.append(l / price_scale); cl.append(c / price_scale); vo.append(v)

    return pl.DataFrame({
        "timestamp": ts, "open": op, "high": hi, "low": lo, "close": cl, "volume": vo,
    }).with_columns(pl.from_epoch("timestamp", time_unit="s").dt.replace_time_zone("UTC"))
