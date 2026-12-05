"""End of video 3.1 — historical bootstrap modified to populate silver.

Two lines added vs v0.2.2 (one after each bronze.ingest):
    silver.ingest(df, TABLE)

Now both bronze AND silver are populated by the bootstrap. Re-running
is still safe — both layers merge on (symbol, timestamp).
"""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import datalake.bronze.ingest as bronze
import datalake.silver.ingest as silver

from datalake.bronze.connectors.binance_spot_bulk import BinanceSpotOHLCVBulkConnector
from datalake.bronze.connectors.binance_spot_rest import BinanceSpotOHLCVRestConnector
from datalake.raccolta import data_utc, impostazioni


CFG = impostazioni("binance")           # dalla scheda Raccolta (valori di partenza: symbols.TOP10)
BULK_START = data_utc(CFG["inizio"])
TABLE = BinanceSpotOHLCVBulkConnector.TABLE_NAME

bulk = BinanceSpotOHLCVBulkConnector(timeframe="1m")
rest = BinanceSpotOHLCVRestConnector(timeframe="1m")


def _ingest(symbol: str) -> None:
    now = datetime.now(timezone.utc)
    bulk_end = datetime(now.year, now.month, 1, tzinfo=timezone.utc) - timedelta(microseconds=1)
    rest_start = datetime(now.year, now.month, 1, tzinfo=timezone.utc)

    print(f"[{symbol}] bulk {BULK_START.date()} → {bulk_end.date()}")
    df = bronze.ingest(bulk, symbol=symbol, start=BULK_START, end=bulk_end)
    silver.ingest(df, TABLE, align_1m=True)
    print(f"[{symbol}]   bulk → {len(df):,} rows")

    # Binance includes the candle still open when `end` falls inside it; stop
    # before the current minute so silver (insert-only) never stores half a bar.
    rest_end = now.replace(second=0, microsecond=0) - timedelta(milliseconds=1)
    print(f"[{symbol}] REST {rest_start.date()} → {rest_end:%H:%M}")
    df = bronze.ingest(rest, symbol=symbol, start=rest_start, end=rest_end)
    silver.ingest(df, TABLE, align_1m=True)
    print(f"[{symbol}]   REST → {len(df):,} rows")


for s in CFG["simboli"]:
    try:
        _ingest(s)
    except Exception as e:
        print(f"[{s}] ERROR: {e}")
print("\nDone.")