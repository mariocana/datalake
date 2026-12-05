"""End of v0.6.4 - Dune historical bootstrap (ETH gas hourly OHLC).

Run:
    poetry run python applications/historical/dune.py
"""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from datalake.silver.ohlcv import clean_ohlcv

sys.path.insert(0, str(Path(__file__).parent.parent))

import datalake.bronze.ingest as bronze
from datalake.silver import merge

from datalake.bronze.connectors.dune import DuneQueryConnector
from dotenv import load_dotenv

from datalake.raccolta import data_utc, impostazioni

load_dotenv()

# Replace with your own Dune query_id (saved on dune.com).
# The query should select hourly OHLC of gas with columns
# {time, open_gwei, high_gwei, low_gwei, close_gwei}.
CFG = impostazioni("dune")              # dalla scheda Raccolta
QUERY_ID = CFG["query_id"]
TABLE = "dune_eth_gas"
SYMBOL = "ETH"

connector = DuneQueryConnector(
    query_id=QUERY_ID,
    table_name=TABLE,
    timestamp_col="timestamp_1h",
    rename={
        "open_gwei":  "open",
        "high_gwei":  "high",
        "low_gwei":   "low",
        "close_gwei": "close",
    },
)

start = data_utc(CFG["inizio"])
now = datetime.now(timezone.utc)

if start >= now:
    print(f"[{SYMBOL}] up to date")
else:
    df = connector.fetch(symbol=SYMBOL, start=start, end=now)
    if not df.is_empty():
        df = bronze.add_partition_columns(df, symbol=SYMBOL)
        bronze.save(df, TABLE)
        merge.save_eth_gas((clean_ohlcv(df)))
        print(f"[{SYMBOL}] {len(df):,} rows ingested")












