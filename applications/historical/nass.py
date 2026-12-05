"""End of v0.6.3 - USDA NASS bootstrap (winter wheat planted acreage).
"""
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import datalake.bronze.ingest as bronze
import datalake.silver.ingest as silver
from datalake.bronze.connectors.usda_nass import USDANassConnector
from datalake.raccolta import impostazioni

COMMODITY = "WHEAT"
CLASS = "WINTER"
TABLE = USDANassConnector.TABLE_NAME

CFG = impostazioni("nass")              # dalla scheda Raccolta (valori di partenza: symbols.WHEAT_STATES)
STATES = CFG["stati"]
YEAR_START, YEAR_END = CFG["anno_inizio"], datetime.now().year

connector = USDANassConnector()

df = connector.fetch_planted(
    commodity=COMMODITY,
    class_desc=CLASS,
    states=STATES,
    year_start=YEAR_START,
    year_end=YEAR_END,
)

if df.is_empty():
    print("No NASS data returned")
else:
    symbol = f"{COMMODITY}_{CLASS}"
    df = bronze.add_partition_columns(df, symbol=symbol)
    bronze.save(df, TABLE)
    silver.save(df, TABLE)
    print(f"[{symbol}] {len(df):,} rows ingested ({len(STATES)} states, {YEAR_START}-{YEAR_END})")
