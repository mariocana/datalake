"""Build silver/cftc_cot + gold/cot_positioning/1w from bronze/cftc_cot.

Run AFTER the bronze ingester:

    historical/cftc_cot.py         -> bronze/cftc_cot
    historical/cot_positioning.py  -> silver/cftc_cot + gold/cot_positioning/1w (this script)

Weekly data is tiny (~2,000 rows per contract since 1986), so each run
rebuilds both tables from the full bronze history in one overwrite each:
rolling z-scores always see a complete window and re-running is safe.

Usage:
    .venv/bin/python applications/historical/cot_positioning.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import polars as pl
from deltalake import DeltaTable

import datalake.gold.cot as gold_cot
import datalake.silver.cot as silver_cot
from datalake.cot_settimanale import settimane_doppie, tiene
from datalake.bronze.connectors.cftc_cot import CFTCCOTConnector
from datalake.config import BRONZE_ROOT
from symbols import COT_INSTRUMENTS

BRONZE_PATH = str(BRONZE_ROOT / CFTCCOTConnector.TABLE_NAME)
if not DeltaTable.is_deltatable(BRONZE_PATH):
    sys.exit("bronze/cftc_cot missing - run historical/cftc_cot.py first")

meta = pl.DataFrame(
    {
        "symbol":   [i.symbol for i in COT_INSTRUMENTS],
        "category": [i.category for i in COT_INSTRUMENTS],
    }
)

bronze = pl.from_arrow(DeltaTable(BRONZE_PATH).to_pyarrow_table())
silver = silver_cot.rebuild(bronze)
# il gold è settimanale: variazioni, z-score e percentili contano le righe, quindi i rapporti fuori serie si tolgono
# prima (bronze e silver li tengono). L'ora di caricamento CFTC resta lì: non è un dato di posizionamento.
settimanali = silver.filter(pl.col("report_date").map_elements(tiene, return_dtype=pl.Boolean))
gold = gold_cot.positioning(settimanali.drop("cftc_created_at", strict=False)).join(meta, on="symbol", how="left")
gold_cot.save(gold)
for avviso in settimane_doppie(settimanali["report_date"].unique().to_list()):
    print(avviso)

last = gold.group_by("symbol").agg(pl.all().sort_by("timestamp").last())
by_symbol = {r["symbol"]: r for r in last.iter_rows(named=True)}
weeks = dict(gold.group_by("symbol").len().iter_rows())
for inst in COT_INSTRUMENTS:
    r = by_symbol.get(inst.symbol)
    if r is None:
        print(f"[{inst.symbol}] no bronze rows")
        continue
    z26 = "n/a" if r["z26"] is None else f"{r['z26']:+.2f}"
    print(f"[{inst.symbol}] {weeks[inst.symbol]:,} weeks, {r['report_date']} net {r['nc_net']:+,} z26 {z26}")
