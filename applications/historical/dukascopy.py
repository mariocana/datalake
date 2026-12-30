"""End of v0.5.3 - Dukascopy historical bootstrap.

Writes bronze/dukascopy_ohlcv only. Saves month by month and resumes: every run downloads the days
still missing between the start date and yesterday (datalake/bronze/dukascopy_sync.py). Skips
instruments without a Dukascopy code (e.g. WHEAT, lives on Capital only).

Exit code: 0 complete, 3 some days are still missing, 1 nothing could be downloaded.

Usage:
    poetry run python applications/historical/dukascopy.py
"""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from datalake.bronze.dukascopy_sync import sincronizza
from datalake.raccolta import data_utc, impostazioni
from symbols import MACRO_INSTRUMENTS

CFG = impostazioni("dukascopy")         # dalla scheda Raccolta

end = (datetime.now(timezone.utc) - timedelta(days=1)).date()
instruments = [m for m in MACRO_INSTRUMENTS if m.symbol in CFG["strumenti"] and m.duka]
sys.exit(sincronizza(instruments, data_utc(CFG["inizio"]).date(), end))
