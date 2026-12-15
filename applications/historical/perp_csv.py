"""I perpetual di Binance per il motore del Lab: <SIMBOLO>_1min.csv nel formato degli export di MultiCharts.

  silver/binance_um_ohlcv/symbol=<SIMBOLO>  ->  multicharts/<SIMBOLO>_1min.csv

Colonne date,time,open,high,low,close,volume come ExportBars: ora di Chicago (America/Chicago, con l'ora legale),
`time` = ora di CHIUSURA del minuto (HHMM), quindi la candela Binance delle 14:30 UTC (open time) diventa il minuto
che chiude alle 14:31 UTC. Volume in unità del sottostante (BTC), decimale. Niente uptick/downtick: Binance non li
dà. 24 ore su 7: i buchi sono solo i fermi della borsa. Il file si riscrive intero a ogni giro (dopo binance_um).
Il Lab lo prende dalla cartella multicharts come le serie in più (raccolta.SERIE_EXTRA), non è un export di MC.

Run:
    .venv/bin/python applications/historical/perp_csv.py [SIMBOLO ...]
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import pandas as pd

import symbols as S
from datalake.config import DATA_ROOT, SILVER_ROOT

DAL = pd.Timestamp("2020-01-01", tz="UTC")


def scrivi(simbolo: str) -> Path:
    src = SILVER_ROOT / "binance_um_ohlcv" / f"symbol={simbolo}"
    df = pd.read_parquet(src, columns=["timestamp", "open", "high", "low", "close", "volume"])
    df = df[df["timestamp"] >= DAL].drop_duplicates("timestamp", keep="last").sort_values("timestamp")
    chiusura = (df["timestamp"] + pd.Timedelta(minutes=1)).dt.tz_convert("America/Chicago")
    out = pd.DataFrame({
        "date": chiusura.dt.strftime("%Y%m%d"), "time": chiusura.dt.strftime("%H%M"),
        "open": df["open"].map("{:.2f}".format), "high": df["high"].map("{:.2f}".format),
        "low": df["low"].map("{:.2f}".format), "close": df["close"].map("{:.2f}".format),
        "volume": df["volume"].map("{:.3f}".format),
    })
    dest = DATA_ROOT / "multicharts" / f"{simbolo}_1min.csv"
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".csv.tmp")
    out.to_csv(tmp, index=False)
    tmp.replace(dest)                         # il Lab non legge mai un file a metà
    print(f"{simbolo}: {len(out):,} minuti, {out['date'].iloc[0]} -> {out['date'].iloc[-1]} {out['time'].iloc[-1]}"
          f" in {dest}")
    return dest


if __name__ == "__main__":
    for s in sys.argv[1:] or S.UM_PERPS:
        scrivi(s)
