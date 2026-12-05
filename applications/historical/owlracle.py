"""Owlracle: one ETH gas snapshot -> bronze/owlracle_eth_gas (the Raccolta button).

The free tier has no usable history (/history is paid and hangs), so a run saves
the current state only; the minute-by-minute series is built by applications/live/eth_data.py.

Run:
    poetry run python applications/historical/owlracle.py
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from dotenv import load_dotenv

import datalake.bronze.ingest as bronze
from datalake.bronze.connectors.owlracle_gas import OwlracleGasConnector
from datalake.raccolta import impostazioni

load_dotenv()

owl = OwlracleGasConnector(network=impostazioni("owlracle")["rete"])
snap = owl.snapshot()
if snap.is_empty():
    print("[owl] empty snapshot - nothing saved")
    sys.exit(0)
bronze.save(bronze.add_partition_columns(snap, symbol="ETH"), owl.TABLE_NAME)
print(f"[owl] saved {snap['timestamp'][0]}: {snap['price'][0]:.2f} gwei")
