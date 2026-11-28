"""One page for the whole lab: a server, a set of tabs.

    Dati            datalake's tables and charts (its own React app, fe/web)
    COT, Equity     datalake's desks, Flask apps mounted under /cot and /equity

Everything that was a portal of its own is a tab here: the React shell asks
/api/apps which tabs exist and keeps each one mounted once opened.

This server binds 127.0.0.1 only.

Run from datalake's environment (it has the dashboard's dependencies):
    cd datalake && poetry run python fe/server.py   (oppure ./start_frontends.sh)
"""
from __future__ import annotations

import sys
from pathlib import Path

from fastapi.staticfiles import StaticFiles

FE = Path(__file__).resolve().parent
WEB_DIST = FE / "web" / "dist"

# datalake's API (/api/...) with COT and Equity already mounted as tabs
from datalake.dashboard.server import app  # noqa: E402


# ── The shell, last: it catches every path nobody else claimed ─────────────────
if WEB_DIST.exists():
    app.mount("/", StaticFiles(directory=str(WEB_DIST), html=True), name="shell")


def main(port: int = 8000) -> None:
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 8000)
