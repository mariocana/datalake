"""datalake come servizio (Railway): l'API del dashboard, i desk COT ed Equity e la raccolta.

    python -m datalake.servizio            # PORT (default 8000), dati in DATALAKE_DATA_ROOT

Su Railway non ha un dominio pubblico: lo raggiunge solo mario-desk, sulla rete privata
(datalake.railway.internal), che mette la password davanti a tutto. Per questo ascolta su
"::" (IPv6 e IPv4 insieme) e non ha una password sua.

La raccolta (src/datalake/raccolta.py) si comanda dalla scheda Raccolta di Mario Desk:
    GET  /api/raccolta                  fonti per gruppo, orari, impostazioni, chiavi, ultimo esito, file MultiCharts
    POST /api/raccolta/<id>?modo=...    fa partire un lavoro (uno alla volta)
    PUT  /api/raccolta/<id>/orario      {automatico, giorni, ora}: se e quando parte da solo
    PUT  /api/raccolta/<id>/impostazioni {valori: {campo: valore}}: strumenti, date... della fonte
    GET  /api/raccolta/<id>/log         il log, anche mentre gira
    PUT  /api/raccolta/multicharts/file/<nome>.csv   carica un CSV del VPS in DATA_ROOT/multicharts/
    GET  /api/raccolta/multicharts/file/<nome>.csv   lo stesso CSV, per il motore del Lab (backtest-engine);
                                                     HEAD per dimensione, data ed ETag senza scaricarlo
Con BRIDGE_URL e BRIDGE_TOKEN un altro thread prende i CSV di MultiCharts dal bridge su Railway (datalake/bridge.py)
e fa partire il lavoro "multicharts" quando arrivano.
E un pianificatore in un thread fa partire da solo quelli automatici, al loro orario. DATALAKE_SCHEDULER=0
spegne il pianificatore: in locale e' sempre spento (il Mac non e' sempre acceso), e tutto parte dal bottone. VIX, GEX e DIX non sono più qui: li scarica cboe-gex (contesto.py).
"""
from __future__ import annotations

import os
import socket
import threading
import time
from datetime import datetime

from fastapi import HTTPException, Request
from fastapi.responses import FileResponse
from pydantic import BaseModel

from datalake import bridge, raccolta
from datalake.config import DATA_ROOT
from datalake.dashboard.server import app

@app.get("/health")
def health():
    return {"ok": True}


@app.get("/api/raccolta")
def raccolta_elenco():
    return raccolta.elenco()


@app.post("/api/raccolta/{id_}")
def raccolta_avvia(id_: str, modo: str = ""):
    motivo = raccolta.avvia(id_, modo)
    if motivo:
        raise HTTPException(409, motivo)
    return {"avviato": id_}


class Orario(BaseModel):
    automatico: bool
    giorni: list[int]
    ora: str


@app.put("/api/raccolta/{id_}/orario")
def raccolta_orario(id_: str, o: Orario):
    try:
        return raccolta.imposta_orario(id_, o.automatico, o.giorni, o.ora)
    except KeyError:
        raise HTTPException(404, "lavoro sconosciuto")
    except ValueError as e:
        raise HTTPException(400, str(e))


class Impostazioni(BaseModel):
    valori: dict


@app.put("/api/raccolta/{id_}/impostazioni")
def raccolta_impostazioni(id_: str, i: Impostazioni):
    try:
        return raccolta.imposta_impostazioni(id_, i.valori)
    except KeyError:
        raise HTTPException(404, "lavoro sconosciuto")
    except ValueError as e:
        raise HTTPException(400, str(e))


@app.get("/api/raccolta/{id_}/log")
def raccolta_log(id_: str):
    return raccolta.log(id_)


@app.put("/api/raccolta/multicharts/file/{nome}")
async def raccolta_carica(nome: str, request: Request):
    if not raccolta.nome_ammesso(nome):
        raise HTTPException(400, f"{nome}: nome non previsto (vedi applications/symbols.py, MC_FILES)")
    raccolta.MC_DIR.mkdir(parents=True, exist_ok=True)
    tmp = raccolta.MC_DIR / f".{nome}.parziale"
    n = 0
    with open(tmp, "wb") as f:
        async for pezzo in request.stream():
            f.write(pezzo)
            n += len(pezzo)
    if n == 0:
        tmp.unlink(missing_ok=True)
        raise HTTPException(400, "file vuoto")
    tmp.replace(raccolta.MC_DIR / nome)
    return {"nome": nome, "mb": round(n / 1e6, 1)}


@app.api_route("/api/raccolta/multicharts/file/{nome}", methods=["GET", "HEAD"])
def raccolta_scarica(nome: str):
    """Il CSV così come l'ha caricato il VPS. Il Lab lo tiene in cache e lo riscarica quando cambia l'ETag."""
    if not raccolta.nome_ammesso(nome):
        raise HTTPException(400, f"{nome}: nome non previsto (vedi applications/symbols.py, MC_FILES)")
    p = raccolta.MC_DIR / nome
    if not p.is_file():
        raise HTTPException(404, f"{nome}: non ancora caricato")
    return FileResponse(p, media_type="text/csv", filename=nome)


def pianificatore() -> None:
    adesso = datetime.now(raccolta.ROMA)
    # i lavori gia' passati oggi non ripartono a ogni riavvio del container...
    fatti = {lav: adesso.date().isoformat() for lav in raccolta.da_fare(adesso, {})}
    while True:
        adesso = datetime.now(raccolta.ROMA)
        for id_ in raccolta.da_fare(adesso, fatti):
            # se sta girando un lavoro lanciato dalla pagina, si riprova al giro dopo
            if raccolta.avvia(id_, origine="orario", attendi=True) is None:
                fatti[id_] = adesso.date().isoformat()
        time.sleep(60)


def main() -> None:
    import uvicorn
    porta = int(os.getenv("PORT", "8000"))
    host = os.getenv("HOST") or ("::" if os.getenv("RAILWAY_SERVICE_ID") else "127.0.0.1")
    DATA_ROOT.mkdir(parents=True, exist_ok=True)
    if os.getenv("DATALAKE_SCHEDULER", "1") != "0":
        threading.Thread(target=pianificatore, daemon=True).start()
    if bridge.configurato():                 # le barre di MultiCharts dal bridge su Railway (datalake/bridge.py)
        threading.Thread(target=bridge.ciclo, name="bridge", daemon=True).start()
        print(f"bridge: {os.environ['BRIDGE_URL']}, ogni {os.getenv('BRIDGE_OGNI_S', '600')} s", flush=True)
    print(f"datalake su [{host}]:{porta}, dati in {DATA_ROOT}", flush=True)
    if host != "::":
        uvicorn.run(app, host=host, port=porta, log_level="warning")
        return
    # uvicorn da solo su "::" ascolta solo IPv6: il socket doppio (IPv6 + IPv4) lo apriamo noi
    sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
    sock.bind(("::", porta))
    uvicorn.Server(uvicorn.Config(app, log_level="warning")).run(sockets=[sock])


if __name__ == "__main__":
    main()
