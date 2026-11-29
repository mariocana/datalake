"""La raccolta dati di datalake, comandata dalla scheda Raccolta di Mario Desk.

Ogni lavoro e' una fila di passi (gli script di applications/historical/, lanciati come
sottoprocessi con lo stesso Python del servizio). Un lavoro alla volta: chi arriva mentre un
altro gira riceve "occupato". Lo stato (ultimo avvio, esito, durata, coda del log) sta in
DATA_ROOT/raccolta/stato.json, cosi' sopravvive ai riavvii del container.

Orari (Europe/Rome) per il pianificatore di servizio.py; None = solo dal bottone.
Le chiavi (SEC_USER_AGENT...) si mettono nelle Variables del servizio su Railway:
la pagina dice quali mancano.

Le barre MultiCharts si caricano dalla pagina (file CSV del VPS, nomi in symbols.MC_FILES),
finiscono in DATA_ROOT/multicharts/ e il lavoro "multicharts" le porta in bronze/silver/gold.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from datalake.config import DATA_ROOT

PROGETTO = Path(__file__).resolve().parents[2]
STORICO = PROGETTO / "applications" / "historical"
ROMA = ZoneInfo("Europe/Rome")
STATO = DATA_ROOT / "raccolta" / "stato.json"
MC_DIR = DATA_ROOT / "multicharts"
RIGHE_LOG = 400
FERIALI = (0, 1, 2, 3, 4)


@dataclass(frozen=True)
class Lavoro:
    id: str
    nome: str
    descrizione: str
    passi: list[list[str]]
    orario: tuple[tuple[int, ...], int, int] | None = None     # (giorni 0=lun, ora, minuto)
    chiavi: tuple[str, ...] = ()                               # variabili d'ambiente obbligatorie
    modi: tuple[str, ...] = ()                                 # argomenti extra scelti dalla pagina


def _s(*nomi: str) -> list[list[str]]:
    return [[str(STORICO / n)] for n in nomi]


LAVORI: list[Lavoro] = [
    Lavoro("daily", "Volatilità e GEX",
           "VIX, VIX9D, VIX1D, VIX3M, VXN dal CBOE; GEX e DIX SqueezeMetrics; NDX cash da Nasdaq",
           _s("cboe_vix.py", "squeezemetrics.py", "nasdaq_index.py"), (FERIALI, 7, 30)),
    Lavoro("earnings", "Trimestrali",
           "calendario Nasdaq, sorprese EPS, prezzi delle azioni, earnings screener",
           _s("earnings.py"), (FERIALI, 7, 45)),
    Lavoro("insiders", "Insider (Form 4)",
           "Form 4 SEC dei giorni mancanti, acquisti e vendite insider",
           _s("insiders.py"), (FERIALI, 8, 0), ("SEC_USER_AGENT",)),
    Lavoro("13f", "Superinvestitori (13F)",
           "13F-HR SEC dei superinvestitori, ticker OpenFIGI, classifiche trimestrali",
           _s("superinvestors.py"), ((6,), 6, 0), ("SEC_USER_AGENT",)),
    Lavoro("cot", "COT",
           "posizioni CFTC (uscita il venerdì) e posizionamento settimanale",
           _s("cftc_cot.py", "cot_positioning.py"), ((5,), 9, 0)),
    Lavoro("multicharts", "Barre MultiCharts",
           "i CSV caricati qui sotto -> bronze/silver, poi gold OHLCV e roll ES/NQ. "
           "«completo» rilegge tutto il CSV, «sostituisci» dopo una nuova esportazione dello storico",
           _s("multicharts.py", "ohlcv_gold.py", "multicharts_rolls.py"),
           modi=("", "--full", "--replace")),
    Lavoro("maintain", "Manutenzione",
           "compatta e pulisce le tabelle Delta", [["-m", "datalake.maintenance"]], ((6,), 3, 15)),
]
PER_ID = {lav.id: lav for lav in LAVORI}

_lock = threading.Lock()
_in_corso: dict = {}                 # {"id", "avviato", "log": deque} del lavoro che gira


def _leggi() -> dict:
    try:
        return json.loads(STATO.read_text())
    except (OSError, ValueError):
        return {}


def _scrivi(stato: dict) -> None:
    STATO.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATO.with_suffix(".tmp")
    tmp.write_text(json.dumps(stato, indent=1))
    tmp.replace(STATO)


def mancanti(lav: Lavoro) -> list[str]:
    return [k for k in lav.chiavi if not os.getenv(k)]


def file_multicharts() -> list[dict]:
    sys.path.insert(0, str(PROGETTO / "applications"))
    from symbols import MC_FILES
    out = []
    for f in MC_FILES:
        p = MC_DIR / f"{f.file}.csv"
        st = p.stat() if p.exists() else None
        out.append({"nome": f"{f.file}.csv", "simbolo": f.symbol, "recente": f.recent,
                    "mb": round(st.st_size / 1e6, 1) if st else None,
                    "caricato": datetime.fromtimestamp(st.st_mtime, ROMA).isoformat(timespec="minutes") if st else None})
    return out


def elenco() -> dict:
    stato = _leggi()
    with _lock:
        corrente = dict(_in_corso) if _in_corso else None
    lavori = []
    for lav in LAVORI:
        s = stato.get(lav.id, {})
        lavori.append({
            "id": lav.id, "nome": lav.nome, "descrizione": lav.descrizione, "modi": list(lav.modi),
            "orario": None if lav.orario is None else
            {"giorni": list(lav.orario[0]), "ora": f"{lav.orario[1]:02d}:{lav.orario[2]:02d}"},
            "chiavi_mancanti": mancanti(lav),
            "in_corso": bool(corrente and corrente["id"] == lav.id),
            "ultimo": s or None,
        })
    return {"lavori": lavori, "in_corso": corrente and {k: corrente[k] for k in ("id", "avviato")},
            "multicharts": file_multicharts()}


def log(id_: str) -> dict:
    with _lock:
        if _in_corso and _in_corso["id"] == id_:
            return {"in_corso": True, "righe": list(_in_corso["log"])}
    return {"in_corso": False, "righe": _leggi().get(id_, {}).get("log", [])}


def _esegui(lav: Lavoro, modo: str, origine: str) -> None:
    inizio = time.time()
    righe = _in_corso["log"]
    esito = "ok"
    try:
        for passo in lav.passi:
            args = [*passo, modo] if modo and passo is lav.passi[0] else passo
            righe.append(f"$ {' '.join(Path(a).name if a.endswith('.py') else a for a in args)}")
            p = subprocess.Popen([sys.executable, "-u", *args], cwd=PROGETTO, stdout=subprocess.PIPE,
                                 stderr=subprocess.STDOUT, text=True)
            for riga in p.stdout:
                righe.append(riga.rstrip())
                print(f"[{lav.id}] {riga.rstrip()}", flush=True)
            if p.wait() != 0:
                righe.append(f"uscito con {p.returncode}: i passi dopo non partono")
                esito = "errore"
                break
    except Exception as err:                  # python mancante, disco pieno...
        righe.append(f"errore: {err}")
        esito = "errore"
    stato = _leggi()
    stato[lav.id] = {"avviato": datetime.fromtimestamp(inizio, ROMA).isoformat(timespec="seconds"),
                     "secondi": round(time.time() - inizio), "esito": esito, "origine": origine,
                     "modo": modo, "log": list(righe)[-RIGHE_LOG:]}
    _scrivi(stato)
    with _lock:
        _in_corso.clear()


def avvia(id_: str, modo: str = "", origine: str = "pagina", attendi: bool = False) -> str | None:
    """Fa partire un lavoro. Restituisce None se e' partito, altrimenti il motivo per cui no."""
    lav = PER_ID.get(id_)
    if lav is None:
        return "lavoro sconosciuto"
    if modo and modo not in lav.modi:
        return "modo non ammesso"
    if mancanti(lav):
        return "mancano le variabili " + ", ".join(mancanti(lav)) + " (Railway → datalake → Variables)"
    with _lock:
        if _in_corso:
            return f"sta già girando «{PER_ID[_in_corso['id']].nome}»"
        _in_corso.update(id=lav.id, avviato=datetime.now(ROMA).isoformat(timespec="seconds"),
                         log=deque(maxlen=RIGHE_LOG))
    t = threading.Thread(target=_esegui, args=(lav, modo, origine), daemon=True)
    t.start()
    if attendi:
        t.join()
    return None


def nome_ammesso(nome: str) -> bool:
    return nome in {f["nome"] for f in file_multicharts()}


def da_fare(adesso: datetime, fatti: dict[str, str]) -> list[str]:
    """I lavori pianificati il cui orario di oggi e' passato e che oggi non sono ancora partiti."""
    oggi = adesso.date().isoformat()
    return [lav.id for lav in LAVORI if lav.orario and adesso.weekday() in lav.orario[0]
            and (adesso.hour, adesso.minute) >= lav.orario[1:] and fatti.get(lav.id) != oggi]
