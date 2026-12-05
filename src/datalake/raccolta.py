"""La raccolta dati di datalake, comandata dalla scheda Raccolta di Mario Desk.

Ogni lavoro e' una fila di passi (gli script di applications/historical/, lanciati come
sottoprocessi con lo stesso Python del servizio). Un lavoro alla volta: chi arriva mentre un
altro gira riceve "occupato". Lo stato (ultimo avvio, esito, durata, coda del log) sta in
DATA_ROOT/raccolta/stato.json, cosi' sopravvive ai riavvii del container.

Orari (Europe/Rome) per il pianificatore di servizio.py. Quelli di LAVORI sono i valori di partenza
(None = solo dal bottone); dalla scheda Raccolta si sceglie per ogni fonte se gira da sola, in che giorni
e a che ora, e la scelta sta in DATA_ROOT/raccolta/orari.json. Il pianificatore gira solo se
DATALAKE_SCHEDULER non e' "0": in locale e' spento (il Mac non e' sempre acceso), e tutto parte a mano.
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
ORARI = DATA_ROOT / "raccolta" / "orari.json"       # le scelte della pagina, separate dallo stato dei giri
MC_DIR = DATA_ROOT / "multicharts"
RIGHE_LOG = 400
FERIALI = (0, 1, 2, 3, 4)
ORA_DI_PARTENZA = (FERIALI, 8, 0)    # l'orario proposto a chi parte senza: resta spento finche' non lo accendi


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
    # Fonti senza orario (solo dal bottone): crypto, macro e grano, fuori dal book prop.
    Lavoro("fred", "FRED (tassi USA)",
           "Treasury 10 e 2 anni, spread 10-2, Fed funds, inflazione attesa 10 anni",
           _s("fred.py"), chiavi=("FRED_API_KEY",)),
    Lavoro("dukascopy", "Dukascopy (FX, oro, indici)",
           "minuti bid/ask di EURUSD, GBPUSD, XAUUSD, SPX500, WTI; poi silver macro_ohlcv",
           _s("dukascopy.py", "macro_silver.py")),
    Lavoro("capital", "Capital.com (CFD)",
           "minuti dei CFD Capital.com degli stessi strumenti più il grano; poi silver macro_ohlcv",
           _s("capital.py", "macro_silver.py"), chiavi=("CAPITAL_API_KEY", "CAPITAL_LOGIN", "CAPITAL_PASSWORD")),
    Lavoro("binance", "Binance spot",
           "candele a 1 minuto spot: zip mensili storici, poi REST fino all'ultimo minuto chiuso",
           _s("binance.py")),
    Lavoro("binance_um", "Binance perpetual",
           "BTCUSDT perpetual: candele a 1 minuto e funding",
           _s("binance_um.py")),
    Lavoro("hyperliquid", "Hyperliquid",
           "perpetual dex principale e HIP-3: barre giornaliere e orarie, funding orario; poi silver",
           _s("hyperliquid.py", "hyperliquid_silver.py")),
    Lavoro("hyperliquid_market", "Hyperliquid mercato",
           "i campioni orari di open interest, prezzi e funding registrati dal bridge Hyperliquid",
           _s("hyperliquid_market.py"), chiavi=("DESK_URL", "DESK_PASSWORD")),
    Lavoro("dune", "Dune (gas ETH)",
           "la query salvata 7445139 su dune.com: gas di Ethereum, OHLC orario",
           _s("dune.py"), chiavi=("DUNE_API_KEY",)),
    Lavoro("owlracle", "Owlracle (gas ETH)",
           "una foto del gas di Ethereum adesso (la serie al minuto la fa il live eth_data.py)",
           _s("owlracle.py"), chiavi=("OWL_API_KEY",)),
    Lavoro("weather", "Meteo del grano",
           "Open-Meteo: temperatura, pioggia e vento giornalieri sui 10 stati del grano USA",
           _s("weather.py")),
    Lavoro("nass", "Grano seminato (USDA)",
           "USDA NASS: acri di grano invernale seminati per stato, ogni anno",
           _s("nass.py"), chiavi=("NASS_API_KEY",)),
    Lavoro("wheat_ndvi", "Grano dal satellite",
           "Sentinel-2 NDVI sui campi di grano (mappa CDL), rese per contea e avanzamento dei raccolti NASS. Lento",
           _s("wheat_ndvi.py"), chiavi=("NASS_API_KEY",)),
    Lavoro("maintain", "Manutenzione",
           "compatta e pulisce le tabelle Delta", [["-m", "datalake.maintenance"]], ((6,), 3, 15)),
]
PER_ID = {lav.id: lav for lav in LAVORI}

_lock = threading.Lock()
_lock_orari = threading.Lock()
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


def pianificatore_acceso() -> bool:
    return os.getenv("DATALAKE_SCHEDULER", "1") != "0"


def _leggi_orari() -> dict:
    try:
        return json.loads(ORARI.read_text())
    except (OSError, ValueError):
        return {}


def orario(lav: Lavoro, salvati: dict | None = None) -> dict:
    """L'orario in vigore di un lavoro: quello scelto dalla pagina, altrimenti quello di LAVORI.
    {automatico, giorni (0=lun), ora "HH:MM", modificato (ISO, solo se scelto dalla pagina)}."""
    s = (_leggi_orari() if salvati is None else salvati).get(lav.id)
    if s:
        return {"automatico": bool(s["automatico"]), "giorni": list(s["giorni"]), "ora": s["ora"],
                "modificato": s.get("modificato")}
    g, h, m = lav.orario or ORA_DI_PARTENZA
    return {"automatico": lav.orario is not None, "giorni": list(g), "ora": f"{h:02d}:{m:02d}", "modificato": None}


def imposta_orario(id_: str, automatico: bool, giorni: list[int], ora: str) -> dict:
    """Salva la scelta della pagina. ValueError se non va bene."""
    lav = PER_ID.get(id_)
    if lav is None:
        raise KeyError(id_)
    try:
        h, m = (int(x) for x in ora.split(":"))
        ok = len(ora) == 5 and 0 <= h <= 23 and 0 <= m <= 59
    except ValueError:
        ok = False
    if not ok:
        raise ValueError(f"ora {ora!r}: serve HH:MM")
    giorni = sorted(set(giorni))
    if not giorni or any(not isinstance(d, int) or not 0 <= d <= 6 for d in giorni):
        raise ValueError("giorni: almeno uno, da 0 (lun) a 6 (dom)")
    with _lock_orari:
        tutti = _leggi_orari()
        tutti[id_] = {"automatico": bool(automatico), "giorni": giorni, "ora": ora,
                      "modificato": datetime.now(ROMA).isoformat(timespec="seconds")}
        ORARI.parent.mkdir(parents=True, exist_ok=True)
        tmp = ORARI.with_suffix(".tmp")
        tmp.write_text(json.dumps(tutti, indent=1))
        tmp.replace(ORARI)
    return orario(lav, tutti)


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
    salvati = _leggi_orari()
    with _lock:
        corrente = dict(_in_corso) if _in_corso else None
    lavori = []
    for lav in LAVORI:
        s = stato.get(lav.id, {})
        lavori.append({
            "id": lav.id, "nome": lav.nome, "descrizione": lav.descrizione, "modi": list(lav.modi),
            "orario": orario(lav, salvati),
            "chiavi_mancanti": mancanti(lav),
            "in_corso": bool(corrente and corrente["id"] == lav.id),
            "ultimo": s or None,
        })
    return {"lavori": lavori, "in_corso": corrente and {k: corrente[k] for k in ("id", "avviato")},
            "pianificatore": pianificatore_acceso(), "multicharts": file_multicharts()}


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
    """I lavori automatici il cui orario di oggi e' passato e che oggi non sono ancora partiti.
    Un orario scelto oggi dopo l'ora di oggi vale da domani: accendere alle 10 una fonte delle 8
    non la fa partire subito."""
    oggi = adesso.date().isoformat()
    salvati = _leggi_orari()
    out = []
    for lav in LAVORI:
        o = orario(lav, salvati)
        if not o["automatico"] or adesso.weekday() not in o["giorni"] or fatti.get(lav.id) == oggi:
            continue
        h, m = (int(x) for x in o["ora"].split(":"))
        quando = adesso.replace(hour=h, minute=m, second=0, microsecond=0)
        if adesso < quando:
            continue
        if o["modificato"] and datetime.fromisoformat(o["modificato"]) > quando:
            continue
        out.append(lav.id)
    return out
