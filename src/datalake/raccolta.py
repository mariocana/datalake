"""La raccolta dati di datalake, comandata dalla scheda Raccolta di Mario Desk.

Ogni lavoro e' una fila di passi (gli script di applications/historical/, lanciati come
sottoprocessi con lo stesso Python del servizio). Un lavoro alla volta: chi arriva mentre un
altro gira riceve "occupato". Lo stato (ultimo avvio, esito, durata, coda del log) sta in
DATA_ROOT/raccolta/stato.json, cosi' sopravvive ai riavvii del container.

Orari (Europe/Rome) per il pianificatore di servizio.py. Quelli di LAVORI sono i valori di partenza
(None = solo dal bottone); dalla scheda Raccolta si sceglie per ogni fonte se gira da sola, in che giorni
e a che ora, e la scelta sta in DATA_ROOT/raccolta/orari.json. Il pianificatore gira solo se
DATALAKE_SCHEDULER non e' "0": in locale e' spento (il Mac non e' sempre acceso), e tutto parte a mano.
Le chiavi (SEC_USER_AGENT...) arrivano dall'ambiente del servizio: nel compose locale
(mario-desk/locale) dal suo .env, elencate in docker-compose.yml.
la pagina dice quali mancano, non le mostra e non le salva.

Ogni fonte ha il suo gruppo e le sue impostazioni (Lavoro.campi: strumenti, date di partenza...),
con i valori di partenza presi da applications/symbols.py. La scheda le cambia; quelle cambiate stanno
in DATA_ROOT/raccolta/impostazioni.json e gli script le leggono all'avvio con impostazioni("<id>").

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
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from datalake.config import DATA_ROOT

PROGETTO = Path(__file__).resolve().parents[2]
STORICO = PROGETTO / "applications" / "historical"
ROMA = ZoneInfo("Europe/Rome")
STATO = DATA_ROOT / "raccolta" / "stato.json"
ORARI = DATA_ROOT / "raccolta" / "orari.json"       # le scelte della pagina, separate dallo stato dei giri
IMPOSTAZIONI = DATA_ROOT / "raccolta" / "impostazioni.json"   # i campi di ogni fonte cambiati dalla pagina
MC_DIR = DATA_ROOT / "multicharts"
RIGHE_LOG = 400
FERIALI = (0, 1, 2, 3, 4)
ORA_DI_PARTENZA = (FERIALI, 8, 0)    # l'orario proposto a chi parte senza: resta spento finche' non lo accendi


sys.path.insert(0, str(PROGETTO / "applications"))
import symbols as S  # noqa: E402  (i valori di partenza delle impostazioni)
import serie_motore  # noqa: E402

GRUPPI = ["Book prop", "Fondamentali", "Forex & CFD", "Crypto", "Grano", "Sistema"]
TIPI = ("testo", "numero", "data", "lista", "scelta", "si_no")


@dataclass(frozen=True)
class Campo:
    """Un'impostazione di una fonte, modificabile dalla scheda Raccolta.
    tipo: testo | numero (intero) | data (AAAA-MM-GG) | lista (testi separati da virgola) |
    scelta (alcune fra le opzioni, almeno una) | si_no."""
    chiave: str
    etichetta: str
    tipo: str
    predefinito: object
    aiuto: str = ""
    opzioni: tuple[str, ...] = ()


@dataclass(frozen=True)
class Lavoro:
    id: str
    nome: str
    descrizione: str
    passi: list[list[str]]
    gruppo: str = "Sistema"
    orario: tuple[tuple[int, ...], int, int] | None = None     # (giorni 0=lun, ora, minuto)
    chiavi: tuple[str, ...] = ()                               # variabili d'ambiente obbligatorie
    modi: tuple[str, ...] = ()                                 # argomenti extra scelti dalla pagina
    campi: tuple[Campo, ...] = ()                              # impostazioni (DATA_ROOT/raccolta/impostazioni.json)


def _s(*nomi: str) -> list[list[str]]:
    return [[str(STORICO / n)] for n in nomi]


def _inizio(d: str, aiuto: str = "la prima volta; poi riprende dall'ultimo dato salvato") -> Campo:
    return Campo("inizio", "Dal", "data", d, aiuto)


_MACRO = tuple(m.symbol for m in S.MACRO_INSTRUMENTS)
_STATI = tuple(S.WHEAT_STATES)
# scelti di partenza, fissi: uno strumento nuovo in symbols si può spuntare, ma non entra da solo nei giri
_DUKA_DI_PARTENZA = ["EURUSD", "GBPUSD", "XAUUSD", "SPX500", "WTI"]
_CAPITAL_DI_PARTENZA = [*_DUKA_DI_PARTENZA, "WHEAT"]
INCOMPLETO = 3       # codice di uscita di un passo che ha salvato solo una parte: i passi dopo girano lo stesso

LAVORI: list[Lavoro] = [
    Lavoro("multicharts", "Barre MultiCharts",
           "i CSV caricati qui sotto -> bronze/silver, poi gold OHLCV e roll ES/NQ. "
           "«completo» rilegge tutto il CSV, «sostituisci» dopo una nuova esportazione dello storico",
           _s("multicharts.py", "ohlcv_gold.py", "multicharts_rolls.py"), "Book prop",
           modi=("", "--full", "--replace")),
    Lavoro("earnings", "Trimestrali",
           "calendario Nasdaq, sorprese EPS, prezzi delle azioni, earnings screener",
           _s("earnings.py"), "Fondamentali", (FERIALI, 7, 45), campi=(
               Campo("storia_prezzi", "Giorni di prezzi", "numero", 160, "per un'azione nuova (serve il rendimento a 13 settimane)"),
               Campo("sorprese_ogni", "Sorprese EPS ogni (giorni)", "numero", 7),
           )),
    Lavoro("insiders", "Insider (Form 4)",
           "Form 4 SEC dei giorni mancanti, acquisti e vendite insider",
           _s("insiders.py"), "Fondamentali", (FERIALI, 8, 0), ("SEC_USER_AGENT",), campi=(
               Campo("recupero", "Giorni da recuperare", "numero", 7, "se manca la storia, quanti giorni indietro"),
               Campo("storia_prezzi", "Giorni di prezzi", "numero", 60, "per le azioni comprate"),
           )),
    Lavoro("13f", "Superinvestitori (13F)",
           "13F-HR SEC dei superinvestitori, ticker OpenFIGI, classifiche trimestrali",
           _s("superinvestors.py"), "Fondamentali", ((6,), 6, 0), ("SEC_USER_AGENT",), campi=(
               Campo("fondi", "Fondi", "scelta", [n for n, _ in S.SUPERINVESTORS], opzioni=tuple(n for n, _ in S.SUPERINVESTORS)),
               Campo("depositi", "13F per fondo", "numero", 3, "gli ultimi N trimestri"),
           )),
    Lavoro("cot", "COT",
           "posizioni CFTC (uscita il venerdì), posizionamento settimanale e <SIMBOLO>_cot.csv per il motore del Lab",
           [*_s("cftc_cot.py", "cot_positioning.py"), [str(STORICO / "genera_serie.py"), "cot"]], "Fondamentali", ((5,), 9, 0), campi=(
               Campo("strumenti", "Strumenti", "scelta", [c.symbol for c in S.COT_INSTRUMENTS],
                     opzioni=tuple(c.symbol for c in S.COT_INSTRUMENTS)),
               _inizio("1986-01-01"),
           )),
    Lavoro("fred", "FRED (tassi USA)",
           "Treasury 10 e 2 anni, spread 10-2, Fed funds, inflazione attesa 10 anni",
           _s("fred.py"), "Fondamentali", chiavi=("FRED_API_KEY",), campi=(
               Campo("serie", "Serie", "lista", list(S.FRED_SERIES), "codici FRED, es. DGS10, DFF (fred.stlouisfed.org)"),
               Campo("inizio", "Dal", "data", "2010-01-01", "riscarica sempre da qui"),
           )),
    Lavoro("dukascopy", "Dukascopy (FX, oro, indici)",
           "minuti bid/ask; poi silver macro_ohlcv",
           _s("dukascopy.py", "macro_silver.py"), "Forex & CFD", campi=(
               Campo("strumenti", "Strumenti", "scelta", _DUKA_DI_PARTENZA,
                     opzioni=tuple(m.symbol for m in S.MACRO_INSTRUMENTS if m.duka)),
               _inizio("2026-01-01", "scarica i giorni che mancano da qui a ieri, buchi compresi"),
           )),
    Lavoro("capital", "Capital.com (CFD)",
           "minuti dei CFD Capital.com; poi silver macro_ohlcv",
           _s("capital.py", "macro_silver.py"), "Forex & CFD",
           chiavi=("CAPITAL_API_KEY", "CAPITAL_LOGIN", "CAPITAL_PASSWORD"), campi=(
               Campo("strumenti", "Strumenti", "scelta", _CAPITAL_DI_PARTENZA, opzioni=_MACRO),
               _inizio("2026-05-03"),
           )),
    Lavoro("binance", "Binance spot",
           "candele a 1 minuto spot: zip mensili storici, poi REST fino all'ultimo minuto chiuso",
           _s("binance.py"), "Crypto", campi=(
               Campo("simboli", "Simboli", "lista", list(S.TOP10), "coppie Binance, es. BTCUSDT"),
               Campo("inizio", "Dal", "data", "2026-02-01", "gli zip mensili da qui (ogni giro li rilegge)"),
           )),
    Lavoro("binance_um", "Binance perpetual",
           "perpetual USDⓈ-M: candele a 1 minuto e funding, poi <SIMBOLO>_1min.csv per il motore del Lab",
           _s("binance_um.py", "perp_csv.py"), "Crypto", campi=(
               Campo("perpetual", "Perpetual", "lista", list(S.UM_PERPS), "es. BTCUSDT, ETHUSDT"),
               _inizio("2019-09-01", "primo mese da scaricare (BTCUSDT è quotato da 09/2019)"),
           )),
    Lavoro("hyperliquid", "Hyperliquid",
           "perpetual dex principale e HIP-3: barre giornaliere e orarie, funding orario; poi silver",
           _s("hyperliquid.py", "hyperliquid_silver.py"), "Crypto", campi=(
               Campo("intervalli", "Intervalli", "scelta", ["1d", "1h"], opzioni=("1d", "1h")),
               Campo("funding", "Funding orario", "si_no", True),
               Campo("dex", "Solo il dex", "testo", "", "main, xyz, ... (vuoto = tutti)"),
               Campo("simboli", "Solo i simboli", "lista", [], "es. BTC, ETH, xyz:TSLA (vuoto = tutti)"),
               Campo("limite", "Primi N simboli", "numero", 0, "per una prova (0 = tutti)"),
           )),
    Lavoro("hyperliquid_market", "Hyperliquid mercato",
           "i campioni orari di open interest, prezzi e funding registrati dal bridge Hyperliquid",
           _s("hyperliquid_market.py"), "Crypto", chiavi=("HL_DESK_URL", "HL_DESK_PASSWORD")),
    Lavoro("dune", "Dune (gas ETH)",
           "una query salvata su dune.com: gas di Ethereum, OHLC orario",
           _s("dune.py"), "Crypto", chiavi=("DUNE_API_KEY",), campi=(
               Campo("query_id", "Query", "numero", 7445139, "id della query (colonne time, open_gwei, high_gwei, low_gwei, close_gwei)"),
               Campo("inizio", "Dal", "data", "2020-01-01"),
           )),
    Lavoro("owlracle", "Owlracle (gas)",
           "una foto del gas adesso (la serie al minuto la fa il live eth_data.py)",
           _s("owlracle.py"), "Crypto", chiavi=("OWL_API_KEY",), campi=(
               Campo("rete", "Rete", "testo", "eth", "eth, poly, arb, bsc..."),
           )),
    Lavoro("weather", "Meteo del grano",
           "Open-Meteo: temperatura, pioggia e vento giornalieri sugli stati del grano USA",
           _s("weather.py"), "Grano", campi=(
               Campo("stati", "Stati", "scelta", list(_STATI), opzioni=_STATI),
               Campo("inizio", "Dal", "data", "2010-01-01", "riscarica sempre da qui"),
           )),
    Lavoro("nass", "Grano seminato (USDA)",
           "USDA NASS: acri di grano invernale seminati per stato, ogni anno",
           _s("nass.py"), "Grano", chiavi=("NASS_API_KEY",), campi=(
               Campo("stati", "Stati", "scelta", list(_STATI), opzioni=_STATI),
               Campo("anno_inizio", "Dal (anno)", "numero", 2010, "fino all'anno in corso"),
           )),
    Lavoro("wheat_ndvi", "Grano dal satellite",
           "Sentinel-2 NDVI sui campi di grano (mappa CDL), rese per contea e avanzamento dei raccolti NASS. Lento",
           _s("wheat_ndvi.py"), "Grano", chiavi=("NASS_API_KEY",), campi=(
               Campo("stagioni", "Stagioni", "lista", [str(s) for s in S.NDVI_SEASONS],
                     "anni del raccolto; ogni stagione nuova scarica una volta la mappa CDL (~3 GB)"),
           )),
    Lavoro("maintain", "Manutenzione",
           "compatta e pulisce le tabelle Delta", [["-m", "datalake.maintenance"]], "Sistema", ((6,), 3, 15)),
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


def data_utc(s: str) -> datetime:
    """Una data delle impostazioni ("AAAA-MM-GG") come mezzanotte UTC, per gli script."""
    return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc)


def _leggi_impostazioni() -> dict:
    try:
        return json.loads(IMPOSTAZIONI.read_text())
    except (OSError, ValueError):
        return {}


def _valida(c: Campo, v):
    """Il valore v per il campo c, nel tipo giusto. ValueError se non va bene."""
    if c.tipo == "numero":
        if isinstance(v, bool) or not isinstance(v, (int, float, str)):
            raise ValueError(f"{c.etichetta}: serve un numero intero")
        try:
            n = int(str(v).strip())
        except ValueError:
            raise ValueError(f"{c.etichetta}: serve un numero intero") from None
        if n < 0:
            raise ValueError(f"{c.etichetta}: non può essere negativo")
        return n
    if c.tipo == "data":
        try:
            return datetime.strptime(str(v).strip(), "%Y-%m-%d").date().isoformat()
        except ValueError:
            raise ValueError(f"{c.etichetta}: serve una data AAAA-MM-GG") from None
    if c.tipo == "si_no":
        if not isinstance(v, bool):
            raise ValueError(f"{c.etichetta}: serve sì o no")
        return v
    if c.tipo in ("lista", "scelta"):
        voci = v.split(",") if isinstance(v, str) else v
        if not isinstance(voci, list):
            raise ValueError(f"{c.etichetta}: serve un elenco")
        out = []
        for x in voci:
            x = str(x).strip()
            if x and x not in out:
                out.append(x)
        if c.tipo == "scelta":
            fuori = [x for x in out if x not in c.opzioni]
            if fuori:
                raise ValueError(f"{c.etichetta}: {', '.join(fuori)} non previsti")
            if not out:
                raise ValueError(f"{c.etichetta}: scegline almeno uno")
            out = [o for o in c.opzioni if o in out]          # nell'ordine delle opzioni
        return out
    return str(v).strip()


def impostazioni(id_: str, salvate: dict | None = None) -> dict:
    """Le impostazioni in vigore di una fonte: quelle della pagina sopra i valori di partenza.
    Le leggono gli script (applications/historical/) all'avvio. Un valore salvato che non vale più
    (es. un'opzione tolta dal codice) torna al valore di partenza."""
    lav = PER_ID[id_]
    s = (_leggi_impostazioni() if salvate is None else salvate).get(id_, {})
    out = {}
    for c in lav.campi:
        out[c.chiave] = c.predefinito
        if c.chiave in s:
            try:
                out[c.chiave] = _valida(c, s[c.chiave])
            except ValueError:
                pass
    return out


def imposta_impostazioni(id_: str, valori: dict) -> dict:
    """Salva i campi cambiati dalla pagina (tutti insieme: un errore non salva niente).
    Si tengono solo quelli diversi dal valore di partenza. KeyError / ValueError se non va bene."""
    lav = PER_ID.get(id_)
    if lav is None:
        raise KeyError(id_)
    campi = {c.chiave: c for c in lav.campi}
    ignoti = [k for k in valori if k not in campi]
    if ignoti:
        raise ValueError(f"campi non previsti: {', '.join(ignoti)}")
    nuovi = {}
    for k, v in valori.items():
        v = _valida(campi[k], v)
        if v != campi[k].predefinito:
            nuovi[k] = v
    with _lock_orari:
        tutte = _leggi_impostazioni()
        if nuovi:
            tutte[id_] = nuovi
        else:
            tutte.pop(id_, None)
        IMPOSTAZIONI.parent.mkdir(parents=True, exist_ok=True)
        tmp = IMPOSTAZIONI.with_suffix(".tmp")
        tmp.write_text(json.dumps(tutte, indent=1, ensure_ascii=False))
        tmp.replace(IMPOSTAZIONI)
    return impostazioni(id_, tutte)


def _campi(lav: Lavoro, salvate: dict) -> list[dict]:
    valori = impostazioni(lav.id, salvate)
    cambiati = salvate.get(lav.id, {})
    return [{"chiave": c.chiave, "etichetta": c.etichetta, "tipo": c.tipo, "aiuto": c.aiuto,
             "opzioni": list(c.opzioni), "predefinito": c.predefinito, "valore": valori[c.chiave],
             "cambiato": c.chiave in cambiati}
            for c in lav.campi]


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
    impostate = _leggi_impostazioni()
    with _lock:
        corrente = dict(_in_corso) if _in_corso else None
    lavori = []
    for lav in LAVORI:
        s = stato.get(lav.id, {})
        lavori.append({
            "id": lav.id, "nome": lav.nome, "descrizione": lav.descrizione, "gruppo": lav.gruppo,
            "modi": list(lav.modi),
            "orario": orario(lav, salvati),
            "campi": _campi(lav, impostate),
            "chiavi": [{"nome": k, "presente": bool(os.getenv(k))} for k in lav.chiavi],
            "chiavi_mancanti": mancanti(lav),
            "in_corso": bool(corrente and corrente["id"] == lav.id),
            "ultimo": s or None,
        })
    return {"gruppi": GRUPPI, "lavori": lavori, "in_corso": corrente and {k: corrente[k] for k in ("id", "avviato")},
            "pianificatore": pianificatore_acceso(), "multicharts": file_multicharts(), "bridge": _bridge()}


def _bridge() -> dict:
    from datalake import bridge
    return bridge.stato()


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
            codice = p.wait()
            if codice == INCOMPLETO:
                esito = "incompleto"
            elif codice != 0:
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
    if lav.id == "multicharts" and modo == "--replace" and esito == "ok":
        from datalake import bridge
        bridge.sostituiti()                    # gli storici arrivati dal bridge ora sono anche in bronze/silver/gold
    with _lock:
        _in_corso.clear()


def esito(id_: str) -> str | None:
    return _leggi().get(id_, {}).get("esito")


def avvia(id_: str, modo: str = "", origine: str = "pagina", attendi: bool = False) -> str | None:
    """Fa partire un lavoro. Restituisce None se e' partito, altrimenti il motivo per cui no."""
    lav = PER_ID.get(id_)
    if lav is None:
        return "lavoro sconosciuto"
    if modo and modo not in lav.modi:
        return "modo non ammesso"
    if mancanti(lav):
        return "mancano le variabili " + ", ".join(mancanti(lav)) + " (mario-desk/locale/.env, poi docker compose up -d datalake)"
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


# Serie in più per il motore del Lab (datalake/ofb_flip.py): si servono dalla stessa cartella, ma non sono export di
# MultiCharts, quindi non stanno in MC_FILES e il lavoro "multicharts" non le tocca.
# i perpetual (historical/perp_csv.py): solo lo storico, riscritto intero; il recente è ammesso perché il Lab lo
# chiede sempre, e non c'è (404)
SERIE_EXTRA = {"NQ_flip.csv"} | {f"{p}_{k}.csv" for p in S.UM_PERPS for k in ("1min", "recent")}
# le serie esterne dichiarate in applications/serie_motore.py (historical/genera_serie.py)
SERIE_EXTRA |= serie_motore.nomi_file()


def nome_ammesso(nome: str) -> bool:
    return nome in SERIE_EXTRA or nome in {f["nome"] for f in file_multicharts()}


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
