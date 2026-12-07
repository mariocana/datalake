"""Le barre di MultiCharts dal bridge su Railway (05/12/2026, PIANO-LIVE fase 0a), al posto del caricamento a mano.

Il VPS carica sul bridge i CSV di `C:\\Dati` (compressi, con lo sha256 del grezzo); qui un thread, ogni BRIDGE_OGNI_S
secondi (600) mentre il Mac è acceso, scarica quelli cambiati in DATA_ROOT/multicharts, controlla lo sha e li mette
al posto dei vecchi solo se torna. Poi:
- **il recente** (`_recent`) o uno **storico che è solo cresciuto** (il vecchio file è l'inizio del nuovo): parte da
  solo il lavoro "multicharts", come dal bottone. Parte all'arrivo dei dati, non dal pianificatore a orari, che in
  locale resta spento;
- **uno storico riesportato** (dopo un rollover TradeStation ricalcola l'aggiustamento di tutta la serie): il file
  nuovo va al suo posto, e il Lab lo usa subito per il motore, ma bronze/silver/gold no: il lavoro normale
  mischierebbe due aggiustamenti. La scheda Raccolta dice "storico nuovo: lancia «sostituisci»".

Variabili: BRIDGE_URL, BRIDGE_TOKEN (il token del Mac). Senza, il thread non parte e si carica a mano come prima.
"""
from __future__ import annotations

import fcntl
import gzip
import hashlib
import json
import os
import threading
import time
import urllib.error
import urllib.request
import zlib
from contextlib import contextmanager
from datetime import datetime, timezone

from datalake.config import DATA_ROOT

STATO = DATA_ROOT / "raccolta" / "bridge.json"
PEZZO = 1 << 20
_lock = threading.Lock()


@contextmanager
def _uno_alla_volta():
    """Un giro alla volta, anche fra processi (il thread del servizio e un giro lanciato a mano): i due scaricherebbero
    nello stesso file temporaneo."""
    with _lock:
        STATO.parent.mkdir(parents=True, exist_ok=True)
        with open(STATO.with_suffix(".lock"), "w") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            yield


class ErroreBridge(Exception):
    pass


def configurato() -> bool:
    return bool(os.getenv("BRIDGE_URL") and os.getenv("BRIDGE_TOKEN"))


def url_bridge(u: str) -> str:
    """L'indirizzo del bridge; senza schema (`xxx.up.railway.app`, come lo copia Railway) vale https."""
    u = u.strip().rstrip("/")
    return u if "://" in u or not u else "https://" + u


def _leggi() -> dict:
    try:
        return json.loads(STATO.read_text())
    except (OSError, ValueError):
        return {}


def _scrivi(s: dict) -> None:
    STATO.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATO.with_suffix(".tmp")
    tmp.write_text(json.dumps(s, indent=1))
    tmp.replace(STATO)


def stato() -> dict:
    s = _leggi()
    return {"configurato": configurato(), "file": s.get("file", {}), "da_sostituire": s.get("da_sostituire", []),
            "ultimo": s.get("ultimo"), "errore": s.get("errore")}


def _apri(percorso: str, timeout: float = 60):
    url = url_bridge(os.environ["BRIDGE_URL"]) + percorso
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {os.environ['BRIDGE_TOKEN']}"})
    try:
        return urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        raise ErroreBridge(f"GET {percorso}: HTTP {e.code} {e.read()[:300].decode(errors='replace')}") from None
    except (urllib.error.URLError, OSError) as e:
        raise ErroreBridge(f"GET {percorso}: {e}") from None


def _scarica(nome: str, sha_atteso: str, dove) -> "os.PathLike":
    """Il CSV dal bridge, decompresso in un file a parte nella stessa cartella; lo sha deve tornare."""
    tmp = dove / f".{nome}.dal_bridge"
    h = hashlib.sha256()
    try:                                                  # timeout per lettura: un bridge muto non blocca il thread
        with _apri(f"/barre/{nome}", timeout=120) as r, gzip.GzipFile(fileobj=r) as gz, open(tmp, "wb") as out:
            while pezzo := gz.read(PEZZO):
                h.update(pezzo)
                out.write(pezzo)
    except (OSError, EOFError, zlib.error) as e:      # interrotto a metà: niente file mezzo scritto
        tmp.unlink(missing_ok=True)
        raise ErroreBridge(f"{nome}: scaricamento interrotto ({type(e).__name__}: {e}), riprovo al prossimo giro") from None
    if h.hexdigest() != sha_atteso:
        tmp.unlink(missing_ok=True)
        raise ErroreBridge(f"{nome}: lo sha non torna ({h.hexdigest()[:12]} contro {sha_atteso[:12]}): non lo uso")
    return tmp


def _solo_cresciuto(vecchio, nuovo) -> bool:
    """Il vecchio file è l'inizio del nuovo (ExportBars ha solo aggiunto righe)."""
    if vecchio.stat().st_size > nuovo.stat().st_size:
        return False
    with open(vecchio, "rb") as a, open(nuovo, "rb") as b:
        while pa := a.read(PEZZO):
            if b.read(len(pa)) != pa:
                return False
    return True


def giro() -> dict:
    """Un giro: scarica i CSV cambiati e, se serve, fa partire il lavoro "multicharts"."""
    from datalake import raccolta
    with _uno_alla_volta():
        s = _leggi()
        s.setdefault("file", {})
        s.setdefault("da_sostituire", [])
        arrivati, saltati = [], []
        try:
            with _apri("/barre") as r:
                elenco = json.loads(r.read())["barre"]
            raccolta.MC_DIR.mkdir(parents=True, exist_ok=True)
            for b in elenco:
                nome = b["nome"]
                if not raccolta.nome_ammesso(nome):
                    saltati.append(nome)
                    continue
                if s["file"].get(nome, {}).get("sha256") == b["sha256"]:
                    continue
                tmp = _scarica(nome, b["sha256"], raccolta.MC_DIR)
                dest = raccolta.MC_DIR / nome
                riesportato = nome.endswith("_1min.csv") and dest.exists() and not _solo_cresciuto(dest, tmp)
                tmp.replace(dest)
                if riesportato and nome not in s["da_sostituire"]:
                    s["da_sostituire"].append(nome)
                elif not riesportato:
                    s["lavoro_in_sospeso"] = True
                s["file"][nome] = {"sha256": b["sha256"], "byte": b["byte"], "caricato_il": b["caricato_il"],
                                   "arrivato": datetime.now(timezone.utc).isoformat(timespec="seconds")}
                arrivati.append(nome)
                _scrivi(s)
            s["errore"] = None
        except (ErroreBridge, OSError, ValueError, KeyError) as e:
            s["errore"] = f"{type(e).__name__}: {e}"
        lavoro = None
        if s.get("lavoro_in_sospeso"):
            if s["da_sostituire"]:
                lavoro = "aspetta «sostituisci» per " + ", ".join(s["da_sostituire"])
            else:
                lavoro = raccolta.avvia("multicharts", origine="bridge", attendi=True)   # None: partito e finito
                if lavoro is None:                       # anche se è finito male: si vede nella scheda, non si ripete
                    s["lavoro_in_sospeso"] = False
                    lavoro = raccolta.esito("multicharts")
        s["ultimo"] = {"ts": datetime.now(timezone.utc).isoformat(timespec="seconds"), "arrivati": arrivati,
                       "saltati": saltati, "lavoro": lavoro}
        _scrivi(s)
        return s["ultimo"] | {"errore": s["errore"]}


def sostituiti() -> None:
    """Dopo un «sostituisci» andato bene: gli storici nuovi sono in bronze/silver/gold."""
    with _uno_alla_volta():
        s = _leggi()
        if s.get("da_sostituire"):
            s["da_sostituire"] = []
            s["lavoro_in_sospeso"] = False
            _scrivi(s)


def ciclo(ogni_s: float | None = None) -> None:
    ogni_s = ogni_s or float(os.getenv("BRIDGE_OGNI_S", "600"))
    while True:
        try:
            r = giro()
            if r["arrivati"] or r["errore"]:
                print(f"[bridge] {r}", flush=True)
        except Exception as e:                       # un giro andato male non ferma il datalake
            print(f"[bridge] giro fallito: {type(e).__name__}: {e}", flush=True)
        time.sleep(ogni_s)

