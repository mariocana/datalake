"""Lo storico Dukascopy in bronze: a pezzi, con ripresa, senza nascondere i buchi.

Fatto = il giorno e' in bronze/dukascopy_ohlcv, oppure e' confermato senza dati (404 o file vuoto). Tutto il resto,
dalla data d'inizio a ieri (sabati esclusi), si scarica: anche i buchi in mezzo e quello che sta prima dei dati
gia' salvati.

    DATA_ROOT/raccolta/dukascopy/<SIMBOLO>.json    {"vuoti": [giorni], "mancanti": {giorno: perche'}}
    DATA_ROOT/cache/dukascopy/<SIMBOLO>/           i file scaricati e non ancora in bronze (uno stop non li perde)

Si salva in bronze un mese alla volta.
"""
import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timezone
from itertools import groupby
from pathlib import Path

import polars as pl

import datalake.bronze.ingest as bronze
from datalake.bronze.connectors.dukascopy import (DukascopyOHLCVConnector, FetchError, ServerRefuses,
                                                  trading_days)
from datalake.config import DATA_ROOT
from datalake.storage import read_symbol

COMPLETO, FALLITO, INCOMPLETO = 0, 1, 3      # codici di uscita dello script (INCOMPLETO: raccolta.py)
TABLE = DukascopyOHLCVConnector.TABLE_NAME
FRESCHI = 3            # un 404 su un giorno cosi' recente puo' essere un file non ancora pubblicato: non si segna
FALLITI_DI_FILA = 10   # giorni falliti uno dopo l'altro: la rete o il server non ci sono, si smette
VUOTI_DI_FILA = 5      # tanti lun-ven senza dati uno dopo l'altro non sono festivi: codice sbagliato, data troppo indietro
                       # o server che risponde 404 a tutto. Restano mancanti e si richiedono
BATTITO = 120          # secondi senza righe di log dopo i quali dire a che punto e' il mese


def _stato_path(root: Path, simbolo: str) -> Path:
    return root / "raccolta" / "dukascopy" / f"{simbolo}.json"


def _leggi_stato(root: Path, simbolo: str) -> dict:
    try:
        s = json.loads(_stato_path(root, simbolo).read_text())
    except (OSError, ValueError):
        s = {}
    return {"vuoti": set(s.get("vuoti", [])), "mancanti": dict(s.get("mancanti", {}))}


def _scrivi_stato(root: Path, simbolo: str, s: dict) -> None:
    p = _stato_path(root, simbolo)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps({"vuoti": sorted(s["vuoti"]), "mancanti": dict(sorted(s["mancanti"].items()))}, indent=1))
    tmp.replace(p)


def _leggi_bronze(simbolo: str, columns: list[str] | None = None) -> pl.DataFrame | None:
    return read_symbol(str(bronze.BRONZE_ROOT / TABLE), simbolo, columns=columns)


def _giorni_salvati(simbolo: str) -> set[date]:
    df = _leggi_bronze(simbolo, ["timestamp"])
    if df is None or df.is_empty():
        return set()
    return set(df["timestamp"].dt.date().unique().to_list())


def _durata(secondi: float) -> str:
    m = int(secondi // 60)
    return f"{m // 60}h{m % 60:02d}" if m >= 60 else f"{m} min"


def sincronizza(strumenti, inizio: date, fine: date, connettore=DukascopyOHLCVConnector,
                root: Path = DATA_ROOT, oggi: date | None = None) -> int:
    """Porta in bronze i giorni mancanti degli strumenti (symbols.MacroInstrument). Restituisce il codice di uscita.
    `connettore()` crea il connettore, uno per tutto il giro: stesse connessioni e stesse pause per tutti."""
    oggi = oggi or datetime.now(timezone.utc).date()
    piani = []
    for inst in strumenti:
        stato = _leggi_stato(root, inst.symbol)
        salvati = _giorni_salvati(inst.symbol)
        attesi = trading_days(inizio, fine)
        da_fare = [d for d in attesi if d not in salvati and d.isoformat() not in stato["vuoti"]]
        stato["non_pubblicati"] = set()      # solo di questo giro: 404 su un giorno recente
        piani.append((inst, stato, attesi, da_fare))
        print(f"[{inst.symbol}] {len(attesi)} giorni dal {inizio} al {fine}: {len(da_fare)} da scaricare", flush=True)

    totale = sum(len(p[3]) for p in piani)
    conto = {"visti": 0, "nuovi": 0, "di_fila": 0, "riga": time.monotonic()}
    t0 = time.monotonic()
    rifiuto = ""
    conn = connettore()
    for inst, stato, _, da_fare in piani:
        if rifiuto or not da_fare:
            continue
        conn.price_scale, conn.price_range = inst.price_scale, inst.price_range
        cache = root / "cache" / "dukascopy" / inst.symbol
        for (anno, mese), gruppo in groupby(da_fare, key=lambda d: (d.year, d.month)):
            giorni = list(gruppo)
            barre, salvati, mancati = [], [], 0
            ex = ThreadPoolExecutor(max_workers=conn.max_workers)
            try:
                futuri = {ex.submit(conn.fetch_day, inst.duka, d, cache): d for d in giorni}
                for fut in as_completed(futuri):
                    d = futuri[fut]
                    g = d.isoformat()
                    try:
                        df = fut.result()
                    except ServerRefuses as e:
                        rifiuto = rifiuto or str(e)
                        continue
                    except Exception as e:             # FetchError, disco... il giorno resta mancante, il resto va
                        stato["mancanti"][g] = str(e) if isinstance(e, FetchError) else f"{type(e).__name__}: {e}"
                        mancati += 1
                        conto["di_fila"] += 1
                        print(f"[{inst.symbol}] {g} mancante: {stato['mancanti'][g]}", flush=True)
                        if conto["di_fila"] >= FALLITI_DI_FILA and not rifiuto:
                            rifiuto = conn.why_stopped = f"{FALLITI_DI_FILA} giorni falliti di fila"
                            conn.stop.set()
                    else:
                        conto["di_fila"] = 0
                        conto["nuovi"] += 1
                        stato["mancanti"].pop(g, None)
                        if df is not None:
                            barre.append(df)
                            salvati.append(d)
                        elif (oggi - d).days > FRESCHI:
                            stato["vuoti"].add(g)
                        else:
                            stato["non_pubblicati"].add(g)
                    conto["visti"] += 1
                    if time.monotonic() - conto["riga"] > BATTITO:
                        conto["riga"] = time.monotonic()
                        print(f"[{inst.symbol}] {anno}-{mese:02d} in corso: {conto['visti']}/{totale} giorni", flush=True)
            except BaseException:                      # stop a mano: non aspettare le pause in corso
                conn.stop.set()
                raise
            finally:
                ex.shutdown(wait=True, cancel_futures=True)

            # prima bronze, poi lo stato, poi la cache: fermarsi in mezzo non perde niente
            if barre:
                df = pl.concat(barre).sort("timestamp")
                bronze.save(bronze.add_partition_columns(df, symbol=inst.symbol), TABLE)
            _scrivi_stato(root, inst.symbol, stato)
            for d in salvati:
                for side in ("BID", "ASK"):
                    (cache / f"{d}_{side}.bi5").unlink(missing_ok=True)

            resto = (time.monotonic() - t0) / max(conto["visti"], 1) * (totale - conto["visti"])
            print(f"[{inst.symbol}] {anno}-{mese:02d}: {len(salvati)} giorni salvati, {mancati} mancanti, "
                  f"{len(giorni) - len(salvati) - mancati} senza dati o non fatti | totale {conto['visti']}/{totale}, "
                  f"restano circa {_durata(resto)}", flush=True)
            conto["riga"] = time.monotonic()
            if rifiuto:
                break

    if rifiuto:
        print(f"MI FERMO: {rifiuto}. Quello scaricato è salvato; riprova più tardi, riparte da qui.", flush=True)

    mancanti = 0
    for inst, stato, attesi, _ in piani:
        mancanti += controlla(inst, attesi, stato)
        _scrivi_stato(root, inst.symbol, stato)
    if not mancanti:
        print("Storico completo per gli strumenti e le date scelte.", flush=True)
        return COMPLETO
    print(f"STORICO INCOMPLETO: {mancanti} giorni mancanti, si riprovano al prossimo giro.", flush=True)
    return FALLITO if rifiuto and not conto["nuovi"] else INCOMPLETO


def _sospetti(attesi: list[date], vuoti: set[str]) -> set[str]:
    out, fila = set(), []
    for d in [d for d in attesi if d.weekday() < 5] + [None]:
        if d is not None and d.isoformat() in vuoti:
            fila.append(d.isoformat())
            continue
        if len(fila) >= VUOTI_DI_FILA:
            out.update(fila)
        fila = []
    return out


def controlla(inst, attesi: list[date], stato: dict) -> int:
    """Il riepilogo di uno strumento sui dati in bronze. Restituisce quanti giorni mancano."""
    df = _leggi_bronze(inst.symbol, ["timestamp", "high", "low", "spread_open", "spread_close"])
    if df is None:
        df = pl.DataFrame(schema={"timestamp": pl.Datetime("us", "UTC"), "high": pl.Float64, "low": pl.Float64,
                                  "spread_open": pl.Float64, "spread_close": pl.Float64})
    if attesi:
        df = df.filter(pl.col("timestamp").dt.date().is_between(attesi[0], attesi[-1]))
    per_giorno = dict(df.group_by(pl.col("timestamp").dt.date().alias("g")).len().iter_rows())
    sospetti = _sospetti(attesi, stato["vuoti"])
    if sospetti:
        stato["vuoti"] -= sospetti
        stato["mancanti"].update(dict.fromkeys(sospetti, "troppi giorni di fila senza dati"))
        print(f"[{inst.symbol}] ATTENZIONE: {len(sospetti)} lun-ven senza dati di fila, non sono festivi: controlla il "
              f"codice dello strumento e la data d'inizio", flush=True)
    vuoti = [d for d in attesi if d not in per_giorno and d.isoformat() in stato["vuoti"]]
    attesa = stato["non_pubblicati"]
    mancanti = [d for d in attesi if d not in per_giorno and d.isoformat() not in stato["vuoti"] | attesa]
    trovati = sum(d in per_giorno for d in attesi)
    doppi = df.height - df["timestamp"].n_unique()
    negativi = df.filter((pl.col("spread_open") < 0) | (pl.col("spread_close") < 0)).height
    corti = sum(n != 1440 for n in per_giorno.values())
    lo, hi = inst.price_range or (float("-inf"), float("inf"))
    fuori = df.filter((pl.col("low") < lo) | (pl.col("high") > hi)).height
    fuso = df.schema["timestamp"].time_zone
    print(f"[{inst.symbol}] giorni attesi {len(attesi)}, trovati {trovati}, senza dati {len(vuoti)} "
          f"(di cui lun-ven {sum(d.weekday() < 5 for d in vuoti)}), non ancora pubblicati {len(attesa)}, MANCANTI {len(mancanti)} | {df.height:,} minuti, "
          f"orari {fuso}, doppioni {doppi}, giorni non da 1440 minuti {corti}, spread negativi {negativi}, "
          f"fuori scala {fuori}", flush=True)
    if mancanti:
        elenco = ", ".join(d.isoformat() for d in mancanti[:10])
        print(f"[{inst.symbol}] mancano: {elenco}{' ...' if len(mancanti) > 10 else ''}", flush=True)
    return len(mancanti)
