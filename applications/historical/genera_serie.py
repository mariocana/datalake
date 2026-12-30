"""I CSV delle serie esterne per il motore (applications/serie_motore.py) -> multicharts/<SIMBOLO>_<nome>.csv.

Colonne: date,time (Chicago, come le barre; = momento in cui il dato è diventato disponibile), asof (AAAAMMGG), le
colonne della serie, eta_max_giorni (il motore la legge per fermare una run con dati vecchi; la strategia non la vede).

Si controlla tutto prima di scrivere: un simbolo che non passa tiene il CSV di prima, gli altri vanno avanti e lo script
esce con 1. Scrittura su file temporaneo e rinomina: il Lab non legge mai un file a metà. Il COT storico può essere
corretto dalla CFTC dopo la pubblicazione: il CSV ha i valori di oggi, non per forza la prima versione.

Run:
    .venv/bin/python applications/historical/genera_serie.py [NOME ...]        (senza nomi: tutte)
"""
import csv
import os
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).parent.parent))

import polars as pl

import serie_motore as SM
from datalake.config import DATA_ROOT

CHICAGO = ZoneInfo("America/Chicago")


def righe(serie: SM.Serie, chiave: dict[str, str], tabella: pl.DataFrame) -> list[tuple]:
    """(disponibile in ora di Chicago, asof, valori, tipo) in ordine di asof, già controllate."""
    x = tabella.filter(*[pl.col(c) == v for c, v in chiave.items()], pl.col(serie.asof) >= serie.dal)
    x = x.sort(serie.asof)
    date_ = x[serie.asof].to_list()
    if len(set(date_)) != len(date_):
        raise ValueError(f"{serie.asof} doppie nella sorgente")
    out = []
    for r in x.iter_rows(named=True):
        asof = r[serie.asof]
        if not serie.tiene(asof):
            continue
        if any(r[c] is None for c in serie.colonne):
            raise ValueError(f"valore mancante per {asof}")
        quando, tipo = serie.disponibilita(asof)
        quando = quando.astimezone(CHICAGO).replace(tzinfo=None)
        if quando.date() <= asof:
            raise ValueError(f"{asof}: disponibile il {quando}, non dopo la data del dato")
        # il motore indicizza le righe per (date, time): due rilasci nello stesso minuto si coprirebbero, e la strategia
        # prende la riga prima come rilascio precedente. In caso si sposta avanti il più nuovo, mai indietro.
        if out and quando <= out[-1][0]:
            quando = out[-1][0] + timedelta(minutes=1)
            print(f"  {asof}: rilascio non dopo quello di {out[-1][1]}, spostato a {quando}")
        out.append((quando, asof, tuple(int(r[c]) for c in serie.colonne), tipo))
    if not out:
        raise ValueError("nessuna riga nella sorgente")
    return out


def _asof_scritte(p: Path) -> set[str]:
    if not p.exists():
        return set()
    with open(p, newline="") as f:
        return {r["asof"] for r in csv.DictReader(f) if r.get("asof")}


def scrivi(serie: SM.Serie, simbolo: str, dati: list[tuple], cartella: Path) -> Path:
    dest = cartella / f"{simbolo}_{serie.nome}.csv"
    perse = _asof_scritte(dest) - {r[1].strftime("%Y%m%d") for r in dati}
    if perse:
        raise ValueError(f"il CSV di oggi ha date che il nuovo perderebbe: {', '.join(sorted(perse)[:5])}"
                         f"{'…' if len(perse) > 5 else ''} (sorgente incompleta?)")
    cartella.mkdir(parents=True, exist_ok=True)
    tmp = cartella / f".{dest.name}.{os.getpid()}.parziale"
    try:
        with open(tmp, "w", newline="") as f:
            w = csv.writer(f, lineterminator="\r\n")
            w.writerow(["date", "time", "asof", *serie.colonne, "eta_max_giorni"])
            for quando, asof, valori, _ in dati:
                w.writerow([quando.strftime("%Y%m%d"), quando.strftime("%H%M"), asof.strftime("%Y%m%d"), *valori,
                            serie.eta_max_giorni])
        tmp.replace(dest)
    finally:
        tmp.unlink(missing_ok=True)
    return dest


def genera(serie: SM.Serie, data_root: Path = DATA_ROOT) -> list[str]:
    """Scrive i CSV di una serie; ritorna gli errori (un testo per simbolo non scritto)."""
    if not callable(serie.disponibilita) or not serie.eta_max_giorni > 0:
        return [f"{serie.nome}: senza regola di disponibilità ed età massima la serie non si genera"]
    try:
        tabella = pl.read_delta(str(data_root / serie.tabella))
    except Exception as e:                           # noqa: BLE001 - tabella assente o rovinata
        return [f"{serie.nome}: {serie.tabella}: {e}"]
    errori = []
    for simbolo, chiave in serie.chiavi.items():
        try:
            dati = righe(serie, chiave, tabella)
            dest = scrivi(serie, simbolo, dati, data_root / "multicharts")
        except Exception as e:                       # noqa: BLE001 - gli altri simboli vanno avanti
            errori.append(f"{simbolo}_{serie.nome}.csv NON aggiornato: {e}")
            continue
        for avviso in serie.avvisi([r[1] for r in dati]):
            print(f"{dest.name}: {avviso}")
        stimate = sum(r[3] == "stimata" for r in dati)
        eta = (date.today() - dati[-1][0].date()).days
        print(f"{dest.name}: {len(dati)} righe, asof {dati[0][1]} -> {dati[-1][1]}, ultimo rilascio "
              f"{dati[-1][0]:%Y-%m-%d %H:%M} Chicago, {stimate} date stimate")
        if eta > serie.eta_max_giorni:
            print(f"  ATTENZIONE: l'ultimo dato ha {eta} giorni (massimo {serie.eta_max_giorni}): "
                  "le run che arrivano a oggi si fermeranno")
    return errori


def main(nomi: list[str]) -> int:
    per_nome = {s.nome: s for s in SM.SERIE}
    ignoti = [n for n in nomi if n not in per_nome]
    if ignoti:
        print(f"serie non dichiarate: {', '.join(ignoti)}")
        return 1
    errori = [e for n in (nomi or per_nome) for e in genera(per_nome[n])]
    for e in errori:
        print(e)
    return 1 if errori else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
