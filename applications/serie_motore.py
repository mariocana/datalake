"""Le serie esterne per il motore delle barre del Lab: <SIMBOLO>_<nome>.csv in multicharts/.

La dichiarazione sta qui e solo qui. Da questa nascono i nomi serviti al Lab (raccolta.SERIE_EXTRA) e i CSV, che scrive
historical/genera_serie.py come ultimo passo del lavoro di raccolta della sorgente.

Una serie ha per forza una regola di disponibilità (quando il dato si poteva leggere davvero) e un'età massima. La
disponibilità è la regola nominale più il file delle eccezioni, con la fonte riga per riga. Data incerta = la più tarda.
NQ_flip.csv (datalake/ofb_flip.py) e i perpetual (historical/perp_csv.py) non sono serie di questo elenco.

Per aggiungerne una: una funzione (asof) -> (datetime con fuso, "verificata"|"stimata") e una voce in SERIE. Oggi il
generatore copre una riga per data di rilevazione; calendari noti in anticipo (due orari) e più valori per la stessa
data non ci sono ancora.
"""
from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Callable
from zoneinfo import ZoneInfo

from symbols import COT_INSTRUMENTS

NEW_YORK = ZoneInfo("America/New_York")
ECCEZIONI = Path(__file__).parent / "serie_eccezioni"


@dataclass(frozen=True)
class Serie:
    nome: str                                  # <SIMBOLO>_<nome>.csv e, nel registro del motore, extra=('<nome>',)
    tabella: str                               # tabella Delta sorgente, relativa a DATA_ROOT
    asof: str                                  # colonna con la data a cui il dato si riferisce
    chiavi: dict[str, dict[str, str]]          # simbolo del Lab -> {colonna della sorgente: valore}
    colonne: tuple[str, ...]                   # colonne numeriche intere portate nel CSV
    disponibilita: Callable[[date], tuple[datetime, str]]
    eta_max_giorni: int
    dal: date                                  # prima data asof nel CSV
    lavoro: str                                # il lavoro di raccolta che aggiorna la sorgente
    fonte: str
    tiene: Callable[[date], bool] = lambda asof: True      # quali date asof della sorgente entrano nella serie


def eccezioni(file: Path) -> dict[date, tuple[datetime, str]]:
    """asof -> (disponibilità, tipo). Colonne: asof, disponibile_et (AAAA-MM-GG HH:MM, New York), tipo, motivo, fonte."""
    out = {}
    with open(file, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            a = date.fromisoformat(r["asof"])
            if a in out:
                raise ValueError(f"{file.name}: {a} due volte")
            if r["tipo"] not in ("verificata", "stimata") or not r["fonte"].strip():
                raise ValueError(f"{file.name}: {a}: serve tipo verificata|stimata e una fonte")
            t = datetime.strptime(r["disponibile_et"], "%Y-%m-%d %H:%M").replace(tzinfo=NEW_YORK)
            out[a] = (t, r["tipo"])
    return out


# ── COT legacy ────────────────────────────────────────────────────────────────

def festivi_federali(anno: int) -> set[date]:
    """Le festività federali USA (5 U.S.C. 6103), con lo spostamento da sabato/domenica."""
    def nesimo(mese: int, giorno_sett: int, n: int) -> date:
        d = date(anno, mese, 1)
        return d + timedelta((giorno_sett - d.weekday()) % 7 + 7 * (n - 1))

    memorial = date(anno, 5, 31) - timedelta(date(anno, 5, 31).weekday())
    out = {nesimo(1, 0, 3), nesimo(2, 0, 3), memorial, nesimo(9, 0, 1), nesimo(10, 0, 2), nesimo(11, 3, 4)}
    fissi = [(1, 1), (7, 4), (11, 11), (12, 25)] + ([(6, 19)] if anno >= 2021 else [])
    for mese, giorno in fissi:
        d = date(anno, mese, giorno)
        out.add(d + timedelta({5: -1, 6: 1}.get(d.weekday(), 0)))
    if date(anno + 1, 1, 1).weekday() == 5:          # Capodanno di sabato: si osserva il 31/12
        out.add(date(anno, 12, 31))
    return out


def lavorativo(d: date) -> bool:
    return d.weekday() < 5 and d not in festivi_federali(d.year)


def nominale_cot(asof: date) -> tuple[datetime, str]:
    """Venerdì della settimana di asof, 15:30 New York (vale anche per le rilevazioni di lunedì o mercoledì). Con una
    festività fra mercoledì e venerdì il rilascio slitta: si prende il secondo giorno lavorativo dopo il venerdì (la
    CFTC parla di uno o due giorni), stimato. Le date vere stanno nelle eccezioni e vincono.

    Una chiusura del governo o un incidente come ION NON si prevedono: vanno aggiunti alle eccezioni."""
    venerdi = asof + timedelta(4 - asof.weekday())
    giorno, tipo = venerdi, "nominale"
    if any(not lavorativo(venerdi - timedelta(i)) for i in range(3)):
        for _ in range(2):
            giorno += timedelta(1)
            while not lavorativo(giorno):
                giorno += timedelta(1)
        tipo = "stimata"
    return datetime(giorno.year, giorno.month, giorno.day, 15, 30, tzinfo=NEW_YORK), tipo


def disponibile_cot(asof: date) -> tuple[datetime, str]:
    return _ECCEZIONI_COT.get(asof) or nominale_cot(asof)


# Dal 16/12/2026 la CFTC pubblica due volte a settimana (lunedì -> mercoledì, mercoledì -> venerdì). La serie `cot` resta
# settimanale, come è stata misurata: dalle rilevazioni del 14/12/2026 si scartano quelle di lunedì. Una serie
# semisettimanale sarebbe un'altra serie, con un altro nome.
SEMISETTIMANALE_DAL = date(2026, 12, 14)
# Lunedì da tenere: quella settimana il calendario CFTC non ha un secondo rapporto. Dicembre 2026 ha solo
# 04, 11, 16, 18, 23, 30: nessuna uscita per mercoledì 23/12, resta lunedì 21/12.
# https://www.cftc.gov/MarketReports/CommitmentsofTraders/ReleaseSchedule/index.htm (letto il 30/12/2026).
# Un elenco fisso, e non «l'ultimo della settimana»: la riga scritta a metà settimana poi sparirebbe.
SOLO_LUNEDI = {date(2026, 12, 21)}


def tiene_cot(asof: date) -> bool:
    return asof < SEMISETTIMANALE_DAL or asof.weekday() != 0 or asof in SOLO_LUNEDI


_CFTC = {c.symbol: c.cftc_code for c in COT_INSTRUMENTS}
# simbolo del Lab -> strumento di COT_INSTRUMENTS (BTCUSDT: il future CME, sostituto dichiarato)
_COT_DEL_LAB = {"ES": "ES", "NQ": "NQ", "CL": "CL_NYMEX", "GC": "GC", "BTCUSDT": "BTC"}
_ECCEZIONI_COT = eccezioni(ECCEZIONI / "cot.csv")

COT = Serie(
    nome="cot",
    tabella="gold/cot_positioning/1w",
    asof="report_date",
    chiavi={lab: {"symbol": s, "cftc_code": _CFTC[s]} for lab, s in _COT_DEL_LAB.items()},
    colonne=("nc_long", "nc_short"),
    disponibilita=disponibile_cot,
    eta_max_giorni=14,                         # fra due rilasci attesi passano al più 12-13 giorni (feste)
    dal=date(2019, 11, 1),
    lavoro="cot",
    fonte="CFTC, Commitments of Traders legacy, solo future (dataset 6dca-aqww)",
    tiene=tiene_cot,
)

SERIE: tuple[Serie, ...] = (COT,)


def nomi_file() -> set[str]:
    return {f"{simbolo}_{s.nome}.csv" for s in SERIE for simbolo in s.chiavi}
