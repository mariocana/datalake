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

from datalake.cot_settimanale import asof_attesa, festivi_federali, settimane_doppie, tiene as tiene_cot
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
    avvisi: Callable[[list[date]], list[str]] = lambda asof: []     # sulle date entrate: il generatore li stampa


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


def ultima_asof_disponibile(adesso: datetime) -> date:
    """L'asof dell'ultimo rapporto settimanale che a `adesso` (con fuso) dovrebbe essere uscito, con la stessa
    disponibilità della serie. Lo usa il desk COT per dire se i dati sono fermi."""
    oggi = adesso.astimezone(NEW_YORK).date()
    lunedi = oggi - timedelta(oggi.weekday())
    while disponibile_cot(asof_attesa(lunedi))[0] > adesso:
        lunedi -= timedelta(7)
    return asof_attesa(lunedi)


def ritardo_cot(asof: date, caricato: datetime | None) -> str | None:
    """Il testo dell'avviso se la CFTC ha caricato il rapporto dopo l'ora che la serie gli assegna (allora nel backtest
    risulterebbe disponibile troppo presto e va aggiunto alle eccezioni), altrimenti None. `caricato`: con fuso."""
    if caricato is None or asof < COT.dal or not tiene_cot(asof):
        return None
    atteso = disponibile_cot(asof)[0]
    if caricato <= atteso + timedelta(hours=1):
        return None
    return (f"ATTENZIONE: {asof} caricato il {caricato.astimezone(NEW_YORK):%Y-%m-%d %H:%M} New York, la serie lo dà dal "
            f"{atteso:%Y-%m-%d %H:%M}: aggiungilo ad applications/serie_eccezioni/cot.csv")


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
    avvisi=settimane_doppie,
)

SERIE: tuple[Serie, ...] = (COT,)


def nomi_file() -> set[str]:
    return {f"{simbolo}_{s.nome}.csv" for s in SERIE for simbolo in s.chiavi}
