"""Quali rapporti COT fanno la serie settimanale. La regola sta qui e solo qui.

La usano la serie `cot` del motore (applications/serie_motore.py), il gold cot_positioning e il desk COT.

Dal 16/12/2026 la CFTC pubblica due volte a settimana: i dati di lunedì il mercoledì, quelli di mercoledì il venerdì.
Si tiene un rapporto a settimana: dalle rilevazioni del 14/12/2026 quelle di lunedì si scartano (bronze e silver le
tengono). Una serie semisettimanale sarebbe un'altra serie, con un altro nome. Se quel lunedì è festivo per gli uffici
federali, il rapporto di martedì ne prende il posto e si scarta allo stesso modo; un martedì che sostituisce un
mercoledì festivo si tiene.
"""
from datetime import date, timedelta

SEMISETTIMANALE_DAL = date(2026, 12, 14)
# Lunedì da tenere: quella settimana il calendario CFTC non ha un secondo rapporto. Dicembre 2026 ha solo
# 04, 11, 16, 18, 23, 30: nessuna uscita per mercoledì 23/12, resta lunedì 21/12.
# https://www.cftc.gov/MarketReports/CommitmentsofTraders/ReleaseSchedule/index.htm (letto il 30/12/2026).
# Un elenco fisso, e non «l'ultimo della settimana»: la riga scritta a metà settimana poi sparirebbe.
SOLO_LUNEDI = {date(2026, 12, 21)}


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


def tiene(asof: date) -> bool:
    if asof < SEMISETTIMANALE_DAL or asof in SOLO_LUNEDI or asof.weekday() > 1:
        return True
    if asof.weekday() == 0:
        return False
    lunedi = asof - timedelta(1)                    # un martedì: è quello che sostituisce un lunedì festivo?
    return lunedi not in festivi_federali(lunedi.year)


def settimane_doppie(asof: list[date]) -> list[str]:
    """Rete di sicurezza: un avviso per ogni settimana dal 14/12/2026 in cui restano due o più rilevazioni."""
    settimane: dict[date, set[date]] = {}
    for a in asof:
        if a >= SEMISETTIMANALE_DAL:
            settimane.setdefault(a - timedelta(a.weekday()), set()).add(a)
    return [f"ATTENZIONE: settimana del {lun} con più rilevazioni ({', '.join(map(str, sorted(d)))}): "
            "variazioni e z-score non sono settimanali, controlla datalake/cot_settimanale.py"
            for lun, d in sorted(settimane.items()) if len(d) > 1]


def asof_attesa(lunedi: date) -> date:
    """La data di rilevazione ordinaria del rapporto settimanale della settimana che comincia `lunedi`: martedì prima
    del 14/12/2026, poi mercoledì (lunedì nelle settimane di SOLO_LUNEDI)."""
    if lunedi in SOLO_LUNEDI:
        return lunedi
    return lunedi + timedelta(2 if lunedi >= SEMISETTIMANALE_DAL else 1)
