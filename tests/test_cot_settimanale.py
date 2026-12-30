"""Il COT a due uscite settimanali: gold e desk restano settimanali, :created_at nel bronze."""
import os
import subprocess
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import polars as pl
import pytest
from deltalake import write_deltalake

from datalake.bronze.connectors.cftc_cot import SCHEMA, CFTCCOTConnector
from datalake.cot_settimanale import settimane_doppie, tiene

PROGETTO = Path(__file__).resolve().parents[1]
APPS = PROGETTO / "applications"
sys.path.insert(0, str(APPS))
import serie_motore as SM  # noqa: E402

# 14 settimane di martedì, poi il passaggio: 14 (lun), 16, 21 (lun, unico), 28 (lun), 30
ASOF = [date(2026, 9, 1) + timedelta(7 * i) for i in range(15)] + [
    date(2026, 12, d) for d in (14, 16, 21, 28, 30)]


def bronze(asof, colonna=True) -> pl.DataFrame:
    campi = ("open_interest", "nc_long", "nc_short", "nc_spread", "comm_long", "comm_short",
             "nonrept_long", "nonrept_short")
    righe = [{"timestamp": datetime(a.year, a.month, a.day, 20, tzinfo=timezone.utc), "report_date": a,
              "cftc_code": "088691", "market_name": "GOLD", **{c: 1000 for c in campi},
              "nc_long": 1000 + i * i, "symbol": "GC", "cftc_created_at": None} for i, a in enumerate(asof)]
    df = pl.DataFrame(righe, schema={**SCHEMA, "symbol": pl.Utf8}, orient="row")
    return df if colonna else df.drop("cftc_created_at")


def test_il_gold_dello_script_vero_e_settimanale(tmp_path):
    write_deltalake(str(tmp_path / "bronze" / "cftc_cot"), bronze(ASOF).to_arrow(), partition_by=["symbol"])
    subprocess.run([sys.executable, str(APPS / "historical" / "cot_positioning.py")], check=True, cwd=PROGETTO,
                   env={**os.environ, "DATALAKE_DATA_ROOT": str(tmp_path), "PYTHONPATH": str(PROGETTO / "src")},
                   capture_output=True)
    silver = pl.read_delta(str(tmp_path / "silver" / "cftc_cot"))
    gold = pl.read_delta(str(tmp_path / "gold" / "cot_positioning" / "1w")).sort("report_date")
    assert silver.height == len(ASOF)                                   # il lunedì resta nel silver
    assert gold["report_date"].to_list() == [a for a in ASOF if a not in (date(2026, 12, 14), date(2026, 12, 28))]
    assert "cftc_created_at" not in gold.columns
    netto = {r["report_date"]: r["nc_net"] for r in silver.iter_rows(named=True)}
    g = {r["report_date"]: r for r in gold.iter_rows(named=True)}
    assert g[date(2026, 12, 16)]["nc_net_chg"] == netto[date(2026, 12, 16)] - netto[date(2026, 12, 8)]
    assert g[date(2026, 12, 21)]["nc_net_chg"] == netto[date(2026, 12, 21)] - netto[date(2026, 12, 16)]
    prima = [netto[a] for a in gold["report_date"].to_list() if a < date(2026, 12, 16)]
    media = sum(prima) / len(prima)
    std = (sum((x - media) ** 2 for x in prima) / (len(prima) - 1)) ** 0.5
    assert g[date(2026, 12, 16)]["z26"] == pytest.approx((netto[date(2026, 12, 16)] - media) / std)
    assert g[date(2026, 12, 16)]["pct_rank_26"] == 100


def test_la_regola_e_una_sola():
    assert SM.COT.tiene is tiene


def ny(mese, giorno, ora, minuto=0, anno=2026):
    return datetime(anno, mese, giorno, ora, minuto, tzinfo=SM.NEW_YORK)


@pytest.mark.parametrize("adesso,atteso", [
    (ny(11, 20, 15, 0), date(2026, 11, 10)),     # venerdì prima dell'uscita; 10/11 uscito il 16
    (ny(11, 20, 16, 0), date(2026, 11, 17)),
    (ny(11, 27, 18, 0), date(2026, 11, 17)),     # Ringraziamento: esce lunedì 30
    (ny(11, 30, 16, 0), date(2026, 11, 24)),
    (ny(12, 16, 20, 0), date(2026, 12, 8)),      # il lunedì 14 uscito mercoledì non conta
    (ny(12, 18, 15, 0), date(2026, 12, 8)),
    (ny(12, 18, 16, 0), date(2026, 12, 16)),
    (ny(12, 23, 16, 0), date(2026, 12, 21)),     # la settimana senza rapporto del mercoledì
    (ny(12, 30, 20, 0), date(2026, 12, 21)),     # il 28 (lunedì) non conta
    (ny(1, 4, 15, 0, 2027), date(2026, 12, 21)),  # Capodanno: esce lunedì 4
    (ny(1, 4, 16, 0, 2027), date(2026, 12, 30)),
])
def test_rapporto_atteso(adesso, atteso):
    assert SM.ultima_asof_disponibile(adesso) == atteso


def test_il_desk_non_e_fermo_con_una_rilevazione_di_lunedi(monkeypatch):
    sys.path.insert(0, str(APPS / "cot_desk"))
    import sync

    monkeypatch.setattr(sync, "latest_expected_report_date", lambda now=None: date(2023, 7, 4))   # martedì festivo
    monkeypatch.setattr(sync.store, "newest_by_symbol", lambda: {t: date(2023, 7, 3) for t in sync.INSTRUMENTS})
    assert sync.data_status()["current"]
    monkeypatch.setattr(sync.store, "newest_by_symbol", lambda: {t: date(2023, 6, 27) for t in sync.INSTRUMENTS})
    assert not sync.data_status()["current"]


def test_created_at_nel_bronze_senza_toccare_le_righe_vecchie(tmp_path, monkeypatch):
    percorso = str(tmp_path / "cftc_cot")
    write_deltalake(percorso, bronze(ASOF[:3], colonna=False).to_arrow(), partition_by=["symbol"])
    c = CFTCCOTConnector()
    visto = {}

    def get(params):
        visto.update(params)
        return [{"report_date_as_yyyy_mm_dd": "2026-12-16T00:00:00.000", ":created_at": "2026-12-18T20:30:05.123Z"},
                {"report_date_as_yyyy_mm_dd": "2026-12-21T00:00:00.000"}]

    monkeypatch.setattr(c, "_get", get)
    df = c.fetch("088691", datetime(2026, 12, 1, tzinfo=timezone.utc), datetime(2027, 1, 1, tzinfo=timezone.utc))
    assert visto["$select"] == "*,:created_at"
    assert df["cftc_created_at"].to_list() == [datetime(2026, 12, 18, 20, 30, 5, 123000, tzinfo=timezone.utc), None]
    write_deltalake(percorso, df.with_columns(pl.lit("GC").alias("symbol")).to_arrow(), mode="append",
                    partition_by=["symbol"], schema_mode="merge")
    dopo = pl.read_delta(percorso).sort("report_date")
    assert dopo.height == 5 and dopo["cftc_created_at"].null_count() == 4


def test_un_caricamento_in_ritardo_si_segnala():
    asof = date(2029, 3, 6)                                          # settimana qualunque, non in tabella
    assert SM.ritardo_cot(asof, ny(3, 9, 15, 31, 2029)) is None
    assert SM.ritardo_cot(asof, None) is None
    assert "2029-03-13" in SM.ritardo_cot(asof, ny(3, 13, 15, 30, 2029))
    assert SM.ritardo_cot(date(2026, 12, 14), ny(12, 30, 15, 30)) is None      # lunedì fuori serie


@pytest.mark.parametrize("asof,uscita", [                       # le cinque feste del calendario CFTC 2027
    (date(2026, 12, 30), date(2027, 1, 4)),
    (date(2027, 6, 16), date(2027, 6, 21)),
    (date(2027, 11, 10), date(2027, 11, 15)),
    (date(2027, 11, 24), date(2027, 11, 29)),
    (date(2027, 12, 22), date(2027, 12, 27)),
])
def test_feste_2027_il_rapporto_del_mercoledi_esce_il_lunedi(asof, uscita):
    quando, tipo = SM.disponibile_cot(asof)
    assert (quando, tipo) == (datetime(uscita.year, uscita.month, uscita.day, 15, 30, tzinfo=SM.NEW_YORK), "stimata")
    assert SM.COT.tiene(asof) and SM.ultima_asof_disponibile(quando) == asof
    assert SM.ultima_asof_disponibile(quando - timedelta(minutes=1)) < asof


def test_il_sync_vede_il_rapporto_del_4_gennaio_solo_dopo_l_uscita(monkeypatch):
    sys.path.insert(0, str(APPS / "cot_desk"))
    import sync

    monkeypatch.setattr(sync.store, "newest_by_symbol", lambda: {t: date(2026, 12, 21) for t in sync.INSTRUMENTS})
    atteso = sync.latest_expected_report_date
    for quando, asof, fermo in ((ny(1, 4, 15, 0, 2027), date(2026, 12, 21), False),
                                (ny(1, 4, 17, 0, 2027), date(2026, 12, 30), True)):    # un'ora di margine
        monkeypatch.setattr(sync, "latest_expected_report_date", lambda now=None, q=quando: atteso(q))
        stato = sync.data_status()
        assert (stato["expected"], stato["current"]) == (asof.isoformat(), not fermo)


@pytest.mark.parametrize("lunedi", [date(2027, 1, 18), date(2027, 2, 15), date(2027, 5, 31), date(2027, 7, 5),
                                    date(2027, 9, 6), date(2027, 10, 11)])
def test_con_un_lunedi_festivo_il_martedi_si_scarta(lunedi):
    assert not tiene(lunedi) and not tiene(lunedi + timedelta(1))
    assert tiene(lunedi + timedelta(2))
    assert tiene(lunedi + timedelta(8))                             # il martedì dopo, senza festa: non è toccato


def test_il_martedi_che_sostituisce_un_mercoledi_festivo_si_tiene():
    mercoledi = date(2029, 7, 4)
    assert mercoledi in SM.festivi_federali(2029) and tiene(mercoledi - timedelta(1))
    assert tiene(date(2023, 7, 4)) and tiene(date(2026, 10, 13))    # prima del 14/12/2026 nulla cambia


def test_due_righe_nella_stessa_settimana_si_scrivono_nel_log(tmp_path):
    asof = [date(2027, 3, 9), date(2027, 3, 10), date(2027, 3, 17)]      # un martedì e un mercoledì, senza feste
    assert len(settimane_doppie(asof)) == 1 and "2027-03-08" in settimane_doppie(asof)[0]
    assert settimane_doppie(asof[1:] + [date(2026, 12, 1), date(2026, 12, 2)]) == []
    assert SM.COT.avvisi is settimane_doppie
    write_deltalake(str(tmp_path / "bronze" / "cftc_cot"), bronze(ASOF + asof).to_arrow(), partition_by=["symbol"])
    env = {**os.environ, "DATALAKE_DATA_ROOT": str(tmp_path), "PYTHONPATH": str(PROGETTO / "src")}
    for script in ("cot_positioning.py", "genera_serie.py"):
        p = subprocess.run([sys.executable, str(APPS / "historical" / script)], cwd=PROGETTO, env=env,
                           capture_output=True, text=True)
        assert "settimana del 2027-03-08 con più rilevazioni" in p.stdout, (script, p.stdout, p.stderr)
