"""Le serie esterne per il motore del Lab (applications/serie_motore.py, historical/genera_serie.py)."""
import csv
import dataclasses
import importlib.util
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
import pytest

from datalake import raccolta

APPS = Path(__file__).resolve().parents[1] / "applications"
sys.path.insert(0, str(APPS))
import serie_motore as SM  # noqa: E402

spec = importlib.util.spec_from_file_location("genera_serie", APPS / "historical" / "genera_serie.py")
G = importlib.util.module_from_spec(spec)
spec.loader.exec_module(G)


def gold(tmp_path, date_, simboli=("ES", "NQ", "CL_NYMEX", "GC", "BTC"), nc=100):
    codici = {c.symbol: c.cftc_code for c in SM.COT_INSTRUMENTS}
    righe = [{"symbol": s, "cftc_code": codici[s], "report_date": d, "nc_long": nc + i, "nc_short": 50}
             for s in simboli for i, d in enumerate(date_)]
    pl.DataFrame(righe).write_delta(str(tmp_path / SM.COT.tabella), mode="overwrite")


def leggi(p):
    with open(p, newline="") as f:
        return {r["asof"]: r for r in csv.DictReader(f)}


def test_il_mapping_rimanda_a_cot_instruments():
    codici = {c.symbol: c.cftc_code for c in SM.COT_INSTRUMENTS}
    assert set(SM.COT.chiavi) == {"ES", "NQ", "CL", "GC", "BTCUSDT"}
    for k in SM.COT.chiavi.values():
        assert k["cftc_code"] == codici[k["symbol"]]


def test_la_raccolta_serve_e_genera_le_serie_dichiarate():
    for nome in SM.nomi_file():
        assert raccolta.nome_ammesso(nome)
    assert raccolta.nome_ammesso("NQ_flip.csv") and raccolta.nome_ammesso("BTCUSDT_1min.csv")
    assert not raccolta.nome_ammesso("YM_cot.csv")
    for s in SM.SERIE:                               # il generatore è l'ultimo passo del lavoro della sorgente
        ultimo = raccolta.PER_ID[s.lavoro].passi[-1]
        assert ultimo[0].endswith("genera_serie.py") and s.nome in ultimo[1:]


@pytest.mark.parametrize("asof,disponibile,tipo", [
    (date(2023, 11, 21), "2023-11-27 15:30", "verificata"),     # Ringraziamento
    (date(2023, 1, 31), "2023-02-24 15:30", "verificata"),      # ION
    (date(2025, 9, 30), "2025-11-19 15:30", "verificata"),      # chiusura del governo
    (date(2023, 7, 3), "2023-07-07 15:30", "nominale"),         # rilevazione di lunedì: venerdì, non lunedì + 3
    (date(2023, 5, 30), "2023-06-02 15:30", "nominale"),        # il Memorial Day (lunedì) non sposta
    (date(2029, 11, 20), "2029-11-27 15:30", "stimata"),        # festa non in tabella: due giorni lavorativi dopo
    (date(2027, 12, 29), "2028-01-04 15:30", "stimata"),        # Capodanno di sabato, osservato il 31/12
])
def test_disponibilita(asof, disponibile, tipo):
    t, k = SM.disponibile_cot(asof)
    assert (t.strftime("%Y-%m-%d %H:%M"), k) == (disponibile, tipo)


def test_la_tabella_non_anticipa_mai_il_dato():
    righe = list(csv.DictReader(open(SM.ECCEZIONI / "cot.csv", encoding="utf-8")))
    for r in righe:
        assert r["disponibile_et"][:10] > r["asof"] and r["fonte"].startswith("https://")
    assert len(SM.eccezioni(SM.ECCEZIONI / "cot.csv")) == len(righe)


def test_genera_ora_di_chicago_asof_eta(tmp_path):
    gold(tmp_path, [date(2019, 10, 29), date(2023, 11, 14), date(2023, 11, 21)])
    assert G.genera(SM.COT, tmp_path) == []
    out = leggi(tmp_path / "multicharts" / "GC_cot.csv")
    assert list(out) == ["20231114", "20231121"]                 # prima di `dal` non entra
    assert out["20231121"] == {"date": "20231127", "time": "1430", "asof": "20231121", "nc_long": "102",
                               "nc_short": "50", "eta_max_giorni": "14"}
    assert not list((tmp_path / "multicharts").glob("*.parziale"))


def test_dal_semisettimanale_la_serie_resta_settimanale(tmp_path):
    gold(tmp_path, [date(2026, 12, 8), date(2026, 12, 14), date(2026, 12, 16), date(2026, 12, 28)])
    assert G.genera(SM.COT, tmp_path) == []
    assert list(leggi(tmp_path / "multicharts" / "ES_cot.csv")) == ["20261208", "20261216"]


def test_un_errore_non_rovina_il_csv_buono(tmp_path):
    d = [date(2023, 11, 14), date(2023, 11, 21)]
    gold(tmp_path, d)
    assert G.genera(SM.COT, tmp_path) == []
    buono = (tmp_path / "multicharts" / "GC_cot.csv").read_bytes()
    gold(tmp_path, d[:1])                                        # sorgente tornata indietro
    errori = G.genera(SM.COT, tmp_path)
    assert len(errori) == 5 and "perderebbe" in errori[0]
    assert (tmp_path / "multicharts" / "GC_cot.csv").read_bytes() == buono
    gold(tmp_path, d + [d[1]])                                   # doppioni
    assert "doppie" in G.genera(SM.COT, tmp_path)[0]
    gold(tmp_path, d, simboli=("ES",))                           # un simbolo manca: gli altri vanno avanti
    errori = G.genera(SM.COT, tmp_path)
    assert len(errori) == 4 and not any(e.startswith("ES_") for e in errori)
    assert (tmp_path / "multicharts" / "GC_cot.csv").read_bytes() == buono


def test_senza_disponibilita_o_eta_non_si_genera(tmp_path):
    gold(tmp_path, [date(2023, 11, 14)])
    for campo in ({"disponibilita": None}, {"eta_max_giorni": 0}):
        assert "non si genera" in G.genera(dataclasses.replace(SM.COT, **campo), tmp_path)[0]
    with pytest.raises(TypeError):
        SM.Serie(nome="x", tabella="t", asof="d", chiavi={}, colonne=(), eta_max_giorni=1, dal=date(2020, 1, 1),
                 lavoro="x", fonte="x")


def test_mai_disponibile_prima_della_data_e_mai_due_rilasci_nello_stesso_minuto(tmp_path):
    d = [date(2023, 11, 7), date(2023, 11, 14)]
    gold(tmp_path, d)
    stesso = lambda a: (datetime(2023, 11, 20, 15, 30, tzinfo=SM.NEW_YORK), "verificata")
    assert G.genera(dataclasses.replace(SM.COT, disponibilita=stesso), tmp_path) == []
    assert [r["time"] for r in leggi(tmp_path / "multicharts" / "GC_cot.csv").values()] == ["1430", "1431"]
    presto = lambda a: (datetime(a.year, a.month, a.day, 15, 30, tzinfo=SM.NEW_YORK), "verificata")
    assert "non dopo la data" in G.genera(dataclasses.replace(SM.COT, disponibilita=presto), tmp_path)[0]


def test_natale_2026_tiene_il_lunedi_senza_secondo_rapporto(tmp_path):
    d = [date(2026, 12, 16), date(2026, 12, 21), date(2026, 12, 28), date(2026, 12, 30)]
    gold(tmp_path, d)
    assert G.genera(SM.COT, tmp_path) == []
    out = leggi(tmp_path / "multicharts" / "GC_cot.csv")
    assert list(out) == ["20261216", "20261221", "20261230"]
    asof = [datetime.strptime(a, "%Y%m%d") for a in out]
    rilasci = [datetime.strptime(r["date"], "%Y%m%d") for r in out.values()]
    assert max((b - a).days for a, b in zip(asof, asof[1:])) <= 10              # MaxGapGiorni della strategia
    assert max((b - a).days for a, b in zip(rilasci, rilasci[1:])) <= SM.COT.eta_max_giorni


def test_il_connettore_timbra_le_due_uscite_settimanali(monkeypatch):
    from datalake.bronze.connectors.cftc_cot import CFTCCOTConnector

    c = CFTCCOTConnector()
    asof = ["2026-12-08", "2026-12-14", "2026-12-16", "2026-12-29"]
    monkeypatch.setattr(c, "_get", lambda p: [{"report_date_as_yyyy_mm_dd": a + "T00:00:00.000"} for a in asof])
    # il giro «COT» del sabato 19/12 alle 09:00 di Roma: il rapporto di mercoledì 16 c'è già
    df = c.fetch("088691", datetime(2026, 12, 1, tzinfo=timezone.utc), datetime(2026, 12, 19, 8, tzinfo=timezone.utc))
    assert [(str(r["report_date"]), r["timestamp"].strftime("%m-%d %H:%M")) for r in df.iter_rows(named=True)] == [
        ("2026-12-08", "12-11 20:30"), ("2026-12-14", "12-16 20:30"), ("2026-12-16", "12-18 20:30")]
