"""Gli orari della raccolta scelti dalla scheda Raccolta: automatico o no, giorni e ora per ogni fonte."""
from datetime import datetime

import pytest
from fastapi.testclient import TestClient

from datalake import raccolta

ROMA = raccolta.ROMA


@pytest.fixture
def orari(tmp_path, monkeypatch):
    monkeypatch.setattr(raccolta, "ORARI", tmp_path / "orari.json")
    monkeypatch.setattr(raccolta, "STATO", tmp_path / "stato.json")
    return tmp_path


def lun(h, m=0):
    return datetime(2026, 11, 30, h, m, tzinfo=ROMA)          # un lunedì


def test_di_partenza_quelli_del_codice(orari):
    assert raccolta.orario(raccolta.PER_ID["earnings"]) == {"automatico": True, "giorni": [0, 1, 2, 3, 4],
                                                             "ora": "07:45", "modificato": None}
    mc = raccolta.orario(raccolta.PER_ID["multicharts"])     # senza orario: spento, con un'ora proposta
    assert mc["automatico"] is False and mc["ora"] == "08:00"
    assert "earnings" in raccolta.da_fare(lun(9), {}) and "multicharts" not in raccolta.da_fare(lun(9), {})


def test_spento_non_parte_acceso_si(orari, monkeypatch):
    monkeypatch.setattr(raccolta, "datetime", _Orologio(lun(6)))
    raccolta.imposta_orario("earnings", False, [0, 1, 2, 3, 4], "07:45")
    raccolta.imposta_orario("multicharts", True, [0], "08:30")
    assert "earnings" not in raccolta.da_fare(lun(9), {})
    assert "multicharts" not in raccolta.da_fare(lun(8, 29), {})
    assert "multicharts" in raccolta.da_fare(lun(8, 30), {})
    assert "multicharts" not in raccolta.da_fare(lun(9), {"multicharts": "2026-11-30"})      # già partito oggi
    assert "multicharts" not in raccolta.da_fare(datetime(2026, 12, 1, 9, tzinfo=ROMA), {})  # martedì: no


def test_acceso_dopo_l_ora_vale_da_domani(orari, monkeypatch):
    monkeypatch.setattr(raccolta, "datetime", _Orologio(lun(10)))
    raccolta.imposta_orario("cot", True, [0, 1], "08:00")
    assert "cot" not in raccolta.da_fare(lun(10, 1), {})
    assert "cot" in raccolta.da_fare(datetime(2026, 12, 1, 8, tzinfo=ROMA), {})


def test_le_scelte_sbagliate(orari):
    for ora in ("8:00", "24:00", "07:60", "ore 7"):
        with pytest.raises(ValueError, match="HH:MM"):
            raccolta.imposta_orario("cot", True, [5], ora)
    with pytest.raises(ValueError, match="giorni"):
        raccolta.imposta_orario("cot", True, [], "09:00")
    with pytest.raises(ValueError, match="giorni"):
        raccolta.imposta_orario("cot", True, [7], "09:00")
    with pytest.raises(KeyError):
        raccolta.imposta_orario("nessuno", True, [5], "09:00")


def test_api(orari, monkeypatch):
    monkeypatch.setenv("DATALAKE_SCHEDULER", "0")
    monkeypatch.setattr(raccolta, "MC_DIR", orari)
    from datalake import servizio
    c = TestClient(servizio.app)
    r = c.put("/api/raccolta/13f/orario", json={"automatico": False, "giorni": [6, 6], "ora": "05:30"})
    assert r.status_code == 200 and r.json()["giorni"] == [6] and r.json()["automatico"] is False
    assert c.put("/api/raccolta/13f/orario", json={"automatico": True, "giorni": [6], "ora": "5"}).status_code == 400
    assert c.put("/api/raccolta/boh/orario", json={"automatico": True, "giorni": [6], "ora": "05:00"}).status_code == 404
    e = c.get("/api/raccolta").json()
    assert e["pianificatore"] is False                       # in locale: spento, tutto a mano
    o = next(x for x in e["lavori"] if x["id"] == "13f")["orario"]
    assert (o["automatico"], o["giorni"], o["ora"]) == (False, [6], "05:30") and o["modificato"]


class _Orologio:
    """datetime con un now() fermo: per la data di modifica."""

    def __init__(self, adesso):
        self.adesso = adesso

    def now(self, tz=None):
        return self.adesso

    def __getattr__(self, k):
        return getattr(datetime, k)
