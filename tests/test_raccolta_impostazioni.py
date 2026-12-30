"""Le impostazioni di ogni fonte (strumenti, date...) cambiate dalla scheda Raccolta, e i gruppi."""
import json

import pytest
from fastapi.testclient import TestClient

from datalake import raccolta


@pytest.fixture
def cartella(tmp_path, monkeypatch):
    monkeypatch.setattr(raccolta, "IMPOSTAZIONI", tmp_path / "impostazioni.json")
    monkeypatch.setattr(raccolta, "ORARI", tmp_path / "orari.json")
    monkeypatch.setattr(raccolta, "STATO", tmp_path / "stato.json")
    return tmp_path


def test_ogni_fonte_ha_un_gruppo_e_valori_di_partenza_validi():
    for lav in raccolta.LAVORI:
        assert lav.gruppo in raccolta.GRUPPI, lav.id
        for c in lav.campi:
            assert c.tipo in raccolta.TIPI, (lav.id, c.chiave)
            assert raccolta._valida(c, c.predefinito) == c.predefinito, (lav.id, c.chiave)


def test_di_partenza_quelli_di_symbols(cartella):
    import symbols
    assert raccolta.impostazioni("fred") == {"serie": symbols.FRED_SERIES, "inizio": "2010-01-01"}
    assert raccolta.impostazioni("binance")["simboli"] == symbols.TOP10


def test_salva_solo_quello_che_cambia(cartella):
    v = raccolta.imposta_impostazioni("fred", {"serie": " DGS10, DFF ,DGS10", "inizio": "2015-01-01"})
    assert v == {"serie": ["DGS10", "DFF"], "inizio": "2015-01-01"}
    assert json.loads(raccolta.IMPOSTAZIONI.read_text()) == {"fred": {"serie": ["DGS10", "DFF"], "inizio": "2015-01-01"}}
    raccolta.imposta_impostazioni("fred", {"inizio": "2010-01-01"})            # di nuovo quello di partenza
    assert json.loads(raccolta.IMPOSTAZIONI.read_text()) == {}
    assert raccolta.impostazioni("fred")["inizio"] == "2010-01-01"


def test_scelta_nell_ordine_delle_opzioni_e_almeno_una(cartella):
    assert raccolta.imposta_impostazioni("dukascopy", {"strumenti": ["WTI", "EURUSD"]})["strumenti"] == ["EURUSD", "WTI"]
    with pytest.raises(ValueError, match="almeno uno"):
        raccolta.imposta_impostazioni("dukascopy", {"strumenti": []})
    with pytest.raises(ValueError, match="WHEAT"):           # Dukascopy non ha il grano
        raccolta.imposta_impostazioni("dukascopy", {"strumenti": ["WHEAT"]})


@pytest.mark.parametrize("valori, errore", [
    ({"inizio": "01/01/2020"}, "AAAA-MM-GG"),
    ({"query_id": "abc"}, "numero"),
    ({"query_id": -1}, "negativo"),
    ({"boh": 1}, "non previsti"),
])
def test_valori_sbagliati_non_salvano_niente(cartella, valori, errore):
    with pytest.raises(ValueError, match=errore):
        raccolta.imposta_impostazioni("dune", valori)
    assert not raccolta.IMPOSTAZIONI.exists()


def test_un_valore_salvato_che_non_vale_piu_torna_di_partenza(cartella):
    raccolta.IMPOSTAZIONI.write_text(json.dumps({"capital": {"strumenti": ["TOLTO"], "inizio": "2026-06-01"}}))
    v = raccolta.impostazioni("capital")
    assert v["strumenti"] == raccolta._CAPITAL_DI_PARTENZA and v["inizio"] == "2026-06-01"


def test_api(cartella):
    from datalake import servizio
    c = TestClient(servizio.app)
    e = c.get("/api/raccolta").json()
    assert e["gruppi"] == raccolta.GRUPPI
    fred = next(l for l in e["lavori"] if l["id"] == "fred")
    assert fred["gruppo"] == "Fondamentali" and [k["nome"] for k in fred["chiavi"]] == ["FRED_API_KEY"]
    assert [f["chiave"] for f in fred["campi"]] == ["serie", "inizio"]
    r = c.put("/api/raccolta/weather/impostazioni", json={"valori": {"stati": ["KS", "OK"]}})
    assert r.status_code == 200 and r.json()["stati"] == ["KS", "OK"]
    meteo = next(l for l in c.get("/api/raccolta").json()["lavori"] if l["id"] == "weather")
    assert next(f for f in meteo["campi"] if f["chiave"] == "stati")["cambiato"] is True
    assert c.put("/api/raccolta/weather/impostazioni", json={"valori": {"stati": []}}).status_code == 400
    assert c.put("/api/raccolta/boh/impostazioni", json={"valori": {}}).status_code == 404


def test_data_utc():
    d = raccolta.data_utc("2020-01-02")
    assert (d.year, d.month, d.day, d.hour, d.utcoffset().total_seconds()) == (2020, 1, 2, 0, 0)
