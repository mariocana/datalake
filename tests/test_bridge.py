"""Le barre di MultiCharts dal bridge: lo sha controllato, il recente che fa partire il lavoro, lo storico riesportato
che aspetta «sostituisci»."""
import gzip
import hashlib
import io
import json

import pytest

from datalake import bridge, raccolta


@pytest.fixture
def finto(tmp_path, monkeypatch):
    monkeypatch.setenv("BRIDGE_URL", "http://bridge")
    monkeypatch.setenv("BRIDGE_TOKEN", "m" * 40)
    monkeypatch.setattr(raccolta, "MC_DIR", tmp_path / "multicharts")
    monkeypatch.setattr(bridge, "STATO", tmp_path / "raccolta" / "bridge.json")
    sul_bridge, lavori = {}, []

    def apri(percorso, timeout=60):
        if percorso == "/barre":
            return io.BytesIO(json.dumps({"barre": [
                {"nome": n, "sha256": sha, "byte": len(raw), "caricato_il": "2026-12-05T10:00:00+00:00"}
                for n, (raw, sha) in sul_bridge.items()]}).encode())
        raw, _ = sul_bridge[percorso.split("/")[-1]]
        return io.BytesIO(gzip.compress(raw))

    def metti(nome, raw, sha=None):
        sul_bridge[nome] = (raw, sha or hashlib.sha256(raw).hexdigest())

    monkeypatch.setattr(bridge, "_apri", apri)
    monkeypatch.setattr(raccolta, "avvia", lambda id_, modo="", origine="", attendi=False: lavori.append((id_, modo, origine)))
    monkeypatch.setattr(raccolta, "esito", lambda id_: "ok")
    return metti, lavori


def test_il_recente_fa_partire_il_lavoro(finto):
    metti, lavori = finto
    metti("NQ_recent.csv", b"date,time\n20261204,1701\n")
    metti("XX_recent.csv", b"x\n")                                   # non è in MC_FILES: non si prende
    r = bridge.giro()
    assert r["arrivati"] == ["NQ_recent.csv"] and r["saltati"] == ["XX_recent.csv"] and r["errore"] is None
    assert (raccolta.MC_DIR / "NQ_recent.csv").read_bytes() == b"date,time\n20261204,1701\n"
    assert lavori == [("multicharts", "", "bridge")]
    assert bridge.giro()["arrivati"] == [] and len(lavori) == 1      # niente di nuovo, niente lavoro


def test_lo_sha_che_non_torna(finto):
    metti, lavori = finto
    metti("GC_recent.csv", b"a\n", sha="0" * 64)
    r = bridge.giro()
    assert "lo sha non torna" in r["errore"] and not (raccolta.MC_DIR / "GC_recent.csv").exists() and lavori == []
    assert not list(raccolta.MC_DIR.glob(".*"))                       # niente file a metà


def test_lo_storico(finto):
    metti, lavori = finto
    metti("ES_1min.csv", b"date,time\n20200102,1701\n")
    bridge.giro()                                                     # la prima volta: lavoro normale
    metti("ES_1min.csv", b"date,time\n20200102,1701\n20200102,1702\n")
    bridge.giro()                                                     # solo cresciuto: lavoro normale
    assert len(lavori) == 2 and bridge.stato()["da_sostituire"] == []
    metti("ES_1min.csv", b"date,time\n20200102,1701,riaggiustato\n")  # riesportato dopo un rollover
    metti("ES_recent.csv", b"date,time\n20261204,1701\n")
    r = bridge.giro()
    assert (raccolta.MC_DIR / "ES_1min.csv").read_bytes().endswith(b"riaggiustato\n")   # il motore lo usa subito
    assert bridge.stato()["da_sostituire"] == ["ES_1min.csv"] and "sostituisci" in r["lavoro"] and len(lavori) == 2
    bridge.sostituiti()                                               # «sostituisci» andato bene
    assert bridge.stato()["da_sostituire"] == []


def test_senza_bridge(monkeypatch):
    monkeypatch.delenv("BRIDGE_URL", raising=False)
    assert not bridge.configurato() and not bridge.stato()["configurato"]


def test_lo_scaricamento_interrotto(finto, monkeypatch):
    metti, lavori = finto
    metti("NQ_1min.csv", b"date,time\n20200102,1701\n")
    vero = bridge._apri

    def interrotto(percorso, timeout=60):
        if percorso == "/barre":
            return vero(percorso, timeout)
        return io.BytesIO(gzip.compress(b"date,time\n" * 1000)[:50])  # il gzip si ferma a metà
    monkeypatch.setattr(bridge, "_apri", interrotto)
    r = bridge.giro()
    assert "interrotto" in r["errore"] and lavori == []
    assert not list(raccolta.MC_DIR.iterdir())                       # né il file né il temporaneo
    monkeypatch.setattr(bridge, "_apri", vero)
    assert bridge.giro()["arrivati"] == ["NQ_1min.csv"]              # al giro dopo arriva
