"""Il GET dei CSV di MultiCharts, che il Lab usa per il motore."""
import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("DATALAKE_SCHEDULER", "0")
    from datalake import raccolta, servizio
    monkeypatch.setattr(raccolta, "MC_DIR", tmp_path)
    (tmp_path / "NQ_1min.csv").write_text("date,time,open,high,low,close,volume\n20240102,1701,1,2,0.5,1.5,10\n")
    return TestClient(servizio.app)


def test_scarica_il_csv(client):
    r = client.get("/api/raccolta/multicharts/file/NQ_1min.csv")
    assert r.status_code == 200 and r.text.startswith("date,time") and r.headers["etag"]
    h = client.head("/api/raccolta/multicharts/file/NQ_1min.csv")
    assert h.status_code == 200 and h.headers["content-length"] == str(len(r.content)) and h.headers["etag"] == r.headers["etag"]


def test_nome_non_previsto_o_mancante(client):
    assert client.get("/api/raccolta/multicharts/file/..%2Fsegreto.csv").status_code in (400, 404)
    assert client.get("/api/raccolta/multicharts/file/altro.csv").status_code == 400
    assert client.get("/api/raccolta/multicharts/file/ES_1min.csv").status_code == 404
