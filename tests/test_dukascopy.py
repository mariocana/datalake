"""Lo scarico Dukascopy contro un server finto in locale: lento, 404, 429, 503, file vuoti e rovinati, stop e ripresa."""
import lzma
import struct
import threading
import time
from datetime import date
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import datalake.bronze.ingest as bronze
from datalake import raccolta
from datalake.bronze import dukascopy_sync as sync
from datalake.bronze.connectors.dukascopy import DukascopyOHLCVConnector
from datalake.storage import read_symbol
from symbols import MACRO_INSTRUMENTS

INST = {m.symbol: m for m in MACRO_INSTRUMENTS}
EUR = INST["EURUSD"]
OGGI = date(2024, 3, 1)


def file_bi5(prezzo: int) -> bytes:
    return lzma.compress(b"".join(struct.pack(">IIIIIf", i * 60, prezzo, prezzo, prezzo - 1, prezzo + 1, 1.0)
                                  for i in range(1440)), format=lzma.FORMAT_ALONE)


class Finto:
    """Di ogni (giorno, lato) risponde quello scritto in `casi`: un numero (stato HTTP), "vuoto", "rotto",
    "lento", oppure una lista da consumare un giro alla volta. Il resto è un file buono."""

    def __init__(self):
        self.casi: dict = {}
        self.richieste: list = []
        self.connessioni = 0
        self.prezzo = 108_000
        finto = self

        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self):
                finto.connessioni += 1
                super().setup()

            def log_message(self, *a):
                pass

            def do_GET(self):
                _, sim, y, m, d, nome = self.path.split("/")
                giorno, lato = date(int(y), int(m) + 1, int(d)), nome[:3]
                finto.richieste.append((sim, giorno, lato))
                caso = finto.casi.get((giorno, lato), finto.casi.get(giorno))
                if isinstance(caso, list):
                    caso = caso.pop(0) if caso else None
                stato, corpo = 200, file_bi5(finto.prezzo + (10 if lato == "ASK" else 0))
                if isinstance(caso, int):
                    stato, corpo = caso, b"no"
                elif caso == "vuoto":
                    corpo = b""
                elif caso == "rotto":
                    corpo = corpo[: len(corpo) // 2]
                elif caso == "lento":
                    time.sleep(0.6)
                self.send_response(stato)
                self.send_header("Content-Length", str(len(corpo)))
                if stato == 429:
                    self.send_header("Retry-After", "0.05")
                self.end_headers()
                self.wfile.write(corpo)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), H)
        self.server.handle_error = lambda *a: None
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def connettore(self, **kw):
        base = dict(base_url=self.url, pause=0, backoff=0.01, tries=3, timeout=5)
        return partial(DukascopyOHLCVConnector, **{**base, **kw})

    def giorni(self):
        return sorted({g for _, g, _ in self.richieste})


@pytest.fixture
def finto():
    f = Finto()
    yield f
    f.server.shutdown()
    f.server.server_close()


def gira(finto, tmp_path, inizio, fine, inst=EUR, oggi=OGGI, **kw):
    finto.richieste.clear()
    return sync.sincronizza([inst], inizio, fine, finto.connettore(**kw), root=tmp_path, oggi=oggi)


def barre(sim="EURUSD"):
    return read_symbol(str(bronze.BRONZE_ROOT / sync.TABLE), sim)


def giorni_salvati(sim="EURUSD"):
    df = barre(sim)
    return [] if df is None else sorted(set(df["timestamp"].dt.date().to_list()))


D = [date(2024, 1, n) for n in (8, 9, 10, 11, 12)]      # lun-ven


def test_scarica_salva_e_non_riscarica(lake, finto, tmp_path, capsys):
    assert gira(finto, tmp_path, D[0], D[-1]) == sync.COMPLETO
    df = barre()
    assert df.height == 5 * 1440 and str(df.schema["timestamp"].time_zone) == "UTC"
    assert df["open"][0] == pytest.approx(1.08005) and df["spread_open"][0] == pytest.approx(0.0001)
    assert finto.connessioni <= 2                                    # riusate: 10 file
    assert not list((tmp_path / "cache").rglob("*.bi5"))
    assert gira(finto, tmp_path, D[0], D[-1]) == sync.COMPLETO and finto.richieste == []
    assert "Storico completo" in capsys.readouterr().out


def test_un_giorno_che_fallisce_non_ferma_il_resto_e_si_riprova(lake, finto, tmp_path, capsys):
    finto.casi[D[2]] = 503
    assert gira(finto, tmp_path, D[0], D[-1]) == sync.INCOMPLETO
    assert giorni_salvati() == [D[0], D[1], D[3], D[4]]
    out = capsys.readouterr().out
    assert "MANCANTI 1" in out and "2024-01-10" in out and "STORICO INCOMPLETO" in out
    finto.casi.clear()
    assert gira(finto, tmp_path, D[0], D[-1]) == sync.COMPLETO
    assert finto.giorni() == [D[2]] and giorni_salvati() == D        # solo il buco in mezzo


@pytest.mark.parametrize("caso", [404, "vuoto"])
def test_un_festivo_non_e_un_errore_e_non_si_richiede_piu(lake, finto, tmp_path, caso):
    finto.casi[D[1]] = caso
    assert gira(finto, tmp_path, D[0], D[2]) == sync.COMPLETO
    assert giorni_salvati() == [D[0], D[2]]
    assert gira(finto, tmp_path, D[0], D[2]) == sync.COMPLETO and finto.richieste == []


def test_un_404_su_un_giorno_appena_passato_si_richiede(lake, finto, tmp_path):
    finto.casi[D[1]] = 404
    gira(finto, tmp_path, D[0], D[1], oggi=D[2])
    gira(finto, tmp_path, D[0], D[1], oggi=D[2])
    assert finto.giorni() == [D[1]]


@pytest.mark.parametrize("caso", ["rotto", 404, 500])
def test_un_lato_solo_o_un_file_rovinato_e_mancante(lake, finto, tmp_path, caso):
    finto.casi[(D[1], "ASK")] = caso
    assert gira(finto, tmp_path, D[0], D[2]) == sync.INCOMPLETO
    assert giorni_salvati() == [D[0], D[2]]
    assert len(list((tmp_path / "cache").rglob("*.bi5"))) == 1        # il lato buono resta
    finto.casi.clear()
    assert gira(finto, tmp_path, D[0], D[2]) == sync.COMPLETO
    assert [r[2] for r in finto.richieste] == ["ASK"]


def test_tutti_404_non_passa_per_completo(lake, finto, tmp_path, capsys):
    giorni = sync.trading_days(date(2024, 1, 1), date(2024, 1, 12))
    finto.casi.update({d: 404 for d in giorni})
    assert gira(finto, tmp_path, giorni[0], giorni[-1]) == sync.INCOMPLETO
    assert "non sono festivi" in capsys.readouterr().out
    finto.casi.clear()                                     # non sono rimasti segnati come festivi
    assert gira(finto, tmp_path, giorni[0], giorni[-1]) == sync.COMPLETO
    assert len(giorni_salvati()) == 10


def test_un_rifiuto_sui_giorni_recenti_non_passa_per_completo(lake, finto, tmp_path):
    finto.casi.update({d: 429 for d in D})
    assert gira(finto, tmp_path, D[2], D[4], oggi=date(2024, 1, 13), tries=5) == sync.FALLITO


def test_429_e_lentezza_si_superano(lake, finto, tmp_path):
    finto.casi[(D[0], "BID")] = [429, 429]
    finto.casi[(D[1], "BID")] = ["lento"]
    assert gira(finto, tmp_path, D[0], D[1], timeout=0.3) == sync.COMPLETO
    assert giorni_salvati() == D[:2]


def test_se_il_server_rifiuta_sempre_si_ferma(lake, finto, tmp_path, capsys):
    for d in sync.trading_days(date(2024, 1, 1), date(2024, 2, 20)):
        finto.casi[d] = 429
    assert gira(finto, tmp_path, date(2024, 1, 1), date(2024, 2, 20), tries=5) == sync.FALLITO
    assert len(finto.richieste) <= 10                                 # non 88
    assert "MI FERMO" in capsys.readouterr().out


def test_rete_giu_si_ferma_dopo_dieci_giorni(lake, finto, tmp_path):
    for d in sync.trading_days(date(2024, 1, 1), date(2024, 2, 20)):
        finto.casi[d] = 500
    assert gira(finto, tmp_path, date(2024, 1, 1), date(2024, 2, 20), tries=1) == sync.FALLITO
    assert len(finto.richieste) <= 16


def test_stop_a_meta_e_ripresa(lake, finto, tmp_path, monkeypatch):
    inizio, fine = date(2024, 1, 29), date(2024, 2, 2)                # due mesi
    vero = bronze.save

    def ferma_al_secondo(df, tabella, **kw):
        if df["month"][0] == 2:
            raise KeyboardInterrupt
        vero(df, tabella, **kw)

    monkeypatch.setattr(bronze, "save", ferma_al_secondo)
    with pytest.raises(KeyboardInterrupt):
        gira(finto, tmp_path, inizio, fine)
    assert [d.month for d in giorni_salvati()] == [1, 1, 1]
    monkeypatch.setattr(bronze, "save", vero)
    assert gira(finto, tmp_path, inizio, fine) == sync.COMPLETO
    assert finto.richieste == []                                       # febbraio era in cache
    assert len(giorni_salvati()) == 5 and barre().height == 5 * 1440


def test_una_data_di_inizio_precedente_riempie_prima_dei_dati_salvati(lake, finto, tmp_path):
    assert gira(finto, tmp_path, D[3], D[4]) == sync.COMPLETO
    assert gira(finto, tmp_path, D[0], D[4]) == sync.COMPLETO
    assert finto.giorni() == D[:3] and giorni_salvati() == D


def test_scala_sbagliata_non_entra_in_bronze(lake, finto, tmp_path, capsys):
    finto.prezzo = 145_000                                            # USDJPY: 145,000 con 3 decimali
    assert gira(finto, tmp_path, D[0], D[0], inst=INST["USDJPY"]) == sync.COMPLETO
    assert barre("USDJPY")["open"][0] == pytest.approx(145.005)
    finto.prezzo = 14_500_000
    assert gira(finto, tmp_path, D[1], D[1]) == sync.INCOMPLETO
    assert barre() is None or D[1] not in giorni_salvati()
    assert "fuori scala" in capsys.readouterr().out


def test_le_scale_e_i_valori_di_partenza(tmp_path, monkeypatch):
    assert INST["USDJPY"].price_scale == 1_000
    assert all(INST[s].price_scale == 100_000 for s in ("EURUSD", "GBPUSD", "USDCHF", "AUDUSD", "USDCAD", "NZDUSD"))
    monkeypatch.setattr(raccolta, "IMPOSTAZIONI", tmp_path / "i.json")
    duka = raccolta.impostazioni("dukascopy")
    assert duka == {"strumenti": ["EURUSD", "GBPUSD", "XAUUSD", "SPX500", "WTI"], "inizio": "2026-01-01"}
    assert raccolta.impostazioni("capital")["strumenti"] == ["EURUSD", "GBPUSD", "XAUUSD", "SPX500", "WTI", "WHEAT"]
    nuove = ["USDJPY", "USDCHF", "AUDUSD", "USDCAD", "NZDUSD"]
    v = raccolta.imposta_impostazioni("dukascopy", {"strumenti": nuove, "inizio": "2019-01-01"})
    assert v == {"strumenti": nuove, "inizio": "2019-01-01"}


@pytest.mark.parametrize("codici, atteso, passi", [
    ((0, 0), "ok", 2), ((3, 0), "incompleto", 2), ((3, 1), "errore", 2), ((1, 0), "errore", 1),
])
def test_un_giro_incompleto_fa_girare_silver_e_non_risulta_ok(tmp_path, monkeypatch, codici, atteso, passi):
    monkeypatch.setattr(raccolta, "STATO", tmp_path / "stato.json")
    fatti = tmp_path / "fatti"
    lav = raccolta.Lavoro("prova", "Prova", "", [
        ["-c", f"open({str(fatti)!r},'a').write('x'); raise SystemExit({c})"] for c in codici])
    monkeypatch.setitem(raccolta.PER_ID, "prova", lav)
    assert raccolta.avvia("prova", attendi=True) is None
    assert raccolta.esito("prova") == atteso and len(fatti.read_text()) == passi
