"""NQ_flip.csv dal pacchetto OFB: il gamma flip 0DTE di NDX al minuto, per il motore del Lab.

    python ofb_flip.py <ofb_gex.bin> <NQ_flip.csv> [dal AAAAMMGG] [al AAAAMMGG]

Colonne: date,time (Chicago, ora di CHIUSURA del minuto, come le barre MultiCharts), distanza, flip_ndx,
scarto. `distanza` = flip meno prezzo, in punti: la strategia ricostruisce il livello sul suo prezzo come
close + distanza. È indispensabile perché il sorgente è sul contratto non rettificato e le barre del motore
sono un continuous back-adjusted.

Formato di ofb_gex.bin (ricavato dai byte il 14/12/2026): testata di 16 byte `1GBF`, versione, n, 128;
record di 2192 byte: int64 AAAAMMGGhhmmss (New York), 17 double, 128 voci da 16 byte. Fra i double: 8 =
scarto NQ - NDX, 10 = gamma flip (NDX), 13 = prezzo (13 + 8 = close NQ di OFB, verificato al centesimo).
Il flip esiste dal 28/03/2023. Default fino al 31/12/2024: la ricerca non usa dati dal 2025.
"""
import csv
import datetime as dt
import struct
import sys

RECORD = 2192


def converti(sorgente: str, destinazione: str, dal: int = 20230328, al: int = 20241231) -> int:
    n_scritti = 0
    with open(sorgente, "rb") as f, open(destinazione, "w", newline="") as g:
        magic, versione, n, _ = struct.unpack("<4sIII", f.read(16))
        if magic != b"1GBF" or versione != 5:
            raise SystemExit(f"{sorgente}: formato non previsto ({magic!r}, versione {versione})")
        w = csv.writer(g, lineterminator="\n")
        w.writerow(["date", "time", "distanza", "flip_ndx", "scarto"])
        for _i in range(n):
            r = f.read(RECORD)
            ts = struct.unpack_from("<q", r)[0]
            if not dal <= ts // 1000000 <= al:
                continue
            d = struct.unpack_from("<17d", r, 8)
            scarto, flip, prezzo = d[8], d[10], d[13]
            if flip != flip or prezzo != prezzo or scarto != scarto:       # NaN: minuto senza flip
                continue
            # New York -> Chicago: sempre un'ora (stesse regole di ora legale)
            t = dt.datetime.strptime(str(ts), "%Y%m%d%H%M%S") - dt.timedelta(hours=1)
            w.writerow([t.strftime("%Y%m%d"), t.strftime("%H%M"), f"{flip - prezzo:.2f}", f"{flip:.2f}", f"{scarto:.2f}"])
            n_scritti += 1
    return n_scritti


if __name__ == "__main__":
    a = sys.argv[1:]
    print(converti(a[0], a[1], *map(int, a[2:4])), "minuti scritti in", a[1])
