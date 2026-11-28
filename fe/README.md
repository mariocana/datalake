# fe — la pagina unica del laboratorio

Un server, una pagina, le schede in alto:

| scheda | da dove viene |
|---|---|
| Dati | datalake: tabelle, grafici, workflow (l'app React in `web/`) |
| COT, Equity | i desk di datalake (`datalake/applications/`), montati sotto `/cot` e `/equity` |

```bash
./start_frontends.sh
```

da `datalake/`: compila la shell se serve, avvia il server, apre
http://127.0.0.1:8000.

## Come è fatto

- `server.py` prende l'app FastAPI di datalake (le sue `/api/...` e i desk COT ed
  Equity) e serve
  la shell compilata. Gira nell'ambiente poetry di datalake
  (`poetry install --with dashboard,desk`).
- `web/` è la shell React. Chiede a `/api/apps` quali schede esistono e tiene
  montata ogni scheda una volta aperta, così non perde lo stato.

## Il bridge Hyperliquid

Non passa più da qui (28/11/2026): ha la sua pagina di controllo (`hyperliquid-bridge/hlbridge/ui/`),
si apre dal suo indirizzo su Railway.

## Il desk di ricerca

Non passa più da qui (28/11/2026): la sua pagina sta in `research-engine/src/ricerca/pagina.py`,
si apre con `cd research-engine && poetry run ricerca pagina` (http://127.0.0.1:8001).
