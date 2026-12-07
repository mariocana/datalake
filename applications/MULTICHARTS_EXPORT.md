# Export da MultiCharts (TradeStation) per datalake

Vale per i continui @ES / @NQ / @GC / @CL (`ES_1min.csv`, `NQ_1min.csv`, `GC_1min.csv`, `CL_1min.csv`) e per i singoli
contratti (`ESZ25_1min.csv`, `NQH26_1min.csv`). L'indicatore è
`applications/ExportBars_multicharts.txt`.

## Dal VPS al Mac: il bridge (05/12/2026)

MultiCharts gira sul VPS e scrive in `C:\Dati`. Da lì i CSV arrivano al Mac da soli, attraverso il **bridge**
su Railway (`live-sentinel/bridge`, PIANO-LIVE fase 0a):
- la sentinella sul VPS, ogni ora, carica sul bridge i CSV cambiati (`<SIMBOLO>_1min.csv` solo quando non
  cambia da 10 minuti, cioè a export finito);
- il datalake sul Mac, ogni 10 minuti mentre è acceso, li scarica in `DATA_ROOT/multicharts/`, controlla lo
  sha256 e:
  - per un **recente** (o uno storico che è solo cresciuto) fa partire «Barre MultiCharts» da solo;
  - per uno **storico riesportato** (dopo un rollover) mette il file al suo posto, e il motore del Lab lo usa
    subito, ma bronze/silver/gold aspettano: la scheda Raccolta e la spia BRIDGE dicono "lancia «sostituisci»".

Il caricamento a mano dalla scheda Raccolta resta per le emergenze. Il file deve stare in `C:\Dati` con il nome
esatto (`NQ_1min.csv`, `NQ_recent.csv`, `GC_1min.csv`...): gli altri nomi il bridge non li prende.

## Due export per simbolo

| Uso | Quando | Grafico | File | Sul Mac |
|-----|--------|---------|------|---------|
| **STORICO** | una volta, e dopo ogni rollover (ES/NQ trimestrale, GC ~ogni 2 mesi, CL ogni mese) | @ES / @NQ / @GC / @CL 1 minuto, storia dal 2016 | `ES_1min.csv`, `NQ_1min.csv`, `GC_1min.csv`, `CL_1min.csv` | «sostituisci» in Raccolta (`multicharts.py --replace`, poi `ohlcv_gold.py`) |
| **RECENTE** | sempre aperto (workspace "Export") | @ES / @NQ / @GC / @CL 1 minuto, Format Instrument → Data Range "From date" 2 giorni prima della fine dello storico | `ES_recent.csv`, `NQ_recent.csv`, `GC_recent.csv`, `CL_recent.csv` | da solo, all'arrivo dal bridge (`multicharts.py`: riscrive per intero gli ultimi giorni) |

Per lo storico usa `--replace`, non `--full`: dopo un rollover TradeStation
ricalcola l'aggiustamento all'indietro di tutta la serie, e con `--full` le
righe che c'erano solo nel vecchio export resterebbero sul vecchio
aggiustamento. `--replace` cancella il simbolo (bronze, silver, gold
`multicharts_ohlcv`), carica lo storico e poi il recente come al solito;
`ohlcv_gold.py` ricostruisce il gold da zero.

## Sessione

Usa una sessione **17:00–16:00 CT senza pause** (domenica–venerdì), non un
template di MultiCharts già pronto: quello usato fino a ottobre 2026 tagliava
15:15–15:30 CT da lunedì a giovedì (pausa abolita dal CME il 28/06/2021) e
chiudeva il venerdì alle 15:15 CT. La pausa giornaliera 16:00–17:00 CT è la
sola assenza attesa.

## Passi

1. **QuoteManager** → clic destro nell'elenco → **Add Symbol** → **From Data
   Source** → **TradeStation**. Cerca il simbolo (`@ES`, oppure il contratto,
   es. `ESZ25`); se la ricerca non mostra i contratti scaduti, scrivi il codice
   per intero. Seleziona → **OK**.
2. **File → New → Chart Window**: data source TradeStation, il simbolo, **1
   Minute**.
   - **Session**: la sessione 17:00–16:00 CT senza pause descritta sopra.
   - **Time Zone**: l'ora di **Chicago**. datalake e il motore del Lab leggono i CSV come ora di
     Chicago (`chart_tz` in `applications/symbols.py`). Per ES/NQ (CME) **Exchange** è Chicago; per
     **GC** (COMEX) Exchange è New York: usa **Local** (il VPS è a Chicago), come vuole la replica di
     `gar` nel Lab (i report di MultiCharts di gar sono in ora di New York, il motore la sposta di un'ora).
     **CL** (NYMEX) come GC: Exchange è New York, quindi **Local**. Per GC e CL va bene il template di sessione
     "COMEX Global 18-17 no break" (18:00–17:00 New York = 17:00–16:00 Chicago, gli stessi orari del NYMEX).
   - **Range**: "From date". Per lo storico di @ES tutta la storia (dal 2016),
     per il recente 2 giorni prima della fine dello storico (non "5 days back": se il Mac resta spento una
     settimana il recente deve coprire ancora tutto quello che manca; si accorcia a ogni nuovo storico); per un
     contratto almeno dalle 3 settimane prima del suo roll fino a qualche giorno dopo.
3. **Insert → Study → ExportBars**. In **Format Study → Inputs** imposta
   `FilePath` a `C:\Dati\<nome>_1min.csv`, con `<nome>` = `ES`, `NQ`, `GC`, `CL` o il codice del
   contratto (`ESZ25`); per il recente `C:\Dati\ES_recent.csv`, `NQ_recent.csv`, `GC_recent.csv`, `CL_recent.csv`.
4. Aspetta che tutta la storia sia caricata: l'indicatore scrive ogni barra
   chiusa. Per un contratto scaduto il file è completo a fine caricamento:
   togli l'indicatore o chiudi il grafico (ExportBars cancella il file quando
   viene ricalcolato, non lasciarlo su altri grafici con lo stesso FilePath).
   Anche per lo storico di @ES / @NQ / @GC: a file completo chiudi il grafico (con il bridge, uno storico che
   cambia si rimanda per intero). Resta aperto solo il workspace del **recente**, che aggiunge una riga a ogni
   barra chiusa.
5. Controlla il file (sul VPS in `C:\Dati`, o sul Mac quando è arrivato, scheda Raccolta → CSV MULTICHARTS):
   - intestazione `date,time,open,high,low,close,volume,ticks,upticks,downticks`;
   - `time` è l'ora di **chiusura** della barra (HHMM, Chicago);
   - **il venerdì l'ultima barra deve essere quella delle 15:59 CT**, cioè la
     riga con `time` = `1600`. Se l'ultima è `1515`, il template taglia ancora;
   - nessun buco fisso 15:15–15:30 da lunedì a giovedì (righe `1516` … `1530`
     presenti);
   - per un contratto: prima e ultima data coprono il roll (ESZ25: giorno di
     roll giovedì 11/12/2025, cambio mercoledì 10/12 alle 17:00 CT).
6. Sul Mac (con il bridge il recente è automatico, e per lo storico basta «sostituisci» in Raccolta; a mano):
   - storico @ES / @NQ / @GC riesportato: `.venv/bin/python applications/historical/multicharts.py --replace`
     poi `.venv/bin/python applications/historical/ohlcv_gold.py` (ricostruisce
     il gold da zero);
   - recente di ogni giorno: `.venv/bin/python applications/historical/multicharts.py`
     (o `raccolta.sh gold`). Lo script avvisa se trova ancora
     buchi ricorrenti o venerdì corti; il dettaglio è in
     `applications/diagnostics/multicharts_gaps.py ES`.
   - contratti: `.venv/bin/python applications/historical/multicharts_rolls.py`.
