# pxPyFactory

Bygger PX-filer og Saved Query-filer fra metadata og datagrunnlag.

## Hva prosjektet gjør

Prosjektet leser metadata og tabellfiler, og produserer:

- PX-filer (`.px`)
- Saved Query-filer (`.sqa` og `.sqs`)
- Produksjonslogg (`log/production_log.jsonl`)

Kjøringen er inkrementell: hvis input ikke har endret seg siden forrige kjøring, hopper den over unødvendig bygging.

Duplikate `MATRIX`-verdier i samme kjøring får `X` til verdien er unik, for eksempel
`00000X` og `00000XX`. Filnavn, `TABLEID` og Saved Query følger den nye verdien.
Eksisterende filer fra tidligere kjøringer sjekkes ikke.

## Kjøreflyt

1. `run.py` kaller `pxpyfactory.__main__.go()`.
2. `PXMain.mainprep()` leser argumenter, gjør eventuell `clean`, sjekker endringer og forbereder metadata.
3. For hvert dataprodukt bygges PX-innhold og filer skrives.
4. Saved Query-filer genereres.
5. Produksjonslogg skrives, og deploy kan trigges.

## Lagring (lokal vs GCS)

`pxpyfactory/file_io.py` delegerer all IO til valgt backend.

### Lokal modus

I lokal modus brukes mapper i repo:

- `input_bucket/` for input
- `output_bucket/` for output

Stier som starter med `px/` eller `sq/` skrives i `output_bucket/`. Andre stier leses fra `input_bucket/`.

### GCS-modus

I GCS-modus brukes bucket-navn fra config:

- `pxpyfactory.config.gcs.BUCKET_INPUT`
- `pxpyfactory.config.gcs.BUCKET_OUTPUT`

Samme sti-logikk gjelder her: `px/` og `sq/` rutes til output, resten til input.

### Automatisk valg av lagring

Ved oppstart velges GCS når `KUBERNETES_SERVICE_HOST` er satt.
Det dekker kjøring i Kubernetes, inkludert Union/Flyte og Nais.
Ellers brukes lokale `input_bucket/` og `output_bucket/`.
Samme backend brukes for lesing, skriving og produksjonslogg.
Valget vises som `Storage: local folders` eller `Storage: GCS buckets`.
Lokal modus initialiserer ikke GCS-klienten og krever ikke Google-pålogging.
Feil ved initialisering av GCS stopper kjøringen, uten fallback til lokale filer.

Du kan overstyre valget uten å endre kode:

```powershell
.\.venv\Scripts\python.exe run.py local source=folder build=ost no_deploy print=2
```

`local` eller `local=true` tvinger lokal lagring. `local=false` tvinger GCS.
Fra Python brukes `PXMain().run({"local": True, ...})`.
Bruk `no_deploy` ved lokal testing: valg av lagring slår ikke av deploy.
Outputfiler med samme navn kan bli overskrevet. `clean` sletter output i valgt backend.

## Viktige inputfiler

- Lokal modus:
	- `input_bucket/common_meta.xlsx`
	- `input_bucket/stats/*.csv` (tabellfiler)
	- `input_bucket/stats/*_meta.csv` (tabellspesifikk metadata)
- GCS-modus:
	- `<input-bucket>/common_meta.xlsx`
	- `<input-bucket>/stats/*.csv`
	- `<input-bucket>/stats/*_meta.csv`

## Kolonnevalg fra _meta (CS)

Kolonnevalg, verdi-formatering og behandling av språkkolonner ligger i
`pxpyfactory/columns.py`. Testene kjøres med
`python -m unittest discover -s tests -p test_columns.py`.

Når `*_meta.csv` inneholder `TYPE=CS`, brukes bare kolonnene angitt i `DATA`,
`STUB`, `HEADING`, `TIMEVAL` og eventuelt `HIERARCHY`. Andre inputkolonner ignoreres.
Språkvarianter som `FYLKE__EN` brukes fortsatt som oversettelser av valgte kolonner.

I `*_meta.csv` brukes rader med `TYPE=CS` og kolonnene:

- `KEYWORD` (`DATA`, `STUB`, `HEADING`, `TIMEVAL`, `HIERARCHY`)
- `VALUE` (kommaseparert liste)

Eksempel:

```csv
TYPE,KEYWORD,VALUE
CS,DATA,"ANTALL#0#personer,PROSENT#1#%"
CS,STUB,KJONN
CS,HEADING,"ALDER,TID"
CS,TIMEVAL,TID
```

Format for `DATA`-verdi:

- Del 1: kolonnenavn
- Del 2 (valgfri): precision
- Del 3 (valgfri): unit

Delimiter er `#`, altså `KOLONNE#PRECISION#UNIT`.

Eksempel:

- `ANTALL#0#personer` gir:
- `data_list`: `ANTALL`
- `data_precision_list`: `0`
- `data_units_list`: `personer`

Fallback-regler:

- Når CS-rader finnes, må `DATA` angi minst én kolonne. Ukjente kolonnenavn gir feil.
- `TIMEVAL` og siste nivå i `HIERARCHY` legges i `HEADING` hvis de ikke allerede er plassert i `STUB` eller `HEADING`.
- Når ingen CS-rader finnes, beholdes automatisk valg: datakolonne velges etter navnehint eller antall unike verdier, første øvrige kolonne blir `STUB`, og resten blir `HEADING`.
- Hvis antall precision/enheter ikke matcher antall data-kolonner, fylles resterende med `None`.

## Kjøring fra terminal

Eksempler under er for PowerShell på Windows.

### 1) Oppsett

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Hvis du kjører i GCS-modus må du i tillegg autentisere mot Google Cloud (ADC), for eksempel:

```powershell
gcloud auth login --update-adc
```

### 2) Standard kjøring

```powershell
python run.py
```

### 3) Kjøring med argumenter

Argumenter leses som `key=value` eller flagg uten verdi.

```powershell
python run.py build=all print=1
```

```powershell
python run.py build=agg_bt_px_mottaker_fylke no_deploy print=2
```

```powershell
python run.py clean build=all
```

```powershell
python run.py test build=all print=3
```

```powershell
python run.py deploy environment=dev branch=main
```

## Støttede argumenter

- `local` / `local=true` / `local=false`: overstyr automatisk valg av lokal lagring eller GCS
- `build=all`: bygg alle tabeller
- `build=<TABLEID eller TABLEID_RAW>`: bygg kun én tabell
- `clean`: slett innhold i output/sq før bygg
- `test`: skriv resultat til konsoll i stedet for å skrive filer
- `test_full`: som `test`, men skriver hele filinnhold
- `print=<nivå>`: loggnivå (høyere tall gir mer logging)
- `no_deploy`: hopp over deploy selv om filer er bygget
- `deploy`: tving deploy
- `environment=<navn>`: deploy-miljø
- `branch=<navn>`: branch for deploy

## Deploy-forutsetning

Deploy bruker GitHub Actions dispatch og krever miljøvariabel:

- `GITHUB_TOKEN_PX`

Denne kan settes i miljøet eller i `.env`.

## Nyttige tips

- Bruk `print=2` eller `print=3` ved feilsøking.
- Bruk `build=<tableid>` for rask iterasjon på én tabell.
- Bruk `test` eller `test_full` når du vil validere output uten å skrive filer.
- Start i lokal modus når du utvikler, og bytt til GCS-modus når du vil kjøre mot bucket-data.