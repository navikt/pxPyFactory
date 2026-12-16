# pxPyFactory

Bygger PX-filer og Saved Query-filer fra metadata og datagrunnlag.

## Hva prosjektet gjør

Prosjektet leser metadata og tabellfiler, og produserer:

- PX-filer (`.px`)
- Saved Query-filer (`.sqa` og `.sqs`) for tabeller med SQ-rader i metadataene
- Produksjonslogg (`log/production_log.jsonl`)

Kjøringen er inkrementell: hvis input ikke har endret seg siden forrige kjøring, hopper den over unødvendig bygging.

Duplikate `MATRIX`-verdier i samme kjøring får `X` til verdien er unik, for eksempel
`00000X` og `00000XX`. Filnavn, `TABLEID` og Saved Query følger den nye verdien.
Eksisterende filer fra tidligere kjøringer sjekkes ikke.

## Kjøreflyt

1. `run.py` kaller `pxpyfactory.__main__.go()`.
2. `PXMain.mainprep()` leser argumenter, gjør eventuell `clean`, sjekker endringer og forbereder metadata.
3. For hvert dataprodukt bygges PX-innhold og filer skrives.
4. Saved Query-filer genereres hvis tabellen har SQ-rader i metadataene.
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

For `SUBJECT` (undermappen for PX-filen) i tabellmetadata velges verdien
uten språk først, deretter språkene i felles `language_preference_order`
(fra `LANGUAGE` og `LANGUAGES`), og til slutt et annet språk.
Med rekkefølgen `no`, `en` blir prioriteten default, norsk, engelsk, andre språk.
For andre språk brukes det første tilgjengelige språket. Ved flere rader for samme
språk brukes den siste raden. Dette endrer ikke PX-verdiene for `SUBJECT-AREA`
eller `SUBJECT-CODE`.

Mappenavn for `SUBJECT-AREA` og valgt `SUBJECT` slås opp i arket `folder-alias`
i `common_meta.xlsx`. Treff på `CODE` brukes først, deretter treff på
oversettelser i `language_preference_order`, og til slutt andre språk i arket.
Ved treff brukes `CODE` som mappenavn. Uten treff brukes metadata-verdien direkte.
Mappenavnene får små bokstaver; aliastekstene og filnavnene beholder skrivemåten.
Dette gjelder også undermappen for Saved Query-filer.

Aliasoversikten leses før tabellene bygges. Aliasfiler oppdateres når det er
skrevet PX-filer, fellesmetadata er endret, eller `clean` er satt.
Endringer i fellesmetadata utløser ny bygging av valgte tabeller.
Eksisterende filer og mapper flyttes eller slettes ikke automatisk.
Bruk `build=all` for å bygge alle tabeller med det nye mappevalget.

## Utelat en tabell fra bygging (CONTROL)

Legg til denne raden i tabellens `*_meta.csv` for å hoppe over tabellen:

```csv
TYPE;KEYWORD;VALUE;LANGUAGE
CONTROL;BUILD;NO;
```

Bruk samme skilletegn som resten av metadatafilen. `YES` eller ingen `CONTROL;BUILD`-rad
betyr at tabellen bygges som normalt. Bokstavstørrelse og omkringliggende mellomrom
ignoreres. Ugyldig eller tom verdi og flere `CONTROL;BUILD`-rader gir feil.

`NO` gjelder også ved tvungen bygging, som `build=all`. Tabellen hoppes over med en
infomelding før datafilen leses. `CONTROL` skrives ikke til PX-filen og påvirker ikke
kolonnevalget.

Eksisterende outputfiler slettes ikke av denne innstillingen. En tidligere publisert
tabell fjernes derfor ikke automatisk. Ved kjøring med `clean` tømmes output som vanlig,
og tabellen blir ikke bygget på nytt.

## Tekst og boolean i PX-metadata

Typen i arket `metadata-default` i `common_meta.xlsx` styrer hvordan verdier skrives.
For blandingstypen `{YES,NO,text}` blir `YES` og `NO` tolket som boolean og skrevet
uten anførselstegn. Store/små bokstaver og omkringliggende mellomrom ignoreres.
Andre verdier beholdes som tekst med anførselstegn, også `TRUE`, `FALSE`, `1` og `0`.
Rene teksttyper (`text`/`str`) beholder dagens behandling.

Eksempler på PX-output:

```text
ELIMINATION("FYLKE")=YES;
ELIMINATION("FYLKE")=NO;
ELIMINATION("FYLKE")="00 I alt";
```

Navnet i parentes skrives alltid som tekst. Typen skal fortsatt være
`{YES,NO,text}` for `ELIMINATION`, ikke en ren boolean-type.

## Standardvisning (SQ)

`.sqa`- og `.sqs`-filer lages bare når tabellmetadataene inneholder minst én
SQ-rad. En rad med verdien `0` teller også. Uten SQ-rader bygges PX-filen som
vanlig, og loggen viser at Saved Query-filene hoppes over.
Når en PX-fil er skrevet uten SQ-rader i metadataene, slettes eventuelle
eksisterende `.sqa`- og `.sqs`-filer for samme MATRIX, også uten `clean`.
Andre tabellers filer berøres ikke. Manglende filer er greit; slettefeil
rapporteres som tabellfeil. I `test` og `test_full` slettes ingenting.
SQ-filer slettes ikke hvis PX-byggingen feiler eller tabellen hoppes over.
Bruk `build=ost` eller `build=all` for å behandle også uendrede tabeller.

Testmodus kontrolleres i `file_io.py` for både enkeltfilsletting (`file_delete`)
og mappetømming (`delete_content_in_path`). Begge oppdaterer filoppslagscachen
etter sletting. `main.py` avgjør når opprydding trengs; lagringsbackendene
utfører selve slettingen lokalt eller i GCS.

SQ-rader i tabellmetadata bestemmer hvor mange verdier som velges når tabellen åpnes:

- Et positivt tall velger de første N verdiene.
- Et negativt tall velger de siste N verdiene.
- `0` gir et tomt verdiutvalg og fjerner dimensjonen fra tabellplasseringen.

Når SQ er angitt for noen dimensjoner, velges alle verdier for de øvrige,
innenfor cellegrensen `MAX_SQ_CELLS`.

Eksempel med kolonnerekkefølgen `TYPE;KEYWORD;LANGUAGE;VALUE`:

```csv
SQ;FYLKE;;0
```

For at PxWeb skal godta det tomme utvalget, må dimensjonen kunne utelates via
`ELIMINATION` i PX-filen. For eksempel bruker `ELIMINATION("fylke")="00 I alt";`
en eksisterende totalverdi, mens `ELIMINATION("fylke")=YES;` summerer verdiene.
SQ-innstillingen oppretter ikke totalverdier og endrer ikke PX-dataene.
Cellegrensen gjelder fortsatt for de øvrige dimensjonene.

### Plassering når en utelatt dimensjon velges igjen

Med `SQ=0` beholdes dimensjonen i Saved Query-utvalget med `"ValueCodes": []`,
men fjernes fra både `Placement.Stub` og `Placement.Heading`. Plasseringen i
selve PX-filen endres ikke.

I PxWeb2 2.15.0 legges en dimensjon som velges inn igjen, sist i STUB i
tabellvisningen på desktop. Frontenden behandler den som en ny dimensjon i
visningen og gjenbruker ikke grunnplasseringen fra PX-filen. For eksempel:

```text
PX-fil:              STUB = tiltaksgruppenavn, fylke
                     HEADING = statistikkvariabel, aldergruppe, kjønn, statistikkmåned
Saved Query, SQ=0:   kjønn mangler fra Placement
Kjønn velges igjen:  STUB = tiltaksgruppenavn, fylke, kjønn
```

Dette styres av [PxWeb-frontenden](https://github.com/PxTools/PxWeb2/blob/v2.15.0/packages/pxweb2/src/app/context/TableDataProviderUtils.ts#L396),
ikke av PX-datarekkefølgen. En endring i `CS;HEADING` alene sikrer derfor ikke
at dimensjonen havner i HEADING når den velges inn igjen etter `SQ=0`.
Bruk «Rediger» i PxWeb for å endre visningsplasseringen.

### Rekkefølge i filterpanelet

Filterrekkefølgen er uavhengig av plasseringen i den viste tabellen.
I PxWeb2 2.15.0 [sorterer frontenden metadataene etter variabeltype](https://github.com/PxTools/PxWeb2/blob/v2.15.0/packages/pxweb2/src/mappers/JsonStat2ResponseMapper.ts#L674):

1. Statistikkvariabelen (`CONTVARIABLE`, opprettet fra `DATA`).
2. Tidsvariabler (angitt med `TIMEVAL`).
3. Øvrige variabler i den innbyrdes rekkefølgen fra API-metadataene.

For tabell 20006 gir dette statistikkvariabel, statistikkmåned,
tiltaksgruppenavn, fylke, aldergruppe og kjønn. Kjønn ligger ikke sist fordi
den kan utelates: sorteringen skiller ikke mellom obligatoriske og valgfrie
variabler. `CS;STUB` og `CS;HEADING` styrer derfor ikke filterrekkefølgen direkte.

## Kolonnevalg fra _meta (CS)

Kolonnevalg, verdi-formatering og behandling av språkkolonner ligger i
`pxpyfactory/columns.py`. Testene kjøres med
`python -m unittest discover -s tests -p test_columns.py`.

Når `*_meta.csv` inneholder `TYPE=CS`, brukes bare kolonnene angitt i `DATA`,
`STUB`, `HEADING`, `TIMEVAL` og eventuelt `HIERARCHY`. Andre inputkolonner ignoreres.
Språkvarianter som `FYLKE__EN` brukes fortsatt som oversettelser av valgte kolonner.
Dette gjelder CS-rader for kolonnevalg. SORT-rader alene endrer ikke automatisk
kolonnevalg.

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

## Sortering av dimensjonsverdier

Legg til én CS-rad per dimensjon i tabellens `*_META.csv`. Med kolonnerekkefølgen
`TYPE;KEYWORD;SCOPE;LANGUAGE;VALUE;DVH_LASTET_TID`:

```csv
"CS";"SORT(navarende_fylke_navn)";"";"";"I alt,ASC,Ukjent";""
"CS";"SORT(aar)";"";"";"DESC";""
```

Bruk samme kolonner og skilletegn som resten av metadatafilen. SCOPE og LANGUAGE
brukes ikke av SORT. Kolonnenavnet er inputkolonnen uten eventuelt språksuffiks,
ikke visningsnavnet fra CR-metadata.

- `ASC` sorterer alfabetisk etter norsk rekkefølge: A–Z, Æ, Ø, Å.
- `DESC` gir motsatt alfabetisk rekkefølge.
- Navngitte verdier før ASC eller DESC plasseres først, i oppgitt rekkefølge.
- Navngitte verdier etter ASC eller DESC plasseres sist, i oppgitt rekkefølge.
  `I alt,ASC,Ukjent` plasserer «I alt» først, sorterer resten alfabetisk og
  plasserer «Ukjent» sist. `I alt,Ukjent,ASC` plasserer fortsatt begge først.
- Regelen må inneholde nøyaktig én ASC eller DESC. En navngitt verdi kan bare
  forekomme én gang, også når verdier plasseres både først og sist.
- Store/små bokstaver og omkringliggende mellomrom ignoreres ved matching.
- Sorteringen bruker grunnkolonnens verditekster og samme rekkefølge for alle
  språk og dataceller. Den oversetter ikke sorteringsregelen til andre språk.
- Tall sorteres som tekst, ikke numerisk: `10` kommer før `2` ved ASC.
- Kolonner uten SORT beholder rekkefølgen verdiene først forekommer i input.

Ugyldige SORT-rader gir en warning og ignoreres uten å stoppe produksjonen.
Dette gjelder ukjent dimensjon eller navngitt verdi, ugyldig syntaks, manglende
eller flere ASC/DESC, tomme eller gjentatte navngitte verdier og sortering av
hierarkidimensjoner.
Ved flere SORT-rader for samme dimensjon brukes den første gyldige raden;
senere rader gir en warning. Rader for andre dimensjoner behandles fortsatt.

Fallback-regler:

- Når CS-rader finnes, må `DATA` angi minst én kolonne. Ukjente kolonnenavn gir feil.
- `TIMEVAL` og siste nivå i `HIERARCHY` legges i `HEADING` hvis de ikke allerede er plassert i `STUB` eller `HEADING`.
- Når ingen CS-rader finnes, beholdes automatisk valg: datakolonne velges etter navnehint eller antall unike verdier, første øvrige kolonne blir `STUB`, og resten blir `HEADING`.
- Hvis antall precision/enheter ikke matcher antall data-kolonner, fylles resterende med `None`.

## Plassering av datakolonner i STUB og HEADING

STUB er radaksen, og HEADING er kolonneaksen i tabellens grunnoppsett.
`STAT_VAR` opprettes automatisk fra `DATA`. Alle datakolonnene er verdier i denne
ene statistikkvariabelen og «henger sammen»: de flyttes samlet til samme akse
og nivå. `ANTALL` kan for eksempel ikke plasseres i STUB og `PROSENT` i HEADING.
Bruk `STAT_VAR`, ikke datakolonnenavnene, til å styre plasseringen.

Med kolonnerekkefølgen `TYPE;KEYWORD;LANGUAGE;VALUE` plasserer dette både antall
og prosent etter fylke i STUB:

```csv
TYPE;KEYWORD;LANGUAGE;VALUE
CS;DATA;;ANTALL#0#personer,PROSENT#1#%
CS;STUB;;FYLKE,STAT_VAR
CS;HEADING;;TID
```

For å plassere dem under hver tidsverdi i HEADING, behold DATA-raden og bruk:

```csv
CS;STUB;;FYLKE
CS;HEADING;;TID,STAT_VAR
```

Rekkefølgen i listene går fra ytterste til innerste nivå. `TID,STAT_VAR` gir
tid med antall/prosent under hver tidsverdi. `STAT_VAR,TID` gir antall/prosent
med tidsverdier under hvert mål.

- Uten `STAT_VAR` i listene legges den først i HEADING, som tidligere.
- `STAT_VAR` kan forekomme én gang, enten i STUB eller HEADING.
- Store/små bokstaver og omkringliggende mellomrom ignoreres.
- Gjentatt plassering av `STAT_VAR` gir feil.
- Datakolonnenavn i STUB/HEADING ignoreres som tidligere, men gir nå en advarsel
  om å bruke `STAT_VAR`. De fungerer ikke som plasseringsmarkører.
- Rekkefølgen på datakolonnene styres av `CS;DATA`.
- PX-data og Saved Query bruker samme plassering for dimensjoner med valgte
  verdier. Ved `SQ=0` utelates dimensjonen fra Saved Query-plasseringen som
  beskrevet over. Cellegrensen teller hver datakolonne én gang, uavhengig av aksen.

`CR;STAT_VAR` styrer fortsatt navnet, og `SQ;STAT_VAR` styrer verdiutvalget.

## Kjøring fra terminal

`LAST-UPDATED` i PX-metadata godtar `YYYY-MM-DD hh:mm:ss` og `YYYYMMDD hh:mm`.
Verdien skrives som `YYYYMMDD hh:mm`; sekunder utelates. Ugyldige datoer gir en
advarsel og ignoreres, uten å overskrive eksisterende verdi eller standardverdien
fra inputfilens sist endret-tid.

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

## Logger i terminal og Union

Uten `print`-argument vises:

- Antall valgte tabeller, opprinnelige filnavn og interne tabell-ID-er.
- Start, inputfilens radantall, valgte kolonner og beregnet celleantall per tabell.
- Filstier til skrevne PX- og Saved Query-filer, og tabeller som hoppes over.
- Feil og advarsler fra metadata, filbehandling og deploy, inkludert nye forsøk.
- Ugyldige SQ-verdier og utvalg som reduseres på grunn av cellegrensen.
- Sluttsammendrag og om deploy utløses eller hoppes over.

`print_filter` flusher hver utskrift, slik at meldinger ikke blir liggende i
buffer til prosessen avsluttes. `print=1` til `print=4` legger til detaljer,
blant annet kolonnebehandling og interne metadata.

Feil ved bygging av én tabell stopper ikke de andre tabellene. Dette gjelder
validering, cellegrensen `MAX_DATA_CELLS`, skriving av PX/Saved Query og andre
unntak under tabellbyggingen. Feilen logges med opprinnelig tabellnavn;
valideringsfeil får også metadatafil i meldingen. `print=1` viser hele tracebacken.
Sluttsammendraget teller bygde, utelatte og feilede tabeller og lister de som feilet.
`CONTROL;BUILD;NO` og uendrede tabeller telles som utelatt, ikke som byggefeil.
Tabellen logges som ferdig produsert når PX-filen og eventuelle Saved Query-filer
er skrevet. Uten SQ-rader kreves bare PX-filen.

Tilgjengelig output deployes fortsatt etter et delvis vellykket bygg, med en
advarsel om feilede tabeller. `no_deploy` kan fortsatt brukes for å hoppe over
automatisk deploy. Feil i felles oppsett, fellesmetadata eller deploy kan fortsatt
stoppe kjøringen, det samme kan avbrudd og feil som tar ned hele prosessen.

Union-oppsettet i `statistikkbank/union/tasks/statistikkbank.py` setter
`PYTHONUNBUFFERED=1`, også for vanlige `print`-kall i de øvrige oppgavene.
Oppdatert oppgavekode og pxpyfactory-kilde må registreres på nytt i Union før
endringene gjelder der. Lokale metadatarettelser oppdaterer ikke input i GCS.
Union bruker `clean=False`, så eksisterende output ikke tømmes før bygging.
En tidligere PX-fil beholdes hvis tabellen feiler før ny fil skrives.
Tabeller som tas ut av input, fjernes derfor heller ikke automatisk fra output.

## Deploy-forutsetning

Deploy bruker GitHub Actions dispatch og krever miljøvariabel:

- `GITHUB_TOKEN_PX`

Denne kan settes i miljøet eller i `.env`.

## Nyttige tips

- Bruk `print=2` eller `print=3` ved feilsøking.
- Bruk `build=<tableid>` for rask iterasjon på én tabell.
- Bruk `test` eller `test_full` når du vil validere output uten å skrive filer.
- Start i lokal modus når du utvikler, og bytt til GCS-modus når du vil kjøre mot bucket-data.