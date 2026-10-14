# DESIGN

Arhitektura, invarijante i odluke tima za dlsm (CP1). Sadržaj: §31.1 i PI §24.1 (invarijante, arhitektonske odluke, poznata ograničenja). „§N“ upućuje na `docs/spec/Checkpoint_1.md`, „PI §N“ na `docs/spec/Project_Info.md`.

## Granice modula

### `internal/fsio` (vlasnik: Paja)

Jedino mesto u projektu koje menja fajlove na disku, osim izuzetaka na kraju odeljka: `CreateExclusive`, `WriteFull`, `Sync`, `SyncDir`, `RenameNoReplace`, `RenameReplace`, `Truncate`, `Remove`. Čitanje ide direktno preko `os`.

- **Failpoint-i:** svaka zaštićena operacija prima ime failpoint-a koji stoji neposredno pre nje (`""` ako ga nema). Hook (`fsio.SetHook(failpoint.Hit)` pri pokretanju) se izvršava prvi; ako vrati grešku (`IO_ERROR`), prava operacija se ne izvršava, a pozivalac dobija `*fs.PathError` koji obavija `ErrInjected` (pravi neuspeh rename-a je `*os.LinkError`). Pozivalac operacije sa `IO_ERROR` mapiranjem (§26.1) zato grana samo na `err != nil`, nikad na tip greške ni na `ErrInjected`, pa `IO_ERROR` prolazi istom granom kao prava greška (§26.4). Van mapiranih poziva dozvoljena je provera `errors.Is(err, fs.ErrNotExist)` ili `fs.ErrExist` (npr. `Remove` zaostalog privremenog fajla, `Mkdir` postojećeg direktorijuma); ubrizgana greška nikad ne zadovoljava tu proveru. `PAUSE` i `CRASH` se dešavaju unutar hook-a. `fsio` ne zavisi od paketa `failpoint`.
- **Brojači:** `fsio` ne vodi brojače. `WriteFull` vraća tačan broj prihvaćenih bajtova i pri grešci; brojače iz §24 uvećava pozivalac, jer samo on zna šta upis znači (npr. okvir mutacije, a ne zaglavlje segmenta).
- **`RenameNoReplace`:** `os.Lstat` pa `os.Rename`. Između provere i rename-a postoji kratak prozor, ali je bezbedan jer `LOCK` garantuje jedan proces vlasnik, a održavanje je serijalizovano. Alternativa `os.Link` + `os.Remove` je atomska, ali pri padu između ta dva koraka ostavlja fajl pod dva imena.
- **`RenameReplace`** se koristi samo za `MANIFEST.json`.
- **Izuzeci** (polazna vrednost, Paja i Boki): dve operacije bez failpoint-a, samo u `internal/engine/init.go`.
  - `LOCK` se pri svakom pokretanju otvara sa `os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)`, bez `O_EXCL`, jer fajl ostaje posle gašenja (§14.1). Zatim `syscall.Flock(fd, LOCK_EX|LOCK_NB)`; `*os.File` živi koliko i proces.
  - Direktorijume `lsm/`, `wal/`, `sst/` i `tmp/` pravi samo korak 1 prve inicijalizacije (§14.2), sa `os.Mkdir`; postojeći direktorijum nije greška, jer je dozvoljen nastavak od koraka 1. Zatim `fsio.SyncDir` nad korenom direktorijuma podataka i nad `lsm/`. Posle objave `node.json` nedostajući direktorijum je `FAILED` i ne pravi se ponovo. Kad `fsio` dobije `Mkdir`, direktorijumi se prave kroz tu funkciju i ostaje samo izuzetak za `LOCK`.

### `internal/httpapi` (vlasnik: Fića)

- **`retryable`** (specifikacija ne propisuje vrednost po kodu): `true` za `503 NODE_NOT_READY` dok je `lifecycle=RECOVERING`, za `504 DEADLINE_EXCEEDED` (mutacija ističe samo pre dodele `sequence`; čitanje i održavanje su logički idempotentni) i za `409 MAINTENANCE_CONFLICT`; `false` za `400`, `404`, `500` i za `503` u `FAILED` (pomaže tek restart).
- **Nepoznata ruta ili metod** (8080 i 8082) → `400 INVALID_REQUEST` u JSON omotaču. Tabela kodova (PI §18.7) nema `405`, a `404 NOT_FOUND` ostaje samo za ključ.
- **`X-Request-Id`** je obavezan samo na portu 8080 (PI §17.2): nevažeći → `400 INVALID_REQUEST`; nedostajući takođe `400 INVALID_REQUEST` (pretpostavka do odgovora asistenta, `CLAUDE.md` §11, pitanje 1). Port 8082 ga ne traži (primer u PI §21.1); poslat nevažeći → `400 INVALID_REQUEST` na statusu, održavanju (§23) i failpoint API-ju, a `/health/live` i `/health/ready` ne proveravaju zaglavlja i odgovaraju samo po PI §20.1. Kad ga nema ili je nevažeći, `requestId` u odgovoru dodeljuje server (`srv-<n>`); nevažeća vrednost klijenta se ne vraća. Nevažeći `X-Request-Timeout-Ms` → `400 INVALID_REQUEST` na oba porta, osim na `/health/*`.
- **Telo `PUT /v1/kv/{key}` preko limita** (`*http.MaxBytesError`) → `400 VALUE_TOO_LARGE`, nikad `413` (nema ga u PI §18.7); telo admin poziva preko limita je `400 INVALID_REQUEST` (§23). `VALUE_TOO_LARGE` je samo za vrednost; ključ van pravila je `400 INVALID_REQUEST`.
- **Telo admin `POST`** (`flush`, `compact`, `stats/reset`): prazno telo ili JSON objekat, nepoznata polja se ignorišu (PI §17.4); drugo telo ili nevažeće zaglavlje → `400 INVALID_REQUEST` (§23; za `stats/reset`, čije telo §24.1 ne opisuje, polazna vrednost, Fića).

### `internal/failpoint` (vlasnik: Fića)

- **Telo `PUT /admin/v1/failpoints/{token}`:** `name` i `action` su obavezni; ime mora biti iz kataloga, a akcija jedna od onih koje katalog navodi za to ime, inače `400 INVALID_REQUEST`. Kad polje izostane: `afterHits=0`, `maxTriggers=1`, filteri prihvataju sve, `pauseTimeoutMs=30000` (duže vrednosti se prihvataju; FLS-007 zadaje pauzu dužu od testa), `errorCode="INJECTED_IO_ERROR"`. `errorCode` ide samo u log i stanje tokena; klijent i dalje dobija `500 STORAGE_IO` (FLS-005). Katalog u CP1 navodi `PAUSE` i `CRASH` za svako od 21 imena, `IO_ERROR` za osam mapiranja iz §26.1, a `RETURN_ERROR` ni za jedno.
- **Stanja tokena:** `ARMED`; posle aktiviranja `TRIGGERED`, a kod `PAUSE` ostaje `TRIGGERED` dok operacija čeka; posle `release` ili isteka pauze `RELEASED`; `EXHAUSTED` kad je `maxTriggers` iskorišćen i nijedna operacija ne čeka (ima prednost nad `RELEASED`). Harness kao dokaz dostizanja prihvata `TRIGGERED`, `RELEASED` i `EXHAUSTED`. `release` pušta jednu pauziranu operaciju, a `DELETE` tokena sve njegove.
- **Filteri** su imenovani atributi koje hook dobija kroz `context.Context` (u CP1 `requestId` i `partitionId`; nacrt CP2 §29.1 dodaje nove). Izostavljen filter prihvata sve (PI §21.1); `partitionId: 0` je stvaran filter, pa se izostavljen filter ne predstavlja nulom. Registar ima podrazumevanu particiju procesa (`failpoint.Options.DefaultPartitionID`, polazna vrednost, Fića): dolazak čiji kontekst nema particiju nosi nju, pa `dlsm serve` u profilu `standalone` postavlja 0 i filter `partitionId: 0` okida i na hook-ovima flush-a, compaction-a, oporavka i bootstrap-a, koji nemaju HTTP kontekst; kontekst sa particijom (`failpoint.WithPartitionID`) ima prednost. Bez podrazumevane (`nil`) dolazak bez particije ne prolazi filter `partitionId`. CP2 particiju postavlja u kontekst po replici. Nepoznat ključ u `filters` → `400 INVALID_REQUEST`, jer bi ignorisan filter tiho okinuo na prvoj operaciji.
- **Istek pauze** na hook-u bez `IO_ERROR` ne menja tok: beleži se u stanju tokena i u logu, operacija nastavlja sa B kao posle `release`, a `failpoint.Hit` vraća `nil`. Inače bi, na primer, greška na `wal.after-sync.before-memtable` preskočila primenu na MemTable posle uspešnog `Sync`, pa bi sledeći flush izgubio trajan zapis. Na hook-u sa `IO_ERROR` istek je greška operacije i ide istom granom kao `IO_ERROR`.
- **Bootstrap** (§26.3): nepostavljena ili prazna `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64` znači da pravila nema, jer specifikacija kaže samo da je promenljiva opciona; to važi i bez `TEST_MODE`. Neprazna vrednost koja je neispravna ili stoji bez `TEST_MODE=true` prekida pokretanje pre izmene fajlova. `failpoint.ParseBootstrap(value, testMode)` odbija: prelom reda (`\r`, `\n`), Base64 koji nije standardni sa dopunom (`StdEncoding.Strict()`), dekodiran sadržaj koji nije UTF-8, JSON koji nije niz (i `null`), element koji nije objekat, nedostajući, nevažeći ili ponovljen `token`, i svako pravilo koje odbija `ParseRule`. `[]` je važeći prazan skup. `Registry.Install` aktivira pravila redom kroz isti `Put` kao API.
- **Polja `PUT` tela** (polazna vrednost, Fića): JSON `null` za bilo koje opciono polje i za ključ unutar `filters` znači „izostavljeno“; `null` za `name` ili `action` je nedostajuće polje. Granice: `afterHits ≥ 0`, `maxTriggers ≥ 1`, `pauseTimeoutMs` 1..2147483647, celi brojevi bez razlomka. `errorCode`, filter `requestId` i token su `[A-Za-z0-9._:-]{1,64}` (azbuka `X-Request-Id`); token ne sme biti `.` ni `..`. Filter `partitionId` je 0..2147483647. `parameters` mora biti objekat; nepoznati ključevi u njemu se ignorišu, a `prefixBytes` je 1..262301 (najveći WAL okvir minus jedan) i obavezan za `wal.after-record-prefix`. Ostala nepoznata polja tela se ignorišu (`token` u telu `PUT`-a takođe). Imena polja se porede tačno, uz razlikovanje velikih i malih slova, u telu, u `filters`, u `parameters` i u bootstrap pravilu (`token`): `"AfterHits"` nije `afterHits` nego nepoznato polje, pa se ignoriše, a `"Name"` bez `"name"` je nedostajuće `name`. Ključ koji se u istom objektu (telo, `filters`, `parameters`, bootstrap pravilo) pojavi dva puta, i posle dekodiranja `\u` izlaza, odbija se umesto da poslednji tiho pobedi. Svako odbijanje je `*failpoint.ValidationError` (`failpoint.IsValidation`) → `400 INVALID_REQUEST`.
- **Brojanje i aktiviranje** (polazna vrednost, Fića): dolazak se broji (`hits`) za svako pravilo tog imena čiji filteri prolaze; dolazak broj `h` aktivira pravilo kad je `h > afterHits` i `maxTriggers` nije iskorišćen. Po jednom dolasku izvršava se najviše jedna akcija: prvog pravila po leksikografskom redu tokena; ostala pravila dolazak samo broje. `PUT` postojećeg tokena prvo briše staro pravilo (pušta njegove pauze), pa novo počinje od nule. `release` bez pauzirane operacije ne menja ništa i ne „čuva“ se za kasniju pauzu; `release` nepoznatog tokena vraća `ErrUnknownToken` (HTTP sloj odlučuje o kodu). `GET` obrisanog ili nikad postavljenog tokena je `UNKNOWN`.
- **`CRASH`**: log događaj `failpoint.triggered` (nivo `WARN`), pa `os.Exit(99)` na samom hook-u (`failpoint.CrashExitCode`). Kod 99 se razlikuje od Go runtime izlaza (2) i običnog neuspeha (1), pa harness prepoznaje pad na failpoint-u. Nikad `panic` ni signal sebi (PID 1 u kontejneru).
- **Logovi registra**: `failpoint.armed`, `failpoint.triggered` (`failpoint`, `action`, `token`, `hit`, `trigger`, uz `errorCode` za `IO_ERROR`, `prefixBytes` i `frameLength` za `wal.after-record-prefix`, `requestId` iz konteksta i `partitionId` iz konteksta ili podrazumevane particije, kad postoje), `failpoint.prefix-skipped` (`token`, `action`, `prefixBytes`, `frameLength`, `requestId` i `partitionId` kad postoje), `failpoint.released`, `failpoint.pause-timeout`, `failpoint.deleted`, `failpoint.deleted-all`. Ime događaja je poruka `slog` poziva, bez atributa `event` (handler iz `cmd/dlsm` preimenuje poruku u `event`, pa bi atribut dao dupli ključ). Registar dobija `*slog.Logger` pri konstrukciji; ključeve `timestamp` i `nodeId` dodaje handler iz `cmd/dlsm` (zadatak 6).
- **Oblik JSON-a** (specifikacija daje samo sadržaj, oblik je izbor tima, Fića): katalog je `{"protocolVersion":1,"failpoints":[{"name":"wal.before-append","actions":["PAUSE","CRASH","IO_ERROR"]},…]}` redom iz §26.1. Status tokena (odgovor na `GET`, `PUT`, `release`) je `{"protocolVersion":1,"token","state",` + sva polja normalizovanog pravila (`name`, `action`, `afterHits`, `maxTriggers`, `filters`, `errorCode`, `pauseTimeoutMs`, `parameters`) + brojači `hits` (dolasci koji prolaze filtere), `triggerCount` (aktiviranja), `pausedOperations`, `pauseTimeouts}`, a za `wal.after-record-prefix` uvek i `skippedFrames` (preskočeni okviri), a posle prvog aktiviranja i `prefixBytes` (upisan prefiks, uvek tačno `parameters.prefixBytes`) i `frameLength` (§26.1). Za `UNKNOWN` samo `protocolVersion`, `token` i `state`.
- **Globalni registar**: `failpoint.SetDefault` postavlja procesni registar (dozvoljen izuzetak, `CLAUDE.md` §1); `failpoint.Hit` ima tip `fsio.Hook`. Pre `SetDefault`, bez `TEST_MODE` ili bez ijednog pravila `Hit` vraća `nil` posle jednog atomskog čitanja, bez brave.

#### Upit za `wal.after-record-prefix` (predlog, čeka saglasnost Paje)

`failpoint.Hit` ne može da vrati broj bajtova, pa WAL pita registar jednom po okviru mutacije, pre upisa:

```go
func RecordPrefix(ctx context.Context, frameLength int) (pctx context.Context, prefixBytes int, ok bool)
```

```go
pctx, n, ok := failpoint.RecordPrefix(ctx, len(frame))
if !ok {
	n1, err := fsio.WriteFull(ctx, f, frame, "wal.before-append") // ceo okvir jednim upisom (CLAUDE.md §10-B3)
} else {
	n1, err := fsio.WriteFull(ctx, f, frame[:n], "wal.before-append")   // prefiks
	// samo ako je prvi upis uspeo:
	n2, err := fsio.WriteFull(pctx, f, frame[n:], "wal.after-record-prefix") // nastavak
}
```

- Samo `RecordPrefix` broji dolazak na `wal.after-record-prefix` (`afterHits`, `maxTriggers`, filteri iz `ctx`). Ako bi se brojao i `Hit`, redni pogodak bi se pomerio za jedan. `Hit(ctx, "wal.after-record-prefix")` bez odluke u kontekstu nema efekat i ne broji.
- Kad okida, odluka putuje u `pctx`. Hook drugog upisa (`fsio.WriteFull(pctx, …, "wal.after-record-prefix")`) izvršava akciju tačno jednom, bez ponovnog brojanja: `CRASH` ostavlja tačno prefiks, `PAUSE` čeka posle prefiksa pa nastavak ide posle `release`, `IO_ERROR` obara nastavak i prefiks ostaje (§26.1). Stanje `TRIGGERED`, brojač aktiviranja i log nastaju tek tada, kad je prefiks stvarno upisan (`after-A` je ispunjeno); između upita i hook-a token ostaje `ARMED`.
- `prefixBytes` je obavezan pri `PUT` (1..262301) i upisuje se tačno, nikad skraćen (§26.1, `CLAUDE.md` §10-B18). Ako za dati okvir `prefixBytes` nije u 1..`frameLength − 1` (okvir nije duži od zadatog prefiksa), pravilo za taj okvir ne okida i dolazak se ne broji (`hits`, `afterHits`, `maxTriggers`), isto kao kad filter ne prolazi; ako ne okida ni drugo pravilo, okvir se upisuje ceo jednim upisom. Preskakanje se vidi u statusu tokena (`skippedFrames`) i u logu (`failpoint.prefix-skipped` sa `prefixBytes` i `frameLength`), pa scenario sa prevelikim `prefixBytes` vidi zašto token ostaje `ARMED`. Posle aktiviranja `prefixBytes` i `frameLength` u statusu i logu opisuju upisan prefiks.
- Ako prvi upis prefiksa ne uspe (prava I/O greška), hook nastavka se ne poziva; rezervisano aktiviranje ostaje neiskorišćeno i token ostaje `ARMED` (mehanizam je tada ionako `FAILED`). Odluka obrisanog tokena (`DELETE`, `PUT` istog tokena) se odbacuje bez efekta.

### `internal/stats` (vlasnik: Fića)

- **Vlasništvo:** skup brojača `*stats.Counters` je vrednost jedne instance mehanizma, nikad promenljiva paketa (`CLAUDE.md` §1; nacrt CP2 §40.1: mehanizam po replici particije, svaki sa sopstvenim `resetEpoch`). `cmd/dlsm` ga pravi sa `stats.New()` i isti pokazivač predaje mehanizmu i admin API-ju. Brojevi aktiviranja failpoint-a žive u registru failpoint-a i reset ih ne dira (§24.1).
- **Granica reseta (§24.1):** svaki brojač je `atomic.Int64` (`CLAUDE.md` §10-H8), a skup ima sopstveni `sync.RWMutex`: uvećanje drži read stranu, `Snapshot` i `Reset` write stranu. Zato je reset jedna atomska granica: svako uvećanje ulazi celo u epohu koju reset zatvara ili celo u sledeću, nijedno se ne gubi ni ne broji dvaput, a jedan snimak vidi nule i `resetEpoch+1` zajedno. Operacija koja preseca granicu (npr. `walAppendAttempts` pre reseta, `walAppendsCompleted` posle) deli se između epoha; to §24.1 dozvoljava („operacije posle te granice mogu uvećati brojač“). Brava se nikad ne drži preko I/O-a ni hook-a failpoint-a, pa `PAUSE` ne može kroz nju da zaledi status (`CLAUDE.md` §10-H3). `resetEpoch` je procesno lokalan i počinje od 0.
- **Uvećanje:** `Inc(k)` i `Add(k, n)` sa imenovanim brojačem (`stats.WALAppendAttempts`, …; `k.String()` je JSON ime iz §24). `Add` sa `n ≤ 0` ne menja ništa, jer §24 broji samo pozitivan broj bajtova, a brojači ne opadaju. Granice zove vlasnik svake granice tačno po tabeli §24 (WAL: „Linearizacija mutacije i redosled WAL force-a“).
- **`BlockRead(n, scan)`** jednim pozivom uvećava `sstableDataBlocksRead`, `sstableDataBytesRead` za `n` i, za `SCAN`, `rangeScanBlocksRead`, pod istom granicom, pa snimak nikad ne pokazuje `rangeScanBlocksRead` veći od `sstableDataBlocksRead` (§24: podskup). Predlog, čeka saglasnost Dimija.
- **Oblik:** `Snapshot` je objekat `stats` iz §24 (tipizirana struktura, imena i redosled tačno kao u specifikaciji, bez `omitempty`); `Reset()` vraća novi `resetEpoch` i završne vrednosti zatvorene epohe (za log događaj reseta); telo uspeha je `stats.NewResetResponse(epoch)` = `{"protocolVersion":1,"status":"OK","resetEpoch":N}`.
- **Potpis za mehanizam** (predlog, čeka saglasnost Bokija): konfiguracija konstruktora mehanizma dobija polje `Stats *stats.Counters` (uz direktorijum podataka, `nodeId` i prag MemTable; `nil` je greška konstruktora, a ne tihi podrazumevani skup), a status mehanizma u polje `stats` stavlja `Counters.Snapshot()`. Mehanizam nikad ne zove `Reset`; zove ga samo handler `POST /admin/v1/storage/stats/reset`, bez `engineLock`-a.

### Logovi (`cmd/dlsm`, vlasnik: Fića)

- **Format** (PI §20.3, §27): `slog.NewJSONHandler` na stdout, jedan JSON objekat po redu. `HandlerOptions.ReplaceAttr` na vrhu objekta preimenuje `time` u `timestamp` (UTC, RFC 3339 sa nanosekundama, samo dijagnostika, `CLAUDE.md` §10-A16) i `msg` u `event`; ključevi unutar grupa se ne diraju. `level` ostaje (`DEBUG`, `INFO`, `WARN`, `ERROR`). `nodeId` dodaje logger pri pravljenju (`With`), pa ga ima svaki red. Logger se predaje kao `*slog.Logger` (mehanizmu, HTTP sloju, registru failpoint-a), nikad kroz `slog.SetDefault`.
- **Konvencija za pozivaoce** (predlog, čeka saglasnost Bokija, Paje, Dimija i Mite): poruka `slog` poziva je stabilno simboličko ime događaja, malim slovima sa tačkama, oblast pa događaj (npr. `log.Warn("wal.sync.failed", "code", "STORAGE_IO", "walSegmentId", 6)`); slobodnog teksta nema, kratak uzrok ide u atribut (`reason` ili `error`, bez apsolutne putanje, `CLAUDE.md` §10-A15). Ključevi `time`, `msg`, `timestamp`, `event`, `level` i `nodeId` se ne koriste kao atributi. Imena polja po §27 i `CLAUDE.md` §10-I15: `requestId`, `partitionId` (0), `epoch` (0), `operation`, `mutationSequence`, `lifecycle`, `walSegmentId`, `tableId`, `manifestGeneration`, `phase`, `failpoint`, `action`, `token`, `category`, `offset`, `code`. Vrednosti i Base64 sadržaj se nikad ne loguju.

## Invarijante I1–I9 i gde ih kod čuva

Granice dolaze iz §7 i obaveznih redosleda (§9, §18–§21). Vlasnik uz kod dopisuje funkciju i test koji čuvaju invarijantu.

| Invarijanta (§7) | Granica koja je čuva | Vlasnik |
|---|---|---|
| I1 potvrda podrazumeva trajnost WAL-a | `200` tek posle uspešnog WAL `Sync` celog okvira | Paja |
| I2 vidljivost nikad ne prethodi trajnosti | primena na MemTable tek posle uspešnog WAL `Sync` | Paja |
| I3 pobeđuje najveći redni broj | MemTable, `GET`, `SCAN`, compaction i replay biraju po `mutationSequence`, nikad po izvoru, `tableId` ni vremenu | Boki, Dimi, Mita |
| I4 SSTable objavljuje samo manifest | pogled se gradi samo iz `MANIFEST.json`, nikad listanjem `sst/` | Mita, Boki |
| I5 nepromenljivi fajlovi se ne menjaju na mestu | izlaz nastaje u `tmp/` i ide rename bez zamene; objavljena SSTable se ne otvara za upis | Dimi, Mita |
| I6 oporavak je idempotentan | svaki korak §21.1 podnosi pad i ponavljanje; oporavak ne dopisuje zapise u WAL (samo odseca nepotpun kraj i pravi nov segment) i ne dodeljuje nove redne brojeve | Boki |
| I7 oštećenje nije odsustvo | CRC i granice pri svakom čitanju i pri pokretanju; greška → `FAILED` ili `500 STORAGE_IO`, nikad `NOT_FOUND` ni preskakanje | Paja, Dimi, Mita, Boki |
| I8 tombstone učestvuje u redosledu | tombstone prolazi WAL, MemTable, SSTable i Bloom i ostaje posle compaction-a | svi |
| I9 objavljeno stanje je konzistentno | `READY` tek u koraku 15, kad su koraci 1–14 uspeli: manifest, svaka referencirana SSTable, redni brojevi i nov aktivni WAL (§21.1) | Boki |

## Linearizacija mutacije i redosled WAL force-a

**WAL brojači** (§16.5, §24) broje samo okvire mutacija, ovim redom: `walAppendAttempts++` → `fsio.WriteFull(…, "wal.before-append")` (kad okida `wal.after-record-prefix`: prvo prefiks, pa ostatak sa tim imenom), uz `walBytesWritten += n` i kad poziv ne uspe → `walAppendsCompleted++` → `walForceAttempts++` → `fsio.Sync(…, "wal.after-append.before-sync")` → `walForcesSucceeded++`. Brojači pokušaja rastu pre poziva `fsio`, jer je hook u pozivu, pa se i ubrizgan `IO_ERROR` broji kao pokušaj (WAL-004). Zaglavlje novog segmenta i njegov `Sync` (rotacija, oporavak, inicijalizacija) ne ulaze ni u jedan WAL brojač, pa i uz rotaciju važi tačno jedan uspešan force po potvrđenoj mutaciji (WAL-001). Granice su iz §24; izuzimanje zaglavlja je polazna vrednost tima (Paja), jer ga specifikacija ne propisuje.

## Vlasništvo nad bravama i redosled brava

## Rotacija MemTable i backpressure

## Čitanje i spajanje pri skeniranju

## Objavljivanje pri flush-u i compaction-u

## Oporavak i politika oštećenja

## Odstupanja od preporuka

- **Go umesto Java osnove** (PI §13, PI §14.2): jezik je Go 1.26.5, pa su alati iz §8.1 i §13.1 zamenjeni Go ekvivalentima uz iste garancije iz §13. `engineLock` je `sync.RWMutex` umesto pravednog `ReentrantReadWriteLock`: nije reentrant i ne garantuje FIFO redosled, ali pisac koji čeka blokira nove čitaoce, pa pisci ne gladuju. `maintenanceLock` je `sync.Mutex` umesto `ReentrantLock`. Čekanje na backpressure je kanal koji se zatvara pri promeni stanja i `select` sa `ctx.Done()`, umesto `Condition.await`, jer `sync.Cond` nema rok. MemTable je sortirani slice umesto `TreeMap` (§37). `(*os.File).Sync` zamenjuje `FileChannel.force(true)`, a `syscall.Flock` zamenjuje `FileChannel.tryLock()`.

## Odluke tima (§37)

Osam izbora koje §37 prepušta timu, politike koje specifikacija traži „dokumentovano“ i izbori gde specifikacija ćuti. Polazna vrednost važi dok je vlasnik ne promeni; red sa više vlasnika menja se samo uz saglasnost svih. Promena ide ovde i, u istom commit-u, u `CLAUDE.md` gde je ista odluka zapisana (`CLAUDE.md` §11, tabela; brave i rotacija u `CLAUDE.md` §7 i `CLAUDE.md` §10-C3; kontrolna suma u `CLAUDE.md` §2, `CLAUDE.md` §6 i `CLAUDE.md` §10-A12; WAL brojači u `CLAUDE.md` §10-B6; kategorije u `CLAUDE.md` §10-G13); mehanizam opisuje vlasnik u odeljku iznad. Izuzeci `fsio`, odluke HTTP sloja i failpoint registra su u „Granice modula“.

| Odluka | Polazna vrednost | Specifikacija | Vlasnik |
|---|---|---|---|
| Raspored bajtova | WAL: preporučeni raspored iz §16.3.1, bez odstupanja; SSTable: footer fiksne veličine; bajtovi u `FORMAT.md` | §15, §16.3.1, §17.2, §37 | Paja, Dimi |
| Brave i životni vek čitalaca | osnova §13.1 u Go-u („Odstupanja od preporuka“); `GET` i `SCAN` drže read lock `engineLock` od preuzimanja pogleda do kraja čitanja, bez kopije i brojanja referenci | §13, §37 | Boki, Dimi |
| Uređena mapa u memoriji | sortirani slice i `slices.BinarySearchFunc` | §8.1, §10, §37 | Boki |
| Kontrolna suma | CRC32C (Castagnoli, `hash/crc32`); pokriveni bajtovi u `FORMAT.md` | §15, §37 | Paja, Dimi |
| Izvođenje Bloom heševa | SHA-256(ključ) daje `h1` i `h2`, `k = 7`, proba modulo sačuvani broj bitova posle zaokruživanja; bajtovi u `FORMAT.md` | §17.5, §37 | Dimi |
| Veličina Bloom filtera | builder prima očekivani `n` unapred: flush broj zapisa nepromenljive MemTable, compaction zbir `entryCount` izabranih ulaza; reader i validacija koriste sačuvani `m`, pa `m` veći od `max(64, 10·entryCount)` nije oštećenje | §17.5 | Dimi, Mita |
| Pakovanje blokova | blok se zatvara pre zapisa koji bi kodirani sadržaj podigao iznad 4096 B; zapis se ne deli, veći zapis je sopstveni blok | §17.3, §37 | Dimi |
| Flush oporavljene MemTable | u red za flush odmah posle `READY` | §21.3, §37 | Boki |
| Čitanja posle fatalne I/O greške puta upisa | sav javni saobraćaj dobija `503 NODE_NOT_READY` | §9.3, §37 | Boki, Fića |
| Konkurentni pozivi održavanja | serijalizacija kroz `maintenanceLock`, bez `409` | §20.1, §23 | Mita |
| `LOCK` zauzet | drugi proces ne dira fajlove, ispisuje grešku i završava | §14.1, §21.4 | Boki |
| Spremnost posle `IO_ERROR` održavanja pre rename-a manifesta (tri `sstable.*`, `manifest.after-temp-sync.before-rename`) | ostaje `READY`; poziv vraća `500 STORAGE_IO`; stari manifest, nepromenljiva MemTable i WAL ostaju merodavni; napušten izlaz se ne referencira i čisti se najkasnije pri sledećem pokretanju; direktan ponovni pokušaj bez restarta, sa novim `tableId` (zaostali `tmp/MANIFEST-<generation>.tmp` se prvo uklanja); kako se ponavlja neuspeli automatski flush opisuje Mita u „Objavljivanje pri flush-u i compaction-u“ | §26.1, §29.3 (FLS-005), §29.6 (MDL-002) | Mita, Dimi, Boki |
| Ko izvršava rotaciju zbog praga | mutacija koja dostigne prag uspeva i samo postavlja `rotationRequired`; rotaciju radi sledeća mutacija u koraku 3 puta mutacije (`CLAUDE.md` §7), pod `engineLock`-om, pre dodele `sequence` (FLS-007 dozvoljava i drugu nit); dok nepromenljiva postoji, pisac čeka uz rok zahteva (backpressure); nijedna kasnija mutacija ne počinje dopisivanje pre završene rotacije | §10, §10.1, §22, §29.3 (FLS-007) | Paja |
| Neuspeh stvaranja novog WAL segmenta pri rotaciji | fatalan storage I/O → `FAILED`: stari par ostaje uparen i merodavan za oporavak, ali se u njega više ne dopisuje; pozivalac koji je tražio rotaciju (mutacija ili ručni flush, §19.2 korak 1) dobija `500 STORAGE_IO`, a mutacija nije dobila `sequence`; budi se svako ko čeka | §10.1, §19.2, §21.4, §22 | Paja, Boki |
| WAL brojači pri stvaranju segmenta | zaglavlje novog segmenta i njegov `Sync` ne ulaze u WAL brojače („Linearizacija mutacije i redosled WAL force-a“) | §16.5, §24, WAL-001 | Paja |
| Kategorije oštećenja | `lastFatalError.code` i log polje `category` nose istu stabilnu kategoriju. WAL: mapiranje u `FORMAT.md` (`WAL_FRAME`, `WAL_LENGTH_GUARD`, `CHECKSUM` iz WAL-003; `WAL_SEQUENCE_ORDER` je ime tima). Manifest i SSTable: `MANIFEST_INVALID`, `REFERENCED_FILE_MISSING`, `MANIFEST_TABLE_MISMATCH`, `DATA_BLOCK`, `INDEX`, `BLOOM`, `FOOTER`, `TRUNCATED_REGION` (SST-006). `message` nosi relativnu putanju, offset i razlog, bez apsolutne putanje. Imena ostalih uzroka (npr. `node.json`, iscrpljenje `sequence`, fatalna I/O greška u radu ili oporavku; zauzet `LOCK` samo kao log događaj, jer proces izlazi) upisuje vlasnik u „Oporavak i politika oštećenja“ | §24, §27, §29.2 (WAL-003, WAL-007), §29.4 (SST-006), PI §17.4 | Boki, Paja, Dimi, Mita |
| `inspect` dok `standalone` radi | snapshot samo za čitanje: `docker compose pause standalone` → kopija volumena pomoćnim kontejnerom projektne slike (izvor `:ro`) → `unpause` (uvek, i kad kopija ne uspe) → inspektor nad kopijom → kopija se briše; zaustavljen servis se čita preko volumena montiranog samo za čitanje; `inspect` ne piše po volumenu i ne zaustavlja ni ne restartuje servis (restart pokreće čišćenje oporavka) | §25, §32 | Fića |
| Organizacija testova | proces dete u `student-tests` i dimni test na pravom kontejneru | PI §25.2 | Fića |

## Poznata ograničenja

- Oporavak veruje da bajtovi uspešnog `Sync` kasnije ne nestaju (§16.4). Zato se odsecanje bajtova već potvrđenog završnog WAL okvira ne razlikuje od prekinutog dopisivanja: oporavak ga odseca kao nepotpun kraj i CP1 ne obećava oporavak od takvog oštećenja. Uređaj koji lažno prijavi uspešan force nije pokriven (WAL-001).
- `Sync` direktorijuma i ostali testovi trajnosti merodavni su samo u Linux kontejneru; rezultat na macOS ili Windows hostu nije (§18.1).
