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
- **`X-Request-Id`** je obavezan samo na portu 8080 (PI §17.2): nevažeći → `400 INVALID_REQUEST`; nedostajući takođe `400 INVALID_REQUEST` (pretpostavka do odgovora asistenta, `CLAUDE.md` §11, pitanje 1). Port 8082 ga ne traži (primer u PI §21.1); poslat nevažeći → `400 INVALID_REQUEST` na statusu, održavanju (§23) i failpoint API-ju, a `/health/live` i `/health/ready` ne proveravaju zaglavlja i odgovaraju samo po PI §20.1. Kad ga nema ili je nevažeći, `requestId` u odgovoru dodeljuje server: `srv-<16 heks cifara>-<n>`, gde je heks deo nasumičan prefiks iz `crypto/rand` napravljen jednom po procesu, a `<n>` brojač od 1; jedan generator (`httpapi.NewRequestIDs`) deli se između portova 8080 i 8082, pa se ID ne ponavlja ni preko portova ni preko restarta, a sam je važeći `X-Request-Id` (najviše 40 znakova). Nevažeća vrednost klijenta se ne vraća. Nevažeći `X-Request-Timeout-Ms` → `400 INVALID_REQUEST` na oba porta, osim na `/health/*`.
- **Telo `PUT /v1/kv/{key}` preko limita** (`*http.MaxBytesError`) → `400 VALUE_TOO_LARGE`, nikad `413` (nema ga u PI §18.7); telo admin poziva preko limita je `400 INVALID_REQUEST` (§23). `VALUE_TOO_LARGE` je samo za vrednost; ključ van pravila je `400 INVALID_REQUEST`.
- **Telo admin `POST`** (`flush`, `compact`, `stats/reset`): prazno telo ili JSON objekat, nepoznata polja se ignorišu (PI §17.4); drugo telo ili nevažeće zaglavlje → `400 INVALID_REQUEST` (§23; za `stats/reset`, čije telo §24.1 ne opisuje, polazna vrednost, Fića).
- **Interfejs mehanizma za javni API** (predlog interfejsa, čeka saglasnost Bokija): `httpapi.Store` je definisan na strani potrošača, u `internal/httpapi/store.go`, pa `internal/engine` ne uvozi `httpapi` ni `net/http` (`CLAUDE.md` §1). Go interfejs se zadovoljava strukturno, a potpisi koriste samo standardne tipove, pa ga mehanizam (ili mali adapter u `cmd/dlsm`) ispunjava bez uvoza:
  - `Lifecycle() string` vraća `RECOVERING`, `READY` ili `FAILED` iz atomski objavljenog snimka, bez `engineLock`-a (`CLAUDE.md` §10-H3), da `PAUSE` u kritičnoj sekciji ne zaledi javni port. Sve osim `READY` daje `503 NODE_NOT_READY` pre poziva mehanizma. Dok mehanizam još ne postoji (oporavak), adapter u `cmd/dlsm` vraća `RECOVERING`.
  - `Get(ctx, key) (value []byte, found bool, err error)`: tombstone i odsustvo su `found=false`; prazna vrednost je `found=true` i `len(value)=0` (`CLAUDE.md` §10-B15).
  - `Put(ctx, key, value) error` i `Delete(ctx, key) error`: `nil` tek posle `Sync` i primene na MemTable (§9); rok iz `ctx` mehanizam proverava samo pre dodele `sequence` (`CLAUDE.md` §10-B9). Redni broj ne vraćaju; mehanizam ga sam loguje.
  - `Scan(ctx, start, end, limit, emit func(key, value []byte)) error`: `emit` se zove za svaki živi ključ rastuće, najviše `limit` puta, iz jednog pogleda; `key` i `value` važe samo tokom poziva (handler ih odmah kodira). Povratni poziv umesto vraćenog niza izbegava zajednički tip stavke između paketa. Ako `Scan` vrati grešku, handler odbacuje sve emitovano (PI §18.6, sve ili ništa).
  - Bajtovi koje handler predaje pripadaju handler-u; mehanizam kopira ono što čuva (`CLAUDE.md` §10-A18).
- **Klasifikacija grešaka mehanizma** (predlog, čeka saglasnost Bokija): po ponašanju, ne po tipu, kao `net.Error.Timeout()`. Greška mehanizma (i obavijena, `errors.As`) koja ima metodu `StorageIO() bool` koja vraća `true` → `500 STORAGE_IO` (I/O greška ili oštećenje otkriveno pri ovom zahtevu, npr. loš CRC bloka, `CLAUDE.md` §10-D9); metodu `NotReady() bool` → `503 NODE_NOT_READY` (mehanizam je `FAILED` ili je u njega prešao dok je zahtev čekao na backpressure). Sirove greške fajl sistema (`*fs.PathError`, `*os.LinkError`, `*os.SyscallError`, uključujući ubrizgan `IO_ERROR` iz `fsio`) takođe su `STORAGE_IO`. `context.DeadlineExceeded` i `context.Canceled` → `504 DEADLINE_EXCEEDED`. Sve ostalo → `500 INTERNAL_ERROR`. Redosled provere je tim redom: `STORAGE_IO` (i sirova greška fajl sistema) ima prednost nad `NotReady`, pa greška koja ima obe metode (I/O greška koja je istovremeno prebacila mehanizam u `FAILED`) daje `500 STORAGE_IO` zahtevu koji je na nju naleteo (`CLAUDE.md` §10-I13); tek kasniji zahtevi dobijaju `503 NODE_NOT_READY`. Tekst greške nikad ne ide u odgovor (sadrži apsolutne putanje, `CLAUDE.md` §10-A15); poruke su fiksne rečenice. Odbačena varijanta: tip greške definisan u `httpapi` i `errors.As` na njega, jer bi `engine` morao da uvozi `httpapi`.
- **Telo `PUT`**: dekodira se u mapu `map[string]json.RawMessage`, ne u strukturu, jer `encoding/json` imena polja strukture poredi bez obzira na velika i mala slova, pa bi `{"Value":"..."}` prošao umesto da nedostajuće obavezno polje `value` da `400` (PI §17.4).
- **Redosled provera javnog zahteva** (polazna vrednost, Fića): `X-Request-Id` → `X-Request-Timeout-Ms` → ruta i metod → ključ, telo ili parametri `SCAN`-a → lifecycle → rok → mehanizam. Neispravan zahtev dobija `400` u svakom stanju, jer je neispravan nezavisno od stanja i klijent ne treba da ga ponavlja; u `RECOVERING` i `FAILED` ispravan zahtev dobija `503`. Duplirano zaglavlje `X-Request-Id` ili `X-Request-Timeout-Ms` i dupliran parametar `start`, `end` ili `limit` su `400 INVALID_REQUEST`; nepoznati parametri upita se ignorišu. Brojevi (`limit`, rok) su samo decimalne cifre, bez znaka i razmaka.
- **Rok**: `context.WithDeadline` sa rokom od trenutka prijema (`time.Now()` na ulazu u handler, monotoni sat), podrazumevano 5000 ms, pa i sporo čitanje tela troši budžet (PI §17.3); handler još jednom proverava `ctx.Err()` pre poziva mehanizma (istekao rok → `504`, mehanizam se ne zove), a mehanizam pre dodele `sequence`.
- **`retryable`** iz tabele iznad važi i za grešku mehanizma: `NotReady` je `retryable` samo dok je lifecycle `RECOVERING`; lifecycle van poznatog skupa daje `503` sa `retryable=false`.
- **Odgovori porta 8080**: svaki ima `Content-Type: application/json`, `Cache-Control: no-store`, zaglavlje `X-Request-Id` sa istim `requestId` kao u telu, `partitionId: 0` i `epoch: 0` (bez `omitempty`); `items` je `[]`, nikad `null`; `value` je Base64 string. Panic u handleru → `500 INTERNAL_ERROR` sa istim `requestId`, bez steka i putanja; stek ide u log (`event: http.panic`); `http.ErrAbortHandler` se prosleđuje dalje.
- **Log po zahtevu**: jedan događaj `http.request` sa `requestId`, `partitionId: 0`, `epoch: 0`, `operation` (`PUT`, `GET`, `DELETE`, `SCAN`, `UNKNOWN`), `httpStatus`, `durationMs` i `code` uz grešku; bez vrednosti i tela. `nodeId`, `timestamp` i preimenovanje ključeva dodaje logger iz `cmd/dlsm`.
- **Failpoint filteri**: `PublicConfig.WithRequest(ctx, requestId, partitionId)` je jedino mesto gde se kontekstu poziva mehanizma dodaju atributi za filtere (`CLAUDE.md` §10-J5); `cmd/dlsm` ga povezuje sa paketom `failpoint`. Zove se samo za ispravan zahtev, pa uvek dobija klijentov `X-Request-Id`.

### `internal/failpoint` (vlasnik: Fića)

- **Telo `PUT /admin/v1/failpoints/{token}`:** `name` i `action` su obavezni; ime mora biti iz kataloga, a akcija jedna od onih koje katalog navodi za to ime, inače `400 INVALID_REQUEST`. Kad polje izostane: `afterHits=0`, `maxTriggers=1`, filteri prihvataju sve, `pauseTimeoutMs=30000` (duže vrednosti se prihvataju; FLS-007 zadaje pauzu dužu od testa), `errorCode="INJECTED_IO_ERROR"`. `errorCode` ide samo u log i stanje tokena; klijent i dalje dobija `500 STORAGE_IO` (FLS-005). Katalog u CP1 navodi `PAUSE` i `CRASH` za svako od 21 imena, `IO_ERROR` za osam mapiranja iz §26.1, a `RETURN_ERROR` ni za jedno.
- **Stanja tokena:** `ARMED`; posle aktiviranja `TRIGGERED`, a kod `PAUSE` ostaje `TRIGGERED` dok operacija čeka; posle `release` ili isteka pauze `RELEASED`; `EXHAUSTED` kad je `maxTriggers` iskorišćen i nijedna operacija ne čeka (ima prednost nad `RELEASED`). Harness kao dokaz dostizanja prihvata `TRIGGERED`, `RELEASED` i `EXHAUSTED`. `release` pušta jednu pauziranu operaciju, a `DELETE` tokena sve njegove.
- **Filteri** su imenovani atributi koje hook dobija kroz `context.Context` (u CP1 `requestId` i `partitionId`; nacrt CP2 §29.1 dodaje nove). Izostavljen filter prihvata sve (PI §21.1); `partitionId: 0` je stvaran filter, pa se izostavljen filter ne predstavlja nulom. Nepoznat ključ u `filters` → `400 INVALID_REQUEST`, jer bi ignorisan filter tiho okinuo na prvoj operaciji.
- **Istek pauze** na hook-u bez `IO_ERROR` ne menja tok: beleži se u stanju tokena i u logu, operacija nastavlja sa B kao posle `release`, a `failpoint.Hit` vraća `nil`. Inače bi, na primer, greška na `wal.after-sync.before-memtable` preskočila primenu na MemTable posle uspešnog `Sync`, pa bi sledeći flush izgubio trajan zapis. Na hook-u sa `IO_ERROR` istek je greška operacije i ide istom granom kao `IO_ERROR`.
- **Bootstrap** (§26.3): nepostavljena ili prazna `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64` znači da pravila nema, jer specifikacija kaže samo da je promenljiva opciona. Neprazna vrednost koja je neispravna ili stoji bez `TEST_MODE=true` prekida pokretanje pre izmene fajlova.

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
