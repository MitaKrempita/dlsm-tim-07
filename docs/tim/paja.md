# Paja — WAL, put mutacije, rotacija

**Poseduješ:** `internal/wal`, `internal/fsio`, `internal/engine/mutate.go`, `internal/engine/rotate.go`, komandu `inspect wal`.
**Testovi:** `CP1-WAL-001` do `CP1-WAL-006`, `CP1-FLS-007`.
**Procena:** 40–46 sati uz agenta (zbir tabele ispod; to je procena, ne merenje).

Tvoj deo je granica trajnosti cele baze: sve što klijent dobije kao uspeh mora da postoji u tvom dnevniku pre nego što bilo ko drugi to vidi.

## Šta da pročitaš (oko 3 sata)

Zajedničko za sve, pre zadatka 0: iz `docs/spec/Checkpoint_1.md` sve pre „Deo I“ (dve konvencije, „Preuzeta pravila interfejsa“, „Rečnik za početnike“, „Mapa identifikatora i verzija“, P0.1–P0.18) i §1–§3. Odbrana pita bilo koga o bilo čemu (§34).

Iz `docs/spec/Checkpoint_1.md`: §4 (vidljiva semantika: brisanje nepostojećeg ključa, prazna vrednost), §6 (zapis i redni brojevi), §9 ceo (put mutacije), §10 (rotacija i backpressure), §13.1 (brave: mutacija, rotacija, čekanje na backpressure), §15 (pravila binarnog formata), §16 ceo (WAL), u §19.2 koraci 1, 11 i 12 (rotacija za ručni flush, buđenje pisaca, brisanje WAL-a), u §21.1 koraci 7–13 (gde oporavak koristi skener, odsecanje i nov segment), §22 (prelazi `SERVING`/`BACKPRESSURED`/`FAILED`), §23.1 korak 2 (ručni flush traži rotaciju), §24 i §24.1 (status, granice brojača, reset), §25 (`inspect`), §26.1–26.2 i §26.4 (tvoji failpoint-i, pravila `IO_ERROR`), §27 (kategorija oštećenja i offset u logu), §29.2 scenariji WAL-001 do WAL-006, `CP1-FLS-007` u §29.3, u §29.6 redove `wal.*`, `memtable.*` i `rotation.*` iz obe matrice `CP1-MDL-002` (`CRASH` i `IO_ERROR`), Dodatak A (tabela ishoda pada za tvojih sedam hook-ova) i A.1.

Iz `docs/spec/Project_Info.md`: §5–§6 (model podataka i garancije), §10 (G1–G5, G12), §11 (AI i šta asistent pita na odbrani); pred odbranu i §21–§26.

## Kako tvoj deo radi

1. **`Write` nije trajnost.** Posle `Write` bajtovi stoje u kešu operativnog sistema. Tek uspešan `Sync()` je granica posle koje mutacija mora da preživi pad procesa.
2. **Jedna mutacija ima tri trenutka:** `Sync` (trajna i linearizovana) → upis u MemTable (vidljiva čitaocima) → odgovor (klijent zna). Pad između bilo koja dva je predviđen i ima tačno propisan ishod.

| Gde je proces pao | Šta važi posle restarta |
|---|---|
| Pre prvog WAL bajta | Mutacije nema. |
| Usred okvira | Mutacije nema; oporavak odseca nepotpun kraj. |
| Ceo okvir upisan, `Sync` nije uspeo | Ima je ili nema. Oba su ispravna jer klijent nije dobio `200`. |
| Posle `Sync`, pre MemTable | Mora da postoji (replay iz WAL-a). |
| Posle MemTable, pre odgovora | Mora da postoji; klijent ne zna ishod. |
| Posle `200` | Mora da postoji. Gubitak znači pad kontrolne tačke. |

3. **Okvir ima zaštićenu dužinu** (dužina + njen bitovski komplement). Reader zato može, pre nego što poveruje dužini i alocira memoriju, da razlikuje „presečeno“ od „oštećeno“.
4. **Nepotpun završni okvir** se sme odseći samo u dva slučaja: kraj fajla preseca 8-bajtno zaštićeno zaglavlje, ili je zaglavlje važeće, a deklarisani okvir prelazi kraj fajla.
5. **Kompletan okvir sa lošom kontrolnom sumom je oštećenje**, i kad je poslednji u fajlu. Taj zapis je mogao biti potvrđen klijentu; odsecanje bi tiho izgubilo potvrđen podatak. Čvor ide u `FAILED`.
6. **I/O greška → `FAILED`.** Posle neuspelog `Sync` ne znaš šta je na disku. Dalje dopisivanje stavilo bi važeće zapise iza nepouzdanog kraja, pa se sve kasnije mutacije odbijaju do restarta.
7. **Rotacija:** kad aktivna MemTable dostigne prag, pravi se nov WAL segment, stara tabela se zamrzava, a par (MemTable, WAL) menja se odjednom. Stari segment štiti zamrznutu tabelu dok flush ne objavi manifest. Mutacija koja dostigne prag samo postavlja `rotationRequired` i uspeva; nijedna kasnija ne dopisuje u stari WAL pre rotacije (§10). Rotaciju radi sledeća mutacija, pod `engineLock`-om, pre dodele `sequence` (polazna vrednost; spec dozvoljava i drugu nit, FLS-007). Rotaciju traži i ručni flush kad zatekne samo nepraznu aktivnu tabelu (§19.2 korak 1), pa `rotate.go` izlaže jednu funkciju koju zovu i put mutacije i Mitin flush, sa istim protokolom i hook-ovima `rotation.*`.
8. **Backpressure:** dozvoljena je jedna nepromenljiva tabela. Ako je nova rotacija potrebna dok prethodna tabela još nije flush-ovana, nove mutacije čekaju do roka zahteva; čitanja rade.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički dogovor interfejsa i vežba na papiru P0.18 (ceo tim) | 3 | Potpisi `record`, `fsio`, `failpoint.Hit`, tipovi grešaka su u repou. |
| 1 | `internal/fsio`: `CreateExclusive`, `Mkdir` (jedan nivo, ne `MkdirAll`; pozivalac zatim radi `SyncDir` roditelja), `WriteFull`, `Sync`, `SyncDir`, `RenameNoReplace`, `RenameReplace`, `Truncate`, `Remove`; hook za failpoint. Brojače ne vodi `fsio`: `WriteFull` vraća tačan `n` i pri grešci, a brojače iz §24 uvećava pozivalac (`DESIGN.md`). | 3 | Svi trajni upisi u projektu idu samo kroz `fsio`; jedini izuzetak je otvaranje `LOCK`-a (`DESIGN.md`, „Izuzetak“). Uz `Mkdir` se u istom commit-u iz `DESIGN.md` i komentara u `fsio.go` i `doc.go` briše izuzetak za direktorijume. |
| 2 | WAL format u `FORMAT.md`, koder i dekoder | 3 | Round-trip test; test oštećenja svakog polja; hex primer jednog zapisa. |
| 3 | Segment: zaglavlje, kreiranje protokolom, alokator ID-jeva | 2–3 | Postojeće odredište je greška; ID se računa pre čišćenja iz imena u `wal/` i `tmp/`; parser prepoznaje i privremeno ime `tmp/wal-<20 cifara>.log.tmp` (polazna vrednost, `FORMAT.md`). |
| 4 | Writer: append, `Sync`, brojači, prelaz u `FAILED` | 3 | Brojači rastu na granicama iz §24, redosledom iz `DESIGN.md` („Linearizacija mutacije i redosled WAL force-a“); zaglavlje novog segmenta i njegov `Sync` ne ulaze u WAL brojače (polazna vrednost). |
| 5 | Skener segmenta: `VALID`, `TORN_TAIL` (offset početka okvira i EOF), `CORRUPT` (offset i razlog); odsecanje | 3–4 | Boki ga koristi u oporavku; isti kod koristi inspektor. `CORRUPT` nosi stabilnu kategoriju (§27, WAL-003; mapiranje u `FORMAT.md`, imena u `CLAUDE.md` §10-G13): metoda `Category()` u `CorruptionError` (interfejs `categorized` iz `internal/engine/contracts.go`; Go ne dozvoljava polje i metodu istog imena) i polje `Category` u `ScanResult`, ne samo slobodan tekst `Reason`. |
| 6 | Put mutacije u 10 koraka (`mutate.go`) | 3 | Linija `Sync` je iznad linije upisa u MemTable; oba pod istom bravom. |
| 7 | Rotacija i backpressure (`rotate.go`) | 3–4 | Čekanje pušta bravu, poštuje rok, budi se na `FAILED`. |
| 8 | `inspect wal` | 1–2 | Samo čita, ništa ne popravlja ni čisti. Ispisuje format i verziju, status kontrolnih suma, segmente po ID-ju, zapise sa offset-om, `mutationSequence` i vrstom (tombstone ≠ prazna vrednost), za `TORN_TAIL` offset početka okvira i EOF, a za `CORRUPT` offset, razlog i kategoriju. `VALID` i `TORN_TAIL` izlaz 0; `CORRUPT`, nepodržana verzija i nedostajući objekat različito od 0. |
| 9 | Sedam hook-ova (lista ispod) + priprema stanja za tvoje hook-ove u MDL-002 | 3 | Svaki se vidi u katalogu; `prefixBytes` radi preko upita registra (vidi „Od Fiće“), i sa `afterHits > 0`. |
| 10 | Scenariji WAL-001 do 006 i FLS-007 | 8–10 | Svaki prolazi sa tri različita seed-a. |
| 11 | Čitanje specifikacije i priprema odbrane | 5 | Bez koda pred sobom odgovaraš na pitanja sa kraja ovog dokumenta i na osam pitanja iz §34; za tuđe delove pratiš jedan `PUT` od HTTP-a do `Sync` i jedan flush do brisanja WAL-a. |

Redosled: scenarije iz zadatka 10 ne piši na kraju. Svaki počni čim postoje delovi koje dodiruje (harness, a za restart i Bokijev oporavak), po `CLAUDE.md` §8.1: prvo test koji pada, pa kod (§28, §35).

## Tvoji testovi

| ID | Šta se radi | Šta mora da važi |
|---|---|---|
| WAL-001 | Reset brojača; najmanje 25 sekvencijalnih potvrđenih mutacija (PUT, prepisivanje, `DELETE`, `DELETE` nepostojećeg, prazna i binarna vrednost); SIGKILL; restart; jedna nova mutacija; SIGKILL; restart | Svaki ključ i nekoliko ograničenih SCAN-ova tačno kao model; pre SIGKILL-a `walForcesSucceeded` = broj potvrđenih mutacija; u novom procesu `walRecordsReplayed` = broj važećih zapisa iznad `flushedThroughSequence` (nije konstanta, osoblje sme da smanji prag); nov aktivni WAL pre `READY`; nova mutacija dobija `nextSequence` = najveći važeći seq + 1 i preživljava drugi pad. |
| WAL-002 | Po podslučaju nov volumen: potvrđeni `PUT(base1,V1)`, `PUT(base2,V2)`; `L` = dužina aktivnog WAL-a; dužina okvira `PUT(torn,T)` nezavisno (`30 + k + v`, bez `wal.EncodeFrame`); `CRASH` na `wal.after-record-prefix`, tri preseka: u zaštićenom zaglavlju (`1..7`), odmah posle njega (`8`), bajt pre kraja okvira (`frameLength−1`); restart; SIGKILL; restart | Pre oporavka `inspect wal` kaže `TORN_TAIL` na offsetu `L`. Prvi oporavak: `READY` bez `CORRUPT`, odseca tačno na `L`, `walTornTailsTruncated=1`. Posle oba restarta `base1=V1`, `base2=V2`, `torn` je `NOT_FOUND`. Drugi oporavak: `walTornTailsTruncated=0`; ako stari segment još postoji, kraj mu je `L`. |
| WAL-003 | Najmanje tri potvrđene mutacije samo u WAL-u, iza ciljnog okvira još jedan kompletan; SIGKILL, klon po podslučaju; jedan promenjen bajt, ista dužina fajla: (a) bajt pod CRC-om, (b) CRC, (c) dužina ili komplement, (d) zaglavlje segmenta | `FAILED`, ready i javni KV `503`; `lastFatalError` i log nose segment, offset i stabilnu kategoriju prve provere koja padne po redosledu iz `FORMAT.md`: (b) `CHECKSUM`, (c) `WAL_LENGTH_GUARD`, (d) `CHECKSUM` (CRC zaglavlja se proverava prvo), (a) `WAL_FRAME` ako novi bajt obori proveru polja (korak 6, npr. `k`, `v`, nevažeći znak ključa), inače `CHECKSUM`; fajl se ne skraćuje; kasniji okviri se ne primenjuju; `inspect wal` kaže `CORRUPT` na izmenjenom okviru ili zaglavlju, izlaz različit od 0. |
| WAL-004 | Po podslučaju čist volumen, potvrđen `PUT(base,V)`, reset brojača; `IO_ERROR` na (a) `wal.before-append`, (b) `wal.after-record-prefix` sa strogim `prefixBytes`, (c) `wal.after-append.before-sync`; `PUT(candidate,C)`, `GET(candidate)`, još jedna mutacija (`PUT` ili `DELETE`); SIGKILL; restart | Pre restarta: kandidat dobija `500 STORAGE_IO`, nikad nije vidljiv, `engineMode=FAILED`, sledeća mutacija `503 NODE_NOT_READY` bez novog WAL bajta. (a) WAL ne raste, `walBytesWritten` +0; (b) `walBytesWritten` +`prefixBytes`, `walAppendsCompleted` +0; (c) `walAppendsCompleted` +1, `walForceAttempts` +1, `walForcesSucceeded` +0. Posle restarta uvek `READY` i `base=V`; (a) i (b) kandidata nema, (b) se odseca kao `TORN_TAIL` (`walTornTailsTruncated=1`), nikad `CORRUPT`; (c) tačno `C` ili ništa. |
| WAL-005 | `CRASH` na `wal.after-sync.before-memtable` za `PUT(alpha,A)` (filter na ID zahteva); čeka se izlazak procesa; restart; `GET` i status; još jedan restart; `GET`. Osoblje sme dodati drugi pad na `recovery.after-wal-replay.before-ready`. | Klijent nema odgovor (ni izmišljenu grešku); `alpha=A` posle oba restarta. Prvi oporavak: zapis je u `walRecordsReplayed`, `walTornTailsTruncated=0`, nema `CORRUPT`, `nextSequence` iznad njegovog seq, nov aktivni WAL pre `READY`; replay ne dopisuje kopiju (`walAppendAttempts=0` u novom procesu pre nove mutacije). |
| WAL-006 | `CRASH` na `wal.after-append.before-sync` | Kandidat je `C` ili ga nema; `base` i kasniji `after` preživljavaju; nema sudara rednih brojeva. |
| FLS-007 | Prag `S`, vrednosti sa `entryBytes ≥ S`; `PAUSE` na `sstable.after-write.before-sync` (jedno aktiviranje, `pauseTimeoutMs` duži od testa); `PUT old`, `PUT current`, pa treći `PUT` sa dugim rokom | Prva dva `PUT`-a uspevaju; treći se ne završava pre `release`. Tokom pauze status: `immutableMemtable` postoji, `activeMemtable.rotationRequired=true`, `writeBackpressure=true`, `backpressuredWriters ≥ 1`, nikad druga nepromenljiva. Posle `release` treći `PUT` uspeva u roku; kad održavanje miruje, `flushPublications` ≥ 1 i `writeBackpressure=false`; posle restarta sve tri vrednosti. |

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje | `IO_ERROR` |
|---|---|---|
| `wal.before-append` | Nijedan bajt novog zapisa ne postoji. | Da: nijedan bajt okvira, bez uspeha, put upisa `FAILED`. |
| `wal.after-record-prefix` | Upisan je tačno `prefixBytes` bajtova jednog okvira. | Da: prefiks ostaje na disku (bez `Truncate` u procesu), bez uspeha, `FAILED`; posle restarta oporavak odseca tačno taj prefiks, kandidat odsutan. |
| `wal.after-append.before-sync` | Ceo okvir je predat fajlu, `Sync` nije urađen. | Da: zapis nije vidljiv, bez uspeha, `FAILED`; posle restarta kandidat je odsutan ili ceo. |
| `wal.after-sync.before-memtable` | `Sync` je uspeo; zapis nije u MemTable. | — |
| `memtable.after-apply.before-response` | Mutacija je trajna i vidljiva; klijent još nema odgovor. | — |
| `rotation.after-new-wal-sync.before-switch` | Nov prazan segment je trajan; stari par je i dalje aktivan. | — |
| `rotation.after-switch.before-flush` | Stara tabela je zamrznuta, nova aktivna; SSTable još ne postoji. | — |

## Na šta agent najčešće pogreši u tvom delu

Ceo spisak je u `CLAUDE.md` §10, grupe A, B i C. Najskuplje greške:

- `bufio.Writer` ispred WAL fajla bez `Flush()` pre `Sync()`.
- Upis u MemTable pre `Sync`, sa „poništavanjem“ ako `Sync` padne.
- Odsecanje kompletnog okvira sa lošim CRC-om jer je „blizu kraja fajla“.
- Ponovni pokušaj `Sync` posle greške umesto prelaska u `FAILED`.
- Group commit ili periodični fsync „radi performansi“. Testovi broje jedan force po mutaciji.
- `os.Rename` novog segmenta preko postojećeg fajla bez provere.
- Čekanje na backpressure sa `sync.Cond` bez roka, ili uz držanje brave.
- Replay koji dopisuje zapise u nov WAL.

## Šta ti treba od drugih i šta daješ

- **Od Fiće:** `failpoint.Hit(ctx, ime) error` (tip `fsio.Hook`; prve nedelje može samo da vraća `nil`), harness za scenarije i upit registra za `wal.after-record-prefix` (npr. `failpoint.Prefix(ctx, ime, frameLength) (ctx2, n, ok)`). WAL ga zove jednom po okviru, pre upisa: u jednom koraku broji pogodak (`afterHits`, `maxTriggers`, filteri), odlučuje o okidanju i vraća `prefixBytes`; registar beleži `n` i `frameLength` u statusu tokena i u logu. Kad je `ok`: `fsio.WriteFull(ctx, f, b[:n], "wal.before-append")`, pa `fsio.WriteFull(ctx2, f, b[n:], "wal.after-record-prefix")`; hook drugog poziva izvršava već donetu odluku (`CRASH`, `PAUSE`, `IO_ERROR`) i ne broji pogodak ponovo. Inače ceo okvir ide jednim pozivom. Tačan potpis i ponašanje kad `prefixBytes` nedostaje ili je van `1..frameLength−1` dogovarate ti i Fića i upisujete u `DESIGN.md`.
- **Od Bokija:** brave i stanja mehanizma, MemTable.
- **Od Mite:** buđenje pisaca koji čekaju backpressure posle objave flush-a (§19.2 korak 11, §13.1): flush pod write lock-om zove funkciju iz `rotate.go` koja zatvara kanal čekanja.
- **Daješ Bokiju:** `ScanSegment` za jedan segment, odsecanje nepotpunog kraja, kreiranje segmenta i alokator WAL ID-ja (u §21.1: provere unutar segmenta iz koraka 8, korak 9 i korak 12). Sortiranje segmenata po ID-ju i proveru `sequence` preko granice segmenata radi Boki (`FORMAT.md`, „Redosled provera“).
- **Daješ Miti:** najveći važeći redni broj po segmentu (`LastSequence`), da bi flush znao koje segmente sme da obriše; `0` znači da segment nema zapisa (u statusu `maxSequence: null`), a ne da je pokriven. I rotaciju na zahtev iz `rotate.go` (npr. `rotateLocked`): ručni flush je zove pod `maintenanceLock` → `engineLock` kad su ciljni zapisi još u aktivnoj tabeli (§19.2 korak 1, §23.1 korak 2).
- **Daješ svima:** `fsio`.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Zašto WAL force mora da bude pre upisa u MemTable? Pokaži obe linije u kodu.
2. Zašto mutacija na koju klijent nije dobio odgovor sme da se pojavi posle restarta?
3. Po čemu se nepotpun završni okvir razlikuje od kompletnog okvira sa lošom kontrolnom sumom? Zašto se drugi ne odseca?
4. Šta se dešava ako `Sync` vrati grešku? Zašto se ne pokušava ponovo?
5. Šta se menja u ishodu ako failpoint pomerimo sa `wal.after-sync.before-memtable` na `wal.after-append.before-sync`?
6. Koji WAL segment štiti koju MemTable neposredno posle rotacije?
7. Zašto pisac koji čeka zbog backpressure-a mora da pusti bravu?
8. Zašto SIGKILL test ne može da dokaže da je `Sync` pozvan, i čime se to onda dokazuje?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Ti mu daješ ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj; tvrdnja da test prolazi bez izlaza komande ne važi. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7; ako ne umeš da ga ponoviš svojim rečima, zadatak nije gotov.
