# CLAUDE.md — dlsm (distribuirana LSM baza, predmet Veliki podaci)

Važi za sve članove tima i sve AI agente u ovom repozitorijumu. Odgovaraj na srpskom.

**Merodavnost:** `docs/spec/Checkpoint_1.md` i `docs/spec/Project_Info.md` → ovaj fajl → sve ostalo. Ako se ovaj fajl i specifikacija razlikuju, važi specifikacija; prijavi razliku članu tima. Nikad ne popunjavaj prazninu pretpostavkom „kako baze obično rade“.

## 0. Pravila koja se nikad ne krše

1. **Ne nagađaj.** Pre rada na komponenti pročitaj njen odeljak specifikacije (§3). Ako pravilo nije jasno: stani, navedi odeljak i pitaj člana tima.
2. **Bez zabranjenih zamena.** Nikakva gotova baza, LSM ili KV biblioteka (RocksDB, Pebble, Badger, bbolt, LevelDB, SQLite…), bez `encoding/gob`. Nova zavisnost samo uz odluku tima.
3. **Redosled trajnosti:** svi bajtovi WAL okvira upisani → `Sync()` uspeo → MemTable → odgovor `200`. Nikad drugačije.
4. **I/O greška na putu upisa** (append ili `Sync`) → `FAILED`. Bez ponovnog pokušaja, bez daljeg dopisivanja. Greška nikad ne postaje uspeh.
5. **Oštećenje nije odsustvo.** Kompletan zapis, blok ili referenciran fajl sa lošom kontrolnom sumom → izričit otkaz. Nikad `NOT_FOUND`, nikad preskakanje, nikad tiha popravka.
6. **SSTable pripada bazi samo ako je u `MANIFEST.json`.** Stanje se nikad ne gradi listanjem direktorijuma.
7. **Brisanje je poslednje.** Stari WAL ili SSTable briše se tek kad je novi manifest trajan (sync fajla + rename + sync direktorijuma).
8. **Testovi:** bez `time.Sleep` kao dokaza; bez slabljenja oracle-a da test prođe; bez prepoznavanja ID-ja testa u produkcionom kodu; bez lažiranja brojača, statusa ili logova.
9. **Referentni model** (`test/model`) ne uvozi produkcioni kod za merge, WAL ili SSTable.
10. **Van obima, ne dodavati:** group commit, block/page cache, leveled ili size-tiered compaction, brisanje tombstone zapisa, kompresija, TTL, mmap i zero-copy, benchmark-i; u CP1 ni mreža između čvorova, particije, replikacija, Raft.
11. **Git:** bez `Co-Authored-By`, bez „Generated with Claude Code“, bez linka sesije (§9).
12. **Posle svakog zadatka objasni** članu tima šta je urađeno i zašto (§8.7). Tim brani kod usmeno i asistent pita bilo kog člana o bilo kom delu.

## 1. Projekat ukratko

- **CP1 (trenutno):** lokalni LSM mehanizam na jednom čvoru: WAL, MemTable (aktivna + najviše jedna nepromenljiva), SSTable (blokovi, retki indeks, Bloom filter), manifest, flush, major compaction, oporavak. 33 obavezna testa, 21 failpoint. Jedan Docker servis `standalone`, volumen na `/var/lib/dlsm`.
- **CP2/CP3:** isti mehanizam ugrađuje se u svaku repliku (16 particija, faktor replikacije 3, kvorum upisa 2, Raft samo za metapodatke). Zato jezgro (`internal/engine` i paketi ispod) ne zna za HTTP, Docker, particije, heširanje ni epohe; direktorijum podataka je parametar. Ne izmišljaj CP2 pravila unapred.
- **Ocena CP1:** 12 implementacija + 6 testovi + 7 odbrana (minimum 4 od 7).

## 2. Stack

- **Go 1.26.5** (fiksirano specifikacijom). `go.mod` sa `go 1.26.5`, `go.sum` u repou. Build u Docker-u: `GOTOOLCHAIN=local`, produkcioni binar `CGO_ENABLED=0`. Ne spuštaj verziju i ne koristi novije API-je.
- **CP1 koristi samo standardnu biblioteku.** HashiCorp Raft v1.7.3 dolazi tek u CP2 i samo za metapodatke.
- Paketi: `net/http`, `encoding/json`, `encoding/binary` (BigEndian), `hash/crc32` (Castagnoli), `crypto/sha256`, `log/slog`, `sync`, `sync/atomic`, `context`, `os`, `io`, `slices`, `container/heap`, `math/rand/v2`.
- MemTable: sortirani slice + `slices.BinarySearchFunc` (osnova tima). Go nema uređenu mapu u standardnoj biblioteci.
- Imena iz specifikacije: `mutationSequence`, `walSegmentId`, `memtableGeneration`, `tableId`, `manifestGeneration`. Nikad goli `version`, `generation`, `id`.

## 3. Gde šta piše

Fajlovi specifikacije su veliki (3865 i 1320 linija). Ne čitaj ih cele: `Grep "^## 16\."` za odeljak ili ``Grep "^#### `CP1-WAL-005`"`` za scenario, pa `Read` sa `offset`/`limit`.

| Tema | Checkpoint_1.md | Project_Info.md |
|---|---|---|
| Zapis, redni brojevi, invarijante I1–I9 | §6, §7 | §10 |
| Put mutacije, WAL | §9, §16 | — |
| MemTable, rotacija, backpressure | §10 | — |
| `GET`, `SCAN` | §11, §12 | §18 |
| Brave i konkurentnost | §13 | — |
| Raspored na disku, prva inicijalizacija, pravila formata | §14, §15 | §23 |
| SSTable, indeks, Bloom | §17 | — |
| Manifest, flush, compaction | §18, §19, §20 | — |
| Oporavak, mašina stanja | §21, §22 | — |
| Admin operacije, status, brojači, inspect | §23, §24, §25 | §20, §24 |
| Failpoint-i | §26 | §21 |
| Javni API, greške, zaglavlja | „Preuzeta pravila interfejsa“ | §17, §18 |
| Testovi, izveštaj | §28, §29, §30 | §25, §26 |
| Predaja, rubrika, odbrana | §31–§34, Dodatak A | §11 |

## 4. Tim i vlasništvo

| Član | Oblast | Paketi i fajlovi | Testovi |
|---|---|---|---|
| **Paja** | WAL, put mutacije, rotacija | `internal/wal`, `internal/fsio`, `internal/engine/{mutate,rotate}.go`, `inspect wal` | WAL-001…006, FLS-007 |
| **Dimi** | SSTable i čitanje | `internal/sstable`, `internal/engine/{read,scan}.go`, `inspect sstable` | SST-001…006, API-003 |
| **Mita** | Manifest, flush, compaction | `internal/manifest`, `internal/engine/{flush,compact}.go`, `inspect manifest` | FLS-001…006, CMP-001…005 |
| **Boki** | Jezgro, konkurentnost, oporavak | `internal/record`, `internal/memtable`, `internal/engine/{engine,state,init,recover}.go`, `test/model` | API-001, 002, 004, 005, WAL-007, WAL-008, MDL-001 |
| **Fića** | Platforma i test infrastruktura | `cmd/dlsm`, `cmd/dlsm-tests`, `internal/{httpapi,failpoint,stats}`, `test/harness`, `Dockerfile`, `docker-compose.yml`, `dbctl` | MDL-002 |

Detalji po članu: `docs/tim/<ime>.md`. Radi u paketima člana za kog radiš. Izmena tuđeg paketa ili zajedničkog interfejsa ide kao mali zaseban commit uz napomenu vlasniku. Ne refaktoriši tuđi kod usput.

## 5. Struktura i komande

```text
cmd/dlsm/          serve + inspect          internal/sstable/   builder, reader, indeks, Bloom, iterator
cmd/dlsm-tests/    runner 33 scenarija      internal/manifest/  manifest, alokator tableId
internal/record/   zapis, ključ, poređenje  internal/engine/    mutacija, čitanje, flush, compaction, oporavak
internal/fsio/     fajl operacije + hook    internal/httpapi/   8080 javni, 8082 admin
internal/failpoint/ registar, akcije        internal/stats/     brojači
internal/wal/      format, writer, reader   test/{model,harness,scenarios}/
internal/memtable/                          docs/{spec,tim}/  reports/  config/cluster.json
README.md  DESIGN.md  FORMAT.md  AI_USAGE.md  docker-compose.yml  dbctl
```

```bash
./dbctl build | up standalone | down | reset | status | logs
./dbctl test checkpoint-1 --list            # tačno 33 ID-ja
./dbctl test checkpoint-1 --seed 12345      # svih 33 + reports/checkpoint-1-12345.json
./dbctl test checkpoint-1 --case CP1-WAL-005 --seed 12345
./dbctl inspect manifest | wal | sstable <fajl-ili-tableId>
gofmt -l . && go vet ./... && go test -race -count=1 ./...   # -race traži CGO_ENABLED=1
```

## 6. Fiksne vrednosti (ne menjati)

- **Javni API, port 8080:** `PUT /v1/kv/{key}` sa telom `{"value":"<Base64>"}`, `GET /v1/kv/{key}`, `DELETE /v1/kv/{key}`, `GET /v1/scan?start=&end=&limit=`.
- **Zaglavlja:** `X-Request-Id` 1–64 znaka `[A-Za-z0-9._:-]`, vraća se u odgovoru. `X-Request-Timeout-Ms` 100..10000, podrazumevano 5000. Javni odgovori nose `Cache-Control: no-store`.
- **Ključ:** 1–128 ASCII `[A-Za-z0-9._~-]`, poređenje po bajtovima kao neoznačenim vrednostima. **Vrednost:** 0..262144 dekodiranih bajtova, standardni Base64 sa dopunom; `""` je važeća prazna vrednost, `null` nije.
- **SCAN:** `[start,end)`, `start < end`, `limit` obavezan 1..1000, limit broji žive ključeve posle spajanja.
- **Standalone polja:** `partitionId=0`, `epoch=0` u svakom odgovoru (i u `404`); scan vraća `observedPartitions:[{"partitionId":0,"epoch":0}]`.
- **Uspeh:** `{"status":"OK","requestId",…,"partitionId":0,"epoch":0}`; `GET` dodaje `key`, `value`; `SCAN` dodaje `items[{key,value}]`, `count`, `observedPartitions`.
- **Greška:** `{"status":"ERROR","code","message","requestId","retryable","partitionId","epoch"}`. `400 INVALID_REQUEST | VALUE_TOO_LARGE`, `404 NOT_FOUND`, `500 STORAGE_IO | INTERNAL_ERROR`, `503 NODE_NOT_READY`, `504 DEADLINE_EXCEEDED`, `409 MAINTENANCE_CONFLICT` samo ako tim odluči da ne serijalizuje održavanje.
- **Admin, port 8082:** `GET /health/live`, `GET /health/ready` (200 samo u `READY`, inače 503 sa lifecycle stanjem), `GET /admin/v1/status`, `GET /admin/v1/storage/status`, `POST /admin/v1/storage/{flush,compact,stats/reset}`, `GET /admin/v1/failpoints/catalog`, `PUT|GET|DELETE /admin/v1/failpoints/{token}`, `POST /admin/v1/failpoints/{token}/release`, `DELETE /admin/v1/failpoints`.
- **Stanja:** lifecycle u CP1 `RECOVERING | READY | FAILED`; `engineMode` `RECOVERING | SERVING | BACKPRESSURED | FAILED` (`SERVING` i `BACKPRESSURED` su oba `READY`). Iz `FAILED` nema povratka u istom procesu.
- **Disk:** `/var/lib/dlsm/{LOCK, node.json, lsm/{MANIFEST.json, wal/wal-<20 cifara>.log, sst/sst-<20 cifara>.sst, tmp/}}`. Privremeni: `tmp/sst-<id>.sst.tmp`, `tmp/MANIFEST-<generation>.tmp`.
- **Početne vrednosti:** prvi `sequence` 1; `flushedThroughSequence` 0; generacija manifesta 0; `nextTableId` 1; WAL segment 1; generacija MemTable 1.
- **Redni broj:** `int64`, opseg 1..2^63−1, na disku 8 bajtova big-endian; iscrpljenje → `FAILED`.
- **MemTable:** `entryBytes = 32 + len(key) + len(value)` (tombstone i prazna vrednost: 0 za vrednost). `MEMTABLE_MAX_BYTES` podrazumevano 1 MiB, podesivo.
- **WAL (preporučeni format, osnova tima):** zaglavlje 24 B = `LSMWAL01` | verzija u16=1 | rezervisano u16=0 | segmentId u64 | CRC32C(0..19). Okvir = `totalFrameLength` u32 (=30+k+v) | komplement u32 | verzija zapisa u16=1 | vrsta u8 (1 PUT, 2 DELETE) | rezervisano u8=0 | sequence u64 | k u16 (1..128) | v u32 (0..262144, za DELETE tačno 0) | ključ | vrednost | CRC32C(bajtovi 8..25+k+v). Najmanji okvir 31 B, najveći 262302 B.
- **SSTable:** blok cilja 4096 B kodiranih zapisa (veći zapis je sopstveni blok); retki indeks = prvi ključ, offset i dužina svakog bloka; Bloom `m = max(64, 10·n)` bitova zaokruženo na bajtove, `k = 7`, `h1`,`h2` = prva dva 8-bajtna dela SHA-256(ključ), `h2 |= 1`, proba `i` = `(h1 + i·h2) mod m`; najviše 5% lažno pozitivnih.
- **Compaction:** automatski kad su ≥ 4 objavljene SSTable, ručno sa ≥ 2; jedan izlaz; tombstone ostaje; `flushedThroughSequence` se ne menja.
- **Env:** `TEST_MODE=true`, `MEMTABLE_MAX_BYTES`, `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64`.
- **Budžeti:** build 5 min (topao keš), standalone ready 20 s, jedan scenario 90 s, ceo CP1 skup 5 min.
- **Izveštaj:** `reports/checkpoint-1-<seed>.json` sa `schemaVersion:1`, `suite:"checkpoint-1"`, `seed` (string), `selectedCaseIds`, `cases[{id,status,seed,durationMs,artifactPaths}]`; status `PASSED | FAILED | SKIPPED`.

**Failpoint-i (21, svi podržavaju `PAUSE` i `CRASH`; ◆ = obavezan i `IO_ERROR`):**
`wal.before-append`◆ · `wal.after-record-prefix`◆ · `wal.after-append.before-sync`◆ · `wal.after-sync.before-memtable` · `memtable.after-apply.before-response` · `rotation.after-new-wal-sync.before-switch` · `rotation.after-switch.before-flush` · `scan.after-snapshot.before-merge` · `sstable.after-write.before-sync`◆ · `sstable.after-sync.before-rename`◆ · `sstable.after-rename.before-directory-sync`◆ · `manifest.after-temp-sync.before-rename`◆ · `manifest.after-rename.before-directory-sync`◆ · `flush.after-sstable-finalize.before-manifest` · `flush.after-manifest-publish.before-wal-delete` · `compaction.after-selection.before-output` · `compaction.after-output-finalize.before-manifest` · `compaction.after-manifest-publish.before-input-delete` · `recovery.after-manifest-load` · `recovery.after-wal-tail-truncate` · `recovery.after-wal-replay.before-ready`

Efekat `IO_ERROR`: tri `wal.*` → bez uspeha, put upisa u `FAILED`. Tri `sstable.*` i `manifest.after-temp-sync.before-rename` → pokušaj održavanja propada, stara merodavnost ostaje. `manifest.after-rename.before-directory-sync` → ništa se ne briše, `FAILED`, potreban restart.

## 7. Obavezni redosledi

Svaki korak je granica na kojoj test može da sruši proces. Ne spajaj, ne preskači, ne menjaj redosled.

- **Mutacija (§9):** 1 validacija bez dodira stanja → 2 ulazak u kritičnu sekciju → 3 `FAILED`? odbij; backpressure? čekaj do roka → 4 dodeli `sequence` → 5 kodiraj ceo okvir u memoriji → 6 dopiši sve bajtove → 7 `Sync()` → 8 primeni na aktivnu MemTable → 9 vidljivo čitaocima → 10 izađi i vrati `200`. Tačka linearizacije je uspešan `Sync`.
- **Trajno objavljivanje fajla (uvek 4 koraka):** svi bajtovi u `lsm/tmp/` → `Sync()` fajla → atomski rename → `Sync()` roditeljskog direktorijuma.
- **Rotacija (§10):** 1 novi WAL segment protokolom iznad (zaglavlje, sync, rename u `wal/`, sync `wal/`) → 2 zamrzni aktivnu MemTable sa njenim WAL-om → 3 atomski postavi novi par (MemTable, WAL) → 4 predaj zamrznutu flush-u. Ako korak 1 ne uspe, stari par ostaje aktivan.
- **Manifest (§18.1):** 1 ceo sledeći manifest u `tmp/MANIFEST-<gen>.tmp` → 2 sync → 3 rename preko `lsm/MANIFEST.json` → 4 sync `lsm/` → 5 tek tada zameni pogled u memoriji i briši zastarelo.
- **Flush (§19.1):** 1 postoji aktivni par → 2 uzmi nepromenljivu (FIFO) → 3 novi `tableId` → 4 piši `tmp/sst-<id>.sst.tmp` → 5 završi blokove, indeks, filter, footer → 6 sync → 7 rename u `sst/` → 8 sync `sst/` → 9 sledeći manifest (+tabela, `flushedThroughSequence` = najveći seq te generacije) → 10 objavi manifest → 11 zameni pogled, povuci nepromenljivu, probudi pisce → 12 obriši potpuno pokrivene WAL segmente → 13 sync `wal/`.
- **Compaction (§20.3):** 1 zabeleži ID-jeve ulaza pod stabilnim pogledom → 2 k-way merge u privremeni izlaz → 3 sync → 4 rename → 5 sync `sst/` → 6 proveri u najnovijem manifestu da su svi ulazi još tu → 7 objavi manifest (−ulazi, +izlaz, ostalo netaknuto) → 8 zameni pogled → 9 obriši ulaze kad ih nijedan čitalac ne koristi → 10 sync `sst/`.
- **Oporavak (§21.1):** 1 `LOCK` → 2 `node.json` i direktorijumi → 3 manifest (početni prazan samo za dokazano novu bazu) → 4 validiraj svaku referenciranu SSTable strimovanjem → 5 klasifikuj fajlove (referenciran, privremen, orphan; WAL kandidati) → 6 obriši privremene i orphan, sync direktorijuma → 7 WAL segmenti rastuće po ID-ju → 8 validiraj zaglavlja i okvire → 9 odseci i sync-uj samo nepotpun završni okvir → 10 replay `seq > flushedThroughSequence` u jednu oporavljenu nepromenljivu MemTable → 11 `nextSequence = max(flushedThroughSequence, najveći važeći WAL seq) + 1` → 12 nov WAL segment + prazna aktivna MemTable → 13 obriši prazne i potpuno pokrivene stare segmente → 14 izgradi indekse i filtere u memoriji → 15 `READY`.
- **GET (§11):** aktivna → nepromenljiva → SSTable (opseg ključeva → Bloom → binarna pretraga retkog indeksa → jedan blok → CRC → pretraga u bloku). Pobeđuje najveći `sequence`; tombstone je `NOT_FOUND`.
- **SCAN (§12):** jedan stabilan pogled → iterator po izvoru pozicioniran preko indeksa → min-heap po ključu → izvadi sve verzije najmanjeg ključa → najveći `sequence` → emituj samo `PUT` → pomeri sve iteratore koji su učestvovali → stani na `limit` živih ili na `end`.
- **Brave (§13, osnova tima):** `engineLock` (`sync.RWMutex`): `PUT`/`DELETE` drže write lock kroz ceo put uključujući `Sync`; `GET`/`SCAN` read lock. `maintenanceLock` (`sync.Mutex`) drži se tokom celog flush ili compaction posla. Redosled uvek `maintenanceLock` → `engineLock`. Skupa izgradnja SSTable ide van `engineLock`; objava pod write lock-om.

## 8. Procedure (skilovi)

Kad zadatak odgovara jednoj od ovih procedura, prati je korak po korak.

**8.1 Scenario `CP1-…`.** (1) Pročitaj ceo scenario u §29 i „Zajednička pravila za svaki scenario“. (2) Na vrh testa upiši 7 delova: početno stanje, operacije, failpoint ili oštećenje, ishod klijenta po mutaciji, logički model posle restarta, fajlovi i lifecycle, invarijanta + šta test ne dokazuje. (3) Napiši test preko `test/harness`, sa parametrima koje osoblje sme da menja (§30). (4) Pokreni `./dbctl test checkpoint-1 --case <ID> --seed 12345`; mora da padne dok koda nema. (5) Najmanja izmena produkcionog koda. (6) Ponovi sa tri seed-a, pa celu kategoriju, pa `go test -race` paketa. (7) Dopiši `AI_USAGE.md`.

**8.2 Operacija koja trajno objavljuje fajl.** Privremeni fajl u `lsm/tmp/` → svi bajtovi → `Sync` → provera odredišta (§10-A4) → rename → `Sync` direktorijuma → tek onda ono što od fajla zavisi. Hook na svakoj granici iz §6. Test pada za svaku granicu.

**8.3 Promena formata na disku.** Predlog timu → `FORMAT.md` (tabela bajtova + hex primer) → koder, dekoder i inspektor u istom commit-u → round-trip test i test oštećenja svakog polja → verzija formata → javi svima čiji testovi prave pripremljene volumene.

**8.4 Failpoint.** Ime tačno iz §6 → hook na granici koju ime opisuje → akcije → katalog endpoint → test koji čeka `TRIGGERED` ili izlazak procesa → mapa pokrivenosti u MDL-002.

**8.5 Test pada.** ID scenarija → oracle iz §29 → izveštaj i trag → `inspect` i status → tabela iz Dodatka A (šta je potvrđeno, koji bajtovi su možda na disku, koji manifest je merodavan, šta se replay-uje, šta je orphan, šta sme biti dvosmisleno, koja invarijanta) → tek onda kod. Oracle se menja samo uz citat odeljka koji dokazuje da je test bio pogrešan.

**8.6 Pre commit-a.** `gofmt -l .` prazno; `go vet ./...`; `go test -race -count=1 ./...`; pogođeni scenariji prolaze; `DESIGN.md`, `FORMAT.md`, `AI_USAGE.md` ažurirani ako se menjalo ponašanje ili format; poruka bez atribucije.

**8.7 Objašnjenje vlasniku (posle svakog zadatka, kratko).** Koji fajlovi su promenjeni. Koju invarijantu (I1–I9) kod čuva. Tačna linija granice: `Sync`, objava u MemTable, rename manifesta ili zamena pogleda. Šta se dešava pri padu neposredno pre i posle te linije. Dva ili tri pitanja koja asistent može postaviti, sa odgovorima. Šta nije pokriveno testom.

**8.8 Pregled tuđeg PR-a.** Redosled trajnosti; obrada svake greške `Write`/`Sync`/`Close`/`Rename`; brave i njihov redosled; brojači na tačnim granicama; oracle proverava i fizičko stanje.

## 9. Git i dokumenti

- Commit poruke i PR opisi **bez** `Co-Authored-By`, bez „Generated with Claude Code“, bez linkova sesije. `.claude/settings.json` u repou to isključuje (`"attribution": {"commit": "", "pr": ""}`); ovo pravilo važi i ako podešavanje zakaže.
- Format poruke: `<oblast>: <šta> (<ID scenarija ako postoji>)`, npr. `wal: odsecanje nepotpunog završnog okvira (CP1-WAL-002)`.
- Grana po zadatku, bez `push --force` na `main`, bez commit-a koji obara postojeće scenarije.
- Ime grane: `<ime>/<vrsta>/<kratak-opis>`, uvek od najnovijeg `main`. `<ime>` je član koji pravi granu i za koga agent radi: `paja`, `dimi`, `mita`, `boki`, `fica`. `<vrsta>`: `feat` (nova funkcionalnost), `fix` (ispravka), `test` (scenario ili test), `docs` (dokumenti), `chore` (build, alati, održavanje). `<kratak-opis>` malim slovima, reči spojene crticom. Primeri: `paja/feat/wal-writer`, `fica/test/cp1-mdl-002`, `mita/fix/manifest-dir-sync`. Agent ne pravi granu dok ne zna za kog člana radi.
- `AI_USAGE.md` je obavezan deo predaje: posle svakog značajnog zadatka red sa alatom, komponentom ili testom, načinom pregleda i validacije, poznatim slabostima.
- `DESIGN.md` (granice modula, linearizacija, brave i redosled, rotacija i backpressure, čitanje i merge, objavljivanje, oporavak i politika oštećenja, svako odstupanje od preporuke) i `FORMAT.md` (tačni bajtovi, kontrolne sume, granice dužina, polja manifesta, hex primer WAL zapisa i male SSTable) menjaju se u istom commit-u kad i kod.
- U `reports/` se commit-uje samo završni izveštaj za predaju.

## 10. Greške koje agenti prave na ovom projektu

### A. Go i fajl sistem
1. `bufio.Writer` ispred fajla: bez `Flush()` pre `Sync()` sinhronizuje se prazan fajl. WAL piši direktno u `*os.File`.
2. Proveri i `n` i `err` od `Write`. `walBytesWritten` raste za `n` i kad poziv ne uspe.
3. `Close()` ne radi fsync i može vratiti grešku. Na putu upisa nema `defer f.Close()` bez provere.
4. `os.Rename` tiho prepisuje postojeće odredište. To je ispravno samo za `MANIFEST.json`. Za SSTable i WAL segment postojeće odredište je greška: `os.Lstat` pre rename-a, ili `os.Link` + `os.Remove`.
5. Posle rename, create ili remove koji mora biti trajan: `os.Open(dir)` pa `Sync()`.
6. Privremeni fajl je uvek u `lsm/tmp/`. Nikad `os.TempDir()` ni `/tmp` (drugi fajl sistem, rename nije atomski).
7. Greška `Sync()` je konačna za proces. Ponovljen `Sync` može lažno uspeti.
8. `io.ReadFull`, ne goli `Read`. `io.EOF` = čist kraj (0 bajtova), `io.ErrUnexpectedEOF` = presečeno.
9. SSTable se čita sa `ReadAt`. `Seek` + `Read` na deljenom handle-u je trka.
10. Pre `make([]byte, n)` proveri `n` prema granicama iz §6. Dužina iz fajla je nepouzdana.
11. `binary.BigEndian.PutUint32/64` eksplicitno. Bez `binary.Write` nad strukturom, bez `unsafe`, bez `gob`.
12. CRC32C je `crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli))`. `crc32.ChecksumIEEE` je drugi polinom. Provera: `"123456789"` → `0xE3069283`.
13. `LOCK`: `syscall.Flock(fd, LOCK_EX|LOCK_NB)`; `*os.File` drži u polju koje živi koliko i proces (GC zatvara nedostupan fajl i pušta bravu). Fajl se ne briše; njegovo postojanje ne znači zauzeto.
14. `os.Exit` ne izvršava `defer`; `log.Fatal` zove `os.Exit(1)`. Trajnost ne sme zavisiti od `defer`.
15. Greške iz `os` sadrže apsolutne putanje. Ne idu u HTTP odgovor, samo u log.
16. `time.Now()` nikad ne određuje koja je verzija novija. Samo dijagnostika i rokovi.
17. Iteracija Go mape je nasumična. Sve što mora biti uređeno (flush, scan, nizovi u statusu, trag testa) ide iz sortirane strukture.
18. Kopiraj bajtove vrednosti pre čuvanja u MemTable. Slice deli memoriju sa baferom zahteva ili bloka.
19. Rezultat testa fajl sistema na Windows ili macOS hostu nije merodavan. Merodavan je Linux kontejner.

### B. WAL i mutacije
1. Odbijen zahtev ne troši `sequence`, ne piše WAL bajt, ne dira MemTable ni manifest. MDL-001 to meri.
2. `sequence` se dodeljuje u kritičnoj sekciji. Rupe su u redu; broj se ne vraća nazad.
3. Ceo okvir kodiraj u memoriji i upiši jednim pozivom. Ne polje po polje.
4. MemTable se ne dira pre uspešnog `Sync`. „Upiši pa poništi“ je zabranjeno.
5. Nema group commit-a, asinhronog ni periodičnog fsync-a. Jedan uspešan `Sync` po mutaciji; testovi broje `walForcesSucceeded`.
6. Brojači na tačnim granicama (§24): `walAppendAttempts` pre prvog `Write`; `walAppendsCompleted` posle svih bajtova, pre `Sync`; `walForceAttempts` pre `Sync`; `walForcesSucceeded` posle uspeha.
7. Posle I/O greške: `FAILED`, probudi sve koji čekaju backpressure, odbij kasnije mutacije, ništa ne dopisuj iza neizvesnog kraja.
8. Ako veza pukne ili rok istekne posle `Sync`, mutacija ostaje. Nema kompenzacionog `DELETE` ni rollback-a.
9. Rok zahteva proveravaj pre kritične sekcije i tokom čekanja na backpressure. Posle dodele `sequence` idi do kraja.
10. Redosled provera u reader-u: 8 B zaštićenog zaglavlja → komplement → granice 31..262302 → ostatak okvira → unutrašnje dužine objašnjavaju `totalFrameLength` → vrsta, verzija, ključ → CRC.
11. **Nepotpun završni okvir** (sme `Truncate` + `Sync`) postoji samo kad (a) EOF preseca 8-bajtno zaštićeno zaglavlje ili (b) zaglavlje je važeće, a deklarisani okvir prelazi EOF. **Sve ostalo je oštećenje → `FAILED`:** loš komplement (i u poslednjem zapisu), loš CRC kompletnog okvira (i „blizu EOF-a“), nevažeći okvir u sredini, nepoznata vrsta ili verzija, `sequence` koji nije strogo rastući (i preko granice segmenata), ID u zaglavlju različit od ID-ja u imenu fajla.
12. Loš okvir se ne preskače da bi se nastavilo sa sledećim.
13. Odseca se tačno do početka nepotpunog okvira. Ponovljen oporavak ne odseca ništa više.
14. Replay ne dopisuje u WAL i ne dodeljuje nove brojeve. Segmenti se čitaju po numeričkom ID-ju, ne po redosledu `ReadDir` ni po vremenu izmene.
15. `DELETE` okvir ima dužinu vrednosti tačno 0. Prazan `PUT` je vrsta `PUT` sa dužinom vrednosti 0. Tombstone i prazna vrednost se nigde ne mešaju: WAL, MemTable, SSTable, inspektor, API.
16. Nov segment nastaje protokolom tmp → sync → rename → sync direktorijuma. Oporavak nikad ne nastavlja pisanje u stari segment.
17. Sledeći WAL ID = `max(1, 1 + najveći sintaksno važeći ID u wal/ ili tmp/)`, računat pre čišćenja. Odvojen od ID-jeva tabela.
18. `wal.after-record-prefix`: upiši tačno `parameters.prefixBytes` (1..frameLength−1), pa akcija. Izabrana vrednost i stvarna dužina okvira vidljive su u statusu ili logu failpoint-a.

### C. MemTable, rotacija, backpressure
1. Najviše jedna nepromenljiva MemTable. Bez reda od više, bez odbacivanja.
2. Jedan zapis po ključu; pri zameni oduzmi stare `entryBytes` i dodaj nove.
3. Posle primene mutacije: zbir ≥ prag → `rotationRequired`. Ta mutacija uspeva normalno; sledeća čeka rotaciju. Zapis veći od praga se prihvata.
4. Par (aktivna MemTable, aktivni WAL) menja se zajedno pod write lock-om.
5. Čekanje na backpressure mora pustiti `engineLock`, poštovati rok zahteva (`504 DEADLINE_EXCEEDED`) i probuditi se pri prelazu u `FAILED`. `sync.Cond.Wait` nema rok: koristi kanal koji se zatvara pri promeni stanja i `select` sa `ctx.Done()`.
6. Backpressure je vidljiv: `engineMode=BACKPRESSURED`, `writeBackpressure=true`, `backpressuredWriters`, `rotationRequired`.
7. Nepromenljiva MemTable ostaje u putu čitanja do objave manifesta i zamene pogleda.
8. U zamrznutu tabelu više niko ne piše, ni pisac koji je uzeo referencu pre rotacije.

### D. SSTable, indeks, Bloom, čitanje
1. Builder odbija ulaz koji nije strogo rastući po ključu.
2. Tombstone se upisuje u SSTable i ulazi u Bloom filter.
3. Retki indeks ima jednu stavku po bloku. Mapa svih ključeva u memoriji ne zadovoljava zahtev.
4. `GET` čita najviše jedan blok po tabeli (dva samo uz dokumentovano granično pravilo). Bez čitanja celog fajla, bez keša blokova.
5. Bloom negativan → nula čitanja blokova. Bloom se konsultuje samo za `GET` i samo kad je ključ unutar `[minKey,maxKey]`; odbacivanje po opsegu nije `bloomNegativeSkips`.
6. Bloom aritmetika u `uint64` (`int64 %` daje negativan indeks). `m`, `k` i verzija heša čuvaju se u metapodacima filtera i reader koristi sačuvane vrednosti. Bez nasumičnog seed-a.
7. Lažno negativan rezultat je greška ispravnosti. Filter koji uvek kaže „možda“ pada na granici od 5%.
8. Pobednika bira `sequence`. Nikad `tableId`, pozicija u manifestu, ime fajla ni redosled izvora.
9. CRC bloka proverava se pri svakom čitanju, ne samo pri pokretanju. Loš CRC ili kratko čitanje → `500 STORAGE_IO`.
10. Svaki offset i dužina iz footer-a i indeksa proveravaju se prema stvarnoj veličini fajla pre čitanja.
11. Pri pokretanju se strimovanjem validira svaka referencirana SSTable: zaglavlje, svaki blok i redosled ključeva, indeks, Bloom, footer, slaganje sa manifestom. Greška → `FAILED`. Indeks i filter se ne obnavljaju iz podataka.
12. `SCAN` iterator se pozicionira preko indeksa blizu `start`. Ne od bloka 0, ne `GET` po ključu, ne materijalizacija cele tabele.
13. U merge-u: izvadi sve verzije najmanjeg ključa pre odluke i pomeri sve iteratore koji su učestvovali. Tombstone se ne broji u `limit`. `end` se nikad ne emituje.
14. `SCAN` radi nad jednim pogledom do kraja. Compaction ne briše fajl koji pogled koristi.
15. `entryCount` uključuje tombstone i prazne vrednosti.
16. `sstableDataBlocksRead` jednom po učitanom bloku; `rangeScanBlocksRead` je njegov podskup; validacija pri pokretanju se broji.
17. Posle izgradnje otvori privremeni fajl produkcionim reader-om pre sync-a i rename-a.
18. Zapis se ne deli preko blokova. Vrednost do 256 KiB daje blok veći od 4 KiB i to je ispravno.

### E. Manifest i flush
1. Manifest je ceo snimak, ne delta i ne dnevnik.
2. `generation` raste za 1 pri svakoj objavi. `NO_OP` je ne menja.
3. `nextTableId` u manifestu veći je od svakog rezervisanog ID-ja. Pri pokretanju: `max(manifest.nextTableId, 1 + najveći ID u sst/ ili tmp/)`, računato pre brisanja orphan fajlova.
4. `flushedThroughSequence` pomera samo flush, do najvećeg seq objavljene generacije, FIFO. Postojanje `.sst` fajla ga ne pomera.
5. Prvo trajan fajl (sync, rename, sync `sst/`), pa manifest koji ga pominje.
6. Pogled u memoriji menja se tek posle sync-a `lsm/`. Ako taj sync ne uspe: ništa se ne briše, `FAILED`.
7. WAL segment se briše samo ako mu je najveći važeći seq ≤ `flushedThroughSequence`. Ne po ID-ju i ne „svi stariji“.
8. Greška ili pad pre objave manifesta: pokušaj propada, stari manifest i WAL ostaju, privremeni i orphan izlaz se čisti.
9. Validacija manifesta (§18.2): neispravan JSON, nedostajuće polje, nepodržana verzija, duplikat `tableId` ili fajla, nedostajući fajl, neslaganje metapodataka → `FAILED`. Nema „best effort“ manifesta iz sadržaja `sst/`.
10. Manifest nedostaje, a postoji bilo koji WAL ili SSTable → `FAILED`, ne nova baza.
11. Ručni flush hvata `targetSequence` jednom i radi dok `flushedThroughSequence ≥ target`. Odgovor tek posle objave manifesta i pogleda, polja tačno po §23.1.
12. Prazna MemTable ne pravi SSTable.
13. `flushAttempts` i `flushPublications` ne rastu za `NO_OP`.

### F. Compaction
1. Tombstone se ne briše, ni kad „nema starijih verzija“.
2. Izlaz: jedan zapis po ključu sa najvećim seq, strogo uređen, nov indeks i Bloom.
3. Jedan manifest istovremeno uklanja ulaze i dodaje izlaz.
4. Pre objave učitaj najnoviji manifest i proveri da su svi izabrani ulazi još tu po ID-ju i fajlu; sačuvaj tabele koje nisu bile izabrane. Poređenje samo generacije nije dovoljno.
5. Ulazi se brišu posle objave i tek kad ih nijedan čitalac ne koristi.
6. Automatski okidač proverava broj tabela posle oporavka i posle svake objave manifesta; posle završetka proverava ponovo. Stanje je vidljivo u `maintenance`.
7. Ručni poziv sa manje od dve tabele → `NO_OP`, `outputTableId: null`, generacija ista.
8. Faze u statusu: `IDLE, CAPTURE, WRITE_OUTPUT, SYNC_OUTPUT, FINALIZE_OUTPUT, PUBLISH_MANIFEST, RETIRE_INPUTS, CLEANUP`.
9. `GET` i `SCAN` daju identičan rezultat pre i posle compaction-a. To je test.

### G. Oporavak i pokretanje
1. Javni port ne vraća uspeh pre `READY`: `/health/live` 200, `/health/ready` 503, javni zahtevi `503 NODE_NOT_READY`.
2. Validacija pre čišćenja. Ništa se ne briše dok manifest i referencirane tabele nisu validirani.
3. Orphan `.sst` se briše i kad je savršeno ispravan. Referenciran fajl nikad nije orphan.
4. WAL čija pokrivenost nije utvrđena skeniranjem se ne briše.
5. `nextSequence` uzima u obzir sve važeće WAL zapise (i one pregažene u MemTable) i `flushedThroughSequence`.
6. Oporavljena MemTable je jedna nepromenljiva generacija (1) vezana za sve stare segmente; nova aktivna je generacija 2 sa novim segmentom. Stari segmenti ostaju dok flush te generacije ne bude objavljen.
7. Svaki korak podnosi pad i ponavljanje (WAL-008 ruši oporavak četiri puta). Bez marker fajlova i bez upisa u WAL tokom oporavka.
8. Oštećenje → proces ostaje živ u `FAILED`: ready 503, `lifecycle=FAILED`, `lastFatalError{code,message}`, log sa kategorijom i offsetom. Test mora razlikovati ovo od prazne baze.
9. Prva inicijalizacija ima tačan redosled i tačno tri dozvoljena delimična stanja (§14.2). Sve ostalo → `FAILED`. Nedostajući ili pogrešan `nodeId` u nepraznoj bazi se ne pravi ponovo.
10. Bootstrap failpoint-i iz env-a parsiraju se pre oporavka. Neispravna vrednost ili upotreba van `TEST_MODE` prekida pokretanje pre izmene fajlova. Nikad se ne čuvaju na volumenu.
11. `orphanFilesRemoved`, `temporaryFilesRemoved`, `walRecordsReplayed`, `walTornTailsTruncated` broje stvarno urađeno, ne otkriveno.
12. Drugi proces nad istim direktorijumom pada na `LOCK`-u i ne dira fajlove prvog.

### H. Konkurentnost u Go-u
1. `sync.RWMutex` nije reentrant (specifikacija je pisana za Javin `ReentrantReadWriteLock`). Metoda koja drži bravu ne zove metodu koja je uzima. Konvencija: javne metode zaključavaju, pomoćne sa sufiksom `Locked` ne.
2. Nema prelaska sa `RLock` na `Lock`. Dva `RLock` u istoj gorutini mogu da se zaglave ako pisac čeka između.
3. Dok pisac čeka `Lock`, novi `RLock` pozivi blokiraju. Zato status, health i failpoint API ne uzimaju `engineLock`: čitaju atomski objavljen snimak ili sopstveni mutex. U suprotnom `PAUSE` unutar kritične sekcije zaledi admin API preko kog test čeka `TRIGGERED`.
4. Redosled uvek `maintenanceLock` → `engineLock`. Mutacija nikad ne uzima `maintenanceLock`.
5. Brava se pušta sa `defer`. Panic u handleru `net/http` hvata i server nastavlja rad; panic na putu upisa posle dodele `sequence` prevodi mehanizam u `FAILED`.
6. Flush radnik je jedna gorutina. Grešku prijavljuje u status i log; ne guta je.
7. Strukture sa mutex-om se ne kopiraju (prenosi se pokazivač).
8. Brojači su `atomic.Int64`; reset pravi jednu atomsku granicu i uvećava `resetEpoch`.
9. Race detektor nalazi samo trke koje se zaista dogode u tom pokretanju. Prolaz nije dokaz.

### I. HTTP i JSON
1. Ključevi `.` i `..` su važeći, a `http.ServeMux` ih preusmerava sa `301` pre handlera. Putanju `/v1/kv/` obradi sopstvenim handlerom nad `r.URL.Path`.
2. Podrazumevani `404`/`405` iz `ServeMux`-a i `http.Error` su `text/plain`. Svaka greška mora biti JSON omotač.
3. `omitempty` briše `partitionId: 0` i `epoch: 0`. Ne stavljaj ga na polja koja specifikacija traži.
4. `nil` slice se kodira kao `null`. `items`, `sstables`, `walSegments`, `inputTableIds`, `publishedTableIds`, `observedPartitions` inicijalizuj sa `make([]T, 0)`.
5. Polja koja su po specifikaciji `null` (`immutableMemtable`, `lastFatalError`, `outputTableId`, `targetSequence`, `metadataLeaderId`, `minSequence`/`maxSequence` prazne tabele) su pokazivači bez `omitempty`.
6. Vrednost dekodiraj ručno: polje `*string`; `nil` (nema polja ili `null`) → 400; odbij `\r` i `\n`; `base64.StdEncoding.Strict().DecodeString`. Polje tipa `[]byte` i obični `StdEncoding` prihvataju prelome reda i nekanonski zapis.
7. Limit tela (`http.MaxBytesReader`) postavi iznad Base64 veličine maksimalne vrednosti (oko 350 KiB), npr. 512 KiB. Vrednost za jedan bajt preko maksimuma mora dobiti `400 VALUE_TOO_LARGE`.
8. Posle `Decode` proveri da u telu nema dodatnog sadržaja. Nepoznata polja se ignorišu.
9. Nevažeći `X-Request-Id` ili `X-Request-Timeout-Ms` → `400 INVALID_REQUEST` bez promene stanja.
10. `SCAN`: `start = end` je `400`; `limit` van 1..1000 je `400`.
11. Svaki odgovor ima `requestId`, `Content-Type: application/json`, na javnom portu i `Cache-Control: no-store`.
12. Tipizirane strukture, ne `map[string]any` (brojevi postaju `float64` i gube preciznost iznad 2^53).
13. U `FAILED`: javni zahtevi `503 NODE_NOT_READY`; zahtev koji je naleteo na I/O grešku `500 STORAGE_IO`.
14. Port 8080 služi samo KV. Failpoint API i admin kontrole koje menjaju stanje rade samo uz `TEST_MODE=true`.
15. Logovi: `slog` JSON na stdout, jedan objekat po redu, polja `timestamp`, `level`, `event`, `nodeId` i po potrebi `requestId`, seq, ID segmenta ili tabele, generacija manifesta, faza, failpoint, kategorija oštećenja i offset. Bez vrednosti i Base64 sadržaja.

### J. Failpoint-i
1. Hook je u produkcionom toku. `after-A.before-B` se dostiže tek kad je A stvarno uspeo.
2. `CRASH` je `os.Exit` odmah na hook-u. Ne `panic`, ne povratak greške, ne SIGKILL sebi: proces je PID 1 u kontejneru i taj signal se ignoriše (provereno).
3. `IO_ERROR` ide kroz `internal/fsio`: operacija B vraća grešku i kod prolazi istom granom kao pri pravoj grešci.
4. `PAUSE` blokira samo tu operaciju, izlaže `TRIGGERED`, nastavlja na `release`. Posle `pauseTimeoutMs` nastavlja sa timeout greškom. `DELETE /admin/v1/failpoints` oslobađa sve.
5. `afterHits`, `maxTriggers` i filteri (`requestId`, `partitionId`) rade tačno. `requestId` putuje kroz `context.Context`.
6. Katalog navodi svih 21 imena sa akcijama. Imena se ne menjaju.
7. Bez `TEST_MODE` ili bez aktivnog pravila hook nema nikakav efekat.
8. Registar ima sopstvenu bravu. Stanja tokena: `ARMED, TRIGGERED, RELEASED, EXHAUSTED, UNKNOWN`.

### K. Testovi
1. Čekanje je ograničeno periodično proveravanje statusa, tokena failpoint-a ili izlaska procesa.
2. Pad je `CRASH` ili SIGKILL, nikad uredno gašenje. Restart je nov proces nad istim volumenom.
3. Ishod mutacije se klasifikuje pre ažuriranja modela: `200` → u modelu; odbijeno pre append-a → nije; bez odgovora pre dokazanog `Sync` → dva kandidata (sa i bez, nikad delimično); hook dokazuje `Sync` → samo „sa“.
4. Oracle proverava i status, razlike brojača od `resetEpoch`, inspektore i fajlove. Završni `GET` i tekst loga nisu dovoljni.
5. Vrednosti u testovima sadrže netekstualne bajtove; poredi `[]byte`.
6. Svaki ID je zasebno izvršiv. Izveštaj se piše pre izlaznog koda različitog od nule; svaki izabrani ID ima tačno jednu stavku; `SKIPPED` obara skup.
7. Seed je `uint64`, u izveštaju string. `rand.New(rand.NewPCG(seed, k))`; nikad globalni generator ni vreme.
8. Svaki scenario i podslučaj ima svoj prazan direktorijum ili klon. Bajtovi se menjaju samo dok je proces zaustavljen; beleže se fajl, offset, stari i novi bajt, dužina.
9. Čišćenje briše samo resurse tog pokretanja i radi i posle neuspeha.
10. `student-tests` ne montira Docker socket.
11. Ključevi, vrednosti, pragovi i brojevi koje osoblje sme da menja (§30) su parametri, ne konstante.
12. `go test -count=1` za sve što dira fajlove ili procese.
13. SIGKILL ne dokazuje fsync (page cache preživi pad procesa). Zato postoje brojači force poziva.
14. Skup mora stati u 5 minuta, scenario u 90 sekundi. MDL-001 i MDL-002 koriste mali prag MemTable i proces dete.

### L. Docker i dbctl
1. `ENTRYPOINT` u exec formi. Shell forma ne prosleđuje signale.
2. Bez `restart:` politike na `standalone`. Test mora da vidi da je kontejner stao i sam ga pokreće.
3. Imenovani volumen na `/var/lib/dlsm`. Ne `tmpfs`.
4. `./dbctl down` ne briše volumene (bez `-v`). `./dbctl reset` briše volumene projekta i privremene izveštaje.
5. `dbctl` je POSIX `sh`: bez `[[ ]]`, nizova i `pipefail`. Izlaz 0 samo pri uspehu.
6. Slika ne preuzima ništa pri pokretanju. Servisi ne izlaze na javnu mrežu.
7. `up standalone` čeka `/health/ready` uz rok, ne `sleep`.
8. `inspect` radi nad zaustavljenim servisom i samo čita. `VALID` i `TORN_TAIL` → izlaz 0; `CORRUPT`, nedostajući objekat, nepodržana verzija → različito od 0. Izlaz je uređen deterministički.
9. Ocenjuju se interna imena i portovi (`standalone:8080`, `standalone:8082`).

### M. Način rada
1. Bez refaktorisanja usput, bez apstrakcija za budućnost, bez novih zavisnosti.
2. Test se ne briše, ne isključuje i ne preskače.
3. Tvrdnja da nešto radi ide uz komandu i njen izlaz.
4. Jedan scenario po koraku, male izmene.
5. Gde specifikacija kaže TEAM CHOICE, uzmi preporučenu osnovu. Odstupanje samo uz odluku tima upisanu u `DESIGN.md`.

## 11. Odluke tima i otvorena pitanja

| Odluka | Polazna vrednost | Vlasnik |
|---|---|---|
| Flush oporavljene MemTable | Stavlja se u red odmah posle `READY` | Boki |
| Čitanja u `FAILED` | Sav javni saobraćaj `503` | Boki, Fića |
| Konkurentni pozivi održavanja | Serijalizacija, bez `409` | Mita |
| Struktura MemTable | Sortirani slice | Boki |
| WAL format | Preporučeni iz §16.3.1 | Paja |
| SSTable format | Footer fiksne veličine, blokovi 4096 B | Dimi |
| Bloom modulo | Po sačuvanom broju bitova posle zaokruživanja | Dimi |
| Organizacija testova | Proces dete u `student-tests` + dimni test na pravom kontejneru | Fića |
| `LOCK` je zauzet | Drugi proces ne dira fajlove, ispisuje grešku i završava | Boki |
| Jezik | Kod i komentari na engleskom; dokumenti i commit poruke na srpskom | svi |
| Imena grana | `<ime>/<vrsta>/<kratak-opis>` (§9) | svi |

Svaka promena ide u `DESIGN.md` i u ovu tabelu.

Pitanja za asistenta (dok nema odgovora, važi pretpostavka u zagradi):
1. Zahtev bez `X-Request-Id` (pretpostavka: `400 INVALID_REQUEST`).
2. Da li je za ocenjivani put pada dovoljan proces dete u `student-tests` ili mora restart pravog kontejnera (pretpostavka: oba puta rade).
3. Sme li `./dbctl build` da preuzima Go module sa mreže (pretpostavka: sme; CP1 ionako nema spoljnih modula).
4. Postoji li slika `golang:1.26.5` (nije provereno).
