# CLAUDE.md — dlsm (distribuirana LSM baza, predmet Veliki podaci)

Važi za sve članove tima i sve AI agente u ovom repozitorijumu. Odgovaraj na srpskom.

**Merodavnost:** `docs/spec/Checkpoint_1.md` i `docs/spec/Project_Info.md` → ovaj fajl → sve ostalo. Ako se ovaj fajl i specifikacija razlikuju, važi specifikacija; prijavi razliku članu tima. Nikad ne popunjavaj prazninu pretpostavkom „kako baze obično rade“. Unutar specifikacije `Project_Info.md` važi za zajedničko okruženje i garancije celog projekta, a `Checkpoint_1.md` za tačnu implementaciju i testove CP1: konkretnije CP1 pravilo važi za CP1, ali ne slabi garanciju iz `Project_Info.md` (PI „Izrazi koji određuju obaveznost pravila“, PI §28 „Završno pravilo“). Numerisano pravilo ili tabela pobeđuje uvod (P0.x), rečnik i slike (PI „Izrazi koji određuju obaveznost pravila“; CP1 „Normativni jezik“, „Slike i izvori za uređivanje“).

**Nacrt CP2:** `docs/spec/Checkpoint_2.md` je nacrt sledeće kontrolne tačke i nije „specifikacija“ u smislu ovog fajla: za implementaciju važi dokument trenutne kontrolne tačke (PI §28 „Završno pravilo“). Za CP1 nije merodavan i ništa iz njega se ne ugrađuje unapred (npr. dodatna polja WAL zapisa iz CP2 §12.1, što §2.1 zabranjuje). Čita se samo kao ograničenje da CP1 kod ne zatvori put CP2, nikad kao CP1 zahtev: za jezgro granica ponovne upotrebe (CLAUDE.md §1; CP2 §2, CP2 §11, CP2 §12), za platformu, harness i failpoint registar ograničenje koje vlasnik upisuje u `docs/tim/<ime>.md` ili `DESIGN.md` uz oznaku „nacrt CP2 §N“.

**Oznake:** goli `§N` je odeljak `Checkpoint_1.md` (u tabeli CLAUDE.md §3 fajl određuje kolona, a u spisku koji počinje sa „Iz `docs/spec/<fajl>`:“ taj fajl), `PI §N` odeljak `Project_Info.md`, `CP2 §N` odeljak nacrta `Checkpoint_2.md`; odeljak ovog fajla piše se `CLAUDE.md §N`, a stavka iz CLAUDE.md §10 `CLAUDE.md §10-K3` (u ovom fajlu i kratko `K3`, osim grupe I: goli `I1`–`I9` su invarijante). U specifikaciji „File 01“ i „dokument 01“ su `Project_Info.md`, „dokument 03“ je `Checkpoint_1.md`, „dokument 04“ nacrt `Checkpoint_2.md`.

## 0. Pravila koja se nikad ne krše

1. **Ne nagađaj.** Pre rada na komponenti pročitaj njen odeljak specifikacije (CLAUDE.md §3). Ako pravilo nije jasno: stani, navedi odeljak i pitaj člana tima.
2. **Bez zabranjenih zamena** (PI §8.3, PI §14.3). Nikakva gotova baza, LSM ili KV biblioteka (RocksDB, Pebble, Badger, bbolt, LevelDB, SQLite…); za korisničke podatke ni gotov WAL, SSTable ili Bloom filter, ni replicirani dnevnik, broker poruka ili okvir za sharding, failover i catch-up (Raft samo za metapodatke); bez `encoding/gob`. Nova zavisnost samo uz odluku tima; ako je nejasno da li zamenjuje mehanizam koji se ocenjuje, prvo se traži odobrenje (pitanje asistentu, CLAUDE.md §11), pa tek onda usvajanje.
3. **Redosled trajnosti:** svi bajtovi WAL okvira upisani → `Sync()` uspeo → MemTable → odgovor `200`. Nikad drugačije.
4. **I/O greška na putu upisa** (append ili `Sync`) → `FAILED`. Bez ponovnog pokušaja, bez daljeg dopisivanja. Greška nikad ne postaje uspeh.
5. **Oštećenje nije odsustvo.** Kompletan zapis, blok ili referenciran fajl sa lošom kontrolnom sumom → izričit otkaz. Nikad `NOT_FOUND`, nikad preskakanje, nikad tiha popravka.
6. **SSTable pripada bazi samo ako je u `MANIFEST.json`.** Skup objavljenih SSTable nikad se ne gradi listanjem direktorijuma (I4).
7. **Brisanje je poslednje.** Stari WAL ili SSTable briše se tek kad je novi manifest trajan (sync fajla + rename + sync direktorijuma).
8. **Testovi:** bez `time.Sleep` kao dokaza; bez slabljenja oracle-a da test prođe; bez prepoznavanja ID-ja testa u produkcionom kodu; bez lažiranja brojača, statusa ili logova.
9. **Referentni model** (`test/model`) i logički oracle scenarija ne koriste produkcioni kod za razrešavanje i poređenje zapisa, merge, WAL, MemTable, SSTable ni compaction (§28.3, §29.6): `test/model` ne uvozi `internal/{engine,wal,memtable,sstable,manifest,record}`; deli se samo Base64 pomoćna funkcija.
10. **Van obima, ne dodavati** (§36, PI §9): group commit, block/page cache, leveled ili size-tiered compaction, brisanje tombstone zapisa, kompresija i šifrovanje, TTL, mmap i zero-copy, benchmark-i, autentikacija i TLS (ni na admin i failpoint API-ju), paginacija ili token za nastavak `SCAN`-a; u CP1 ni mreža između čvorova, particije, replikacija, Raft.
11. **Git:** bez `Co-Authored-By`, bez „Generated with Claude Code“, bez linka sesije (CLAUDE.md §9).
12. **Posle svakog zadatka objasni** članu tima šta je urađeno i zašto (CLAUDE.md §8.7). Tim brani kod usmeno i asistent pita bilo kog člana o bilo kom delu.

## 1. Projekat ukratko

- **CP1 (trenutno):** lokalni LSM mehanizam na jednom čvoru: WAL, MemTable (aktivna + najviše jedna nepromenljiva), SSTable (blokovi, retki indeks, Bloom filter), manifest, flush, major compaction, oporavak. 33 obavezna testa, 21 failpoint. Jedan Docker servis `standalone`, volumen na `/var/lib/dlsm`.
- **CP2/CP3:** skladišni čvor u jednom procesu drži po jednu instancu ovog mehanizma za svaku repliku particije koju čuva (16 particija, faktor replikacije 3, kvorum upisa 2, Raft samo za metapodatke; PI §13, CP2 §11). U CP2 svih 33 CP1 testa i dalje moraju da prolaze u standalone profilu, a lokalni format na disku menja se samo uz verziju i kompatibilnost ili dokumentovanu migraciju (CP2 §2). Ne izmišljaj CP2 pravila unapred.
- **Granica ponovne upotrebe (§2.1; jedan mehanizam po replici: PI §27, CP2 §11):** mehanizam se pravi konstruktorom iz cele konfiguracije (direktorijum podataka, `nodeId`, prag MemTable) i ne čita env; konfiguraciju mu predaje `cmd/dlsm`. Brave, pogled, `LOCK`, `nextSequence`, alokatori ID-jeva, brojači i prag su polja instance, nikad promenljive paketa; procesno globalni su samo registar failpoint-a i `fsio` hook. Jezgro (`internal/engine` i paketi ispod) ne zna za HTTP ni imena Docker servisa i nema heširanje ključa u particiju ni izbor lidera (Bloom SHA-256 je deo jezgra). Kasnije dodavanje epohe particije i identiteta operacije (CP2 §12) ne sme tražiti prepisivanje algoritama trajnosti (§2.1).
- **Ocena CP1:** 12 implementacija + 6 testovi + 7 odbrana (minimum 4 od 7).

## 2. Stack

- **Go 1.26.5** (izbor tima umesto Java osnove, PI §13; verzija fiksirana, PI §14.2). `go.mod` sa `go 1.26.5` i `go.sum` u repou; dok nema spoljnih modula `go.sum` je prazan i commit-uje se ručno jer ga `go mod tidy` ne pravi. Build u Docker-u: `GOTOOLCHAIN=local`, produkcioni binar `CGO_ENABLED=0`. Ne spuštaj verziju i ne koristi novije API-je.
- **CP1 koristi samo standardnu biblioteku.** HashiCorp Raft v1.7.3 dolazi tek u CP2 i samo za metapodatke.
- Paketi: `net/http`, `encoding/json`, `encoding/binary` (BigEndian), `hash/crc32` (Castagnoli), `crypto/sha256`, `log/slog`, `sync`, `sync/atomic`, `context`, `os`, `io`, `slices`, `container/heap`, `math/rand/v2`.
- MemTable: sortirani slice + `slices.BinarySearchFunc` (osnova tima). Go nema uređenu mapu u standardnoj biblioteci.
- Imena (CP1 „Mapa identifikatora i verzija“): u kodu i dokumentima `mutationSequence`, `walSegmentId`, `memtableGeneration`, `tableId`, `manifestGeneration`; nikad goli `version`, `generation`, `id` kao ime promenljive ili polja strukture. JSON ključevi su tačno kao u specifikaciji (primeri i pravila polja, §24) i ne preimenuju se: `generation` u `MANIFEST.json` i u objektima `manifest`, `activeMemtable` i `immutableMemtable` statusa (polja `immutableMemtable` daje samo tekst §24, ne primer), `segmentId`, `formatVersion`, `id` u izveštaju, a `manifestGeneration` u odgovorima flush-a i compaction-a i u `standaloneStorage`; npr. `MemtableGeneration int64` sa tagom `json:"generation"`. Odgovori iz §23 i §24 nose `protocolVersion: 1`.

## 3. Gde šta piše

Fajlovi specifikacije su veliki (CP1 3865, PI 1320, nacrt CP2 3098 linija), a brojevi odeljaka im se preklapaju (npr. `## 16.` postoji u sva tri). Ne čitaj ih cele; `Grep` uvek sa putanjom fajla: `Grep "^## 16\." docs/spec/Checkpoint_1.md` za odeljak ili ``Grep "^#### `CP1-WAL-005`" docs/spec/Checkpoint_1.md`` za scenario, pa `Read` sa `offset`/`limit`. Nenumerisane naslove (rečnik, mapa identifikatora) traži po imenu.

| Tema | Checkpoint_1.md | Project_Info.md |
|---|---|---|
| Konvencije, rečnik, mapa identifikatora, pojmovni uvod P0; cilj, ponovna upotreba, arhitektura | pre „Deo I“; §1, §2, §8 | pre „Deo I“; §1, §2, §4 |
| Semantika, zapis, redni brojevi; invarijante I1–I9 (CP1) i G1–G17 (PI) | §4, §6, §7 | §5, §10 |
| Put mutacije, WAL | §9, §16 | — |
| MemTable, rotacija, backpressure | §10 | — |
| `GET`, `SCAN` | §11, §12 | §18 |
| Konzistentnost, brave i konkurentnost | §5, §13 | §6 |
| Raspored na disku, prva inicijalizacija, pravila formata | §14, §15 | §23 |
| SSTable, indeks, Bloom | §17 | — |
| Manifest, flush, compaction | §18, §19, §20 | — |
| Oporavak, mašina stanja | §21, §22 | — |
| Admin operacije, status, brojači, inspect, logovi | §23–§25, §27 | §20, §24 |
| Failpoint-i | §26 | §21 |
| Javni API, greške, zaglavlja | „Preuzeta pravila interfejsa“ | §17, §18 |
| Tehnologije, Docker, profil `standalone`, portovi, test režim | §3 | §14, §15, §16.4, §16.6, §17.1 |
| Redosled rada, biblioteke, zabranjene zamene, van obima, fiksirane i timske odluke | §35–§37 | §8, §9, §13, §27 |
| Testovi, izveštaj | §28, §29, §30 | §25, §26 |
| Predaja, rubrika, odbrana | §31–§34, Dodatak A | §3, §11, §12, §24.1 |

Invarijante (§7; po njima se projektuje i brani, CLAUDE.md §8.7 ih navodi po broju): I1 uspeh tek posle `Sync` kompletnog WAL zapisa · I2 ni MemTable ni čitalac pre uspešnog `Sync` · I3 pobeđuje najveći `sequence` (aktivna, nepromenljiva, sve objavljene SSTable) · I4 SSTable objavljuje samo manifest · I5 objavljena SSTable se ne menja na mestu · I6 oporavak je idempotentan · I7 oštećenje nije odsustvo · I8 tombstone je prava verzija (indeks, Bloom, flush, compaction) · I9 `READY` samo kad manifest, svaka referencirana SSTable, redni brojevi i aktivni WAL čine važeće stanje.

## 4. Tim i vlasništvo

| Član | Oblast | Paketi i fajlovi | Testovi |
|---|---|---|---|
| **Paja** | WAL, put mutacije, rotacija | `internal/wal`, `internal/fsio`, `internal/engine/{mutate,rotate}.go`, `inspect wal` | WAL-001…006, FLS-007 |
| **Dimi** | SSTable i čitanje | `internal/sstable`, `internal/engine/{read,scan}.go`, `inspect sstable` | SST-001…006, API-003 |
| **Mita** | Manifest, flush, compaction | `internal/manifest`, `internal/engine/{flush,compact}.go`, `inspect manifest` | FLS-001…006, CMP-001…005 |
| **Boki** | Jezgro, konkurentnost, oporavak | `internal/record`, `internal/memtable`, `internal/engine/{engine,state,init,recover}.go`, `test/model` | API-001, 002, 004, 005, WAL-007, WAL-008, MDL-001 |
| **Fića** | Platforma i test infrastruktura | `cmd/dlsm`, `cmd/dlsm-tests`, `internal/{httpapi,failpoint,stats}`, `test/harness`, `Dockerfile`, `docker-compose.yml`, `dbctl`, `config/cluster.json`, `README.md` | MDL-002 |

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
README.md  DESIGN.md  FORMAT.md  AI_USAGE.md  Dockerfile  docker-compose.yml  dbctl  go.mod  go.sum
```

```bash
./dbctl build | up standalone | down | reset | status | logs
./dbctl test checkpoint-1 --list            # tačno 33 ID-ja
./dbctl test checkpoint-1 --seed 12345      # svih 33 + reports/checkpoint-1-12345.json
./dbctl test checkpoint-1 --case CP1-WAL-005 --seed 12345
./dbctl inspect manifest | inspect wal | inspect sstable <fajl-ili-tableId>   # argument ima samo sstable
./dbctl check   # gofmt -l, go vet, go test -race -count=1 ./... u slici golang:1.26.5-trixie iz Dockerfile-a (CGO_ENABLED=1, GOTOOLCHAIN=local); host nije merodavan (CLAUDE.md §10-A19)
```

## 6. Fiksne vrednosti (ne menjati)

- **Javni API, port 8080:** `PUT /v1/kv/{key}` sa telom `{"value":"<Base64>"}`, `GET /v1/kv/{key}`, `DELETE /v1/kv/{key}`, `GET /v1/scan?start=&end=&limit=`. Prihvaćen `DELETE` je puna mutacija (`sequence`, WAL okvir, `Sync`, tombstone) i kad ključ ne postoji ili je već obrisan; vraća `200`, nikad `404` ni uspeh bez upisa (§4, PI §5, PI §18.5, API-002).
- **Zaglavlja:** `X-Request-Id` 1–64 znaka `[A-Za-z0-9._:-]`, vraća se u odgovoru. `X-Request-Timeout-Ms` 100..10000, podrazumevano 5000. Javni odgovori nose `Cache-Control: no-store`.
- **Ključ:** 1–128 ASCII `[A-Za-z0-9._~-]`, poređenje po bajtovima kao neoznačenim vrednostima. **Vrednost:** 0..262144 dekodiranih bajtova, standardni Base64 sa dopunom; `""` je važeća prazna vrednost, `null` nije.
- **SCAN:** `[start,end)`; `start` i `end` su obavezni i oba moraju biti važeći ključevi, `start < end` po bajtovima, `limit` je obavezan ceo broj 1..1000; inače `400 INVALID_REQUEST` bez promene stanja (PI §17.4, PI §18.1). Limit broji žive ključeve posle spajanja; paginacije nema.
- **Standalone polja:** `partitionId=0`, `epoch=0` u svakom javnom odgovoru (8080, i u `404`) i u svakom omotaču greške (PI §18.7); scan vraća `observedPartitions:[{"partitionId":0,"epoch":0}]`. Uspešni admin odgovori čiji oblik daju §23.1, §23.2, §24 i §24.1 ih nemaju na vrhu (`GET /admin/v1/status` ih nosi u nizu `partitions`).
- **Uspeh:** `{"status":"OK","requestId",…,"partitionId":0,"epoch":0}`; `GET` dodaje `key`, `value`; `SCAN` dodaje `items[{key,value}]`, `count`, `observedPartitions`.
- **Greška:** `{"status":"ERROR","code","message","requestId","retryable","partitionId","epoch"}`. `400 INVALID_REQUEST | VALUE_TOO_LARGE`, `404 NOT_FOUND` (`GET` odsutnog ili obrisanog ključa; prazna vrednost je `200` sa `"value":""`), `500 STORAGE_IO | INTERNAL_ERROR`, `503 NODE_NOT_READY`, `504 DEADLINE_EXCEEDED`, `409 MAINTENANCE_CONFLICT` samo ako tim odluči da ne serijalizuje održavanje.
- **Admin, port 8082:** `GET /health/live`, `GET /health/ready` (200 samo u `READY`, inače 503 sa lifecycle stanjem), `GET /admin/v1/status`, `GET /admin/v1/storage/status`, `POST /admin/v1/storage/{flush,compact,stats/reset}`, `GET /admin/v1/failpoints/catalog`, `PUT|GET|DELETE /admin/v1/failpoints/{token}`, `POST /admin/v1/failpoints/{token}/release`, `DELETE /admin/v1/failpoints`.
- **Stanja:** lifecycle u CP1 `RECOVERING | READY | FAILED`; `engineMode` `RECOVERING | SERVING | BACKPRESSURED | FAILED` (`SERVING` i `BACKPRESSURED` su oba `READY`). Iz `FAILED` nema povratka u istom procesu.
- **Disk:** `/var/lib/dlsm/{LOCK, node.json, lsm/{MANIFEST.json, wal/wal-<20 cifara>.log, sst/sst-<20 cifara>.sst, tmp/}}`. ID i generacija u imenu fajla uvek imaju 20 cifara, i u `tmp/` (§14). Privremeni, svi u `lsm/tmp/`: `sst-<id>.sst.tmp`, `MANIFEST-<generation>.tmp` (spec); `wal-<id>.log.tmp`, `node.json.tmp` (polazna vrednost tima; Paja, Boki). Alokatori (B17, E3) čitaju ID i iz privremenih imena svoje vrste; `tmp/` nikad nije izvor objavljenog stanja.
- **Početne vrednosti:** prvi `sequence` 1; `flushedThroughSequence` 0; generacija manifesta 0; `nextTableId` 1; WAL segment 1; generacija MemTable 1.
- **Redni broj:** `int64`, opseg 1..2^63−1, na disku 8 bajtova big-endian; iscrpljenje → `FAILED`.
- **MemTable:** `entryBytes = 32 + len(key) + len(value)` (tombstone i prazna vrednost: 0 za vrednost). `MEMTABLE_MAX_BYTES` podrazumevano 1 MiB, podesivo.
- **WAL (preporučeni format, osnova tima):** zaglavlje 24 B = `LSMWAL01` | verzija u16=1 | rezervisano u16=0 | segmentId u64 | CRC32C(0..19). Okvir = `totalFrameLength` u32 (=30+k+v) | komplement u32 | verzija zapisa u16=1 | vrsta u8 (1 PUT, 2 DELETE) | rezervisano u8=0 | sequence u64 | k u16 (1..128) | v u32 (0..262144, za DELETE tačno 0) | ključ | vrednost | CRC32C(bajtovi 8..25+k+v). Najmanji okvir 31 B, najveći 262302 B.
- **SSTable (blok 4096 B, `k = 7` i SHA-256: preporučena osnova §17.3 i §17.5, osnova tima; modulo po sačuvanom `m`: polazna vrednost, Dimi):** blok cilja 4096 B kodiranih zapisa (veći zapis je sopstveni blok); retki indeks = prvi ključ, offset i dužina svakog bloka; Bloom `m = max(64, 10·n)` bitova zaokruženo naviše na cele bajtove (`m` = 8 · broj bajtova), `k = 7`, `h1`,`h2` = prva dva 8-bajtna dela SHA-256(ključ) kao big-endian `uint64`, `h2 |= 1`, proba `i` = 0..6: `(h1 + i·h2) mod m`; najviše 5% lažno pozitivnih.
- **Compaction:** automatski kad su ≥ 4 objavljene SSTable, ručno sa ≥ 2; jedan izlaz; tombstone ostaje; `flushedThroughSequence` se ne menja.
- **Env:** `TEST_MODE=true`, `MEMTABLE_MAX_BYTES`, `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64`.
- **Budžeti** (PI §26.1): build 5 min (topao keš), standalone ready 20 s, uobičajen scenario na odbrani 90 s, ceo CP1 skup 5 min (MDL kampanje: CLAUDE.md §10-K14).
- **Izveštaj:** svako pokretanje (i `--case`) piše `reports/checkpoint-1-<seed>.json` sa najmanje `schemaVersion:1`, `suite:"checkpoint-1"`, `seed` (string), `selectedCaseIds`, `cases[{id,status,seed,durationMs,artifactPaths}]`; status `PASSED | FAILED | SKIPPED`. `artifactPaths` svake stavke, i `PASSED`, navodi trag operacija (poziv, odgovor, timeout, prekid veze, dokaz failpoint-a; §29 „Zajednička pravila“, primer u PI §25.3). Stavka `FAILED` dodaje fazu neuspeha, sažetu dijagnostiku i putanje artefakata pregleda; izveštaj o neuspehu nosi i konfiguraciju, poslednji uspešan oracle i relevantne ID-jeve i generacije (PI §25.3, §29 „Zajednička pravila“).

**Failpoint-i (21, svi podržavaju `PAUSE` i `CRASH`; ◆ = obavezan i `IO_ERROR`):**
`wal.before-append`◆ · `wal.after-record-prefix`◆ · `wal.after-append.before-sync`◆ · `wal.after-sync.before-memtable` · `memtable.after-apply.before-response` · `rotation.after-new-wal-sync.before-switch` · `rotation.after-switch.before-flush` · `scan.after-snapshot.before-merge` · `sstable.after-write.before-sync`◆ · `sstable.after-sync.before-rename`◆ · `sstable.after-rename.before-directory-sync`◆ · `manifest.after-temp-sync.before-rename`◆ · `manifest.after-rename.before-directory-sync`◆ · `flush.after-sstable-finalize.before-manifest` · `flush.after-manifest-publish.before-wal-delete` · `compaction.after-selection.before-output` · `compaction.after-output-finalize.before-manifest` · `compaction.after-manifest-publish.before-input-delete` · `recovery.after-manifest-load` · `recovery.after-wal-tail-truncate` · `recovery.after-wal-replay.before-ready`

Efekat `IO_ERROR`: tri `wal.*` → bez uspeha, put upisa u `FAILED`. Tri `sstable.*` i `manifest.after-temp-sync.before-rename` → pokušaj održavanja propada (`500 STORAGE_IO`), stara merodavnost ostaje, mehanizam ostaje `READY` (polazna vrednost, CLAUDE.md §11). `manifest.after-rename.before-directory-sync` → ništa se ne briše, `FAILED`, potreban restart.

## 7. Obavezni redosledi

Svaki korak je granica na kojoj test može da sruši proces. Ne spajaj, ne preskači, ne menjaj redosled.

- **Mutacija (§9):** 1 validacija bez dodira stanja → 2 ulazak u kritičnu sekciju → 3 `FAILED`? odbij; `rotationRequired`? bez nepromenljive rotiraj odmah (polazna vrednost, Paja; §10), uz nepromenljivu backpressure: čekaj do roka, pa ponovo proveri → 4 dodeli `sequence` → 5 kodiraj ceo okvir u memoriji → 6 dopiši sve bajtove → 7 `Sync()` → 8 primeni na aktivnu MemTable → 9 vidljivo čitaocima → 10 izađi i vrati `200`. Tačka linearizacije je uspešan `Sync`.
- **Trajno objavljivanje fajla (uvek 4 koraka):** svi bajtovi u `lsm/tmp/` → `Sync()` fajla → atomski rename → `Sync()` roditeljskog direktorijuma.
- **Rotacija (§10):** 1 novi WAL segment protokolom iznad (zaglavlje, sync, rename u `wal/`, sync `wal/`) → 2 zamrzni aktivnu MemTable sa njenim WAL-om → 3 atomski postavi novi par (MemTable, WAL) → 4 predaj zamrznutu flush-u. Ako korak 1 ne uspe: stari par ostaje uparen i merodavan za oporavak, ali se u njega više ne dopisuje; mehanizam ide u `FAILED` (fatalan storage I/O, §22; polazna vrednost; Paja, Boki), pozivalac dobija `500 STORAGE_IO` (mutacija još bez `sequence`) i budi se svako ko čeka.
- **Manifest (§18.1):** 1 ceo sledeći manifest u `tmp/MANIFEST-<gen>.tmp` → 2 sync → 3 rename preko `lsm/MANIFEST.json` → 4 sync `lsm/` → 5 tek tada zameni pogled u memoriji i briši zastarelo.
- **Flush (§19.1):** 1 postoji aktivni par → 2 uzmi nepromenljivu (FIFO) → 3 novi `tableId` → 4 piši `tmp/sst-<id>.sst.tmp` → 5 završi blokove, indeks, filter, footer → 6 sync → 7 rename u `sst/` → 8 sync `sst/` → 9 sledeći manifest nad najnovijim objavljenim, pročitanim pod `maintenanceLock` (+tabela, `flushedThroughSequence` = najveći seq te generacije); nikad iz snimka uzetog pre čekanja na bravu (CMP-005) → 10 objavi manifest → 11 zameni pogled, povuci nepromenljivu, probudi pisce → 12 obriši potpuno pokrivene WAL segmente → 13 sync `wal/`.
- **Compaction (§20.3):** 1 zabeleži ID-jeve ulaza pod stabilnim pogledom → 2 k-way merge u privremeni izlaz → 3 sync → 4 rename → 5 sync `sst/` → 6 proveri u najnovijem manifestu da su svi ulazi još tu → 7 objavi manifest (−ulazi, +izlaz, ostalo netaknuto) → 8 zameni pogled → 9 obriši ulaze kad ih nijedan čitalac ne koristi → 10 sync `sst/`.
- **Oporavak (§21.1):** 1 `LOCK` → 2 validiraj `node.json` i direktorijume (nastavak prve inicijalizacije samo po §14.2) → 3 manifest (početni prazan samo za dokazano novu bazu) → 4 validiraj svaku referenciranu SSTable strimovanjem → 5 klasifikuj fajlove (referenciran, privremen, orphan; WAL kandidati) i izračunaj sledeći WAL ID (B17) i `nextTableId` (E3) → 6 obriši privremene i orphan, sync direktorijuma → 7 WAL segmenti rastuće po ID-ju → 8 validiraj zaglavlja i okvire → 9 odseci i sync-uj samo nepotpun završni okvir → 10 samo ako ima zapisa sa `seq > flushedThroughSequence`: replay u jednu oporavljenu nepromenljivu MemTable (generacija 1, nova aktivna 2); inače nepromenljive nema, a aktivna je generacija 1 (§14.2) → 11 `nextSequence = max(flushedThroughSequence, najveći važeći WAL seq) + 1` → 12 nov WAL segment + prazna aktivna MemTable → 13 obriši stare prazne i potpuno pokrivene segmente, pa sync `wal/` → 14 učitaj sačuvane, validirane retke indekse i Bloom filtere u memoriju (ne gradi ih iz podataka) → 15 `READY`.
- **GET (§11):** aktivna → nepromenljiva → SSTable (opseg ključeva → Bloom → binarna pretraga retkog indeksa → jedan blok → CRC → pretraga u bloku). Pobeđuje najveći `sequence`; tombstone je `NOT_FOUND`.
- **SCAN (§12):** jedan stabilan pogled → iterator po izvoru pozicioniran preko indeksa → min-heap po ključu → izvadi sve verzije najmanjeg ključa → najveći `sequence` → emituj samo `PUT` → pomeri sve iteratore koji su učestvovali → stani na `limit` živih ili na `end`.
- **Brave (§13, osnova tima):** `engineLock` (`sync.RWMutex`): `PUT`/`DELETE` drže write lock kroz ceo put uključujući `Sync`; `GET`/`SCAN` drže read lock od preuzimanja pogleda do kraja čitanja, `SCAN` i kroz `PAUSE` na `scan.after-snapshot.before-merge` i ceo merge (mutacije za to vreme čekaju, §13.1). To je mehanizam životnog veka čitalaca (§12.1, §37): `RLock` → uzmi pogled → `RUnlock` → čitaj nije snapshot (aktivna MemTable se menja na mestu), a ulaze compaction briše tek posle zamene pogleda pod write lock-om, kad stari pogled ne drži nijedan čitalac. `maintenanceLock` (`sync.Mutex`) drži se tokom celog flush ili compaction posla. Redosled uvek `maintenanceLock` → `engineLock`. Skupa izgradnja SSTable ide van `engineLock`; objava pod write lock-om.

## 8. Procedure (skilovi)

Kad zadatak odgovara jednoj od ovih procedura, prati je korak po korak.

**8.1 Scenario `CP1-…`.** (1) Pročitaj ceo scenario u §29 i „Zajednička pravila za svaki scenario“. (2) Na vrh testa upiši 7 delova: početno stanje, operacije, failpoint ili oštećenje, ishod klijenta po mutaciji, logički model posle restarta, fajlovi i lifecycle, invarijanta + šta test ne dokazuje. (3) Napiši test preko `test/harness`, sa parametrima koje osoblje sme da menja (§30 i red „Varijacije nastavnog osoblja“ tog scenarija, npr. redosled hook-ova u WAL-008). (4) Pokreni `./dbctl test checkpoint-1 --case <ID> --seed 12345`; mora da padne dok koda nema. (5) Najmanja izmena produkcionog koda. (6) Ponovi sa tri seed-a, pa celu kategoriju, pa `go test -race` paketa. (7) Dopiši `AI_USAGE.md`.

**8.2 Operacija koja trajno objavljuje fajl.** Privremeni fajl u `lsm/tmp/` → svi bajtovi → `Sync` → provera odredišta (CLAUDE.md §10-A4) → rename → `Sync` direktorijuma → tek onda ono što od fajla zavisi. Hook na svakoj granici iz CLAUDE.md §6. Test pada za svaku granicu.

**8.3 Promena formata na disku.** Predlog timu → `FORMAT.md` (tabela bajtova + hex primer) → koder, dekoder i inspektor u istom commit-u → round-trip test i test oštećenja svakog polja → verzija formata → javi svima čiji testovi prave pripremljene volumene.

**8.4 Failpoint.** Ime tačno iz CLAUDE.md §6 → hook na granici koju ime opisuje → akcije → katalog endpoint → test koji čeka `TRIGGERED` ili izlazak procesa → mapa pokrivenosti u MDL-002.

**8.5 Test pada.** ID scenarija → oracle iz §29 → izveštaj i trag → `inspect` i status → tabela iz Dodatka A (šta je potvrđeno, koji bajtovi su možda na disku, koji manifest je merodavan, šta se replay-uje, šta je orphan, šta sme biti dvosmisleno, koja invarijanta) → tek onda kod. Oracle se menja samo uz citat odeljka koji dokazuje da je test bio pogrešan.

**8.6 Pre commit-a.** `gofmt -l .` prazno; `go vet ./...`; `go test -race -count=1 ./...` (sve troje radi `./dbctl check`); pogođeni scenariji prolaze; `DESIGN.md` i `FORMAT.md` ažurirani ako se menjalo ponašanje ili format; red u `AI_USAGE.md` posle svakog značajnog zadatka, i kad je to samo test, alat, Docker ili dokument (CLAUDE.md §9); poruka bez atribucije.

**8.7 Objašnjenje vlasniku (posle svakog zadatka, kratko).** Koji fajlovi su promenjeni. Koju invarijantu (I1–I9) kod čuva. Tačna linija granice: `Sync`, objava u MemTable, rename manifesta ili zamena pogleda. Šta se dešava pri padu neposredno pre i posle te linije. Dva ili tri pitanja koja asistent može postaviti, sa odgovorima. Šta nije pokriveno testom. Šta štiti svaka naizgled suvišna operacija u izmeni (`Sync` direktorijuma, CRC, rename) i koji test pada bez nje. Gde se kod menja za malu varijaciju (drugi failpoint, pojavljivanje pada, opseg ključeva, mesto oštećenja), da je član napravi sam na odbrani (PI §11, §34).

**8.8 Pregled tuđeg PR-a.** Redosled trajnosti; obrada svake greške `Write`/`Sync`/`Close`/`Rename`; brave i njihov redosled; brojači na tačnim granicama; oracle proverava i fizičko stanje.

## 9. Git i dokumenti

- Commit poruke i PR opisi **bez** `Co-Authored-By`, bez „Generated with Claude Code“, bez linkova sesije. `.claude/settings.json` u repou to isključuje (`"attribution": {"commit": "", "pr": ""}`); ovo pravilo važi i ako podešavanje zakaže.
- Format poruke: `<oblast>: <šta> (<ID scenarija ako postoji>)`, npr. `wal: odsecanje nepotpunog završnog okvira (CP1-WAL-002)`.
- Grana po zadatku, bez `push --force` na `main`, bez commit-a koji obara postojeće scenarije.
- Ime grane: `<ime>/<vrsta>/<kratak-opis>`, uvek od najnovijeg `main`. `<ime>` je član koji pravi granu i za koga agent radi: `paja`, `dimi`, `mita`, `boki`, `fica`. `<vrsta>`: `feat` (nova funkcionalnost), `fix` (ispravka), `test` (scenario ili test), `docs` (dokumenti), `chore` (build, alati, održavanje). `<kratak-opis>` malim slovima, reči spojene crticom. Primeri: `paja/feat/wal-writer`, `fica/test/cp1-mdl-002`, `mita/fix/manifest-dir-sync`. Agent ne pravi granu dok ne zna za kog člana radi.
- `AI_USAGE.md` je obavezan deo predaje: posle svakog značajnog zadatka red sa alatom, komponentom ili testom, načinom pregleda i validacije, poznatim slabostima.
- `DESIGN.md` (§31.1: granice modula, linearizacija, brave i redosled, rotacija i backpressure, čitanje i merge, objavljivanje, oporavak i politika oštećenja, svako odstupanje od preporuke; PI §24.1: trenutne invarijante I1–I9 i gde ih kod čuva, odluke tima iz §37 i iz tabele CLAUDE.md §11, poznata ograničenja) i `FORMAT.md` (§31.2: tačni bajtovi, kontrolne sume, redosled bajtova i granice dužina, polja manifesta, ponašanje verzija formata, hex primer WAL zapisa i male SSTable) menjaju se u istom commit-u kad i kod.
- U `reports/` se commit-uje samo završni izveštaj za predaju.

## 10. Greške koje agenti prave na ovom projektu

### A. Go i fajl sistem
1. `bufio.Writer` ispred fajla: bez `Flush()` pre `Sync()` sinhronizuje se prazan fajl. WAL piši direktno u `*os.File`.
2. Proveri i `n` i `err` od `Write`. `walBytesWritten` raste za `n` i kad poziv ne uspe.
3. `Close()` ne radi fsync i može vratiti grešku. Na putu upisa nema `defer f.Close()` bez provere.
4. `os.Rename` tiho prepisuje postojeće odredište. To je ispravno samo za `MANIFEST.json`. Za SSTable i WAL segment postojeće odredište je greška: `os.Lstat` pre rename-a, ili `os.Link` + `os.Remove`.
5. Posle rename, create ili remove koji mora biti trajan: `os.Open(dir)` pa `Sync()`.
6. Privremeni fajl je uvek u `lsm/tmp/`. Nikad `os.TempDir()` ni `/tmp` (drugi fajl sistem, rename nije atomski).
7. Neuspeo `Sync()` se nikad ne ponavlja da bi isti pokušaj ipak uspeo, ni nad fajlom ni nad direktorijumom (ponovljen `Sync` može lažno uspeti). Posledica zavisi od granice: aktivni WAL na putu mutacije, nov WAL segment pri oporavku (§21.4) i `lsm/` posle rename-a manifesta → `FAILED`; nov WAL segment pri rotaciji → takođe `FAILED`, ali kao polazna vrednost (Paja, Boki; CLAUDE.md §7, CLAUDE.md §11), jer §10.1 traži samo da stari par ostane uparen kao trenutna generacija; pre rename-a manifesta (privremena SSTable, `sst/`, privremeni manifest) → propada samo pokušaj održavanja (E8), mehanizam ostaje u radu (CLAUDE.md §11), a ponovni pokušaj je nov posao sa novim `tableId` (§19.2, §20.4, §26.1, FLS-005); `sst/` ili `wal/` posle brisanja zastarelih fajlova → objava ostaje važeća, ostatak čisti oporavak (§19.2 korak 13, §20.4 korak 10).
8. `io.ReadFull`, ne goli `Read`. `io.EOF` = čist kraj (0 bajtova), `io.ErrUnexpectedEOF` = presečeno.
9. SSTable se čita sa `ReadAt`. `Seek` + `Read` na deljenom handle-u je trka.
10. Pre `make([]byte, n)` proveri `n` prema granicama iz CLAUDE.md §6. Dužina iz fajla je nepouzdana.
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
3. Ceo okvir kodiraj u memoriji i upiši jednim pozivom. Ne polje po polje. Jedini izuzetak: kad `wal.after-record-prefix` okida (B18), okvir se deli na dva upisa: prvih `prefixBytes` bajtova, pa akcija, pa ostatak.
4. MemTable se ne dira pre uspešnog `Sync`. „Upiši pa poništi“ je zabranjeno.
5. Nema group commit-a, asinhronog ni periodičnog fsync-a. Jedan uspešan `Sync` po mutaciji; testovi broje `walForcesSucceeded`.
6. Brojači na tačnim granicama (§24): `walAppendAttempts` pre prvog `Write`; `walAppendsCompleted` posle svih bajtova, pre `Sync`; `walForceAttempts` pre `Sync`; `walForcesSucceeded` posle uspeha. Broje se samo okviri mutacija: zaglavlje i `Sync` novog segmenta (rotacija, prva inicijalizacija, oporavak) se ne broje (polazna vrednost, Paja), inače WAL-001 sa manjim pragom nema tačno jedan uspešan force po mutaciji.
7. Posle I/O greške: `FAILED`, probudi sve koji čekaju backpressure, odbij kasnije mutacije, ništa ne dopisuj iza neizvesnog kraja i ne odsecaj ga: živi proces ne zove `Truncate` nad WAL-om, prefiks odseca tek oporavak (§26.1, WAL-004 b).
8. Ako veza pukne ili rok istekne posle `Sync`, mutacija ostaje. Nema kompenzacionog `DELETE` ni rollback-a.
9. Rok zahteva proveravaj pre kritične sekcije i tokom čekanja na backpressure. Posle dodele `sequence` idi do kraja.
10. Redosled provera u reader-u: 8 B zaštićenog zaglavlja → komplement → granice 31..262302 → ostatak okvira → opseg `k` i `v`, unutrašnje dužine objašnjavaju `totalFrameLength` → verzija, vrsta, rezervisano, `DELETE` sa `v` ≠ 0, opseg `sequence`, ključ → CRC → strogo rastući `sequence` (`FORMAT.md`; inače oštećen `sequence` daje `WAL_SEQUENCE_ORDER`, kog nema među kategorijama WAL-003).
11. **Nepotpun završni okvir** (sme `Truncate` + `Sync`) postoji samo kad (a) EOF preseca 8-bajtno zaštićeno zaglavlje ili (b) zaglavlje je važeće, a deklarisani okvir prelazi EOF. **Sve ostalo je oštećenje → `FAILED`:** loš komplement (i u poslednjem zapisu), loš CRC kompletnog okvira (i „blizu EOF-a“), nevažeći okvir u sredini, nepoznata vrsta ili verzija, `sequence` koji nije strogo rastući (i preko granice segmenata), ID u zaglavlju različit od ID-ja u imenu fajla.
12. Loš okvir se ne preskače da bi se nastavilo sa sledećim.
13. Odseca se tačno do početka nepotpunog okvira. Ponovljen oporavak ne odseca ništa više.
14. Replay ne dopisuje u WAL i ne dodeljuje nove brojeve. Segmenti se čitaju po numeričkom ID-ju, ne po redosledu `ReadDir` ni po vremenu izmene.
15. `DELETE` okvir ima dužinu vrednosti tačno 0. Prazan `PUT` je vrsta `PUT` sa dužinom vrednosti 0. Tombstone i prazna vrednost se nigde ne mešaju: WAL, MemTable, SSTable, inspektor, API. Tombstone i odsustvo se ne zaključuju iz `value == nil` ni `len(value) == 0` (`append([]byte(nil), v...)` od prazne vrednosti daje `nil`): koristi `kind` i zaseban `found bool`, u modelu `v, ok := m[k]`. `DELETE` odsutnog ključa je ipak mutacija (CLAUDE.md §6, „Javni API“).
16. Nov segment nastaje protokolom tmp → sync → rename → sync direktorijuma. Oporavak nikad ne nastavlja pisanje u stari segment.
17. Sledeći WAL ID = `max(1, 1 + najveći sintaksno važeći ID u wal/ ili tmp/)`, računat pre čišćenja. Odvojen od ID-jeva tabela.
18. `wal.after-record-prefix`: upiši tačno `parameters.prefixBytes` (1..frameLength−1), pa akcija. Izabrana vrednost i stvarna dužina okvira vidljive su u statusu ili logu failpoint-a.

### C. MemTable, rotacija, backpressure
1. Najviše jedna nepromenljiva MemTable. Bez reda od više, bez odbacivanja.
2. Jedan zapis po ključu; pri zameni oduzmi stare `entryBytes` i dodaj nove.
3. Posle primene mutacije: zbir ≥ prag → `rotationRequired`. Ta mutacija uspeva normalno i ne zavisi od stvaranja novog WAL-a; nijedna kasnija ne počinje dopisivanje pre završene rotacije (§10). Rotaciju zbog praga radi sledeća mutacija u koraku 3 (CLAUDE.md §7), pod `engineLock`-om, pre dodele `sequence` (polazna vrednost, Paja; FLS-007 dozvoljava i drugu nit); čeka (backpressure, `BACKPRESSURED`) samo kad nepromenljiva blokira rotaciju (C6, §22). Zapis veći od praga se prihvata.
4. Par (aktivna MemTable, aktivni WAL) menja se zajedno pod write lock-om.
5. Čekanje na backpressure mora pustiti `engineLock`, poštovati rok zahteva (`504 DEADLINE_EXCEEDED`) i probuditi se pri prelazu u `FAILED`. `sync.Cond.Wait` nema rok: kanal koji se zatvara pri promeni stanja uzmi pod bravom (uzet posle `Unlock`, možda je već zamenjen i buđenje se gubi), pa `Unlock`, pa `select` sa `ctx.Done()`. Na svakom izlazu iz čekanja (signal, `ctx.Done()`, `FAILED`) ponovo uzmi `Lock` pre povratka: uz `defer Unlock` (H5) `Unlock` otključanog `sync.RWMutex` je `fatal error`, ne panic. Posle buđenja u petlji ponovo proveri `FAILED`, rok i backpressure: budi se više pisaca odjednom, a druga nepromenljiva ne sme nastati (C1).
6. Backpressure je vidljiv u statusu i u logu (§13.2): dok je `activeMemtable.rotationRequired=true`, a nepromenljiva postoji, `engineMode=BACKPRESSURED` i `writeBackpressure=true`; `backpressuredWriters` broji pisce koji čekaju. Ulazak u backpressure i izlazak iz njega su `slog` događaji sa stabilnim `event`.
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
17. Posle izgradnje (§17.6), pre sync-a i rename-a, nad privremenim fajlom pokreni isti strukturni reader kao pri pokretanju (strimovana validacija svakog bloka, D11), ne samo otvaranje (footer, indeks, Bloom). Builder vraća validirane metapodatke (`minKey`, `maxKey`, `minSequence`, `maxSequence`, `entryCount`, `sizeBytes`); stavka manifesta puni se samo iz njih. Samoprovera nije korak trajnosti.
18. Zapis se ne deli preko blokova. Vrednost do 256 KiB daje blok veći od 4 KiB i to je ispravno.

### E. Manifest i flush
1. Manifest je ceo snimak, ne delta i ne dnevnik.
2. `generation` raste za 1 pri svakoj objavi. `NO_OP` je ne menja.
3. `nextTableId` u manifestu veći je od svakog rezervisanog ID-ja; flush i compaction dele jedan alokator (§18.3). Pri pokretanju: `max(manifest.nextTableId, 1 + najveći sintaksno važeći ID u sst/ ili tmp/)`, računato pre brisanja privremenih i orphan fajlova. Prekoračenje je izričit otkaz, nikad ponovna upotreba ID-ja.
4. `flushedThroughSequence` pomera samo flush, do najvećeg seq objavljene generacije, FIFO. Postojanje `.sst` fajla ga ne pomera.
5. Prvo trajan fajl (sync, rename, sync `sst/`), pa manifest koji ga pominje.
6. Pogled u memoriji menja se tek posle sync-a `lsm/`. Ako taj sync ne uspe: ništa se ne briše, `FAILED`.
7. Flush briše samo WAL segmente generacije koju je upravo objavio (njen segment ili skup segmenata oporavka), i to one čiji je najveći važeći seq ≤ `flushedThroughSequence` (§19.2). Aktivni segment nikad, ni kad je prazan: prazan segment daje `wal.ScanResult.LastSequence` = 0, pa uslov uvek prolazi. Ne po ID-ju, ne „svi stariji“, ne listanjem `wal/`.
8. Greška ili pad pre objave manifesta: pokušaj propada, stari manifest i WAL ostaju, privremeni i orphan izlaz se čisti.
9. Validacija manifesta (§18.2): neispravan JSON, nedostajuće polje, nepodržana verzija, vrednost van granica (dokumentuju se u `FORMAT.md`: `generation` i `flushedThroughSequence` ≥ 0; `tableId` i `nextTableId` 1..2^63−1; `nextTableId` > svakog `tableId`; `file` = `sst-<tableId sa 20 cifara>.sst`, bez putanje), duplikat `tableId` ili fajla, nedostajući fajl, neslaganje metapodataka, nekonzistentni redni brojevi (za svaku tabelu `1 ≤ minSequence ≤ maxSequence ≤ flushedThroughSequence`) → `FAILED`. Nema „best effort“ manifesta iz sadržaja `sst/`.
10. Manifest nedostaje, a postoji bilo koji WAL ili SSTable → `FAILED`, ne nova baza.
11. Ručni flush hvata `targetSequence` jednom i radi dok `flushedThroughSequence ≥ target`. Odgovor tek posle objave manifesta i pogleda, polja tačno po §23.1.
12. Prazna MemTable ne pravi SSTable.
13. `flushAttempts` i `flushPublications` ne rastu za `NO_OP`.
14. `encoding/json` ne prijavljuje polje koje nedostaje ili je `null`: `int64` ostaje 0, slice `nil`. Obavezna polja `MANIFEST.json` i `node.json` dekodiraj u pokazivače (`*int64`, `*string`, `*[]T`); `nil` → `FAILED`. Ceo fajl jednim `json.Unmarshal` (`Decoder.Decode` ne odbija višak iza objekta). Manifest bez `sstables` nije prazna baza: oporavak bi obrisao sve tabele kao orphan.

### F. Compaction
1. Tombstone se ne briše, ni kad „nema starijih verzija“.
2. Izlaz: jedan zapis po ključu sa najvećim seq, strogo uređen, nov indeks i Bloom.
3. Jedan manifest istovremeno uklanja ulaze i dodaje izlaz.
4. Pre objave učitaj najnoviji manifest i proveri da su svi izabrani ulazi još tu po ID-ju i fajlu; sačuvaj tabele koje nisu bile izabrane. Poređenje samo generacije nije dovoljno.
5. Ulazi se brišu posle objave i tek kad ih nijedan čitalac ne koristi.
6. Automatski okidač (§20.1): posle oporavka i posle svake objave manifesta, ako su objavljene ≥ 4 tabele i nijedan automatski compaction nije u redu ni u toku, stavi tačno jedan u red; po završetku proveri ponovo. Posao u toku vidi se u `maintenance.operation`/`phase`, posao u redu u dodatnom polju objekta `maintenance` (§24 dozvoljava dodatna polja; ime bira Mita i upisuje u `DESIGN.md`).
7. Ručni poziv sa manje od dve tabele → `NO_OP`, `outputTableId: null`, generacija ista, `compactionAttempts`/`compactionPublications` ne rastu. Pokušaj se broji kad izabrani skup od ≥ 2 ulaza počne izgradnju izlaza, objava posle zamene pogleda (§24).
8. Faze u statusu: `IDLE, CAPTURE, WRITE_OUTPUT, SYNC_OUTPUT, FINALIZE_OUTPUT, PUBLISH_MANIFEST, RETIRE_INPUTS, CLEANUP`.
9. `GET` i `SCAN` daju identičan rezultat pre i posle compaction-a. To je test.

### G. Oporavak i pokretanje
1. Javni port ne vraća uspeh pre `READY`: `/health/live` 200, `/health/ready` 503, javni zahtevi `503 NODE_NOT_READY`.
2. Validacija pre čišćenja. Ništa se ne briše dok manifest i referencirane tabele nisu validirani.
3. Orphan `.sst` se briše i kad je savršeno ispravan. Referenciran fajl nikad nije orphan.
4. WAL čija pokrivenost nije utvrđena skeniranjem se ne briše.
5. `nextSequence` uzima u obzir sve važeće WAL zapise (i one pregažene u MemTable) i `flushedThroughSequence`.
6. Nepromenljiva generacija oporavka postoji samo ako replay primeni bar jedan zapis (`seq > flushedThroughSequence`). Tada je generacija 1, sme preći prag, jedina je nepromenljiva (C1) i vezana je za stare segmente sa takvim zapisima, koji ostaju dok njen flush ne bude objavljen; nova aktivna je generacija 2. Bez zapisa za replay nema nepromenljive i aktivna je generacija 1. Prazni i potpuno pokriveni stari segmenti brišu se u koraku 13 (§21.1).
7. Svaki korak podnosi pad i ponavljanje (WAL-008 ruši oporavak četiri puta). Bez marker fajlova i bez upisa u WAL tokom oporavka.
8. Oštećenje, nepodržana verzija formata (i u `node.json`) ili bilo koja I/O greška u koracima 2–14 oporavka (§21.1; npr. `Truncate`, brisanje, sync direktorijuma, stvaranje ili sync novog WAL-a) → proces ostaje živ u `FAILED`: ready 503, `lifecycle=FAILED`, `lastFatalError{code,message}`, log sa kategorijom (stavka 13) i offsetom. Bez ponovnog pokušaja i bez `READY` sa delimičnim stanjem. Test mora razlikovati ovo od prazne baze. Zauzet `LOCK` je izuzetak (stavka 12, CLAUDE.md §11).
9. Prva inicijalizacija ima tačan redosled i tačno tri dozvoljena delimična stanja (§14.2). Sve ostalo → `FAILED`. Ponovo se pravi samo `node.json` koji ne postoji, i to dok nema manifesta, WAL-a ni SSTable; neispravan ili neodgovarajući `node.json` je uvek `FAILED`. Direktorijumi se prave (uz `Sync` korena i `lsm/`) samo pre objave `node.json`; posle nje nedostajući `lsm/`, `wal/`, `sst/` ili `tmp/` je `FAILED`, nikad bezuslovni `os.MkdirAll`.
10. Bootstrap failpoint-i iz env-a parsiraju se pre oporavka; nepostavljena ili prazna vrednost znači da pravila nema (polazna vrednost, Fića). Neispravna vrednost ili upotreba van `TEST_MODE` prekida pokretanje pre izmene fajlova. Nikad se ne čuvaju na volumenu; harness promenljivu pri svakom restartu izričito postavlja ili briše. Redosled pokretanja: bootstrap pravila → admin 8082 (`RECOVERING`) → oporavak → `READY` ili `FAILED`; bootstrap `PAUSE` se vidi i pušta istim API-jem tokena (§26.3).
11. `orphanFilesRemoved`, `temporaryFilesRemoved`, `walRecordsReplayed`, `walTornTailsTruncated` broje stvarno urađeno, ne otkriveno.
12. Drugi proces nad istim direktorijumom pada na `LOCK`-u i ne dira fajlove prvog.
13. Kategorija fatalne greške je izričita i stabilna; testovi porede nju, ne tekst poruke (§27). Imena iz §29: `WAL_FRAME`, `WAL_LENGTH_GUARD`, `CHECKSUM` (WAL-003); `MANIFEST_INVALID`, `REFERENCED_FILE_MISSING`, `MANIFEST_TABLE_MISMATCH`, `DATA_BLOCK`, `INDEX`, `BLOOM`, `FOOTER`, `TRUNCATED_REGION` (SST-006). Imena tima (saglasni Boki, Paja, Dimi i Mita): `WAL_SEQUENCE_ORDER` (nevažeći redosled `sequence`, WAL-007), `HEADER` (zaglavlje SSTable), `NODE_IDENTITY` (`node.json` neispravan, nepodržane verzije ili drugog `nodeId`), `LAYOUT_INCOMPLETE` (neprazan volumen bez `node.json`, manifesta ili obaveznog direktorijuma, §14.2), `RANGE_EXHAUSTED` (iscrpljen `mutationSequence`, `tableId`, generacija manifesta ili `walSegmentId`). Fatalna I/O greška je `STORAGE_IO`, a nekategorisan uzrok `INTERNAL_ERROR` (PI §18.7, nisu nova imena); zauzet `LOCK` nema kategoriju, nego log događaj `engine.lock.held` (stavka 12). Imena se ne menjaju (`internal/engine/errors_test.go`, `TestCategoryNames`). Kategorija je `lastFatalError.code` i log polje `category`. Mapiranje svakog uzroka je za WAL u `FORMAT.md` („Redosled provera pri čitanju i klasifikacija“), ostalo u `DESIGN.md` („Oporavak i politika oštećenja“). Nov uzrok bez imena dobija ime samo uz istu saglasnost, pre upotrebe; ne izmišljaj ga usput. `message` nosi relativnu putanju ili ID fajla, oblast ili polje manifesta, offset i razlog, nikad apsolutnu putanju (A15).

### H. Konkurentnost u Go-u
1. `sync.RWMutex` i `sync.Mutex` nisu reentrant (specifikacija je pisana za Javin `ReentrantReadWriteLock` i `ReentrantLock`). Metoda koja drži bravu ne zove metodu koja je uzima. To važi i za `maintenanceLock`: ponovljeni flush u ručnom flush-u (§23.1) i compaction pokrenut iz posla koji već drži bravu idu kroz `…Locked` varijantu. Konvencija: javne metode zaključavaju, pomoćne sa sufiksom `Locked` ne.
2. Nema prelaska sa `RLock` na `Lock`. Dva `RLock` u istoj gorutini mogu da se zaglave ako pisac čeka između.
3. Dok pisac čeka `Lock`, novi `RLock` pozivi blokiraju. Zato status, health i failpoint API ne uzimaju `engineLock`: čitaju atomski objavljen snimak ili sopstveni mutex. U suprotnom `PAUSE` unutar kritične sekcije zaledi admin API preko kog test čeka `TRIGGERED`.
4. Redosled uvek `maintenanceLock` → `engineLock`: ko drži `engineLock` u bilo kom režimu (i `RLock`) ne čeka `maintenanceLock` (§13.1). Mutacija nikad ne uzima `maintenanceLock`.
5. Brava se pušta sa `defer`. Panic u handleru `net/http` hvata i server nastavlja rad; panic na putu upisa posle dodele `sequence` prevodi mehanizam u `FAILED`.
6. Radnik za flush i compaction je jedna gorutina (Javin jednonitni `ExecutorService`, §8.1). Grešku prijavljuje u status i log; ne guta je. Predaja posla radniku pod `engineLock`-om (nepromenljiva posle rotacije, flush oporavljene MemTable, okidač compaction-a) nikad ne blokira: kanal kapaciteta 1 i `select` sa `default`, a radnik bira posao iz stanja pod bravom. Blokirajuće slanje je deadlock: radnik može čekati `maintenanceLock` ili `engineLock` za objavu (§13.1, §13.2).
7. Strukture sa mutex-om se ne kopiraju (prenosi se pokazivač).
8. Brojači su `atomic.Int64`; reset pravi jednu atomsku granicu i uvećava `resetEpoch`.
9. Race detektor nalazi samo trke koje se zaista dogode u tom pokretanju. Prolaz nije dokaz.
10. Ručni flush i compaction poštuju `X-Request-Timeout-Ms` i dok čekaju `maintenanceLock` (§23, CMP-005); `sync.Mutex.Lock` nema rok. Handler predaje posao radniku bez blokiranja (H6) i čeka ga sa `select` nad kanalom završetka i `ctx.Done()`; kanal završetka ima kapacitet 1 (ili ga radnik zatvara), inače radnik posle `504` zauvek visi na slanju i staje svako održavanje. Istek roka → `504 DEADLINE_EXCEEDED`, a predati posao sme da se završi i posle toga: test posle `504` ne pretpostavlja da se ništa nije desilo, nego čita status.

### I. HTTP i JSON
1. Ključevi `.` i `..` su važeći. `http.ServeMux` čisti putanju pre poređenja sa obrascem i preusmerava ih (`307` na Go 1.26.5) pre handlera, i za obrazac `/v1/kv/` i za `/v1/kv/{key}`. Zato je `http.Server.Handler` porta 8080 sopstveni dispečer nad `r.URL.Path` (prefiks `/v1/kv/`, tačno `/v1/scan`), bez `ServeMux`-a ispred. Klijent (harness) gradi URL spajanjem stringova, nikad `path.Join` ni `url.JoinPath` (brišu `.` i `..`); `curl` traži `--path-as-is`. Test: `GET`/`PUT`/`DELETE` za oba ključa stižu do handlera.
2. Podrazumevani `404`/`405` iz `ServeMux`-a i `http.Error` su `text/plain`. Svaka greška mora biti JSON omotač. Panic u handleru `net/http` hvata tako što zatvori vezu (klijent nema odgovor), a stek piše kao tekst na stderr: na oba porta ide recover middleware → `500 INTERNAL_ERROR` bez steka i putanja (na putu upisa i dalje `FAILED`, H5), a `http.Server.ErrorLog` u `slog`.
3. `omitempty` briše `partitionId: 0` i `epoch: 0`. Ne stavljaj ga na polja koja specifikacija traži.
4. `nil` slice se kodira kao `null`. `items`, `sstables`, `walSegments`, `inputTableIds`, `publishedTableIds`, `observedPartitions` inicijalizuj sa `make([]T, 0)`. Isto važi za `[]byte`: `value` u odgovoru `GET` i `SCAN` je `string` iz `base64.StdEncoding.EncodeToString`, ne polje `[]byte`, jer prazna vrednost posle kopije `append([]byte(nil), v...)` (A18, B15) postaje `nil` i izašla bi kao `null` umesto `""` (CLAUDE.md §6).
5. Polja koja su po specifikaciji `null` (`immutableMemtable`, `lastFatalError`, `outputTableId`, `targetSequence`, `metadataLeaderId`, `minSequence`/`maxSequence` prazne aktivne MemTable i praznog WAL segmenta, `nextSequence` posle iscrpljenja) su pokazivači bez `omitempty`.
6. Vrednost dekodiraj ručno: polje `*string`; `nil` (nema polja ili `null`) → 400; odbij `\r` i `\n`; `base64.StdEncoding.Strict().DecodeString`. Polje tipa `[]byte` i obični `StdEncoding` prihvataju prelome reda i nekanonski zapis.
7. Limit tela (`http.MaxBytesReader`) postavi iznad Base64 veličine maksimalne vrednosti (oko 350 KiB), npr. 512 KiB. Vrednost za jedan bajt preko maksimuma mora dobiti `400 VALUE_TOO_LARGE`; telo preko limita (`*http.MaxBytesError`) takođe (polazna vrednost, Fića), nikad `413` (nema ga u PI §18.7). Ključ duži od 128 znakova ili sa nedozvoljenim znakom → `400 INVALID_REQUEST`; `VALUE_TOO_LARGE` je samo za vrednost.
8. Posle `Decode` proveri da u telu nema dodatnog sadržaja. Nepoznata polja se ignorišu (PI §17.4 to dozvoljava), osim nepoznatog ključa u `filters` pravila failpoint-a: `400 INVALID_REQUEST`, jer bi ignorisan filter tiho okinuo na prvoj operaciji (polazna vrednost, Fića; `DESIGN.md`).
9. `X-Request-Id` traži samo javni port 8080 (PI §17.2): nedostaje (pretpostavka, CLAUDE.md §11, pitanje 1) ili je nevažeći → `400 INVALID_REQUEST` bez promene stanja. Port 8082 ga ne traži (primeri PI §21.1 ga nemaju); poslat nevažeći je `400` na statusu, održavanju (§23) i failpoint API-ju, a `/health/live` i `/health/ready` ne proveravaju zaglavlja i odgovaraju samo po PI §20.1. Bez važećeg ID-ja `requestId` u odgovoru dodeljuje server (CLAUDE.md §11), nikad nevažeća vrednost klijenta. ID služi samo za povezivanje (log, trag, failpoint filter), nikad za deduplikaciju ni keš odgovora. Nevažeći `X-Request-Timeout-Ms` → `400 INVALID_REQUEST` na oba porta, osim na `/health/*`.
10. `SCAN` → `400 INVALID_REQUEST` bez promene stanja kad `start` ili `end` nedostaje, prazan je ili nije važeći ključ, kad `start` nije strogo manji od `end` po bajtovima (i `start = end`) i kad `limit` nedostaje, nije ceo broj ili je van 1..1000 (PI §18.1, CLAUDE.md §6).
11. Svaki odgovor ima `Content-Type: application/json`; svaki javni odgovor i svaki omotač greške ima `requestId`; javni odgovori imaju i `Cache-Control: no-store`.
12. Tipizirane strukture, ne `map[string]any` (brojevi postaju `float64` i gube preciznost iznad 2^53).
13. U `FAILED`: javni zahtevi `503 NODE_NOT_READY`; zahtev koji je naleteo na I/O grešku `500 STORAGE_IO`.
14. Port 8080 služi samo KV. Failpoint API i admin kontrole koje menjaju stanje rade samo uz `TEST_MODE=true`.
15. Logovi (PI §20.3, §27): `slog` JSON na stdout, jedan objekat po redu, bez vrednosti i Base64 sadržaja. Uvek `timestamp`, `level`, `event` (stabilno ime, npr. `wal.sync.failed`) i `nodeId`; `slog.NewJSONHandler` podrazumevano piše `time` i `msg`, pa ključeve podesi kroz `HandlerOptions.ReplaceAttr`. Uz klijentsku operaciju: `requestId`, `partitionId` 0, `epoch` 0, operacija i seq kad je poznat. Uz neuspeh: stabilan `code` i kratak uzrok. Gde je primenljivo: `lifecycle` (svaki prelaz), ID segmenta ili tabele, generacija manifesta, faza, ime i akcija failpoint-a, kategorija oštećenja (CLAUDE.md §10-G13) i offset.

### J. Failpoint-i
1. Hook je u produkcionom toku. `after-A.before-B` se dostiže tek kad je A stvarno uspeo.
2. `CRASH` je `os.Exit` odmah na hook-u. Ne `panic`, ne povratak greške, ne SIGKILL sebi: proces je PID 1 u kontejneru i taj signal se ignoriše (provereno).
3. `IO_ERROR` ide kroz `internal/fsio`: operacija B vraća grešku i kod prolazi istom granom kao pri pravoj grešci.
4. `PAUSE` blokira samo tu operaciju, izlaže `TRIGGERED`, nastavlja na `release`. Posle `pauseTimeoutMs` nastavlja sa timeout greškom; na hook-u bez `IO_ERROR` ta greška ne menja tok (CLAUDE.md §11). `DELETE /admin/v1/failpoints` oslobađa sve.
5. `afterHits`, `maxTriggers` i filteri (`requestId`, `partitionId`) rade tačno. `requestId` putuje kroz `context.Context`.
6. Katalog navodi svih 21 imena sa akcijama. Imena se ne menjaju.
7. Bez `TEST_MODE` ili bez aktivnog pravila hook nema nikakav efekat.
8. Registar ima sopstvenu bravu. Stanja tokena: `ARMED, TRIGGERED, RELEASED, EXHAUSTED, UNKNOWN`. `GET` tokena pokazuje i akciju i broj aktiviranja (§26.4).

### K. Testovi
1. Čekanje je ograničeno periodično proveravanje statusa, tokena failpoint-a ili izlaska procesa.
2. Pad je `CRASH` ili SIGKILL, nikad uredno gašenje. Restart je nov proces nad istim volumenom.
3. Ishod mutacije klasifikuj pre ažuriranja modela po poslednjoj dokazanoj granici, ne po tome da li je stigao odgovor (§9.3, §28.3, MDL-002). Samo „sa“: `200`; hook posle `Sync` (`wal.after-sync.before-memtable`, `memtable.after-apply.before-response`). Samo „bez“: `400`, `503` ili `504` sa servera (rok se proverava samo pre dodele `sequence`, B9); hook pre celog okvira (`wal.before-append`, `wal.after-record-prefix`; prefiks oporavak odseca). Dva kandidata, sa i bez, nikad delimično: hook `wal.after-append.before-sync` (i uz `500`); bez dokaza hook-a `500`, izostanak odgovora, istek roka na klijentu, prekid veze, SIGKILL. Hook je dokaz samo ako je tok na njemu stao (`CRASH`, `IO_ERROR`, pad tokom `PAUSE`); posle `release` važi odgovor.
4. Oracle proverava i status, razlike brojača od `resetEpoch`, inspektore i fajlove. Završni `GET` i tekst loga nisu dovoljni.
5. Vrednosti u testovima sadrže netekstualne bajtove; poredi `[]byte`.
6. Svaki ID je zasebno izvršiv. Izveštaj se piše pre izlaznog koda različitog od nule; svaki izabrani ID ima tačno jednu stavku; `SKIPPED` obara skup.
7. Seed je `uint64`, u izveštaju string. Generator je `rand.New(rand.NewPCG(seed, k))` sa dokumentovanom konstantom `k`, a jedan generator koristi samo jedna gorutina; nikad globalni generator ni vreme. `X-Request-Id` se izvodi iz ID-ja scenarija, seed-a i indeksa operacije od 0 (npr. `CP1-WAL-005.12345.0`): jedinstven, nikad nasumičan ni ponovljen, pa se trag, filter `requestId` i izveštaj poklapaju pri ponavljanju (§29). Fiksan ID koji zadaje sam scenario (npr. `CP1-API-004-A`, `CP1-API-005-scan`) sme, ako je jedinstven u pokretanju.
8. Svaki scenario i podslučaj ima svoj prazan direktorijum ili klon. Bajtovi se menjaju i direktorijum se klonira samo dok nijedan proces baze ne drži izvor (PI §25.2); beleže se fajl, offset, stari i novi bajt, dužina.
9. Čišćenje je idempotentno, vremenski ograničeno i radi posle uspeha i posle neuspeha: `DELETE /admin/v1/failpoints`, zaustavi procese, pa obriši samo resurse sa generisanim ID-jem tog pokretanja (volumene, direktorijume, privremene izveštaje).
10. `student-tests` ne montira Docker socket.
11. Sve što osoblje sme da menja (§30) je parametar sa podrazumevanom vrednošću: scenario ga čita iz harness-a (`--param`), ne iz konstante, i upisuje u izveštaj. `tableId`, ID WAL segmenta i generaciju manifesta čitaj iz statusa ili `inspect`-a, nikad ih ne pretpostavljaj (praznine ID-jeva su dozvoljene).
12. `go test -count=1` za sve što dira fajlove ili procese.
13. SIGKILL ne dokazuje fsync (page cache preživi pad procesa). Zato postoje brojači force poziva.
14. Budžeti (PI §26.1): ceo CP1 skup 5 minuta, uobičajen scenario na odbrani 90 sekundi. Minimumi MDL-001 (10 000 operacija) i MDL-002 (50 ciklusa) se ne smanjuju zbog budžeta: puna kampanja sme koristiti budžet celog skupa i pokrenuti se pre usmenog dela, a kraće ponavljanje na odbrani (manje operacija preko parametara) je ne zamenjuje. MDL-001 i MDL-002 koriste mali prag MemTable.
15. Scenario `CP1-…` pokreće produkcioni binar (`dlsm serve` kao proces dete u `student-tests` ili pravi `standalone` kontejner) i prolazi stvarne tokove WAL-a, SSTable-a, oporavka i servisa. Direktan poziv `internal/engine` u procesu izvršavača je unit test; on, kao ni imitacija u memoriji ili direktno postavljanje lifecycle stanja, ne ispunjava scenario (PI §25.1, PI §25.2).
16. Dok je operacija pauzirana (`PAUSE`), drugu pozovi asinhrono, zabeleži da je poslata, pa `release`; njen odgovor čekaj tek posle `release`. U našoj osnovi ona čeka iza `engineLock` (API-004, API-005), iza `maintenanceLock` (CMP-005) ili na backpressure (FLS-007), pa sinhroni poziv pre `release` visi do isteka roka.
17. Zahtevi idu samo kroz HTTP klijent iz `test/harness`, koji ne ponavlja zahteve sam (Go `http.Transport` tiho ponavlja `GET` na ponovo korišćenoj vezi, pa je keep-alive isključen). Trag beleži za svaki poziv slanje, odgovor (HTTP status, `code`), istek roka ili prekid veze i dokaz failpoint-a (token, stanje); izgubljen odgovor se klasifikuje (K3), nikad se tiho ne ponavlja (§29).

### L. Docker i dbctl
1. `ENTRYPOINT` u exec formi. Shell forma ne prosleđuje signale.
2. Bez `restart:` politike na `standalone`. Test mora da vidi da je kontejner stao i sam ga pokreće.
3. Imenovani volumen na `/var/lib/dlsm`. Ne `tmpfs`.
4. `./dbctl down` ne briše volumene (bez `-v`). `./dbctl reset` briše volumene projekta i privremene izveštaje, tj. sve u `reports/` što git ne prati; završni izveštaj (dodat sa `git add -f`) ostaje.
5. `dbctl` je POSIX `sh`: bez `[[ ]]`, nizova i `pipefail`. Izlaz 0 samo pri uspehu. Na domaćinu računa samo na Git, POSIX `sh`, Docker Engine i Compose (PI §14.3): `go`, `curl`, `jq` i `python` ne pretpostavlja; Go radi u kontejneru (`build`, `check`, `test`). Spremnost čeka kroz Docker (npr. `HEALTHCHECK` preko `dlsm` podkomande + `docker compose up --wait`), ne `curl`-om na preslikani port; `inspect` radi u kratkotrajnom kontejneru sa volumenom montiranim `:ro`.
6. Build sme da preuzme samo fiksirane verzije (PI §14.3): bazne slike po tagu i digest-u, Go module po `go.sum` (u CP1 ih nema). Izgrađena slika ne preuzima ništa pri pokretanju. Servisi ne izlaze na javnu mrežu (PI §26.2).
7. `up standalone` čeka `/health/ready` uz rok, ne `sleep`.
8. `inspect` samo čita: ne odseca, ne briše i ne pokreće čišćenje iz oporavka (§25). Nad zaustavljenim servisom čita volumen; dok `standalone` radi (§32 ga zove između `up` i `down`) ne odbija i ne zaustavlja servis, nego radi nad snapshot-om samo za čitanje (CLAUDE.md §11). `VALID` i `TORN_TAIL` → izlaz 0; `CORRUPT`, nedostajući objekat, nepodržana verzija → različito od 0. Izlaz je uređen deterministički.
9. Ocenjuju se interna imena i portovi (`standalone:8080`, `standalone:8082`).

### M. Način rada
1. Bez refaktorisanja usput, bez apstrakcija za budućnost, bez novih zavisnosti.
2. Test se ne briše, ne isključuje i ne preskače.
3. Tvrdnja da nešto radi ide uz komandu i njen izlaz.
4. Jedan scenario po koraku, male izmene.
5. Gde specifikacija kaže TEAM CHOICE ili RECOMMENDED BASELINE, uzmi polaznu vrednost iz CLAUDE.md §11 ili iz pravila ovog fajla označenog kao polazna vrednost, a gde je nema, preporučenu osnovu; ako ni nje nema, pitaj. Svaki izbor tima, i polazni, upiši u `DESIGN.md`, a raspored bajtova i pokrivenost kontrolnih suma u `FORMAT.md` (PI „Izrazi koji određuju obaveznost pravila“; §37). Odstupanje od preporuke samo uz odluku tima u CLAUDE.md §11 i `DESIGN.md` („Odstupanja od preporuka“, §31.1) i uz test koji pokazuje da je svaka obavezna garancija očuvana („Normativni jezik“, §13.2).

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
| `LOCK` je zauzet | Drugi proces ne dira fajlove, ne postaje spreman, piše log `engine.lock.held` i izlazi sa 1 | Boki |
| Kategorije fatalnih grešaka van §29 (CLAUDE.md §10-G13) | `WAL_SEQUENCE_ORDER`, `HEADER`, `NODE_IDENTITY`, `LAYOUT_INCOMPLETE`, `RANGE_EXHAUSTED`; konstante u `internal/engine/errors.go`, mapiranje uzroka u `DESIGN.md` („Oporavak i politika oštećenja“) | Boki, Paja, Dimi, Mita |
| Jezik | Kod i komentari na engleskom; dokumenti i commit poruke na srpskom | svi |
| Imena grana | `<ime>/<vrsta>/<kratak-opis>` (CLAUDE.md §9) | svi |
| Veličina Bloom filtera (§17.5) | Builder prima očekivani `n` unapred: flush broj zapisa nepromenljive MemTable, compaction zbir `entryCount` izabranih ulaza. Reader i validacija koriste sačuvani `m`; `m` veći od `max(64, 10·entryCount)` nije oštećenje | Dimi, Mita |
| `IO_ERROR` održavanja pre rename-a manifesta (tri `sstable.*`, `manifest.after-temp-sync.before-rename`) | Poziv vraća `500 STORAGE_IO`, mehanizam ostaje `READY`, stari manifest i WAL ostaju merodavni; direktan ponovni pokušaj bez restarta, sa novim `tableId` (zaostali `tmp/MANIFEST-<generation>.tmp` iste generacije prvo se uklanja, jer ga `fsio.CreateExclusive` odbija); napušten izlaz se nikad ne referencira i čisti se najkasnije pri sledećem pokretanju | Mita, Dimi, Boki |
| Istek `pauseTimeoutMs` na hook-u bez `IO_ERROR` | Tok se ne menja: `failpoint.Hit` vraća `nil` i operacija nastavlja sa B kao posle `release`; timeout se vidi u stanju tokena i logu | Fića |
| `inspect` dok `standalone` radi | Snapshot: `docker compose pause standalone` → kopija volumena pomoćnim kontejnerom projektne slike (izvor `:ro`) → `unpause` uvek, i posle greške → inspektor nad kopijom; servis se ne zaustavlja | Fića |
| `retryable`, nepoznata ruta ili metod, `requestId` bez važećeg zaglavlja | `retryable=true` samo za `503` u `RECOVERING`, `504` i `409`; nepoznata ruta ili metod → `400 INVALID_REQUEST`; kad `X-Request-Id` nedostaje ili nije važeći, `requestId` dodeljuje server; detalji u `DESIGN.md` | Fića |
| Ko izvršava rotaciju zbog praga (§10) | Sledeća mutacija u koraku 3 (CLAUDE.md §7), pod `engineLock`-om, pre dodele `sequence`; FLS-007 dozvoljava i drugu nit | Paja |
| Neuspeh novog WAL segmenta pri rotaciji (§10.1) | `FAILED`; stari par ostaje uparen i merodavan za oporavak, u njega se ne dopisuje; pozivalac (mutacija ili ručni flush, §19.2 korak 1) dobija `500 STORAGE_IO`, mutacija bez `sequence`; budi se svako ko čeka | Paja, Boki |
| Brave i životni vek čitalaca (§37) | Osnova §13.1: `GET`/`SCAN` drže read lock `engineLock` od preuzimanja pogleda do kraja čitanja, bez kopije i brojanja referenci (CLAUDE.md §7) | Boki, Dimi |
| Go umesto Java osnove (PI §13, PI §14.2) | Go 1.26.5 i Go ekvivalenti alata iz §8.1 i §13.1 uz iste garancije; spisak u `DESIGN.md` („Odstupanja od preporuka“) | svi |

Svaka odluka o ponašanju ili formatu iz tabele, i polazna, upisuje se u `DESIGN.md` (formatska u `FORMAT.md`); promena ide u taj fajl i u tabelu u istom commit-u.

Pitanja za asistenta (dok nema odgovora, važi pretpostavka u zagradi):
1. Javni zahtev (8080) bez `X-Request-Id` (pretpostavka: `400 INVALID_REQUEST`; port 8082 ga ne traži, CLAUDE.md §10-I9).
2. Da li je za ocenjivani put pada dovoljan proces dete u `student-tests` (PI §25.2 ga dozvoljava) ili mora restart pravog kontejnera (§8.1, red „Testovi“: „ponovna pokretanja kontejnera i dalje su obavezna za put pada koji se ocenjuje“)? (Pretpostavka: oba puta rade; pitati pre nego što harness, `docs/tim/fica.md` zadaci 7–9, zavisi od odgovora.)
3. Da li se `recovery.after-wal-tail-truncate` dostiže i kad korak 9 oporavka nema šta da odseče (§21.1, §26.2)? (Pretpostavka: dostiže se uvek kad korak 9 završi, i kad je odsecanje prazno; od nje zavise varijacije WAL-008 i ponovljen pad na tom hook-u u MDL-002, §29.6; Boki, Fića.)
4. Koju vrednost `nextSequence` prijavljuje `GET /admin/v1/storage/status` dok redni brojevi još nisu poznati: u `RECOVERING` pre čitanja manifesta i WAL-a, i u `FAILED` kad oporavak padne pre toga (npr. SST-006, WAL-003)? §24 dozvoljava samo sledeći pozitivan broj ili `null` posle iscrpljivanja, a nijedno ne opisuje nepoznatu vrednost. (Pretpostavka: `0`, jer `null` tvrdi iscrpljenje, a pozitivan broj bi bio izmišljen; `httpapi.PendingEngine`, `DESIGN.md` „Status pre mehanizma“; Boki, Fića.)
