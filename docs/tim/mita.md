# Mita — manifest, flush, compaction

Detaljan redosled rada, raspodela zadataka agentima i integracija sa postojećim kodom: [plan implementacije](mita-implementation-plan.md). Plan dopunjuje ovaj zadatak; specifikacija ostaje merodavna.

**Poseduješ:** `internal/manifest`, `internal/engine/flush.go`, `internal/engine/compact.go`, ugovore ručnog flush-a i compaction-a (§23), komandu `inspect manifest`.
**Testovi:** `CP1-FLS-001` do `CP1-FLS-006`, `CP1-CMP-001` do `CP1-CMP-005`.
**Procena:** 42–48 sati uz agenta (zbir tabele ispod; to je procena, ne merenje).

Tvoj deo odlučuje šta zvanično pripada bazi. Imaš najviše testova, ali sedam od jedanaest ima isti oblik: sruši proces na imenovanoj granici, pokreni ponovo, proveri koji manifest važi i da se logički sadržaj nije promenio.

## Šta da pročitaš (oko 3 sata)

Zajedničko za sve, pre zadatka 0: iz `docs/spec/Checkpoint_1.md` sve pre „Deo I“ (dve konvencije, „Preuzeta pravila interfejsa“, „Rečnik za početnike“, „Mapa identifikatora i verzija“, P0.1–P0.18) i §1–§3. Odbrana pita bilo koga o bilo čemu (§34).

Iz `docs/spec/Checkpoint_1.md`: §14.2 (početni manifest generacije 0), u §17.5 pasus o `n` (za izlaz compaction-a dozvoljen je zbir `entryCount` ulaza) i §17.6 koraci 1 i 8 (šta builder prima i šta vraća pozivaocu), §18 ceo (manifest), §19 ceo (flush), §20 ceo (compaction), §21.1–§21.2 koraci 3–6 i 12–13 (gde Boki koristi tvoje učitavanje i validaciju manifesta, alokator `tableId` i klasifikaciju fajlova; validaciju tabela u koraku 4 daje Dimi, nov segment u koraku 12 Paja), §21.3 (replay samo iznad `H`), §23 (ugovori ručnog flush-a i compaction-a), §24 (objekat `maintenance`, WAL `role` `COVERED_PENDING_DELETE`, granice brojača flush-a, compaction-a, čišćenja i replay-a), §25 (`inspect manifest`), u §26.1 tabelu `IO_ERROR` mapiranja i u §26.2 redove za tvoje hook-ove, §29.3 scenariji FLS-001 do FLS-006, `CP1-SST-006` u §29.4 (podslučajevi f, g, h), §29.5 ceo, u §29.6 redove obe matrice `CP1-MDL-002` za tvoje hook-ove, Dodatak A.2 i A.3.

Iz `docs/spec/Project_Info.md`: §5–§6 (model podataka i garancije), §10 (G1–G5, G12), §11 (AI i šta asistent pita na odbrani); pred odbranu i §21–§26.

## Kako tvoj deo radi

1. **Manifest je zvanična lista.** `MANIFEST.json` je ceo opis objavljenog skupa: `formatVersion`, `generation`, `nextTableId`, `flushedThroughSequence`, `sstables[]` (svaka sa `tableId`, `file`, `minKey`, `maxKey`, `minSequence`, `maxSequence`, `entryCount`, `sizeBytes`). Nije dnevnik promena.
2. **Tri pojma koja se ne smeju pomešati:** finalizovana SSTable (trajna, ali još ne pripada bazi) → trajno objavljen manifest (oporavak mu veruje) → pogled u memoriji (pokrenuti proces ga koristi).
3. **Atomska zamena u pet koraka:** ceo novi manifest u privremeni fajl → `Sync` → rename preko `MANIFEST.json` → `Sync` direktorijuma `lsm/` → tek tada zamena pogleda u memoriji i brisanje zastarelog. Rename menja samo ime; bez prvog `Sync` sadržaj nije trajan, bez drugog nije trajno ime. Neuspeh pre rename-a ne troši generaciju, pa ponovni pokušaj u istom procesu (FLS-005) koristi isto ime `tmp/MANIFEST-<generation>.tmp`, a `fsio.CreateExclusive` za postojeći fajl vraća grešku. Zato pre `CreateExclusive` ukloni zaostali fajl tog imena (`fsio.Remove`; `fs.ErrNotExist` nije greška; `tmp/` nikad nije merodavan). Ponovni pokušaj dobija nov `tableId` (alokator u memoriji se ne vraća na `nextTableId` iz `M`); finalizovani izlaz neuspelog pokušaja je orphan i sme se obrisati odmah, a najkasnije ga briše oporavak.
4. **`flushedThroughSequence = H`** znači: efekat svake važeće mutacije sa rednim brojem do `H` je u objavljenim tabelama. Oporavak preskače WAL zapise do `H`. Rupe u brojevima su u redu.
5. **Flush je prenos zaštite** sa WAL-a na SSTable. U svakom koraku pitaj: ako proces sada stane, koji trajni objekat štiti ove zapise?

| Poslednji završen trajni korak flush-a | Šta važi posle restarta | Čišćenje |
|---|---|---|
| Pre `Sync` nad SSTable | Stari manifest + WAL | Briše se privremeni izlaz. |
| `Sync` gotov, pre rename-a | Stari manifest + WAL | Briše se privremeni izlaz. |
| Konačna SSTable postoji, manifest je ne pominje | Stari manifest + WAL | Briše se orphan tabela. |
| Novi manifest objavljen, stari WAL još postoji | Novi manifest + WAL iznad `H` | Pokriveni zapisi se preskaču, segment se briše. |
| Stari WAL obrisan | Novi manifest | Normalno pokretanje. |

6. **Compaction menja fajlove, a ne odgovore.** Spaja sve objavljene tabele u jednu, po ključu zadržava zapis sa najvećim rednim brojem, tombstone ostaje. Jedan manifest istovremeno uklanja ulaze i dodaje izlaz. `flushedThroughSequence` se ne menja.

| Trenutak pada tokom compaction-a | Šta važi posle restarta |
|---|---|
| Pre objave manifesta | Stari ulazi; izlaz je privremen ili orphan. |
| Posle objave, pre brisanja ulaza | Novi izlaz; stari ulazi su orphan. |
| Tokom brisanja | Manifest ostaje merodavan; čišćenje se nastavlja. |

7. **Ponovna validacija pre objave.** Pre objave compaction učitava najnoviji manifest i proverava da su izabrani ulazi još tu. U našoj osnovi (održavanje je serijalizovano jednom bravom) provera uvek uspeva, ali mora da postoji u kodu. Poredi po `tableId` i fajlu, ne po generaciji (`CLAUDE.md` §10 F4). Ako provera ne uspe: manifest se ne objavljuje, izlaz je orphan, mehanizam ne prelazi u `FAILED`; automatski compaction pokušava kasnije sa novim izborom, a ručni poziv ponavlja izbor unutar roka zahteva (§23.2; bez `409`, `CLAUDE.md` §11). `flushedThroughSequence` novog manifesta uzima se iz najnovijeg manifesta, ne iz snimka sa početka (§20.4 korak 7).
8. **Čišćenje je uvek poslednje i sme da se ponovi.** Brisanje WAL segmenta, ulaznih tabela ili orphan fajlova nikad ne prethodi trajnoj objavi.
9. **Alokator ID-jeva tabela** pri pokretanju uzima veće od `manifest.nextTableId` i (1 + najveći ID nađen u `sst/` ili `tmp/`), pre nego što se bilo šta obriše. Preskočeni ID-jevi su bezopasni.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički dogovor interfejsa i vežba na papiru P0.18 (ceo tim) | 3 | Dogovoren pogled na izvore sa Bokijem i builder sa Dimijem. |
| 1 | `internal/manifest`: struktura, validacija (§18.2), atomska zamena sa dva hook-a; u `FORMAT.md` odeljak `MANIFEST.json` (polja i JSON tipovi, granice koje validator proverava, `formatVersion` = 1 i ishod nepodržane verzije), u `DESIGN.md` odeljak „Objavljivanje pri flush-u i compaction-u“ (§31) | 5–6 | Svaka greška validacije ima stabilnu kategoriju iz SST-006 (`MANIFEST_INVALID`, `REFERENCED_FILE_MISSING`, `MANIFEST_TABLE_MISMATCH`; SSTable kategorije vraća Dimijev validator) u `lastFatalError.code` i log polju `category` (polazna vrednost, `CLAUDE.md` §10 G13), uz tačno polje manifesta i `tableId`; `IO_ERROR` na oba hook-a radi; validator i `inspect manifest` proveravaju tačno granice zapisane u `FORMAT.md`. |
| 2 | Alokator `tableId` i klasifikacija fajlova u `sst/` i `tmp/` (referenciran, privremen, orphan) | 2–3 | Boki ih koristi u koracima 5 i 6 oporavka. |
| 3 | Flush u 13 koraka, flush radnik, ručni flush (§23.1) | 5 | Odgovor ima tačna polja; `NO_OP` ne menja generaciju. Posle `IO_ERROR` pre rename-a manifesta nepromenljiva MemTable ostaje, ručni poziv vraća `STORAGE_IO` bez ponavljanja, a radnik ponavlja automatski flush (zadatak se ne gubi, §8.1) tek na sledeći okidač posle neuspeha (ručni flush, pisac koji uđe u backpressure ili sledeća objava manifesta), nikad odmah u istom poslu; signal predat ranije, npr. rotacijom u istom ručnom flush-u, nije okidač. Tako posle neuspeha status i dalje pokazuje `M`, a ponovni ručni flush vraća `PUBLISHED`, ne `NO_OP` (FLS-005; neposredni rezultat u `IO_ERROR` matrici MDL-002, §29.6). Pravilo upisuješ u `DESIGN.md`, „Objavljivanje pri flush-u i compaction-u“, uz saglasnost Dimija i Bokija (red „Spremnost posle `IO_ERROR`…“ u „Odluke tima“) i Paje, jer okidač „pisac koji uđe u backpressure“ šalje njegov kod (`mutate.go`/`rotate.go`). |
| 4 | Brisanje pokrivenih WAL segmenata | 1–2 | Brišu se samo segmenti upravo flush-ovane generacije čiji je najveći važeći redni broj ≤ `H`. Aktivni segment se nikad ne briše, ni kad je prazan; stare prazne segmente uklanja oporavak (§21.1 korak 13). |
| 5 | Compaction u 10 koraka, automatski okidač na četiri tabele, ručni poziv (§23.2) | 5 | Manje od dve tabele daje `NO_OP`: `inputTableIds` je `[]` ili `[jedini viđeni ID]`, `outputTableId: null`, ista `manifestGeneration`, brojači compaction-a nepromenjeni. |
| 6 | Polja `maintenance` u statusu, četiri brojača, rezultati `Flush` i `Compact` sa poljima iz §23 (HTTP omotač pravi Fića) | 2 | Faze i brojači po §24; rok zahteva se poštuje; `maintenance.operation=COMPACTION` i `inputTableIds` su u statusu pre hook-a `compaction.after-selection.before-output`. Automatski compaction koji čeka u redu vidi se u dodatnom polju objekta `maintenance` (§20.1, §24); ime polja biraš ti uz Fiću (status) i upisuješ ga u `DESIGN.md`. |
| 7 | `inspect manifest` (§25): samo čita, ništa ne menja ni briše; ispisuje polja manifesta i tabele po `tableId`; svaku referenciranu tabelu proverava istim validatorom kao pokretanje (§18.2) | 1–2 | Kod različit od 0 za neispravan manifest (SST-006 g), nedostajuću referenciranu tabelu (f) i stavku koja se ne slaže sa tabelom (h): `file` = `sst-<tableId sa 20 cifara>.sst` (`CLAUDE.md` §10 E9) i `tableId` prema zaglavlju fajla; `minKey`, `maxKey`, `minSequence`, `maxSequence` i `entryCount` prema footer-u (Dimijev reader); `sizeBytes` prema stvarnoj veličini fajla. Ispravan manifest daje 0 i deterministički izlaz. |
| 8 | Pet hook-ova `flush.*` i `compaction.*` + priprema stanja za tvoje hook-ove u MDL-002 | 3 | Svi u katalogu. |
| 9 | Scenariji FLS-001 do 006 i CMP-001 do 005 | 10–12 | Svaki prolazi sa tri različita seed-a. |
| 10 | Čitanje specifikacije i priprema odbrane | 5 | Bez koda pred sobom odgovaraš na pitanja sa kraja ovog dokumenta i na osam pitanja iz §34; za tuđe delove pratiš jedan `PUT` od HTTP-a do `Sync` i jedan flush do brisanja WAL-a. |

Manifest i alokator (zadaci 1 i 2) ne zavise ni od koga i možeš da ih završiš u drugoj nedelji. Flush čeka Pajin WAL i Dimijev builder.

Redosled: scenarije (zadatak 9) ne piši na kraju. Svaki počni čim postoje delovi koje dodiruje (harness, a za restart i Bokijev oporavak), po `CLAUDE.md` §8.1: prvo test koji pada, pa kod (§28, §35).

## Tvoji testovi

| ID | Šta se radi | Šta mora da važi |
|---|---|---|
| FLS-001 | Mešavina PUT, prepisivanja, prazne vrednosti i DELETE, bez prethodne SSTable; ručni flush, još jedan bez novih mutacija, restart | Prvi: `PUBLISHED`, `targetSequence = T`, neprazan `publishedTableIds`, `flushedThroughSequence ≥ T`; posle njega nema nepromenljive MemTable, manifest referencira novu tabelu, pokriveni WAL je obrisan ili `COVERED_PENDING_DELETE`. Drugi: `NO_OP`, `publishedTableIds: []`, ista generacija. Posle resetovanja brojača, i pre i posle restarta: `GET` i `SCAN` = model, `sstableDataBlocksRead` raste. |
| FLS-002 | `CRASH` na `sstable.after-write.before-sync` i na `sstable.after-sync.before-rename` | Manifest ostaje `M`; privremeni fajl se briše i brojač raste; WAL vraća sve potvrđeno. |
| FLS-003 | `CRASH` na `flush.after-sstable-finalize.before-manifest` | Konačna tabela je orphan i briše se; `H` se ne pomera zbog nje; WAL ostaje. |
| FLS-004 | `CRASH` na `flush.after-manifest-publish.before-wal-delete`; restart, čitanja, čekanje čišćenja, drugi restart | Važi generacija `G+1` ili kasnija (oporavljena MemTable se flush-uje posle `READY`); ona referencira tabelu tog flush-a, a njen `flushedThroughSequence` pokriva celu flush-ovanu generaciju. `walRecordsReplayed` broji samo zapise iznad `H`; pokriven segment nestaje; svaki segment sa zapisom iznad `H` postoji posle oporavka (proveri dok je flush oporavljene MemTable zadržan, napomena ispod tabele). Skeniranje je bez duplikata, a stanje isto posle oba restarta. |
| FLS-005 | `IO_ERROR` na `manifest.after-temp-sync.before-rename` | Poziv vraća `STORAGE_IO`; manifest ostaje `M`; nijedan ulaz iz `M` ni zaštitni WAL nije obrisan (privremeni kandidat i neobjavljen izlaz smeju); ponovni pokušaj daje `PUBLISHED`. Mehanizam ostaje `READY`, pa ponovni ručni poziv ide odmah, bez restarta (`CLAUDE.md` §11), i prvo uklanja zaostali `tmp/MANIFEST-<generation>.tmp` iste generacije (tačka 3 pod „Kako tvoj deo radi“). |
| FLS-006 | `CRASH` i `IO_ERROR` na `manifest.after-rename.before-directory-sync` | Posle restarta važi ceo stari ili ceo novi manifest i oba daju isti logički sadržaj; ništa nije obrisano pre sync-a; `IO_ERROR` vodi u `FAILED`. |
| CMP-001 | T1 `alpha=A1, beta=B1, delta=D1`; T2 `alpha=A2, gamma=G2`; T3 `beta=B3, delta=D3, epsilon=E3`; MemTable prazne; reset brojača, ručni compaction, restart | Pre, posle i posle restarta tačno `alpha=A2, beta=B3, delta=D3, epsilon=E3, gamma=G2`; odgovor navodi sve ulaze i jedan izlaz; manifest uklanja tačno te ulaze i dodaje izlaz; `H` isti; `compactionAttempts` i `compactionPublications` po +1; `inspect sstable` izlaza: jedan zapis po ključu sa najvećim seq, uređeno, važeći indeks i Bloom. |
| CMP-002 | Tabela sa `DELETE(alpha)`, `DELETE(ghost)`, `PUT(beta,B2)` preko starije | Oba tombstone-a ostaju u izlazu i u Bloom filteru; `entryCount` je 3. |
| CMP-003 | `CRASH` na `compaction.after-output-finalize.before-manifest` | Manifest ostaje `M`; ulazi netaknuti; izlaz se briše kao orphan; brojač objava ne raste. |
| CMP-004 | `CRASH` na `compaction.after-manifest-publish.before-input-delete` | Važi novi manifest; stari ulazi su orphan i brišu se; nikad se ne vraćaju listanjem direktorijuma. |
| CMP-005 | Dve objavljene tabele + `PUT(newcomer,N)` u aktivnoj; `PAUSE` na `compaction.after-selection.before-output`; posle `TRIGGERED` zabeleži `maintenance.inputTableIds`, pa ručni flush pošalji asinhrono, sa najdužim rokom (10000 ms), i ne čekaj njegov odgovor pre `release` | Naša osnova serijalizuje: flush čeka na `maintenanceLock`, compaction objavljuje prvi, flush posle dodaje svoju tabelu. Konačni manifest: izlaz compaction-a + flush tabela; izabrani ulazi zamenjeni tačno jednom; konačno i posle restarta: staro stanje + `newcomer=N`; bez deadlock-a. |

FLS-002, FLS-003 i FLS-006 sa `M_old`, kao i FLS-004 sa generacijom `G+1` kad postoji segment sa zapisom iznad `H` (bez njega oporavljene MemTable nema, §21.1 korak 10; `M` ispod je ta merodavna generacija: `M_old`, odnosno `G+1` u FLS-004): oporavljena MemTable ide na flush odmah posle `READY` (`CLAUDE.md` §11), pa generacija sme odmah postati `M+1`, a stari WAL nestati. Zato „važi `M`“ i „WAL ostaje“ proveri sa `inspect manifest` i `inspect wal` dok je proces zaustavljen. Posle restarta taj flush zadrži bootstrap pravilom `PAUSE` na `sstable.after-write.before-sync` (`DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64`, §26.3) dok ne pročitaš status: generacija `M`, `temporaryFilesRemoved` (FLS-002) ili `orphanFilesRemoved` (FLS-003) veći od 0, `walRecordsReplayed`. Osim u FLS-004, posle `release` nova tabela ima ID veći od napuštenog, a nijedan manifest ne referencira napušteni ID.

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje | `IO_ERROR` |
|---|---|---|
| `manifest.after-temp-sync.before-rename` | Ceo sledeći manifest postoji samo kao privremeni fajl. | Da: stari manifest ostaje, pokušaj propada. |
| `manifest.after-rename.before-directory-sync` | Ime je promenjeno; trajnost promene nije sigurna. | Da: ništa se ne briše, `FAILED`, restart. |
| `flush.after-sstable-finalize.before-manifest` | Konačna SSTable je trajna; manifest je ne pominje. | — |
| `flush.after-manifest-publish.before-wal-delete` | Manifest i pogled su objavljeni; pokriveni WAL još postoji. | — |
| `compaction.after-selection.before-output` | Ulazi su izabrani; izgradnja izlaza nije počela. | — |
| `compaction.after-output-finalize.before-manifest` | Izlaz je trajan; ulazi su i dalje jedini referencirani. | — |
| `compaction.after-manifest-publish.before-input-delete` | Novi manifest važi; stari ulazi su još na disku. | — |

## Na šta agent najčešće pogreši u tvom delu

Ceo spisak je u `CLAUDE.md` §10, grupe E i F. Najskuplje greške:

- Brisanje WAL segmenta ili ulaznih tabela pre nego što je manifest trajan.
- „Popravka“ manifesta listanjem direktorijuma `sst/`, ili usvajanje orphan tabele jer je ispravna.
- Zamena pogleda u memoriji pre `Sync` direktorijuma `lsm/`.
- Brisanje tombstone zapisa u compaction-u.
- Pomeranje `flushedThroughSequence` u compaction-u, ili zato što neki `.sst` fajl postoji.
- Brisanje WAL segmenata po ID-ju umesto po najvećem rednom broju.
- Manifest kao delta ili dnevnik umesto celog snimka.
- Dva manifesta za jedan compaction (jedan dodaje izlaz, drugi uklanja ulaze).

## Šta ti treba od drugih i šta daješ

- **Od Dimija:** builder koji prima očekivani `n` za Bloom filter (polazna vrednost, potvrđuju Dimi i Mita: compaction daje zbir `entryCount` izabranih ulaza, §17.5), `Finalize`, iterator za merge i validirane metapodatke izlaza za stavku manifesta (§17.6 korak 8).
- **Od Paje:** najveći važeći redni broj po WAL segmentu; rotaciju za ručni flush kad su podaci još u aktivnoj tabeli.
- **Od Bokija:** brave (`maintenanceLock` → `engineLock`) i zamenu pogleda.
- **Daješ Bokiju:** učitavanje i validaciju manifesta, alokator ID-jeva, klasifikaciju fajlova za oporavak.
- **Daješ Paji:** buđenje pisaca koji čekaju backpressure posle objave flush-a.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Koji trajni objekat štiti upis u svakom od 13 koraka flush-a?
2. Zašto nereferencirana, potpuno ispravna SSTable ne pripada bazi?
3. Zašto je potreban `Sync` direktorijuma posle rename-a? Šta oporavak sme da vidi ako proces padne između?
4. Kako brisanje tombstone zapisa može da oživi obrisan podatak?
5. Šta sprečava compaction da obriše tabelu koju je upravo objavio flush?
6. Zašto compaction ne pomera `flushedThroughSequence`?
7. Šta se menja ako failpoint pomerimo sa `flush.after-sstable-finalize.before-manifest` na `flush.after-manifest-publish.before-wal-delete`?
8. Zašto `IO_ERROR` pre rename-a manifesta ostavlja mehanizam u radu, a posle rename-a vodi u `FAILED`?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Ti mu daješ ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj; tvrdnja da test prolazi bez izlaza komande ne važi. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7; ako ne umeš da ga ponoviš svojim rečima, zadatak nije gotov.
