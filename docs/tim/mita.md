# Mita — manifest, flush, compaction

**Poseduješ:** `internal/manifest`, `internal/engine/flush.go`, `internal/engine/compact.go`, ugovore ručnog flush-a i compaction-a (§23), komandu `inspect manifest`.
**Testovi:** `CP1-FLS-001` do `CP1-FLS-006`, `CP1-CMP-001` do `CP1-CMP-005`.
**Procena:** 41–45 sati uz agenta (zbir tabele ispod; to je procena, ne merenje).

Tvoj deo odlučuje šta zvanično pripada bazi. Imaš najviše testova, ali sedam od jedanaest ima isti oblik: sruši proces na imenovanoj granici, pokreni ponovo, proveri koji manifest važi i da se logički sadržaj nije promenio.

## Šta da pročitaš (oko 80 minuta)

Iz `docs/spec/Checkpoint_1.md`: P0.11–P0.13 (manifest, flush i compaction, trajnost/integritet/atomskost), §18 ceo (manifest), §19 ceo (flush), §20 ceo (compaction), §23 (ugovori ručnog flush-a i compaction-a), u §26.1 tabelu `IO_ERROR` mapiranja, §29.3 scenariji FLS-001 do FLS-006, §29.5 ceo, Dodatak A.2 i A.3.

## Kako tvoj deo radi

1. **Manifest je zvanična lista.** `MANIFEST.json` je ceo opis objavljenog skupa: `formatVersion`, `generation`, `nextTableId`, `flushedThroughSequence`, `sstables[]` (svaka sa `tableId`, `file`, `minKey`, `maxKey`, `minSequence`, `maxSequence`, `entryCount`, `sizeBytes`). Nije dnevnik promena.
2. **Tri pojma koja se ne smeju pomešati:** finalizovana SSTable (trajna, ali još ne pripada bazi) → trajno objavljen manifest (oporavak mu veruje) → pogled u memoriji (pokrenuti proces ga koristi).
3. **Atomska zamena u pet koraka:** ceo novi manifest u privremeni fajl → `Sync` → rename preko `MANIFEST.json` → `Sync` direktorijuma `lsm/` → tek tada zamena pogleda u memoriji i brisanje zastarelog. Rename menja samo ime; bez prvog `Sync` sadržaj nije trajan, bez drugog nije trajno ime.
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

7. **Ponovna validacija pre objave.** Pre objave compaction učitava najnoviji manifest i proverava da su izabrani ulazi još tu. U našoj osnovi (održavanje je serijalizovano jednom bravom) provera uvek uspeva, ali mora da postoji u kodu.
8. **Čišćenje je uvek poslednje i sme da se ponovi.** Brisanje WAL segmenta, ulaznih tabela ili orphan fajlova nikad ne prethodi trajnoj objavi.
9. **Alokator ID-jeva tabela** pri pokretanju uzima veće od `manifest.nextTableId` i (1 + najveći ID nađen u `sst/` ili `tmp/`), pre nego što se bilo šta obriše. Preskočeni ID-jevi su bezopasni.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički dogovor interfejsa i vežba na papiru P0.18 (ceo tim) | 3 | Dogovoren pogled na izvore sa Bokijem i builder sa Dimijem. |
| 1 | `internal/manifest`: struktura, validacija (§18.2), atomska zamena sa dva hook-a | 4 | Svaka greška validacije ima stabilnu kategoriju; `IO_ERROR` na oba hook-a radi. |
| 2 | Alokator `tableId` i klasifikacija fajlova u `sst/` i `tmp/` (referenciran, privremen, orphan) | 2–3 | Boki ih koristi u koracima 5 i 6 oporavka. |
| 3 | Flush u 13 koraka, flush radnik, ručni flush (§23.1) | 5 | Odgovor ima tačna polja; `NO_OP` ne menja generaciju. |
| 4 | Brisanje pokrivenih WAL segmenata | 1–2 | Briše se samo segment čiji je najveći važeći redni broj ≤ `H`. |
| 5 | Compaction u 10 koraka, automatski okidač na četiri tabele, ručni poziv (§23.2) | 5 | Manje od dve tabele daje `NO_OP` sa `outputTableId: null`. |
| 6 | Polja `maintenance` u statusu, četiri brojača, rezultati `Flush` i `Compact` sa poljima iz §23 (HTTP omotač pravi Fića) | 2 | Faze i brojači po §24; rok zahteva se poštuje. |
| 7 | `inspect manifest` | 1 | Neispravan manifest daje kod različit od 0. |
| 8 | Pet hook-ova `flush.*` i `compaction.*` + priprema stanja za tvoje hook-ove u MDL-002 | 3 | Svi u katalogu. |
| 9 | Scenariji FLS-001 do 006 i CMP-001 do 005 | 10–12 | Svaki prolazi sa tri različita seed-a. |
| 10 | Čitanje specifikacije i priprema odbrane | 5 | Umeš da odgovoriš na pitanja sa kraja dokumenta bez koda pred sobom. |

Manifest i alokator (zadaci 1 i 2) ne zavise ni od koga i možeš da ih završiš u drugoj nedelji. Flush čeka Pajin WAL i Dimijev builder.

## Tvoji testovi

| ID | Šta se radi | Šta mora da važi |
|---|---|---|
| FLS-001 | Ručni flush, još jedan bez novih mutacija, restart | Prvi: `PUBLISHED`, `targetSequence = T`, `flushedThroughSequence ≥ T`. Drugi: `NO_OP`, ista generacija. Posle restarta čitanja idu iz SSTable (brojač blokova raste). |
| FLS-002 | `CRASH` na `sstable.after-write.before-sync` i na `sstable.after-sync.before-rename` | Manifest ostaje `M`; privremeni fajl se briše i brojač raste; WAL vraća sve potvrđeno. |
| FLS-003 | `CRASH` na `flush.after-sstable-finalize.before-manifest` | Konačna tabela je orphan i briše se; `H` se ne pomera zbog nje; WAL ostaje. |
| FLS-004 | `CRASH` na `flush.after-manifest-publish.before-wal-delete` | Važi novi manifest; pokriveni WAL zapisi se ne primenjuju ponovo; nema duplikata u skeniranju; zastareli WAL se čisti. |
| FLS-005 | `IO_ERROR` na `manifest.after-temp-sync.before-rename` | Poziv vraća `STORAGE_IO`; manifest ostaje `M`; ništa nije obrisano; ponovni pokušaj daje `PUBLISHED`. |
| FLS-006 | `CRASH` i `IO_ERROR` na `manifest.after-rename.before-directory-sync` | Posle restarta važi ceo stari ili ceo novi manifest i oba daju isti logički sadržaj; ništa nije obrisano pre sync-a; `IO_ERROR` vodi u `FAILED`. |
| CMP-001 | Tri preklopljene tabele, compaction, restart | `GET` i `SCAN` isti pre, posle i posle restarta; odgovor navodi sve ulaze i jedan izlaz; `H` isti. |
| CMP-002 | Tabela sa `DELETE(alpha)`, `DELETE(ghost)`, `PUT(beta,B2)` preko starije | Oba tombstone-a ostaju u izlazu i u Bloom filteru; `entryCount` je 3. |
| CMP-003 | `CRASH` na `compaction.after-output-finalize.before-manifest` | Manifest ostaje `M`; ulazi netaknuti; izlaz se briše kao orphan; brojač objava ne raste. |
| CMP-004 | `CRASH` na `compaction.after-manifest-publish.before-input-delete` | Važi novi manifest; stari ulazi su orphan i brišu se; nikad se ne vraćaju listanjem direktorijuma. |
| CMP-005 | `PAUSE` na `compaction.after-selection.before-output`, pa ručni flush | Na kraju manifest sadrži i izlaz compaction-a i flush tabelu; ništa izgubljeno; bez deadlock-a. |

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

- **Od Dimija:** builder, `Finalize`, iterator za merge.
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
