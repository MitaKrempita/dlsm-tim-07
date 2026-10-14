# Dimi — SSTable i put čitanja

**Poseduješ:** `internal/sstable`, `internal/engine/read.go`, `internal/engine/scan.go`, komandu `inspect sstable`.
**Testovi:** `CP1-SST-001` do `CP1-SST-006`, `CP1-API-003`.
**Procena:** 39–43 sati uz agenta (zbir tabele ispod; to je procena, ne merenje).

Tvoj deo odgovara na pitanje „gde je najnovija verzija ovog ključa“ bez učitavanja svega u memoriju, i dokazuje brojačima da se indeks i Bloom filter zaista koriste.

## Šta da pročitaš (oko 3 sata)

Zajedničko za sve, pre zadatka 0: iz `docs/spec/Checkpoint_1.md` sve pre „Deo I“ (dve konvencije, „Preuzeta pravila interfejsa“, „Rečnik za početnike“, „Mapa identifikatora i verzija“, P0.1–P0.18) i §1–§3. Odbrana pita bilo koga o bilo čemu (§34).

Iz `docs/spec/Checkpoint_1.md`: §11 (`GET`), §12 (`SCAN`), §13 (brave: `GET` i `SCAN` drže read lock do kraja), §15 (zajednička pravila binarnog formata), §17 ceo (format SSTable), §18.1 (finalizovana nasuprot objavljenoj; postojeće odredište je greška), §18.2 i §21.4 (šta validacija pri pokretanju mora da obori, SST-006), §19.1 koraci 4–8 (builder i `Finalize`), u §24 tabelu granica brojača, §25 (`inspect sstable`: obavezan ispis, izlazni kodovi, bez popravke), §26 uvod (konvencija `after-A.before-B`, značenje „SSTable/output finalize“) i u §26.1–26.2 redove tvojih hook-ova, uključujući `IO_ERROR` mapiranja `sstable.*`, §29.4 scenariji SST-001 do SST-006, `CP1-API-003` i `CP1-API-005` u §29.1 (API-005 testira tvoj scan i tvoj hook), u §29.6 redove obe matrice `CP1-MDL-002` (`CRASH` i `IO_ERROR`) za tvoje hook-ove, §31.2 (šta `FORMAT.md` mora da sadrži), Dodatak A (tabela koju za svaki svoj crash hook umeš da popuniš).

Iz `docs/spec/Project_Info.md`: §5–§6 (model podataka i garancije), §10 (G1–G5, G12), §11 (AI i šta asistent pita na odbrani); pred odbranu i §21–§26.

## Kako tvoj deo radi

1. **SSTable je nepromenljiv fajl** sa zapisima sortiranim po ključu. U jednoj tabeli postoji najviše jedan zapis po ključu, a tombstone je zapis kao i svaki drugi.
2. **Oblasti fajla:** zaglavlje (magic, verzija formata, `tableId`; pokriva ga sopstveni CRC32C ili CRC footer-a, tačno u `FORMAT.md`) → blokovi podataka (svaki sa CRC32C) → retki indeks (CRC32C) → Bloom filter (`m`, `k`, verzija heša, bitovi; CRC32C) → footer. Footer je fiksne veličine, ima svoj CRC32C i sadrži offsete i dužine ostalih oblasti, `minKey`, `maxKey`, `minSequence`, `maxSequence` i `entryCount` (§17.2). Nijedna oblast nije van kontrolne sume: promenjen bit u indeksu ili filteru mora da obori pokretanje (SST-006 b, c). Reader kreće od footer-a; nepoznat magic ili verzija formata je otkaz. `tableId` iz fajla mora biti isti kao u imenu fajla i u stavci manifesta, a metapodaci iz footer-a i stvarna veličina fajla isti kao polja te stavke; svako neslaganje je oštećenje → `FAILED` (§18.2, SST-006 h).
3. **Retki indeks** ima jednu stavku po bloku: prvi ključ, offset, dužina. Binarna pretraga nalazi poslednju stavku čiji prvi ključ nije veći od traženog, pa se čita tačno taj jedan blok.
4. **Bloom filter** odgovara „sigurno nema“ ili „možda ima“. Lažno pozitivan odgovor je dozvoljen: pročitaš blok i ne nađeš ključ. Lažno negativan odgovor je gubitak podatka i greška ispravnosti. Zato u filter ulaze i tombstone ključevi.
5. **Finalizovana nije isto što i objavljena.** Fajl sa konačnim imenom `.sst` je samo kandidat dok ga manifest ne navede (Mitin deo).
6. **Isti ključ može biti u više tabela.** Pobeđuje zapis sa najvećim rednim brojem, a ne tabela sa većim ID-jem ni izvor koji je prvi pretražen.
7. **`GET`:** aktivna MemTable → nepromenljiva MemTable → svaka SSTable čiji opseg ključeva pokriva ključ (Bloom → indeks → jedan blok → provera CRC-a → pretraga u bloku). Ako je pobednik tombstone, odgovor je `NOT_FOUND`.
8. **`SCAN`:** jedan stabilan pogled: read lock `engineLock` od preuzimanja pogleda do kraja spajanja, i tokom `PAUSE` na `scan.after-snapshot.before-merge` (polazna vrednost tima po osnovi §13.1, `CLAUDE.md` §7; §5, §12.1 i §37 dozvoljavaju i kopiju snapshot-a ili brojanje referenci). Po jedan uređen iterator imaju aktivna i nepromenljiva MemTable i svaka objavljena SSTable čiji `[minKey,maxKey]` seče `[start,end)`; min-heap po ključu. Za najmanji ključ izvadiš sve verzije i izabereš najveći redni broj. Emituješ samo ako je `PUT` i pomeriš sve iteratore koji su učestvovali. Staješ na `limit` živih ključeva, na prazan heap ili kad je najmanji ključ u heap-u ≥ `end`; `end` se ne emituje. Odgovor je sve ili ništa: greška bilo kog iteratora (CRC, kratko čitanje) daje `500 STORAGE_IO` bez `items` (I7, PI §18.6). Iterator grešku vraća izričito, ne kao kraj podataka.
9. **Validacija pri pokretanju:** pre `READY` se svaka tabela iz manifesta pročita strimovanjem i proveri u celosti. Zato je oštećenje otkaz pri pokretanju, a ne iznenađenje pri prvom čitanju.
10. **Brojači su dokaz.** Testovi ne mere vreme nego razliku brojača: koliko blokova je pročitano, koliko puta je Bloom rekao „nema“.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički dogovor interfejsa i vežba na papiru P0.18 (ceo tim) | 3 | Potpis iteratora i `Get` nad tabelom je dogovoren sa Bokijem i Mitom. |
| 1 | SSTable format u `FORMAT.md`: zaglavlje, zapis, blok, indeks, Bloom, footer | 3 | Tabela bajtova i hex primer male tabele. |
| 2 | Builder: strimovanje uređenog ulaza, blokovi od 4096 B, indeks, Bloom, footer, samoprovera istom validacijom kao pri pokretanju (§17.6 korak 8) | 4 | Odbija neuređen ulaz i duplikat ključa; prazan ulaz ne pravi fajl. Vraća validirane metapodatke za stavku manifesta (`minKey`, `maxKey`, `minSequence`, `maxSequence`, `entryCount`, `sizeBytes`). Očekivani `n` prima unapred: flush daje broj zapisa nepromenljive MemTable, compaction zbir `entryCount` ulaza (§17.5; polazna vrednost u `CLAUDE.md` §11, potvrđuješ je sa Mitom). Validacija koristi sačuvani `m`; `m` veći od `max(64, 10·entryCount)` nije oštećenje. |
| 3 | `Finalize`: sync → provera odredišta → rename → sync `sst/`, sa tri hook-a | 2 | Mita ga zove iz flush-a i compaction-a. |
| 4 | Reader: otvaranje (footer → indeks i Bloom u memoriju), `Get`, brojači | 4 | Jedan blok po pretrazi; loš CRC daje grešku skladišta, ne „nema“. Po učitanom bloku `sstableDataBlocksRead` +1 i `sstableDataBytesRead` + fizička dužina celog uokvirenog bloka (§24); ostali brojači po `CLAUDE.md` §10 D5 i D16. |
| 5 | Iterator sa pozicioniranjem i strimovana validacija cele tabele | 3–4 | Scan ne kreće od bloka 0; validacija ne drži blokove u memoriji. |
| 6 | `GET` kroz sve izvore i `SCAN` k-way merge, hook `scan.after-snapshot.before-merge` | 4 | Tačne liste iz API-003. |
| 7 | `inspect sstable` | 1–2 | Po §25 ispisuje format i verziju, status kontrolne sume svake oblasti, offset i dužinu svakog bloka, stavke indeksa po ključu, svaki zapis po fizičkom redosledu (ključ, `sequence`, `PUT`/`DELETE`, dužina vrednosti; tombstone ≠ prazna vrednost) i Bloom metapodatke; za CMP-002 i probu filtera za svaki sačuvan ključ istim kodom kao reader (§17.5). Oštećenje, nedostajuća tabela ili nepodržana verzija → kod različit od 0; fajl ne menja i ništa ne čisti. Koriste ga SST-001, SST-003, SST-004, SST-006, API-002 i MDL-001 (Boki), CMP-001 i CMP-002 (Mita). |
| 8 | Priprema stanja za tvoje hook-ove u MDL-002 | 1 | Fićina kampanja ih poziva. |
| 9 | Scenariji SST-001 do 006 i API-003 | 9–11 | Svaki prolazi sa tri različita seed-a. |
| 10 | Čitanje specifikacije i priprema odbrane | 5 | Bez koda pred sobom odgovaraš na pitanja sa kraja ovog dokumenta i na osam pitanja iz §34; za tuđe delove pratiš jedan `PUT` od HTTP-a do `Sync` i jedan flush do brisanja WAL-a. |

Redosled: scenarije iz zadatka 9 ne piši na kraju. Svaki scenario počni čim postoje delovi koje dodiruje (harness; za tabele Mitin flush, za restart Bokijev oporavak), po `CLAUDE.md` §8.1: prvo test koji pada, pa kod (§28, §35).

## Tvoji testovi

| ID | Šta se radi | Šta mora da važi |
|---|---|---|
| SST-001 | 300 ključeva u jednoj tabeli, restart; `GET` prvog, srednjeg, poslednjeg, odsutnog unutar opsega i ključa van opsega | Tačni bajtovi; najviše dva bloka po pretrazi; ključ van opsega ne čita nijedan blok. |
| SST-002 | Jedna tabela sa najmanje `N=2000` sačuvanih ključeva (PUT, prazne vrednosti, tombstone); najmanje `M=10 000` odsutnih ključeva, generisanih bez Bloom koda, strogo unutar `[minKey,maxKey]` tabele | Direktna proba produkcionog Bloom reader-a nad fajlom (ne `GET`) kaže „možda“ za svaki sačuvan ključ, i za tombstone; svaki `GET` odsutnog vraća `404`; `bloomNegativeSkips + bloomPositiveProbes = M`; `bloomPositiveProbes ≤ 0,05·M`; `sstableDataBlocksRead ≤ 2 · bloomPositiveProbes`. |
| SST-003 | Tabela sa najmanje 10 000 ključeva i 100 blokova | Svaki `GET` čita jedan blok (najviše dva); pročitani bajtovi su veličine bloka, ne tabele. |
| SST-004 | Tabela sa najmanje 20 000 ključeva i 200 blokova; scan od ključa u poslednjih 10%, `limit=20` | Tačno 20 stavki; `rangeScanBlocksRead` nije veći od potrebnog raspona plus jedan blok. |
| SST-005 | Aktivna + nepromenljiva MemTable (flush pauziran na `sstable.after-write.before-sync`) + dve SSTable | U tri tačke (tokom pauze, posle flush-a, posle compaction-a) `GET` svakog imenovanog ključa i scan `[alpha,zzzz)`: tačno `[(alpha,A4),(delta,D3),(epsilon,E1),(zeta,Z4)]`, `beta` i `gamma` → `404`. Tokom pauze status: aktivna i nepromenljiva MemTable i ≥ 2 objavljene SSTable. |
| SST-006 | Osam nezavisnih oštećenja: blok, indeks, Bloom, footer, skraćen fajl, uklonjen fajl, neispravan manifest, manifest koji se ne slaže sa tabelom | Svaki slučaj: `FAILED`, bez delimičnog opsluživanja; odgovarajući inspektor vraća kod različit od 0. `lastFatalError.code` (polazna vrednost, `CLAUDE.md` §10 G13; mapiranje uzroka ide u `DESIGN.md`) je redom `DATA_BLOCK`, `INDEX`, `BLOOM`, `FOOTER`, `TRUNCATED_REGION`, `REFERENCED_FILE_MISSING`, `MANIFEST_INVALID`, `MANIFEST_TABLE_MISMATCH`. `TRUNCATED_REGION` je oblast van stvarne veličine fajla, kratko čitanje ili loš footer u fajlu kraćem od `sizeBytes` iz stavke manifesta (tada ne `FOOTER`; validator zato prima stavku). Tek tabela koja prođe validaciju poredi se sa stavkom (`tableId`, `minKey`, `maxKey`, granice seq, `entryCount`, `sizeBytes`). Izmena za (h) mora ostaviti manifest ispravnim po `CLAUDE.md` §10 E9 (npr. `file` = `sst-<tableId>.sst`, `1 ≤ minSequence ≤ maxSequence ≤ flushedThroughSequence`), inače otkaz nastaje pre poređenja. |
| API-003 | `a=A, alpha=A1, beta=B, delta=D1, epsilon=prazno, omega=O, zulu=Z`; `delta=D2`; `DELETE(beta)`; (a) `[alpha,omega)` `limit=100`, (b) isto sa `limit=2`, (c) `[a,alpha)` `limit=100`, (d) `[omega,zulu)` `limit=100` | (a) tačno `[(alpha,A1),(delta,D2),(epsilon,prazno)]`; (b) tačno prve dve (`beta` se ne broji u `limit`); (c) tačno `[(a,A)]`; (d) tačno `[(omega,O)]`. Svaka lista strogo uređena, bez duplikata, `count` jednak broju stavki, `observedPartitions` tačno `[{"partitionId":0,"epoch":0}]`. |

SST-005 i SST-006 radiš zajedno sa Mitom (flush, compaction, manifest).

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje | `IO_ERROR` |
|---|---|---|
| `sstable.after-write.before-sync` | Privremeni izlaz je strukturno upisan; `Sync` nije urađen. | Da |
| `sstable.after-sync.before-rename` | Kompletan i sinhronizovan izlaz još ima privremeno ime. | Da |
| `sstable.after-rename.before-directory-sync` | Konačno ime je zatraženo; trajnost direktorijuma nije uspostavljena. | Da |
| `scan.after-snapshot.before-merge` | Scan je preuzeo i zaštitio jedan pogled; nijedan zapis još nije pročitan. | — |

Za sva tri `sstable.*` hook-a `IO_ERROR` znači: pokušaj održavanja propada, stari WAL i manifest ostaju merodavni, mehanizam ostaje u radu (polazna vrednost, `CLAUDE.md` §11; red deliš sa Mitom i Bokijem).

## Na šta agent najčešće pogreši u tvom delu

Ceo spisak je u `CLAUDE.md` §10, grupe A i D. Najskuplje greške:

- „Retki“ indeks koji u memoriji drži sve ključeve, ili čitanje cele tabele sa `os.ReadFile`.
- Bloom aritmetika u `int64` (negativan ostatak) ili konstante `m` i `k` iz koda umesto iz metapodataka fajla.
- Tombstone izostavljen iz Bloom filtera ili iz SSTable.
- `NOT_FOUND` kad blok ne prođe CRC.
- Izbor pobednika po ID-ju tabele ili po redosledu izvora.
- Scan koji kreće od prvog bloka, ili koji u `limit` ubraja tombstone.
- Merge koji izvadi samo jednu verziju ključa pa isti ključ emituje dvaput.
- Dodavanje keša blokova. To je van obima i kvari brojače.

## Šta ti treba od drugih i šta daješ

- **Od Bokija:** MemTable iterator i pogled na izvore (aktivna, nepromenljiva, lista tabela).
- **Od Paje:** `fsio`.
- **Daješ Miti:** builder (prima `tableId` iz Mitinog alokatora i očekivani `n`, vraća validirane metapodatke iz kojih se puni stavka manifesta) i `Finalize` za flush i compaction, iterator za merge i `inspect sstable` sa Bloom probom za CMP-002.
- **Daješ Bokiju:** validaciju tabele za korak 4 oporavka i otvaranje reader-a za korak 14.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Koje tačno opažanje dokazuje da je korišćen retki indeks? A Bloom filter?
2. Zašto su lažno negativni rezultati Bloom filtera zabranjeni, a lažno pozitivni dozvoljeni?
3. Zašto tombstone mora da bude i u SSTable i u Bloom filteru?
4. Zašto se pobednik ne bira po ID-ju tabele?
5. U kojoj fazi skeniranja se primenjuje `limit`? Zašto je gornja granica isključena?
6. Šta `GET` vraća ako blok ne prođe proveru kontrolne sume, i zašto ne `NOT_FOUND`?
7. Zašto važeći `.sst` fajl koji manifest ne pominje ne pripada bazi?
8. Koji objekat štiti pogled pauziranog skeniranja i kada compaction sme da obriše njegove fajlove?
9. Pokaži na kodu i izlazu `inspect sstable`: proveru zaglavlja i footer-a, proveru CRC-a jednog bloka, binarnu pretragu retkog indeksa za izabrani ključ (stavka i offset) i lažno pozitivan Bloom rezultat koji pročita jedan blok i ipak vrati `NOT_FOUND` (§17, SST-003).

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Ti mu daješ ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj; tvrdnja da test prolazi bez izlaza komande ne važi. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7; ako ne umeš da ga ponoviš svojim rečima, zadatak nije gotov.
