# Dimi — SSTable i put čitanja

**Poseduješ:** `internal/sstable`, `internal/engine/read.go`, `internal/engine/scan.go`, komandu `inspect sstable`.
**Testovi:** `CP1-SST-001` do `CP1-SST-006`, `CP1-API-003`.
**Procena:** 39–43 sati uz agenta (zbir tabele ispod; to je procena, ne merenje).

Tvoj deo odgovara na pitanje „gde je najnovija verzija ovog ključa“ bez učitavanja svega u memoriju, i dokazuje brojačima da se indeks i Bloom filter zaista koriste.

## Šta da pročitaš (oko 80 minuta)

Iz `docs/spec/Checkpoint_1.md`: P0.7–P0.10 (SSTable, retki indeks, Bloom, tombstone), §11 (`GET`), §12 (`SCAN`), §17 ceo (format SSTable), u §24 tabelu granica brojača, §29.4 scenariji SST-001 do SST-006, `CP1-API-003` u §29.1.

## Kako tvoj deo radi

1. **SSTable je nepromenljiv fajl** sa zapisima sortiranim po ključu. U jednoj tabeli postoji najviše jedan zapis po ključu, a tombstone je zapis kao i svaki drugi.
2. **Oblasti fajla:** zaglavlje → blokovi podataka (svaki sa kontrolnom sumom) → retki indeks → Bloom filter → footer. Footer je fiksne veličine, ima svoju kontrolnu sumu i sadrži offsete i dužine ostalih oblasti, najmanji i najveći ključ, najmanji i najveći redni broj i broj zapisa. Reader kreće od footer-a.
3. **Retki indeks** ima jednu stavku po bloku: prvi ključ, offset, dužina. Binarna pretraga nalazi poslednju stavku čiji prvi ključ nije veći od traženog, pa se čita tačno taj jedan blok.
4. **Bloom filter** odgovara „sigurno nema“ ili „možda ima“. Lažno pozitivan odgovor je dozvoljen: pročitaš blok i ne nađeš ključ. Lažno negativan odgovor je gubitak podatka i greška ispravnosti. Zato u filter ulaze i tombstone ključevi.
5. **Finalizovana nije isto što i objavljena.** Fajl sa konačnim imenom `.sst` je samo kandidat dok ga manifest ne navede (Mitin deo).
6. **Isti ključ može biti u više tabela.** Pobeđuje zapis sa najvećim rednim brojem, a ne tabela sa većim ID-jem ni izvor koji je prvi pretražen.
7. **`GET`:** aktivna MemTable → nepromenljiva MemTable → svaka SSTable čiji opseg ključeva pokriva ključ (Bloom → indeks → jedan blok → provera CRC-a → pretraga u bloku). Ako je pobednik tombstone, odgovor je `NOT_FOUND`.
8. **`SCAN`:** jedan stabilan pogled na sve izvore, po jedan uređen iterator za svaki, min-heap po ključu. Za najmanji ključ izvadiš sve verzije, izabereš najveći redni broj, emituješ samo ako je `PUT`, pomeriš sve iteratore koji su učestvovali. `limit` broji samo žive ključeve.
9. **Validacija pri pokretanju:** pre `READY` se svaka tabela iz manifesta pročita strimovanjem i proveri u celosti. Zato je oštećenje otkaz pri pokretanju, a ne iznenađenje pri prvom čitanju.
10. **Brojači su dokaz.** Testovi ne mere vreme nego razliku brojača: koliko blokova je pročitano, koliko puta je Bloom rekao „nema“.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički dogovor interfejsa i vežba na papiru P0.18 (ceo tim) | 3 | Potpis iteratora i `Get` nad tabelom je dogovoren sa Bokijem i Mitom. |
| 1 | SSTable format u `FORMAT.md`: zaglavlje, zapis, blok, indeks, Bloom, footer | 3 | Tabela bajtova i hex primer male tabele. |
| 2 | Builder: strimovanje uređenog ulaza, blokovi od 4096 B, indeks, Bloom, footer, samoprovera reader-om | 4 | Odbija neuređen ulaz i duplikat ključa; prazan ulaz ne pravi fajl. |
| 3 | `Finalize`: sync → provera odredišta → rename → sync `sst/`, sa tri hook-a | 2 | Mita ga zove iz flush-a i compaction-a. |
| 4 | Reader: otvaranje (footer → indeks i Bloom u memoriju), `Get`, brojači | 4 | Jedan blok po pretrazi; loš CRC daje grešku skladišta, ne „nema“. |
| 5 | Iterator sa pozicioniranjem i strimovana validacija cele tabele | 3–4 | Scan ne kreće od bloka 0; validacija ne drži blokove u memoriji. |
| 6 | `GET` kroz sve izvore i `SCAN` k-way merge, hook `scan.after-snapshot.before-merge` | 4 | Tačne liste iz API-003. |
| 7 | `inspect sstable` | 1–2 | Prikazuje offsete blokova, stavke indeksa, razliku tombstone/prazna vrednost. |
| 8 | Priprema stanja za tvoje hook-ove u MDL-002 | 1 | Fićina kampanja ih poziva. |
| 9 | Scenariji SST-001 do 006 i API-003 | 9–11 | Svaki prolazi sa tri različita seed-a. |
| 10 | Čitanje specifikacije i priprema odbrane | 5 | Umeš da odgovoriš na pitanja sa kraja dokumenta bez koda pred sobom. |

## Tvoji testovi

| ID | Šta se radi | Šta mora da važi |
|---|---|---|
| SST-001 | 300 ključeva u jednoj tabeli, restart; `GET` prvog, srednjeg, poslednjeg, odsutnog unutar opsega i ključa van opsega | Tačni bajtovi; najviše dva bloka po pretrazi; ključ van opsega ne čita nijedan blok. |
| SST-002 | Najmanje 2000 sačuvanih ključeva (uključujući prazne vrednosti i tombstone), najmanje 10 000 odsutnih | Nijedan lažno negativan; `bloomNegativeSkips + bloomPositiveProbes = M`; pozitivnih najviše 5%; `sstableDataBlocksRead ≤ 2 · bloomPositiveProbes`. |
| SST-003 | Tabela sa najmanje 10 000 ključeva i 100 blokova | Svaki `GET` čita jedan blok (najviše dva); pročitani bajtovi su veličine bloka, ne tabele. |
| SST-004 | Tabela sa najmanje 20 000 ključeva i 200 blokova; scan od ključa u poslednjih 10%, `limit=20` | Tačno 20 stavki; `rangeScanBlocksRead` nije veći od potrebnog raspona plus jedan blok. |
| SST-005 | Aktivna + nepromenljiva MemTable (flush pauziran) + dve SSTable | Isti rezultat u tri tačke: tokom pauze, posle flush-a, posle compaction-a: `[(alpha,A4),(delta,D3),(epsilon,E1),(zeta,Z4)]`. |
| SST-006 | Osam nezavisnih oštećenja: blok, indeks, Bloom, footer, skraćen fajl, uklonjen fajl, neispravan manifest, manifest koji se ne slaže sa tabelom | Svaki slučaj: `FAILED`, bez delimičnog opsluživanja; odgovarajući inspektor vraća kod različit od 0. |
| API-003 | Sedam ključeva, jedno prepisivanje, jedno brisanje; četiri skeniranja | `[alpha,omega)` daje tačno `alpha=A1, delta=D2, epsilon=prazno`; `limit=2` daje prve dve; `omega` nije u prvom opsegu. |

SST-005 i SST-006 radiš zajedno sa Mitom (flush, compaction, manifest).

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje | `IO_ERROR` |
|---|---|---|
| `sstable.after-write.before-sync` | Privremeni izlaz je strukturno upisan; `Sync` nije urađen. | Da |
| `sstable.after-sync.before-rename` | Kompletan i sinhronizovan izlaz još ima privremeno ime. | Da |
| `sstable.after-rename.before-directory-sync` | Konačno ime je zatraženo; trajnost direktorijuma nije uspostavljena. | Da |
| `scan.after-snapshot.before-merge` | Scan je preuzeo i zaštitio jedan pogled; nijedan zapis još nije pročitan. | — |

Za sva tri `sstable.*` hook-a `IO_ERROR` znači: pokušaj održavanja propada, stari WAL i manifest ostaju merodavni, mehanizam ostaje u radu.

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
- **Daješ Miti:** builder i `Finalize` za flush i compaction, iterator za merge.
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

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Ti mu daješ ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj; tvrdnja da test prolazi bez izlaza komande ne važi. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7; ako ne umeš da ga ponoviš svojim rečima, zadatak nije gotov.
