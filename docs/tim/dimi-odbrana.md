# Dimi — priprema odbrane (zadatak 10)

Odgovori na pitanja iz `docs/tim/dimi.md` („Odbrana“), Dodatak A za tvoje hook-ove i mesta gde se na odbrani pravi varijacija. Linije su sa `main` posle PR #44; ako se kod pomeri, traži po imenu funkcije.

## Gde je šta u kodu

| Šta | Gde |
|---|---|
| `GET` kroz sve izvore (kandidat, najveći `sequence`) | `internal/engine/read.go`, `lookupView` |
| `SCAN` k-way merge i hook `scan.after-snapshot.before-merge` | `internal/engine/scan.go`, `scanView` (hook posle otvaranja svih iteratora) |
| Brava čitanja, prelaz u `FAILED` | `internal/engine/engine.go`, `Engine.Get`, `Engine.Scan`, `readFailed` |
| Tabela: opseg → Bloom → indeks → jedan blok | `internal/sstable/reader.go`, `Table.Get`, `readBlock` |
| Binarna pretraga retkog indeksa | `internal/sstable/block.go`, `blockFor` |
| Bloom (SHA-256, `h2 \| 1`, `uint64`, `k = 7`) | `internal/sstable/bloom.go`, `bloomHashes`, `add`, `mayContain` |
| Strimovana validacija (pokretanje, samoprovera, `inspect`) | `internal/sstable/walk.go` |
| Trajno objavljivanje fajla i tri hook-a | `internal/sstable/builder.go`, `Finalize`: `Sync` → `Close` → `RenameNoReplace` → `SyncDir` |
| Spoj sa mehanizmom (`openTable`, `tableIO`, validator) | `internal/engine/tableio.go`, `TableStore` |

## Pitanja iz `dimi.md`

**1. Koje opažanje dokazuje retki indeks, a koje Bloom filter?**
Indeks: razlika brojača po jednom `GET`-u je `sstableDataBlocksRead` = 1 (dozvoljeno najviše 2), a `sstableDataBytesRead` je veličina jednog bloka, ne cele tabele (SST-003, tabela od 100+ blokova). `inspect sstable` ispisuje stavke indeksa (prvi ključ, offset, dužina), pa se vidi koji blok je izabran.
Bloom: u SST-002 za M odsutnih ključeva važi `bloomNegativeSkips + bloomPositiveProbes = M`, `bloomPositiveProbes ≤ 0,05·M` i `sstableDataBlocksRead ≤ 2·bloomPositiveProbes`. Iz poslednjeg sledi da negativan odgovor ne čita nijedan blok. Ključ van `[minKey,maxKey]` ne dira ni Bloom ni brojače (`Table.Get`, prva provera).

**2. Zašto su lažno negativni zabranjeni, a lažno pozitivni dozvoljeni?**
Lažno pozitivan odgovor košta jedno čitanje bloka, posle kog `GET` ipak vrati „nema“; rezultat je tačan, samo sporiji. Lažno negativan odgovor preskače tabelu u kojoj ključ postoji, pa `GET` vrati `NOT_FOUND` ili stariju verziju. To je gubitak podatka (I3). Zato `mayContain` vraća „nema“ samo kad je neki od k bitova 0, a svaki `Add` u builder-u postavlja svih k bitova.

**3. Zašto tombstone mora biti i u SSTable i u Bloom filteru?**
Tombstone je prava verzija (I8). Da ga nema u tabeli, `GET` bi našao stariji `PUT` u starijoj tabeli i „oživeo“ obrisan ključ. Da ga ima u tabeli, a ne u filteru, Bloom bi rekao „nema“, tabela bi se preskočila i desilo bi se isto. Iz istog razloga compaction ne briše tombstone (§36).

**4. Zašto se pobednik ne bira po ID-ju tabele?**
`tableId` je redosled dodele ID-ja, ne redosled mutacija. Compaction dobija nov, veći ID, a sadrži starije zapise od tabele koju je flush objavio pre njega. Jedino merilo je `mutationSequence` (I3). U `lookupView` se svaki pogodak samo predlaže kao kandidat, a tabela se preskače tek kad njen `MaxSequence` dokaže da ne može imati veći broj (§11.1). Test `TestLookupViewNewestWins` namerno daje tabele u „pogrešnom“ redosledu.

**5. U kojoj fazi se primenjuje `limit` i zašto je gornja granica isključena?**
Posle spajanja: iz heap-a se izvade sve verzije najmanjeg ključa, izabere se najveći `sequence`, a u `limit` se broji samo emitovan `PUT` (`scanView`, brojač `emitted`). Tombstone se ne broji, pa `limit=2` u API-003 (b) daje `alpha` i `delta` iako je `beta` obrisan između njih. Granica `end` je isključena jer se poluotvoreni opsezi `[a,b)` i `[b,c)` nadovezuju bez preklapanja i bez rupe. Iteratori staju pre `end`, a `sstable.Table.Scan` ne čita blok čiji je prvi ključ ≥ `end`.

**6. Šta `GET` vraća kad blok ne prođe CRC i zašto ne `NOT_FOUND`?**
`readBlock` vraća `*CorruptionError` (`DATA_BLOCK`, ili `TRUNCATED_REGION` za kratko čitanje). `lookupView` ga prosleđuje, a `Engine.readFailed` prevodi mehanizam u `FAILED` i zahtevu daje `*StorageIOError`, tj. `500 STORAGE_IO`. Kasniji zahtevi dobijaju `503 NODE_NOT_READY`. `NOT_FOUND` bi tvrdio da ključa nema, a on je možda baš u oštećenom bloku: oštećenje nije odsustvo (I7). Test: `TestEngineReadCorruptionFails`.

**7. Zašto važeći `.sst` koji manifest ne pominje ne pripada bazi?**
Objavu radi samo manifest (I4). Fajl van manifesta je, na primer, izlaz flush-a koji je pao pre objave (njegove zapise i dalje štiti WAL) ili ulaz compaction-a koji je već zamenjen. Da se uzme u obzir, isti zapisi bi se brojali dvaput ili bi se vratio zastareo skup tabela. Oporavak ga briše i kad je savršeno ispravan (`CLAUDE.md` §10-G3), a `nextTableId` se računa i iz takvih imena, pa se ID nikad ne koristi ponovo.

**8. Šta štiti pogled pauziranog skeniranja i kada compaction sme da obriše njegove fajlove?**
`engineLock.RLock`: `Engine.Scan` ga uzme pre `e.view` i drži do kraja spajanja, uključujući `PAUSE` na `scan.after-snapshot.before-merge`. Compaction objavljuje pod write lock-om (`compact.go`: `LockEngine` → `PublishMaintenanceLocked`), pa čeka dok skeniranje ne pusti read lock. Tek posle zamene pogleda stare tabele se zatvaraju, a `removeInputs` briše ulaze pod write lock-om i samo ako ih aktuelni manifest više ne pominje. Dok neko skenira, zamena pogleda zato ne može da se desi.

**9. Demonstracija sa `inspect sstable`.**
`./dbctl inspect sstable <tableId>` daje JSON sa sledećim delovima:
- `checksums`: `OK`, `MISMATCH`, `INVALID` ili `NOT_CHECKED` po oblastima (zaglavlje, blokovi, indeks, Bloom, footer). Proveru prati `walk.go`: prvo footer, pa zaglavlje, indeks, Bloom, svaki blok i statistike footer-a.
- `blocks[]`: offset, dužina i kontrolna suma svakog bloka.
- `index[]`: prvi ključ, offset i dužina.
- `records[]`: ključ, `sequence`, vrsta, `tombstone` i `bloomMaybe`.

Za izabrani ključ `blockFor` binarnom pretragom nalazi poslednju stavku čiji je prvi ključ ≤ ključa; njen offset je blok koji `GET` čita. Lažno pozitivan Bloom vidi se u SST-002: ključ koji ne postoji poveća `bloomPositiveProbes` i `sstableDataBlocksRead` za 1, a odgovor je ipak `404`.

## Pitanja iz §34 koja diraju tvoj deo

- **„Zašto nereferencirana važeća SSTable ne pripada bazi?“** Vidi pitanje 7.
- **„Kako brisanje tombstone zapisa može oživeti podatke?“** Ako compaction izbaci tombstone, a starija verzija ostane u tabeli koja nije bila ulaz, `GET` posle compaction-a nađe stariji `PUT`. Zato tombstone ostaje u izlazu (`CLAUDE.md` §10-F1).
- **„Koje opažanje dokazuje upotrebu retkog indeksa ili Bloom filtera?“** Vidi pitanje 1.
- **„Šta sprečava compaction da obriše tabelu koju je objavio konkurentni flush?“** Pre objave compaction ponovo čita najnoviji manifest pod bravom i proverava da su svi njegovi ulazi još tu (`containsInputs`). U novi manifest prenosi sve tabele koje nisu bile ulaz, pa tabela koju je u međuvremenu objavio flush ostaje.

## Dodatak A za tvoje hook-ove (flush; za compaction važi isto, sa „ulazi ostaju referencirani“ umesto WAL-a)

| Pitanje | `sstable.after-write.before-sync` | `sstable.after-sync.before-rename` | `sstable.after-rename.before-directory-sync` |
|---|---|---|---|
| Potvrđene operacije | sve mutacije sa `200` pre flush-a; flush nije klijentska mutacija | isto | isto |
| Bajtovi možda na disku | `lsm/tmp/sst-<id>.sst.tmp`, upisan ali bez `Sync` | isti fajl, posle `Sync` | `lsm/sst/sst-<id>.sst` posle rename-a; posle pada ime sme biti vidljivo ili ne, jer `sst/` nije sinhronizovan |
| Merodavan manifest | stara generacija G sa istim tabelama | stara generacija G | stara generacija G |
| Šta se replay-uje | WAL zapisi sa `seq > flushedThroughSequence` iz manifesta G | isto | isto |
| Privremeni ili orphan | `tmp/sst-<id>.sst.tmp`: privremen, briše ga korak 6 oporavka | isto | `sst/sst-<id>.sst`, ako je vidljiv: orphan, nije u manifestu, briše ga korak 6 |
| Sme biti dvosmisleno | samo mutacije bez odgovora; ishod flush-a nije | isto | isto |
| Invarijanta | I4 (objavljuje samo manifest), I1 (WAL štiti zapise), I6, I9 | I4, I6, I9 | I4, I5, I6, I9; `nextTableId` preskače ID (`CLAUDE.md` §10-E3) |

`scan.after-snapshot.before-merge` (`CRASH`): potvrđene su sve mutacije sa `200`. Skeniranje ne piše ništa, pa su manifest i WAL nepromenjeni i oporavak je običan. Ništa nije dvosmisleno, jer čitanje ne pravi mutaciju. Invarijante: I6 i I9.

## Varijacije na odbrani (gde se menja)

- **Drugi parametar scenarija**, bez izmene koda: `./dbctl test checkpoint-1 --case CP1-SST-006 --seed 7 --param CP1-SST-006.block-offset=40`. Parametri su u `test/scenarios/sst_cases.go` (vrh fajla):
  - SST-006 (mesto oštećenja): `block-offset`, `flip-mask`, `truncate-bytes`.
  - SST-001 i SST-003 (opseg i ključevi): `table-keys`, `key-prefix`, `probe-indexes`, `absent-suffix`.
  - SST-004 (skeniranje): `tail-percent`, `scan-limit`.
  - SST-002 (Bloom): `stored-keys`, `absent-keys`, `tombstone-percent`.
- **Drugi failpoint u SST-005:** pravilo `pause-flush` u `sst_cases.go`, ime `sstable.after-write.before-sync`, može da se zameni sa `sstable.after-sync.before-rename`. Oracle ostaje isti, jer je nepromenljiva MemTable i dalje u pogledu.
- **Druga kategorija oštećenja:** kategorije su u `internal/sstable/format.go` (`Category*`), a redosled provera u `FORMAT.md` („Redosled provera pri otvaranju i klasifikacija“).
