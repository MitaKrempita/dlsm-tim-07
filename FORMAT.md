# FORMAT

Tačan format fajlova koje dlsm trajno čuva (PI §24.1). Sadržaj: §31.2. „§N“ upućuje na `docs/spec/Checkpoint_1.md`, „PI §N“ na `docs/spec/Project_Info.md`.

## Verzije formata

Svaki format iz ovog fajla nosi eksplicitnu verziju (§15). Writer piše samo podržanu verziju, a reader odbija svaku drugu: oporavak prelazi u `FAILED` (§21.4), a `inspect` završava sa izlazom različitim od 0 (§25). Verzija 1 nema migraciju, a nepodržana verzija se ne tumači po pretpostavci. Nova verzija nastaje samo procedurom `CLAUDE.md` §8.3 (nov odeljak ovde, sa pravilom kompatibilnosti ili migracije, i koder, dekoder i inspektor u istom commit-u); postojeća verzija se ne menja.

| Fajl | Polje | Podržano |
|---|---|---|
| WAL segment | u16 na offsetu 8 zaglavlja | 1 |
| WAL zapis | u16 na offsetu 8 okvira | 1 (standalone), 2 (mehanizam replike, CP2; „Identitet operacije u CP1 WAL zapisu“) |
| `MANIFEST.json` | `formatVersion` | 1 |
| `node.json` | `formatVersion` | 1 |
| SSTable | u16 na offsetu 8 zaglavlja i u16 na offsetu 0 footer-a | 1 (standalone), 2 (mehanizam replike, CP2; „Identitet operacije u SSTable zapisu“) |
| SSTable Bloom heš | u16 `hashId` na offsetu 0 Bloom oblasti | 1 (`SHA256-BE64-ODD`) |

## WAL

Vlasnik: Paja. Kod: `internal/wal` (`format.go`, `frame.go`, `scan.go`).

Format: preporučeni raspored iz specifikacije §16.3.1, bez odstupanja. Svi celi brojevi su big-endian.
Kontrolna suma je CRC32C (Castagnoli, polinom 0x82F63B78); provera: `"123456789"` → `0xE3069283`.

### Ime fajla

`lsm/wal/wal-<walSegmentId>.log`, ID kao tačno 20 decimalnih cifara dopunjenih nulama, opseg 1..2^63−1.

Privremeno ime pri stvaranju (polazna vrednost, Paja): `lsm/tmp/wal-<walSegmentId>.log.tmp`, isti 20-cifreni ID. Alokator WAL ID-jeva čita ID iz oba oblika imena, pre čišćenja (§16.1): `wal.NextSegmentID(wal/, tmp/)` vraća `max(1, 1 + najveći ID)`, broji oba oblika u oba direktorijuma (veći početak je uvek bezbedan, praznine su dozvoljene), a ID `2^63−1` na disku je `ErrSegmentIDExhausted`, nikad ponovna upotreba. Nov segment pravi `wal.CreateSegment` redom zaglavlje u `tmp/` → sync fajla → rename bez zamene u `wal/` (postojeće odredište je greška) → sync `wal/`; tek tada segment prima zapise. Oporavak ovaj fajl klasifikuje kao privremen i briše ga (§21.1, koraci 5–6).

### Zaglavlje segmenta (24 B)

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 8 | magic `LSMWAL01` (ASCII) | tačno poklapanje |
| 8 | 2 | verzija formata fajla (u16) = 1 | druga vrednost → CORRUPT |
| 10 | 2 | rezervisano (u16) = 0 | različito od 0 → CORRUPT |
| 12 | 8 | walSegmentId (u64) | mora odgovarati imenu fajla |
| 20 | 4 | CRC32C bajtova 0..19 | proverava se prvo |

Segment kraći od 24 B u `wal/` je CORRUPT, ne nepotpun završetak: segment ulazi u `wal/` tek posle sync-a celog zaglavlja i rename-a (§16.1).

Kategorije oštećenja zaglavlja (§27): CRC → `CHECKSUM`; segment kraći od 24 B, magic, verzija, rezervisano i ID različit od imena fajla → `WAL_FRAME`. CRC se proverava prvo, a CRC32C otkriva svaku izmenu jednog bajta, pa jedan promenjen bajt u 0..23 uvek daje `CHECKSUM` (WAL-003, podslučaj d); `WAL_FRAME` nastaje samo za segment kraći od 24 B ili za zaglavlje sa ispravnim CRC-om i pogrešnim poljem (npr. ID različit od imena fajla, verzija 2).

Primer, walSegmentId = 1:

```text
4c534d57414c3031 0001 0000 0000000000000001 e85678a9
magic            ver  rez. walSegmentId     CRC32C(bajtovi 0..19)
```

### Okvir zapisa (31..262302 B)

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 4 | totalFrameLength (u32) = 30 + k + v | 31..262302 |
| 4 | 4 | totalFrameLength XOR 0xFFFFFFFF | mora se slagati |
| 8 | 2 | verzija zapisa (u16) = 1 | druga vrednost → CORRUPT |
| 10 | 1 | vrsta: 1 = PUT, 2 = DELETE | druga vrednost → CORRUPT |
| 11 | 1 | rezervisano = 0 | različito od 0 → CORRUPT |
| 12 | 8 | mutationSequence (u64) | 1..2^63−1, strogo rastući u segmentu |
| 20 | 2 | k (u16) | 1..128 |
| 22 | 4 | v (u32) | 0..262144; DELETE tačno 0 |
| 26 | k | ključ | `[A-Za-z0-9._~-]` |
| 26+k | v | vrednost | prazan PUT ima v = 0 |
| 26+k+v | 4 | CRC32C bajtova 8..25+k+v | neslaganje → CORRUPT |

TEAM CHOICE: CRC ne pokriva prefiks dužine (bajtove 0..7); prefiks štiti komplement.

Tombstone i prazna vrednost razlikuju se samo po polju vrsta: `DELETE` (2, v = 0) i `PUT` (1, v = 0).

Primer, `PUT a = "1"`, mutationSequence = 1 (32 B):

```text
00000020 ffffffdf | 0001 01  00   0000000000000001 0001 00000001 | 61 | 31 | 625d07cf
dužina   kompl.   | ver  PUT rez. sequence = 1     k=1  v=1      | a  | 1  | CRC32C(bajtovi 8..27)
```

Oba primera su zakucana testovima (`TestHeaderExample`, `TestFrameExample`) i provereni nezavisnom implementacijom CRC32C.

### Redosled provera pri čitanju i klasifikacija

| Korak | Provera | Ishod ako ne prođe | Kategorija |
|---|---|---|---|
| 1 | preostalo 0 B | kraj, segment VALID | — |
| 2 | preostalo < 8 B | TORN_TAIL na početku okvira | — |
| 3 | komplement dužine | CORRUPT (i u poslednjem okviru) | `WAL_LENGTH_GUARD` |
| 4 | dužina u 31..262302 | CORRUPT | `WAL_LENGTH_GUARD` |
| 5 | dužina > preostalo | TORN_TAIL na početku okvira | — |
| 6 | opseg k i v, unutrašnje dužine, verzija, vrsta, rezervisano, DELETE sa v ≠ 0, opseg sequence, ključ | CORRUPT | `WAL_FRAME` |
| 7 | CRC32C | CORRUPT (i neposredno pre EOF-a) | `CHECKSUM` |
| 8 | sequence > prethodni u segmentu | CORRUPT | `WAL_SEQUENCE_ORDER` |

Samo koraci 2 i 5 dozvoljavaju odsecanje, i to tačno do početka nepotpunog okvira. Memorija za okvir se dodeljuje tek posle koraka 4.

Redosled između segmenata proverava oporavak. Segmenti se čitaju rastuće po `walSegmentId`; prvi `mutationSequence` svakog nepraznog segmenta mora biti veći od najvećeg `mutationSequence` svih ranijih segmenata, ne samo neposredno prethodnog. Prazan segment (`Records == 0`, `FirstSequence = LastSequence = 0`) ne pomera tu granicu. Kršenje je CORRUPT tog segmenta na offsetu 24 (prvi okvir), uz njegov ID i kategoriju `WAL_SEQUENCE_ORDER`.

Kategorija mora biti stabilna i mašinski čitljiva (§27, WAL-003): CORRUPT je nosi uz offset, `inspect wal` je ispisuje, a oporavak je prenosi u `lastFatalError` i log. U kodu (`internal/wal`): konstante `CategoryWALFrame`, `CategoryWALLengthGuard`, `CategoryChecksum`, `CategoryWALSequenceOrder` (iste vrednosti kao u `internal/engine/errors.go`); svaka provera sama imenuje svoju kategoriju, pa izmena teksta razloga ne menja kategoriju. `ScanResult` nosi `Category` i `Reason` za CORRUPT, a `*CorruptionError` nosi `WalSegmentID`, `Offset`, `Reason` i metodu `Category()`, koju mehanizam nalazi preko `errors.As`. Oporavak za proveru redosleda između segmenata pravi grešku sa `wal.NewCorruption(walSegmentId, 24, wal.CategoryWALSequenceOrder, razlog)`. Tekst greške imenuje segment po ID-ju, nikad po putanji. `WAL_FRAME`, `WAL_LENGTH_GUARD` i `CHECKSUM` su imena iz WAL-003; `WAL_SEQUENCE_ORDER` (WAL-007) je ime tima, polazna vrednost do saglasnosti Bokija, Paje, Dimija i Mite (`CLAUDE.md` §10-G13).

**Verzije** (vidi „Verzije formata“). Writer piše verziju fajla 1 i verziju zapisa 1; druga vrednost je CORRUPT (razlog `unsupported segment format version` ili `unsupported record version`), a okvir se ne preskače. Verzija fajla se proverava tek posle CRC-a zaglavlja. Granice 31..262302 i `totalFrameLength = 30 + k + v` važe za verziju zapisa 1, a čitač ih proverava pre verzije (korak 4, pa unutrašnje dužine u koraku 6). Nova polja ulaze samo kroz novu verziju zapisa ili fajla; verzija 1 se ne menja. Identitet replikacije je verzija zapisa 2, samo u mehanizmu replike („Identitet operacije u CP1 WAL zapisu“).

## SSTable

Vlasnik: Dimi. Kod: `internal/sstable` (`format.go`, `block.go`, `bloom.go`, `builder.go`, `reader.go`, `walk.go`). Svi celi brojevi su big-endian, kontrolna suma je CRC32C kao kod WAL-a. Raspored je **TEAM CHOICE** unutar §17 (footer fiksne veličine, blokovi oko 4096 B, `k = 7` i SHA-256 iz preporučene osnove; `DESIGN.md`, „Odluke tima“).

### Ime fajla

`lsm/sst/sst-<tableId>.sst`, ID kao tačno 20 decimalnih cifara, opseg 1..2^63−1. Privremeno ime pri izgradnji: `lsm/tmp/sst-<tableId>.sst.tmp` (CLAUDE.md §6). Alokator `tableId` (Mita, `manifest.Classify`) čita ID iz oba oblika pre čišćenja. Konačno ime nastaje samo `fsio.RenameNoReplace`: postojeće odredište je greška, objavljena tabela se nikad ne prepisuje (I5).

### Oblasti fajla

```text
offset 0        zaglavlje (24 B)
offset 24       blokovi podataka, jedan za drugim (dataLength B)
                retki indeks (indexLength B)
                Bloom filter (bloomLength B)
size − 360      footer (360 B)
```

Oblasti su susedne i bez praznina: `24 + dataLength + indexLength + bloomLength + 360 = veličina fajla`. Reader kreće od footer-a (poslednjih 360 B), pa zaglavlja, indeksa, filtera i tek onda blokova. Svaka oblast ima sopstvenu CRC32C; nijedan bajt osim dopune ključeva u footer-u nije nepokriven.

### Zaglavlje (24 B)

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 8 | magic `LSMSST01` (ASCII) | tačno poklapanje |
| 8 | 2 | verzija formata (u16) = 1 | druga vrednost → `HEADER` |
| 10 | 2 | rezervisano (u16) = 0 | različito od 0 → `HEADER` |
| 12 | 8 | tableId (u64) | jednak `tableId` iz footer-a |
| 20 | 4 | CRC32C bajtova 0..19 | proverava se prvo |

### Zapis u bloku (16 + k + v B)

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 1 | vrsta: 1 = PUT, 2 = DELETE | druga vrednost → `DATA_BLOCK` |
| 1 | 1 | rezervisano = 0 | različito od 0 → `DATA_BLOCK` |
| 2 | 2 | k (u16) | 1..128 |
| 4 | 4 | v (u32) | 0..262144; DELETE tačno 0 |
| 8 | 8 | mutationSequence (u64) | 1..2^63−1 |
| 16 | k | ključ | `[A-Za-z0-9._~-]`, strogo veći od prethodnog ključa tabele |
| 16+k | v | vrednost | prazan PUT ima v = 0 |

Tombstone i prazna vrednost razlikuju se samo po polju vrsta (CLAUDE.md §10-B15). Zapis se ne deli preko blokova.

### Blok podataka (12 + L B)

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 4 | L = dužina sadržaja (u32) | tačno `dužina bloka − 12` iz indeksa |
| 4 | 4 | broj zapisa (u32) | ≥ 1; sadržaj mora sadržati tačno toliko zapisa bez ostatka |
| 8 | L | kodirani zapisi, uređeni po ključu | prvi ključ jednak ključu stavke indeksa |
| 8+L | 4 | CRC32C bajtova 0..7+L | proverava se pre dekodiranja zapisa |

Pakovanje (§17.3, osnova): `DATA_BLOCK_TARGET_BYTES = 4096` za `L`. Pre dodavanja zapisa, ako blok nije prazan i novi zapis bi podigao `L` iznad 4096, blok se zatvara i zapis ide u sledeći. Jedan zapis veći od 4096 B čini sopstveni blok, pa je najveći blok 12 + 16 + 128 + 262144 = 262300 B, a najmanji 12 + 17 = 29 B. Fizička dužina bloka (12 + L) je vrednost koju brojač `sstableDataBytesRead` sabira po učitanom bloku (§24).

### Retki indeks

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 4 | broj stavki (u32) | jednak `blockCount` iz footer-a, ≥ 1 |
| 4 | … | stavke, po jedna po bloku, redom blokova | |
| kraj − 4 | 4 | CRC32C svih prethodnih bajtova oblasti | proverava se pre dekodiranja stavki |

Stavka: `k (u16, 1..128) | prvi ključ bloka (k B) | offset bloka u fajlu (u64) | dužina bloka (u32)`. Ključevi stavki su strogo rastući; offset prve stavke je 24, offset svake sledeće jednak je `offset + dužina` prethodne, a kraj poslednje jednak je `24 + dataLength`; dužina je 29..262300. `GET` binarnom pretragom bira poslednju stavku čiji ključ nije veći od traženog i čita tačno taj jedan blok; ključ manji od prve stavke ne postoji u tabeli (odbačen je već po `minKey`). `SCAN` se pozicionira na isti blok za `start` i čita blokove redom dok prvi ključ sledećeg bloka nije ≥ `end`.

### Bloom filter

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 2 | hashId (u16) = 1 (`SHA256-BE64-ODD`) | druga vrednost → `BLOOM` |
| 2 | 2 | k = broj proba (u16) = 7 | 1..64 |
| 4 | 8 | m = broj bitova (u64) | tačno `8 · ⌈max(64, 10·n) / 8⌉` |
| 12 | 8 | n = očekivani broj zapisa (u64) | ≥ `entryCount` iz footer-a |
| 20 | m/8 | bitovi; bit `p` je `bits[p/8] & (1 << (p%8))` (LSB0) | |
| 20+m/8 | 4 | CRC32C bajtova 0..19+m/8 | proverava se prvo |

Heš (`SHA256-BE64-ODD`): `d = SHA-256(ključ)`; `h1 = BigEndian.Uint64(d[0:8])`, `h2 = BigEndian.Uint64(d[8:16]) | 1`; proba `i` = 0..k−1 postavlja bit `(h1 + i·h2) mod m`, sve u `uint64` (CLAUDE.md §10-D6). `n` zadaje pozivalac builder-a unapred: flush broj zapisa nepromenljive MemTable, compaction zbir `entryCount` ulaza (CLAUDE.md §11), pa `m` sme biti veći od `max(64, 10·entryCount)`; manji je oštećenje. Reader koristi sačuvane `k` i `m`, nikad konstante iz koda. U filter ulazi svaki sačuvan ključ, i tombstone (I8); validacija pri otvaranju proverava i da filter odgovara „možda“ za svaki ključ svakog bloka.

### Footer (360 B, poslednjih 360 bajtova fajla)

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 2 | verzija formata (u16) = 1 | druga vrednost → `FOOTER` (nepodržana verzija) |
| 2 | 2 | rezervisano (u16) = 0 | različito od 0 → `FOOTER` |
| 4 | 8 | tableId (u64) | 1..2^63−1; jednak ID-ju iz imena fajla kad ga ime nosi |
| 12 | 8 | dataOffset (u64) | tačno 24 |
| 20 | 8 | dataLength (u64) | ≥ 29 |
| 28 | 8 | indexOffset (u64) | tačno `24 + dataLength` |
| 36 | 8 | indexLength (u64) | ≥ 23 |
| 44 | 8 | bloomOffset (u64) | tačno `indexOffset + indexLength` |
| 52 | 8 | bloomLength (u64) | ≥ 32; `bloomOffset + bloomLength` tačno `veličina − 360` |
| 60 | 4 | blockCount (u32) | ≥ 1 |
| 64 | 8 | entryCount (u64) | ≥ blockCount |
| 72 | 8 | minSequence (u64) | 1..2^63−1 |
| 80 | 8 | maxSequence (u64) | ≥ minSequence |
| 88 | 2 | dužina minKey (u16) | 1..128 |
| 90 | 128 | minKey, dopunjen nulama | važeći ključ |
| 218 | 2 | dužina maxKey (u16) | 1..128 |
| 220 | 128 | maxKey, dopunjen nulama | važeći ključ, ≥ minKey; jednak minKey tačno kad je entryCount = 1 |
| 348 | 4 | CRC32C bajtova 0..347 | proverava se posle magic-a, pre svega ostalog |
| 352 | 8 | magic `LSMSSTF1` (ASCII) | proverava se prvo |

Statistike footer-a (`entryCount`, `minKey`, `maxKey`, `minSequence`, `maxSequence`, `blockCount`) moraju biti tačno one koje daju blokovi; neslaganje je `FOOTER`. `sizeBytes` stavke manifesta je veličina celog fajla.

### Redosled provera pri otvaranju i klasifikacija

Isti prolaz (`walk.go`) radi pri pokretanju (§21.1 korak 4, D11), kao samoprovera builder-a nad privremenim fajlom pre sync-a (§17.6 korak 8, D17) i u `inspect sstable`. Staje na prvoj grešci; nijedna oblast se ne drži cela u memoriji osim indeksa i filtera, koji i ostaju u memoriji.

| Korak | Provera | Kategorija |
|---|---|---|
| 1 | kad je zadata očekivana veličina (stavka manifesta): stvarna veličina ≥ očekivana | `TRUNCATED_REGION` |
| 2 | veličina fajla ≥ 24 + 360 | `FOOTER` (bez očekivane veličine) |
| 3 | footer: magic, CRC, verzija, rezervisano, opsezi i susednost oblasti, statistike, ključevi | `FOOTER` |
| 4 | zaglavlje: CRC, magic, verzija, rezervisano, `tableId` jednak footer-u | `HEADER` |
| 5 | indeks: CRC, broj stavki, ključevi strogo rastući, offseti susedni od 24 do `24 + dataLength`, dužine u 29..262300 | `INDEX` |
| 6 | Bloom: CRC, `hashId`, `k`, `m`, `n`, dužina bitova | `BLOOM` |
| 7 | svaki blok redom: L, broj zapisa, CRC, dekodiranje svakog zapisa, strogo rastući ključevi preko cele tabele, prvi ključ jednak stavci indeksa | `DATA_BLOCK` |
| 8 | svaki ključ je „možda“ u filteru | `BLOOM` |
| 9 | zbir zapisa, prvi i poslednji ključ, najmanji i najveći redni broj jednaki footer-u | `FOOTER` |

Kratko čitanje bilo koje oblasti (`io.ErrUnexpectedEOF`) ili oblast koja prelazi stvarnu veličinu fajla je `TRUNCATED_REGION`. Druga I/O greška čitanja nema kategoriju oštećenja i prenosi se kao greška skladišta. `HEADER` je ime tima za zaglavlje SSTable, koje §29.4 ne imenuje (CLAUDE.md §10-G13); ostale kategorije su imena iz SST-006. Kategorija je `lastFatalError.code` i log polje `category`, `inspect sstable` je ispisuje uz offset i razlog. Tokom rada (`GET`, `SCAN`) ista provera bloka iz koraka 7 ponavlja se pri svakom čitanju; neuspeh je `500 STORAGE_IO`, nikad `NOT_FOUND` (I7).

**Verzije** (vidi „Verzije formata“). Writer piše verziju 1 u zaglavlje i footer. Reader prvo proverava footer, pa nepodržana verzija footer-a daje `FOOTER` sa razlogom `unsupported format version`, a verzija zaglavlja različita od 1 `HEADER`. Nova polja ulaze samo kroz novu verziju; verzija 1 se ne menja.

### Primer

Tabela 1 sa dva zapisa, `PUT a = "x"` (sequence 1) i `DELETE b` (sequence 2), jedan blok, `n = 2`, `m = 64`; fajl ima 486 B. Primer je zakucan testom `TestSmallTableExample` u `internal/sstable` (`go test -v -run TestSmallTableExample ./internal/sstable` ispisuje ceo dump).

```text
offset  bajtovi                                           značenje
0000    4c534d53535430 31  0001  0000  0000000000000001  333eafbb        zaglavlje: magic LSMSST01, verzija 1, rezervisano, tableId 1, CRC32C
0018    00000023  00000002                                                 blok: L = 35 B zapisa, 2 zapisa
0020    01 00 0001 00000001 0000000000000001 61 78                          zapis PUT, k=1, v=1, sequence 1, "a", "x"
0032    02 00 0001 00000000 0000000000000002 62                             zapis DELETE, k=1, v=0, sequence 2, "b"
0043    3f5cb283                                                            CRC32C bloka (bajtovi 0x18..0x42)
0047    00000001  0001 61 0000000000000018 0000002f  1dd398b2              indeks: 1 stavka; prvi ključ "a", offset 24, dužina 47; CRC32C
005e    0001 0007 0000000000000040 0000000000000002                         Bloom: hashId 1, k 7, m 64, n 2
0072    00 0d 88 41 10 02 12 c0                                            8 B bitova (LSB0)
007a    bd1b7f66                                                            CRC32C Bloom oblasti
007e    0001 0000 0000000000000001                                          footer: verzija 1, rezervisano, tableId 1
008a    0000000000000018 000000000000002f                                   dataOffset 24, dataLength 47
009a    0000000000000047 0000000000000017                                   indexOffset 71, indexLength 23
00aa    000000000000005e 0000000000000020                                   bloomOffset 94, bloomLength 32
00ba    00000001 0000000000000002 0000000000000001 0000000000000002         blockCount 1, entryCount 2, minSequence 1, maxSequence 2
00d6    0001 61 00…(127 B nula)                                             minKey "a"
0158    0001 62 00…(127 B nula)                                             maxKey "b"
01da    c63e4049                                                            CRC32C footer-a (bajtovi 0..347 footer-a)
01de    4c534d53535446 31                                                   magic LSMSSTF1
```

## MANIFEST.json

Vlasnik: Mita. Kod: `internal/manifest`. Manifest je kompletan UTF-8 JSON objekat; nije dnevnik ni delta. Verzija 1 koristi sledeća obavezna polja. Nedostajuće polje, `null`, pogrešan JSON tip ili dodatni sadržaj iza objekta su `MANIFEST_INVALID`. Imena polja razlikuju velika i mala slova; nepoznata polja ne zamenjuju obavezna.

| Polje | JSON tip | Granica |
|---|---|---|
| `formatVersion` | ceo broj | tačno 1 |
| `generation` | ceo broj | 0..2^63−1; obična objava povećava prethodnu za 1 |
| `nextTableId` | ceo broj | 1..2^63−1, veći od svih ranije rezervisanih table ID-jeva pri serijalizaciji |
| `flushedThroughSequence` | ceo broj | 0..2^63−1; efekat svih važećih trajnih mutacija do te granice je u objavljenim tabelama |
| `sstables` | niz objekata | ceo objavljeni skup; prazan niz `[]` je dozvoljen samo uz `flushedThroughSequence = 0`, `null` nije |

Svaka SSTable stavka ima sva polja:

| Polje | JSON tip | Granica/provera |
|---|---|---|
| `tableId` | ceo broj | 1..2^63−1, manji od `nextTableId`, bez duplikata |
| `file` | string | tačno `sst-<tableId dopunjen na 20 cifara>.sst`, bez putanje/duplikata |
| `minKey`, `maxKey` | string | 1–128 ASCII `[A-Za-z0-9._~-]`; `minKey <= maxKey` po bajtovima |
| `minSequence`, `maxSequence` | ceo broj | `1 <= minSequence <= maxSequence <= flushedThroughSequence` |
| `entryCount` | ceo broj | 1..2^63−1, uključuje tombstone i prazne PUT vrednosti |
| `sizeBytes` | ceo broj | 1..2^63−1, jednako stvarnoj dužini regularnog fajla |

Validator koristi celobrojne Go tipove, bez prolaza kroz `float64`. Praznine u rednim brojevima nisu oštećenje. Sam JSON ne dokazuje da je svaki efekat prefiksa u tabelama: to čuva FIFO flush protokol. Compaction ne pomera high-water. Redosled stavki ne određuje svežinu; inspector ih ispisuje po numeričkom `tableId`.

`ValidateReferences` proverava svaku referencu read-only callback-om `TableValidator`, koji mora potpuno strimovati i validirati SSTable i vratiti stvarne metapodatke. Callback je obavezan; provera samog postojanja/footer-a ne ispunjava ugovor. Metapodaci se porede polje po polje, a `sizeBytes` i sa `Lstat` veličinom. Simbolička veza ili neregularan referencirani objekat ne prihvata se kao SSTable. Dimijev puni validator još nije povezan na pregledanoj osnovi; bez njega neprazan manifest ne dobija lažnu potvrdu pune validnosti.

| Uzrok | Stabilna kategorija |
|---|---|
| JSON/obavezno polje/verzija/opseg/duplikat/nekanonsko ime | `MANIFEST_INVALID` |
| Nedostaje referencirani fajl | `REFERENCED_FILE_MISSING` |
| Identitet ili metapodaci validirane tabele protivreče manifestu | `MANIFEST_TABLE_MISMATCH` |
| Neispravna SSTable oblast/kontrolna suma | Izvorna kategorija Dimijevog validatora |

`ValidationError` nosi `Code` (izložen metodom `Category()`), `Field`, relativni `File`, `TableID` i `Reason`. Obična greška čitanja nije automatski neispravan JSON. Engine adapter prenosi stabilnu kategoriju u fatalni status/log; greška skladišta pri zahtevu klasifikuje se i prema HTTP error ugovoru.

Početni manifest iz §14.2:

```json
{"formatVersion":1,"generation":0,"nextTableId":1,"flushedThroughSequence":0,"sstables":[]}
```

Objava ide kroz `lsm/tmp/MANIFEST-<generation sa 20 cifara>.tmp`, kompletan upis, Sync fajla, rename preko `lsm/MANIFEST.json`, Sync `lsm/`. Tek tada engine menja pogled i uklanja zaštitne ulaze. Pre-rename retry sme ukloniti samo zaostali kandidat iste generacije; dobija novi tableId. Posle uspešnog rename-a i neuspešnog Sync-a direktorijuma objava je neizvesna, pa se ulazi i novi izlaz zadržavaju do restarta.

Alokator pre cleanup-a uzima `max(manifest.nextTableId, max pronađeni SST ID + 1)` iz `sst/` i `tmp/`. Broj rezervisan neuspelim pokušajem ne vraća se u istom procesu. Rezervacija koja ne može da ostavi predstavljiv sledeći ID eksplicitno prijavljuje iscrpljenje pre kreiranja izlaza. Najveći pronađeni ID 2^63−1 takođe daje izričitu grešku pre brisanja; nema prelivanja niti prelaska na drugi numerički format.

## node.json

Vlasnik: Boki. Kod: `internal/engine/init.go` (`decodeNodeJSON`, `initializeVolume`). Stabilan lokalni identitet direktorijuma podataka i verzija formata (§14, §14.1); ne sadrži LSM stanje (manifest, redne brojeve, ID-jeve fajlova). Putanja: `<DataDir>/node.json`, pored `LOCK` i `lsm/`.

Kompletan UTF-8 JSON objekat. Verzija 1 ima tačno dva obavezna polja:

| Polje | JSON tip | Granica |
|---|---|---|
| `formatVersion` | ceo broj | tačno 1; druga vrednost je nepodržana verzija |
| `nodeId` | string | jednak konfigurisanom identitetu čvora (`--node-id`, u profilu `standalone` `"standalone"`) |

Writer piše samo ta dva polja, ovim redom, bez razmaka i bez završnog novog reda. Reader čita ceo fajl jednim `json.Unmarshal`, pa imena polja poredi tačno (velika i mala slova se razlikuju: `NodeId` ne zamenjuje `nodeId`). Nepoznata polja se ignorišu i ne zamenjuju obavezna. Sve ispod je `NODE_IDENTITY` (`FAILED`, §21.4), sa `message` oblika `node.json: field <polje>: <razlog>`:

| Uzrok | Polje u `message` |
|---|---|
| neispravan JSON, sadržaj iza objekta, prazan fajl, vrednost koja nije objekat | `$` |
| `formatVersion` nedostaje, `null` ili nije ceo broj | `formatVersion` |
| `formatVersion` ≠ 1 (`unsupported version <n>`; ostala polja se tada ne tumače) | `formatVersion` |
| `nodeId` nedostaje, `null` ili nije string | `nodeId` |
| `nodeId` različit od konfigurisanog (`"<na disku>" differs from configured "<konfigurisan>"`) | `nodeId` |
| `node.json` nije regularan fajl (direktorijum, simbolička veza) | — (`node.json: not a regular file`) |

Nedostajući `node.json` na nepraznom volumenu nije `NODE_IDENTITY` nego `LAYOUT_INCOMPLETE` („Oporavak i politika oštećenja“ u `DESIGN.md`).

Primer (`nodeId` `standalone`, 41 B):

```text
{"formatVersion":1,"nodeId":"standalone"}

00000000: 7b22666f726d617456657273696f6e22  {"formatVersion"
00000010: 3a312c226e6f64654964223a22737461  :1,"nodeId":"sta
00000020: 6e64616c6f6e65227d                ndalone"}
```

Objava (samo pri prvoj inicijalizaciji, §14.2 korak 2): `lsm/tmp/node.json.tmp` (polazna vrednost, Boki) → svi bajtovi → `Sync` → rename bez zamene u `<DataDir>/node.json` (postojeći konačni fajl se nikad ne prepisuje) → `Sync` direktorijuma `<DataDir>`. Zaostali `lsm/tmp/node.json.tmp` se nikad ne usvaja: briše se posle klasifikacije volumena i broji u `temporaryFilesRemoved`. Kasnije se `node.json` samo čita; ne pravi se ponovo i ne menja.

**Početni manifest** (§14.2 korak 3) ima bajtove iz odeljka „MANIFEST.json“ (`json.Marshal` istog tipa `manifest.Manifest`) i isti put kroz `lsm/tmp/MANIFEST-00000000000000000000.tmp`, ali ga piše `init.go` bez `manifest.*` failpoint-a i sa rename-om bez zamene (`DESIGN.md`, „Prva inicijalizacija“).

---

# CP2 — dopune (CP2 §34.2)

„CP2 §N“ upućuje na `docs/spec/Checkpoint_2.md`. Promena formata ide po `CLAUDE.md` §8.3.

## Kanonski digest mutacije

Kod: `internal/protocol` (`CanonicalMutation`, `MutationDigest`, `ParseDigest`). Ulaz za SHA-256 iz CP2 §14.2; svi celi brojevi big-endian, bez razmaka i dopune:

| Polje | Veličina | Vrednost |
|---|---|---|
| `formatVersion` | 1 B | `0x01` (verzija digest-a; ne menja se sa verzijom formata na disku) |
| `partitionId` | 4 B | 0..15 |
| `epoch` | 8 B | > 0 |
| `partitionSequence` | 8 B | > 0 |
| `kind` | 1 B | 1 = PUT, 2 = DELETE (isti brojevi kao `record.Kind` i WAL) |
| `keyLength` | 4 B | 1..128 |
| `keyBytes` | `keyLength` | ASCII `[A-Za-z0-9._~-]` |
| `valueLength` | 4 B | PUT 0..262144; DELETE tačno 0 |
| `valueBytes` | `valueLength` | dekodirani bajtovi vrednosti |

Neispravan ulaz (epoha ili redni broj 0, particija ≥ 16, nepoznata vrsta, neispravan ključ, prevelika vrednost, DELETE sa vrednošću) nema digest: `CanonicalMutation` vraća grešku. `requestId`, `messageId`, čvorovi, revizija metapodataka, vreme i JSON oblik nisu deo ulaza.

Prikaz: u JSON-u 64 hex znaka malim slovima (`ParseDigest` odbija velika slova i drugu dužinu), u binarnim zapisima 32 B.

**Primer** `PUT(alpha, "A")` kao `p13-e1-s42` (36 B):

```text
01                 formatVersion
0000000d           partitionId = 13
0000000000000001   epoch = 1
000000000000002a   partitionSequence = 42
01                 kind = PUT
00000005 616c706861  keyLength = 5, "alpha"
00000001 41        valueLength = 1, "A"
SHA-256 = 10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d
```

`DELETE(alpha)` kao `p13-e1-s43` → `69d0bcdd4ff0f262c708ff0976aabbeae43a7e0e8cc23359ec6eb9e4f54c0f5d`; prazan `PUT(alpha, "")` kao `p13-e1-s43` → `1eac9db62816cb75b21f975ea1f3bd5497538996d235cff70ab0de17eed02e21` (isti identitet, različita vrsta, različit digest). Vrednosti su izračunate nezavisno (Python `hashlib`) i proverava ih `internal/protocol/digest_test.go`.

## Identitet operacije u CP1 WAL zapisu

Vlasnik: Paja (oblast C). Kod: `internal/wal` (`format.go`, `frame.go`, `scan.go`). Ispunjava CP2 §12.1 i §2: prva stvarna primena replicirane operacije nosi `partitionId`, `partitionEpoch`, `partitionSequence` i `operationDigest` u svom WAL zapisu.

**Pravilo kompatibilnosti.** Verzija zapisa 2 je nova verzija, a verzija 1 se ne menja (odeljak „Verzije formata“). Svaki mehanizam čita i piše tačno jednu verziju, prema profilu (`engine.Config.Replica`):

| Profil | Piše | Čita | Druga verzija u segmentu |
|---|---|---|---|
| standalone (CP1) | verzija 1, bajt-za-bajt kao u CP1 | samo verzija 1, granice dužine 31..262302 | CORRUPT |
| mehanizam replike (`partitions/p-NN/engine/`) | verzija 2 | samo verzija 2, granice dužine 83..262354 | CORRUPT |

Standalone zato čita i klasifikuje svaki segment tačno kao u CP1, sa istim kategorijama (CP2 §12.1: standalone zapisi smeju da izostave nova polja). Migracije između profila nema: mehanizam replike nastaje prazan u `partitions/p-NN/engine/` (CP2 §11), a standalone volumen se ne pokreće uz klaster (CP2 §3). Zaglavlje segmenta (`LSMWAL01`, verzija fajla 1) je isto u oba profila.

**Okvir zapisa, verzija 2 (83..262354 B).** Identitet stoji odmah iza `mutationSequence`; ostalo je kao u verziji 1, pomereno za 52 bajta.

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 4 | totalFrameLength (u32) = 82 + k + v | 83..262354 |
| 4 | 4 | totalFrameLength XOR 0xFFFFFFFF | mora se slagati |
| 8 | 2 | verzija zapisa (u16) = 2 | druga vrednost → CORRUPT |
| 10 | 1 | vrsta: 1 = PUT, 2 = DELETE | druga vrednost → CORRUPT |
| 11 | 1 | rezervisano = 0 | različito od 0 → CORRUPT |
| 12 | 8 | mutationSequence (u64), lokalni redni broj mehanizma | 1..2^63−1, strogo rastući |
| 20 | 4 | partitionId (u32) | 0..15 |
| 24 | 8 | partitionEpoch (u64) | > 0 |
| 32 | 8 | partitionSequence (u64) | > 0 |
| 40 | 32 | operationDigest (SHA-256, „Kanonski digest mutacije“) | bilo koja vrednost; proverava ga protokol, ne WAL |
| 72 | 2 | k (u16) | 1..128 |
| 74 | 4 | v (u32) | 0..262144; DELETE tačno 0 |
| 78 | k | ključ | `[A-Za-z0-9._~-]` |
| 78+k | v | vrednost | prazan PUT ima v = 0 |
| 78+k+v | 4 | CRC32C bajtova 8..77+k+v | neslaganje → CORRUPT |

`mutationSequence` i `partitionSequence` su različiti prostori i nikad se ne porede (CP2 §12.1, `CLAUDE.md` §2). Redosled provera i kategorije su isti kao za verziju 1 („Redosled provera pri čitanju i klasifikacija“): u koraku 4 važe granice verzije koju mehanizam čita, a u koraku 6 posle opsega `sequence` dolaze `partitionId` (`partitionId out of range`), epoha (`partition epoch is zero`) i `partitionSequence` (`partition sequence is zero`), sve `WAL_FRAME`. Pravila nepotpunog kraja i odsecanja su ista. Okvir verzije 2 u standalone segmentu obično pada na unutrašnjim dužinama (`WAL_FRAME`), a okvir verzije 1 u segmentu replike na granici dužine (`WAL_LENGTH_GUARD`) ili na unutrašnjim dužinama; oba su CORRUPT i nikad se ne preskaču (I7).

Identitet ne učestvuje u izboru pobednika: pobeđuje najveći `mutationSequence` (I3, CP2 §12.3). `inspect wal --partition=<p>` čita `partitions/p-NN/engine/` i uz svaki zapis ispisuje objekat `replication` (`operationId`, `partitionId`, `epoch`, `partitionSequence`, `operationDigest`); izlaz bez `--partition` je nepromenjen.

Primer, `PUT alpha = "A"`, `mutationSequence` = 117, operacija `p13-e1-s42` (isti digest kao u primerima replikacionog dnevnika), 88 B:

```text
00000058 ffffffa7 | 0002 01  00   0000000000000075 | 0000000d 0000000000000001 000000000000002a
dužina   kompl.   | ver  PUT rez. sequence = 117   | p = 13   epoha = 1        partitionSequence = 42
10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d
operationDigest
0005 00000001 | 616c706861 | 41 | 86dace68
k=5  v=1      | alpha      | A  | CRC32C(bajtovi 8..83)
```

Bajtovi su izračunati nezavisno (Python, ručni CRC32C proveren na `"123456789"`) i zakucani testom `TestReplicatedFrameExample`.

## Identitet operacije u SSTable zapisu

Vlasnik: Dimi (oblast E). Kod: `internal/sstable` (`format.go`, `block.go`, `walk.go`, `builder.go`, `reader.go`, `inspect.go`), `internal/engine/tableio.go`. Ispunjava CP2 §12.1 i §12.3: zapis u SSTable mehanizma replike nosi `partitionId`, `partitionEpoch`, `partitionSequence` i `operationDigest`, identitet preživljava flush i compaction i dostupan je inspektoru i oporavku.

**Pravilo kompatibilnosti.** Isto kao za WAL zapis: verzija formata 2 je nova verzija, verzija 1 se ne menja (odeljak „Verzije formata“). Svaki mehanizam piše i čita tačno jednu verziju, prema profilu (`engine.Config.Replica`; `sstable.Format`: `Standalone`, `Replicated`):

| Profil | Piše | Čita | Druga verzija |
|---|---|---|---|
| standalone (CP1) | verzija 1, bajt-za-bajt kao u CP1 | samo verzija 1, dužina bloka 29..262300 | CORRUPT (`FOOTER`, `unsupported format version`) |
| mehanizam replike (`partitions/p-NN/engine/`) | verzija 2 | samo verzija 2, dužina bloka 81..262352 | CORRUPT (`FOOTER`, `unsupported format version`) |

Standalone zato validira i čita svaku tabelu tačno kao u CP1, sa istim kategorijama. Migracije između profila nema (mehanizam replike nastaje prazan, CP2 §11; standalone volumen se ne pokreće uz klaster, CP2 §3). Verzija stoji na dva mesta, u zaglavlju (u16 na offsetu 8) i u footer-u (u16 na offsetu 0), i obe moraju biti verzija profila: footer se čita prvi, pa je tabela druge verzije `FOOTER`; zaglavlje druge verzije u tabeli čiji je footer ispravan je `HEADER`. Magic `LSMSST01` i `LSMSSTF1`, raspored footer-a, indeksa i Bloom filtera su isti u obe verzije; menja se samo zapis u bloku.

**Zapis, verzija 2 (fiksni deo 68 B, umesto 16).** Identitet stoji odmah iza `mutationSequence`, 52 B, isti raspored kao u WAL zapisu verzije 2; ključ i vrednost su pomereni za 52 B.

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 1 | vrsta: 1 = PUT, 2 = DELETE | druga vrednost → `DATA_BLOCK` |
| 1 | 1 | rezervisano = 0 | različito od 0 → `DATA_BLOCK` |
| 2 | 2 | k (u16) | 1..128 |
| 4 | 4 | v (u32) | 0..262144; DELETE tačno 0 |
| 8 | 8 | mutationSequence (u64), lokalni redni broj mehanizma | 1..2^63−1 |
| 16 | 4 | partitionId (u32) | 0..15 (`partitionId out of range`) |
| 20 | 8 | partitionEpoch (u64) | > 0 (`partition epoch is zero`) |
| 28 | 8 | partitionSequence (u64) | > 0 (`partition sequence is zero`) |
| 36 | 32 | operationDigest (SHA-256, „Kanonski digest mutacije“) | bilo koja vrednost; proverava ga protokol, ne tabela |
| 68 | k | ključ | `[A-Za-z0-9._~-]`, strogo rastući u tabeli |
| 68+k | v | vrednost | prazan PUT ima v = 0 |

Blok je kao u verziji 1 (`L u32 | broj zapisa u32 | zapisi | CRC32C`), pa je fizička dužina bloka 12 + L; najmanji blok je 12 + 69 = 81 B, najveći 12 + 68 + 128 + 262144 = 262352 B, i te granice važe u koraku 5 provere indeksa (`INDEX`) i koraku 7 provere bloka (`DATA_BLOCK`). Cilj pakovanja 4096 B je isti, pa blok verzije 2 nosi manje zapisa. Redosled provera i kategorije su isti kao za verziju 1 („Redosled provera pri otvaranju“); u koraku 7 posle provere vrste, rezervisanog bajta i dužina dolaze tri provere identiteta iz tabele, sve `DATA_BLOCK`. Digest se ne proverava: tabela ga samo čuva, a njegovu tačnost dokazuje protokol (CP2 §14.2). Builder verzije 2 odbija zapis bez identiteta (`record without replication identity`) ili sa identitetom van opsega, a builder verzije 1 zapis sa identitetom (`record carries a replication identity`); odbijen zapis ne ulazi u blok i ne menja tabelu.

`mutationSequence` i `partitionSequence` su različiti prostori i nikad se ne porede (CP2 §12.1, `CLAUDE.md` §2). Identitet ne učestvuje u izboru pobednika ni u spajanju: pobeđuje najveći `mutationSequence` (I3, CP2 §12.3); flush čuva svaki zapis sa njegovim identitetom, compaction najnoviju verziju svakog ključa sa njenim identitetom (i tombstone). Posebno polje u footer-u ne postoji: prolaz pri otvaranju (`walk.go`) prolazi svaki zapis, pa usput pamti identitet zapisa sa najvećim `mutationSequence` i mehanizam ga čita bez dodatnog I/O (`Table.LastIdentity`; `DESIGN.md`, „Pamćenje identiteta operacije u mehanizmu“).

`inspect sstable --partition=<p> <fajl-ili-tableId>` čita `partitions/p-NN/engine/` kao verziju 2 i uz svaki zapis ispisuje objekat `replication` (`operationId` u obliku `p<p>-e<e>-s<s>`, `partitionId`, `epoch`, `partitionSequence`, `operationDigest` kao 64 hex znaka), a `formatVersion` je 2; izlaz bez `--partition` je nepromenjen (verzija 1, bez `replication`). Tabela verzije 2 bez `--partition`, ili verzije 1 sa njim, je `CORRUPT` sa kategorijom `FOOTER` i izlazom 1.

Primer, tabela `tableId` = 1 sa dva zapisa u jednom bloku: `PUT a = "x"`, `mutationSequence` = 1, operacija `p13-e1-s42`; `DELETE b`, `mutationSequence` = 2, operacija `p13-e1-s43`; `expectedEntries` = 2, pa je `m` = 64 bita. Ukupno 590 B:

```text
offset 0, zaglavlje (24 B):
4c534d53535430 31 | 0002 | 0000 | 0000000000000001 | 8f40c109
LSMSST01           | ver 2| rez. | tableId = 1      | CRC32C(0..19)

offset 24, blok (12 + 139 = 151 B):
0000008b | 00000002
L = 139  | 2 zapisa
01 00 0001 00000001 0000000000000001 | 0000000d 0000000000000001 000000000000002a
PUT rez. k=1  v=1    sequence = 1      | p = 13   epoha = 1        partitionSequence = 42
97c2f0818c8c1a328351936e7ffd69e07c2baaaf2f85891c446292e6ceafd1e2 | 61 | 78
operationDigest                                                   | a  | x
02 00 0001 00000000 0000000000000002 | 0000000d 0000000000000001 000000000000002b
DEL rez. k=1  v=0    sequence = 2      | p = 13   epoha = 1        partitionSequence = 43
8dcb1b67cbbf6a4264a395b87919b341086918074a5aa2968aa2fcd904c61f9c | 62
operationDigest                                                   | b
b2073c53
CRC32C bloka

offset 175, indeks (23 B):
00000001 | 0001 61 | 0000000000000018 | 00000097 | 251fb2b4
1 stavka | k=1  a  | offset = 24      | 151      | CRC32C

offset 198, Bloom (32 B):
0001 | 0007 | 0000000000000040 | 0000000000000002 | 000d8841100212c0 | bd1b7f66
hash | k=7  | m = 64           | n = 2            | bitovi           | CRC32C

offset 230, footer (360 B): 0002 (verzija 2) 0000 | tableId 1 | data 24 + 151 | indeks 175 + 23 |
Bloom 198 + 32 | blockCount 1 | entryCount 2 | minSequence 1 | maxSequence 2 |
minKey "a" | maxKey "b" | 7b39e5f2 (CRC32C) | 4c534d5353544631 (LSMSSTF1)
```

Digest-i su pravi kanonski digest-i ove dve mutacije (`protocol.MutationDigest`). Bajtovi su izračunati nezavisno (Python, ručni CRC32C proveren na `"123456789"`, Bloom bitovi reprodukovani iz primera verzije 1) i zakucani testom `TestReplicatedTableExample`; oštećenje svakog novog polja i granice dužine proverava `TestReplicatedCorruption`, a odbijanje druge verzije u oba profila `TestFormatProfileMismatch`.

## Replikacioni dnevnik: zaglavlje

Fajl `partitions/p-NN/replication/replication.log`, jedan po replici particije, u koji se samo dopisuje (CP2 §16). Kod: `internal/replog` (`format.go`). Svi celi brojevi big-endian.

| Offset | Veličina | Polje | Vrednost |
|---|---|---|---|
| 0 | 8 | magic | `LSMREPL1` |
| 8 | 2 | `formatVersion` | 1 |
| 10 | 2 | rezervisano | 0 |
| 12 | 4 | `partitionId` | 0..15 |
| 16 | 8 | `creationEpoch` | > 0 |
| 24 | 32 | `configurationDigest` | SHA-256 konfiguracije klastera |
| 56 | 1 | `nodeIdLength` | 1..64 |
| 57 | n | `nodeId` | ASCII `[A-Za-z0-9._:-]` |
| 57+n | 4 | CRC32C | nad bajtovima 0..56+n |

Dužina 62..125 B. Redosled provera: dužina `nodeIdLength` → CRC → magic, verzija, rezervisano, particija, epoha, `nodeId`. Poređenje sa očekivanim identitetom (particija iz imena direktorijuma, `nodeId` čvora, digest konfiguracije) radi onaj ko otvara dnevnik. Fajl nastaje protokolom tmp → sync → rename → sync direktorijuma, pa je kraće zaglavlje uvek oštećenje, nikad nepotpun kraj.

Primer: particija 13, epoha 1, `storage-4`, digest konfiguracije `00 01 … 1f` (70 B):

```text
4c534d5245504c31 0001 0000 0000000d 0000000000000001
000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f
09 73746f726167652d34 f8436dd6
```

## Replikacioni dnevnik: P/C/A okviri, kontrolni zbir i force granice

Kod: `internal/replog` (`record.go`). Isti obrazac kao CP1 WAL okvir: 8-bajtna zaštićena dužina, pa deo pod CRC32C.

| Offset | Veličina | Polje | Vrednost |
|---|---|---|---|
| 0 | 4 | `totalFrameLength` | 68..262412 |
| 4 | 4 | komplement | `totalFrameLength XOR 0xFFFFFFFF` |
| 8 | 2 | `recordVersion` | 1 |
| 10 | 1 | tip | 1 PREPARE, 2 COMMIT, 3 APPLIED |
| 11 | 1 | rezervisano | 0 |
| 12 | 4 | `partitionId` | 0..15 |
| 16 | 8 | `epoch` | > 0 |
| 24 | 8 | `partitionSequence` | > 0 |
| 32 | 32 | `operationDigest` | „Kanonski digest mutacije“ |
| 64 | … | telo po tipu | vidi ispod |
| kraj−4 | 4 | CRC32C | nad bajtovima 8..kraj−5 |

Telo po tipu:

| Tip | Telo | Dužina okvira |
|---|---|---|
| PREPARE | `kind` u8 (1 PUT, 2 DELETE) · `k` u16 (1..128) · `v` u32 (0..262144, DELETE tačno 0) · `r` u8 (1..64) · ključ · vrednost · `requestId` | 76 + k + v + r (78..262412) |
| COMMIT | prazno | 68 |
| APPLIED | `localEngineSequence` u64 (1..2^63−1, prvi lokalni redni broj mehanizma) | 76 |

**Redosled provera pri čitanju** (isti princip kao CP1 WAL, `CLAUDE.md` §10-B10): zaštićena dužina (komplement, granice 68..262412; `REPLOG_LENGTH_GUARD`) → tip, verzija, rezervisano → unutrašnje dužine po tipu → opsezi polja: particija, epoha, redni broj, `kind`, DELETE bez vrednosti, ključ, `requestId`, `localEngineSequence` (`REPLOG_FRAME`) → CRC (`REPLOG_CHECKSUM`) → za PREPARE digest mora da odgovara sadržaju (`REPLOG_FRAME`). Zaglavlje: `REPLOG_HEADER`, a loš CRC zaglavlja `REPLOG_CHECKSUM`. Imena kategorija su predlog i čekaju saglasnost (`CLAUDE.md` §11).

**Pisanje** (`internal/replog/writer.go`): nov dnevnik nastaje kao `replication/replication.log.tmp` (isti direktorijum, da rename bude atomski) → zaglavlje → `Sync` → rename bez zamene u `replication.log` → `Sync` direktorijuma `replication/`; postojeći `replication.log` ili zaostali `.tmp` je greška, nikad se ne prepisuje. Svaki zapis: ceo okvir u memoriji → jedan `WriteFull` (hook `replication.journal.before-record-append`) → `Sync` (hook `replication.journal.after-record-append.before-sync`) → hook `replication.journal.after-sync.before-state-publish` → tek tada pozivalac objavljuje stanje (CP2 §16.1). Posle bilo koje greške pisac odbija svako dalje dopisivanje; živi proces ne odseca fajl. **Čitanje i oporavljeno stanje** (`internal/replog/scan.go`, `state.go`):

- Nepotpun kraj (`TORN_TAIL`) postoji samo kad EOF preseca 8-bajtnu zaštićenu dužinu ili kad važeća dužina deklariše okvir koji prelazi EOF. Sve ostalo je `CORRUPT`, i kompletan poslednji okvir sa lošim CRC-om. Kraće zaglavlje je uvek `REPLOG_HEADER`.
- `TruncateTail` odseca samo `TORN_TAIL` i samo kad je fajl iste veličine kao pri skeniranju, pa `Sync`; ponovljen oporavak ne odseca ništa. `OpenWriter` posle toga nastavlja **isti** fajl (dnevnik je jedan fajl u koji se samo dopisuje), samo nad `VALID` skeniranjem iste veličine.
- Pravila protokola (`REPLOG_PROTOCOL`, na offset-u lošeg okvira): particija i epoha zapisa jednake su zaglavlju (promena epohe je CP3); `PREPARE` ima redni broj `preparedIndex + 1`; `COMMIT` ima `commitIndex + 1`, postoji njegov `PREPARE` i isti digest; `APPLIED` ima `appliedIndex + 1`, postoji `COMMIT`, isti digest i lokalni redni broj veći od prethodnog `APPLIED`. Dupli zapis je takođe kršenje: handleri ga nikad ne pišu (CP2 §17.2).
- Oporavljeno stanje: tabela operacija po rednom broju (ID, digest, stanje, sadržaj dok nije `APPLIED`, prvi lokalni redni broj) i uzastopni `preparedIndex`, `commitIndex`, `appliedIndex`.
- Klasa za inspektor, redom važnosti: `CORRUPT` → `UNRESOLVED_PREPARE` (postoji `PREPARE` bez `COMMIT`; particija nespremna, CP2 §13.1) → `TORN_TAIL` → `VALID`.

Primeri za `p13-e1-s42`, `PUT(alpha, "A")`, digest `10b8cb3d…0c7d`, `requestId` = `req-1`:

```text
PREPARE (87 B):
00000057 ffffffa8 0001 01 00 0000000d 0000000000000001 000000000000002a
10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d
01 0005 00000001 05 616c706861 41 7265712d31 51ea3f1c

COMMIT (68 B):
00000044 ffffffbb 0001 02 00 0000000d 0000000000000001 000000000000002a
10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d 4ee593bf

APPLIED, localEngineSequence = 117 (76 B):
0000004c ffffffb3 0001 03 00 0000000d 0000000000000001 000000000000002a
10b8cb3d1a6475088e33e8763c158ceab93f1d9f2961da354c7b936b8c830c7d
0000000000000075 b8f825a9
```

Bajtovi su izračunati nezavisno (Python, ručni CRC32C proveren na `"123456789"` → `e3069283`) i proverava ih `internal/replog/format_test.go`.

## Veza APPLIED → mehanizam i klasifikacija inspektora

## Korenski node.json i partition.json (klaster)

Korenski JSON verzije 1 nosi formatVersion, clusterId, nodeId, configurationDigest, initializationComplete i sortirani initializedPartitionIds. Identitet particije verzije 1 nosi formatVersion, clusterId, nodeId, partitionId, epoch i replicaSetDigest. Oba se objavljuju preko privremenog fajla, sync-a, rename-a i sync-a direktorijuma. Engine ima poseban CP1 node.json.

## replicaSetDigest i kanonski bajtovi konfiguracije

CP2 §11 kodira dodelu kao verziju 1, particiju (u32), epohu (u64), primarnu repliku i broj replika (u32), pa replike redom iz mape. Identifikatori imaju u32 dužinu i ASCII sadržaj. Brojevi su big-endian. SHA-256 dodele p13, epohe 1, sa članovima storage-4, storage-5, storage-1 iznosi 134e1f10f3b4054828419310311b73a93a5af295c2e9e9bebcc4d04a1155b8b3.

Lokalni predlog kanonske konfiguracije koristi ASCII redove završene LF. Prva četiri reda sadrže komandu, ID klastera, decimalne vrednosti broja particija, faktora replikacije i kvoruma, pa uređenu listu storage čvorova. Zatim slede redovi sa ID-jem particije, epohom, stanjem, primarnom i uređenim replikama. Separator je jedan razmak. Trenutni digest ovog predloga je ee1f6d3b6a45cc6bcf392927bb57d48684bbe7349956370cb6af8f4819edf8c3. Zvanični kanonski ulaz ostaje otvoreno pitanje iz CLAUDE.md §11.

## Digest rezultata podskeniranja

## Verzije formata i nekompatibilan volumen
