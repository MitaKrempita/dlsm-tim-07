# FORMAT

Tačan format fajlova koje dlsm trajno čuva (PI §24.1). Sadržaj: §31.2. „§N“ upućuje na `docs/spec/Checkpoint_1.md`, „PI §N“ na `docs/spec/Project_Info.md`.

## Verzije formata

Svaki format iz ovog fajla nosi eksplicitnu verziju (§15). Writer piše samo podržanu verziju, a reader odbija svaku drugu: oporavak prelazi u `FAILED` (§21.4), a `inspect` završava sa izlazom različitim od 0 (§25). Verzija 1 nema migraciju, a nepodržana verzija se ne tumači po pretpostavci. Nova verzija nastaje samo procedurom `CLAUDE.md` §8.3 (nov odeljak ovde, sa pravilom kompatibilnosti ili migracije, i koder, dekoder i inspektor u istom commit-u); postojeća verzija se ne menja.

| Fajl | Polje | Podržano |
|---|---|---|
| WAL segment | u16 na offsetu 8 zaglavlja | 1 |
| WAL zapis | u16 na offsetu 8 okvira | 1 |
| `MANIFEST.json` | `formatVersion` | 1 |
| `node.json` | `formatVersion` | 1 |

Red za SSTable (verzija formata, §17.2) i identifikator Bloom heša (§17.5) dodaje Dimi zajedno sa formatom.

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

**Verzije** (vidi „Verzije formata“). Writer piše verziju fajla 1 i verziju zapisa 1; druga vrednost je CORRUPT (razlog `unsupported segment format version` ili `unsupported record version`), a okvir se ne preskače. Verzija fajla se proverava tek posle CRC-a zaglavlja. Granice 31..262302 i `totalFrameLength = 30 + k + v` važe za verziju zapisa 1, a čitač ih proverava pre verzije (korak 4, pa unutrašnje dužine u koraku 6). Nova polja, i buduća polja replikacije, ulaze samo kroz novu verziju zapisa ili fajla; verzija 1 se ne menja.

## SSTable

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
