# FORMAT

Tačan binarni format na disku. Sadržaj: spec §31.2.

## WAL

Vlasnik: Paja. Kod: `internal/wal` (`format.go`, `frame.go`, `scan.go`).

Format: preporučeni raspored iz specifikacije §16.3.1, bez odstupanja. Svi celi brojevi su big-endian.
Kontrolna suma je CRC32C (Castagnoli, polinom 0x82F63B78); provera: `"123456789"` → `0xE3069283`.

### Ime fajla

`lsm/wal/wal-<walSegmentId>.log`, ID kao tačno 20 decimalnih cifara dopunjenih nulama, opseg 1..2^63−1.

### Zaglavlje segmenta (24 B)

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| 0 | 8 | magic `LSMWAL01` (ASCII) | tačno poklapanje |
| 8 | 2 | verzija formata fajla (u16) = 1 | druga vrednost → CORRUPT |
| 10 | 2 | rezervisano (u16) = 0 | različito od 0 → CORRUPT |
| 12 | 8 | walSegmentId (u64) | mora odgovarati imenu fajla |
| 20 | 4 | CRC32C bajtova 0..19 | proverava se prvo |

Segment kraći od 24 B u `wal/` je CORRUPT, ne nepotpun završetak: segment ulazi u `wal/` tek posle sync-a celog zaglavlja i rename-a (§16.1).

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
| 8 | 2 | verzija zapisa (u16) = 1 | |
| 10 | 1 | vrsta: 1 = PUT, 2 = DELETE | |
| 11 | 1 | rezervisano = 0 | |
| 12 | 8 | mutationSequence (u64) | 1..2^63−1, strogo rastući u segmentu |
| 20 | 2 | k (u16) | 1..128 |
| 22 | 4 | v (u32) | 0..262144; DELETE tačno 0 |
| 26 | k | ključ | `[A-Za-z0-9._~-]` |
| 26+k | v | vrednost | prazan PUT ima v = 0 |
| 26+k+v | 4 | CRC32C bajtova 8..25+k+v | |

TEAM CHOICE: CRC ne pokriva prefiks dužine (bajtove 0..7); prefiks štiti komplement.

Tombstone i prazna vrednost razlikuju se samo po polju vrsta: `DELETE` (2, v = 0) i `PUT` (1, v = 0).

Primer, `PUT a = "1"`, mutationSequence = 1 (32 B):

```text
00000020 ffffffdf | 0001 01  00   0000000000000001 0001 00000001 | 61 | 31 | 625d07cf
dužina   kompl.   | ver  PUT rez. sequence = 1     k=1  v=1      | a  | 1  | CRC32C(bajtovi 8..27)
```

Oba primera su zakucana testovima (`TestHeaderExample`, `TestFrameExample`) i provereni nezavisnom implementacijom CRC32C.

### Redosled provera pri čitanju i klasifikacija

| Korak | Provera | Ishod ako ne prođe |
|---|---|---|
| 1 | preostalo 0 B | kraj, segment VALID |
| 2 | preostalo < 8 B | TORN_TAIL na početku okvira |
| 3 | komplement dužine | CORRUPT (i u poslednjem okviru) |
| 4 | dužina u 31..262302 | CORRUPT |
| 5 | dužina > preostalo | TORN_TAIL na početku okvira |
| 6 | unutrašnje dužine, verzija, vrsta, rezervisano, sequence, ključ | CORRUPT |
| 7 | CRC32C | CORRUPT (i neposredno pre EOF-a) |
| 8 | sequence > prethodni u segmentu | CORRUPT |

Samo koraci 2 i 5 dozvoljavaju odsecanje, i to tačno do početka nepotpunog okvira. Memorija za okvir se dodeljuje tek posle koraka 4. Redosled između segmenata (prvi sequence segmenta veći od poslednjeg u prethodnom) proverava oporavak.

## SSTable

## MANIFEST.json

## node.json
