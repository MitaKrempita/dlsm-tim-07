# AI_USAGE

Evidencija upotrebe AI alata (CLAUDE.md §9).

| Datum | Član | Alat | Komponenta / test | Pregled i validacija | Poznate slabosti |
|---|---|---|---|---|---|
| 2026-10-13 | Paja | Claude Code | `internal/wal`: format zaglavlja i okvira, koder, dekoder, skener segmenta; WAL deo `FORMAT.md` | 26 unit testova (`go test -race`), presek na svakom bajtu, oštećenje svakog polja, hex primeri provereni nezavisnom CRC32C implementacijom u Python-u; kod pročitan i objašnjen vlasniku | I/O greške pri čitanju nisu testirane (traže `fsio`); redosled između segmenata proverava oporavak; scenariji WAL-002/003 još ne postoje |
