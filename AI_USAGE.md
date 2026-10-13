# AI_USAGE

Evidencija upotrebe AI alata (CLAUDE.md §9).

| Datum | Član | Alat | Komponenta / test | Pregled i validacija | Poznate slabosti |
|---|---|---|---|---|---|
| 2026-10-13 | Paja | Claude Code | `internal/wal`: format zaglavlja i okvira, koder, dekoder, skener segmenta; WAL deo `FORMAT.md` | 26 unit testova (`go test -race`), presek na svakom bajtu, oštećenje svakog polja, hex primeri provereni nezavisnom CRC32C implementacijom u Python-u; kod pročitan i objašnjen vlasniku | I/O greške pri čitanju nisu testirane (traže `fsio`); redosled između segmenata proverava oporavak; scenariji WAL-002/003 još ne postoje |
| 2026-10-13 | Paja | Claude Code | `internal/fsio`: trajne fajl operacije (upis, sync, sync direktorijuma, rename sa i bez zamene, truncate, remove) i hook za failpoint-e; `fsio` deo `DESIGN.md` | 11 unit testova (`go test -race`), svaka zaštićena operacija proverena sa ubrizganom greškom (operacija se ne izvršava), bez hook-a i sa beleženjem imena; dve namerne greške u kodu otkrivene testovima; kod pročitan i objašnjen vlasniku | Trajnost posle nestanka struje ne može se dokazati unit testom; sync direktorijuma na macOS-u nije merodavan (Linux kontejner jeste); `wal.after-record-prefix` parametar čeka dogovor sa Fićom |
