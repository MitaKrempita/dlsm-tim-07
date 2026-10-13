# DESIGN

Arhitektura i odluke tima za dlsm (CP1). Sadržaj: spec §31.1.

## Granice modula

### `internal/fsio` (vlasnik: Paja)

Jedino mesto u projektu koje menja fajlove na disku: `CreateExclusive`, `WriteFull`, `Sync`, `SyncDir`, `RenameNoReplace`, `RenameReplace`, `Truncate`, `Remove`. Čitanje ide direktno preko `os`.

- **Failpoint-i:** svaka zaštićena operacija prima ime failpoint-a koji stoji neposredno pre nje (`""` ako ga nema). Hook (`fsio.SetHook(failpoint.Hit)` pri pokretanju) se izvršava prvi; ako vrati grešku (`IO_ERROR`), prava operacija se ne izvršava, a pozivalac dobija običan `*fs.PathError`, pa prolazi istom granom kao pri pravoj grešci (§26.4). `PAUSE` i `CRASH` se dešavaju unutar hook-a. `fsio` ne zavisi od paketa `failpoint`.
- **Brojači:** `fsio` ne vodi brojače. `WriteFull` vraća tačan broj prihvaćenih bajtova i pri grešci; brojače iz §24 uvećava pozivalac, jer samo on zna šta upis znači (npr. okvir mutacije, a ne zaglavlje segmenta).
- **`RenameNoReplace`:** `os.Lstat` pa `os.Rename`. Između provere i rename-a postoji kratak prozor, ali je bezbedan jer `LOCK` garantuje jedan proces vlasnik, a održavanje je serijalizovano. Alternativa `os.Link` + `os.Remove` je atomska, ali pri padu između ta dva koraka ostavlja fajl pod dva imena.
- **`RenameReplace`** se koristi samo za `MANIFEST.json`.

## Linearizacija mutacije i redosled WAL force-a

## Brave i redosled brava

## Rotacija MemTable i backpressure

## Čitanje i spajanje pri skeniranju

## Objavljivanje pri flush-u i compaction-u

## Oporavak i politika oštećenja

## Odstupanja od preporuka
