# Paja — WAL, put mutacije, rotacija

**Poseduješ:** `internal/wal`, `internal/fsio`, `internal/engine/mutate.go`, `internal/engine/rotate.go`, komandu `inspect wal`.
**Testovi:** `CP1-WAL-001` do `CP1-WAL-006`, `CP1-FLS-007`.
**Procena:** 40–46 sati uz agenta (zbir tabele ispod; to je procena, ne merenje).

Tvoj deo je granica trajnosti cele baze: sve što klijent dobije kao uspeh mora da postoji u tvom dnevniku pre nego što bilo ko drugi to vidi.

## Šta da pročitaš (oko 75 minuta)

Iz `docs/spec/Checkpoint_1.md`: P0.5 (WAL), §6 (zapis i redni brojevi), §9 ceo (put mutacije), §10 (rotacija i backpressure), §16 ceo (WAL), §26.1–26.2 (tvoji failpoint-i), §29.2 scenariji WAL-001 do WAL-006, `CP1-FLS-007` u §29.3, Dodatak A.1.

## Kako tvoj deo radi

1. **`Write` nije trajnost.** Posle `Write` bajtovi stoje u kešu operativnog sistema. Tek uspešan `Sync()` je granica posle koje mutacija mora da preživi pad procesa.
2. **Jedna mutacija ima tri trenutka:** `Sync` (trajna i linearizovana) → upis u MemTable (vidljiva čitaocima) → odgovor (klijent zna). Pad između bilo koja dva je predviđen i ima tačno propisan ishod.

| Gde je proces pao | Šta važi posle restarta |
|---|---|
| Pre prvog WAL bajta | Mutacije nema. |
| Usred okvira | Mutacije nema; oporavak odseca nepotpun kraj. |
| Ceo okvir upisan, `Sync` nije uspeo | Ima je ili nema. Oba su ispravna jer klijent nije dobio `200`. |
| Posle `Sync`, pre MemTable | Mora da postoji (replay iz WAL-a). |
| Posle MemTable, pre odgovora | Mora da postoji; klijent ne zna ishod. |
| Posle `200` | Mora da postoji. Gubitak znači pad kontrolne tačke. |

3. **Okvir ima zaštićenu dužinu** (dužina + njen bitovski komplement). Reader zato može, pre nego što poveruje dužini i alocira memoriju, da razlikuje „presečeno“ od „oštećeno“.
4. **Nepotpun završni okvir** se sme odseći samo u dva slučaja: kraj fajla preseca 8-bajtno zaštićeno zaglavlje, ili je zaglavlje važeće, a deklarisani okvir prelazi kraj fajla.
5. **Kompletan okvir sa lošom kontrolnom sumom je oštećenje**, i kad je poslednji u fajlu. Taj zapis je mogao biti potvrđen klijentu; odsecanje bi tiho izgubilo potvrđen podatak. Čvor ide u `FAILED`.
6. **I/O greška → `FAILED`.** Posle neuspelog `Sync` ne znaš šta je na disku. Dalje dopisivanje stavilo bi važeće zapise iza nepouzdanog kraja, pa se sve kasnije mutacije odbijaju do restarta.
7. **Rotacija:** kad aktivna MemTable dostigne prag, pravi se nov WAL segment, stara tabela se zamrzava, a par (MemTable, WAL) menja se odjednom. Stari segment štiti zamrznutu tabelu dok flush ne objavi manifest.
8. **Backpressure:** dozvoljena je jedna nepromenljiva tabela. Ako je nova rotacija potrebna dok prethodna tabela još nije flush-ovana, nove mutacije čekaju do roka zahteva; čitanja rade.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički dogovor interfejsa i vežba na papiru P0.18 (ceo tim) | 3 | Potpisi `record`, `fsio`, `failpoint.Hit`, tipovi grešaka su u repou. |
| 1 | `internal/fsio`: `WriteFull`, `Sync`, `SyncDir`, rename sa zamenom i bez zamene, `Truncate`, `Remove`; mesto za failpoint i brojače | 3 | Svi trajni upisi u projektu idu samo kroz `fsio`. |
| 2 | WAL format u `FORMAT.md`, koder i dekoder | 3 | Round-trip test; test oštećenja svakog polja; hex primer jednog zapisa. |
| 3 | Segment: zaglavlje, kreiranje protokolom, alokator ID-jeva | 2–3 | Postojeće odredište je greška; ID se računa pre čišćenja. |
| 4 | Writer: append, `Sync`, brojači, prelaz u `FAILED` | 3 | Brojači rastu na granicama iz §24. |
| 5 | Skener segmenta: `VALID`, `TORN_TAIL` (offset početka okvira i EOF), `CORRUPT` (offset i razlog); odsecanje | 3–4 | Boki ga koristi u oporavku; isti kod koristi inspektor. |
| 6 | Put mutacije u 10 koraka (`mutate.go`) | 3 | Linija `Sync` je iznad linije upisa u MemTable; oba pod istom bravom. |
| 7 | Rotacija i backpressure (`rotate.go`) | 3–4 | Čekanje pušta bravu, poštuje rok, budi se na `FAILED`. |
| 8 | `inspect wal` | 1–2 | Samo čita; `VALID` i `TORN_TAIL` izlaz 0, `CORRUPT` različito od 0. |
| 9 | Sedam hook-ova (lista ispod) + priprema stanja za tvoje hook-ove u MDL-002 | 3 | Svaki se vidi u katalogu; `prefixBytes` radi. |
| 10 | Scenariji WAL-001 do 006 i FLS-007 | 8–10 | Svaki prolazi sa tri različita seed-a. |
| 11 | Čitanje specifikacije i priprema odbrane | 5 | Umeš da odgovoriš na pitanja sa kraja dokumenta bez koda pred sobom. |

## Tvoji testovi

| ID | Šta se radi | Šta mora da važi |
|---|---|---|
| WAL-001 | Najmanje 25 potvrđenih mutacija, pa SIGKILL | Sve potvrđeno je tu; jedan uspešan force po mutaciji; `nextSequence` nastavlja iznad najvećeg zapisa; nov aktivni WAL pre `READY`. |
| WAL-002 | `CRASH` na `wal.after-record-prefix`, tri preseka: u zaštićenom zaglavlju, odmah posle njega, jedan bajt pre kraja okvira | `inspect wal` kaže `TORN_TAIL` na offsetu `L`; oporavak odseca tačno na `L` i brojač raste jednom; drugi restart ne odseca ništa. |
| WAL-003 | Jedan promenjen bajt u kompletnom okviru: (a) telo, (b) CRC, (c) zaštićena dužina, (d) zaglavlje segmenta | `FAILED`, ready `503`; fajl se ne skraćuje; kasniji okviri se ne primenjuju; `inspect wal` kaže `CORRUPT`. |
| WAL-004 | `IO_ERROR` na `wal.before-append`, `wal.after-record-prefix`, `wal.after-append.before-sync` | Nema uspeha, kandidat nije vidljiv, put upisa `FAILED`, sledeća mutacija odbijena. Posle restarta u slučaju (c): tačno `C` ili ništa. |
| WAL-005 | `CRASH` na `wal.after-sync.before-memtable` | Posle restarta `alpha=A` obavezno; replay ne dopisuje kopiju u WAL. |
| WAL-006 | `CRASH` na `wal.after-append.before-sync` | Kandidat je `C` ili ga nema; `base` i kasniji `after` preživljavaju; nema sudara rednih brojeva. |
| FLS-007 | Mali prag, `PAUSE` na `sstable.after-write.before-sync`, treći `PUT` sa dugim rokom | Status: `writeBackpressure=true`, bar jedan pisac čeka, tačno jedna nepromenljiva tabela. Posle `release` treći `PUT` uspeva; posle restarta sve tri vrednosti. |

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje | `IO_ERROR` |
|---|---|---|
| `wal.before-append` | Nijedan bajt novog zapisa ne postoji. | Da |
| `wal.after-record-prefix` | Upisan je tačno `prefixBytes` bajtova jednog okvira. | Da |
| `wal.after-append.before-sync` | Ceo okvir je predat fajlu, `Sync` nije urađen. | Da |
| `wal.after-sync.before-memtable` | `Sync` je uspeo; zapis nije u MemTable. | — |
| `memtable.after-apply.before-response` | Mutacija je trajna i vidljiva; klijent još nema odgovor. | — |
| `rotation.after-new-wal-sync.before-switch` | Nov prazan segment je trajan; stari par je i dalje aktivan. | — |
| `rotation.after-switch.before-flush` | Stara tabela je zamrznuta, nova aktivna; SSTable još ne postoji. | — |

## Na šta agent najčešće pogreši u tvom delu

Ceo spisak je u `CLAUDE.md` §10, grupe A, B i C. Najskuplje greške:

- `bufio.Writer` ispred WAL fajla bez `Flush()` pre `Sync()`.
- Upis u MemTable pre `Sync`, sa „poništavanjem“ ako `Sync` padne.
- Odsecanje kompletnog okvira sa lošim CRC-om jer je „blizu kraja fajla“.
- Ponovni pokušaj `Sync` posle greške umesto prelaska u `FAILED`.
- Group commit ili periodični fsync „radi performansi“. Testovi broje jedan force po mutaciji.
- `os.Rename` novog segmenta preko postojećeg fajla bez provere.
- Čekanje na backpressure sa `sync.Cond` bez roka, ili uz držanje brave.
- Replay koji dopisuje zapise u nov WAL.

## Šta ti treba od drugih i šta daješ

- **Od Fiće:** `failpoint.Hit(ctx, ime)` (prve nedelje može biti prazna funkcija) i harness za scenarije.
- **Od Bokija:** brave i stanja mehanizma, MemTable.
- **Daješ Bokiju:** skener segmenata i kreiranje segmenta za oporavak (koraci 7–9 i 12).
- **Daješ Miti:** podatak o najvećem važećem rednom broju po segmentu, da bi flush znao koje segmente sme da obriše.
- **Daješ svima:** `fsio`.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Zašto WAL force mora da bude pre upisa u MemTable? Pokaži obe linije u kodu.
2. Zašto mutacija na koju klijent nije dobio odgovor sme da se pojavi posle restarta?
3. Po čemu se nepotpun završni okvir razlikuje od kompletnog okvira sa lošom kontrolnom sumom? Zašto se drugi ne odseca?
4. Šta se dešava ako `Sync` vrati grešku? Zašto se ne pokušava ponovo?
5. Šta se menja u ishodu ako failpoint pomerimo sa `wal.after-sync.before-memtable` na `wal.after-append.before-sync`?
6. Koji WAL segment štiti koju MemTable neposredno posle rotacije?
7. Zašto pisac koji čeka zbog backpressure-a mora da pusti bravu?
8. Zašto SIGKILL test ne može da dokaže da je `Sync` pozvan, i čime se to onda dokazuje?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Ti mu daješ ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj; tvrdnja da test prolazi bez izlaza komande ne važi. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7; ako ne umeš da ga ponoviš svojim rečima, zadatak nije gotov.
