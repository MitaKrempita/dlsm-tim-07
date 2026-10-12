# Boki — jezgro, konkurentnost, oporavak

**Poseduješ:** `internal/record`, `internal/memtable`, `internal/engine/{engine,state,init,recover}.go`, `test/model`.
**Testovi:** `CP1-API-001`, `CP1-API-002`, `CP1-API-004`, `CP1-API-005`, `CP1-WAL-007`, `CP1-WAL-008`, `CP1-MDL-001`.
**Procena:** 41–46 sati uz agenta (zbir tabele ispod; to je procena, ne merenje).

Tvoj deo je mesto gde se sve ostalo sastaje: brave, stanja mehanizma i oporavak koriste Pajin WAL, Dimijeve tabele i Mitin manifest. Zato interfejs mehanizma dogovaraš ti, prve nedelje.

## Šta da pročitaš (oko 90 minuta)

Iz `docs/spec/Checkpoint_1.md`: P0.2–P0.4 (put podataka, komponente, redni brojevi), P0.14 (oporavak na jednoj strani), §2 (granica ponovne upotrebe), §5–§8 (konzistentnost, zapis, invarijante, arhitektura), u §10 deo o MemTable i obračunu veličine, §13 (brave), §14 (direktorijum, `LOCK`, `node.json`, prva inicijalizacija), §21 ceo (oporavak), §22 (stanja), u §24 oblik statusa, §28.2–28.3 (testovi konkurentnosti, referentni model), scenariji API-001, 002, 004, 005 u §29.1, WAL-007 i WAL-008 u §29.2, MDL-001 u §29.6.

## Kako tvoj deo radi

1. **Interni zapis** ima ključ, redni broj (`sequence`), vrstu (`PUT` ili `DELETE`) i vrednost. Za jedan ključ važi zapis sa najvećim rednim brojem; ako je to tombstone, ključa nema.
2. **Linearizabilnost:** svaka operacija izgleda kao da se dogodila u jednom trenutku između zahteva i odgovora. Za mutaciju je taj trenutak uspešan WAL `Sync`. Čitalac ne sme da prođe između `Sync` i upisa u MemTable, zato mutacija drži write lock kroz oba.
3. **Dve brave.** `engineLock` (čitaoci/pisac): mutacija drži pisanje kroz ceo put, `GET` i `SCAN` drže čitanje. `maintenanceLock`: drži se tokom celog flush ili compaction posla. Kad trebaju obe, redosled je uvek `maintenanceLock` pa `engineLock`. Mutacija nikad ne uzima `maintenanceLock`.
4. **Stanja mehanizma:** `RECOVERING` → `SERVING` ⇄ `BACKPRESSURED`; iz bilo kog u `FAILED`. Iz `FAILED` nema povratka bez restarta procesa. `SERVING` i `BACKPRESSURED` se spolja vide kao `READY`.
5. **Prva inicijalizacija** ima fiksan redosled: `LOCK` i direktorijumi → `node.json` → prazan manifest generacije 0 → prvi WAL segment → prazna MemTable. Dozvoljen je nastavak iz tačno tri delimična stanja (§14.2). Sve drugo, na primer WAL bez manifesta ili manifest bez `node.json`, nije nova baza nego `FAILED`.
6. **Oporavak je dokazni postupak, ne spasavanje.** Veruj manifestu → validiraj svaku tabelu koju navodi → tek onda očisti privremene i orphan fajlove → pročitaj WAL segmente po ID-ju → odseci samo nepotpun završni okvir → primeni zapise sa rednim brojem iznad `flushedThroughSequence` u jednu oporavljenu nepromenljivu MemTable → napravi nov WAL segment i praznu aktivnu MemTable → `READY`.
7. **Idempotentnost:** pad posle bilo kog koraka oporavka i ponovno pokretanje moraju dati isto logičko stanje. Oporavak zato ništa ne dopisuje u WAL i ne dodeljuje nove redne brojeve.
8. **Brojevi se računaju iznad svega nađenog na disku:** `nextSequence = max(flushedThroughSequence, najveći važeći WAL seq) + 1`; ID novog WAL segmenta i tabele iznad svakog nađenog ID-ja. Rupe su bezopasne, ponovna upotreba nije.
9. **Referentni model** je obična uređena mapa ključ → bajtovi. `DELETE` briše iz modela (pravi mehanizam čuva tombstone). Flush, compaction i restart ne menjaju model. Model ne deli kod sa produkcijom, inače ponavlja istu grešku.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Vodiš zajednički dogovor interfejsa i vežbu na papiru P0.18 (ceo tim) | 3 | U repou su `record.Record`, interfejs mehanizma, tipovi grešaka. |
| 1 | `internal/record`: zapis, validacija ključa, poređenje | 2 | Testovi granica: 1 i 128 znakova, nedozvoljeni znakovi, `.` i `..` su važeći. |
| 2 | `internal/memtable`: sortirani slice, `logicalBytes`, zamrzavanje, iterator | 2–3 | Zamena ključa ispravno menja `logicalBytes`; tombstone i prazna vrednost se razlikuju. |
| 3 | Skelet mehanizma: brave, stanja, pogled (aktivna, nepromenljiva, lista tabela), snimak statusa koji ne uzima `engineLock` | 4 | Status odgovara dok je operacija pauzirana unutar brave. |
| 4 | Prva inicijalizacija: `LOCK`, `node.json`, direktorijumi, početni manifest i WAL | 3 | Tri dozvoljena delimična stanja se nastavljaju; ostala daju `FAILED`. |
| 5 | Oporavak u 15 koraka sa tri hook-a `recovery.*` | 6–7 | Svaki korak podnosi pad i ponavljanje. |
| 6 | Referentni model i generator operacija sa seed-om | 3 | `test/model` ne uvozi `internal/{engine,wal,sstable,manifest,memtable}`. |
| 7 | Scenariji API-001, 002, 004, 005 | 4–5 | Svaki prolazi sa tri različita seed-a. |
| 8 | WAL-007 (nezavisan graditelj pripremljenog volumena) i WAL-008 | 4–5 | Graditelj je pisan iz `FORMAT.md`, bez Pajinog kodera. |
| 9 | MDL-001 | 5–6 | Staje u vremenski budžet; isti seed daje isti trag. |
| 10 | Čitanje specifikacije i priprema odbrane | 5 | Umeš da odgovoriš na pitanja sa kraja dokumenta bez koda pred sobom. |

## Tvoji testovi

| ID | Šta se radi | Šta mora da važi |
|---|---|---|
| API-001 | `PUT A`, `PUT B`, `PUT prazno` za isti ključ, uz `GET` posle svakog | `GET` vraća redom `A`, `B`, prazno (`200`, ne `404`); scan ima jednu stavku; `nextSequence = 4`; tri završena append-a i tri uspešna force-a; MemTable ima jedan zapis. |
| API-002 | `DELETE` postojećeg i nikad stvorenog ključa, ručni flush, restart | Oba `DELETE` vraćaju `200`; `GET` vraća `404` pre i posle restarta; inspektor tabele pokazuje oba tombstone-a; high-water pokriva oba brisanja. |
| API-004 | `PAUSE` na `wal.after-sync.before-memtable` za `PUT A`; tek posle `TRIGGERED` šalje se `PUT B`; `release`; SIGKILL; restart | Konačna vrednost je `B` pre i posle restarta; dva okvira u rastućem redosledu; dva uspešna force-a. |
| API-005 | `PAUSE` na `scan.after-snapshot.before-merge`; u međuvremenu `PUT(beta)` i `DELETE(gamma)` | Pauzirano skeniranje vraća `[(alpha,A),(gamma,G)]`, sledeće `[(alpha,A),(beta,B)]`. Mešavina sa sva tri ključa obara test. |
| WAL-007 | Pripremljen volumen sa segmentima 2, 5 i 9 i rednim brojevima 1–6 | `alpha=A3`, `beta` nema, `gamma=G`; primenjeno tačno šest zapisa; `nextSequence = 7`; nov WAL ID veći od 9. Podslučaj sa dupliranim ili opadajućim rednim brojem preko granice segmenta: `FAILED`. |
| WAL-008 | Volumen sa nepotpunim krajem; oporavak srušen redom na `recovery.after-manifest-load`, `recovery.after-wal-tail-truncate`, `recovery.after-wal-replay.before-ready` i još jednom na poslednjem | Konačno stanje jednako kontrolnoj kopiji oporavljenoj bez pada; odsečen je samo taj jedan nepotpun okvir; WAL ne raste. |
| MDL-001 | Najmanje 10 000 operacija sa seed-om nad najmanje 512 ključeva; najmanje 20 ručnih flush-eva, 5 compaction-a, 10 SIGKILL restarta, jedan automatski compaction; zasebna faza neispravnih zahteva | Svako čitanje jednako je modelu u trenutku čitanja, ne samo na kraju; svaki neispravan zahtev dobija `400` i ne menja ni redni broj, ni WAL, ni MemTable, ni manifest. |

API-004 koristi Pajin hook, API-005 Dimijev. MDL-001 poziva sve komponente, pa ga pišeš poslednjeg.

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje |
|---|---|
| `recovery.after-manifest-load` | Manifest je pročitan; čišćenje i replay nisu završeni. |
| `recovery.after-wal-tail-truncate` | Odsecanje nepotpunog kraja je sinhronizovano; oporavak nije završen. |
| `recovery.after-wal-replay.before-ready` | Važeći WAL zapisi su primenjeni samo u memoriji. |

Ovi hook-ovi se dostižu pre nego što HTTP radi, pa se pravila zadaju promenljivom `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64` (parsiranje radi Fića, ti zoveš `failpoint.Hit`). Pripremu stanja za njih u MDL-002 daješ ti.

## Odluke koje su tvoje

Upiši ih u `DESIGN.md` i u tabelu u `CLAUDE.md` §11.

- **Flush oporavljene MemTable:** polazna odluka je red za flush odmah posle `READY`. Alternativa je flush pre `READY`. Specifikacija dozvoljava oba; mora biti determinističko.
- **Čitanja posle fatalne greške upisa:** polazna odluka je da ceo javni saobraćaj dobija `503`.
- **`LOCK` zauzet:** drugi proces ne dira nijedan fajl i ne postaje spreman. §14 traži prekid pokretanja sa greškom, a §21.4 ovaj slučaj navodi među uzrocima stanja `FAILED`. Polazna odluka je ispis greške i izlazak sa kodom različitim od nule.

## Na šta agent najčešće pogreši u tvom delu

Ceo spisak je u `CLAUDE.md` §10, grupe C, G i H. Najskuplje greške:

- Prevod Javinog `ReentrantReadWriteLock` u `sync.RWMutex`, pa zaključavanje iste brave iz metode koja je već drži.
- Status endpoint koji uzima `engineLock` i zaledi se dok je operacija pauzirana.
- Brisanje fajlova pre validacije manifesta i tabela.
- Pravljenje novog praznog manifesta kad stari nedostaje, iako postoje WAL ili SSTable fajlovi.
- `nextSequence` izračunat samo iz MemTable, bez pregaženih WAL zapisa.
- Oporavak koji nastavlja pisanje u stari WAL segment, ili ponovo upisuje primenjene zapise.
- `os.Exit` pri oštećenju umesto stanja `FAILED` sa čitljivim statusom.
- Referentni model koji poziva produkcioni merge „da se ne duplira kod“.

## Šta ti treba od drugih i šta daješ

- **Od Paje:** skener WAL segmenata, kreiranje segmenta, `fsio`.
- **Od Dimija:** validaciju i otvaranje tabele.
- **Od Mite:** učitavanje i validaciju manifesta, alokator ID-jeva, klasifikaciju fajlova.
- **Od Fiće:** `failpoint.Hit`, harness, HTTP sloj.
- **Daješ svima:** interfejs mehanizma, brave i pravilo njihovog redosleda, pogled na izvore, `record`, MemTable, referentni model za scenarije.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Koja je tačka linearizacije mutacije i zašto čitalac ne može da vidi stanje između `Sync` i MemTable?
2. Koji je redosled brava i koji bi deadlock nastao da je obrnut?
3. Kojim redom ide oporavak i zašto validacija prethodi čišćenju?
4. Šta znači da je oporavak idempotentan? Pokaži korak koji bi to pokvario da dopisuje u WAL.
5. Zašto nedostajući manifest uz postojeće WAL fajlove nije nova prazna baza?
6. Kako se računa `nextSequence` i zašto uzima u obzir i pregažene zapise?
7. Zašto iz `FAILED` nema povratka u istom procesu?
8. Zašto referentni model ne sme da koristi produkcioni kod?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Ti mu daješ ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj; tvrdnja da test prolazi bez izlaza komande ne važi. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7; ako ne umeš da ga ponoviš svojim rečima, zadatak nije gotov.
