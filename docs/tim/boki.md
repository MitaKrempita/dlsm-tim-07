# Boki — jezgro, konkurentnost, oporavak

**Poseduješ:** `internal/record`, `internal/memtable`, `internal/engine/{engine,state,init,recover}.go`, `test/model`.
**Testovi:** `CP1-API-001`, `CP1-API-002`, `CP1-API-004`, `CP1-API-005`, `CP1-WAL-007`, `CP1-WAL-008`, `CP1-MDL-001`.
**Procena:** 41–46 sati uz agenta (zbir tabele ispod; to je procena, ne merenje).

Tvoj deo je mesto gde se sve ostalo sastaje: brave, stanja mehanizma i oporavak koriste Pajin WAL, Dimijeve tabele i Mitin manifest. Zato interfejs mehanizma dogovaraš ti, prve nedelje.

## Šta da pročitaš (oko 3 i po sata)

Zajedničko za sve, pre zadatka 0: iz `docs/spec/Checkpoint_1.md` sve pre „Deo I“ (dve konvencije, „Preuzeta pravila interfejsa“, „Rečnik za početnike“, „Mapa identifikatora i verzija“, P0.1–P0.18) i §1–§3. Odbrana pita bilo koga o bilo čemu (§34).

Iz `docs/spec/Checkpoint_1.md`: §4–§8 (vidljiva semantika koju prati model, konzistentnost, zapis, invarijante, arhitektura), §9.1 koraci 2–4 i 8 (brava, stanje, alokator, primena u MemTable), u §10 deo o MemTable i obračunu veličine, §12.1 korak 1 (čime je pogled zaštićen), §13 (brave), §14 (direktorijum, `LOCK`, `node.json`, prva inicijalizacija), §16.1 i §16.4 (stvaranje segmenta, alokator WAL ID-ja pri pokretanju, validacija WAL-a pri oporavku), §18.3 (alokator `tableId` pri pokretanju), §21 ceo (oporavak), §22 (stanja), §23 (ručni flush i compaction: `PUBLISHED` naspram `NO_OP`), u §24 oblik statusa, §25 (offline inspektori), uvod §26 (konvencija `after-A.before-B`), u §26.2 redove `recovery.*`, §26.3 (bootstrap pravila), §28.2–28.3 (testovi konkurentnosti, referentni model), scenariji API-001, 002, 004, 005 u §29.1, WAL-007 i WAL-008 u §29.2, MDL-001 i redove `recovery.*` iz matrice MDL-002 u §29.6, §30 (varijacije osoblja), Dodatak A.

Iz `docs/spec/Project_Info.md`: §5–§6 (model podataka i garancije), §10 (G1–G5, G12), §11 (AI i šta asistent pita na odbrani); pred odbranu i §21–§26.

Iz `docs/spec/Checkpoint_2.md`: §2, §11, §12 (nacrt; samo za zadatak 0, ništa se ne implementira u CP1).

## Kako tvoj deo radi

1. **Interni zapis** ima ključ, redni broj (`sequence`), vrstu (`PUT` ili `DELETE`) i vrednost. Za jedan ključ važi zapis sa najvećim rednim brojem; ako je to tombstone, ključa nema.
2. **Linearizabilnost:** svaka operacija izgleda kao da se dogodila u jednom trenutku između zahteva i odgovora. Za mutaciju je taj trenutak uspešan WAL `Sync`. Čitalac ne sme da prođe između `Sync` i upisa u MemTable, zato mutacija drži write lock kroz oba.
3. **Dve brave.** `engineLock` (čitaoci/pisac): mutacija drži pisanje kroz ceo put, `GET` i `SCAN` drže čitanje. `maintenanceLock`: drži se tokom celog flush ili compaction posla. Kad trebaju obe, redosled je uvek `maintenanceLock` pa `engineLock`. Mutacija nikad ne uzima `maintenanceLock`.
4. **Stanja mehanizma:** `RECOVERING` → `SERVING` ⇄ `BACKPRESSURED`; iz bilo kog u `FAILED`. Iz `FAILED` nema povratka bez restarta procesa. `SERVING` i `BACKPRESSURED` se spolja vide kao `READY`. Sve prelaze radi jedna funkcija koja odbija svaki izlaz iz `FAILED`, pri ulasku u `FAILED` budi sve pisce koji čekaju i objavljuje nov snimak statusa. Štiti je atomski CAS ili sopstvena brava koja se uvek uzima poslednja i pod kojom se ne čeka ništa; izbor upiši u `DESIGN.md` uz redosled brava (§13). Flush koji završi posle prelaska u `FAILED` ne vraća `SERVING` (§22).
5. **Prva inicijalizacija** ima fiksan redosled (§14.2): `LOCK`, `lsm/`, `wal/`, `sst/`, `tmp/` i `Sync` korena i `lsm/` (korak 1) → `node.json` (2) → prazan manifest generacije 0 (3) → prvi WAL segment (4) → prazna MemTable (5). Nastavak je dozvoljen iz tačno tri delimična stanja (§14.2): (a) direktorijumi postoje, a nema `node.json`, manifesta ni WAL/SSTable → ponovo od koraka 1; (b) važeći i odgovarajući `node.json`, bez manifesta i WAL/SSTable → od koraka 3; (c) važeći `node.json` i prazan manifest, bez upotrebljivog WAL-a → nov segment sa ID-jem iznad svih u `wal/` i `tmp/`. Sve drugo, na primer WAL bez manifesta, manifest bez `node.json`, neispravan ili neodgovarajući `node.json` ili nedostajući direktorijum posle objave `node.json`, nije nova baza nego `FAILED`. Zaostali privremeni fajl metapodataka (privremeni `node.json`, `tmp/MANIFEST-<generation>.tmp`) nikad ne zamenjuje konačni i ne usvaja se; briše se tek posle ove klasifikacije. U stanjima (a) i (b) obriši zaostali privremeni fajl istog imena pre `fsio.CreateExclusive`, jer ono odbija postojeće ime.
6. **Oporavak je dokazni postupak, ne spasavanje.** Veruj manifestu → validiraj svaku tabelu koju navodi → tek onda očisti privremene i orphan fajlove → pročitaj WAL segmente po ID-ju → odseci samo nepotpun završni okvir → primeni zapise sa rednim brojem iznad `flushedThroughSequence` u jednu oporavljenu nepromenljivu MemTable (samo ako takvih zapisa ima) → napravi nov WAL segment i praznu aktivnu MemTable → obriši stare prazne i potpuno pokrivene segmente i sync-uj `wal/` → `READY`.
7. **Idempotentnost:** pad posle bilo kog koraka oporavka i ponovno pokretanje moraju dati isto logičko stanje. Oporavak zato ništa ne dopisuje u WAL i ne dodeljuje nove redne brojeve.
8. **Brojevi se računaju iznad svega nađenog na disku:** `nextSequence = max(flushedThroughSequence, najveći važeći WAL seq) + 1`; ID novog WAL segmenta i tabele iznad svakog nađenog ID-ja. Rupe su bezopasne. Broj iz važećeg trajnog zapisa (i pregaženog) nikad se ne dodeljuje ponovo; broj odsečenog nepotpunog okvira sme posle restarta (§6; u primeru §21.2 sledeći je opet `48`). Iscrpljenje (§6): pre svakog `+1` proveri `== math.MaxInt64` → `FAILED`, u statusu `nextSequence: null`; Go `int64` bi se tiho prelio u negativan broj, pa bi nov zapis izgledao star.
9. **Referentni model** je obična uređena mapa ključ → bajtovi. `DELETE` briše iz modela (pravi mehanizam čuva tombstone). Flush, compaction i restart ne menjaju model. Model ne deli kod sa produkcijom, inače ponavlja istu grešku.
10. **Granica ponovne upotrebe** (§2.1; nacrt CP2 §11–§12). Po nacrtu CP2 čvor otvara po jednu instancu mehanizma za svaku repliku, svaku nad sopstvenim direktorijumom sa CP1 rasporedom (`LOCK`, `node.json`, `lsm/`). Zato su brave, stanje, `nextSequence`, alokatori ID-jeva i brojači polja instance, a ne globalne promenljive paketa. Nacrt CP2 zapisu dodaje identitet operacije (`partitionId`, `partitionEpoch`, `partitionSequence`, `operationDigest`), koji mora proći kroz WAL, flush i compaction do SSTable. Zato `record.Record` putuje kao cela struktura, a flush i compaction ga ne grade iznova iz četiri polja. Lokalni `sequence` ostaje jedini kriterijum pobednika. Ništa od CP2 polja ne pravi se u CP1.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Vodiš zajednički dogovor interfejsa i vežbu na papiru P0.18 (ceo tim) | 3 | U repou su `record.Record`, interfejs mehanizma, tipovi grešaka; interfejs poštuje stavku 10. |
| 1 | `internal/record`: zapis, validacija ključa, poređenje | 2 | Testovi granica: 1 i 128 znakova, nedozvoljeni znakovi, `.` i `..` su važeći. |
| 2 | `internal/memtable`: sortirani slice, `logicalBytes`, zamrzavanje, iterator | 2–3 | Zamena ključa ispravno menja `logicalBytes`; zapis sa manjim `sequence` nikad ne zamenjuje noviji (poređenje rednih brojeva, ne redosled poziva; §9.1 korak 8, API-004); tombstone i prazna vrednost se razlikuju. |
| 3 | Skelet mehanizma: brave, stanja, pogled (aktivna, nepromenljiva, lista tabela), snimak statusa koji ne uzima `engineLock` | 4 | Status odgovara dok je operacija pauzirana unutar brave. Snimak nosi i polja iz §24: `lastAcceptedSequence` (najveći seq vidljiv čitaocima) i `lastDurableSequence` (najveći seq posle uspešnog WAL `Sync` ili u objavljenoj SSTable; posle oporavka najveći važeći seq iz WAL-a ili objavljenih tabela), oba 0 u novoj bazi; `immutableMemtable.walSegmentIds` rastuće; `standaloneStorage`. |
| 4 | Prva inicijalizacija: `LOCK`, `node.json`, direktorijumi, početni manifest i WAL | 3 | Tri dozvoljena delimična stanja se nastavljaju; ostala daju `FAILED`. `node.json` (`formatVersion`, `nodeId`) opisan je u `FORMAT.md`; `formatVersion` različit od 1 ili `nodeId` različit od konfigurisanog daje `FAILED`; u `node.json` nema LSM stanja. |
| 5 | Oporavak u 15 koraka sa tri hook-a `recovery.*` | 6–7 | Svaki korak podnosi pad i ponavljanje. Svaki uzrok iz §21.4 ima stabilnu kategoriju u `lastFatalError.code` i log polju `category` (polazna vrednost u `CLAUDE.md` §10-G13 i `DESIGN.md`, „Kategorije oštećenja“); za zauzet `LOCK` kategorija postoji samo u logu, jer proces izlazi (`CLAUDE.md` §11). Imena koja §29 ne daje (npr. `LOCK`, `node.json`, iscrpljenje `sequence`) upisana su u `DESIGN.md` („Oporavak i politika oštećenja“) uz saglasnost Paje, Dimija i Mite. |
| 6 | Referentni model i generator operacija sa seed-om | 3 | `test/model` ne uvozi `internal/{record,engine,wal,sstable,manifest,memtable}`: ni razrešavanje zapisa ni poređenje ključeva iz produkcije; dozvoljena je samo Base64 pomoćna funkcija. Prisustvo ključa preko `v, ok := m[k]`, nikad `v == nil` (`append([]byte(nil), prazno...)` daje `nil`). Unit testovi modela: prazna vrednost, `DELETE` nepostojećeg, `[start,end)`, `limit` posle filtriranja. Komentar paketa u `test/model/doc.go` navodi isti spisak. |
| 7 | Scenariji API-001, 002, 004, 005 | 4–5 | Svaki prolazi sa tri različita seed-a. |
| 8 | WAL-007 (nezavisan graditelj pripremljenog volumena) i WAL-008 | 4–5 | Graditelj je pisan iz `FORMAT.md` (WAL) i §14.1–§14.2 (`node.json`, manifest), bez produkcionog koda. |
| 9 | MDL-001 | 5–6 | Staje u vremenski budžet; isti seed i konfiguracija daju isti raspored operacija i održavanja; pri neuspehu izveštaj ima seed, indeks operacije od nule, poslednjih 100 operacija, digest modela, stvarni odgovor, generaciju manifesta i putanje artefakata; ponovno pokretanje pada na istom koraku; nijedno ponavljanje ne sakriva neuspeh. |
| 10 | Čitanje specifikacije i priprema odbrane | 5 | Bez koda pred sobom odgovaraš na pitanja sa kraja ovog dokumenta i na osam pitanja iz §34; za tuđe delove pratiš jedan `PUT` od HTTP-a do `Sync` i jedan flush do brisanja WAL-a. |

Redosled: 0 → 1 → 2 → 6 → 3 → 4 → 5. Model (6) je faza A iz §35 i treba ostalima za scenarije. Scenarije iz zadataka 7 i 8 počni čim postoje delovi koje dodiruju, po `CLAUDE.md` §8.1: prvo test koji pada, pa kod (§28, §35); 9 (MDL-001) poziva sve komponente i ide poslednji.

## Tvoji testovi

| ID | Šta se radi | Šta mora da važi |
|---|---|---|
| API-001 | Reset brojača; za ključ `alpha`: `PUT A` (bar jedan netekstualni bajt), `PUT B`, `PUT prazno`, `GET` posle svakog, pa `SCAN[alpha,alphb)` sa `limit > 1`; svaki poziv svoj ID zahteva | `GET` vraća redom `A`, `B`, prazno (`200`, ne `404`); scan je tačno `[(alpha,prazno)]`; `nextSequence = 4`; u `/admin/v1/status` `partitions[0].lastAcceptedSequence = lastDurableSequence = 3`; tri završena append-a i tri uspešna force-a; aktivna MemTable `entryCount = 1`. Brojevi se računaju iz broja prepisivanja (parametar osoblja), ne kucaju se. |
| API-002 | Potvrđen `PUT(alpha,A)`; `DELETE` postojećeg i nikad stvorenog ključa uz `GET` posle svakog; ručni flush; restart | Oba `DELETE` vraćaju `200`; `GET` vraća omotač `404 NOT_FOUND` pre i posle restarta; SCAN koji pokriva oba ključa sa dovoljnim `limit` ne vraća nijedan; oba `DELETE` imaju veći `sequence` od starog `PUT`; `inspect sstable` objavljene tabele (proces zaustavljen) pokazuje tombstone, ne prazan `PUT`, za oba ključa; `flushedThroughSequence` ≥ seq drugog brisanja. Stari `PUT` za `alpha` sme da nedostaje u tabeli. |
| API-004 | Reset brojača; `PAUSE` na `wal.after-sync.before-memtable` filtriran na ID zahteva `PUT A`; `PUT A` iz jedne gorutine, čeka se `TRIGGERED`; tek tada `PUT B` iz druge gorutine (beleži se pozivanje; odgovor B se ne čeka pre `release` jer B u osnovnom dizajnu čeka `engineLock` iza A; rok za B duži od pauze); `release`; oba odgovora uz rok; `GET` i status; SIGKILL; `inspect wal`; restart; `GET` | Oba `PUT` vraćaju `200`; `GET` je tačno `B` pre pada i posle restarta; `inspect wal` pre restarta pokazuje dva kompletna okvira, seq(B) > seq(A); `walForcesSucceeded` +2 pre pada. |
| API-005 | `alpha=A`, `gamma=G`; `PAUSE` na `scan.after-snapshot.before-merge` filtriran na ID zahteva SCAN-a; `SCAN[alpha,omega)`, čeka se `TRIGGERED`; `PUT(beta,B)` i `DELETE(gamma)` iz drugih gorutina: beleži se da su pozvani, ali se ne čekaju pre `release` (u osnovnom dizajnu čekaju read lock skeniranja); `release`; čekaju se sva tri odgovora; isti SCAN; SIGKILL; restart; isti SCAN | Pauzirano skeniranje tačno `[(alpha,A),(gamma,G)]`; obe mutacije `200`; kasnije skeniranje i skeniranje posle restarta tačno `[(alpha,A),(beta,B)]`. Mešavina sa sva tri ključa, duplikat ili deadlock obara test. |
| WAL-007 | Pripremljen volumen iz nezavisnog graditelja: `node.json` (`formatVersion` 1, `nodeId` jednak konfigurisanom) i početni `lsm/MANIFEST.json` iz §14.2 (generacija 0, `flushedThroughSequence` 0, `sstables: []`), direktorijumi `wal/`, `sst/`, `tmp/`, segmenti 2, 5 i 9 sa rednim brojevima 1–6, svaki fajl sinhronizovan; bez `node.json` ili manifesta je `FAILED` ispravan ishod, ne greška mehanizma (§14.2). Start, status, `PUT(delta,D)`, SIGKILL, restart | `alpha=A3`, `beta` nema, `gamma=G`; `walRecordsReplayed = 6`; `nextSequence = 7` pre `delta`; nov WAL ID veći od 9; bez duplih WAL kopija; posle drugog restarta i `delta=D`. Podslučaj sa dupliranim ili opadajućim rednim brojem preko granice segmenta: `FAILED`, ready `503`, `lastFatalError` i log navode stabilnu kategoriju redosleda, tačan segment i offset; zapisi se ne sortiraju i ne primenjuju. |
| WAL-008 | Potvrđene mutacije, pa nepotpun kraj preko `wal.after-record-prefix` + `CRASH`; klon pre oporavka (kontrola bez pada i test kopija); test kopija se pokreće sa bootstrap `CRASH` na `recovery.after-manifest-load`, `recovery.after-wal-tail-truncate`, `recovery.after-wal-replay.before-ready` i još jednom na poslednjem, pa bez pravila; redosled, broj padova i prisustvo nepotpunog kraja su parametri | Konačno stanje jednako kontrolnoj kopiji oporavljenoj bez pada; odsečen je samo taj jedan nepotpun okvir; WAL ne raste; posle odsecanja svako pokretanje vidi isti važeći kraj; na kraju jedan aktivni WAL i `READY`. |
| MDL-001 | Najmanje 10 000 operacija sa seed-om nad najmanje 512 ključeva po dokumentovanoj raspodeli (preporuka 45% PUT, 20% DELETE, 20% GET, 15% SCAN); vrednosti prazne, binarne, ponovljene i različitih dužina; mali prag MemTable; najmanje 20 ručnih flush-eva, 5 compaction-a koji ispunjavaju uslove (rezultat `PUBLISHED`; `NO_OP` se ne broji), 10 SIGKILL restarta samo između operacija, bar jedan opažen automatski compaction; zasebna faza neispravnih zahteva | Svako čitanje jednako je modelu u trenutku čitanja, ne samo na kraju. Posle svakog restarta i na kraju: `GET` za ceo prostor ključeva i `SCAN` po delovima i preko celog opsega tačno kao model (prazno ≠ nepostojeće, redosled, limit, omotači). Svaki restart dostiže validiran manifest; redni brojevi i ID-jevi fajlova se ne sudaraju; privremeni i orphan fajlovi nikad nisu merodavni; `maintenance` se vraća u `IDLE`; automatski compaction je stvarno objavljen; završni offline `inspect` prijavljuje sve merodavne fajlove kao važeće. Svaki neispravan zahtev dobija propisani kod (`400 VALUE_TOO_LARGE` za vrednost veću od 262144 B, sve ostalo `400 INVALID_REQUEST`) i ne menja ni redni broj, ni WAL, ni MemTable, ni manifest. |

API-004 koristi Pajin hook, API-005 Dimijev.

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje |
|---|---|
| `recovery.after-manifest-load` | Manifest je pročitan; čišćenje i replay nisu završeni. |
| `recovery.after-wal-tail-truncate` | Korak 9 je završen: nepotpun kraj, ako ga je bilo, odsečen je i sinhronizovan; oporavak nije završen. |
| `recovery.after-wal-replay.before-ready` | Važeći WAL zapisi su primenjeni samo u memoriji. |

Ovi hook-ovi se dostižu pre nego što test stigne da ih aktivira preko HTTP-a, pa se pravila zadaju promenljivom `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64` (parsiranje radi Fića, ti zoveš `failpoint.Hit`). Admin server ipak radi tokom celog oporavka (`lifecycle=RECOVERING`) i ostaje živ u `FAILED`: bootstrap `PAUSE` mora da se vidi kao `TRIGGERED` i da se pusti preko `release` (§26.3). Pripremu stanja za njih u MDL-002 daješ ti.

## Odluke koje su tvoje

Upiši ih u `DESIGN.md` i u tabelu u `CLAUDE.md` §11.

- **Flush oporavljene MemTable:** polazna odluka je red za flush odmah posle `READY`. Alternativa je flush pre `READY`. Specifikacija dozvoljava oba; mora biti determinističko.
- **Čitanja posle fatalne greške upisa** (§9.3, §37; sa Fićom, HTTP sloj): polazna odluka je da ceo javni saobraćaj dobija `503`.
- **`LOCK` zauzet:** drugi proces ne dira nijedan fajl i ne postaje spreman. §14 traži prekid pokretanja sa greškom, a §21.4 ovaj slučaj navodi među uzrocima stanja `FAILED`. Polazna odluka je ispis greške i izlazak sa kodom različitim od nule.
- **Brave i životni vek čitalaca** (§13, §37; sa Dimijem): polazna odluka je osnova §13.1: `GET` i `SCAN` drže `engineLock.RLock` od preuzimanja pogleda do kraja čitanja (i tokom pauze na `scan.after-snapshot.before-merge`), bez kopije i brojanja referenci. Pogled koji daješ Dimiju važi samo dok se drži ta brava.
- **`recovery.after-wal-tail-truncate` bez nepotpunog kraja** (sa Fićom, MDL-002): specifikacija ne kaže da li se hook dostiže kad nema šta da se odseče (§26.2, WAL-008). Dok asistent ne odgovori (`CLAUDE.md` §11, pitanje 3), polazna pretpostavka je da se dostiže uvek kad završi korak 9 oporavka, i kad je odsecanje bilo prazno. Tada svako pokretanje sa bootstrap `CRASH` na njemu pada, bez obzira na redosled hook-ova i prisustvo nepotpunog kraja (varijacije WAL-008), a MDL-002 može dva puta zaredom da padne na istom hook-u (§29.6). Odluku upiši u `DESIGN.md`.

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

- **Od Paje:** `wal.ScanSegment` za jedan segment (sa `FirstSequence`/`LastSequence`), odsecanje nepotpunog kraja, kreiranje segmenta i alokator WAL ID-ja, `fsio` (i `fsio.Mkdir` za korak 1 prve inicijalizacije, §14.2). Sortiranje segmenata po ID-ju (korak 7 oporavka) i proveru strogo rastućeg `sequence` preko granice segmenata (WAL-007) radiš ti.
- **Od Dimija:** validaciju i otvaranje tabele.
- **Od Mite:** učitavanje i validaciju manifesta, alokator ID-jeva, klasifikaciju fajlova.
- **Od Fiće:** `failpoint.Hit`, harness, HTTP sloj i konfiguraciju mehanizma iz `cmd/dlsm` (mehanizam ne čita env, `CLAUDE.md` §1): `nodeId` i `dataDir` iz zastavica `--node-id` i `--data-dir`, prag MemTable iz `MEMTABLE_MAX_BYTES`.
- **Daješ svima:** interfejs mehanizma, brave i pravilo njihovog redosleda, pogled na izvore, `record`, MemTable, referentni model za scenarije.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Koja je tačka linearizacije mutacije i zašto čitalac ne može da vidi stanje između `Sync` i MemTable?
2. Koji je redosled brava i koji bi deadlock nastao da je obrnut?
3. Kojim redom ide oporavak i zašto validacija prethodi čišćenju?
4. Šta znači da je oporavak idempotentan? Pokaži korak koji bi to pokvario da dopisuje u WAL.
5. Zašto nedostajući manifest uz postojeće WAL fajlove nije nova prazna baza?
6. Kako se računa `nextSequence` i zašto uzima u obzir i pregažene zapise?
7. Zašto iz `FAILED` nema povratka u istom procesu?
8. Pokaži jednu generisanu operaciju iz MDL-001 i nezavisan prelaz modela za nju. Zašto model ne sme da koristi produkcioni kod, na primer merge skeniranja?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Ti mu daješ ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj; tvrdnja da test prolazi bez izlaza komande ne važi. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7; ako ne umeš da ga ponoviš svojim rečima, zadatak nije gotov.
