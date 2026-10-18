# Mita — kompletan plan implementacije i instrukcije za agente

Ovaj dokument je operativni vodič za implementaciju **celog Mitinog dela Checkpoint-a 1**. Namenjen je agentu koji nema prethodni razgovor. Sadrži stanje koda, granice odgovornosti, zavisnosti, raspodelu rada, kriterijume prihvatanja i komande provere. Pisanje ovog plana nije implementacija: sve radne stavke ispod tek treba izvršiti.

**Pregledana osnova:** `main`, commit `de2231df6e1bcdabad8f753704d444ecc0025b4c`, 15. oktobar 2026. Repozitorijum: `https://github.com/big-data-2026-27/tim-07.git`. Ako je kod odmakao, najpre osveži mapu stanja; nemoj prepisivati naknadno implementiran tuđi kod prema ovom snimku.

**Lokalna implementacija, 15. oktobar 2026:** manifest/alokator, maintenance komponenta, platformni adapteri i svih 11 tela scenarija sada postoje na grani `mita/feat/storage-maintenance`. Odeljak 2 opisuje početni commit; aktuelnu predaju i stvarne rezultate vidi u §11.4. Korisnik je izričito potvrdio rad samo na Mitinom delu, uz navođenje nedostajućih tuđih zavisnosti.

## 0. Početni nalog koji korisnik može dati sledećem agentu

```text
Radi za Mitu u repozitorijumu tim-07. Pročitaj CLAUDE.md,
docs/tim/mita.md i docs/tim/mita-implementation-plan.md.
Implementiraj ceo Mitin deo CP1 prema Checkpoint_1.md i Project_Info.md.
Koristi više agenata po rasporedu iz plana, ako su dostupni.
Najpre proveri aktuelni Git i interfejse; pregledana osnova u planu je de2231d.
Završi sve samostalne zadatke i potrebne male integracione izmene.
Ne preuzimaj implementaciju Bokijevog jezgra, Pajinog WAL writer-a/rotacije
ili Dimijevog SSTable formata da bi nadomestio njihove nedostajuće delove.
Ako zavisnost nedostaje, zabeleži tačan potreban ugovor, nastavi sve nezavisno,
i jasno razdvoji provereno završeno od onoga što čeka integraciju.
Ne proglašavaj CP1 scenario završenim na osnovu mock-a, stuba ili unit testa.
Čuvaj rezultate komandi i artefakte. Ažuriraj kontrolnu listu iz ovog plana.
Bez novih zavisnosti, promene specifikacije i usputnog refaktorisanja.
```

Ovaj nalog znači implementaciju Mitinog obima. Ne znači implementaciju cele timske baze niti dozvolu za objavljivanje, slanje poruka članovima ili push bez korisnikovog naloga. Tehničku napomenu za drugog vlasnika ostavi u izveštaju/PR opisu; nemoj tvrditi da je vlasnik nešto prihvatio ako nije.

## 1. Merodavni izvori i radni direktorijum

Redosled merodavnosti je [Project_Info.md](../spec/Project_Info.md) i [Checkpoint_1.md](../spec/Checkpoint_1.md), zatim [CLAUDE.md](../../CLAUDE.md), pa [mita.md](mita.md), [DESIGN.md](../../DESIGN.md), [FORMAT.md](../../FORMAT.md) i ovaj plan. PI određuje zajedničke garancije; preciznija CP1 pravila određuju CP1 bez slabljenja tih garancija. Normativna pravila imaju prednost nad ilustrativnim primerima. Ovaj plan nije nova specifikacija.

U početnom korisnikovom workspace-u stvarni Git je u poddirektorijumu `tim-07/`. Dokumenti u roditeljskom direktorijumu imaju stariji `CLAUDE.md` i `mita.md`, sa starim imenom NikaDB. Radni repozitorijum koristi modul `dlsm`, `cmd/dlsm`, `cmd/dlsm-tests`, Go 1.26.5. Koristi dokumente **iz Git repozitorijuma**, ne staru kopiju iznad njega. Plan koristi putanje relativne prema korenu repozitorijuma.

Početak sesije:

```sh
git rev-parse --show-toplevel
git status --short --branch
git remote -v
git log -8 --oneline --decorate
git branch -avv
```

Ako postoji korisnikov rad, sačuvaj ga; bez reset/clean/stash operacija preko tuđih izmena. Kada je ažuriranje autorizovano i stanje pogodno, koristi `git pull --ff-only`. Grana prati `mita/<vrsta>/<opis>`; novu implementacionu granu napravi sa aktuelnog `main` i potrebnim prethodnim Mitinim zavisnostima. Ne pravi novu granu usred tuđeg nedovršenog rada. Ne radi force push.

### 1.1 Šta pročitati pre pojedinih zadataka

| Tema | Obavezno čitanje |
|---|---|
| Zajedničko razumevanje | CP1 uvod/P0.1–P0.18, §1–§3, §6–§7; PI §5–§6, §10 G1–G5/G12, §11 |
| Manifest i alokator | CP1 §14.2, §18 ceo, §21.1–§21.3, §26.1; CLAUDE grupe E/G |
| SSTable granica | CP1 §17.5–§17.6; Dimijev postojeći API kada stigne; bez izmišljanja njegovog formata |
| Flush/radnik | CP1 §10, §13, §19, §22–§24; CLAUDE grupe C/E/H |
| Compaction | CP1 §13, §20, §23.2–§24; CLAUDE grupe D/F/H |
| Inspect | CP1 §18.2, §25, SST-006 f/g/h; postojeći inspect dispečer |
| Testovi | CP1 §26, §28, zajednička pravila §29, FLS-001–006, CMP-001–005, Mitini redovi MDL-002, §30, Dodatak A |
| Predaja/provera | CP1 §31–§34; PI §21–§26; CLAUDE §8–§9 |

Čitaj ciljane odeljke preko `rg -n` i ograničenih opsega. `Checkpoint_2.md` je nacrt i ne dodaje CP1 funkcionalnost. Jezgro ipak ostaje po instanci i bez HTTP/env zavisnosti da bi moglo kasnije da se koristi po replici.

## 2. Stanje projekta na pregledanom commit-u

| Deo | Šta postoji | Šta nedostaje i kako utiče na Mitu |
|---|---|---|
| `internal/fsio` | Trajne fajl operacije i hook; stvarni kod/testovi | Koristi postojeće funkcije; ne pravi drugi I/O sloj |
| `internal/wal` | Format, koder/dekoder, read-only skener segmenta | Writer/rotacija nisu implementirani; flush još nema stvarnu rotaciju |
| `internal/record`, `internal/memtable`, `internal/engine` | Samo `doc.go` | Nema zajedničkog zapisa, immutable pogleda, brava, stanja ni oporavka |
| `internal/sstable` | Samo `doc.go` | Nema builder-a, iteratora ni punog validatora |
| `internal/manifest` | Samo `doc.go` | Ceo Mitin paket tek treba napraviti |
| `internal/engine/flush.go`, `compact.go` | Ne postoje | Mitina implementacija tek treba da se uklopi u Bokijev engine |
| `internal/httpapi` | Javni/admin API, tipovi rezultata/statusa, rokovi, greške | Consumer ugovori postoje, stvarni engine adapter još ne postoji |
| `internal/failpoint` | Katalog 21 imena i izvršavanje akcija | Katalog ne dokazuje da nedostajući storage kod zaista poziva hook-ove |
| `internal/stats` | Svi obavezni brojači i reset | Mita treba da ih pozove na stvarnim granicama |
| `cmd/dlsm` | Serve, healthcheck, inspect dispečer | `openEngine` vraća `errEngineUnavailable`; inspektori nisu registrovani |
| `test/harness` | Procesi, HTTP, failpoint, restart, čekanja, artefakti | Proveriti i dopuniti mali put za pokretanje CLI inspect-a |
| `test/scenarios/fls.go`, `cmp.go` | Stabilni ID-jevi | Svih 11 Mitinih tela je `NotImplemented` |
| `test/scenarios/mdl002*` | Fićina kampanja sa telom i oracle-ima | Čeka stvarni engine i proveru ugovora vlasnika |
| `test/model` | Samo `doc.go` | Nezavisni zajednički model je Bokijev zadatak |
| `FORMAT.md`, `DESIGN.md` | Pravila/odluke i WAL dokumentacija | Prazni odeljci `MANIFEST.json` i objavljivanja održavanja |

Relevantna istorija: `a52b009` WAL codec/scanner; `d3956bb` fsio; `f32abe7` runner 33 scenarija; `63b57f4` serve/healthcheck/inspect dispečer; `e0d9c1c` MDL-002; `de2231d` poslednji pregledani merge. Na toj osnovi nema implementacionog commita za Mitin storage deo.

### 2.1 Već izvršena početna provera

U prethodnom pregledu ovog commit-a u Linux kontejneru iz Go slike fiksirane u `Dockerfile` izvršeni su `gofmt -l .`, `go vet ./...`, `go test -race -count=1 ./...`: format izlaz prazan, ostalo exit 0. Storage paketi sa samo `doc.go` prijavljuju `[no test files]`. Ovo je istorijski rezultat osnove, **nije dokaz budućih izmena ni prolaza 33 CP1 scenarija**. Novi agent ponavlja relevantne provere nad svojim kodom.

## 3. Obim i postojeće tačke uklapanja

### 3.1 Fajlovi koje Mita implementira

| Oblast | Putanje | Napomena |
|---|---|---|
| Manifest | `internal/manifest/*.go`, testovi istog paketa | Imena novih fajlova izaberi prema odgovornostima, bez množenja sitnih slojeva |
| Održavanje | `internal/engine/flush.go`, `internal/engine/compact.go`, njihovi testovi | Zajednički radnik može imati jedan `maintenance.go` ako ga engine već nema; koordinator dodeljuje jednog pisca |
| Manifest inspect | `cmd/dlsm/inspect_manifest.go`, njegovi testovi | Mitin dodatak postojećem dispečeru |
| FLS scenariji | `test/scenarios/fls.go` i zasebna tela/helper-i | FLS-001–006; FLS-007 ostaje Paji |
| CMP scenariji | `test/scenarios/cmp.go` i zasebna tela/helper-i | CMP-001–005 |
| Dokumentacija | Mitini odeljci `DESIGN.md`, `FORMAT.md`, `AI_USAGE.md`, kontrolna lista ovog plana | Jedan agent/koordinator spaja izmene zajedničkih dokumenata |

Tuđi samostalni moduli ostaju vlasnicima. Male neophodne integracione izmene izdvajaju se: engine polja/pozivi uz Bokija, retry signal uz Paju, builder metapodaci uz Dimija, HTTP adapter/status/harness/runner uz Fiću. U izveštaju navedi vlasnika, potreban razlog i pogođene pozivaoce. To nije dozvola za preuzimanje njihovih celih komponenti.

### 3.2 Stvarni API koji već postoji

| Izvor | Koristi se ovako |
|---|---|
| [fsio.go](../../internal/fsio/fsio.go) | `CreateExclusive(path)`, `WriteFull(ctx,f,b,fp)`, `Sync(ctx,f,fp)`, `SyncDir(ctx,dir,fp)`, `RenameReplace(ctx,old,new,fp)`, `Remove(ctx,path,fp)`; `RenameNoReplace` je za nove SST/WAL fajlove |
| [wal/scan.go](../../internal/wal/scan.go) | `ScanSegment(path, fn) (ScanResult,error)`; korupcija može biti u `ScanResult.Status`, uz `err == nil`; `LastSequence == 0` za prazan segment |
| [stats.go](../../internal/stats/stats.go) | `*stats.Counters`, `Inc`, `Add`; koristi postojeće `FlushAttempts`, `FlushPublications`, `CompactionAttempts`, `CompactionPublications` |
| [failpoint/global.go](../../internal/failpoint/global.go) | `failpoint.Hit(ctx,name)`; procesni hook je već povezan sa fsio pri pokretanju |
| [httpapi/status.go](../../internal/httpapi/status.go) | `Maintenance.Flush(ctx) (FlushResult,error)`, `Compact(ctx) (CompactResult,error)`; `StatusSource.Status() StatusSnapshot` |
| [httpapi/store.go](../../internal/httpapi/store.go) | Greške sa `StorageIO() bool` ili `NotReady() bool`; klasifikacija preko `errors.As`, ne po tekstu |
| [cmd/dlsm/engine.go](../../cmd/dlsm/engine.go) | Predviđeno mesto konstruktora i adaptera; `EngineConfig` već predaje DataDir, NodeID, MemtableMaxBytes, Stats, Logger |
| [cmd/dlsm/inspect.go](../../cmd/dlsm/inspect.go) | `InspectFunc func(InspectRequest) int`; `registerInspector(inspectManifest, fn)` u `init` novog Mitinog fajla |
| [scenario.go](../../test/scenarios/scenario.go) | `RunFunc(context.Context,*Env) error`; `Env.Phase`, `OraclePassed`, `RecordID`, `RecordOperation`, `RecordModel` |

`httpapi.FlushResult`, `CompactResult` i `StatusSnapshot` su **imenovani tipovi paketa httpapi**. Engine ne može da zadovolji te potpise samo identično oblikovanim sopstvenim tipovima. Minimalan adapter u `cmd/dlsm` pretvara engine-native rezultate u postojeće HTTP tipove. Ne uvoditi import `httpapi`/`net/http` u engine radi prečice, niti prepisivati gotov handler.

Statusni `MaintenanceStatus` još nema polje reda automatskog compaction-a. Predlog imena je `autoCompactionQueued` (boolean), **predlog, ne postojeći API**. Jedna integraciona izmena mora obuhvatiti engine snapshot, `internal/httpapi/status.go`, nezavisni `test/harness/admin.go`, pogođene JSON testove i `DESIGN.md`.

Runner test `cmd/dlsm-tests/main_test.go`, `TestFullSuiteHasAnEntryPerID`, trenutno ima spisak implementiranih scenarija samo sa MDL-002. Kada dodaš stvarno telo FLS/CMP scenarija, ažuriraj i tu povezanu pretpostavku. Ne briši proveru faze ni neuspeha.

### 3.3 Predaja između vlasnika — popuniti stvarnim simbolima

| Vlasnik | Šta Mita prima | Šta Mita daje | Uslov za početak integracije |
|---|---|---|---|
| Boki | Engine instancu, brave, immutable zapise/max seq/WAL ID-jeve, aktivni par, objavu pogleda/statusa, fatalnu grešku i signal promene stanja | Manifest load/validation, ID allocator, klasifikaciju, flush/compact metode | Poznati potpisi, lock ownership i redosled startup-a; bez duplog engine tipa |
| Paja | Rotaciju koja ostavlja važeći novi aktivni par; proverene max sequence po segmentu; novi retry trigger pri ulasku u backpressure | Posle objave povlačenje immutable i buđenje pisaca; pokrivenost segmenata | Rotacija se može pozvati iz održavanja bez ponovnog uzimanja engine brave |
| Dimi | Streaming builder sa expected n, Finalize, uređeni iterator, potpuni validator i metapodaci tabele | tableId, sortirane zapise/tombstone, expected n, manifest stavke | Jasno šta Finalize već radi (Sync/rename/dir Sync), ko zatvara reader-e i kako izlaze greške |
| Fića | HTTP ugovore, stats, failpoint, harness, izveštaje i dispatch | Engine rezultate/status, inspect registraciju, scenarije, potvrdu MDL-002 pretpostavki | Adapter i dodatno status polje usklađeni; CLI inspect dostupan harness-u |

Ne izmišljaj postojeće `engine.Open`, `sstable.NewBuilder` ili druge potpise: na osnovi iz §2 ne postoje. Pre kodiranja koordinator napiše tačne dogovorene potpise u `DESIGN.md` i podeli ih agentima. Koristi već pristigli kod ako postoji. Predlozi iz ovog plana postaju odluke tek kada su povezani sa stvarnim pozivaocima.

### 3.4 Šta uraditi ako zavisnosti još ne postoje

Samostalno završiti šemu/strukturnu validaciju manifesta, protokol objave, alokator, klasifikaciju, njihove unit testove i dokumentaciju. Punu SST validaciju/inspect označiti kao čekanje Dimijevog validatora; flush/compaction integraciju kao čekanje odgovarajućih engine/rotation/builder ugovora. Test double sme služiti uskom unit testu protokola, ali nikada produkcionoj zameni ni prolazu CP1 scenarija.

Za svako čekanje zapiši: zadatak, nedostajući paket/simbol, traženi ulaz/izlaz i lock/lifetime ugovor, vlasnika, šta je provereno bez njega i prvu komandu posle spajanja. Nastavi ostale spremne zadatke. Ako svi preostali koraci zavise od tuđeg koda, predaj konkretan delimično završen rezultat i ovu listu; nemoj tvrditi da je ceo Mitin deo gotov.

### 3.5 Tačan rezultat ručnih operacija

HTTP omotač već postoji; engine/adapter daje stvarne vrednosti. Uspeh je HTTP200. Obavezni oblici iz CP1 §23 su:

```json
{"protocolVersion":1,"status":"OK","operation":"FLUSH","result":"PUBLISHED","targetSequence":42,"publishedTableIds":[11],"manifestGeneration":8,"flushedThroughSequence":47}
```

```json
{"protocolVersion":1,"status":"OK","operation":"COMPACTION","result":"PUBLISHED","inputTableIds":[4,7],"outputTableId":12,"manifestGeneration":9}
```

Brojevi su ilustracija, ne test fixture ID-jevi. Flush NO_OP: `result:"NO_OP"`, `publishedTableIds:[]`, isti manifest generation/H. Compact NO_OP: `result:"NO_OP"`, `inputTableIds:[]` ili jedan viđeni ID, `outputTableId:null`, ista generation. Nema `omitempty` na obaveznim poljima. `maintenance.targetSequence` u statusu je null van FLUSH; to je drugi kontekst od obaveznog broja targetSequence u uspešnom flush odgovoru.

Postojeći handler obrađuje prazno telo/`{}`, zaglavlja, HTTP500 STORAGE_IO, 503 NODE_NOT_READY i 504 DEADLINE_EXCEEDED. Tim koristi serijalizaciju bez 409. Rok zahteva je 100–10000 ms, podrazumevano 5000. Greška storage operacije koja istovremeno prebaci engine u FAILED vraća STORAGE_IO tom zahtevu; kasniji zahtevi dobijaju NODE_NOT_READY. Koristi postojeće klasifikovanje grešaka, bez preuzimanja HTTP posla u engine.

Konkretan postojeći error ugovor: `StorageIO() bool == true` → 500 STORAGE_IO; `NotReady() bool == true` → 503 NODE_NOT_READY; `context.DeadlineExceeded`/`context.Canceled` → 504. Redosled je storage → not-ready → context → INTERNAL_ERROR. Sirovi `*fs.PathError`, `*os.LinkError` i `*os.SyscallError` već su storage greške; sopstvena greška validacije/čitanja tokom zahteva mora dobiti odgovarajući marker ili sačuvani prepoznatljivi uzrok. Adapter čuva error/wrapping (`Unwrap`/`%w` kada obavija); tekst "STORAGE_IO" u običnom error-u ne ispunjava ugovor. Stabilna fatalna kategorija i javni HTTP kod imaju različite uloge.

## 4. Pravila ispravnosti koja važe za sve agente

1. Samo manifest određuje objavljene SSTable (I4). Orphan nije živa tabela, čak ni kada je potpuno ispravan.
2. Trajan izlaz prethodi trajnoj referenci na njega: SST Sync → rename → Sync sst direktorijuma → manifest protokol → runtime pogled → cleanup.
3. Manifest je kompletan snimak. Jedna objava povećava generation za 1; inicijalizacija je generation 0; `NO_OP` ništa ne objavljuje.
4. `H = flushedThroughSequence` čuva efekat svih važećih trajnih mutacija do H; rupe u sequence su dozvoljene. Prepisani istorijski zapisi ne moraju opstati kao zasebni SST zapisi.
5. Samo FIFO flush pomera H. Compaction ga preuzima iz najnovijeg manifesta i ne menja.
6. Tombstone je puna verzija: ulazi u SSTable, indeks/Bloom i compaction izlaz (I3/I8). Prazan PUT nije DELETE.
7. Referencirane tabele se potpuno validiraju pre čišćenja/READY. Korupcija se ne prevodi u odsustvo ili popravku (I7/I9).
8. Nijedan zaštitni WAL/SST ulaz ne briše se pre trajne objave zamene. Sopstveni neobjavljeni izlaz sme se očistiti kada je dokazano da ga merodavni manifest ne referencira.
9. Jedan alokator tableId po instanci; ID i sequence nisu isto. Rezervisani ID se u istom procesu ne vraća posle neuspeha; overflow ne sme da napravi negativan broj ili ponovnu upotrebu.
10. Sve storage promene idu kroz postojeći fsio; čitanja kroz os/reader. Neuspeo Sync se ne ponavlja da bi isti pokušaj postao uspešan.
11. Brave: maintenance → engine. Skupa izgradnja je van engine write lock-a. GET/SCAN u timskoj osnovi drže read lock do kraja; nema potrebe za novim refcount sistemom.
12. Admin status/health/failpoint ne čekaju engine/maintenance brave. Snapshot se objavljuje konzistentno pre relevantnog hook-a.
13. Jedan worker obrađuje održavanje. Slanje wake signala pod engine bravom je neblokirajuće. Rok važi i dok ručni poziv čeka posao; napušten klijent ne sme blokirati worker pri predaji rezultata.
14. Engine ne čita env i nema globalno skladišno stanje. Konfiguracija, brave, pogled, alokatori i brojači pripadaju instanci.
15. Nema gotove baze/LSM/WAL/SST/Bloom biblioteke, gob-a, cache-a, brisanja tombstone-a, leveled compaction-a, CP2 replikacije ili novih zavisnosti.
16. Oracle je nezavisan od produkcionog storage koda. `test/scenarios/imports_test.go` zabranjuje uvoz engine/wal/memtable/sstable/manifest/record/fsio; nemoj ukloniti tu proveru.

### 4.1 Precizno razdvajanje neuspeha

| Trenutak neuspeha | Stanje i obaveza |
|---|---|
| Pisanje/sinhronizacija/finalizacija SST pre manifesta | Pokušaj održavanja propada; READY prema odluci tima; stari manifest i zaštitni izvori ostaju |
| Temp manifest write/Sync/Close ili rename nije uspeo | Stari manifest ostaje merodavan; STORAGE_IO; novi pokušaj je poseban posao |
| Rename manifesta uspeo, Sync lsm direktorijuma nije potvrdio uspeh | FAILED; bez brisanja ulaza i bez objave novog runtime pogleda; restart sme videti kompletan stari ili kompletan novi manifest |
| Greška brisanja ili Sync posle brisanja zastarelih fajlova | Objavljeni manifest i pogled ostaju važeći; prijaviti grešku/zaostalo čišćenje, ne raditi rollback niti ponovnu objavu iste operacije |
| Novi WAL pri ručnoj rotaciji ne može da se finalizuje | Pajina/Bokijeva politika je FAILED, stari par ostaje uparen, zahtev dobija STORAGE_IO |
| Compaction ulazi više ne odgovaraju | Bez zastarele objave; izlaz orphan; ponovni izbor unutar roka ili kasniji automatski posao, bez FAILED zbog same promene ulaza |

Politiku odgovora na cleanup grešku zabeležiti u DESIGN uz §19.2 korak 13 / §20.4 korak 10: neuspeh čišćenja ne poništava već izvršenu objavu. Ne izmišljati novi status kôd ili tretirati objavljeni izlaz kao neuspešan kandidat.

**Ova tabela opisuje održavanje već spremnog mehanizma.** Tokom inicijalizacije/oporavka važi §21.4: I/O greška u startup koracima 2–14 vodi u FAILED, nikad READY. Pri pravljenju početnog manifesta generacije 0 stari manifest možda uopšte ne postoji. Publisher prijavljuje fazu i uzrok, a lifecycle politiku određuje pozivalac u konkretnom startup ili runtime toku. Ovo uključuje startup cleanup, koji nije dozvoljeno tretirati kao uspešan oporavak uz prećutanu grešku.

## 5. Multi-agent raspored i pravila koordinacije

### 5.1 Najviše četiri istovremena izvršioca

Koordinator + tri podagenta. Isti raspored radi i sa manje agenata, samo sekvencijalno. Koristi dostupni model; plan ne zahteva poseban naziv ili skuplji model. Agenti predstavljaju radne uloge za **Mitin deo**, ne preuzimaju identitet/odgovornosti drugih članova tima.

| Uloga | Odgovornost | Dozvoljeni upisi |
|---|---|---|
| Koordinator | Aktuelna mapa, interfejsi, engine povezivanje, radnik, zajedničke izmene, finalne provere i dokumenti | Unapred najavljeni zajednički fajlovi; registri scenarija; DESIGN/FORMAT/AI_USAGE; adapter/status integracija |
| Agent A — manifest | Šema, publisher, alokator, klasifikacija, unit testovi; kasnije inspect | `internal/manifest/*`; inspect fajlovi tek kada mu koordinator dodeli |
| Agent B — održavanje | Flush i njegovi testovi; zatim compaction i njegovi testovi | `internal/engine/flush.go`, `compact.go` i zasebni testovi; bez samovoljne izmene engine.go/state.go |
| Agent C — scenariji/review | Nezavisni fizički/logički oracle-i, FLS/CMP tela; review granica trajnosti | Unapred dodeljeni novi test/scenarios fajlovi; tokom review-a samo čita |

Koordinator može ponovo raspodeliti uloge po fazi. Agent A ne piše publisher dok koordinator menja isti fajl. Dva agenta ne menjaju isti paketni ugovor ili isti helper pod različitim imenima. Zajednički registar `fls.go` sadrži i Pajin scenario: samo koordinator menja relevantne redove, FLS-007 se ne dira.

**Engine paket uvek ima jednog implementacionog pisca u datom trenutku.** Koordinator najpre završi M4/potrebna zajednička engine polja, proveri kompilaciju i izričito preda ceo engine paket Agentu B. Tek tada B piše flush, pa compaction; koordinator za to vreme radi dokumente/adapter van engine paketa. Nova izmena zajedničkog engine ugovora ponovo zahteva predaju vlasništva. Različita imena fajlova nisu zaštita od paralelno neusaglašenih tipova i brava.

Isto važi za `cmd/dlsm`: Agent A može pisati inspect tek po dogovorenoj predaji; koordinator tada ne menja adapter ni druge simbole tog paketa. Tokom B-ovog rada root ne menja engine status/auto trigger; te izmene delegira B-u ili preuzima paket nakon njegove predaje. Paralelno čitanje/review je dozvoljeno.

### 5.2 Talasi rada

| Talas | Koordinator | Agent A | Agent B | Agent C | Uslov prelaska |
|---|---|---|---|---|---|
| 0 — orijentacija | Git, izvori, vlasništvo, lista stvarnih/odsutnih API | Provera manifest pravila | Provera engine/rotation/SST ugovora | Provera scenarija/harness-a | Jedna usaglašena mapa; nema paralelno izmišljenih tipova |
| 1 — samostalna osnova | Ugovori i docs, kategorije grešaka | M1–M3 | Review protokola/brava; bez pisanja nedostajućeg tuđeg engine-a | Unit/test matrica i konkretna tela samo gde je put izvršiv | Manifest paket se samostalno gradi i uske provere prolaze |
| 2 — flush | Prvo M4 i engine povezivanje, zatim predaja engine paketa B i rad van tog paketa | M7 inspect kad SST validator postoji | M5 flush tek posle predaje završenog M4 | FLS-001, pa FLS-002–006 uz stvarne zavisnosti | Flush rezultat, disk stanje, retry i rokovi dokazani |
| 3 — compaction | Spoljne status/adapter veze uz predaju cmd/dlsm paketa; engine samo čita dok B piše | Review objave/ID-ja, zatim uske dopune svog paketa | M6 compaction, engine status/auto trigger veze | CMP-001–005 | Merge, tombstone, publikacija, cleanup i trka dokazani |
| 4 — završetak | M9 integracija, izveštaji i finalni diff | Nezavisni review trajnosti | Ispravke u svojim fajlovima | Review oracle-a i MDL-002 veza | Definition of done iz §11, ili precizna lista spoljnih zavisnosti |

Početak svakog talasa zahteva stvarne preduslove, ne proteklo vreme. Ako Boki/Dimi/Paja nisu predali API, Agent B radi review/pripremu ugovora, a ne lažni engine. Ne pokreći sve scenarije dok se paket još ne kompajlira ili svi znaju da čvor ne može dostići READY.

M9 je **kontinuirano povezivanje**, ne zadatak koji čeka da M8 već prođe: stvarni constructor/adapter i relevantni status moraju biti povezani pre prvog FLS/CMP procesnog testa; inspect put pre prvog scenarija koji ga koristi; runner evidencija uz svako dodato telo. Talas 4 završava preostali review, dokumentaciju i zbirne dokaze.

### 5.3 Nalog svakom podagentu

Koordinator u poruci popunjava ovaj obrazac:

```text
Uloga: <A/B/C>, zadatak <M-ID>, radni direktorijum i commit: <...>.
Pročitaj CLAUDE.md, mita.md, ovaj plan §<...> i izvorne CP1 odeljke <...>.
Preduslovi/tačni postojeći potpisi: <...>; predlozi koji još nisu usvojeni: <...>.
Smeš menjati samo: <eksplicitne putanje>. Zajedničke fajlove uređuje koordinator.
Završi: <konkretno ponašanje i oracle>. Obavezne provere: <komande>.
Ako otkriješ potreban tuđi zahvat, pošalji koordinatoru tačan ugovor/diff predlog;
ne implementiraj ceo tuđi modul. Ne prepisuj izmene drugih agenata.
Vrati: fajlove, javne potpise, dokaz testa sa exit kodom, preostale zavisnosti,
granicu trajnosti, ishode pada pre/posle nje i rizike. Bez tvrdnji bez dokaza.
```

Agent A dodatno dobija zabranu objave runtime pogleda iz manifest paketa i zahtev da razlikuje grešku pre/posle rename-a. Agent B dobija zabranu direktnog čekanja javnog Flush/Compact poziva na mutex bez roka. Agent C dobija zabranu produkcionih storage importa i promene oracle-a da bi se prilagodio pogrešnom kodu.

### 5.4 Rad u zajedničkom checkout-u

- Svi agenti vide iste fajlove: različiti agenti ne rade `git switch`, `pull`, commit ni cherry-pick dok drugi pišu. Git i integraciju vodi koordinator.
- Svaki fajl ima jednog pisca u jednom trenutku. Pre predaje promene interfejsa obavesti sve potrošače; čitanje/review sme paralelno.
- U engine paketu je granica vlasništva ceo paket, po pravilu iz §5.1. U test/scenarios samo Agent C uvodi nove zajedničke helper-e; koordinator menja registre tek na dogovorenoj predaji i bez istovremenog menjanja tih fajlova.
- Agenti vrate izmene u svom obimu; koordinator proveri `git diff`, spoji pozivaoce i proveri kompilaciju pre sledećeg talasa. Ne prihvata nekompajlirajuće prazne funkcije samo da bi rezervisao mesto.
- Rad u zasebnim worktree-ovima koristi samo ako stvarno pomaže; isti task/branch ne otvaraj dva puta. Dogovoreni ugovori moraju prvo biti dostupni svakoj grani. Bez automatskog prepisivanja konflikata izborom cele strane.
- Ne pokretati paralelno `dbctl build`, `reset`, servisne scenarije i izgradnju istih lokalnih image tagova. Koordinator serijalizuje integracione komande. Uski unit testovi nezavisnih paketa mogu paralelno ako ne dele globalni fsio hook u istom procesu.
- U unit testovima koji menjaju `fsio.SetHook` ili globalni failpoint registry nemoj koristiti `t.Parallel`; vrati stanje kroz cleanup.

## 6. Radni paketi sa kriterijumima prihvatanja

Svi nazivi budućih funkcija/fajlova u ovom odeljku su predlozi organizacije, ne tvrdnja da API već postoji. Jedan radni paket završava se kodom, pripadajućim proverama i dokumentacijom; scenariji se razvijaju uz funkcionalnost.

Pokrivenost celog originalnog `mita.md`, da nijedna stavka ne ostane između agenata:

| Zadatak u mita.md | Ovde |
|---|---|
| 0 — interfejsi/P0.18 | M0 i §12 |
| 1 — manifest/FORMAT/DESIGN | M1, M2, M7, M9 |
| 2 — allocator/klasifikacija | M3 |
| 3 — flush/radnik/ručni poziv | M4, M5 |
| 4 — pokriveni WAL | M5 koraci 12–13 |
| 5 — compaction/auto/manual | M6 |
| 6 — status/brojači/rokovi | M4, M9, §3.5 |
| 7 — inspect manifest | M7 |
| 8 — hook-ovi/MDL priprema | M2/M5/M6, §7.5–§7.6, M9 |
| 9 — svih 11 scenarija | M8, §7–§9 |
| 10 — čitanje/odbrana | §1.1, §12 |

### M0 — usaglašeni ugovori i mapa pozivalaca

**Preduslov:** pregled aktuelnog main-a. **Vlasnik izvršenja:** koordinator.

1. Pretraži postojeće definicije i sve pozivaoce (`rg`), proveri novopristigle grane/izmene i ažuriraj §2.
2. Popuni tabelu §3.3 stvarnim simbolima i odgovornostima za lock/Close/Sync. Dogovori record/iterator ugovor bez novog duplog tipa zapisa.
3. Odredi minimalan povratni signal manifest publish-a koji kaže da li je rename već uspeo, uz originalni error. Može jednostavan rezultat ili tipizirana greška; ne treba opšti framework. Isti signal važi za stvarni I/O i injected I/O.
4. Odredi vlasništvo worker lifecycle-a, shutdown-a i status snapshot-a. Poslovi i brojila su po engine instanci.
5. Potvrdi kako se u engine-u predstavljaju skup WAL-ova oporavljene immutable generacije i njihovi provereni max sequence.
6. Zapiši mala neophodna integraciona proširenja: HTTP adapter, queued status, CLI inspect poziv iz harness-a, runner test, MDL-002 redovi.

**Gotovo kada:** drugi agent može da implementira svoj paket bez izmišljanja tuđih simbola, a nedostajuće zavisnosti imaju preciznu predaju. Sam dogovor nije implementacija M1–M9.

### M1 — manifest šema i validacija strukture

**Preduslov:** fsio postoji; za strukturni deo ne treba SST kod. **Upisi:** `internal/manifest`, FORMAT; zajedničke dokumente spaja koordinator.

Manifest polja: `formatVersion`, `generation`, `nextTableId`, `flushedThroughSequence`, `sstables`. Svaka stavka: `tableId`, `file`, `minKey`, `maxKey`, `minSequence`, `maxSequence`, `entryCount`, `sizeBytes`.

- Sačuvaj celobrojne vrednosti kao `int64`, ne preko `float64`/`map[string]any`. JSON imena su tačno propisana; Go nazivi razdvajaju manifest generation od ostalih generation-a.
- Obavezna polja dekodiraj tako da missing/null nisu nule/prazan niz: wire pokazivači, pa validirani tip. Koristi ceo `json.Unmarshal` da dodatni JSON iza objekta bude odbijen. `sstables: []` je validno, nedostajuće ili null nije.
- `formatVersion == 1`; generation i H nenegativni u dokumentovanom int64 opsegu; `tableId`/`nextTableId` u 1..MaxInt64; nextTableId veći od svakog objavljenog tableId.
- Naziv je basename `sst-<20 decimalnih cifara>.sst` i mora odgovarati tableId. Odbij putanju, traversal, neodgovarajući ID i duplikat ID-ja ili fajla.
- Ključevi su 1–128 ASCII znakova `[A-Za-z0-9._~-]`, uključujući važeće `.` i `..`; `minKey <= maxKey` po bajtovima; `1 <= minSequence <= maxSequence <= H`. Ilustrativni primer sa dvotačkom u dokumentu nije razlog da se proširi normativni alfabet. EntryCount i sizeBytes moraju imati smislene pozitivne granice za nepraznu SSTable, dokumentovane u FORMAT i kasnije proverene prema stvarnoj tabeli.
- Početni manifest je version 1/generation 0/nextTableId 1/H 0/[]; pravo da ga stvori ima Bokijeva potvrđena nova baza po §14.2. Manifest paket ne pretvara nedostajući MANIFEST u novu bazu.
- Ne zaključuj da je svaka istorijska mutacija do H fizički prisutna: novija verzija istog ključa zamenjuje stariju. Ne nameći nedokumentovanu jednakost H i broja zapisa.
- Stabilne kategorije su tačno `MANIFEST_INVALID` za neispravnu strukturu/vrednosti, `REFERENCED_FILE_MISSING` za nedostajuću referenciranu tabelu i `MANIFEST_TABLE_MISMATCH` za deklaraciju koja protivreči validnoj SSTable. Ista kategorija ide u `lastFatalError.code` i log `category`, uz polje, relativni fajl/tableId i razlog. Propagiraj SST kategoriju kad je greška u referenciranom sadržaju. Obična I/O greška čitanja nije automatski neispravan JSON. Poruke ne izlažu apsolutne putanje kroz HTTP.

**Unit provere:** validan prazan/pun JSON; svako missing/null obavezno polje; dodatni sadržaj; pogrešan tip/razlomak/opseg/verzija; ID duplikat; naziv/ID/putanja; sekvence/ključevi; broj veći od 2^53 bez gubitka preciznosti; izvorna kategorija greške. Predlozi strožeg parser-a za nepropisane slučajeve moraju biti jasno označeni, ne razlog za novi parser framework.

**Gotovo kada:** validator i FORMAT opisuju iste granice i svi ovi testovi prolaze. Puna §18.2 validacija nije gotova dok M7 ne poveže Dimijev validator.

### M2 — atomsko objavljivanje manifesta

**Preduslov:** M1; **Upisi:** isti manifest paket, uski testovi.

1. Kandidat nastaje iz najnovijeg validiranog stanja pod zaštitom engine objave. Normalna objava je generation+1; inicijalizacija je poseban poziv za generation 0.
2. Validiraj kandidata pre menjanja konačnog fajla. `nextTableId` obuhvata sve do tada rezervisane ID-jeve, uključujući napuštene pokušaje.
3. Za retry iste generacije ukloni samo odgovarajući napušteni `lsm/tmp/MANIFEST-<20 cifara>.tmp`; `fs.ErrNotExist` je bezopasan. Samo serijalizovan vlasnik publikacije sme to raditi.
4. `fsio.CreateExclusive` → kodiranje/upis svih bajtova → `fsio.Sync` → provereno zatvaranje. Ako postoji buffer, Flush prethodi Sync; najjednostavnije je kompletan JSON bafer i postojeći WriteFull.
5. `fsio.RenameReplace(..., "manifest.after-temp-sync.before-rename")`.
6. `fsio.SyncDir(...lsm..., "manifest.after-rename.before-directory-sync")`.
7. Tek potpuni uspeh dozvoljava engine-u zamenu pogleda. Manifest paket sam ne povlači MemTable, ne briše WAL/SST ulaze i ne postavlja READY.
8. Na svakom error putu vrati originalni uzrok i informaciju o dostignutoj granici; nema grananja na `fsio.ErrInjected` u produkcionom toku. Posle uspešnog rename-a i neuspešnog directory sync-a ne uklanjaj novu SST kao orphan: disk manifest možda već referencira nju.

**Unit provere:** stari fajl ostaje čitav na pre-rename I/O; oba hook-a dostignuta tek posle imenovanog koraka; post-rename I/O prijavljuje neizvesnu objavu; nije prijavljen uspeh pre dir Sync; retry istog tmp imena radi; generacija se ne troši pre objave; cleanup ulaza se ne poziva iz paketa. Crash dokaz daju FLS-005/006 i odgovarajući MDL-002 redovi nad pravim procesom.

### M3 — tableId alokator i klasifikacija

**Preduslov:** M1; **Upisi:** manifest paket; recovery poziv kasnije povezuje Boki/koordinator.

Pre ikakvog brisanja izračunaj `max(manifest.nextTableId, 1 + najveći sintaksno važeći tableId u sst/ ili tmp/)`; bez ID-ja drugi član je 1. Prepoznaj tačno finalna i privremena SST imena sa 20 cifara; WAL ID i manifest generation nisu tableId. Sadržaj orphan fajla ne mora biti validan da bi njegov sintaksno validan ID sprečio sudar.

Alokator je sinhronizovan po instanci i zajednički flush-u/compaction-u. Rezervacija povećava runtime next čak kada se izlaz kasnije odbaci. Overflow proveri **pre** aritmetike/kreiranja fajla. Iako nextTableId=MaxInt64 može biti dekodiran, rezervacija tog broja ne sme ostaviti nepredstavljiv sledeći ID; potrebna je izričita exhaustion greška i dogovorena fatalna kategorija, bez uint64 zaobilaženja granica.

Klasifikacija vraća referencirane SST, privremene fajlove i orphan SST deterministički; sama ne usvaja fajlove u manifest. Validacija merodavnog manifesta i svih referenciranih tabela prethodi fizičkom cleanup-u. Prepoznaj i privremena imena drugih vlasnika po dogovorenom rasporedu, bez mešanja njihovih alokatora. Neprepoznata imena/neočekivane objekte ne briši heuristički; ponašanje dokumentuj sa recovery vlasnikom. Nikad ne prati putanju van DataDir.

**Unit provere:** prazan disk dodeli 1; visok orphan/temp ID podigne next; manifest.next veći od svih fajlova ostaje; rupa je dozvoljena; neispravno ime se ne računa kao drugi namespace; paralelne rezervacije jedinstvene; retry ne vraća broj; MaxInt64 bez wrap-a; referencirana tabela nikad orphan; klasifikacija ništa ne piše/briše.

### M4 — worker, rokovi i status održavanja

**Preduslov:** stvarni engine ugovori iz M0; **Vlasnik:** koordinator, uz review Agenta B.

- Jedna worker gorutina za oba posla; `maintenanceLock` serijalizuje ceo posao, zatim engine lock za hvatanje/objavu. Pomoćne funkcije koje već imaju bravu ne uzimaju je opet (`...Locked` konvencija).
- Wake kanal kapaciteta 1 i neblokirajući signal pod engine lock-om; stanje posla je izvor istine, signal samo budi. Jedan automatski compaction može biti queued/running; ne stavljati kopije istog zahteva.
- Ručni poziv se registruje za izvršenje uz očuvanje request context vrednosti za failpoint filtere. Čeka rezultat ili `ctx.Done()`; buffered completion kanal kapaciteta 1 ili close sprečava blokadu nakon 504. Posao koji je već prihvaćen može završiti i nakon isteka zahteva, prema §23; prekid čekanja nije rollback.
- Cilj flush-a/izbor compaction ulaza nastaje tek kada worker dobije mesto za održavanje i stabilan pogled, ne pri HTTP prijemu.
- Odredi kako se zahtevi čekanja čuvaju i otkazuju u okviru postojećeg engine stanja. Kanal za wake nije mesto na kome sme da nestane pojedinačni ručni zahtev. Bez nove gorutine koja zauvek čeka Mutex.Lock za svaki poziv.
- Posle pre-rename greške flush-a immutable ostaje, ali retry mora čekati novi trigger **posle greške**. Samo čitanje starog wake signala nije dokaz novog događaja. Najmanji predlog: pod istom zaštitom pri objavi neuspeha poništi staru pending dozvolu; novi kvalifikujući događaj je ponovo postavlja, a worker proverava dozvolu i kada u kanalu zatekne stari token. Ako postojeći engine koristi ekvivalentni brojač/epohu, koristi njega. Ovo je predlog interne realizacije; dokumentuj/testiraj stvarno rešenje. Nemoj se osloniti na `time.Sleep`, busy retry ili naivno pražnjenje kanala koje može izgubiti nov signal.
- Objavi operation/phase/target/input IDs konzistentno. Compaction CAPTURE i input IDs vidljivi su pre selection hook-a. Status ne uzima engine/maintenance lock; stari snapshot se ne menja kroz deljene slice-ove.
- Phase vrednosti: IDLE, CAPTURE, WRITE_OUTPUT, SYNC_OUTPUT, FINALIZE_OUTPUT, PUBLISH_MANIFEST, RETIRE_INPUTS, CLEANUP. Ako je Sync/rename u Dimijevom Finalize, usaglasi obaveštavanje faze na stvarnoj granici; ne prikazuj izmišljeni redosled.
- `flushAttempts` na početku pokušaja jedne immutable; `compactionAttempts` kada izabran skup >=2 počne izgradnju; publications tek posle trajnog manifesta **i** zamene pogleda. NO_OP ne menja ove brojače.
- FAILED i Close bude čekaoce i sprečavaju nove poslove. Zatvaranje worker-a i kanala ima jednog vlasnika; nema double-close/leak. Trajnost ne zavisi od urednog Close-a.
- FAILED je terminalan i za već pokrenut posao: builder radi van engine brave, pa paralelna mutacija može u međuvremenu oboriti WAL. Pred publikaciju pod engine zaštitom ponovo proveri lifecycle; posao ne sme vratiti SERVING/READY, obrisati zaštitne izvore ili nastaviti objavu na osnovu starog zdravog snapshot-a. Zatvaranje ne dodaje nepropisani implicitni flush.

**Provere:** jedan posao u toku; deadline dok drugi posao stoji na PAUSE; completion posle odlaska klijenta ne visi; admin status radi tokom PAUSE; stari rotacioni signal ne ponavlja neuspeh, novi backpressure/ručni signal radi; FAILED budi čekaoce; pauziran builder + konkurentni fatalni WAL + release ne oživljava engine niti briše zaštitu; queued automatski posao vidljiv; reset brojača ne menja engine stanje. Testiraj ponašanje, ne broj privatnih kanala.

### M5 — flush, ručni cilj i bezbedan WAL cleanup

**Preduslovi:** M1–M4, Bokijeva immutable/view, Pajina rotacija/provereni segmenti, Dimijev builder. **Upisi:** `internal/engine/flush.go` i testovi.

Obavezni redosled CP1 §19.1:

1. Postoji važeći aktivni WAL/MemTable par.
2. Izabrana je najstarija nepromenljiva generacija, njen max sequence i tačan skup zaštitnih WAL ID-jeva.
3. Rezervisan nov tableId.
4. Streaming uređenih zapisa u tmp SST; jedan zadržani zapis po ključu, tombstone uključen.
5. Builder završava blokove, indeks, Bloom, footer i validaciju.
6. Sync kompletnog tmp SST.
7. Rename bez prepisivanja na konačno SST ime.
8. Sync `sst/`; sada je izlaz finalizovan, još nije objavljen.
9. Kandidat iz najnovijeg manifesta: sačuvaj postojeće tabele, dodaj novu, H pomeri kroz baš ovu FIFO generaciju.
10. M2 protokol objave manifesta.
11. Pod engine zaštitom zameni pogled, povuci immutable, objavi status, uvećaj publication i probudi pisce.
12. Ukloni samo segmente ove generacije čiji je provereni max valid sequence <= novom H. Aktivni segment uvek isključi.
13. Sync `wal/`; neuspeh cleanup-a ne poništava objavu.

Dimijev Finalize može već obuhvatiti korake 5–8. Proveri ugovor i izbegni duple Sync/rename/hook pozive. `flush.after-sstable-finalize.before-manifest` stoji posle koraka 8; `flush.after-manifest-publish.before-wal-delete` posle koraka 11, pre brisanja. Ne drži dodatni lock koji blokira admin posmatranje.

Ručni flush jednom hvata T = najveći mutation sequence u validiranim izvorima, uključujući tombstone i SST; 0 bez zapisa. Nemoj slepo uzeti nextSequence-1 jer brojevi mogu imati rupe. Ako H>=T: NO_OP, [] objavljenih ID-jeva, ista generacija. Inače prvo postojeća immutable, zatim rotacija aktivne ako cilj ostaje nepokriven, pa ponavljanje do H>=T. Kasnije mutacije ne pomeraju cilj; moguće je H>T. Izlaz navodi sve tabele koje je **ovaj poziv** objavio, po redosledu.

Na I/O pre manifest rename-a vrati STORAGE_IO, zadrži immutable/WAL i READY; ne ponavljaj unutar istog ručnog poziva. Novi pokušaj dobija novi tableId, čisti isti tmp manifest generation kada treba. Posle manifest rename-a i neuspešnog directory sync-a FAILED, bez uklanjanja zaštitnih izvora.

`wal.ScanSegment` sa `err == nil` ne garantuje VALID. U cleanup-u koristi već proverene metapodatke koje je vlasnik WAL-a dao; ne briši na osnovu delimično pročitanog korumpiranog segmenta. Prazni stari segmenti recovery-ja i aktivni prazan segment nisu ista kategorija.

**Gotovo kada:** FLS-001–006 mogu da dokažu odgovarajuće granice nad pravim procesom; dodatne provere pokrivaju fiksan T pod novim upisima, dve generacije jednog ručnog poziva, prazan aktivni WAL, više recovery segmenata, retry i timeout. Podržan je Pajin FLS-007, iako ga Mita ne preuzima.

### M6 — compaction, revalidacija i automatski okidač

**Preduslovi:** M1–M4, Dimijevi iteratori/builder/reader i engine pogled. **Upisi:** `internal/engine/compact.go` i testovi.

1. Pod stabilnim pogledom preuzmi sve trenutno objavljene tabele, ID+file+metapodatke.
2. Sa 0/1 tabelom ručni poziv je NO_OP: [] ili [jedini ID], outputTableId=null, ista generation, bez attempt/publication i bez započinjanja compaction posla. Za stvaran skup >=2 objavi CAPTURE/input status, pa dostigni selection hook.
3. Rezerviši nov tableId; kada počinje gradnja uvećaj compactionAttempts i radi streaming k-way merge izabranih iteratora. Za svaki najmanji ključ prikupi sve verzije, izaberi najveći sequence, emituj i tombstone, pomeri sve učesnike. Ne nadovezuj fajlove i ne koristi tableId kao svežinu.
4. Builder dobija expected n = zbir entryCount ulaza (proveri overflow); flush koristi broj zapisa immutable. Jedan izlaz, novi indeks/Bloom. Veći Bloom m od minimuma za izlazni unique count je dozvoljen po odluci tima.
5. Finalizuj SST: kompletan format/Sync/rename/Sync sst. Hook `compaction.after-output-finalize.before-manifest` je tek sada.
6. Pod engine/publication zaštitom ponovo preuzmi **najnoviji** manifest i proveri svaki izabrani tableId+očekivani file. Poređenje same generation nije dovoljno, a serijalizacija nije razlog da se provera izostavi.
7. Jedan kandidat uklanja tačno izabrane ulaze, dodaje izlaz, čuva ostale tabele i najnoviji H. Ako pretpostavke ne važe, nema objave; izlaz orphan, ponovni izbor kako §23.2 i timska serijalizacija nalažu.
8. Trajno objavi manifest, zameni pogled i uvećaj publication. Hook `compaction.after-manifest-publish.before-input-delete` je nakon te granice.
9. Po završetku starih čitalaca zatvori/ukloni stare ulaze, nikada aktuelnu neizabranu tabelu; Sync sst posle cleanup-a. Prati postojeći read-lock lifetime, bez nove upravljačke strukture za čitaoce.
10. Automatski okidač proverava >=4 objavljene tabele posle recovery/READY, svake objave i završetka posla; tačno jedan queued/running automatski posao, vidljiv u statusu. Ne zaboravi recovery koji počne sa >=4 tabelama.

**Gotovo kada:** CMP-001–005; dodatno 0/1 table NO_OP, auto prag 3/4, revalidacija koja čuva neizabrani dodatak u uskom testu, reader lifetime, greška iteratora/Close-a bez prerane objave i H nepromenjen. U osnovnoj serijalizaciji CMP-005 dozvoljava da flush čeka pa objavi posle compaction-a.

### M7 — puni validator i read-only inspect

**Preduslov:** M1 plus Dimijev stvarni validator; **Upisi:** manifest integracija i `cmd/dlsm/inspect_manifest.go`.

Validator potpuno čita svaku referenciranu SST strimovanjem, ne samo footer. Poredi tableId/header, min/max ključ i sequence, entryCount/footer i sizeBytes/stvarnu veličinu. Proverava se sadržaj blokova, checksum, redosled, indeks, Bloom i granice regiona kroz Dimijev kod. Kategorije DATA_BLOCK/INDEX/BLOOM/FOOTER/TRUNCATED_REGION i ostale dogovorene SST kategorije ostaju izvorne.

Register preko `registerInspector(inspectManifest, fn)` u sopstvenom fajlu. Ulaz je InspectRequest sa DataDir/Stdout/Stderr, bez target argumenta za manifest. Exit 0 za validno, 1 za korupciju/nedostajući objekat/nepodržanu verziju, 2 ostaje pogrešna upotreba dispečera. Izlaz po numeričkom tableId, sa jasnom kategorijom/poljem/fajlom greške.

Inspect ne preuzima LOCK, ne inicijalizuje engine, ne kreira direktorijume i ne čisti orphan/tmp. Dok servis radi, postojeći dbctl već pravi read-only snapshot; koristi ga. Proveri da ulazni direktorijum ostaje bajt-po-bajt nepromenjen pri uspehu i grešci, i da pregled radi nad read-only mount-om.

**Gotovo kada:** validan prazan/pun manifest exit0; SST-006 f/g/h daju nonzero; pogrešna SST oblast daje odgovarajuću kategoriju; izlaz determinističan; nijedan input fajl promenjen. Test dispečera ne slabi se radi registracije.

### M8 — 11 stvarnih scenarija

**Preduslov:** stvarni produkcioni tokovi koje scenario dodiruje; **Upisi:** zasebna tela u `test/scenarios`; registre ažurira koordinator. Detalji §7–§8.

Svaki scenario najpre ima precizan oracle i pada na nedostajućem ponašanju, pa se funkcionalnost dovršava. Testovi ne čekaju završetak svih produkcionih zadataka da bi počeli. Ne prihvataj PASSED samo zato što se očekivano desio `NotImplemented` ili engine nije READY.

### M9 — zajednička integracija, dokumentacija i završetak

**Preduslov:** stvarni tipovi/ponašanje za konkretan korak postoje; **Vlasnik:** koordinator uz predaju paketa. M9 se izvršava tokom M4–M8, a završava nakon njih. Prvi stvarni scenario već zahteva relevantan adapter/constructor/status i inspect put; ne čekati završene scenarije da bi se povezali njihovi preduslovi.

- Poveži stvarne engine-native rezultate sa postojećim HTTP odgovorima i statusom; proveri []/null/protocolVersion i greške. Ne uvodi drugačije javne kodove.
- Dovrši queued status kroz oba HTTP i harness tipa, runner implementirani spisak i minimalni harness inspect put.
- Proveri sedam Mitinih CRASH i dva manifest IO_ERROR reda u postojećem `mdl002_matrix.go`; pripreme i fizičke provere iz `mdl002.go`. Ne menjaj oznaku `agreeMita` u potvrđeno dok redovi nisu stvarno provereni/razmotreni; ne falsifikuj saglasnost drugih vlasnika.
- Dopuni FORMAT šemu, granice, primer validnog manifesta i verzije. Dopuni DESIGN protokole, brave, worker, retry, cleanup i I3/I4/I5/I7/I8/I9 veze sa kodom/testom. AI_USAGE navodi stvarne izvršene provere i ograničenja.
- Izvrši §9 proveru i §11 kontrolnu listu. Tuđi nedovršeni scenariji ostaju jasno prijavljeni; nije dozvoljeno menjati ih u SKIPPED ili slabiti runner radi zelenog skupa.

## 7. Testni ugovori i fizički dokazi

### 7.1 Zajednički obrazac svakog scenarija

U komentaru testa napiši sedam delova: početno stanje; operacije; hook/oštećenje; ishod klijenta; logički model posle restarta; fizičko/lifecycle stanje; invarijantu i granicu dokaza. Pročitaj ceo izvorni scenario u CP1 §29: tabela u ovom planu je operativni podsetnik, ne zamena normativnog teksta.

- Izolovan Subcase po granici/akciji; stvarni `dlsm serve` proces i trajni montirani test volumen.
- Deterministički request IDs/seed; vrednosti uključuju binarne bajtove i praznu vrednost; model ne uvozi produkcioni merge/codec.
- Potvrđeni PUT/DELETE ulaze u model; maintenance ne menja model. CRASH održavanja ne uvodi dvosmislenost logičkog sadržaja. Stari/novi manifest na rename granici oba moraju dati isti model.
- ID-jeve, H, generation i WAL skup uzmi iz statusa/inspect-a. Ne hardcode tableId=1/2/3 osim baš početne inicijalizacije kojoj to ugovor nalaže.
- Reset counters neposredno pre merenog intervala; proveri isti resetEpoch u poređenju unutar procesa. Posle restarta brojači i resetEpoch počinju ponovo, pa numerička epoha može opet biti 0; ne zahtevaj različit broj i ne oduzimaj brojače različitih procesa.
- Čekaj TRIGGERED ili dokazani CRASH/izlaz uz rok; bez sleep kao dokaza. CRASH očekuje prekinutu vezu/izlaz, ne HTTP uspeh.
- Tačan GET i uređen SCAN, plus status/manifest/WAL/SST/fajl oracle; log je dokaz konkretnog hook-a, ne zamena sadržaja.
- Bounded cleanup radi i posle neuspeha. Sačuvaj trace, seed, parametre, failpoint dokaz, manifest/status pre-posle i relevantne inspect izlaze kroz postojeći report sistem.

### 7.2 FLS-001–006

Osnovni predlog fixture-a za slučajeve gde izvorni scenario ne zahteva drugačije: čist čvor, prag dovoljno visok da priprema ne izazove neželjenu rotaciju, potvrđeni `PUT(alpha,A1)`, `PUT(beta,B1)`, `PUT(alpha,A2)`, `PUT(empty,[])`, `PUT(binary,B)`, `DELETE(beta)`, `DELETE(ghost)`. B su binarni bajtovi izvedeni iz seed-a. Nezavisni živi model je alpha=A2, empty=prazna vrednost, binary=B; beta i ghost odsutni. Obe DELETE mutacije ipak imaju sequence i fizičke tombstone zapise. Sačuvaj M/G/H/T i stvarne WAL/table ID-jeve pre aktiviranja greške. Ovaj fixture je predlog, ne produkcioni poseban slučaj.

| ID | Početno stanje i akcija | Obavezni dokaz |
|---|---|---|
| CP1-FLS-001 | Bez prethodne SST; PUT/prepisivanje/prazan PUT/DELETE; ručni flush, ponovljeni flush, restart | Prvi PUBLISHED, fiksan T, neprazni publishedTableIds, H>=T, nova tabela u manifestu, immutable povučena, pokriven WAL uklonjen ili COVERED_PENDING_DELETE; drugi NO_OP/[]/ista generation; posle reseta SST blokovi rastu pri čitanju i pre i posle restarta |
| CP1-FLS-002 | Dva izolovana pada: `sstable.after-write.before-sync`, `sstable.after-sync.before-rename` | Stari manifest M i zaštitni WAL; tmp izlaz nikad objavljen; recovery ga briše, temporaryFilesRemoved raste; svi potvrđeni bajtovi u modelu |
| CP1-FLS-003 | CRASH `flush.after-sstable-finalize.before-manifest` | Konačan validan SST postoji offline, nije u M; H nije pomeren; recovery briše orphan, orphanFilesRemoved raste; sledeći rezervisani ID preskače napušteni |
| CP1-FLS-004 | CRASH `flush.after-manifest-publish.before-wal-delete`; restart, čišćenje, drugi restart | Novi manifest i referenca na objavljeni izlaz; WAL replay samo seq>H; pokriven segment uklonjen, nepokriven ostaje dok ga kasniji flush ne pokrije; nema duplikata SCAN, oba restarta isti model |
| CP1-FLS-005 | IO_ERROR `manifest.after-temp-sync.before-rename`, zatim direktan retry i restart | HTTP500/STORAGE_IO, READY, stari M i zaštitni ulazi netaknuti; nema trenutnog background retry-ja; ponovni poziv bez restarta PUBLISHED, nov tableId, isti sledeći generation/temp naziv uspešno ponovo korišćen; posle uspešnog retry-ja restart i ponovo tačan GET/SCAN model |
| CP1-FLS-006 | Nezavisni CRASH i IO_ERROR `manifest.after-rename.before-directory-sync` | Prihvatljiv je tačno ceo stari ili ceo novi manifest, nikakva mešavina; oba daju isti model, nijedan zaštitni ulaz prerano obrisan; IO_ERROR daje STORAGE_IO i FAILED do restarta; ponovljeni restart stabilan |

FLS-004 mora imati i smislen slučaj WAL-a iznad H kada proverava selektivnost brisanja/replay-a. Šema samo potpuno pokrivenog WAL-a ne dokazuje da nepokriveni segment ostaje. Varijacije uključuju prag, raspored prepisivanja/delete, veličine/binarne vrednosti, recovery sa više segmenata i pojavljivanje hook-a; dozvoljene parametre preuzmi iz konkretnog §29 scenarija.

Kontrolisani FLS-004 suffix: pauziraj SST izgradnju prvog flush-a dok nova aktivna generacija već postoji; potvrdi nekoliko novih mutacija u aktivnoj; aktiviraj CRASH posle manifest objave i oslobodi prvu pauzu. Tako tačno znaš koji WAL ostaje iznad H. `walRecordsReplayed` broji stvarne važeće zapise iznad H, ne broj jedinstvenih ključeva. FLS-005 u izolovanom jednom-generation slučaju daje ukupno attempts +2/publications +1 posle neuspeha i uspešnog retry-ja; sačuvaj dokaz starog M/READY **pre** retry-ja, a posle uspeha proveri i restart. FLS-006 ne mora proizvesti obe fizičke alternative u istom Linux okruženju; mora prihvatiti samo tačno propisani kompletan stari ili novi manifest.

### 7.3 CMP-001–005

| ID | Početno stanje i akcija | Obavezni dokaz |
|---|---|---|
| CP1-CMP-001 | T1 alpha=A1,beta=B1,delta=D1; T2 alpha=A2,gamma=G2; T3 beta=B3,delta=D3,epsilon=E3; MemTable prazne; compact/restart | Tačno alpha=A2,beta=B3,delta=D3,epsilon=E3,gamma=G2 pre/posle/restart; svi izabrani ulazi u odgovoru, jedan izlaz, jedna zamena skupa; H isti; attempts/publications +1; validan SST sa jednim pobednikom po ključu |
| CP1-CMP-002 | Starija alpha/beta tabela, novija DELETE(alpha), DELETE(ghost), beta=B2 | Fizički izlaz ima oba tombstone-a, njihove Bloom ključeve i beta=B2, entryCount=3; logički odsustvo alpha/ghost pre/posle/restart; GET sam ne dokazuje zadržavanje tombstone-a |
| CP1-CMP-003 | CRASH `compaction.after-output-finalize.before-manifest` | Stari M/ulazi merodavni, izlaz validan orphan, recovery ga uklanja, nema publication za prekinut posao, H/model isti |
| CP1-CMP-004 | CRASH `compaction.after-manifest-publish.before-input-delete` | Novi manifest referencira izlaz, ne izabrane ulaze; stari fajlovi su orphan i čiste se; H isti, dva restarta/model, nikakvo vraćanje ulaza listanjem sst direktorijuma |
| CP1-CMP-005 | Dve objavljene tabele i newcomer=N u aktivnoj; PAUSE posle selection; asinhroni flush sa 10000ms rokom; release | Pre hook-a status ima COMPACTION/input IDs; oba zahteva završe, u osnovi prvo compact pa flush; finalni manifest sadrži oba izlaza, izabrani ulazi zamenjeni jednom; newcomer i stari model postoje i posle restarta |

Za CMP-005 sačekaj dokaz da je flush **poslat**, zatim release; ne čekaj njegov odgovor dok compaction drži maintenance mesto. Četiri tabele nisu dobar nekontrolisan fixture za ručni test sa tri ulaza jer mogu pokrenuti automatski posao. Varijacije broja/preklapanja tabela moraju kontrolisati auto trigger statusom/hook-om, bez produkcionog uslova po ID-ju testa.

U CMP-003 publication counter=0 posle restarta sam po sebi ne dokazuje granicu u prethodnom procesu: brojači se resetuju pokretanjem. Tačnost inkrementa dodatno proveri uskim testom ili PAUSE posmatranjem pre CRASH-a. CMP-004 crash test sam ne dokazuje životni vek aktivnog čitaoca; zato M6 ima zaseban kontrolisan reader-lifetime test. Uz CMP-001 proveri i ponovni manual compact sa jednom tabelom: NO_OP/null/ista generacija i brojači.

### 7.4 Stabilizacija oporavka u crash testovima

Timska osnova odmah posle READY zakazuje flush oporavljene immutable. Zato status posle restarta može legitimno pokazati noviji manifest i nestali stari WAL, iako je oporavak bio ispravan.

Za FLS-002/003/006 sa starim manifestom i FLS-004 sa nepokrivenim WAL-om:

1. Dok je proces posle CRASH-a zaustavljen, snimi/inspectuj manifest, WAL i relevantne SST/tmp fajlove; ne pokreći cleanup kroz inspect.
2. Restartuj isti volumen uz bootstrap PAUSE `sstable.after-write.before-sync` preko postojećeg `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64` mehanizma, sa dovoljno velikim ali ograničenim pauseTimeoutMs.
3. Čekaj READY i dokaz pauze, zatim proveri merodavnu recovery generation, replay/cleanup counters i preostale segmente. Ne čekaj hook ako izabrani manifest pokriva sve i nema recovery immutable — takva grana se proverava kao stanje bez nje.
4. Release; proveri završni model i sledeće objave/ID-jeve. Neobjavljena napuštena tabela nikad ne postaje objavljena samo zato što postoji.

FLS-006 dozvoljava stari ili novi kompletan manifest na granici rename-a; ako je novi zadržan, izlaz zaista jeste referenciran i ne tretira se kao orphan. Oracle grananje mora pratiti stvarni dozvoljeni manifest, ne pretpostaviti staru granu.

### 7.5 Hook matrica Mitinog koda

| Hook | Stvarna granica | Podržane akcije / zahtev |
|---|---|---|
| `manifest.after-temp-sync.before-rename` | Svi bajtovi kandidata i file Sync uspeli; pre fsio RenameReplace | PAUSE, CRASH, IO_ERROR; stari manifest ostaje |
| `manifest.after-rename.before-directory-sync` | Rename uspeo; pre fsio SyncDir(lsm) | PAUSE, CRASH, IO_ERROR; greška vodi FAILED |
| `flush.after-sstable-finalize.before-manifest` | SST file Sync/rename/dir Sync uspeli, kandidat još nije objavljen | PAUSE, CRASH |
| `flush.after-manifest-publish.before-wal-delete` | Trajan manifest i runtime pogled, WAL još postoji | PAUSE, CRASH |
| `compaction.after-selection.before-output` | Stabilni ulazi i odgovarajući status objavljeni, output gradnja nije počela | PAUSE, CRASH |
| `compaction.after-output-finalize.before-manifest` | Izlaz trajan, ulazi i dalje referencirani | PAUSE, CRASH |
| `compaction.after-manifest-publish.before-input-delete` | Izlaz objavljen/pogled zamenjen, ulazi još postoje | PAUSE, CRASH |

Tri `sstable.*` hook-a implementira Dimi, a Mitini scenariji ih koriste. Ne duplirati ih u flush/compaction pozivaocu. Svih sedam Mitinih imena već je u katalogu; potrebno je stvarno povezivanje, ne nova imena. IO_ERROR mora oboriti imenovanu stvarnu fsio operaciju kroz isti error put kao kvar diska.

### 7.6 MDL-002 i tuđi scenariji

Postojeća kampanja je u `test/scenarios/mdl002*`. Mita proverava svoje redove matrice, pripremu flush/compaction stanja, retry sa novim ID-jem, kategorije manifesta, fizičko staro/novo stanje i status tokom pauze. Celokupna kampanja i minimalni broj ciklusa ostaju Fićina odgovornost; ne praviti drugu implementaciju kampanje.

Manifest hook-ove kampanja doseže i flush-om i compaction-om prema seed-u: potvrditi oba puta, ne zaključiti da FLS-005 sam pokriva ceo publisher ugovor u kampanji. Minimum kampanje je 50 CRASH ciklusa sa pokrivenim obaveznim hook-ovima; osam IO_ERROR mapiranja su dodatne provere. Mitina dva manifest IO_ERROR reda su njihov podskup. Smanjena razvojna kampanja nije završni dokaz.

Obavezni integracioni dodiri: SST-006 f/g/h (referenca, neispravan manifest, mismatch), FLS-007 (backpressure), WAL-007/008 (oporavljeni segmenti i ponovljiv recovery), MDL-001 (logički model). Doprinos/podrška tim testovima ne prenosi vlasništvo njihovih celih implementacija na Mitu.

## 8. Harness i parametri — koristiti stvarne pomoćne funkcije

Postoje `Case.Subcase`, `Case.NewNode`, `Case.NewClient`, `Case.SaveArtifact`, `Case.Cleanup`; `harness.WaitReady`, `WaitFailed`, `WaitToken`, `WaitStatus`, `WaitExit`, dokaz crash-a; klijent ima Flush/Compact i asinhroni Send/Wait tok. Pre poziva pročitaj njihove **aktuelne potpise** u `test/harness`. Helper za očekivan HTTP500 vraća i nenil error i sirovi Result: proveri očekivani HTTP/code u Result umesto da ga odmah prijaviš kao neplanirani neuspeh setup-a.

Konkretne zamke postojećeg harness-a:

- `harness.Restart` startuje nov proces, ali ne čeka READY. Posle njega pozovi `WaitReady` sa novim kontekstom ograničenim na 20 s, unutar preostalog budžeta scenarija.
- Svaki Start/Restart dobija eksplicitan `StartOptions{TestMode:true, MemtableMaxBytes:..., BootstrapRules:...}`. Prazan BootstrapRules uklanja ranije bootstrap pravilo; ne pretpostavljaj da ga proces nasleđuje.
- `WaitToken` prihvata i RELEASED/EXHAUSTED. U PAUSE scenariju proveri baš `State == harness.TokenTriggered` pre konkurentne akcije, da istekla pauza ne glumi dokaz konkurentnosti.
- `harness.WaitCrash` proverava izlaz i CRASH log tačnog tokena. Samo „proces je nestao“ nije dovoljan dokaz hook-a.
- `raw.Expect(500, "STORAGE_IO")` koristi se za očekivani I/O neuspeh, uz proveru ostatka error omotača. Typed admin helper nije kompletan validator obaveznih polja.
- Eksplicitno proveri protocolVersion/status/operation/result i prisutnost obaveznih numeričkih polja; proveri [] naspram null. Go nulta vrednost nakon Decode može sakriti odsutno JSON polje. Za error proveri code/message/requestId/retryable/partitionId/epoch prema postojećem ugovoru.
- GET/SCAN vrednosti poredi kao bajtove uz posebno prisustvo ključa, ne kao istu nultu vrednost za odsutan i prazan PUT. Slučajne podatke pripremi pre konkurentnog dela; jedan generator pripada jednoj gorutini.

Asinhroni maintenance koristi postojeći `Send`, ne izmišljeni FlushAsync. Ilustracija toka (rukovanje svakim error-om dodaje autor scenarija):

```go
pending := client.Send(ctx, harness.Request{
    Port: harness.AdminPort,
    Method: "POST",
    Path: "/admin/v1/storage/flush",
    Op: "FLUSH",
    TimeoutMs: 10000,
})
// Proveri pending.WaitSent(ctx), zatim uspešan ReleaseFailpoint.
// Tek posle release-a pending.Wait() i kompletan oracle odgovora.
```

Port mora biti AdminPort, jer je nulta vrednost javni port. Za compaction putanja je `/admin/v1/storage/compact`, a postojeća trace oznaka `Op: "COMPACT"`. Za deterministički request filter rezerviši jedinstven ID po postojećem RequestIDs ugovoru i postavi RequestID; ne generiši nasumične ID-jeve niti ponavljaj već potrošen ID.

Na pregledanoj osnovi nema javnog harness `Inspector` helper-a ni getter-a za konfigurisan `DlsmBinary`. Minimalan dodatak za pokretanje `dlsm inspect` mora koristiti isti konfigurisani produkcioni binar, dozvoljeni snapshot/data dir, rok, stdout/stderr/exit code i evidenciju artefakta. Ne hardcode putanju `/usr/local/bin/dlsm` kao jedini mogući binar i ne zaobilazi `--dlsm-binary`. Koordinator izdvoji ovu malu integraciju uz Fiću; API naziv tek treba dogovoriti. Inspect se pokreće nad zaustavljenim procesom ili dokumentovanim snapshot-om, nikad kao race-prone zamena za snapshot živog diska.

FLS/CMP registri trenutno nemaju `Params`. Kada napišeš telo, dodaj `ParamSpec` samo za stvarno podržane varijacije iz tog scenarija i koristi postojeći params sistem (`test/scenarios/params.go`). Nemoj u dokumentaciju/komande unositi nepostojeći `--param memtable-max-bytes=...` dok tačan ključ nije deklarisan. Ne snižavaj obavezne MDL minimume da bi scenario stao u vreme.

## 9. Komande provere i očuvanje dokaza

Komande ispod su POSIX shell iz korena repozitorijuma, u okruženju koje podržava postojeći dbctl/Docker. Merodavno okruženje je Linux kontejner sa Go 1.26.5 iz fiksiranog Dockerfile-a. Windows host `go test` ne dokazuje directory Sync/rename semantiku. Na Windows-u koristi odgovarajući shell/Docker path mapping; ne menjaj dbctl samo radi lokalne shell konverzije putanja.

Budžeti iz PI §26.1: build sa toplim kešom 5 minuta, READY 20 sekundi, uobičajen scenario 90 sekundi, ceo CP1 skup 5 minuta. Puna MDL kampanja koristi budžet skupa prema timskom pravilu; nemoj produžavati rokove ili smanjivati obaveznu pokrivenost da bi sakrio deadlock. Svako čekanje mora imati uži smislen uslov i rok unutar ukupnog budžeta.

### 9.1 Redosled

```sh
./dbctl check
./dbctl build
./dbctl test checkpoint-1 --list
```

`check` obuhvata gofmt, vet i race testove. `build` proverava izgradnju obe projektne slike. Aktuelni `dbctl test` sam ponovo gradi `student-tests` sa produkcionim binarom; ne pretpostavljaj da koristi staru sliku. `up standalone` već postojeću sliku ne mora ponovo graditi, pa pre testiranja izmenjenog standalone servisa uradi build. `--list` mora ostati tačno 33 stabilna ID-ja; ne dodavati unit testove kao nove CP1 ID-jeve.

Za najraniji korak, dok manifest paket jedini ima novi kod, koristi uske `go test -race -count=1 ./internal/manifest` provere u istoj propisanoj Go/Linux slici, zatim proširi na pogođene pakete. Testovi koji menjaju globalni hook ne rade paralelno unutar istog procesa. Unit fixture-i mogu koristiti privremene direktorijume; ocenjeni CP1 scenariji koriste montiran trajni volumen kroz harness.

Jedan razvojni scenario:

```sh
./dbctl test checkpoint-1 --case CP1-FLS-001 --seed 12345 \
  --reports-dir reports/mita-development
```

### 9.2 Svih 11 Mitinih scenarija sa tri seed-a

Runner podržava ponovljeni `--case`; koristi tri poziva za tri seed-a. Jedan seed daje jedan izveštaj sa svim izabranim slučajevima:

```sh
for seed in 12345 67890 424242; do
  ./dbctl test checkpoint-1 --seed "$seed" \
    --case CP1-FLS-001 --case CP1-FLS-002 --case CP1-FLS-003 \
    --case CP1-FLS-004 --case CP1-FLS-005 --case CP1-FLS-006 \
    --case CP1-CMP-001 --case CP1-CMP-002 --case CP1-CMP-003 \
    --case CP1-CMP-004 --case CP1-CMP-005 \
    --reports-dir reports/mita-final || exit 1
done
```

Očekivanje je 11 PASSED stavki po izveštaju, ukupno 33 izvršavanja Mitinih scenarija; to **nije** svih 33 različitih timskih scenarija. `reports/mita-final/checkpoint-1-<seed>.json` mora imati tačan seed string, selectedCaseIds, trajanja i postojeće artefakte.

Važno: više pojedinačnih poziva istim seed-om i reports-dir prepisuje `checkpoint-1-<seed>.json`. Artefakti imaju runID, ali poslednji izveštaj ne predstavlja prethodne testove. Zato grupiši `--case` ili koristi odvojene direktorijume po fazi. Ne koristi `dbctl reset` pre čuvanja dokaza — briše nepratene reports i bazne volumene.

### 9.3 Integracija kada postoje tuđi delovi

```sh
./dbctl test checkpoint-1 --case CP1-MDL-002 --seed 12345 \
  --reports-dir reports/mita-mdl002
./dbctl test checkpoint-1 --seed 12345 --reports-dir reports/mita-integration
./dbctl smoke
```

Puni skup se pokreće kada je njegovo izvršavanje smisleno; ne tumači tuđi NotImplemented kao regresiju Mitinog koda, ali ga jasno navedi kao neuspešan/nedovršen skup. Za završnu timsku predaju ostaje standardni ugovor izveštaja u `reports/` po PI §25.3; gore navedeni poddirektorijumi čuvaju razvojne dokaze bez međusobnog prepisivanja.

Standalone/inspect put, nad odgovarajućim test volumenom:

```sh
./dbctl up standalone
./dbctl status
./dbctl inspect manifest
./dbctl inspect wal
./dbctl down
```

`down` čuva podatke. Ne koristi reset nad korisnikovim volumenom kao rutinski preduslov. Proveri i stvarni container crash/restart put: child-process scenario i unit test nisu sami dokaz svih Docker lifecycle osobina. Piši koje si puteve zaista izvršio.

## 10. Poznati raskoraci i pitanja za integraciju

| Stavka | Šta je utvrđeno | Postupak |
|---|---|---|
| PAUSE timeout | PI §21.1 zahteva determinističku timeout grešku; trenutni CLAUDE/DESIGN i registry za hook bez IO_ERROR nastavljaju kao release | Zabeležiti Fići precizan raskorak; specifikacija ima prednost. Ne slabiti testove niti menjati registar usput. Eksplicitni release u normalnom scenariju ne dokazuje rešenu timeout semantiku |
| `nextSequence` pre učitanog stanja | Postojeći PendingEngine koristi 0, dok CP1 §24 opisuje pozitivan ili null posle iscrpljenja; već otvoreno pitanje CLAUDE §11 | Boki/Fića razrešavaju; nije uslov za samostalni manifest paket |
| „Orphan cleanup nikad pre objave“ | Mita tačka 8 preširoka; isti dokument i CP1 dozvoljavaju uklanjanje napuštenog neobjavljenog izlaza | Zaštitni/merodavni ulazi čekaju trajnu zamenu; dokazan orphan se može očistiti bez nove objave, posle validacije merodavnog stanja |
| „Manifest nema zavisnosti“ | Struktura/publisher/allocator zaista su samostalni; puna §18.2 i inspect nisu | Ne proglasiti pun validator završenim bez Dimijeve potpune SST provere |
| Queued compaction polje | Još nema ime/implementaciju | Predlog autoCompactionQueued potvrditi/dokumentovati i povezati oba status tipa |
| Snapshot MDL kampanje | Automatski recovery flush može napredovati dok kampanja prikuplja status/fajlove | Integraciono proveriti stabilizaciju, bez tvrdnje da je unapred dokazan bug; koordinisati minimalnu izmenu sa Fićinim ugovorom |
| Politike neimenovanih fatalnih kategorija/cleanup odgovora | Osnovni ugovor je jasan, imena za exhaustion i detalji odgovora nisu svuda zapisani | Koordinator ih precizno dokumentuje pre upotrebe uz engine vlasnika; ne izmišljati javne HTTP kodove |

Otvorena stavka ne blokira sve nezavisno. Ako za konkretnu izmenu ostane stvarna dvosmislenost specifikacije, navedi tačan odeljak i konkretno pitanje; nemoj obeležiti sopstvenu pretpostavku kao timsku saglasnost.

## 11. Definition of done i trajni handoff

### 11.1 Kontrolna lista

- [ ] M0: aktuelni Git/source mapa i stvarni ugovori, bez dupliranja tuđih modula.
- [x] M1: obavezna polja/opsezi/verzija/kategorije; FORMAT prati validator.
- [x] M2: oba manifest hook-a i realni fsio error putevi; runtime pogled tek posle trajne objave u komponentnim proverama.
- [x] M3: jedinstveni ID-jevi pre cleanup-a, retry preskače rezervisane, overflow izričit.
- [ ] M4: jedan worker, rokovi/FAILED/Close, neblokirajući wake, retry tek na nov trigger, dostupan status.
- [ ] M5: FIFO flush/fiksan cilj/NO_OP, publication brojači, više recovery WAL-ova, aktivni WAL sačuvan.
- [ ] M6: merge najvećeg sequence, tombstone/Bloom, H očuvan, revalidacija, auto trigger i reader lifetime.
- [ ] M7: puna SST validacija i read-only inspect; SST-006 f/g/h podrška.
- [ ] M8: FLS-001–006 i CMP-001–005 stvarni scenariji, tri seed-a, svi podslučajevi i artefakti.
- [ ] M9: adapter/status/harness/runner veze, relevantni MDL-002 redovi, FORMAT/DESIGN/AI_USAGE.
- [x] Gofmt/vet/race nad konačnim kodom prolaze; relevantne slike su rebuild-ovane.
- [x] Jasno odvojeni unit testovi, CP1 scenariji i Docker smoke dokaz; nije falsifikovan prolaz celog tima.
- [x] Nezavisni review završen; nađeni retry, input-corruption i cleanup-counter problemi ispravljeni i pokriveni testovima.
- [ ] Vlasniku dato objašnjenje za odbranu: konkretne granice, ishodi pada i nepokrivena ograničenja.

Ceo Mitin deo je završen tek kada su odgovarajuće stavke potvrđene stvarnim dokazom. Zelena kompilacija samostalnog manifesta ili 11 tela koja još ne mogu da pokrenu engine nisu taj rezultat.

### 11.2 Handoff tabela koju ažurira koordinator

Dozvoljene oznake: `NOT_STARTED`, `IN_PROGRESS`, `VERIFIED`, `WAITING_EXTERNAL`. VERIFIED traži commit/diff, komandu sa exit kodom i artefakt. WAITING_EXTERNAL imenuje tačan nedostajući ugovor i ne skriva nezavršenu samostalnu stavku.

| Paket | Status pri pisanju plana | Dokaz / sledeći korak |
|---|---|---|
| M0 | IN_PROGRESS | Consumer ugovori implementirani; nema tvrdnje da su tuđi adapteri/usaglašavanje završeni |
| M1 | VERIFIED | `internal/manifest`, FORMAT; zajednički Linux gofmt/vet/race exit 0 |
| M2 | VERIFIED | Prava fsio objava, fazna greška i retry/temp brojači; zajednički check exit 0 |
| M3 | VERIFIED | Read-only Classify, sinhronizovan allocator, pre-cleanup ID i overflow provere |
| M4 | WAITING_EXTERNAL | Worker/status/rokovi/retry implementirani i unit provereni; nedostaje Bokijev Host i lifecycle povezivanje |
| M5 | WAITING_EXTERNAL | Flush/cleanup implementirani i unit provereni; nema Pajine rotacije ni Dimijevog builder-a/pravog engine-a |
| M6 | WAITING_EXTERNAL | Merge/revalidacija/auto trigger implementirani i unit provereni; stvarni TableIO i engine čekaju vlasnike |
| M7 | WAITING_EXTERNAL | CLI i callback/reference provere rade; validan prazan manifest proverен u read-only kontejneru; Dimijev puni validator nije povezan |
| M8 | WAITING_EXTERNAL | Svih 11 tela/parametara/oracle-a i registri postoje; pravi CP1 pokušaj staje u setup/READY, bez PASSED tvrdnje |
| M9 | WAITING_EXTERNAL | Adapter, status, harness inspect, runner i dokumenti postoje; constructor i MDL procesni dokaz čekaju stvarne zavisnosti |

Posle svakog zadatka ostaviti kratak zapis: base/aktuelni commit, izmenjeni fajlovi, tačni novi potpisi, komande/exit/artifactPaths, neizvršene provere, otvorene zavisnosti, sledeći spreman zadatak. Novi agent nastavlja taj zapis umesto da ponovo izmišlja arhitekturu. Bez označavanja gotovim na osnovu samog prethodnikovog „radi“.

### 11.3 Nezavisni review pre završetka

Reviewer čita povezane pozivaoce, ne samo diff. Za svaku objavu prati stvarne Write/Sync/Close/Rename greške, ko čuva podatke pre/posle granice, kada rastu brojači, da li status ostaje dostupan i da li se reference koriste posle brisanja. Posebno pokušava da obori: FLS-005 stari wake signal; FLS-006 neizvesnu objavu; CMP-005 čekanje pre release; prazan aktivni WAL; reusable temp manifest; tableId overflow; missing/null sstables; revalidaciju po ID+file; očuvanje H/tombstone.

Reviewer proverava i testove: realan proces i volumen, nezavisan model, kompletan disk oracle, novi proces pri restartu, tačni brojači/epoha, obavezni podslučajevi, sačuvani izveštaji i nema sleep kao dokaza. Prijavljuje nalaz sa putanjom, konkretnim trigger-om i posledicom. Autor zatim popravlja svoj fajl; ne rade paralelne ispravke iste linije.

### 11.4 Lokalna predaja i sledeći konkretan korak

Komande i ishodi nad završenim lokalnim kodom:

| Provera | Ishod | Lokalni dokaz, relativno prema korenu repozitorijuma |
|---|---|---|
| Pinned Linux Go 1.26.5: gofmt -l, go vet ./..., go test -race -count=1 ./... | exit 0; svi implementirani Go paketi prolaze | `reports/mita-validation/full-check.txt` |
| Docker build obe slike, konačna verzija | exit 0 | `reports/mita-validation/build-final.txt` |
| Produkcioni CLI `inspect manifest`, validan početni manifest na read-only bind mount-u | exit 0; stvarni JSON izlaz | `reports/mita-validation/inspect-readonly.txt` |
| Runner --list | exit 0, tačno 33 ID-ja | `reports/mita-validation/scenarios-list.txt` |
| Ceo CP1, seed 12345 | exit 1: 0 PASSED, 33 FAILED, 0 SKIPPED | `reports/mita-integration/checkpoint-1-12345.json` |

CP1 ima 21 tuđi `not-implemented` slučaj; svih 11 Mitinih tela i MDL-002 stvarno pokušavaju produkcioni proces i padaju na READY jer `openEngine` još vraća `errEngineUnavailable`. Rezultat nije uspešna prihvatna provera niti regresija skrivena kroz preskakanje. Tri seed-a FLS/CMP, kompletna MDL kampanja i Docker smoke se ponavljaju kada postoje stvarni preduslovi; sada nisu proglašeni završenim. Report/artefakti su lokalni i ignorisani u Git-u, prema pravilima predaje.

Stvarni novi ugovori koje naredni vlasnik povezuje:

1. **Boki:** implementira `engine.MaintenanceHost` na svom Engine-u, a constructor predaje `MaintenanceConfig` iste instance. Host metode sa sufiksom Locked koriste njegovu engine bravu, održavaju terminalni FAILED i konzistentan puni snapshot. `PublishMaintenanceLocked(next,generation) error` priprema/otvara novi pogled i radi atomski swap; greška posle trajnog manifesta vodi FAILED bez brisanja. `AfterRecovery()` se zove posle READY bez engine brave; `Close()` posle zaustavljanja saobraćaja i oslobađanja failpoint pauza.
2. **Paja:** `RotateLocked(ctx)` i podaci `FlushInput.WALSegments` imaju stvarne proverene max sequence; rotacija/backpressure zovu `NotifyFlush()` neblokirajuće. Objavljivanje host povlači tačnu immutable i budi pisce. Potreban je i pravi `inspect wal` za scenario fizičke dokaze.
3. **Dimi:** implementira `engine.TableIO`, `TableBuilder` i zajednički `record.Iterator` (`Next/Record/Err/Close`). Finalize strimovanjem proverava izlaz i završava sve tri SST granice trajnosti, uz callback faza. Puni validator povezuje se u `cmd/dlsm.manifestTableValidator` i kroz `manifest.ValidateReferences` pri recovery-ju. CLI binding prevodi Dimijevu stabilnu kategoriju u `manifest.ValidationError{Code: ...}` sa metodom `Category()` za mašinsku dijagnostiku. SST inspector treba usaglasiti sa nezavisnim fizičkim JSON oracle-om iz DESIGN; nije uveden drugi SST format u Mitinom paketu.
4. **Fića/Boki:** constructor povezuje `maintenanceAdapter` i `maintenanceHTTPStatus` sa stvarnim engine holder-om. Dodatna polja `autoCompactionQueued` i `lastError` već postoje i u HTTP i harness status tipu. Mitini redovi MDL-002 ostaju predlog dok pravi procesni tok nije proveren; poznata pretpostavka kampanje o runtime allocator-u naspram disk manifest.nextTableId zahteva odvojeni integracioni pregled.

`manifest.Publish(ctx,dataDir,candidate,counters)` sada eksplicitno prima isti `*stats.Counters`: stvarni stale tmp Remove povećava TemporaryFilesRemoved na samoj granici. Compaction broji stvarno uklonjene nereferencirane ulaze kroz OrphanFilesRemoved. `manifest.ErrTableIDExhausted` i `engine.ErrManifestGenerationExhausted` omogućavaju hostu stabilnu klasifikaciju bez parsiranja teksta; predložene kategorije hosta su TABLE_ID_EXHAUSTED i MANIFEST_GENERATION_EXHAUSTED, uz upis u njegovu fatalnu mapu pri integraciji.

Kod održavanja je komponentno proverena implementacija; otvorene stavke su stvarna povezivanja i procesni dokaz. Ne uklanjaj validacije, ne dodaj lažni READY ili fake SST u produkciju da bi READY čekanje prestalo da pada. Sledeća korisna komanda je uski FLS-001 posle stvarnog constructor/rotation/builder povezivanja, pa preostali slučajevi i tri seed-a iz §9.

## 12. Priprema Mitine odbrane

Za svaku trajnu granicu popuni Dodatak A: potvrđene operacije, možda trajni bajtovi, merodavni manifest, replay uslov, tmp/orphan fajlovi, dozvoljena dvosmislenost i invarijanta.

Primer za praćenje: immutable sadrži važeće sequence 31,33,34, active 35. Pre objave novog manifesta 31/33/34 štiti njihov WAL; posle SST finalizacije i dalje WAL, jer je SST orphan kandidat; posle manifest+dir Sync H=34 i referencirana SST štiti njihov efekat. WAL sa 35 ostaje. Compaction kasnije menja tabele, a H ostaje 34. Rupa 32 nije izgubljena mutacija.

Mita treba da objasni bez koda: zašto rename nije dovoljan; zašto validan orphan nije baza; zašto tombstone ostaje; zašto se H pomera samo FIFO flush-om; zašto pre-rename I/O dozvoljava novi pokušaj a post-rename dir Sync greška traži restart; zašto se WAL ne briše po ID-ju; kako se čuva neizabrana tabela; kako timeout klijenta ne blokira worker. Uz svaki završeni zadatak dati 2–3 pitanja/odgovora i tačnu funkciju/granicu koju bi menjao za varijaciju scenarija.

**Granica dokaza:** test pada procesa ne simulira disk koji laže o Sync-u niti nestanak struje; tri seed-a ne dokazuju sve rasporede. Navedi stvarno proverene puteve i preostale integracione zavisnosti. Ovaj dokument priprema i vodi rad; ne tvrdi da je implementacija već urađena.

## 13. Sandbox integracija sa main — 2026-10-18

Osnova je `origin/main` na `95b89b0`, uz svih šest Mitinih commitova do `a77d386` i lokalne ispravke validatora/radnika iz 15. oktobra. Spoj je na lokalnoj grani `mita/integration-main-20261018` u zasebnom worktree-u `../tim-07-sandbox-20261018`; nema push-a na main.

Usklađivanje prvenstveno menja Mitin kod:

- Bokijevi `internal/record`, `internal/memtable`, Pajin `internal/wal` i `test/model` ostaju identični main-u. Koriste se `record.KindPut/KindDelete`, a ulazi održavanja direktno vraćaju `record.Iterator` (`Next() bool`, `Record()`, `Err()`, `Close()`). Iteratorska greška i greška zatvaranja i dalje sprečavaju objavu.
- Dupli maintenance status i faze uklonjeni su iz Mitinog kontrolera; koristi se `state.go`. Dva dodatna JSON polja `autoCompactionQueued` i `lastError` proverena su ažuriranim status testovima. Operation konstante su takođe postojeće `MaintenanceOperation*` iz `state.go`.
- Validacija ulaznog zapisa premeštena je u maintenance `validateRecord`, sa prenetim graničnim testom; ne dodaje se druga definicija Record-a.
- `manifest.ValidationError` nosi `Code` i metod `Category()`, kao WAL greške i Bokijev `categorized` ugovor. CLI, konstrukcija greške i testovi usklađeni su bez promene kategorija na spoljašnjem izlazu.
- `contracts.go` dokumentuje stvarne manifest potpise. `dataDir` je koren instance; ne prosleđuje se `lsm/`. SST `Build` ostaje predlog bez sync/rename; budući `TableIO` adapter završava te korake u `Finalize` tačno jednom.
- Unit helper rok je 20 s za stvarni disk I/O pod Docker opterećenjem. Prvi stres pokušaj sa starim rokom od 3 s imao je timeout-e; klijentski timeout od 20 ms u njegovom testu nije promenjen.

`TestMaintenanceUsesWALReplayAndMemtableIterator` koristi stvarne `wal.CreateSegment`, `wal.Writer.Append/Sync`, `wal.ScanSegment`, `memtable.Apply/Freeze/Iterator` i manifest objavu. Zatim proverava flush, brisanje samo pokrivenog WAL-a, compaction, nepromenjen H, najveći sequence, praznu PUT vrednost, tombstone i brojače. Host i SST builder su test zamene: ovaj test ne tvrdi da postoji produkcioni SST format niti kompletan recovery. `TestManifestErrorsSatisfyEngineCategoryContract` proverava kategoriju kroz `errors.As` i omotanu grešku.

Dokazi ostaju lokalno u `reports/integration/`: puni race skup, 30 ponavljanja manifest/maintenance paketa, dodatnih 30 ponavljanja integracije/deadline/rebase/harness-exit testova, vet, build obe slike, read-only inspector i procesni izveštaji.

Granica integracije ostaje ista: `Engine.New/Recover` su stubovi, `openEngine` vraća `errEngineUnavailable`, produkcioni `MaintenanceHost`, rotacija, SST reader/builder i puni validator još nisu povezani. Zato zeleni unit testovi i build ne znače da ceo CP1 ili smoke prolaze. Tri seed-a FLS/CMP imaju smisla tek posle implementacije ovih preduslova; ne dodavati lažni READY.

Za odbranu: zašto se `Err()` proverava kada `Next()` vrati false? Da se oštećenje ne pretvori u uredan kraj i objavi nepotpun izlaz (I7). Zašto `Category()`? Da engine stabilno prepozna uzrok bez parsiranja teksta. Gde je granica brisanja? Manifest file Sync → rename → directory Sync → runtime pogled → brisanje; ovaj spoj je nije pomerio.
