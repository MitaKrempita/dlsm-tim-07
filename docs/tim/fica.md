# Fića — platforma i test infrastruktura

**Poseduješ:** `cmd/dlsm`, `cmd/dlsm-tests`, `internal/httpapi`, `internal/failpoint`, `internal/stats`, `test/harness`, `Dockerfile`, `docker-compose.yml`, `dbctl`, `config/cluster.json`, `README.md`.
**Testovi:** `CP1-MDL-002` i okvir u kom se izvršava svih 33.
**Procena:** 46–54 sati uz agenta (zbir tabele ispod; to je procena, ne merenje).

Tvoj deo je na kritičnom putu: bez harness-a i failpoint registra niko ne može da piše scenarije. Cilj je da oba postoje do kraja druge nedelje, makar u najprostijem obliku.

## Šta da pročitaš (oko 3 sata)

Zajedničko za sve, pre zadatka 0: iz `docs/spec/Checkpoint_1.md` sve pre „Deo I“ (dve konvencije, „Preuzeta pravila interfejsa“, „Rečnik za početnike“, „Mapa identifikatora i verzija“, P0.1–P0.18) i §1–§3. Odbrana pita bilo koga o bilo čemu (§34).

Iz `docs/spec/Project_Info.md`: §5–§6 (model podataka i garancije), §10 (G1–G5, G12), §11 (AI i šta asistent pita na odbrani), §14–§18 (tehnologije, interfejsi, portovi, zahtevi, API), §20 (health, status, logovi), §21 (failpoint API), §23–§26 (volumen, repozitorijum, komande, testovi, izveštaj, budžeti).

Iz `docs/spec/Checkpoint_1.md`: §9.3 (ishodi mutacije po mestu otkaza, osnova modela kandidata), §14 ceo (raspored i pravila fajlova, `LOCK`, `node.json`, prva inicijalizacija i tri delimična stanja: zaštite pokretanja u MDL-002), §21.4 i §22 (šta mora dati `FAILED` i kako se to razlikuje od prazne baze; health prijavljuje samo `RECOVERING`, `READY`, `FAILED`), §23–§27 (admin, status, inspect, failpoint-i, logovi), §28 (filozofija testiranja), u §29 „Zajednička pravila za svaki scenario“ i MDL-002, §30 (šta osoblje sme da menja: parametri izvršavača i harness-a), §31–§34 (predaja, komande, rubrika, format odbrane), Dodatak A ceo (tabela ishoda pada i A.1–A.3: model kandidata i oracle za MDL-002).

## Kako tvoj deo radi

1. **Tri ulaza.** Port 8080 je javni API (`PUT`, `GET`, `DELETE`, `SCAN`). Port 8082 je admin i test: health, status, flush, compaction, failpoint-i. `./dbctl` je jedina komanda kojom se sve gradi, pokreće i testira.
2. **Failpoint** je imenovano mesto u produkcionom kodu. Test ga aktivira tokenom, sa akcijom i brojanjem pogodaka. `PAUSE` zaustavlja samo tu operaciju dok je test ne pusti. `CRASH` odmah gasi proces. `IO_ERROR` čini da stvarna operacija skladišta vrati grešku. Ime `A.before-B` znači: kad je hook dostignut, A je stvarno uspelo, a B još nije počelo.
3. **Živ nije isto što i spreman.** `/health/live` vraća `200` dok proces i admin server rade, i u `RECOVERING` i u `FAILED`. `/health/ready` vraća `200` samo dok je `lifecycle=READY` (`engineMode` `SERVING` ili `BACKPRESSURED`); u `RECOVERING` i u `FAILED`, i posle kasnijeg prelaza u `FAILED`, vraća `503` sa trenutnim stanjem.
4. **Test dokazuje tvrdnju.** Za svaki test otkaza mora da se zna: koje trajno stanje je postojalo, koji hook je aktiviran, šta je klijent smeo da vidi, šta je oporavak morao da rekonstruiše, koji dokaz to potvrđuje i šta test ne dokazuje.
5. **Nepoznat ishod.** Ishod mutacije određuje poslednja dokazana granica, ne to da li je stigao odgovor (§9.3, matrice MDL-002, `CLAUDE.md` §10 K3). Kad je ceo okvir možda upisan bez dokazanog `Sync` (`CRASH` ili `IO_ERROR` na `wal.after-append.before-sync`; bez dokaza hook-a `500`, izostanak odgovora, istek roka na klijentu, prekid veze ili SIGKILL usred mutacije), test čuva dva kandidata modela, sa mutacijom i bez nje, nikad delimičnu vrednost. Hook pre kompletnog okvira (`wal.before-append`, `wal.after-record-prefix`) i odbijanje `400`, `503` ili `504` (server rok proverava samo pre dodele `sequence`, `CLAUDE.md` §10 B9) ostavljaju samo kandidat „bez“. Hook posle `Sync` (`wal.after-sync.before-memtable`, `memtable.after-apply.before-response`) ostavlja samo „sa“, i kad odgovora nema. Hook je dokaz samo ako je tok na njemu stao (`CRASH`, `IO_ERROR` ili pad tokom `PAUSE`); posle `release` važi odgovor.
6. **Dve organizacije testova** (PI §25.2): `dbctl` spolja vodi pravi kontejner, ili izvršavač u slici `student-tests` pokreće isti produkcioni binar kao proces dete nad jednim izolovanim montiranim direktorijumom (volumen, nikad sloj kontejnera ni `/tmp`: §3 ocenjuje sync na montiranom sistemu fajlova). Naša osnova je proces dete; da li je dovoljan i za ocenjivani put pada (§8.1, red „Testovi“, traži restart kontejnera) otvoreno je pitanje 2 u `CLAUDE.md` §11. `student-tests` nikad ne dobija Docker socket. Ograničenje za CP2 (nacrt CP2 §31.2: svež Compose projekat po scenariju; pošto `student-tests` nema Docker socket, njime upravlja `dbctl` sa host-a, PI §25.2): start, pad i restart procesa drži iza jednog interfejsa u `test/harness`, odvojeno od klijenta, čekanja i izveštaja, a izvršavač pravi tako da `dbctl` može zasebno da pozove faze scenarija.
7. **SIGKILL ne dokazuje fsync.** Posle pada procesa keš operativnog sistema i dalje stigne do diska. Zato specifikacija traži brojače force poziva i zato oni moraju biti istiniti.
8. **Izveštaj** `reports/checkpoint-1-<seed>.json` ima tačno jednu stavku za svaki izabrani ID, piše se pre izlaznog koda, a `SKIPPED` obara ceo skup.
9. **Uredno gašenje mora da radi (§3), ali ne služi trajnosti.** `dlsm serve` hvata `SIGTERM` i `SIGINT` (`signal.NotifyContext`; bez toga Go proces na `SIGTERM` izlazi naglo, usred započetih zahteva), najpre pušta sve pauze (kao `DELETE /admin/v1/failpoints`; operacija na `PAUSE` drži `engineLock` ili `maintenanceLock`, pa bi je zatvaranje mehanizma čekalo do SIGKILL-a), zatim zatvara oba HTTP servera sa `http.Server.Shutdown` i rokom kraćim od 10 s koje Compose čeka, pa zatvara mehanizam i izlazi sa `0`. Svaki potvrđen upis je već sinhronizovan, pa gašenje ne mora da radi flush i trajnost ne sme zavisiti od njega. Testovi ruše proces sa `CRASH` ili SIGKILL (`CLAUDE.md` §10 K2).
10. **Klijent harness-a** (§29, „Zajednička pravila“). Svi zahtevi scenarija idu kroz njega:
    - `X-Request-Id` je deterministički po `CLAUDE.md` §10 K7: `<ID scenarija>.<seed>.<indeks operacije od 0>` (npr. `CP1-WAL-005.12345.0`), samo `[A-Za-z0-9._:-]`, najviše 64 znaka. Indeks teče kroz ceo scenario, i preko podslučajeva i restarta, pa se ID ne ponavlja. Scenario sme da zada svoj (npr. `CP1-API-005-scan`) samo ako je jedinstven u pokretanju, pa ponovljena skeniranja u API-005 dobijaju nove ID-jeve; isti seed daje iste ID-jeve.
    - Na svakom javnom odgovoru proverava HTTP status, `Content-Type: application/json`, `Cache-Control: no-store`, `partitionId=0` i `epoch=0`, a uz grešku i `code`. Proverava i da je vraćeni `requestId` jednak poslatom. Samo kad zahtev namerno izostavlja ili kvari `X-Request-Id`, proverava da `requestId` postoji i da nije vraćena poslata nevažeća vrednost (`CLAUDE.md` §10 I9). Vrednost vraća kao dekodirane `[]byte`.
    - Vodi trag i ne ponavlja zahteve sam (`CLAUDE.md` §10 K17: `Transport.DisableKeepAlives = true`). Ne prati ni preusmerenja: `CheckRedirect` vraća `http.ErrUseLastResponse`, pa test vidi svaki `3xx` (preduslov i za nacrt CP2 §10.1).
    - Prekinut poziv vraća ishod „nema odgovora“ ili „timeout“ za stavku 5, ne grešku testa.
    - Ima asinhroni poziv i beleži da je zahtev poslat (`CLAUDE.md` §10 K16).
11. **`inspect` dok servis radi** (polazna vrednost, Fića; opisati u `README.md` i `DESIGN.md`). §32 poziva `inspect` između `up` i `down`, a §25 dozvoljava samo zaustavljenu bazu ili dokumentovan snapshot samo za čitanje. Nad zaustavljenim servisom `dbctl` čita volumen montiran samo za čitanje. Dok `standalone` radi: `docker compose pause standalone` → kopija volumena pomoćnim kontejnerom iz projektne slike (izvor `:ro`, ništa se ne preuzima) → `unpause`, uvek, i kad kopija ne uspe → inspektor nad kopijom → kopija se briše. `inspect` nikad ne piše po volumenu i ne zaustavlja ni ne restartuje servis (restart pokreće čišćenje iz oporavka); izlazni kod inspektora prosleđuje nepromenjen.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički dogovor interfejsa i vežba na papiru P0.18 (ceo tim) | 3 | Potpis `failpoint.Hit(ctx context.Context, name string) error` (isti tip kao `fsio.Hook`) je u repou, makar kao funkcija koja vraća `nil`; upit za `wal.after-record-prefix` dogovoren sa Pajom i upisan u `DESIGN.md` (vidi „Failpoint okvir“). |
| 1 | Skelet repoa, `go.mod`, `Dockerfile` (više faza), `docker-compose.yml` (profil `standalone`, imenovani volumen, slika `student-tests`), `config/cluster.json` | 3–4 | `./dbctl build` radi iz čistog checkout-a. |
| 2 | `dbctl`: `build`, `up standalone`, `down`, `reset`, `status`, `logs`, `test`, `inspect`, `check` | 4–5 | POSIX `sh`; na domaćinu traži samo Git, `sh`, Docker i Compose, bez `go`, `curl`, `jq` i `python` (PI §14.3); `down` čuva volumen; `up` čeka `/health/ready` kroz Docker. `check` pokreće `gofmt -l`, `go vet` i `go test -race -count=1` u Go slici sa digest-om iz `Dockerfile` i vraća 0 samo kad sve tri prođu. `test` pravi volumen sa generisanim ID-jem pokretanja, montira ga u `student-tests` i na kraju briše samo njega. `reset` briše volumene projekta i sve u `reports/` što git ne prati (završni izveštaj, dodat sa `git add -f`, ostaje); uspeva i na Linux hostu kad su `reports/artifacts/` napravili kontejneri kao root (briše ih kratkotrajni pomoćni kontejner). `inspect` po stavci 11. |
| 3 | `internal/failpoint`: registar, četiri akcije iz PI §21.1 (u CP1 katalog navodi `PAUSE` i `CRASH` za svih 21, `IO_ERROR` za osam mapiranja iz §26.1, a `RETURN_ERROR` ni za jedno ime), `afterHits`, `maxTriggers`, filteri, pauza sa rokom, upit za `wal.after-record-prefix`, bootstrap iz env-a, API i katalog | 6–7 | Katalog vraća 21 ime sa akcijama; admin API i ostali hook-ovi rade dok je operacija pauzirana; nepostavljena ili prazna `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64` ne aktivira ništa, a neispravna prekida pokretanje pre izmene fajlova. |
| 4 | Javni API: rutiranje, validacija, omotači uspeha i greške, rok zahteva | 4–5 | Ključevi `.` i `..` rade; svaka greška je JSON omotač. |
| 5 | Admin: health, `/admin/v1/status`, `/admin/v1/storage/status`, `internal/stats` sa resetom, HTTP omotač za flush i compact | 3 | Oblik statusa tačno po §24; nizovi su `[]`, ne `null`; status odgovara i u `RECOVERING` i u `FAILED`. `POST` flush, compact i `stats/reset` primaju prazno telo (`Decode` tada vraća `io.EOF`, to nije greška) ili JSON objekat (nepoznata polja se ignorišu); drugo telo ili nevažeće zaglavlje → `400 INVALID_REQUEST` (za `stats/reset` polazna vrednost, Fića). Flush i compact: istek `X-Request-Timeout-Ms` → `504 DEADLINE_EXCEEDED` (prihvaćeni posao sme da se završi), `RECOVERING` ili `FAILED` → `503 NODE_NOT_READY`, I/O greška posla → `500 STORAGE_IO` (§23). Uspeh nije javni omotač: flush i compact po §23.1–§23.2, reset `{"protocolVersion":1,"status":"OK","resetEpoch":N}`. Skup brojača je vrednost koju mehanizam dobija pri konstrukciji (pokazivač), sa svojim `resetEpoch`, bez globalne promenljive paketa (nacrt CP2 §40.1 predviđa mehanizam po replici particije); potpis dogovoriti sa Bokijem. |
| 6 | Logovi: `slog`, JSON Lines | 1 | Ključ `timestamp`, ne `time` (`slog.NewJSONHandler` piše `time` i `msg`; preimenuj kroz `HandlerOptions.ReplaceAttr`), `level`, `event` (stabilno simboličko ime), `nodeId`; za klijentske operacije `requestId`, `partitionId: 0`, `epoch: 0`; za neuspeh stabilan `code` i kratka poruka; ostala polja po `CLAUDE.md` §10 I15 i §27 (`lifecycle` pri prelazu, ime i akcija failpoint-a); bez vrednosti. |
| 7 | `test/harness`: proces dete, čekanje na ready / `lifecycle=FAILED` / `TRIGGERED` / izlazak sa kodom, HTTP klijent (stavka 10) sa asinhronim pozivom, klon volumena, izmena bajta | 5 | Nijedan `time.Sleep` kao uslov; čekanje na `FAILED` (proces živ, ready `503`) završava se čim se stanje pojavi, ne istekom roka za ready. Svaki scenario i podslučaj ima svoj poddirektorijum na montiranom volumenu. Trag operacija svakog scenarija i podslučaja, i uspešnog, upisuje se u `reports/artifacts/<seed>/<runId>/<ID>/` (npr. `trace.json`; §29 „Zajednička pravila“, PI §25.3); artefakti neuspeha (spisak fajlova sa veličinom i SHA-256 i ograničena kopija direktorijuma podataka, `DESIGN.md`) se tamo dodatno kopiraju pre čišćenja. |
| 8 | `cmd/dlsm-tests`: registar 33 ID-ja, `--list`, `--case`, `--seed`, `--param ime=vrednost` za vrednosti iz §30, izveštaj, artefakti | 4–5 | `--list` ispisuje tačno 33; izveštaj nastaje pri svakom pokretanju (i za `--case`), i kad priprema padne; komande iz §32 rade bez `--param`, a korišćene vrednosti parametara su u izveštaju. Svaka stavka, i `PASSED`, u `artifactPaths` navodi trag operacija (`CLAUDE.md` §6). Stavka `FAILED` ima fazu neuspeha, sažetu dijagnostiku, konfiguraciju, poslednji uspešni oracle, relevantne ID-jeve i generacije i putanje traga i artefakata; randomizovan test dodaje indeks operacije i poslednji prihvaćeni model kandidata (§28.3, §29, PI §25.3). |
| 9 | MDL-002: okvir kampanje, raspored sa seed-om, mapa pokrivenosti, model kandidata | 6–7 | Vlasnici daju pripremu stanja i proveru fizičkog ishoda za svoje hook-ove (provera je predlog, dogovoriti sa vlasnicima). Tabela pokrivenosti ima svih 21 `CRASH`, svih 8 `IO_ERROR`, sva oštećenja i sve zaštite pokretanja iz §29.6; svaka rupa obara test. |
| 10 | Dimni test na pravom kontejneru u sopstvenom Compose projektu (`docker compose -p <jedinstveno ime>`, sopstveni prazan volumen, slobodni `DLSM_HOST_PUBLIC_PORT` i `DLSM_HOST_ADMIN_PORT`): `PUT`, `docker compose kill`, `up`, `GET` | 1–2 | Dokaz da i put kroz Compose radi za nastavnički izvršavač; projekat `dlsm` i njegov volumen `standalone-data` ostaju netaknuti, a čišćenje briše samo resurse tog projekta. |
| 11 | Čitanje specifikacije i priprema odbrane | 5 | Bez koda pred sobom odgovaraš na pitanja sa kraja ovog dokumenta i na osam pitanja iz §34; za tuđe delove pratiš jedan `PUT` od HTTP-a do `Sync` i jedan flush do brisanja WAL-a. |
| 12 | Predaja (§31): iz čistog klona rade sve komande iz §32; ceo skup `./dbctl test checkpoint-1 --seed N` izvršen nad kodom predatog commit-a i izveštaj dodat sa `git add -f reports/checkpoint-1-<N>.json`; `DESIGN.md`, `FORMAT.md` i `AI_USAGE.md` provereni prema §31.1–§31.3; postavljen tag i prijavljen commit hash za odbranu | 1–2 | Tag i hash su prijavljeni, a izveštaj predaje je u repou. |

Redosled: 1 → 3 (prazan registar) → 7 → 8 → 4 → ostalo. MDL-002 je poslednji test jer mu trebaju svi hook-ovi; predaja (12) zatvara sve.

## Tvoj test

**`CP1-MDL-002` — kampanja padova sa seed-om.**

- Najmanje 50 ciklusa pada i restarta. Svaki od 21 failpoint-a aktiviran sa `CRASH` bar jednom, u stanju u kom je njegova granica dostižna.
- `wal.after-record-prefix` sa različitim presecima. Recovery hook-ovi preko bootstrap pravila, svaki bar jednom ponovljen.
- Dodatno, van tih 50: svako od osam `IO_ERROR` mapiranja bar jednom.
- Oštećenja na kloniranom volumenu: kompletan WAL zapis, zaglavlje segmenta, neispravan manifest, nedostajuća referencirana SSTable, oštećena oblast referencirane SSTable. Svako mora dati `FAILED`.
- Zaštita pokretanja (posebna kategorija u tabeli pokrivenosti; nedostajući podslučaj obara test): drugi proces nad istim direktorijumom dobija sopstvene portove (poseban config), da zauzet port ne sakrije bravu, i pada na `LOCK`-u: izlazni kod različit od nule i log događaj o zauzetoj bravi (`CLAUDE.md` §11). Prvi ostaje `READY`, a drugi mu ne menja nijedan fajl (spisak i SHA-256 pre i posle, dok prvi miruje). Neprazan volumen (ima manifest, WAL ili SSTable) bez `node.json`, sa neispravnim `node.json` ili sa drugim `nodeId`, kao i neprazan volumen bez manifesta, daje izričit `FAILED` (proces živ, ready `503`, `lifecycle=FAILED`, `lastFatalError`): ne nastaje nov `node.json` ni manifest i ništa se ne briše. Volumen sa samo direktorijumima, bez `node.json`, nije neprazan i mora da se inicijalizuje (§14.2).
- Najviše jedna mutacija ili operacija održavanja u toku u trenutku pada.
- Logički oracle: posle svakog zdravog oporavka stanje odgovara bar jednom kandidatu, a svaka potvrđena operacija je u svim kandidatima. Tačna čitanja posle oporavka eliminišu nekonzistentne kandidate (§28.3); kandidata nikad nema više od dva.
- Fizički i lifecycle oracle po ciklusu: red matrice `CRASH` iz §29.6 za izabrani hook (koji manifest je merodavan, šta je privremeni ili orphan fajl i da se čisti, da ništa nije obrisano pre trajne objave, high-water i `nextSequence`, ponovljen oporavak ne dopisuje WAL). `IO_ERROR` iteracije proveravaju obe kolone svoje matrice: neposredan rezultat i rezultat posle restarta ili ponovnog pokušaja.
- Izveštaj kampanje po ciklusu: seed, ciklus, hook, akcija i pogodak, korišćeni red matrice, klasifikacija zahteva i odgovora, digest-i dozvoljenih kandidata, opaženi ID-jevi manifesta, WAL-a i SSTable. Na kraju tabela pokrivenosti u četiri dela: `CRASH`, `IO_ERROR`, oštećenje ili nedostajući merodavni izvor, zaštita pokretanja. Nedostignut obavezni hook, `IO_ERROR` mapiranje ili podslučaj zaštite pokretanja je `FAILED` scenarija, nikad preskakanje.
- Zabranjeno: „posle pada je sve dozvoljeno“, pokrivenost failpoint-a ubijanjem u približnom trenutku, seed koji ne može da ponovi trag.

## Failpoint okvir

Ti ne poseduješ pojedinačne hook-ove, nego mehanizam i katalog. Hook-ove u kod stavljaju vlasnici:

| Vlasnik | Hook-ovi |
|---|---|
| Paja | četiri `wal.*`, `memtable.after-apply.before-response`, dva `rotation.*` |
| Dimi | tri `sstable.*`, `scan.after-snapshot.before-merge` |
| Mita | dva `manifest.*`, dva `flush.*`, tri `compaction.*` |
| Boki | tri `recovery.*` |

**Otvoreno sa Pajom: upit za `wal.after-record-prefix`.** `failpoint.Hit(ctx, name) error` ne može da vrati `prefixBytes`. Registar zato daje i upit koji WAL zove jednom po okviru, pre upisa: vraća da li ovaj dolazak okida pravilo i koliko bajtova da upiše. Samo taj upit broji dolazak za `afterHits`, `maxTriggers` i filtere; ako se za isti okvir broji i `Hit`, redni pogodak je pomeren za jedan. Kad okida, WAL piše `frame[:n]`, a ostatak kroz `fsio.WriteFull(…, "wal.after-record-prefix")`; akciju izvršava hook tog drugog poziva po već donetoj odluci (nosi je kontekst), bez ponovnog brojanja, pa `IO_ERROR` obara nastavak (§26.1). Kad ne okida, ceo okvir ide jednim upisom (`CLAUDE.md` §10 B3). Status tokena i log beleže `prefixBytes` i `frameLength`. Tačan potpis i ponašanje kad `prefixBytes` nedostaje ili je van `1..frameLength−1` upisati u `DESIGN.md` pre Pajinog zadatka 9.

Kontrolni API (port 8082, samo uz `TEST_MODE=true`): `GET /admin/v1/failpoints/catalog`; `PUT /admin/v1/failpoints/{token}` sa `name`, `action`, `afterHits`, `maxTriggers`, `filters`, `errorCode`, `pauseTimeoutMs`, `parameters`; `GET` istog tokena vraća `ARMED`, `TRIGGERED`, `RELEASED`, `EXHAUSTED` ili `UNKNOWN`, uz `name`, `action`, broj dolazaka koji prolaze filtere i broj aktiviranja, a za `wal.after-record-prefix` i `prefixBytes` i `frameLength` (§26.1, §26.4); `POST …/release`; `DELETE` jednog ili svih. `POST /admin/v1/storage/stats/reset` ne resetuje brojeve aktiviranja (§24.1). Svako aktiviranje se loguje (`event`, `failpoint`, `action`, `token`), kod `CRASH` pre `os.Exit`.

**Pravila `PUT`** (polazna vrednost, Fića; upisati u `DESIGN.md`). `name` i `action` su obavezni; ime mora biti iz kataloga, a akcija jedna od onih koje katalog navodi za to ime, inače `400 INVALID_REQUEST`. Kad polje izostane: `afterHits=0`, `maxTriggers=1`, filteri prihvataju sve (PI §21.1), `pauseTimeoutMs=30000` (duže vrednosti se prihvataju; FLS-007 zadaje pauzu dužu od testa), `errorCode="INJECTED_IO_ERROR"`. `afterHits` broji samo dolaske koji prolaze filtere. `errorCode` ide samo u log i status tokena; klijent i dalje dobija `500 STORAGE_IO` (FLS-005). Filteri su imenovani atributi koje hook dobija kroz `context.Context` (CP1: `requestId`, `partitionId`; nacrt CP2 §29.1 dodaje ID čvora, vrstu zapisa i ID operacije). `partitionId: 0` je stvaran filter, pa se izostavljen filter ne predstavlja nulom. Nepoznat ključ u `filters` → `400 INVALID_REQUEST` (izuzetak od `CLAUDE.md` §10 I8, koje važi za ostala polja tela), jer ignorisan filter tiho okida na prvoj operaciji. Stanja: `ARMED`; posle aktiviranja `TRIGGERED`, a kod `PAUSE` ostaje `TRIGGERED` dok operacija čeka; posle `release` ili isteka pauze `RELEASED`; `EXHAUSTED` kad je `maxTriggers` iskorišćen i nijedna operacija ne čeka (ima prednost nad `RELEASED`). Harness kao dokaz dostizanja prihvata `TRIGGERED`, `RELEASED` i `EXHAUSTED`. `release` pušta jednu pauziranu operaciju, a `DELETE` tokena i sve njegove pauze.

**Bootstrap pravila (§26.3).** `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64` je standardni Base64 (sa dopunom) UTF-8 JSON niza pravila istog oblika kao telo `PUT`, uz obavezno `token`. Compose je prosleđuje samo kad je postavljena; nepostavljena ili prazna vrednost znači da pravila nema (tumačenje prazne vrednosti upisati u `DESIGN.md`). Redosled u `dlsm serve`: logger → `TEST_MODE` i parsiranje pravila → `fsio.SetHook(failpoint.Hit)` → admin 8082 (javni 8080 vraća `503`) → oporavak. Pokretanje prekidaju neispravan Base64, JSON ili pravilo, ime van kataloga, akcija koju katalog ne navodi za to ime i neprazna vrednost bez `TEST_MODE=true`. Tada ide log greške testne konfiguracije (`slog`, stdout) i izlazni kod različit od 0, pre bilo kakve izmene u direktorijumu podataka; to nije lifecycle `FAILED`. Bootstrap pravila se vide i puštaju istim API-jem tokena. Harness pri svakom restartu izričito postavlja ili briše promenljivu i nikad je ne nasleđuje.

## Na šta agent najčešće pogreši u tvom delu

Ceo spisak je u `CLAUDE.md` §10, grupe I, J, K i L. Najskuplje greške:

- `CRASH` kao `panic`, kao povratak greške ili kao SIGKILL sebi. U kontejneru je proces PID 1 i taj signal se ignoriše; mora `os.Exit` na samom hook-u.
- `dlsm serve` bez obrade `SIGTERM`, ili gašenje od kog zavisi trajnost (npr. flush „da se ništa ne izgubi“).
- `http.ServeMux` ispred porta 8080, i sa obrascem `/v1/kv/`: ključevi `.` i `..` dobijaju `307` pre handlera (Go 1.26.5).
- `omitempty` koji izbaci `partitionId: 0` i `epoch: 0`; `nil` slice koji postane `null`.
- Base64 dekodiran preko `[]byte` polja ili običnog `StdEncoding`, koji prihvataju prelome reda.
- Status ili failpoint API koji uzima bravu mehanizma i zaledi se tokom `PAUSE`.
- `failpoint.Hit` koji u `PAUSE` čeka držeći bravu registra. Pod bravom samo označi `TRIGGERED` i uzmi kanal tog aktiviranja, pusti bravu, pa čekaj `release` (jedna operacija), `DELETE` ili rok `pauseTimeoutMs`. Inače staju svi ostali hook-ovi i `release`, pa `CP1-FLS-007` (flush pauziran, a `PUT` mora da prođe svoje hook-ove) završava u deadlock-u.
- `restart:` politika u Compose-u, pa se srušen kontejner sam podigne.
- `dbctl down` sa `-v`, ili bash sintaksa u `dbctl`.
- Scenario koji čeka sa `sleep` umesto na stanje tokena ili izlazak procesa.
- Montiranje Docker socket-a u `student-tests`.

## Šta ti treba od drugih i šta daješ

- **Od Bokija:** interfejs mehanizma i strukturu statusa (ti je samo serijalizuješ).
- **Od Mite:** rezultate ručnog flush-a i compaction-a sa poljima iz §23.
- **Od svih:** `inspect` potkomande za njihov format, pripremu stanja za njihove hook-ove u MDL-002 i proveru fizičkog ishoda za njihov red matrice iz §29.6 (predlog, dogovoriti sa vlasnicima).
- **Daješ Bokiju:** konfigurisani identitet iz `--node-id`, putanju iz `--data-dir` i prag MemTable iz `MEMTABLE_MAX_BYTES` (mehanizam ne čita env, `CLAUDE.md` §1), kao parametre mehanizma. To je jedini izvor: ni `serve` ni mehanizam ne uzimaju `nodeId` i `dataDir` iz `cluster.json` (`standalone.nodeId` i `standalone.dataDir` tamo samo opisuju Compose profil). U MDL-002 nepodudaranje se pravi pokretanjem sa drugim `--node-id` ili izmenom `node.json` na zaustavljenom volumenu; očekuje se živ proces u `FAILED`.
- **Daješ svima:** `failpoint.Hit` (tip `fsio.Hook`), upit za `wal.after-record-prefix` (dogovor sa Pajom, „Failpoint okvir“), harness, izvršavač, `dbctl`, HTTP sloj.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Šta tačno dokazuje to što je failpoint `wal.after-sync.before-memtable` dostignut?
2. Zašto je `sleep(100)` pa ubijanje procesa loš test, i čime ga zamenjujemo?
3. Zašto SIGKILL test ne može da dokaže da je `Sync` pozvan?
4. Za izabrani ciklus MDL-002 klasifikuj ishod klijenta (tabela §9.3) i izvedi skup kandidata pre oporavka. Koji tačan trajni objekat je merodavan na tom hook-u (red matrice u MDL-002)?
5. Zašto `IO_ERROR` mora da prođe kroz istu granu koda kao prava greška?
6. Koja je razlika između `/health/live` i `/health/ready`?
7. Zašto `student-tests` ne sme da ima Docker socket i kako onda rušimo proces?
8. Kako iz izveštaja i seed-a ponoviti scenario koji je pao?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Ti mu daješ ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj; tvrdnja da test prolazi bez izlaza komande ne važi. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7; ako ne umeš da ga ponoviš svojim rečima, zadatak nije gotov.
