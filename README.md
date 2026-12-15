# dlsm — tim-07

Big Data 2026/27, projekat tima tim-07. `dlsm` je baza ključ–vrednost sa LSM skladištem. Merodavna specifikacija je u `docs/spec/`: `Project_Info.md` (zajednička pravila celog projekta, u ovom fajlu „PI §N“) i `Checkpoint_1.md` (kontrolna tačka 1, „§N“). Ovaj fajl opisuje kako se projekat gradi, pokreće, testira i pregleda. Arhitektura i odluke tima su u `DESIGN.md`, a format bajtova na disku u `FORMAT.md`.

## Šta je dlsm u kontrolnoj tački 1

U CP1 `dlsm` je lokalni LSM mehanizam na jednom čvoru (§1, §3):

- **WAL**: svaka mutacija (`PUT`, `DELETE`) dobija redni broj, upisuje se kao okvir u WAL i sinhronizuje (`Sync`) pre nego što klijent dobije `200`;
- **MemTable**: aktivna i najviše jedna nepromenljiva, koja čeka flush;
- **SSTable**: nepromenljivi fajlovi sa blokovima, retkim indeksom i Bloom filterom;
- **`MANIFEST.json`**: jedini izvor istine o tome koje SSTable pripadaju bazi;
- **flush, major compaction i oporavak** posle pada procesa.

Pokreće se jedan proces u Docker Compose profilu `standalone`, a trajno stanje je u imenovanom volumenu montiranom na `/var/lib/dlsm`. Javni API je na portu `8080`, a health, status, održavanje i failpoint-i na portu `8082`. Obavezna su 33 scenarija sa stabilnim ID-jevima `CP1-…` (§29). Pokreće ih `./dbctl test checkpoint-1`.

## Trenutno stanje

Svi delovi mehanizma su predati i povezani sa `dlsm serve`:
- WAL i `inspect wal`, put mutacije i rotacija (Paja: `internal/wal`, `internal/fsio`, `engine/{mutate,rotate}.go`);
- SSTable, čitanje i spajanje i `inspect sstable` (Dimi: `internal/sstable`, `engine/{read,scan,tableio}.go`);
- manifest, alokator, flush, compaction i `inspect manifest` (Mita: `internal/manifest`, `engine/{flush,compact,maintenance}.go`);
- zapis, MemTable, model, stanja, prva inicijalizacija sa `LOCK`-om i oporavak §21.1 (Boki: `internal/record`, `internal/memtable`, `test/model`, `engine/{engine,state,init,recover}.go`).

Svih 33 scenarija ima telo i pokreće produkcioni binar kao proces dete. Na `main`-u od 2026-10-30, `./dbctl test checkpoint-1 --seed 12345` daje 33 passed, 0 failed, 0 skipped za oko 40 s, a `./dbctl smoke` prolazi na pravom kontejneru. Tačne veze i granice dokaza su u `DESIGN.md`.

| Šta | Stanje |
|---|---|
| `./dbctl build`, `check`, `status`, `logs`, `down`, `reset` | rade |
| `./dbctl up standalone` | čeka `READY` i vraća 0; prvo pokretanje inicijalizuje prazan volumen (`node.json`, prazan manifest, WAL segment 1) |
| `./dbctl test checkpoint-1 --list` | ispisuje tačno 33 ID-ja |
| `./dbctl test checkpoint-1 --seed N` | izvršava svih 33 nad stvarnim tokovima i piše `reports/checkpoint-1-N.json`; izlaz 0 samo kad su svi `PASSED` |
| `./dbctl inspect manifest` | validan manifest (uz postojeće `lsm/` i `lsm/sst/`) daje 0, a svaka referencirana SSTable prolazi istu strimovanu validaciju kao pri pokretanju; neispravan ili nedostajući manifest i oštećena ili nedostajuća tabela daju 1 |
| `./dbctl inspect wal` | `VALID` i `TORN_TAIL` daju 0, `CORRUPT` i nedostajući `lsm/wal/` daju 1 |
| `./dbctl inspect sstable <fajl-ili-tableId>` | `VALID` daje 0, `CORRUPT` i nedostajuća tabela daju 1, cilj koji nije ni `tableId` ni ime tabele daje 2 |
| `./dbctl smoke` | prolazi ceo tok (`PUT`, `docker compose kill`, `up`, `GET`) u sopstvenom Compose projektu |

## CP2 u razvoju

Za [CP2](docs/spec/Checkpoint_2.md) postoje protokol, transport, usmeravanje, HTTP interfejsi i profil `cluster`. Sledeće komande proveravaju komponente, raspored servisa i izbor scenarija.

```sh
./dbctl check
./dbctl build
./test/cluster-run-test.sh
./test/cluster-layout.sh
./dbctl test checkpoint-2 --list
./dbctl test checkpoint-2 --case CP2-RTE-005 --seed 12345
./dbctl test checkpoint-2 --seed 12345
```

`cluster-run-test.sh` proverava redosled komandi i obradu grešaka pomoću testnih funkcija u shell-u. `cluster-layout.sh` kreira dva stvarna Compose projekta bez pokretanja servisa. Proverava komande, portove, politiku restarta i prazne volumene. Posle uklanjanja jednog projekta proverava da li drugi i dalje ima svoju mrežu i upisane podatke. Zatim pokreće testni kontejner, zamenjuje svih osam volumena preostalog projekta i proverava da li isti kontejner dobija potvrdu zamene i odbijanje nepoznate komande.

`--list` ispisuje 30 ID-jeva bez kreiranja klastera. Za svaki izabrani ID domaćinski `dbctl` pravi posebnu mrežu i po jedan volumen za svaki od tri metadata i pet storage čvorova. Više opcija `--case` čini jedan izbor. Izvršavač uklanja ponovljene ID-jeve i prati redosled iz §32. Svaki rezultat i trag ostaju u `reports/artifacts/<seed>/<runId>/<ID>/`. Zbirni izveštaj `reports/checkpoint-2-<seed>.json` zamenjuje se pri sledećem pozivu sa istim seed-om.

Poslednje dve komande trenutno vraćaju izlaz 1. RTE-002 do RTE-005, OBS-001 i MDL-002 prijavljuju `FAILED` u pripremi dok ne budu povezani bootstrap i pokretanje čvorova. Preostala 24 prijavljuju `not-implemented`.

Za MDL-002 mogu se posebno zadati vrsta zapisa za pauzu i za grešku upisa (`PREPARE`, `COMMIT` ili `APPLIED`), kao i redni broj pomoćne replike za pauzu (1 ili 2). Sledeća komanda sada proverava izbor i parametre. Izvršavanje kampanje zavisi od živog klastera.

```sh
./dbctl test checkpoint-2 --case CP2-MDL-002 --seed 42 \
  --param io-record=APPLIED --param pause-record=COMMIT --param backup-offset=2
```

Kada kampanja počne, `cluster/boundaries.json` u direktorijumu slučaja povezuje provere sa aktivacijama iz `trace.json`, odgovorima na otpuštanje, mrežnim pokušajima i snimcima stanja. U pripremi se pokrivenost vodi kao 0/27. Pokretanje testova komponenti ne menja taj broj.

Privremeni predlog za integraciju sa oblašću A je `config/bootstrap.json` sa celom komandom iz CP2 §9.1 i digest-om kanonskih bajtova predmeta. Fajl još nije isporučen. Izvršavač proverava oblik komande i poredi odgovor sa linearizabilnom mapom. Za nezavisnu proveru digest-a potrebni su kanonski bajtovi.

`./dbctl up cluster` čeka povezivanje pokretanja čvora, bootstrap-a, primarne replike i čitanja. Do tada odmah vraća grešku i ostavlja volumene netaknute. Inspekcija postojećeg volumena radi za `replication`, `wal`, `manifest` i `sstable`, na primer `./dbctl inspect replication --node storage-4 --partition 13`. Kod `sstable` na kraj dodati ime fajla ili ID tabele. Inspekcije `metadata` i `routing` čekaju potvrđenu mapu i odgovarajuće inspektore.

## Preduslovi na domaćinu

Potrebni su samo (PI §14.3):

- Git;
- POSIX `sh` (`dbctl` je POSIX shell skripta, bez bash proširenja);
- Docker Engine;
- Docker Compose v2, verzija 2.17 ili novija (zbog `up --wait-timeout`).

`go`, `curl`, `jq` ni `python` nisu potrebni na domaćinu. Go 1.26.5 radi u kontejneru iz slike fiksirane po tagu i digest-u u `Dockerfile`-u (build, `check`, testovi). Rezultat dobijen na Windows ili macOS hostu nije merodavan za fajl sistem. Merodavan je Linux kontejner.

## Brzi početak: komande iz §32

Iz čistog checkout-a:

```sh
./dbctl build
./dbctl up standalone
./dbctl status
./dbctl test checkpoint-1 --list
./dbctl test checkpoint-1 --seed 12345
./dbctl test checkpoint-1 --case CP1-WAL-005 --seed 12345
./dbctl inspect manifest
./dbctl inspect wal
./dbctl inspect sstable 1
./dbctl down
```

Sve komande vraćaju 0 samo pri uspehu. Za trenutne izlaze ovih komandi vidi „Trenutno stanje“.

## Komande `dbctl`

`dbctl` uvek radi nad Compose projektom `dlsm` (`name:` u `docker-compose.yml`). Nasleđene `COMPOSE_PROJECT_NAME`, `COMPOSE_FILE` i `COMPOSE_PROFILES` briše, a profile zadaje sam. Jedini izuzetak je `smoke`, koji pravi sopstveni projekat. Poziv bez komande, nepoznata komanda i pogrešni argumenti ispisuju upotrebu i izlaze sa 2.

| Komanda | Šta radi | Izlaz |
|---|---|---|
| `./dbctl build` | Gradi slike `dlsm-standalone:local` i `dlsm-student-tests:local`, bez pokretanja servisa. | 0 uspeh; inače kod iz `docker compose build` |
| `./dbctl up standalone` | Pokreće profil `standalone` i čeka da `/health/ready` vrati `200`, najviše 20 s (PI §26.1). Sliku gradi samo kad ne postoji, pa posle izmene koda prvo pokreni `./dbctl build`. | 0 spreman; kod iz `docker compose build` kad slika ne postoji, a njen build ne uspe; 1 nije spreman u roku ili je kontejner izašao (na stderr: stanje kontejnera, poslednje health probe i 50 redova loga, a kontejner ostaje za `status` i `logs`); 2 pogrešna upotreba, i `up cluster`, koji u CP1 ne postoji |
| `./dbctl down` | Zaustavlja i uklanja kontejnere svih profila. Volumen ostaje, jer je on baza (PI §23.1). | 0 uspeh; inače kod iz `docker compose down` |
| `./dbctl reset` | `down` i brisanje volumena projekta: baze, volumena `dbctl test`, zaostale kopije i brave prekinutog `inspect`-a. Briše i sve u `reports/` što git ne prati. Praćeni fajlovi ostaju (`.gitkeep` i završni izveštaj dodat sa `git add -f`). Slike se ne brišu. | 0 uspeh; kod iz `docker compose down` kad `down` ne uspe (tada se dalje ništa ne briše); 1 kad neki volumen ne može da se ukloni, kad git ne može da navede `reports/` (tada se tamo ništa ne briše) ili kad ne uspe pomoćni kontejner koji čisti `reports/` |
| `./dbctl status` | `docker compose ps --all --format json`, nepromenjen. Od Compose 2.21 ispisuje jedan JSON objekat po kontejneru po redu, a starije verzije v2 jedan JSON niz. Objekat nosi `State`, `Health`, `ExitCode` i `Status`. Lifecycle mehanizma i brojače daje `GET /admin/v1/status` na portu 8082. | 0 kad je status pročitan, i kad servis ne radi; ≠ 0 samo kad Docker ne odgovori |
| `./dbctl logs [opcije]` | `docker compose logs` sa prosleđenim opcijama, npr. `./dbctl logs -f standalone`. Samo čita. | kod iz `docker compose logs` |
| `./dbctl test checkpoint-1 …` | Pokreće izvršavač scenarija u slici `student-tests` (vidi „Testovi“). | kod izvršavača: 0 svi izabrani `PASSED`; 1 bar jedan nije `PASSED`; 2 pogrešna upotreba ili izveštaj ne može da se upiše. Pre izvršavača: kod iz `docker compose build`, odnosno `docker volume create`, kad build slike ili pravljenje volumena ne uspe (izveštaj se tada ne piše) |
| `./dbctl inspect manifest` | Dekodira `MANIFEST.json` volumena `standalone` (vlasnik inspektora: Mita); svaku referenciranu SSTable proverava Dimijevim validatorom. | vidi „`inspect`“ |
| `./dbctl inspect wal` | Klasifikuje svaki WAL segment kao `VALID`, `TORN_TAIL` ili `CORRUPT` i dekodira ga, bez popravke (Paja). | vidi „`inspect`“ |
| `./dbctl inspect sstable <fajl-ili-tableId>` | Proverava i dekodira jednu SSTable (Dimi): zaglavlje, blokove sa kontrolnim sumama, retki indeks, Bloom filter, footer i zapise. | vidi „`inspect`“ |
| `./dbctl check` | `gofmt -l`, `go vet ./...` i `go test -race -count=1 ./...` u slici `golang:1.26.5-trixie` sa digest-om iz `Dockerfile`-a (`CGO_ENABLED=1`, `GOTOOLCHAIN=local`, `GOFLAGS=-buildvcs=false`). Repo je montiran samo za čitanje. Na Linux hostu montirani fajlovi pripadaju korisniku, a ne root-u iz kontejnera, pa bi git odbio repo („dubious ownership“) i svaki `go build` iz testa pao na upisu VCS podataka. Pokreće se pre svakog commit-a. | 0 samo kad prođu sve tri provere |
| `./dbctl smoke [--seed N] [--no-build]` | Dimni test na pravom kontejneru (vidi „Dimni test“). | 0 `PASSED`; 1 korak nije uspeo ili ostao je resurs; 2 pogrešna upotreba |

Promenljive koje `docker-compose.yml` čita iz shell-a koji poziva `dbctl`:

- `MEMTABLE_MAX_BYTES`: prag MemTable, podrazumevano 1048576;
- `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64`: bootstrap failpoint-i, prosleđuju se samo kad su postavljeni;
- `DLSM_HOST_PUBLIC_PORT` i `DLSM_HOST_ADMIN_PORT`: portovi na domaćinu, podrazumevano 18080 i 18082, vezani samo za `127.0.0.1`.

Primer: `MEMTABLE_MAX_BYTES=65536 ./dbctl up standalone`. `TEST_MODE=true` je fiksno postavljen u Compose fajlu.

## Testovi: `./dbctl test checkpoint-1`

```sh
./dbctl test checkpoint-1 --list                                    # tačno 33 ID-ja, jedan po redu
./dbctl test checkpoint-1 --seed 12345                              # svih 33
./dbctl test checkpoint-1 --case CP1-WAL-005 --seed 12345           # jedan scenario
./dbctl test checkpoint-1 --case CP1-MDL-002 --seed 7 --param cycles=60
./dbctl test checkpoint-1 --seed 12345 --param CP1-MDL-002.memtable-max-bytes=4096
```

Svaki poziv radi sledeće:

1. ponovo gradi sliku `student-tests` (sa toplim kešom brzo), pa test nikad ne radi nad zastarelim kodom;
2. pravi run ID `<UTC vreme>-<8 hex>` i nov imenovani volumen `dlsm-tests-<runId>`, montiran na `/var/lib/dlsm-tests`, gde svaki scenario i podslučaj dobija sopstveni prazan direktorijum;
3. pokreće `dlsm-tests` u kontejneru bez Docker socket-a; scenariji pokreću produkcioni binar `dlsm serve` kao proces dete nad tim volumenom (PI §25.2, organizacija 2);
4. na kraju, i posle neuspeha ili prekida, briše samo kontejner i volumen tog pokretanja.

Pravila komandne linije:

- `--seed N` je neoznačen 64-bitni decimalni broj i obavezan je za pokretanje. Bez njega je to greška upotrebe (izlaz 2), jer ime izveštaja i raspored zavise od seed-a. `--list` ne prima seed.
- `--case ID` sme da se ponovi; bez njega se izvršava svih 33.
- `--param ime=vrednost` važi za svaki izabrani scenario koji deklariše to ime, a `--param ID.ime=vrednost` samo za taj scenario. Nepoznato ime, vrednost van granica i neizabran ID odbijaju se pre pokretanja i ulaze u izveštaj u fazi `configuration`.
- Komande iz §32 rade bez `--param`. Podrazumevane vrednosti `cycles` (50) i `operations` (10000) su minimumi iz specifikacije (§29.6); ostale podrazumevane vrednosti su polazne vrednosti tima i smeju se menjati u granicama iz `DESIGN.md` (§30). Manja vrednost `cycles` ili `operations` je samo kraće ponavljanje na odbrani i ne zamenjuje punu kampanju.

Parametri koje osoblje sme da menja (§30):

- `CP1-MDL-002`: `cycles` (50), `memtable-max-bytes` (16384), `max-after-hits` (2), `prefix-bytes` (0 = po seed-u), `recovery-repeats` (2), `start-state` (`mixed` ili `wal-only`), `key-space` (40), `delete-percent` (25), `wal-corrupt-offset`, `sst-corrupt-offset` i `sst-truncate-to` (-1 = po seed-u). Opis i granice svakog parametra su u `DESIGN.md` („`CP1-MDL-002`“).
- `CP1-MDL-001`: `operations` (10000).
- Mitinih 11 scenarija (`CP1-FLS-001…006`, `CP1-CMP-001…005`): `key-prefix` (`mita-`), `value-bytes` (4097), `extra-keys` (0) i `memtable-max-bytes` (33554432).
- Ostale scenarije parametrima opisuju njihovi vlasnici kad napišu telo.

Rok izvršavača po scenariju je 90 s, a za `CP1-MDL-001` i `CP1-MDL-002` 5 min. Po isteku roka stavka je `FAILED` sa `timedOut: true`. Budžet celog skupa je 5 min, a spremnosti `standalone` 20 s (PI §26.1).

### Izveštaj i artefakti

Svako pokretanje sa seed-om piše `reports/checkpoint-1-<seed>.json` (PI §25.3), i kad priprema padne, pre izlaznog koda. Seed je u kanonskom zapisu, pa `--seed 007` piše `checkpoint-1-7.json`. Izveštaj se prepisuje posle svakog scenarija, pa i prekinut skup ostavlja važeći izveštaj u kom ništa neizvršeno nije prošlo.

- Na vrhu su `schemaVersion: 1`, `suite`, `seed` (string), `runId`, `selectedCaseIds`, `configuration`, `summary` i `cases`.
- Svaka stavka ima `id`, `status` (`PASSED` ili `FAILED`), `seed`, `durationMs`, `artifactPaths`, `parameters` (vrednost svakog deklarisanog parametra), `title`, `owner` i `budgetMs`. Izvršavač nikad ne piše `SKIPPED`; stavka `SKIPPED` iz bilo kog izvora obara skup.
- Stavka `FAILED` uvek dodaje `phase` i `diagnostic`. Ostala polja neuspeha izostaju kad nemaju vrednost: `timedOut` postoji samo kad je `true`; `lastPassedOracle` i `relevantIds` samo kad ih je scenario zabeležio; `operationIndex` i `lastAcceptedModel` samo kod randomizovanog scenarija koji ih je zabeležio; `configuration.reproduce` nema kod nepoznatog ID-ja (faza `selection`) ni kod neizvršene stavke u izveštaju koji je ostao posle nasilno ubijenog izvršavača. Alat koji čita izveštaj ne sme da očekuje ta polja u svakoj stavci `FAILED` (npr. u fazama `configuration` i `setup` od njih postoji samo `configuration`).

Artefakti su u `reports/artifacts/<seed>/<runId>/<ID scenarija>/`. Svako pokretanje ima svoj direktorijum, pa kasnije pokretanje ne prepisuje ono što raniji izveštaj navodi:

- `trace.json`: trag operacija, i za `PASSED`. Sadrži pozive i odgovore, isteke roka, prekide veze, dokaze failpoint-a, start, pad i izlazak procesa i izmene bajtova. Vrednosti se ne upisuju, samo dužina i SHA-256.
- `<podslučaj>/`: config svake instance i `<instanca>-<start>.stdout.log` i `.stderr.log` za svaki start procesa;
- za `FAILED`: `data-snapshot.json` (svaki fajl radnog direktorijuma sa veličinom i SHA-256) i `data-snapshot/`, kopija direktorijuma podataka (najviše 64 MiB po slučaju);
- za `CP1-MDL-002`: `campaign.json`, sa zapisom po ciklusu i tabelom pokrivenosti.

`reports/` se ne commit-uje, osim završnog izveštaja predaje (`git add -f`). `./dbctl reset` briše sve ostalo.

### Kako se ponavlja scenario koji je pao

1. U izveštaju nađi stavku `FAILED`. `configuration.reproduce` je tačna komanda sa istim seed-om i parametrima, npr. `./dbctl test checkpoint-1 --case CP1-WAL-005 --seed 12345`. Isti seed daje isti raspored, iste ključeve i vrednosti i iste `X-Request-Id` (`<ID>.<seed>.<indeks>`).
2. `phase` i `diagnostic` kažu gde je test stao. `lastPassedOracle` kaže šta je poslednje dokazano. `relevantIds` daje ID-jeve WAL segmenata, tabela i generacije manifesta.
3. `trace.json` pokazuje redosled događaja, a logovi procesa uzrok sa strane servisa.
4. Kopiju podataka pregledaj inspektorom iz projektne slike, bez Go-a na domaćinu:

   ```sh
   docker run --rm --network none --no-healthcheck \
     --mount "type=bind,source=$PWD/reports/artifacts/<seed>/<runId>/<ID>/data-snapshot/<podslučaj>/data,target=/var/lib/dlsm,readonly" \
     dlsm-standalone:local inspect wal
   ```

5. Tabela ishoda pada iz Dodatka A specifikacije (`CLAUDE.md` §8.5) kaže šta je bilo dozvoljeno. Oracle se menja samo uz citat odeljka koji dokazuje da je test bio pogrešan.

## Dimni test na pravom kontejneru: `./dbctl smoke`

Ovo nije jedan od 33 scenarija i ne piše izveštaj. Dokazuje da i put kroz Compose radi: pravi kontejner, `HEALTHCHECK`, pad i ponovno pokretanje nad istim volumenom (PI §25.2, organizacija 1).

- Svako pokretanje je nov Compose projekat `dlsm-smoke-<id>`, sa sopstvenom mrežom, sopstvenim praznim volumenom i portovima koje bira Docker. Projekat `dlsm` i njegov volumen se ne diraju.
- Koraci (na stderr `step N/5`):
  - 0: gradi obe slike, osim uz `--no-build`;
  - 1: `up --wait`;
  - 2: `PUT` ključa sa netekstualnom vrednošću;
  - 3: `docker compose kill` (SIGKILL); izlazni kod mora biti 137, a kontejner mora ostati dole, bez restart politike;
  - 4: ponovo `up --wait`;
  - 5: `GET` mora vratiti iste bajtove.
- Klijent radi u kontejneru `student-tests` na mreži projekta (`http://standalone:8080`). Ključ i vrednost izvode se iz seed-a (podrazumevano 12345).
- Čišćenje uvek briše samo resurse tog projekta. Ako pokretanje ubije SIGKILL, ostatke uklanja `docker compose --project-name dlsm-smoke-<id> down --volumes`, a ime projekta je prvi red izlaza.

## `inspect`

`./dbctl inspect` nikad ne piše po volumenu i nikad ne zaustavlja ni ne restartuje servis, jer bi restart pokrenuo čišćenje iz oporavka (§25). Čita volumen `dlsm_standalone-data`. Ako volumen ne postoji, završava sa 1 i ne pravi ga.

- **Servis ne radi** (nema kontejnera, `created`, `exited`, `dead`): `dlsm inspect` radi u kratkotrajnom kontejneru projektne slike, nad volumenom montiranim samo za čitanje, bez mreže.
- **Servis radi (snapshot)**:
  1. `docker compose pause standalone`;
  2. pomoćni kontejner kopira volumen (izvor samo za čitanje) u nov volumen `dlsm-inspect-<id>`;
  3. `unpause`, uvek, i kad kopija ne uspe ili je `dbctl` prekinut;
  4. inspektor čita kopiju;
  5. kopija se briše.

  Snimak je stanje zamrznutog procesa, kao da je ubijen u tom trenutku, pa `inspect wal` sme da prijavi `TORN_TAIL` ako je pauza pala usred upisa okvira.
- **Servis je pauzirao neko drugi** (npr. test): kopija bez `pause` i `unpause`, servis ostaje pauziran.
- **Jedan `inspect` u isto vreme**: bravu drži kontejner `dlsm-inspect-lock`. Drugi `inspect` odmah izlazi sa 4. Bravu ubijenog `dbctl`-a uklanja `./dbctl reset` ili `docker rm dlsm-inspect-lock`.

Izlazni kodovi:

- 0: `VALID` ili `TORN_TAIL`;
- 1: `CORRUPT`, nedostajući objekat ili nepodržana verzija;
- 2: pogrešna upotreba;
- 3: inspektor za tu vrstu nije registrovan (danas nedostižno, jer su registrovana sva tri: `manifest`, `wal` i `sstable`);
- 4: greška samog `dbctl`-a (Docker, kopija, `unpause`, zauzeta brava, kontejner u stanju `restarting`);
- 125–127: greška samog `docker run`.

Inspektor ispisuje uređen izlaz: segmente i tabele po numeričkom ID-ju, zapise po položaju u fajlu. Inspektore pišu vlasnici formata: `manifest` Mita, `wal` Paja, `sstable` Dimi. Svako registruje svoj inspektor u sopstvenom fajlu u `cmd/dlsm`, bez izmene dispečera (`DESIGN.md`, „`cmd/dlsm`“).

## Servis: portovi, API i testni režim

`dlsm serve --node-id=<id> --data-dir=<dir> --config=<cluster.json>` je proces servisa. U slici `standalone` pokreće se sa `--node-id=standalone --data-dir=/var/lib/dlsm --config=/etc/dlsm/cluster.json`. Iz `config/cluster.json` čita samo portove (`standalone.publicPort`, `standalone.adminPort`). Identitet i direktorijum dolaze samo iz zastavica.

Izlazni kodovi `serve`:

- 0: uredno gašenje (`SIGTERM`/`SIGINT`, rok 8 s, bez flush-a, jer trajnost od gašenja ne zavisi);
- 1: port ne može da se otvori, mehanizam odbije otvaranje (npr. zauzet `LOCK`) ili posle urednog gašenja `Close` mehanizma ne uspe ili ne stigne u rok;
- 2: greška konfiguracije, pre bilo kog porta i pre dodira sa podacima;
- 99: `CRASH` failpoint.

`dlsm healthcheck` je Docker `HEALTHCHECK` slike, jer slika nema `curl`.

| Port | Uloga |
|---|---|
| `8080` | javni API: `PUT /v1/kv/{key}` sa telom `{"value":"<Base64>"}`, `GET /v1/kv/{key}`, `DELETE /v1/kv/{key}`, `GET /v1/scan?start=&end=&limit=` |
| `8082` | `GET /health/live`, `GET /health/ready`, `GET /admin/v1/status`, `GET /admin/v1/storage/status`, `POST /admin/v1/storage/flush`, `POST /admin/v1/storage/compact`, `POST /admin/v1/storage/stats/reset`, failpoint API |

Ocenjuju se interna imena `standalone:8080` i `standalone:8082` (PI §17.1). Na domaćinu su preslikani na `127.0.0.1:18080` i `127.0.0.1:18082` samo radi lokalnog razvoja.

- Javni zahtev mora imati `X-Request-Id` (1–64 znaka `[A-Za-z0-9._:-]`). Može imati `X-Request-Timeout-Ms` (100..10000, podrazumevano 5000).
- Svaki odgovor je JSON. Javni odgovori nose `partitionId: 0` i `epoch: 0`.
- Ako ručno isprobavaš API sa `curl`-om (nije potreban za projekat), za ključeve `.` i `..` treba `--path-as-is`.
- `/health/live` vraća `200` dok proces radi. `/health/ready` vraća `200` samo u `READY`, inače `503` sa trenutnim lifecycle stanjem (`RECOVERING` ili `FAILED`).

### Testni režim i failpoint-i

Failpoint API i kontrole koje menjaju stanje (flush, compact, reset brojača) rade samo uz `TEST_MODE=true` (PI §16.6). Compose ga postavlja i za `standalone` i za `student-tests`. Bez njega ti pozivi vraćaju `400 INVALID_REQUEST`.

Failpoint je imenovano mesto u produkcionom kodu (21 ime, §26). Ime `A.before-B` znači da je A stvarno uspelo, a B još nije počelo. Akcije:

- `PAUSE`: zaustavlja samo tu operaciju dok je test ne pusti;
- `CRASH`: `os.Exit(99)` odmah na hook-u;
- `IO_ERROR`: stvarna operacija skladišta vraća grešku istom granom kao prava greška; postoji za osam imena iz §26.1.

Pregled API-ja (port 8082, detalji u `DESIGN.md`, „`internal/failpoint`“ i „Failpoint HTTP API“):

```text
GET    /admin/v1/failpoints/catalog            21 ime sa akcijama
PUT    /admin/v1/failpoints/{token}            postavi pravilo
GET    /admin/v1/failpoints/{token}            ARMED | TRIGGERED | RELEASED | EXHAUSTED | UNKNOWN
POST   /admin/v1/failpoints/{token}/release    pusti jednu pauziranu operaciju
DELETE /admin/v1/failpoints/{token}            ukloni jedno pravilo
DELETE /admin/v1/failpoints                    ukloni sva pravila i pusti sve pauze
```

Telo `PUT`-a (obavezni su `name` i `action`; podrazumevano `afterHits=0`, `maxTriggers=1`, `pauseTimeoutMs=30000`):

```json
{"name":"wal.after-append.before-sync","action":"PAUSE","afterHits":0,"maxTriggers":1,
 "filters":{"requestId":"CP1-WAL-006.12345.3"},"pauseTimeoutMs":30000}
```

`wal.after-record-prefix` traži `"parameters":{"prefixBytes":N}`.

Hook-ovi oporavka mogu da okinu pre nego što test stigne da ih aktivira kroz API: `dlsm serve` prvo otvara admin port 8082 (u `RECOVERING`) i javni 8080 (`503`), pa tek onda pokreće oporavak. Zato se zadaju kroz `DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64` (§26.3): standardni Base64 JSON niza pravila istog oblika, uz obavezan `token`. Nepostavljena ili prazna promenljiva znači da pravila nema. Neispravna vrednost, ili neprazna vrednost bez `TEST_MODE=true`, prekida pokretanje sa izlazom 2 pre bilo kakve izmene podataka. Pravila se nikad ne čuvaju na volumenu, a vide se i puštaju istim API-jem tokena.

## Struktura repozitorijuma i vlasništvo

```text
cmd/dlsm/           serve, healthcheck, inspect          internal/sstable/    builder, reader, indeks, Bloom, iterator
cmd/dlsm-tests/     izvršavač 33 scenarija, smoke        internal/manifest/   manifest, alokator tableId
internal/record/    zapis, ključ, poređenje              internal/engine/     mutacija, čitanje, flush, compaction, oporavak
internal/fsio/      fajl operacije + failpoint hook      internal/httpapi/    8080 javni, 8082 admin
internal/failpoint/ registar, akcije, katalog            internal/stats/      brojači
internal/wal/       format, writer, reader               test/harness/        proces dete, klijent, čekanja, trag
internal/memtable/                                       test/scenarios/      33 scenarija
test/model/         referentni model (bez produkcionog koda)
docs/spec/          specifikacija (merodavna)            docs/tim/            zadaci po članu
config/cluster.json  Dockerfile  docker-compose.yml  dbctl  reports/
README.md  DESIGN.md  FORMAT.md  AI_USAGE.md  CLAUDE.md  go.mod  go.sum
```

| Član | Oblast | Paketi i fajlovi | Scenariji |
|---|---|---|---|
| Paja | WAL, put mutacije, rotacija | `internal/wal`, `internal/fsio`, `internal/engine/{mutate,rotate}.go`, `inspect wal` | WAL-001…006, FLS-007 |
| Dimi | SSTable i čitanje | `internal/sstable`, `internal/engine/{read,scan}.go`, `inspect sstable` | SST-001…006, API-003 |
| Mita | manifest, flush, compaction | `internal/manifest`, `internal/engine/{flush,compact}.go`, `inspect manifest` | FLS-001…006, CMP-001…005 |
| Boki | jezgro, konkurentnost, oporavak | `internal/record`, `internal/memtable`, `internal/engine/{engine,state,init,recover}.go`, `test/model` | API-001, 002, 004, 005, WAL-007, WAL-008, MDL-001 |
| Fića | platforma i test infrastruktura | `cmd/dlsm`, `cmd/dlsm-tests`, `internal/{httpapi,failpoint,stats}`, `test/harness`, `Dockerfile`, `docker-compose.yml`, `dbctl`, `config/cluster.json`, `README.md` | MDL-002 |

Stanje paketa: `internal/{wal,fsio,record,memtable,manifest}` i `test/model` imaju kod i testove; `internal/engine` ima održavanje (flush, compaction, radnik) i potpise ostalih metoda; `internal/sstable` ima samo `doc.go`. Projekat koristi Go 1.26.5 i samo standardnu biblioteku. `go.sum` je prazan, jer u CP1 nema spoljnih modula.

## Dokumenti

- `DESIGN.md`: granice modula, linearizacija mutacije, brave, rotacija i backpressure, čitanje i spajanje, objavljivanje, oporavak i politika oštećenja, invarijante I1–I9, odluke tima i odstupanja od preporuka, poznata ograničenja (§31.1, PI §24.1). Ovde su opisani i `dbctl`, Docker i Compose, harness, izvršavač i izveštaj.
- `FORMAT.md`: tačni bajtovi WAL-a, SSTable, manifesta i `node.json`, kontrolne sume, verzije formata i hex primeri (§31.2).
- `AI_USAGE.md`: upotreba AI alata po zadatku, način pregleda i validacije i poznate slabosti (§31.3).
- `CLAUDE.md`: pravila rada za članove tima i AI agente; `docs/tim/<ime>.md`: zadaci i pitanja za odbranu po članu.

## Predaja (§31)

Predaje se commit sa tagom, sa kojeg rade sve komande iz §32. Uz njega ide izveštaj celog skupa `./dbctl test checkpoint-1 --seed N`, izvršenog nad tim commit-om i dodatog sa `git add -f reports/checkpoint-1-<N>.json`. `DESIGN.md`, `FORMAT.md` i `AI_USAGE.md` moraju biti provereni prema §31.1–§31.3. Odbrana (§34) se izvodi nad predatim commit-om i čistim volumenima: pre nje `./dbctl reset`, pa `./dbctl build` i `./dbctl up standalone`.
