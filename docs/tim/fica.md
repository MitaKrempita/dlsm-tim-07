# Fića — platforma i test infrastruktura

**Poseduješ:** `cmd/dlsm`, `cmd/dlsm-tests`, `internal/httpapi`, `internal/failpoint`, `internal/stats`, `test/harness`, `Dockerfile`, `docker-compose.yml`, `dbctl`, `config/cluster.json`, `README.md`.
**Testovi:** `CP1-MDL-002` i okvir u kom se izvršava svih 33.
**Procena:** 41–48 sati uz agenta (zbir tabele ispod; to je procena, ne merenje).

Tvoj deo je na kritičnom putu: bez harness-a i failpoint registra niko ne može da piše scenarije. Cilj je da oba postoje do kraja druge nedelje, makar u najprostijem obliku.

## Šta da pročitaš (oko 90 minuta)

Iz `docs/spec/Project_Info.md`: §14–§18 (tehnologije, interfejsi, portovi, zahtevi, API), §20 (health, status, logovi), §21 (failpoint API), §23–§26 (volumen, repozitorijum, komande, testovi, izveštaj, budžeti).
Iz `docs/spec/Checkpoint_1.md`: §3 (profil izvršavanja), §23–§27 (admin, status, inspect, failpoint-i, logovi), §28 (filozofija testiranja), u §29 „Zajednička pravila za svaki scenario“ i MDL-002, §31–§32 (predaja, komande).

## Kako tvoj deo radi

1. **Tri ulaza.** Port 8080 je javni API (`PUT`, `GET`, `DELETE`, `SCAN`). Port 8082 je admin i test: health, status, flush, compaction, failpoint-i. `./dbctl` je jedina komanda kojom se sve gradi, pokreće i testira.
2. **Failpoint** je imenovano mesto u produkcionom kodu. Test ga aktivira tokenom, sa akcijom i brojanjem pogodaka. `PAUSE` zaustavlja samo tu operaciju dok je test ne pusti. `CRASH` odmah gasi proces. `IO_ERROR` čini da stvarna operacija skladišta vrati grešku. Ime `A.before-B` znači: kad je hook dostignut, A je stvarno uspelo, a B još nije počelo.
3. **Živ nije isto što i spreman.** `/health/live` vraća `200` čim proces radi. `/health/ready` vraća `200` tek kad je oporavak završen; inače `503` sa stanjem.
4. **Test dokazuje tvrdnju.** Za svaki test otkaza mora da se zna: koje trajno stanje je postojalo, koji hook je aktiviran, šta je klijent smeo da vidi, šta je oporavak morao da rekonstruiše, koji dokaz to potvrđuje i šta test ne dokazuje.
5. **Nepoznat ishod.** Ako klijent ne dobije odgovor, mutacija je možda ipak trajna. Test tada čuva dva kandidata modela (sa mutacijom i bez nje), nikad delimičnu vrednost.
6. **Dve organizacije testova:** `dbctl` spolja vodi pravi kontejner, ili izvršavač u slici `student-tests` pokreće isti produkcioni binar kao proces dete nad izolovanim direktorijumom. Naša osnova je proces dete. `student-tests` nikad ne dobija Docker socket.
7. **SIGKILL ne dokazuje fsync.** Posle pada procesa keš operativnog sistema i dalje stigne do diska. Zato specifikacija traži brojače force poziva i zato oni moraju biti istiniti.
8. **Izveštaj** `reports/checkpoint-1-<seed>.json` ima tačno jednu stavku za svaki izabrani ID, piše se pre izlaznog koda, a `SKIPPED` obara ceo skup.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički dogovor interfejsa i vežba na papiru P0.18 (ceo tim) | 3 | Potpis `failpoint.Hit(ctx, ime)` je u repou, makar kao prazna funkcija. |
| 1 | Skelet repoa, `go.mod`, `Dockerfile` (više faza), `docker-compose.yml` (profil `standalone`, imenovani volumen, slika `student-tests`), `config/cluster.json` | 3–4 | `./dbctl build` radi iz čistog checkout-a. |
| 2 | `dbctl`: `build`, `up standalone`, `down`, `reset`, `status`, `logs`, `test`, `inspect` | 3–4 | POSIX `sh`; `down` čuva volumen; `up` čeka `/health/ready`. |
| 3 | `internal/failpoint`: registar, četiri akcije, `afterHits`, `maxTriggers`, filteri, pauza sa rokom, bootstrap iz env-a, API i katalog | 5–6 | Katalog vraća 21 ime; admin API odgovara dok je operacija pauzirana. |
| 4 | Javni API: rutiranje, validacija, omotači uspeha i greške, rok zahteva | 4–5 | Ključevi `.` i `..` rade; svaka greška je JSON omotač. |
| 5 | Admin: health, `/admin/v1/status`, `/admin/v1/storage/status`, `internal/stats` sa resetom, HTTP omotač za flush i compact | 3 | Oblik statusa tačno po §24; nizovi su `[]`, ne `null`. |
| 6 | Logovi: `slog`, JSON Lines | 1 | Polja `timestamp`, `level`, `event`, `nodeId`; bez vrednosti. |
| 7 | `test/harness`: proces dete, čekanje na ready / `TRIGGERED` / izlazak, HTTP klijent, klon volumena, izmena bajta | 4 | Nijedan `time.Sleep` kao uslov. |
| 8 | `cmd/dlsm-tests`: registar 33 ID-ja, `--list`, `--case`, `--seed`, izveštaj, artefakti | 3–4 | `--list` ispisuje tačno 33; izveštaj postoji i kad priprema padne. |
| 9 | MDL-002: okvir kampanje, raspored sa seed-om, mapa pokrivenosti, model kandidata | 6–7 | Vlasnici daju pripremu stanja za svoje hook-ove. |
| 10 | Dimni test na pravom kontejneru: `PUT`, `docker compose kill`, `up`, `GET` | 1–2 | Dokaz da i put kroz Compose radi za nastavnički izvršavač. |
| 11 | Čitanje specifikacije i priprema odbrane | 5 | Umeš da odgovoriš na pitanja sa kraja dokumenta bez koda pred sobom. |

Redosled: 1 → 3 (prazan registar) → 7 → 8 → 4 → ostalo. MDL-002 je poslednji jer mu trebaju svi hook-ovi.

## Tvoj test

**`CP1-MDL-002` — kampanja padova sa seed-om.**

- Najmanje 50 ciklusa pada i restarta. Svaki od 21 failpoint-a aktiviran sa `CRASH` bar jednom, u stanju u kom je njegova granica dostižna.
- `wal.after-record-prefix` sa različitim presecima. Recovery hook-ovi preko bootstrap pravila, svaki bar jednom ponovljen.
- Dodatno, van tih 50: svako od osam `IO_ERROR` mapiranja bar jednom.
- Oštećenja na kloniranom volumenu: kompletan WAL zapis, zaglavlje segmenta, neispravan manifest, nedostajuća referencirana SSTable, oštećena oblast referencirane SSTable. Svako mora dati `FAILED`.
- Zaštita pokretanja: drugi proces nad istim direktorijumom mora pasti bez ometanja prvog; neprazan volumen bez `node.json` ili sa pogrešnim odbija pokretanje; neprazan volumen bez manifesta se ne inicijalizuje kao prazan.
- Najviše jedna mutacija ili operacija održavanja u toku u trenutku pada.
- Oracle: posle svakog zdravog oporavka stanje odgovara bar jednom kandidatu, a svaka potvrđena operacija je u svim kandidatima.
- Zabranjeno: „posle pada je sve dozvoljeno“, pokrivenost failpoint-a ubijanjem u približnom trenutku, seed koji ne može da ponovi trag.

## Failpoint okvir

Ti ne poseduješ pojedinačne hook-ove, nego mehanizam i katalog. Hook-ove u kod stavljaju vlasnici:

| Vlasnik | Hook-ovi |
|---|---|
| Paja | četiri `wal.*`, `memtable.after-apply.before-response`, dva `rotation.*` |
| Dimi | tri `sstable.*`, `scan.after-snapshot.before-merge` |
| Mita | dva `manifest.*`, dva `flush.*`, tri `compaction.*` |
| Boki | tri `recovery.*` |

Kontrolni API (port 8082, samo uz `TEST_MODE=true`): `GET /admin/v1/failpoints/catalog`; `PUT /admin/v1/failpoints/{token}` sa `name`, `action`, `afterHits`, `maxTriggers`, `filters`, `errorCode`, `pauseTimeoutMs`, `parameters`; `GET` istog tokena vraća `ARMED`, `TRIGGERED`, `RELEASED`, `EXHAUSTED` ili `UNKNOWN`; `POST …/release`; `DELETE` jednog ili svih.

## Na šta agent najčešće pogreši u tvom delu

Ceo spisak je u `CLAUDE.md` §10, grupe I, J, K i L. Najskuplje greške:

- `CRASH` kao `panic`, kao povratak greške ili kao SIGKILL sebi. U kontejneru je proces PID 1 i taj signal se ignoriše; mora `os.Exit` na samom hook-u.
- `http.ServeMux` za `/v1/kv/{key}`: ključevi `.` i `..` dobijaju `301` pre handlera.
- `omitempty` koji izbaci `partitionId: 0` i `epoch: 0`; `nil` slice koji postane `null`.
- Base64 dekodiran preko `[]byte` polja ili običnog `StdEncoding`, koji prihvataju prelome reda.
- Status ili failpoint API koji uzima bravu mehanizma i zaledi se tokom `PAUSE`.
- `restart:` politika u Compose-u, pa se srušen kontejner sam podigne.
- `dbctl down` sa `-v`, ili bash sintaksa u `dbctl`.
- Scenario koji čeka sa `sleep` umesto na stanje tokena ili izlazak procesa.
- Montiranje Docker socket-a u `student-tests`.

## Šta ti treba od drugih i šta daješ

- **Od Bokija:** interfejs mehanizma i strukturu statusa (ti je samo serijalizuješ).
- **Od Mite:** rezultate ručnog flush-a i compaction-a sa poljima iz §23.
- **Od svih:** `inspect` potkomande za njihov format i pripremu stanja za njihove hook-ove u MDL-002.
- **Daješ svima:** `failpoint.Hit`, harness, izvršavač, `dbctl`, HTTP sloj.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Šta tačno dokazuje to što je failpoint `wal.after-sync.before-memtable` dostignut?
2. Zašto je `sleep(100)` pa ubijanje procesa loš test, i čime ga zamenjujemo?
3. Zašto SIGKILL test ne može da dokaže da je `Sync` pozvan?
4. Kako test tretira mutaciju na koju klijent nije dobio odgovor?
5. Zašto `IO_ERROR` mora da prođe kroz istu granu koda kao prava greška?
6. Koja je razlika između `/health/live` i `/health/ready`?
7. Zašto `student-tests` ne sme da ima Docker socket i kako onda rušimo proces?
8. Kako iz izveštaja i seed-a ponoviti scenario koji je pao?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Ti mu daješ ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj; tvrdnja da test prolazi bez izlaza komande ne važi. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7; ako ne umeš da ga ponoviš svojim rečima, zadatak nije gotov.
