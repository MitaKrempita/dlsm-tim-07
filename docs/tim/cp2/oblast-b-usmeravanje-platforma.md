# Oblast B — usmeravanje, transport i platforma

**Vlasnik:** Fića.
**Poseduje:** `internal/router`, `internal/transport`, `internal/protocol` (omotač, tipovi poruka, kodovi grešaka), CP2 dopune `internal/httpapi` (peer server na 8081, klasterski status, mrežna pravila na 8082), `internal/failpoint` (CP2 katalog, filteri, `RETURN_ERROR`), `internal/stats` (CP2 brojači), `cmd/dlsm` (klasterski `serve`), `cmd/dlsm-tests` (paket `checkpoint-2`), `test/harness` (klaster), `test/scenarios/cp2` (izvršavač), `docker-compose.yml`, `Dockerfile`, `dbctl`, `config/cluster.json`, `README.md`.
**Testovi:** `CP2-RTE-002` do `CP2-RTE-005`, `CP2-OBS-001`, `CP2-MDL-002`.
**Procena:** 54–66 sati uz agenta (procena, ne merenje).

Tvoj deo je put zahteva od klijenta do ovlašćenog handler-a i alat kojim testovi kontrolišu svaku poruku. Ulazni čvor nije nadležan za podatke; on samo pronalazi nadležnog i nikad ne pravi petlju (D10).

## Šta da pročitaš (oko 3 sata, posle zajedničkog dela iz `README.md`)

Iz `docs/spec/Checkpoint_2.md`: P0.2, P0.10; §3 (profil klastera), §4, §14.1 (`requestId` vs `messageId`), §15 ceo (algoritam usmeravanja, slika 5, interni zahtev), §20.1 (usmeravanje ne drži bravu tokom mrežnog I/O), §21 (javni omotač i neizvesnost), §26 ceo (endpoint-i, kodovi, preslikavanje u javne kodove), §27 (status i brojači, reset), §28.1 (logovi), §29 (katalog, `RETURN_ERROR` za `routing.*` i `scan.distributed.*`), §30 (mrežna pravila, tipovi poruka, stanja particija), §31.2 (zajednička pravila scenarija), §32.2 `RTE-002`…`RTE-005`, §32.5 `OBS-001`, §32.6 `MDL-002`, §33–§35.

Iz `docs/spec/Project_Info.md`: §15–§17 (servisi, portovi, zaglavlja), §18 (javni API i omotač greške), §19 (omotač), §20 (status, logovi), §21 (failpoint API), §22 (mrežna pravila), §24–§26 (repo, testovi, izveštaj, budžeti: ceo CP2 skup 8 minuta, klaster spreman 45 s).

## Kako tvoj deo radi

1. **Algoritam ulaznog čvora (CP2 §15.1):** validacija bez dodira stanja → `partition.Of` → jedan nepromenljiv pogled mape → lokalni primarni handler ili tačno jedno prosleđivanje sa `routeHop=1`, istim `requestId`, novim `messageId`, particijom, epohom, revizijom, izvorom, ciljem i preostalim rokom → pretvaranje u javni omotač sa stvarnom particijom i epohom.
2. **Isti handler za oba puta.** Lokalni poziv i dekodiran udaljeni zahtev zovu istu funkciju oblasti D (CP2 §15, „Posledica za implementaciju“); inače jedan put zaboravi proveru epohe.
3. **Primalac nikad ne prosleđuje dalje.** `routeHop > 1` → `409 ROUTING_LOOP`. Osvežavanje mape je jednom, samo na `NOT_PRIMARY`/`STALE_EPOCH`/`METADATA_REVISION_MISMATCH`, unutar originalnog roka; ne resetuje rok.
4. **Transportni adapter** je jedini izlaz za interni HTTP (podaci, metapodaci, scatter–gather; PI §22). Pravila mrežne igre deluju na stvarnu poruku i beleže dostignuto stanje da test čeka dokaz, ne `sleep`.
5. **Brojači na granicama iz CP2 §27.2**, reset jednom atomskom epohom; reset ne dira revizije, epohe, redne brojeve, dnevnike ni failpoint-e.
6. **Platforma:** osam kontejnera (`meta-1..3`, `storage-1..5`), svaki svoj volumen na `/var/lib/dlsm`, bez `restart:` politike; `dbctl up cluster` gradi bootstrap i čeka spremnost kroz Docker; `student-tests` ne montira Docker socket.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički ugovor (`README.md`, zadatak 0) | 3 | Omotač, kodovi, tipovi poruka, API mrežnih pravila i failpoint katalog u repou. |
| 1 | `internal/protocol`: omotač (PI §19), tipovi poruka (CP2 §30), kodovi (CP2 §26.2) i preslikavanje internih kodova u javne (`STORAGE_IO`, `NO_QUORUM`, `REPLICA_RECOVERING`, `PARTITION_UNAVAILABLE`) | 2 | Tipizirane strukture, bez `map[string]any` (`CLAUDE.md` §10-I12). |
| 2 | `internal/transport` i `PUT|GET|DELETE /admin/v1/network-rules/{token}` sa konvencijama failpoint tokena | 6–8 | Svaka akcija iz PI §22 ima test; podudaranje po svim poljima iz CP2 §30; samo uz `TEST_MODE`. |
| 3 | `internal/failpoint`: 17 CP2 imena u katalogu, filteri `nodeId`, `partitionId`, vrsta zapisa, `operationId`, akcija `RETURN_ERROR` | 3–4 | Katalog navodi svih 21 CP1 + 17 CP2 imena; CP1 ponašanje nepromenjeno. Pazi: CP1 `MDL-002` (`test/scenarios/mdl002_plan.go`, `crashHooks`/`ioErrorHooks`) planira pad na **svakom** imenu iz kataloga u standalone profilu, a `failpoint/rule_test.go`, `httpapi/admin_test.go` i `cmd/dlsm/e2e_test.go` očekuju tačno 21; CP2 imena ne smeju ući u CP1 matricu (npr. katalog po režimu ili filter po imenu). Hook-ovi `replication.journal.*` već se zovu iz `internal/replog/writer.go` (Paja) i čekaju samo unos u katalog. |
| 4 | `internal/router` i javni API 8080 na skladišnim čvorovima; validacija primljenog omotača; failpoint `routing.after-map-snapshot.before-forward`; brojači `routesLocal`, `routesForwarded`, `routingRefreshRetries` | 8–10 | Ne drži bravu tokom mrežnog I/O; `RETURN_ERROR` ne šalje zahtev i ne troši redni broj (CP2 §29.3). |
| 5 | Peer server 8081 (sve rute iz CP2 §26.1 ka handlerima oblasti C, D, E); `GET /admin/v1/status` sa sažetkom particija; `GET /admin/v1/replication/status[/{p}]` (podaci od D); `POST /admin/v1/replication/stats/reset` | 4–5 | Sopstveni dispečer kao na 8080 (`CLAUDE.md` §10-I1); svaka greška je JSON omotač bez korisničkih bajtova. |
| 6 | Docker: Compose profil `cluster`, `dbctl up cluster` (bootstrap, čekanje spremnosti ≤ 45 s), `status`, `inspect … --node --partition`, `test checkpoint-2` | 4–6 | Komande iz CP2 §35 rade iz čistog checkout-a; standalone profil nepromenjen. `dlsm inspect replication --data-dir=<dir> --partition=<p>` već postoji (Paja); `dbctl inspect replication --node <storage-id> --partition <p>` treba samo da izabere volumen tog čvora i prosledi `--partition`. |
| 7 | `test/harness` za klaster: izolovan projekat po scenariju (osam praznih volumena), klijenti ka svakom čvoru, trag sa `messageId`/`operationId`, klijent mrežnih pravila, čišćenje | 6–8 | Isto kao CP1: bez automatskog ponavljanja, ograničeno čekanje, idempotentno čišćenje (CP2 §31.2). |
| 8 | `cmd/dlsm-tests`: paket `checkpoint-2`, `--list` tačno 30 ID-jeva, izveštaj sa poljima iz CP2 §35 | 2 | `--case` ne pokreće druge slučajeve. |
| 9 | Scenariji RTE-002…005, OBS-001, MDL-002 | 12–14 | Svaki prolazi sa tri seed-a; MDL-002 pokriva svaku granicu iz kataloga. |
| 10 | Priprema odbrane | 4 | Odgovaraš bez koda na pitanja sa kraja dokumenta. |

## Tvoji testovi

Tačan postupak i oracle: CP2 §32.2, §32.5, §32.6.

| ID | Scenario | Ključni dokaz (CP2 §32) |
|---|---|---|
| RTE-002 | PUT preko svakog ulaznog čvora | Svaki storage ulazni čvor stiže tačno do stvarne primarne replike. |
| RTE-003 | GET i DELETE preko čvorova koji nisu primarna replika | Sve javne operacije nad jednim ključem dele semantiku rutiranja sa ograničenim brojem skokova. |
| RTE-004 | Nevalidni/zastareli omotači nadležnosti | Primalac odbija pogrešnu particiju, ulogu, epohu ili digest pre promene stanja. |
| RTE-005 | Ograničeno prosleđivanje bez petlje | Jedan zahtev ima najviše jedan skok prosleđivanja između storage čvorova. |
| OBS-001 | Status, brojači i trag se slažu | Operateri rekonstruišu rutiranje, kvorum i napredak bez nagađanja iz tekstualnih log-ova. |
| MDL-002 | Kampanja kontrolisanih poremećaja protokola sa seed-om | Svaka granica protokola i podržani transportni ponovni pokušaj čuvaju tačan model i postižu pokrivenost. |

## Tvoji failpoint-i i mrežna pravila

| Ime | Šta dostizanje dokazuje | `RETURN_ERROR` |
|---|---|---|
| `routing.after-map-snapshot.before-forward` | Ulazni čvor ima jedan nepromenljiv pogled nadležnosti. | `INTERNAL_ERROR` kroz javni omotač; ne šalje interni zahtev, ne troši redni broj, čuva rok i `requestId` (CP2 §29.3). |

Mrežna pravila: akcije `DROP_REQUEST`, `DROP_RESPONSE`, `DELAY_REQUEST`, `DELAY_RESPONSE`, `DUPLICATE_REQUEST`, `REJECT`; tipovi poruka `METADATA_LOOKUP`, `ROUTED_MUTATION`, `ROUTED_GET`, `PARTITION_SCAN`, `REPLICATION_PREPARE`, `REPLICATION_COMMIT`, `REPLICATION_PROGRESS` (CP2 §30).

## Šta ti treba od drugih i šta daješ

- **Od A:** `partition.Of`, `metaclient.View`, `node` (domaćin particija), podkomanda za bootstrap zahtev.
- **Od C, D, E:** handleri za sve interne rute i podaci za status.
- **Daješ svima:** transport, omotač i kodove, failpoint katalog i filtere, harness za klaster i izvršavač.

## Na šta agent najčešće pogreši u tvom delu

- Primalac prosleđuje dalje umesto `ROUTING_LOOP`; ili ulazni čvor osvežava mapu u petlji do isteka roka.
- Drugačiji kod puta za lokalni i udaljeni primarni poziv.
- Interni ID-jevi čvorova u običnom javnom uspešnom odgovoru (CP2 §15.3).
- Go `http.Transport` tiho ponavlja zahtev; isti `messageId` za ponovljeni pokušaj (svaki pokušaj dobija nov, CP2 §14.1).
- Mrežno pravilo „simulira“ stanje umesto da odloži, duplira ili odbaci stvarnu poruku.
- Brojači zagađeni bootstrap-om i proverama spremnosti (test čita priraštaj od epohe reseta).
- `sleep` umesto čekanja na dokaz pravila ili failpoint-a.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Pokaži u kodu da lokalni i udaljeni put stižu do istog primarnog handler-a.
2. Zašto `requestId` nije identitet operacije i zašto ponovljeni pokušaj dobija nov `messageId`?
3. Šta sprečava zastareli ruter da naloži pomoćnoj replici da menja podatke?
4. Kad sme ulazni čvor da osveži mapu i zašto samo jednom?
5. Kako test zna da je `DROP_RESPONSE` stvarno okinuo pre nego što proveri ishod?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Daješ mu ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7.
