# Oblast A — upravljački sloj (Raft metapodaci) i raspored čvora

**Vlasnik:** dogovor tima (još nije dodeljen).
**Poseduje:** `internal/partition`, `internal/metadata`, `internal/metaserver`, `internal/metaclient`, `internal/node`, podkomande `dlsm meta`, `inspect metadata`, `inspect routing`, održavanje po particiji (`POST /admin/v1/storage/{flush,compact}?partitionId=`).
**Testovi:** `CP2-META-001` do `CP2-META-004`, `CP2-RTE-001`, `CP2-RTE-006`.
**Procena:** 49–58 sati uz agenta (zbir tabele ispod; procena, ne merenje).

Tvoj deo odgovara na pitanje „ko je nadležan?“: jedna potvrđena mapa sa 16 particija, i čvor koji otvara tačno one lokalne replike koje mu ta mapa dodeljuje (D1, D2, D12).

## Šta da pročitaš (oko 3 sata, posle zajedničkog dela iz `README.md`)

Iz `docs/spec/Checkpoint_2.md`: P0.2, P0.3, P0.5, P0.9; §8 (tačna mapa), §9 (bootstrap komanda, ishodi, postupak), §10 (linearizabilno čitanje, preusmeravanje, keš), §11 (raspored na disku, `node.json`, `partition.json`, `replicaSetDigest`, `UNASSIGNED_PARTITION_DATA`), §13 (pokretanje i spremnost), §26.1 (endpoint-i metapodataka i održavanja po particiji), §28.2 (`inspect metadata`, `inspect routing`), §29.1 „Metapodaci i usmeravanje“, §30.1 (stanja particije i spremnost čvora), §32.1 svi, `CP2-RTE-001` i `CP2-RTE-006` u §32.2, §38 faza A, §40.

Iz `docs/spec/Project_Info.md`: §8.2–§8.3 (Raft samo za metapodatke), §14.2 (HashiCorp Raft v1.7.3), §15–§16 (topologija, heš, raspored), §19 (omotač, linearizabilno čitanje), §23 (trajno skladištenje), §26.1 (klaster spreman za 45 s).

## Kako tvoj deo radi

1. **Particionisanje nije replikacija.** `partitionId = uint32_be(SHA-256(key)[0:4]) mod 16`. Vektor: `alpha` → `8e d3 f6 ad` → `2396255917` → particija 13 (PI §16.2). Aritmetika je neoznačena.
2. **Formula rasporeda nije izvor nadležnosti.** `storage[(p+i) mod 5]` služi samo da se proveri bootstrap mapa i za testove. Posle bootstrap-a važi potvrđena mapa; kad metapodaci nisu dostupni, čvor čeka ili javlja `METADATA_UNAVAILABLE`, nikad ne računa mapu sam (CP2 §10).
3. **Bootstrap je jedna komanda za svih 16 unosa**, primenjena atomski u FSM-u; ishodi iz CP2 §9.2: revizija 1, `ALREADY_BOOTSTRAPPED`, `409 CLUSTER_CONFIG_MISMATCH`, `400 INVALID_REQUEST`. FSM sam proverava sve (ID-jeve, brojeve, različitost, pripadnost primarne, pokrivenost, epohe, formulu); Raft potvrda ne opravdava neispravnu komandu.
4. **Četiri brojača nisu jedna osa:** Raft mandat, indeks Raft dnevnika, `metadataRevision`, `partitionEpoch` (CP2 §8).
5. **Linearizabilno čitanje** prolazi kroz proveru liderstva biblioteke (npr. `VerifyLeader`/`Barrier`), ne kroz lokalni pogled pratioca. Pratilac prosleđuje ili vraća tačno `307 NOT_METADATA_LEADER` sa `leaderId` i `Location`; ne zna lidera → `503 METADATA_UNAVAILABLE` (CP2 §10.1). Izbor prosleđivanje ili preusmeravanje je odluka tima (upisati u `DESIGN.md`).
6. **Raspored čvora:** koren `/var/lib/dlsm/{LOCK,node.json,partitions/p-NN/{partition.json,engine/,replication/}}`; `engine/` je tačno CP1 raspored (CP1 mehanizam se otvara nad `engine/` kao nad `DataDir`). Na praznom volumenu: prvo svi dodeljeni direktorijumi, pa atomski korenski `node.json` sa `initializationComplete=true`; posle toga nedostajući direktorijum particije je gubitak podataka, ne nova replika (CP2 §11).
7. **Pokretanje (CP2 §13)** ti orkestriraš: koraci 1–4 i 10 su tvoji, korak 5 i 7–8 radi oblast C, korak 6 je CP1 oporavak, korak 9 oblast D. Spremnost čvora ne sme da sakrije particiju koja se oporavlja ili je pala (CP2 §30.1).

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički ugovor (`README.md`, zadatak 0) | 3 | `partition.Of`, `metadata.Map`, `metaclient.View` potpisi u repou. |
| 1 | `internal/partition`: `Of`, početni raspored, `ReplicaSetDigest` (CP2 §11, tačno kodiranje) | 2 | Unit test sa vektorom `alpha`→13 i nezavisno izračunatim vektorima; aritmetika `uint32`. |
| 2 | `internal/metadata`: tipovi mape, `BOOTSTRAP_CLUSTER`, potpuna validacija, kanonski bajtovi konfiguracije i `configurationDigest` | 3–4 | Test svake odbijene greške iz CP2 §9.2; `partitions` uvek u numeričkom redosledu; otvoreno pitanje o kanonskim bajtovima zatvoreno ili pretpostavka upisana (`CLAUDE.md` §11). |
| 3 | Raft: `github.com/hashicorp/raft` v1.7.3 i `raft-boltdb/v2` (fiksne verzije u `go.mod`/`go.sum`), FSM sa `Apply`/`Snapshot`/`Restore`, trajno skladište na volumenu meta-čvora, statično članstvo `meta-1..3` | 6–8 | Tri procesa biraju lidera; posle urednog restarta sva tri vraćaju istu reviziju i digest. Zavisnost samo u `metaserver` (skladišni čvor je ne linkuje). |
| 4 | `metaserver` HTTP na 8081: bootstrap (ka lideru), mapa `consistency=linearizable`, 307 ili prosleđivanje, 503; failpoint `metadata.after-bootstrap-commit.before-response` | 4–5 | Pratilac nikad ne vraća zastareo pogled kao `LINEARIZABLE`. |
| 5 | `dlsm meta` podkomanda i podkomanda koja gradi bootstrap zahtev za `dbctl up cluster` (sa oblašću B) | 2 | `dbctl` ostaje POSIX `sh`; heš računa `dlsm` u kontejneru (`CLAUDE.md` §10-L5). |
| 6 | `metaclient`: dohvatanje, najviše jedno preusmeravanje u roku, validacija, `atomic.Pointer` snimak, jedno ograničeno osvežavanje, brojač `metadataMapRefreshes` | 3 | Saobraćaj ide kroz transportni adapter oblasti B (tip poruke `METADATA_LOOKUP`). |
| 7 | `internal/node`: korenski `node.json` i `LOCK`, `partitions/p-NN`, `partition.json`, prva inicijalizacija vs nedostajući podaci, `UNASSIGNED_PARTITION_DATA`, orkestracija CP2 §13, jedan CP1 mehanizam po replici | 8–10 | Neprazan koren bez identiteta odbija rad; nedodeljena particija sprečava spremnost; ništa se prećutno ne pravi ni briše. |
| 8 | Održavanje po particiji: `POST /admin/v1/storage/{flush,compact}?partitionId=` (obavezan parametar u klasteru, `NOT_REPLICA` bez promene fajlova); standalone nepromenjen | 2 | Odgovor nosi čvor, particiju, epohu, lokalni ciljni redni broj i CP1 rezultat (CP2 §26.1). |
| 9 | `inspect metadata`, `inspect routing <key>` | 2 | `routing` ispisuje prefiks digest-a, neoznačen broj, particiju i potvrđeni unos, bez slanja mutacije (CP2 §28.2). |
| 10 | Scenariji META-001…004, RTE-001, RTE-006 | 10–12 | Svaki prolazi sa tri seed-a; osam delova CP2 §31.1 na vrhu testa. |
| 11 | Priprema odbrane | 4 | Odgovaraš bez koda na pitanja sa kraja dokumenta. |

## Tvoji testovi

Tačan postupak, oracle, dozvoljeni i zabranjeni ishodi: CP2 §32.1 i §32.2. Ovde samo ključni dokaz.

| ID | Scenario | Ključni dokaz (CP2 §32) |
|---|---|---|
| META-001 | Tačan početni bootstrap i mapa | Jedna validna komanda stvara tačno zadatu nadležnost sa revizijom `1`. |
| META-002 | Linearizabilno čitanje preko lidera i follower-a | Nijedan peer ne označava nepotvrđen lokalni pogled kao linearizabilan. |
| META-003 | Idempotentnost bootstrap-a i odbijanje nepodudaranja | Ponovni pokušaj ne stvara reviziju `2`; drugačija konfiguracija ne prepisuje nadležnost. |
| META-004 | Uredno ponovno pokretanje metadata grupe | Identitet potvrđene mape opstaje u sva tri nova procesa. |
| RTE-001 | Vektori za hash i raspoređivanje | Svaka komponenta izvodi istu particiju i čita nadležnost iz metapodataka. |
| RTE-006 | Dodeljeni engine-i i spremnost | Čvor ne može da prikrije lokalnu repliku koja nedostaje ili se ne podudara. |

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje |
|---|---|
| `metadata.after-bootstrap-commit.before-response` | Raft je primenio tačnu mapu, a pozivalac možda nema odgovor; ponavljanje mora biti idempotentno (CP2 §29.4). |

## Šta ti treba od drugih i šta daješ

- **Od B:** transportni adapter za HTTP klijenta metapodataka (PI §22), Compose profil klastera i `dbctl up cluster`, failpoint katalog sa tvojim imenom.
- **Od C:** oporavak replikacionog dnevnika i unakrsna provera sa mehanizmom (CP2 §13 koraci 5, 7, 8) kao funkcija koju `node` zove po particiji.
- **Od D:** inicijalizacija `nextPartitionSequence = commitIndex + 1` (korak 9) i stanje particije za spremnost.
- **Daješ svima:** `partition.Of`, `metaclient.View`, `node` kao domaćina mehanizama i dnevnika po particiji.

## Na šta agent najčešće pogreši u tvom delu

- Pravi mapu iz formule kad metapodaci nisu dostupni, ili pri pokretanju „da ubrza“.
- Vraća lokalni pogled pratioca kao `LINEARIZABLE`.
- Bootstrap po particijama (delimična mapa) umesto jedne komande.
- Niz `partitions` iz Go mape (nasumičan redosled, `CLAUDE.md` §10-A17).
- `int32` ili `int` modulo pa negativna particija; heš stringa specifičan za jezik.
- Ponovo pravi direktorijum particije koji nedostaje posle `initializationComplete=true`, ili ga briše kad je nedodeljen.
- Poredi Raft mandat, indeks, reviziju i epohu kao jednu osu.
- Hardkodira reviziju `1` ili epohu `1` umesto da ih prenosi iz mape (CP2 §10.2).

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Izračunaj particiju za zadati ključ i pročitaj njene replike, primarnu i epohu iz `inspect metadata`.
2. Zašto skladišni čvor ne sme sam da izračuna mapu iz formule, iako bi dobio istu tabelu?
3. Šta bi bilo nebezbedno kad bi Raft replicirao i korisničke vrednosti (CP2 §37)?
4. Kako pratilac zna da li sme da odgovori `LINEARIZABLE`?
5. Zašto nedostajući `p-NN` posle inicijalizacije nije nova prazna replika?
6. Koja je razlika između revizije metapodataka, epohe particije i Raft mandata?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Daješ mu ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7.
