# Oblast C — trajno stanje protokola

**Vlasnik:** dogovor tima (još nije dodeljen).
**Poseduje:** `internal/replog`, `internal/protocol` (identitet operacije, kanonski digest), CP2 dopune `internal/wal` (identitet u zapisu), `internal/record` i `internal/memtable` (nošenje identiteta), `internal/engine/apply.go` (`ApplyCommitted`), `internal/replication/{backup,recover}.go`, `inspect replication`, CP2 dopuna `inspect wal`.
**Testovi:** `CP2-REP-005`, `CP2-REP-006`, `CP2-REP-009`, `CP2-REP-010`, `CP2-OBS-002`.
**Procena:** 54–66 sati uz agenta (procena, ne merenje).

Tvoj deo je sve što replika trajno zna o protokolu: šta je pripremila, o čemu je doneta COMMIT odluka i šta je stvarno u lokalnom LSM mehanizmu. Bez tvog dela ponovljena poruka ne bi bila idempotentna (D7), a konflikt identiteta ne bi bio otkriven (D8).

## Šta da pročitaš (oko 3 sata, posle zajedničkog dela iz `README.md`)

Iz `docs/spec/Checkpoint_2.md`: P0.6–P0.8 (zašto replikacioni dnevnik nije LSM WAL); §2; §5; §7 (D3–D8); §11 (direktorijum `replication/`); §12 ceo (`applyCommitted`, identitet u trajnim zapisima, idempotentna primena, razrešavanje verzija); §13 koraci 5–8 i pasus o `UNRESOLVED_PREPARE`; §14 ceo; §16 ceo; §17 ceo; §18 ceo; §19.3; §21; §26.2; §28.2 (`inspect replication`); §29.1 „Skladištenje replikacionog dnevnika“ i „Protokol pomoćne replike“; §29.2; §31.4; u §32.3 `REP-005`, `REP-006`, `REP-009`, `REP-010`; u §32.5 `OBS-002`; §34.2; Dodatak A.

Iz `docs/spec/Checkpoint_1.md` (osvežavanje): §15, §16, §21.1 koraci 7–13; `FORMAT.md` „WAL“ i `CLAUDE.md` §10 grupe A i B (sva pravila okvira, force-a i odsecanja važe i za replikacioni dnevnik).

## Kako tvoj deo radi

1. **Dva dnevnika, dva pitanja.** CP1 WAL: „koje zapise korisničkih podataka mehanizam mora ponovo da primeni?“ Replikacioni dnevnik: „dokle je ova replika stigla u P/C/A protokolu?“ Svaka replika particije ima oba (CP2 §16).
2. **P/C/A su kumulativni i svaki je trajan pre objave.** Pun okvir u memoriji → svi bajtovi → force → tek onda stanje u memoriji i odgovor (CP2 §16.1). Isti zakon kao CP1 I1/I2, samo za protokolske činjenice.
3. **Nepotpun završni okvir vs oštećenje:** ista pravila kao CP1 WAL (`CLAUDE.md` §10-B11). Kompletan okvir sa lošim CRC-om, praznina u rednim brojevima, konfliktan duplikat ili nemoguć prelaz → neuspeh particije, nikad tiha popravka.
4. **Identitet u CP1 WAL zapisu (CP2 §12.1).** Prva stvarna primena čuva `partitionId`, `partitionEpoch`, `partitionSequence`, `operationDigest` u WAL zapisu i kasnije u SSTable zapisu (SSTable deo: oblast E). Lokalni `mutationSequence` i `partitionSequence` su različiti prostori.
   **Predlog za standalone kompatibilnost** (odluka vlasnika, upisati u `FORMAT.md` po `CLAUDE.md` §8.3): standalone i dalje piše CP1 okvir verzije 1 bajt-za-bajt (CP1 `WAL-002` nezavisno računa `30 + k + v`), a nova verzija zapisa sa poljima identiteta koristi se samo kad identitet postoji; reader prihvata obe.
5. **`ApplyCommitted` (CP2 §12.2):** tačan već primenjen ID i digest → `ALREADY_APPLIED` bez novog lokalnog rednog broja; isti ID, drugi digest → `OPERATION_CONFLICT`; sledeći uzastopni → normalan CP1 put (okvir, `Sync`, MemTable); praznina → `SEQUENCE_GAP`; pogrešna epoha → tačna greška epohe. Kako mehanizam pamti identitet i posle flush-a i compaction-a je odluka koju beležiš u `DESIGN.md`.
6. **Pomoćna replika:** `PREPARE` nikad ne zove mehanizam (D4). `COMMIT` radi force `COMMIT` zapisa **pre** primene, pa `ApplyCommitted`, pa force `APPLIED` (CP2 §18.1). `ALREADY_COMMITTED` nije dokaz za kvorum primene; dokaz je `appliedIndex`.
7. **Pokretanje (CP2 §13 koraci 5, 7, 8):** usamljen završni `PREPARE` → `UNRESOLVED_PREPARE`, particija nespremna; `COMMIT` bez `APPLIED` se dovršava samo kad identitet u mehanizmu čini primenu idempotentnom. Ne nagađaj CP3.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički ugovor (`README.md`, zadatak 0) | 3 | `OperationID`, `MutationDigest`, `ApplyCommitted` i proširenje `record` u repou. |
| 1 | `internal/protocol`: `OperationID`, `p<p>-e<e>-s<s>`, kanonski enkoder i SHA-256 digest (CP2 §14.2) | 2–3 | Unit test sa ručno izvedenim bajtovima; `DELETE` i prazan `PUT` imaju različit digest; hex primer u `FORMAT.md`. |
| 2 | Format `replication.log` u `FORMAT.md` (zaglavlje: magic, verzija, `configurationDigest`, `nodeId`, `partitionId`, epoha nastanka; okviri P/C/A), koder i dekoder | 4–5 | Round-trip test i test oštećenja svakog polja (`CLAUDE.md` §8.3). |
| 3 | Pisac dnevnika kroz `fsio`; failpoint-i `replication.journal.*`; `IO_ERROR` → put upisa particije neuspešan, bez daljeg dopisivanja | 3–4 | Isti obrasci kao CP1 writer: tačan `n`, bez `bufio`, bez ponovnog `Sync`. |
| 4 | Skener i oporavljeno stanje: tabela operacija, uzastopni prepared/committed/applied indeksi, kategorije oštećenja, odsecanje nepotpunog kraja | 4–5 | Ponovljen oporavak ništa ne dopisuje i ništa više ne odseca. |
| 5 | Identitet u CP1 WAL zapisu (verzija formata, reader za obe verzije), `record`/`memtable` nose identitet, `inspect wal` ga ispisuje | 5–6 | Svih 33 CP1 testa prolazi; FORMAT.md ima hex primer novog okvira. |
| 6 | `engine.ApplyCommitted` (`internal/engine/apply.go`) i oporavak identiteta u mehanizmu | 5–6 | Unit testovi za svih pet redova CP2 §12.2; ponovljena primena ne troši `mutationSequence`. |
| 7 | Handleri pomoćne replike `prepare`, `commit`, `progress` (`replication/backup.go`), tabela CP2 §17.2; failpoint-i `replication.replica.*`; brojači `replicationPrepareReceived`, `replicationCommitReceived`, `replicationDuplicateMessages`, `replicationOperationsApplied` | 6–8 | Svaki red tabele duplikata i odbijanja ima test bez promene skladišta. |
| 8 | Unakrsna provera pri pokretanju (`replication/recover.go`), `UNRESOLVED_PREPARE` | 3–4 | Particija ostaje `RECOVERY_REQUIRED`, nikad prećutno `READY`. |
| 9 | `inspect replication --node --partition` | 2–3 | Samo čita; `VALID`, `TORN_TAIL`, `CORRUPT`, `UNRESOLVED_PREPARE`; podrazumevano bez bajtova vrednosti (CP2 §28.2). |
| 10 | Scenariji REP-005, REP-006, REP-009, REP-010, OBS-002 | 10–12 | Svaki prolazi sa tri seed-a. |
| 11 | Priprema odbrane | 4 | Odgovaraš bez koda na pitanja sa kraja dokumenta. |

## Tvoji testovi

Tačan postupak i oracle: CP2 §32.3 i §32.5.

| ID | Scenario | Ključni dokaz (CP2 §32) |
|---|---|---|
| REP-005 | Duplirana isporuka PREPARE i COMMIT poruka | Interni ponovni pokušaji dopisuju/primenjuju tačno jednom. |
| REP-006 | Konfliktni duplikat operacije | Isti identitet nikada ne može da označava različite bajtove. |
| REP-009 | Uredno ponovno pokretanje posle potpune konvergencije | Dnevnici, engine-i i indeksi rekonstruišu potpun model. |
| REP-010 | Idempotentna lokalna primena potvrđene operacije | Ponovna primena jednog distribuiranog identiteta ne troši drugi WAL/lokalni redni broj. |
| OBS-002 | Klasifikacije offline inspektora | Validni, nepotpuni, oštećeni i nerazrešeni dnevnici razlikuju se bez popravke. |

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje | `IO_ERROR` |
|---|---|---|
| `replication.journal.before-record-append` | Nijedan bajt novog P/C/A okvira ne postoji. | Da: bez okvira, bez uspeha prelaza, put upisa particije neuspešan (CP2 §29.2). |
| `replication.journal.after-record-append.before-sync` | Pun okvir je predat fajlu, trajnost nije dokazana. | Da: stanje se ne objavljuje, bez daljeg dopisivanja do restarta. |
| `replication.journal.after-sync.before-state-publish` | Okvir je trajan, stanje u memoriji nije promenjeno. | — |
| `replication.replica.after-prepare-force.before-response` | Pomoćna replika ima trajnu pripremu, primarna nema potvrdu. | — |
| `replication.replica.after-commit-force.before-local-apply` | COMMIT je trajan, LSM kopija zaostaje. | — |
| `replication.replica.after-local-apply.before-applied-marker` | Force LSM WAL-a je gotov, oznaka `APPLIED` zaostaje. | — |
| `replication.replica.after-applied-marker.before-response` | `APPLIED` je trajan, primarna nema odgovor. | — |

Sva tri `replication.journal.*` prihvataju filtere čvora, particije, vrste zapisa, ID-ja operacije, ID-ja zahteva i broja aktiviranja (CP2 §29.1).

## Šta ti treba od drugih i šta daješ

- **Od A:** direktorijum `replication/` i `engine/` po particiji, poziv tvoje unakrsne provere u CP2 §13.
- **Od B:** peer rute ka tvojim handlerima, failpoint filteri.
- **Od D:** mutex particije i stanje u koje se objavljuju prelazi; primarna zove tvog pisca dnevnika i `ApplyCommitted`.
- **Od E:** SSTable zapis nosi identitet (CP2 §12.1, §12.3).
- **Daješ D:** pisac i skener dnevnika, `ApplyCommitted`, handlere pomoćne replike.
- **Daješ svima:** `OperationID` i `MutationDigest`.

## Na šta agent najčešće pogreši u tvom delu

- `PREPARE` handler upisuje u mehanizam „da bude spremno“ (krši D4).
- Primena u mehanizam pre force-a `COMMIT` zapisa.
- Duplikat dobija novi okvir dnevnika ili nov `mutationSequence`.
- Konflikt digest-a tretiran kao ponavljanje; ili digest preko JSON-a, `requestId`, `messageId` ili vremena.
- Sortiranje zapisa dnevnika pri oporavku da se „popravi“ praznina.
- `UNRESOLVED_PREPARE` razrešen nagađanjem (COMMIT ili odbacivanje) umesto `RECOVERY_REQUIRED`.
- Promena CP1 WAL okvira koja obara CP1 testove u standalone profilu.
- Brojanje `ALREADY_COMMITTED` kao člana kvoruma primene.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Zašto replikacioni dnevnik nije isto što i CP1 WAL ili Raft dnevnik?
2. Zašto COMMIT mora biti trajan pre lokalne primene, a `APPLIED` posle nje?
3. Kako duplirani COMMIT sa novim `messageId` ima isti efekat? Pokaži liniju koja to obezbeđuje.
4. Šta se dešava ako proces padne između force-a mehanizma i `APPLIED` oznake?
5. Po čemu se `TORN_TAIL` razlikuje od `CORRUPT` u replikacionom dnevniku?
6. Zašto usamljen `PREPARE` posle restarta drži particiju nespremnom u CP2?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Daješ mu ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7.
