# Oblast D — protokol primarne replike i konkurentnost

**Vlasnik:** dogovor tima (još nije dodeljen).
**Poseduje:** `internal/replication/{primary,state,barrier,convergence}.go`, `test/model/cluster`, podaci za `GET /admin/v1/replication/status[/{p}]`, glavni autor `PROTOCOL.md`.
**Testovi:** `CP2-REP-001`, `CP2-REP-002`, `CP2-REP-003`, `CP2-REP-004`, `CP2-REP-007`, `CP2-REP-008`, `CP2-MDL-001`.
**Procena:** 50–58 sati uz agenta (procena, ne merenje).

Tvoj deo je srce CP2 (5 od 12 poena implementacije, CP2 §36.1): primarna replika serijalizuje mutacije particije, donosi trajnu COMMIT odluku posle kvoruma pripreme i vraća uspeh tek posle kvoruma primene (D3, D5, D6, D9).

## Šta da pročitaš (oko 3 sata, posle zajedničkog dela iz `README.md`)

Iz `docs/spec/Checkpoint_2.md`: P0.4, P0.6, P0.7 (slika 2), P0.10, P0.11; §5; §7 (D3, D5, D6, D9); §13 korak 9; §19 ceo; §20 ceo; §21; §22; §23 (barijera čitanja); §27 (status, `peerProgress`, stanja); §29.1 „Protokol mutacije na primarnoj replici“ i `replication.convergence.before-retry`; §29.4; §30.1; §31.3–§31.4; u §32.3 `REP-001`…`REP-004`, `REP-007`, `REP-008`; u §32.6 `MDL-001`; §34.3 (`PROTOCOL.md`); Dodatak A i A.1.

Iz `docs/spec/Checkpoint_1.md` (osvežavanje): §13 (brave), `CLAUDE.md` §10 grupa H.

## Kako tvoj deo radi

1. **Rečenica za tablu:** „P kvorum čini nameravanu mutaciju oporavljivom; C čini odluku nepovratnom; A kvorum dozvoljava javni uspeh“ (CP2 §19).
2. **Redosled CP2 §19.1 (14 koraka)** je granica na kojoj test pauzira: mesto particije → `commitIndex == appliedIndex` → sledeći `partitionSequence` → digest → force lokalnog `PREPARE` → `PREPARE` obema pomoćnim konkurentno → kvorum pripreme (primarna + jedna **različita dodeljena** pomoćna) → force lokalnog `COMMIT` (tačka linearizacije) → `ApplyCommitted` → force `APPLIED` → `COMMIT` obema → kvorum primene → objava napretka, oslobađanje mesta, odgovor → pozadinska konvergencija treće.
3. **Jedna mutacija u toku po particiji, particije nezavisne.** Bez globalne brave čvora dok se čeka replika (CP2 §20); redosled brava CP2 §20.2.
4. **Rok pre i posle COMMIT-a (CP2 §21):** pre lokalnog COMMIT-a rok sme da zaustavi rad i ostavi izričito pripremljeno stanje; posle COMMIT-a rok određuje samo da li pozivalac još dobija odgovor, a operacija se završava.
5. **Barijera čitanja (CP2 §23.2):** `GET` i podskeniranje čekaju `appliedIndex == commitIndex` i uzimaju taj par uz pogled mehanizma; pripremljena vrednost nikad nije vidljiva (D4, D9).
6. **Konvergencija (CP2 §22):** isti ID operacije, nikad nov redni broj; isporuka po pomoćnoj replici uređena po `partitionSequence`; ograničeno ponavljanje sa razmakom; konfliktan digest → neuspeh particije.

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički ugovor (`README.md`, zadatak 0) | 3 | Interfejs primarnog handler-a (`replication.Partition`) u repou. |
| 1 | Stanja particije (CP2 §30.1), atomski objavljen snimak statusa, `peerProgress`, `inFlightOperationId`, `lastProtocolError` | 4 | Status ne uzima bravu particije (`CLAUDE.md` §10-H3). |
| 2 | Protokol primarne replike (`primary.go`), CP2 §19.1 koraci 1–13; failpoint-i `replication.primary.*`; brojači `replicationPrepareSent`, `replicationCommitSent`, `replicationQuorumCompletions` | 8–10 | Kvorum broji različite dodeljene čvorove po `appliedIndex`, nikad dupli odgovor istog čvora. |
| 3 | Barijera čitanja (`barrier.go`) za oblast E; `PARTITION_NOT_APPLIED` | 3 | Čitanje tokom samo pripremljene mutacije vraća staro stanje ili čeka. |
| 4 | Konvergencija (`convergence.go`), stanje `CONVERGING`, failpoint `replication.convergence.before-retry`, brojač `replicationConvergenceRetries`; konstante ponavljanja u `DESIGN.md` | 5–6 | Ne drži mesto particije posle odgovora; nova mutacija napreduje dok treća zaostaje. |
| 5 | `nextPartitionSequence = commitIndex + 1` pri pokretanju (CP2 §13 korak 9) | 1 | Primarna ne koristi ponovo redni broj posle restarta. |
| 6 | `test/model/cluster`: 16 mapa i protokolski model (CP2 §31.3) | 5–6 | `deps_test` dokazuje da model ne uvozi produkcioni kod. |
| 7 | `PROTOCOL.md` (CP2 §34.3), tabele prelaza zajedno sa oblašću C | 3–4 | Opisuje predati kod, ne prepisuje specifikaciju. |
| 8 | Scenariji REP-001…004, REP-007, REP-008, MDL-001 | 14–16 | Svaki prolazi sa tri seed-a. |
| 9 | Priprema odbrane | 4 | Odgovaraš bez koda na pitanja sa kraja dokumenta. |

## Tvoji testovi

Tačan postupak i oracle: CP2 §32.3 i §32.6.

| ID | Scenario | Ključni dokaz (CP2 §32) |
|---|---|---|
| REP-001 | Jedan PUT kroz ceo protokol | PREPARE, COMMIT, primena, APPLIED i kvorum za odgovor nastupaju propisanim redosledom. |
| REP-002 | Istorija prepisivanja i brisanja | Redni brojevi particije, tombstone zapisi i konačni podaci slažu se na svim replikama. |
| REP-003 | Zakasnela treća replika i nedostupan kvorum | WQ=2 dozvoljava odgovor uz jednu zaostalu repliku, nikad samo sa primarnom; konvergencija do RF=3 se završava. |
| REP-004 | Nevidljivost pripremljenog stanja i barijera čitanja | PREPARE nije vidljiv, a trajni COMMIT ne sme biti zaobiđen zato što primena kasni. |
| REP-007 | Konkurentne mutacije u jednoj particiji | Jedna particija ima jedan neprekinut redosled koji određuje primarna replika. |
| REP-008 | Nezavisan napredak particija | Pauzirana particija ne stvara protokolsku bravu za ceo čvor. |
| MDL-001 | Distribuirani model mašine stanja sa seed-om | Hiljade operacija preko proizvoljnih ulaznih čvorova odgovaraju nezavisnom modelu kroz održavanje i restarte. |

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje |
|---|---|
| `replication.primary.after-prepare-force.before-send` | Tačna mutacija je trajna samo na primarnoj; nevidljiva, bez COMMIT-a. |
| `replication.primary.after-prepare-quorum.before-commit` | Dve trajne pripreme, nema COMMIT odluke; commit indeks nepromenjen. |
| `replication.primary.after-commit-force.before-local-apply` | COMMIT je nepovratan, lokalni LSM zaostaje; nema uspeha ni čitanja pre primene. |
| `replication.primary.after-local-apply.before-applied-marker` | Force LSM WAL-a završen, oznaka zaostaje; duplirana primena mora biti idempotentna. |
| `replication.primary.after-applied-marker.before-commit-send` | Primarna je primenila; nijedna pomoćna još nije dobila COMMIT. |
| `replication.primary.after-response-quorum.before-client-response` | Dve replike su primenile; klijent još ne zna (izgubljen odgovor = nepoznat ishod). |
| `replication.convergence.before-retry` | Kvorum u prvom planu završen, jedna zdrava replika zaostaje. |

## Šta ti treba od drugih i šta daješ

- **Od A:** `metaclient.View` (uloga, epoha, replike), `node` kao domaćin.
- **Od B:** transport (`REPLICATION_PREPARE`, `REPLICATION_COMMIT`, `REPLICATION_PROGRESS`), peer rute, status endpoint.
- **Od C:** pisac dnevnika, `ApplyCommitted`, handleri pomoćne replike, oporavljeni indeksi.
- **Daješ B i E:** primarni handler (`Mutate`, `Get` kroz barijeru) i barijeru čitanja za podskeniranje.

## Na šta agent najčešće pogreši u tvom delu

- Uspeh posle kvoruma pripreme ili posle samo „committed“ odgovora pomoćne replike.
- Asinhrono kopiranje posle odgovora klijentu umesto kvoruma primene (CP2, „Pročitajte prvo“).
- Kvorum od dva odgovora istog čvora ili od nedodeljenog čvora.
- Globalna brava čvora tokom čekanja replike (obara REP-008).
- Otkazivanje ili poništavanje operacije posle force-a COMMIT-a zbog isteka roka.
- Konvergencija dodeljuje nov redni broj ili preskače `n` na zaostaloj replici.
- Čitanje sa pomoćne replike „jer je ažurna“.
- `time.Sleep` u testu umesto čekanja na `TRIGGERED` hook-a.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Zašto kvorum pripreme ne dozvoljava javni uspeh?
2. Koji događaj je logička odluka mutacije i koji kasniji događaji čine odgovor trajnim na dva izvora čitanja?
3. Na kojoj pauziranoj granici primarna sme da čita stare podatke, mora da čeka ili mora da vrati nove?
4. Popuni Dodatak A za izabranu pauzu, za sve tri replike.
5. Zašto pauzirana particija 13 ne sme da zaustavi particiju 4?
6. Šta se dešava sa operacijom čiji je odgovor izgubljen posle force-a COMMIT-a?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Daješ mu ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7.
