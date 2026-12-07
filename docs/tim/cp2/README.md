# CP2 — podela rada po oblastima

**Raspodela:** svako uzima oblast najbližu svom CP1 delu: A Mita, B Fića, C Paja, D Boki, E Dimi. Promena vlasnika ide u zaglavlje dokumenta oblasti i u tabelu u `CLAUDE.md` §4, u istom commit-u.

CP1 je završen i ocenjen (predaja: `reports/checkpoint-1-12345.json`, tag `cp1`). CP1 dokumenti u `docs/tim/<ime>.md` ostaju kao materijal za odbranu i za ispravke CP1 koda; vlasništvo CP1 paketa iz `CLAUDE.md` §4 i dalje važi za ispravke tog koda.

„CP2 §N“ je odeljak `docs/spec/Checkpoint_2.md`, goli „§N“ odeljak `docs/spec/Checkpoint_1.md`, „PI §N“ odeljak `docs/spec/Project_Info.md` (`CLAUDE.md`, „Oznake“).

## Oblasti

| Oblast | Vlasnik | Tema | Dokument | Testovi | Procena |
|---|---|---|---|---|---:|
| **A** | Mita | Upravljački sloj (Raft metapodaci) i raspored čvora | [oblast-a-upravljacki-sloj.md](oblast-a-upravljacki-sloj.md) | META-001…004, RTE-001, RTE-006 | 49–58 h |
| **B** | Fića | Usmeravanje, transport i platforma | [oblast-b-usmeravanje-platforma.md](oblast-b-usmeravanje-platforma.md) | RTE-002…005, OBS-001, MDL-002 | 54–66 h |
| **C** | Paja | Trajno stanje protokola: replikacioni dnevnik, identitet u CP1 WAL-u, `applyCommitted`, handleri pomoćne replike | [oblast-c-trajno-stanje-protokola.md](oblast-c-trajno-stanje-protokola.md) | REP-005, REP-006, REP-009, REP-010, OBS-002 | 54–64 h |
| **D** | Boki | Protokol primarne replike i konkurentnost | [oblast-d-primarna-replika.md](oblast-d-primarna-replika.md) | REP-001…004, REP-007, REP-008, MDL-001 | 50–58 h |
| **E** | Dimi | Čitanja sa primarne replike i distribuirani scan | [oblast-e-citanja-scan.md](oblast-e-citanja-scan.md) | SCN-001…006 | 41–50 h |

Ukupno 30 testova (CP2 §32). Procene su procene, ne merenje. Oblast E je najlakša: ako tim želi ravnomerniju podelu, E može da preuzme `CP2-OBS-001` ili deo harness-a od B.

Podela prati redosled faza iz CP2 §38: A = faza A, B = faza B, C i D = faza C, E = faza D; faza E (dokazi, kampanje) je zajednička.

## Zajedničko čitanje (svi, pre zadatka 0, oko 3 sata)

Iz `docs/spec/Checkpoint_2.md`: sve pre „Deo I“ (šta se menja, „Brzi vodič za asistenta“, P0.1–P0.16), §1–§7 (cilj, ponovna upotreba, profil, semantika, ugovor, granica otkaza, invarijante D1–D12), §14 (identiteti i digest), §19.1 (redosled primarne replike), §31 (filozofija testiranja, model), §36–§37 (rubrika, odbrana), §39–§40 i Dodatak A i B. Odbrana pita bilo koga o bilo čemu (CP2 §37), a minimum je 4 od 7 poena.

Iz `docs/spec/Project_Info.md`: §13–§17, §19, §22, §26.1.

## Zadatak 0 — zajednički ugovor (ceo tim, oko 3 sata)

Pre prvog koda tim se dogovara oko potpisa, kao u CP1. Gotovo kada su u repou (tipovi i potpisi bez implementacije, ili `TODO` tela koja vraćaju grešku):

1. `internal/protocol`: `OperationID{PartitionID uint32; Epoch, PartitionSequence uint64}`, `String()` = `p<p>-e<e>-s<s>`, `MutationDigest(...) [32]byte` (CP2 §14.2), omotač (PI §19), tipovi poruka (CP2 §30), kodovi grešaka (CP2 §26.2) kao konstante.
2. `partition.Of(key string) uint32` (PI §16.2).
3. `metaclient.View`: nepromenljiv snimak mape (revizija, digest, 16 unosa) i način da se uzme (`Current()`), plus jedno ograničeno osvežavanje.
4. Jedan logički interfejs primarnog handlera (CP2 §15.1 korak 4): lokalni poziv i dekodiran udaljeni zahtev zovu istu funkciju. Predlog: `replication.Partition` sa `Mutate`, `Get`, `Scan`, `Prepare`, `Commit`, `Progress`.
5. `engine.ApplyCommitted(ctx, ReplicationID, kind, key, value) (ApplyResult, error)` (CP2 §12) i kako CP1 `record` nosi opcioni identitet.
6. Katalog CP2 failpoint-a (17 imena, CP2 §29.1) i novi filteri (`nodeId`, `partitionId`, vrsta zapisa, `operationId`), akcija `RETURN_ERROR`; API mrežnih pravila (PI §22).
7. Vežba na papiru: popuniti Dodatak A za `PUT(alpha,A)` (particija 13, `storage-4` primarna) i jednu pauzu po izboru.

## Zavisnosti između oblasti

```text
A: partition, metadata ──► metaclient ──► node (pokretanje, mehanizmi po particiji)
                                │
B: protocol(omotač) ─► transport ─► router ──► D: primarni handler ──► C: replog, ApplyCommitted, backup
                                    │                 │
                                    └──► E: dscan ◄───┘ (barijera čitanja iz D)
```

- B i E zavise od `partition.Of` i `metaclient.View` (A).
- D zavisi od C (pisac dnevnika, `ApplyCommitted`, handleri pomoćne replike) i od B (transport).
- E zavisi od D (barijera čitanja) i B (transport, javni `SCAN`).
- Dok potpis nije gotov, koristi se lažna implementacija samo u testovima jedinice, nikad u scenariju (`CLAUDE.md` §10-K15).

## Pravila koja važe za sve oblasti

- **CP1 regresija:** posle svakog spajanja u `main` svih 33 CP1 testa prolaze u standalone profilu (CP2 §2, §36.3). `./dbctl test checkpoint-1 --seed 12345` pre PR-a koji dira `internal/engine`, `wal`, `sstable`, `record`, `memtable`, `manifest`, `httpapi` ili `cmd/dlsm`.
- **Promena CP1 formata** (WAL, SSTable) ide po `CLAUDE.md` §8.3: predlog timu, `FORMAT.md`, verzija formata, kompatibilnost standalone-a.
- **Ne nagađati CP3** (CP2 §6, §39, §40.3): nerazrešena priprema → `UNRESOLVED_PREPARE`/`RECOVERY_REQUIRED`, ne COMMIT ni odbacivanje.
- **Svaki scenario** ima osam delova iz CP2 §31.1 na vrhu testa.
- **Svaka nova odluka** ide u `DESIGN.md` (ponašanje), `FORMAT.md` (bajtovi) ili `PROTOCOL.md` (protokol), i u `CLAUDE.md` §11.

## Otvorena pitanja (do odgovora važi pretpostavka u `CLAUDE.md` §11)

Spisak je u `CLAUDE.md` §11, „Pitanja za asistenta“ (CP2). Najvažnija za početak: tačni kanonski bajtovi konfiguracije za `configurationDigest` (CP2 §9.1) i način na koji `student-tests` pravi izolovan klaster po scenariju bez Docker socket-a (CP2 §31.2, `CLAUDE.md` §10-K10).
