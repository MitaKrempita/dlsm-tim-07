# Oblast E — čitanja sa primarne replike i distribuirani scan

**Vlasnik:** dogovor tima (još nije dodeljen).
**Poseduje:** `internal/dscan`, handler `GET /internal/v1/partitions/{p}/kv/{key}` i `POST /internal/v1/partitions/{p}/scan` (logika; rute daje B), CP2 dopune `internal/sstable` (identitet u zapisu) i `inspect sstable`, nošenje identiteta kroz `internal/engine/{flush,compact}.go` (mala izmena uz napomenu CP1 vlasniku).
**Testovi:** `CP2-SCN-001` do `CP2-SCN-006`.
**Procena:** 41–50 sati uz agenta (procena, ne merenje). Najlakša oblast: može da preuzme `CP2-OBS-001` ili deo harness-a od B.

Tvoj deo je čitanje: tačkasto čitanje sa primarne replike posle barijere i scatter–gather koji je ili potpun za svih 16 particija ili ne uspeva (D9, D11).

## Šta da pročitaš (oko 3 sata, posle zajedničkog dela iz `README.md`)

Iz `docs/spec/Checkpoint_2.md`: P0.11–P0.13 (slika 4); §4; §5; §7 (D9, D11); §12.1 i §12.3 (identitet u SSTable zapisu kroz flush i compaction); §23 ceo; §24 ceo (podskeniranje, kanonski digest); §25 ceo (algoritam, provera pre spajanja, otkazi, konkurentne mutacije, složenost); §26.2 (`PARTITION_DATA_MISMATCH`, `DUPLICATE_PARTITION_KEY`); §27.2 (brojači skeniranja); §29.1 `scan.distributed.after-subresponses.before-merge`, §29.3; §31.3 (oracle skeniranja); §32.4 svi; §38 faza D.

Iz `docs/spec/Checkpoint_1.md` (osvežavanje): §11, §12, §17 i `CLAUDE.md` §10 grupa D.

## Kako tvoj deo radi

1. **Svaka particija dobija ceo javni limit** — jedna particija može da sadrži sve globalno najranije ključeve (CP2 §25).
2. **Sve ili ništa.** 15 važećih podrezultata i dovoljno stavki i dalje nije uspeh. Spajanje počinje tek kad je svih 16 provereno: omotač, particija, primarna, epoha, revizija, `complete=true`, digest, granice, broj, strog redosled, jedinstveni ključevi, Base64, heš svakog ključa nazad u particiju.
3. **K-struko spajanje** sa prioritetnim redom (`container/heap`), najviše `16 × L` kandidata; isti ključ iz dve particije → `DUPLICATE_PARTITION_KEY`, nikad izbor jednog.
4. **Snapshot po particiji, ne globalni** (CP2 §25.4): podskeniranje uzima pogled mehanizma na barijeri `appliedIndex == commitIndex` i ne meša strane tog snimka.
5. **Digest rezultata** po tačnom kodiranju CP2 §24.2; JSON, Base64, ID-jevi poruka i redosled dolaska nisu ulaz.
6. **Tačkasto čitanje** ide samo preko primarne posle barijere (CP2 §23.2); pomoćna replika nikad ne odgovara iz svog mehanizma.
7. **Identitet u SSTable zapisu** (CP2 §12.1) putuje kroz flush i compaction i vidi se u inspektoru; standalone ostaje kompatibilan (`CLAUDE.md` §8.3).

## Zadaci

| # | Zadatak | Sati | Gotovo kada |
|---:|---|---:|---|
| 0 | Zajednički ugovor (`README.md`, zadatak 0) | 3 | Potpisi podskeniranja i koordinatora u repou. |
| 1 | SSTable zapis nosi identitet (verzija formata, `FORMAT.md`, reader za obe verzije), flush i compaction ga čuvaju, `inspect sstable` ga ispisuje | 5–6 | Svih 33 CP1 testa prolazi; round-trip i test oštećenja novih polja. |
| 2 | Tačkasto čitanje na primarnoj (`GET .../kv/{key}`) kroz barijeru oblasti D | 3 | Vraća vrednost/odsustvo sa particijom, epohom, revizijom, commit/applied indeksima i lokalnim rednim brojem opažanja. |
| 3 | Lokalno podskeniranje (`POST .../scan`), `PARTITION_DATA_MISMATCH`, digest CP2 §24.2 | 4–5 | Unit test digest-a sa ručno izvedenim bajtovima. |
| 4 | Koordinator CP2 §25.1: 16 podzahteva konkurentno kroz transport, kapija provere, spajanje, globalni limit, `observedPartitions` sa 16 parova; failpoint `scan.distributed.after-subresponses.before-merge`; brojači skeniranja | 6–8 | Greška nosi ID-jeve neuspelih particija i kategoriju, bez delimičnih stavki. |
| 5 | Javni `SCAN` na skladišnim čvorovima kroz koordinator (sa oblašću B) | 1–2 | Isti rezultat preko svakog ulaznog čvora. |
| 6 | Scenariji SCN-001…006 | 12–14 | Svaki prolazi sa tri seed-a. |
| 7 | Priprema odbrane | 4 | Odgovaraš bez koda na pitanja sa kraja dokumenta. |

## Tvoji testovi

Tačan postupak i oracle: CP2 §32.4.

| ID | Scenario | Ključni dokaz (CP2 §32) |
|---|---|---|
| SCN-001 | Slanje na svih 16 particija i spajanje | Uspešan scan proverava po jedan potpun podrezultat za svaku particiju i globalno ih spaja. |
| SCN-002 | Globalni limit posle spajanja | Limit se niti deli među particijama niti primenjuje prema redosledu pristizanja. |
| SCN-003 | Verzije, tombstone zapisi i prazne vrednosti | Distribuirani scan čuva tačnu CP1 logičku semantiku između particija. |
| SCN-004 | Isti scan preko svakog ulaznog čvora | Svaki storage ulazni čvor koordinira ekvivalentan scatter–gather. |
| SCN-005 | Nedostajući ili nevalidan podrezultat | Ne vraća se delimična lista kada bilo koja obavezna particija nije dokazana. |
| SCN-006 | Kontrolisane konkurentne mutacije | Svaka particija daje validan lokalni snapshot; globalni snapshot se ne obećava. |

## Tvoji failpoint-i

| Ime | Šta dostizanje dokazuje | `RETURN_ERROR` |
|---|---|---|
| `scan.distributed.after-subresponses.before-merge` | Preuzeto je 16 važećih logičkih rezultata. | Odbaci kandidate, `INTERNAL_ERROR` bez `items`, `distributedScansFailed` +1, bez delimičnog odgovora (CP2 §29.3). |
| `scan.after-snapshot.before-merge` (CP1) | Ostaje obavezan unutar mehanizma svake particije. | — |

## Šta ti treba od drugih i šta daješ

- **Od A:** `partition.Of`, `metaclient.View`.
- **Od B:** transport (`PARTITION_SCAN`, `ROUTED_GET`), peer rute, javni `SCAN`.
- **Od D:** barijera čitanja i stabilan pogled mehanizma.
- **Od C:** `record` nosi identitet (za SSTable zapis).
- **Daješ B:** tačkasto čitanje i koordinator skeniranja.

## Na šta agent najčešće pogreši u tvom delu

- Deli limit među particijama (`limit/16`) ili vraća stavke čim stigne dovoljno.
- Vraća uspeh sa 15 particija ili delimičnu listu u grešci.
- Bira jedan od dva ista ključa umesto `DUPLICATE_PARTITION_KEY`.
- Sortira sve spojene sadržaje ili šalje `GET` po ključu umesto k-strukog spajanja.
- Koristi produkciono spajanje kao oracle u testu (CP2 §31.3).
- Čita sa pomoćne replike ili bez barijere.

## Odbrana: pitanja na koja moraš da umeš da odgovoriš

1. Zašto svako podskeniranje dobija ceo globalni limit? Napravi kontraprimer.
2. Zašto spajanje ide tek posle provere svih 16 odgovora?
3. Zašto dozvoljen scan može spojiti stanja koja nikad nisu postojala istovremeno?
4. Koji ulaz ulazi u digest podskeniranja, a koji ne, i zašto?
5. Kako primarna obezbeđuje da `GET` posle uspešnog `PUT` vidi tu vrednost?

## Rad sa agentom

Agent sam učitava `CLAUDE.md`. Daješ mu ovaj dokument i jedan zadatak ili jedan ID scenarija. Scenario pokrećeš ti i čitaš izveštaj. Posle svakog zadatka traži objašnjenje iz `CLAUDE.md` §8.7.
