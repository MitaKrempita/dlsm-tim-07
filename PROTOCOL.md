# PROTOCOL

Sažeta mapa CP2 protokola kakav je implementiran u ovom repou (CP2 §34.3). Opisuje predati kod, ne prepisuje specifikaciju. „CP2 §N“ upućuje na `docs/spec/Checkpoint_2.md`. Glavni autor: oblast D, uz oblast C (`CLAUDE.md` §4).

## Uobičajena mutacija: dijagram sekvence i predikat javnog uspeha

## Tabela prelaza primarne replike

## Tabela prelaza pomoćne replike (duplikati i odbijanja)

## Vlasništvo nad poljima nadležnosti i identiteta

| Polje | Ko ga određuje i šta proverava primalac |
|---|---|
| `requestId` | Javni ulaz preuzima važeći ID klijenta ili dodeljuje novi. Ostaje isti pri osvežavanju. Povezuje tragove i ne garantuje deduplikaciju novog javnog PUT-a. |
| `messageId` | Transport bira novi ID za svaki pokušaj, uključujući namerni duplikat. Odgovor mora odgovarati tom pokušaju i imenovanom čvoru. |
| `partitionId`, `epoch`, `metadataRevision`, cilj | Ruter koristi particiju ključa i jedan potvrđen pogled. Primalac proverava sopstvenu ulogu, članstvo, izvor, cilj, epohu i reviziju. Za zahtev sa ključem ponovo računa particiju. |
| `routeHop` | Lokalni poziv ima 0, prosleđeni poziv primarnoj 1. Peer odbija veći broj sa `409 ROUTING_LOOP` i nema sopstveni korak prosleđivanja. |
| `operationId`, `operationDigest` | Primarna dodeljuje trojku particija, epoha i redni broj. Digest obuhvata i sadržaj mutacije. Ruter proverava digest uspešne mutacije. Kod konflikta poznatog ID-ja pomoćna replika vraća originalni digest bez korisničkih bajtova. |

## Dodela rednih brojeva i pravila praznina

## Brave i njihov redosled

## Barijera čitanja

## Algoritam scan koordinatora

## Istek roka, ponovni pokušaj, neizvestan ishod i konvergencija

`Router.Route` sme jednom da zatraži novi pogled za `NOT_PRIMARY`, `STALE_EPOCH` ili `METADATA_REVISION_MISMATCH` pre prijema operacije. Konflikt sa već dodeljenim identitetom, digest-om ili kvorumom je nevažeći odgovor. Drugi konflikt završava poziv. Istek roka, gubitak odgovora i greška veze ne pokreću novo javno izvršavanje. Posle gubitka odgovora ishod mutacije može ostati nepoznat.

`transport.Client` računa preostale milisekunde iz istog roka i posle odlaganja zahteva. Svaka isporuka koristi novu vezu. Samo `DoMetadata` može da isprati jedan provereni `307 NOT_METADATA_LEADER` do konfigurisanog čvora. Kod `DUPLICATE_REQUEST` samo izvorna isporuka daje rezultat poziva. `DROP_RESPONSE` se aktivira posle čitanja i validacije odgovora. Status tokena sadrži ID poruke, kod i poznati identitet operacije. Sam pogodak ne dokazuje uspeh. Za izgubljenu potvrdu primene treba pokazati novi pokušaj sa istom operacijom i digest-om, drugi ID poruke i `ALREADY_APPLIED`.

U testnom režimu `DROP_REQUEST` i `REJECT` prekidaju pokušaj pre HTTP-a. `DELAY_REQUEST` i `DELAY_RESPONSE` čekaju u granicama roka. Dodatno pravilo `RETURN_ERROR` za RTE-005 zahteva `requestId` i usmereni GET ili mutaciju. Pre slanja vraća samo sintetički `NOT_PRIMARY` ili `STALE_EPOCH`. Failpoint istog naziva akcije na granici rutera vraća `INTERNAL_ERROR`.

## Failpoint-i: trajno stanje, objavljeno stanje, dozvoljen odgovor, nastavak posle otpuštanja

| Failpoint | Trajno stanje | Objavljeno stanje | Dozvoljen odgovor | Nastavak posle otpuštanja |
|---|---|---|---|---|
| `metadata.after-bootstrap-commit.before-response` | Raft primenio početnu mapu. | Revizija 1 je dostupna za provjereno čitanje. | Prvi odgovor može izostati. Ponavljanje dobija ALREADY_BOOTSTRAPPED. | Nastavlja se slanje prvog HTTP odgovora. |
| `routing.after-map-snapshot.before-forward` | Zahtev još nije napustio ulazni čvor. Nema upisa. | `lastRoute` beleži zahtev, particiju, reviziju, epohu i izabranu primarnu. Brojač prosleđivanja miruje. | Tokom pauze nema uspeha. `RETURN_ERROR` daje 500 bez slanja. | Uz važeći rok sledi pokušaj prema zabeleženom cilju. |
| `replication.journal.before-record-append` | Nula bajtova ciljnog okvira. | Prethodni indeksi. | Nema potvrde ciljnog zapisa. | Započinje dopisivanje. |
| `replication.journal.after-record-append.before-sync` | Okvir je napisan. Trajnost još nije potvrđena. | Prethodni indeksi. | Nema potvrde ciljnog zapisa. | Pisac poziva `Sync`. |
| `replication.journal.after-sync.before-state-publish` | `lastJournalRecord` povezuje uspešan `Sync` sa pomerajem, veličinom, vrstom, operacijom i digest-om. | Indeks još opisuje prethodni prefiks. | Nema potvrde pre objave. | Pisac objavljuje novi kraj, a replika ažurira stanje. |

Na prve dve granice dnevnika `IO_ERROR` zaustavlja pisca. Pre append-a nema novih bajtova. Posle append-a kraj je neizvestan. Ni u jednom slučaju ne sme se nastaviti dopisivanje ili objaviti nedokazani prelaz. Ako otkaže APPLIED, prethodni COMMIT i trajna primena u mehanizmu ostaju na snazi. `TestBackupPeerRPC` proverava obe greške za PREPARE, COMMIT i APPLIED na stvarnom dnevniku pomoćne replike.
