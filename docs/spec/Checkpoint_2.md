# Checkpoint 2 — particionisanje, usmeravanje i replikacija u zdravom sistemu

## Studentska specifikacija i vodič za implementaciju

**Predmet:** Veliki podaci  
**Projekat:** Distribuirana LSM baza ključ–vrednost  
**Publika:** studentski timovi  
**Vrednost kontrolne tačke:** 25 poena  
**Svrha:** pojmovni uvod, normativni ugovor o distribuiranim podacima, postupni vodič kroz implementaciju i vodič za izvršive provere  
**Status dokumenta:** nacrt za pregled nastavnog tima  
**Obavezni prateći dokumenti:** [Osnove projekta, ugovor o izvršavanju i proverljivosti](Project%20Info.md) i [Checkpoint 1 — lokalni LSM mehanizam sa garancijom trajnosti](Checkpoint%201.md)

---

## Pročitajte prvo: šta se menja u Checkpoint 2

Checkpoint 1 je odgovorio na pitanje:

> Kako jedan proces može da potvrdi mutaciju tek kada postoji jedna trajna lokalna kopija i kako se ta kopija oporavlja?

Checkpoint 2 odgovara na pitanje:

> Kako bilo koji skladišni čvor pronalazi odgovornu primarnu repliku particije i kako ta primarna replika stvara trajnu kopiju sa COMMIT odlukom na kvorumu podataka pre vraćanja uspeha?

Lokalni mehanizam se ne zamenjuje. Svaka replika particije sadrži iste WAL, MemTable, SSTable, manifest, flush, compaction i mehanizme oporavka izgrađene u Checkpoint 1. Ova kontrolna tačka dodaje četiri sloja oko njega:

1. mapu metapodataka potkrepljenu Raft-om koja opisuje odgovornost za particije;
2. determinističko particionisanje ključeva i usmeravanje zahteva;
3. protokol mutacija između primarne i ostalih replika koji izrađuju studenti;
4. distribuirani scatter–gather `SCAN` kroz sve logičke particije.

Preuzimanje uloge primarne replike pri otkazu (failover), bezbednost pri podeli mreže, dopuna prazne replike (catch-up), sprečavanje delovanja zastarele primarne replike (fencing) posle promene epohe i padovi na svakoj granici replikacije pripadaju Checkpoint 3. Ipak, Checkpoint 2 mora da uspostavi identitete, trajna stanja protokola i pravila odbijanja na kojima će se ti mehanizmi zasnivati.

### Podsetnik: šta znači „mutacija“

**Mutacija** je jedna operacija koja menja logičko stanje ključ/vrednost: `PUT` ili `DELETE`. `GET` i `SCAN` su čitanja, a ne mutacije. Brisanje nepostojećeg ključa i dalje je mutacija, a čuvanje prazne vrednosti je PUT, ne brisanje. Flush i compaction menjaju fizičke fajlove, ali predstavljaju održavanje, a ne nove klijentske mutacije. U ovoj kontrolnoj tački jedna prihvaćena klijentska mutacija dobija jedan identitet operacije particije i prolazi kroz pripremu, COMMIT odluku i lokalnu primenu.

### „Replikacija u zdravom sistemu“ ne znači „kopiranje posle potvrde uspeha“

Uspešna mutacija već ima konačno značenje trajnosti u projektu: za mutaciju je doneta COMMIT odluka i ona se može trajno oporaviti na najmanje zahtevanom kvorumu podataka. U standardnoj konfiguraciji to znači dve od tri replike, uključujući trenutnu primarnu repliku.

Checkpoint 2 ne zahteva automatsko napredovanje kroz proizvoljne otkaze, ali nikada ne sme da oslabi uslov uspeha zato što kontrolna tačka za obradu otkaza dolazi kasnije. Asinhrono kopiranje na pomoćne replike posle potvrde klijentu je zabranjeno.

### Jedan novi izraz: prepared

**Pripremljena mutacija (prepared mutation)** trajno je zabeležena na replici particije, ali još nije deo logičkog stanja ključ/vrednost za koje je doneta COMMIT odluka. Ne sme da se pojavi u rezultatima javnih `GET` ili `SCAN` operacija.

**Mutacija sa COMMIT odlukom (committed mutation)** prošla je trajnu COMMIT odluku primarne replike. Na svakoj zdravoj replici mora na kraju da bude idempotentno primenjena na mehanizam iz Checkpoint 1. Klijent dobija uspeh tek kada je za mutaciju doneta COMMIT odluka i kada je trajno primenjena na kvorumu upisa.

Mali replikacioni dnevnik particije koji se ovde uvodi beleži protokolske činjenice `PREPARE` i `COMMIT`. On nije WAL korisničkih podataka iz Checkpoint 1 niti Raft dnevnik. Mutacija sa COMMIT odlukom i dalje se čuva kroz lokalni LSM mehanizam.

### Postoji 30 obaveznih testova za Checkpoint 2

| Kategorija | Pojedinačni testovi |
|---|---:|
| Početno uspostavljanje metapodataka i potvrđena mapa | 4 |
| Particionisanje i usmeravanje | 6 |
| Protokol repliciranih mutacija | 10 |
| Distribuirano skeniranje | 6 |
| Vidljivost stanja i inspekcija | 2 |
| Provere sa stanjem i nasumičnim operacijama | 2 |
| **Ukupno** | **30** |

Jedan red sa stabilnim identifikatorom `CP2-...` predstavlja jedan test. Detaljni postupak, oracle, dozvoljeni ishodi, zabranjeni ishodi, varijacije nastavnog osoblja i pitanja za odbranu nalaze se u ovom dokumentu; ne postoji zasebna specifikacija testova za Checkpoint 2.

## Kako koristiti ovaj dokument

### Mapa dokumenta

- [Brzi vodič za asistenta](#brzi-vodič-za-asistenta): priča o distribuiranom upisu, mapa funkcionalnosti i pet dijagnostičkih pitanja.
- [Pojmovni uvod](#pojmovni-uvod--od-jedne-trajne-kopije-do-distribuirane-baze): particionisanje, metapodaci, replike, kvorum, prepare/commit i scatter–gather.
- [Deo I](#deo-i--zadatak-i-ugovor-sistema): obim kontrolne tačke, nasleđene garancije i nepromenljive invarijante.
- [Deo II](#deo-ii--metapodaci-particije-i-lokalni-raspored): početno uspostavljanje metapodataka, raspoređivanje, spremnost i jedan lokalni mehanizam po replici particije.
- [Deo III](#deo-iii--usmeravanje-i-replicirane-mutacije): usmeravanje zahteva, identiteti, replikacioni dnevnik, prepare/commit i idempotentna lokalna primena.
- [Deo IV](#deo-iv--distribuirana-čitanja-i-skeniranje): čitanja sa primarne replike i globalno uređen scatter–gather scan.
- [Deo V](#deo-v--kontrola-vidljivost-stanja-i-izazivanje-otkaza): interni API-ji, status, brojači, inspekcija, failpoint-i i mrežna pravila.
- [Deo VI](#deo-vi--provera-predaja-i-ocenjivanje): 30 testova, artefakti, interfejs komandi, rubrika i odbrana.
- [Preporučeni redosled implementacije](#38-preporučeni-redosled-implementacije): fazni put koji održava sistem proverljivim.

### Putanje čitanja

| Situacija | Pročitati sada | Namerno odložiti |
|---|---|---|
| Priprema objašnjenja jedne teme | Brzi vodič za asistenta, zatim odgovarajuće „Nastavno objašnjenje“ i obavezni redosled | Nepovezana polja poruka i kasniji oporavak od otkaza |
| Prva orijentacija | Uvod P0.1–P0.16; odeljci 1–7 | Detalji JSON sadržaja i hook-ovi za otkaze |
| Implementacija metapodataka/usmeravanja | Odeljci 8–15 i odgovarajući testovi | Unutrašnjost replikacionog dnevnika/protokola |
| Implementacija mutacija | Odeljci 14–22 i testovi `CP2-REP-*` | Promocija/catch-up iz Checkpoint 3 |
| Implementacija distribuiranog skeniranja | Odeljci 23–25 i testovi `CP2-SCN-*` | Globalni snapshot-i i paginacija, koji su van obima |
| Priprema odbrane | Invarijante, mapa identifikatora, postupni prikaz protokola, testni oracle-i i obaveze dokazivanja | Opcione optimizacije |

### Slike i izmenjivi izvori

Slike vizuelno objašnjavaju okolni tekst; ne zamenjuju numerisane algoritme, protokolska pravila ili testne oracle-e. Svaka slika je neposredno ugrađena kao Mermaid tako da samostalan Markdown pregled ne zavisi od pronalaženja susednih slikovnih fajlova. Odgovarajući SVG fajlovi visoke rezolucije i izmenjivi `.mmd` izvori nalaze se zajedno u `assets/checkpoint-2/`. U SVG skupu plava označava zahtev, usmeravanje ili stanje čitanja; tirkizna trajni protokol ili korisničke podatke; žuto-narandžasta potvrđenu nadležnost, nepovratnu odluku ili dokaz kvoruma; a crvena izričito odbijanje ili neuspeh cele operacije. Isprekidane sive putanje označavaju zdravu, ali usporenu repliku.

### Normativni jezik

Oznake `REQUIRED`, `MUST`, `MUST NOT`, `RECOMMENDED BASELINE`, `TEAM
CHOICE`, `OPTIONAL` i `OUT OF SCOPE` imaju ista značenja kao u Checkpoint 1. Preporuka može biti zamenjena samo dokumentovanim rešenjem koje čuva sve opažljive garancije i prolazi iste testove.

### Pre prve sesije programiranja za Checkpoint 2

1. Pokrenuti sva 33 testa za Checkpoint 1 nad nepromenjenim standalone profilom.
2. Refaktorisati lokalni mehanizam samo koliko je potrebno da se instancira sa zadatim direktorijumom podataka i, kasnije, identitetom replikacije za koju je doneta COMMIT odluka.
3. Pokrenuti tri čvora metapodataka i potvrditi tačnu početnu mapu particija.
4. Implementirati heširanje za particije i testove poznatih vektora pre usmeravanja HTTP-a.
5. Usmeriti `GET` ka trenutnoj primarnoj replici pre implementacije replikacije.
6. Implementirati kodek replikacionog dnevnika i inspector pre prvog distribuiranog `PUT`.

Ne počinjati od failover-a, sumnje u lidera, hinted handoff-a ili sistema pozadinske popravke. O tim mehanizmima ne može se pravilno zaključivati dok usmeravanje u zdravom sistemu i jedna replicirana mutacija sa COMMIT odlukom nisu precizno uspostavljeni.

### Brzi vodič za asistenta

Ovaj pododeljak daje asistentu najkraći bezbedan put kroz kontrolnu tačku. Detaljna pravila ispod ostaju merodavna; asistent ne mora da zapamti svako JSON polje ili bajt dnevnika pre objašnjenja rešenja.

Cela kontrolna tačka može se uvesti ovom pričom:

> Particionisanje bira kojoj od 16 logičkih grupa pripada ključ. Replikacija postavlja tu grupu na tri skladišna čvora. Raft grupa metapodataka čuva malu mapu nadležnosti koja navodi te replike, trenutnu primarnu repliku i njenu epohu; nikada ne čuva korisničke vrednosti. Bilo koji ulazni čvor hešira ključ, čita tu mapu i prosleđuje najviše jednom navedenoj primarnoj replici. Primarna replika dodeljuje mutaciji identitet operacije particije, trajno je priprema kod sebe i na pomoćnoj replici, trajno donosi COMMIT odluku, primenjuje je kroz lokalni CP1 mehanizam i čeka istu primenjenu operaciju kod sebe i na pomoćnoj replici pre vraćanja uspeha.

Koristiti ovu tabelu kao nastavnu mapu.

| Funkcionalnost | Jednostavno značenje | Šta mora da važi pre uspeha? | Šta namerno još nije rešeno? | Kratko objašnjenje za studente |
|---|---|---|---|---|
| Particionisanje | Jedan fiksni heš preslikava svaki ispravan ključ u tačno jednu particiju. | Svaki čvor nezavisno dobija isti zahtevani ID particije. | Premeštanje particija ili promena njihovog broja. | „Particionisanje bira grupu; ne stvara dodatne kopije.“ |
| Raft metapodaci | Mala grupa za konsenzus čuva potvrđenu mapu nadležnosti za particije. | Usmeravanje koristi proverenu potvrđenu mapu, a ne lokalno izmišljenu dodelu. | Replikacija korisničkih podataka i oporavak. | „Raft odgovara ko je odgovoran, a ne koju vrednost ključ ima.“ |
| Usmeravanje | Bilo koji javni ulazni čvor pronalazi trenutnu primarnu repliku. | Heš ključa, revizija mape, epoha, cilj, broj prosleđivanja i rok prolaze proveru. | Proizvoljni lanci prosleđivanja. | „Heširaj jednom, preuzmi jedan pogled na nadležnost, pa obradi lokalno ili prosledi jednom.“ |
| Replikacioni dnevnik | Svaka replika trajno beleži stanje protokola kao `PREPARE`, `COMMIT` i `APPLIED`. | Stanje dnevnika prijavljuje se tek posle force-a njegovog zapisa. | Zamena CP1 WAL-a; dnevnici imaju različite uloge. | „Dnevnik beleži o čemu su se replike saglasile; LSM čuva korisničku vrednost.“ |
| Priprema | Fiksirati jednu tačnu operaciju i sadržaj bez izlaganja čitanjima. | Primarna i najmanje jedna različita pomoćna replika imaju odgovarajuću trajnu pripremu. | Odlučivanje o prekinutoj pripremi posle restarta. | „Prepared znači nameru koja se može oporaviti, a ne vidljivo stanje baze.“ |
| COMMIT odluka i primena | Učiniti odluku nepovratnom, pa je sprovesti u lokalnom LSM-u svake replike. | Javni uspeh čeka trajnu primenu na primarnoj i najmanje jednoj različitoj pomoćnoj replici. | Promocija primarne replike i zamena neispravnog čvora. | „COMMIT odlučuje; APPLIED dokazuje da obična lokalna baza sadrži promenu.“ |
| `GET` sa primarne replike | Čitati merodavnu repliku pošto primeni sve COMMIT odluke koje prijavljuje. | `appliedIndex == commitIndex` na preuzetoj barijeri čitanja. | Čitanja sa pomoćnih replika i transakcije kroz više particija. | „Pomoćna replika može da ima kopiju, ali ova kontrolna tačka usmerava jaka čitanja ka primarnoj.“ |
| Distribuirani `SCAN` | Pitati svih 16 primarnih replika, proveriti svaki rezultat i spojiti njihove uređene liste. | Svih 16 logičkih podrezultata je potpuno i ispravno pre vraćanja bilo koje javne stavke. | Jedan globalno istovremen snapshot. | „Pošalji upit svakoj particiji, prikupi i proveri sve odgovore, pa spoji i primeni limit.“ |

Asistent može da razmotri bilo koju repliciranu mutaciju kroz pet pitanja:

1. Koji potvrđeni unos metapodataka daje nadležnost?
2. Koji su tačan ID operacije i digest?
3. Koje replike su trajno dostigle `PREPARE`, `COMMIT` i `APPLIED`?
4. Da li je u tom trenutku bio dozvoljen javni uspešan odgovor?
5. Koji status, inspector, trag i obavezni test dokazuju te činjenice?

Ako odgovor zavisi od tačnih bajtova, polja endpoint-a ili kodova grešaka, pročitati odgovarajuću tabelu umesto rekonstrukcije iz sećanja. Ako studenti pitaju šta se dešava posle nerazrešenog pada procesa ili promene primarne replike, prvo proveriti granicu podržanih otkaza u odeljku 6: mnoge takve odluke pri oporavku pripadaju Checkpoint 3 i ne smeju se nagađati u Checkpoint 2.

# Pojmovni uvod — od jedne trajne kopije do distribuirane baze

## P0.1 Particionisanje i replikacija rešavaju različite probleme

**Particionisanje (partitioning)** deli prostor ključeva. Obavezna SHA-256 funkcija preslikava svaki ključ u tačno jednu od 16 logičkih particija. Time se određuje kom logičkom shard-u pripada `alpha`.

**Replikacija (replication)** stvara više trajnih kopija te particije. Svaka particija ima primarnu i dve pomoćne replike raspoređene na tri od pet skladišnih čvorova.

Ako particionisanje radi, a replikacija ne radi, otkaz jednog čvora može da izazove gubitak particije ili njenu nedostupnost. Ako replikacija radi, a particionisanje ne radi, čvorovi mogu da se razilaze oko toga koji skup replika poseduje ključ. Projektu su potrebna oba odgovora.

## P0.2 Upravljački sloj naspram sloja podataka

**Upravljački sloj (control plane)** jeste Raft grupa metapodataka sa tri čvora. Čuva male činjenice kao što su:

- particija `13` ima replike `[storage-4, storage-5, storage-1]`;
- `storage-4` je njena trenutna primarna replika;
- epoha dodele je `1`;
- cela mapa metapodataka ima reviziju `1`.

**Sloj podataka (data plane)** čuva stvarne korisničke mutacije kroz lokalne LSM mehanizme skladišnih replika. Korisničke vrednosti nikada ne ulaze u Raft dnevnik metapodataka.

Raft zato odgovara „ko je trenutno odgovoran?“ Ne odgovara „koju vrednost ima `alpha`?“

## P0.3 Konkretan primer particije

Heširanjem ASCII ključa `alpha` dobija se SHA-256 koji počinje sa `8e d3 f6 ad`. Prva četiri bajta kao neoznačeni big-endian ceo broj daju `2396255917`; ostatak pri deljenju sa 16 daje particiju `13`.

Formula početnog rasporeda zatim daje:

| Uloga | Čvor |
|---|---|
| Primarna replika | `storage-4` |
| Pomoćna replika 1 | `storage-5` |
| Pomoćna replika 2 | `storage-1` |

Klijent i dalje može da pošalje zahtev čvoru `storage-2`. U tom slučaju `storage-2` je **ulazni čvor (entry node)**: izračunava particiju `13`, čita potvrđene metapodatke i prosleđuje operaciju čvoru `storage-4`.

```mermaid
flowchart TB
    subgraph CP["Control plane — metadata Raft grupa"]
        M1["metadata-1"] --- Q["metadata kvorum"]
        M2["metadata-2"] --- Q
        M3["metadata-3"] --- Q
        MAP["Potvrđena mapa: p13 → [storage-4, storage-5, storage-1]\nprimary=storage-4 · epoch=1 · revision=1"]
        Q --> MAP
    end

    subgraph DP["Data plane — korisnički zahtev i replike particije"]
        C["Klijent: PUT alpha"] --> E["Ulazni čvor: storage-2"]
        E --> H["SHA-256(alpha) mod 16"]
        H --> P13["Particija 13"]
        P13 --> V["Nepromenljivi pogled na metapodatke"]
        V --> P["Primarna replika: storage-4"]
        P --> B1["Pomoćna replika: storage-5"]
        P --> B2["Pomoćna replika: storage-1"]
    end

    MAP -. "samo nadležnost" .-> V
    classDef request fill:#dbeafe,stroke:#2563eb,color:#0f172a;
    classDef durable fill:#ccfbf1,stroke:#0f766e,color:#0f172a;
    classDef authority fill:#fef3c7,stroke:#d97706,color:#0f172a;
    class C,E,H,P13,V request;
    class P,B1,B2 durable;
    class M1,M2,M3,Q,MAP authority;
```

*Slika 1 — Upravljački sloj potvrđuje ko je odgovoran; sloj podataka prenosi i čuva korisničke mutacije. Bilo koji spreman skladišni čvor može da bude ulazni, ali samo primarna replika imenovana jednim potvrđenim pogledom metapodataka sme da određuje redosled u particiji 13.*

### Kako čitati sliku 1

Dijagram razdvaja dva razgovora koja se odvijaju u istom klasteru:

1. U gornjem okviru tri čvora metapodataka koriste Raft da potvrde jednu potpunu mapu particija. Za particiju 13 ta mapa navodi uređeni skup replika, primarnu repliku, epohu i reviziju mape.
2. U donjem okviru klijent se slučajno obraća čvoru `storage-2`. To ga čini **ulaznim čvorom**, a ne vlasnikom ključa `alpha` niti automatski primarnom replikom.
3. Ulazni čvor hešira ključ i dobija particiju 13, pa konsultuje jedan nepromenljivi pogled potvrđene mape. „Nepromenljivi pogled“ znači da sva polja za usmeravanje dolaze iz iste revizije; ne mogu da se promene usred zahteva.
4. Zahtev se šalje čvoru `storage-4`, imenovanoj primarnoj replici. Ta primarna replika određuje redosled mutacije i komunicira sa pomoćnim replikama `storage-5` i `storage-1` u sloju podataka.
5. Tačkasta strelica prenosi samo nadležnost dodele. Ne kopira korisnički ključ ili vrednost u Raft dnevnik.

**Ideja ispravnosti.** Metapodaci odgovaraju *ko sme da deluje*; skladišne replike odgovaraju *koja korisnička mutacija je trajna*. Kvorum metapodataka i kvorum podataka predstavljaju različite potvrde iako oba slučajno sadrže po dva čvora.

**Posledica za implementaciju.** Potvrđenu mapu predstaviti kao jedan verzionisani objekat i preuzeti referencu na njega pre usmeravanja. Ne čitati primarnu repliku iz jedne promenljive strukture, a epohu ili spisak replika iz druge; to može da stvori dodelu koju Raft nikada nije potvrdio.

**Često pogrešno tumačenje.** Čvor istovremeno može da bude ulazni za jedan zahtev, primarna replika za neke particije i pomoćna za druge. „Ulazni čvor“ je uloga u zahtevu, a ne trajna vlasnička uloga.

## P0.4 Primarna replika ne znači „jedina kopija“

Primarna replika je replika koju potvrđeni metapodaci ovlašćuju da određuje redosled mutacija za jednu epohu particije. Dodeljuje redni broj mutacije particije i izvršava replikacioni protokol. Pomoćne replike trajno beleže i primenjuju mutaciju sa COMMIT odlukom, ali u ovoj kontrolnoj tački ne poslužuju merodavna javna čitanja.

Svaki skladišni čvor je primarna replika za neke particije, pomoćna za druge i ulazni ruter za svaki javni zahtev koji primi.

## P0.5 Četiri identiteta koja studenti često mešaju

| Identitet | Primer | Šta identifikuje |
|---|---|---|
| ID klijentskog zahteva | `put-coursework-7` | Jedan pokušaj praćenja/korelacije; nije garancija izvršavanja tačno jednom |
| ID RPC poruke | `storage-4-000042` | Jedan pokušaj mrežne isporuke; ponovljeni pokušaji dobijaju nove ID-jeve poruka |
| ID replikacione operacije | `(partition=13, epoch=1, sequence=42)` | Jednu logičku uređenu mutaciju koju replicira primarna replika |
| Lokalni redni broj mehanizma | `117` | Jedan fizički redosled mutacije unutar jedne instance mehanizma iz Checkpoint 1 |

Raft mandat, indeks Raft dnevnika, revizija metapodataka, SSTable ID i ID WAL segmenta predstavljaju dodatne prostore identifikatora. Nijedan ne sme da zameni drugi samo zato što su oba celi brojevi.

## P0.6 Zašto se mutacije jedne particije serijalizuju

Checkpoint 2 dozvoljava da više particija napreduje konkurentno, ali koristi preporučenu osnovu sa najviše jednom mutacijom u toku po particiji. Time redni brojevi particije ostaju uzastopni i `COMMIT(42)` dobija nedvosmisleno značenje: za svaki redni broj zaključno sa 42 doneta je COMMIT odluka.

Rešenje je namerno konzervativno. Uči stanja replikacije pre uvođenja složenosti protočne obrade nalik protokolima konsenzusa.

## P0.7 Priprema i COMMIT odluka

Za jednu mutaciju primarna replika prvo stvara trajan `PREPARE` zapis lokalno i na pomoćnim replikama. Priprema sadrži tačan identitet operacije i sažetak mutacije (digest). Dokazuje da replika kasnije može da završi mutaciju, ali ne čini vrednost vidljivom.

Kada postoji kvorum pripreme, primarna replika prinudno sinhronizuje lokalni `COMMIT` zapis. To je trajna odluka da mutacija neće biti napuštena. Operacija sa COMMIT odlukom zatim se idempotentno primenjuje kroz lokalni LSM mehanizam svake replike.

```mermaid
sequenceDiagram
    participant E as Ulazni čvor
    participant P as Primarna replika storage-4
    participant B1 as Pomoćna replika storage-5
    participant B2 as Pomoćna replika storage-1

    E->>P: PUT alpha
    P->>P: dopisivanje + force PREPARE
    par Slanje obema pomoćnim replikama
        P->>B1: PREPARE(opId,digest,payload)
        B1->>B1: dopisivanje + force PREPARE
        B1-->>P: PREPARED
    and
        P-->>B2: PREPARE (može kasniti)
    end
    Note over P,B1: Kvorum pripreme = primarna + jedna zasebna pomoćna replika
    P->>P: dopisivanje + force COMMIT
    Note over P: Nepovratna odluka / tačka linearizacije
    P->>P: applyCommitted → CP1 WAL force → APPLIED
    par Isporuka commit-a
        P->>B1: COMMIT
        B1->>B1: force COMMIT → primena → force APPLIED
        B1-->>P: potvrda završene primene
    and
        P-->>B2: COMMIT posle trajnog PREPARE-a
    end
    Note over P,B1: Kvorum primenjenih kopija za odgovor = primarna + jedna zasebna pomoćna replika
    P-->>E: Uspeh
    Note over P,B2: Uređena konvergencija nastavlja se za ispravnu treću repliku
```

*Slika 2 — Obe pomoćne replike dobijaju isti identitet operacije. Kvorum pripreme dozvoljava primarnoj replici da uradi force za COMMIT, ali ne i da vrati uspeh. Uspeh postaje dozvoljen tek kada primarna i jedna različita pomoćna replika trajno dostignu APPLIED; zdrava usporena pomoćna replika zatim se usaglašava po redosledu, koristeći isti identitet.*

### Kako čitati sliku 2

Vreme teče odozgo nadole. Regioni `par` znače da poruke pomoćnim replikama mogu da se preklapaju i završe bilo kojim redosledom; ne stvaraju dve logičke mutacije.

1. Ulazni čvor prosleđuje `PUT alpha` primarnoj replici izabranoj metapodacima.
2. Primarna replika dodeljuje jedan ID operacije i radi force svog lokalnog `PREPARE`. Šalje upravo taj identitet, digest i sadržaj obema pomoćnim replikama.
3. Kada primarna i jedna **različita** pomoćna replika urade force odgovarajućih priprema, postoji kvorum pripreme. Usporena treća replika ne računa se prećutno.
4. Primarna replika sada radi force lokalnog `COMMIT`. To je nepovratna distribuirana odluka i tačka linearizacije mutacije; odavde operacija na kraju mora da bude primenjena, a ne napuštena.
5. Svaka replika primenjuje operaciju sa COMMIT odlukom kroz svoj CP1 mehanizam. To znači da se force lokalnog LSM WAL-a izvršava pre nego što replika uradi force oznake `APPLIED` u svom replikacionom dnevniku.
6. Klijent sme da dobije uspeh tek kada je promena trajno primenjena na primarnoj i jednoj različitoj pomoćnoj replici. Isporuka zdravoj trećoj replici po potrebi se nastavlja posle odgovora, po redosledu rednih brojeva particije.

**Ideja ispravnosti.** Prvi kvorum dokazuje da operacija može da se završi; drugi kvorum za odgovor dokazuje da postoje dve vidljive trajne kopije. Ovi kvorumi mogu da sadrže iste čvorove, ali dokazuju različite prelaze stanja.

**Posledica za implementaciju.** Pratiti potvrde prema stabilnom identitetu čvora i operacije, a ne po sirovom broju odgovora. Duplirana poruka `PREPARED` ili `APPLIED` sa jedne pomoćne replike i dalje predstavlja jednu repliku.

**Često pogrešno tumačenje.** `PREPARED` nije slabiji vidljivi upis. Do COMMIT odluke, obični `GET`, `SCAN`, flush i compaction moraju da se ponašaju kao da taj sadržaj uopšte nije korisnički podatak.

## P0.8 Zašto replikacioni dnevnik nije LSM WAL

WAL iz Checkpoint 1 sadrži mutacije koje pripadaju vidljivom lokalnom stanju baze. Replikacioni `PREPARE` mora da ostane nevidljiv. Zato svaka replika particije ima mali zasebni **replikacioni dnevnik particije (partition replication journal)** koji beleži stanje protokola.

Posle COMMIT odluke mutacija se primenjuje kroz idempotentno proširenje mehanizma iz Checkpoint 1. Lokalni WAL tada štiti stvarnu vrednost/tombstone kao i ranije. Ovo razdvajanje sprečava da podaci pomoćne replike bez COMMIT odluke procure kroz obična čitanja ili compaction.

Četiri različite stvari u projektu često se neformalno zovu „log“. Razlikovati ih od početka:

| Trajni/dijagnostički tok | Vlasnik | Šta dokazuje | Za šta ne sme da se koristi |
|---|---|---|---|
| WAL iz Checkpoint 1 | Jedan lokalni LSM mehanizam | Koje lokalne korisničke mutacije mogu da se rekonstruišu posle pada | Odlučivanje ko je primarna replika ili da li je doneta COMMIT odluka za distribuiranu operaciju |
| Replikacioni dnevnik particije | Jedna replika particije | Koja tačna operacija je dostigla PREPARED, COMMITTED i APPLIED na toj replici | Posluživanje PREPARE sadržaja kao vidljivih podataka |
| Raft dnevnik metapodataka | Jedan čvor metapodataka, uz tumačenje mašine stanja metapodataka | Koju mapu particija/prelaz oporavka je potvrdio kvorum metapodataka | Čuvanje ili replikacija korisničkih vrednosti |
| Strukturirani aplikacioni log | Jedan proces | Dokaze o pokušajima i prelazima čitljive ljudima i testovima | Ulogu merodavnog stanja za oporavak |

Prva tri sadrže trajne protokolske dokaze. Četvrti namerno nije merodavan izvor baze: brisanje konzolnih logova ne sme da promeni oporavak.

```mermaid
flowchart LR
    META["Raft log metapodataka\nsamo nadležnost za dodelu"] -.-> ID["p-13/partition.json\nčvor · particija · epoha · digest replika"]

    subgraph RJ["p-13/replication — sloj protokola"]
        P["force-ovan PREPARE\ntrajan ali nevidljiv"] --> C["force-ovan COMMIT\nnepovratna odluka"]
        C --> A["force-ovan APPLIED\nengine force dokazan"]
    end

    subgraph LSM["p-13/engine — Checkpoint 1 sloj korisničkih podataka"]
        AC["applyCommitted(opId,digest,...)"] --> W["force CP1 WAL"]
        W --> MEM["MemTables"]
        MEM --> SST["manifest + SSTables"]
        R["GET / SCAN"] --> MEM
        R --> SST
    end

    ID --> RJ
    C --> AC
    W --> A
    P -. "ne sme ući u čitanja" .-> R
    classDef request fill:#dbeafe,stroke:#2563eb,color:#0f172a;
    classDef durable fill:#ccfbf1,stroke:#0f766e,color:#0f172a;
    classDef authority fill:#fef3c7,stroke:#d97706,color:#0f172a;
    class AC,MEM,SST,R request;
    class P,W,A durable;
    class META,ID,C authority;
```

*Slika 3 — PREPARE za koji je urađen force pripada samo replikacionom sloju i ostaje nevidljiv. Posle force-a za COMMIT, `applyCommitted` smešta operaciju u obični mehanizam iz Checkpoint 1; samo dokazan force tog mehanizma dozvoljava oznaku APPLIED. Redni broj particije i lokalni redni broj mehanizma ostaju odvojeni identifikatori.*

### Kako čitati sliku 3

Dva velika okvira čitati kao trajne slojeve sa različitim ulogama:

1. `partition.json` povezuje direktorijum particije na disku sa čvorom, particijom, epohom i digest-om skupa replika dobijenim iz potvrđenih metapodataka. Sprečava proces da slučajno otvori tuđe stanje particije.
2. Replikacioni dnevnik beleži napredak protokola. `PREPARE` čuva tačnog kandidata, ali je nevidljiv; `COMMIT` kaže da mora da bude ugrađen; `APPLIED` kaže da ga je mehanizam korisničkih podataka trajno ugradio.
3. COMMIT strelica ulazi u `applyCommitted`, idempotentni most ka CP1 mehanizmu. Čuva identitet distribuirane operacije dok lokalni mehanizam dodeljuje sopstveni lokalni redni broj.
4. Force CP1 WAL-a prethodi dozvoljenoj APPLIED oznaci. MemTable, manifesti i SSTable zatim mogu da se menjaju prema običnim CP1 pravilima.
5. `GET` i `SCAN` konsultuju samo stanje lokalnog mehanizma. Isprekidana PREPARE strelica ističe zabranjenu prečicu: replikacioni sadržaj nikada ne sme da postane izvor za čitanje samo zato što su njegovi bajtovi u dnevniku trajni.

**Ideja ispravnosti.** Replikacioni dnevnik odgovara „šta je odlučeno i dokle je ova replika stigla?“ LSM WAL odgovara „koje vidljive lokalne zapise ovaj mehanizam može da rekonstruiše?“ Njihovo razdvajanje omogućava oporavak odgovora na oba pitanja bez mešanja namere sa ugrađenim podacima.

**Posledica za implementaciju.** Oporavak mora da usaglasi uski slučaj pada u kojem je force CP1 WAL-a uspeo, a oznaka APPLIED nije. Ponovljeni `applyCommitted` za isti ID operacije i digest mora da prepozna trajnu primenu i da ne doda drugu lokalnu mutaciju.

**Često pogrešno tumačenje.** Ne koristiti redni broj particije kao CP1 lokalni redni broj. Imaju različite opsege: jedan uređuje epohu particije kroz replike; drugi uređuje sve zapise unutar jedne instance lokalnog mehanizma.

## P0.9 Kvorum podataka i kvorum metapodataka nisu zamenljivi

Kvorum metapodataka čine dva od tri Raft čvora i on potvrđuje odgovornost. Kvorum upisa podataka čine dve od tri replike jedne particije i on štiti korisničku mutaciju.

Potvrđena mapa metapodataka ne čini korisničku vrednost trajnom. Dve trajne kopije podataka ne ovlašćuju čvor koji metapodaci označavaju samo kao pomoćnu repliku da deluje kao primarna.

## P0.10 Šta dokazuje uspešan `PUT`

Kada klijent dobije HTTP `200` za distribuirani `PUT`:

- ulazni čvor je koristio potvrđenu dodelu particije;
- trenutna primarna replika je dodelila jedan identitet operacije;
- primarna replika je uradila force svoje COMMIT odluke;
- mutacija je trajno primenjena kroz lokalni LSM mehanizam na najmanje dve replike;
- kasnije uspešno čitanje sa primarne replike opaža je osim ako pobedi kasnija mutacija sa COMMIT odlukom;
- očekuje se da se preostala zdrava pomoćna replika asinhrono usaglasi u ograničenom intervalu.

To ne dokazuje da su sve tri replike završile pre odgovora, da ponovljeni klijentski zahtev ne može da napravi kasniju ekvivalentnu mutaciju ili da klaster već može bezbedno da izabere novu primarnu repliku. To su različita svojstva.

## P0.11 Čitanja sa primarne replike

Javne `GET`, `DELETE`, `PUT` operacije i lokalno skeniranje particije izvršava trenutna primarna replika. Pomoćna replika koja dobije javni zahtev deluje kao ulazni ruter; ne odgovara iz svoje lokalne kopije.

Time se izbegava projektovanje kvoruma čitanja u Checkpoint 2. Primarna replika poslužuje čitanje tek kada svaka operacija sa COMMIT odlukom do njenog lokalnog commit indeksa bude primenjena na njen lokalni mehanizam.

## P0.12 Scatter–gather skeniranje

Heš particionisanje narušava lokalnost opsega ključeva: susedni ključevi mogu da pripadaju različitim particijama. Distribuirano skeniranje zato traži uređene lokalne rezultate od svih 16 primarnih replika particija, zatim obavlja k-struko spajanje i primenjuje globalni limit.

Svako podskeniranje particije predstavlja važeći lokalni snapshot. Objedinjeni rezultat nije jedinstven snapshot celog klastera jer različite primarne replike mogu da preuzmu svoje poglede u različitim trenucima.

## P0.13 Zašto svaka particija sme da vrati do globalnog limita

Pretpostavimo da klijent traži prvih 10 ključeva u `[alpha,omega)`. Ulazni čvor ne može da zna koja particija sadrži te leksikografski najranije ključeve. Svakoj particiji zato mora da bude dozvoljeno da vrati do 10 lokalnih kandidata. Ulazni čvor spaja najviše 160 kandidata i vraća prvih 10 globalno.

Traženje `ceil(10/16)` od svake particije nije ispravno: svih 10 najranijih ključeva mogu da pripadaju jednoj particiji.

```mermaid
flowchart TB
    Q["Javni SCAN [start,end), globalni limit L"] --> MAP["Zabeleži jednu potpunu potvrđenu mapu metapodataka"]
    MAP --> FAN["Pokreni 16 logičkih podskeniranja konkurentno\nsvako dobija ceo limit L"]
    FAN --> P0["p00 sortirano ≤ L"]
    FAN --> P1["p01 sortirano ≤ L"]
    FAN --> PX["p02 … p14 svaka sortirano ≤ L"]
    FAN --> P15["p15 sortirano ≤ L"]
    P0 --> V["Sačekaj i proveri svih 16 rezultata"]
    P1 --> V
    PX --> V
    P15 --> V
    V --> M["16-struko spajanje po ključu"]
    M --> L["Primeni globalni limit L"]
    L --> OK["Globalno sortiran odgovor"]
    V -->|"bilo koji nedostajući ili nevalidan rezultat"| ERR["Proglasi ceo scan neuspešnim\nne vraćaj delimične stavke"]
    classDef request fill:#dbeafe,stroke:#2563eb,color:#0f172a;
    classDef durable fill:#ccfbf1,stroke:#0f766e,color:#0f172a;
    classDef authority fill:#fef3c7,stroke:#d97706,color:#0f172a;
    classDef failure fill:#ffe4e6,stroke:#be123c,color:#0f172a;
    class Q,FAN,P0,P1,PX,P15 request;
    class MAP,V authority;
    class M,L,OK durable;
    class ERR failure;
```

*Slika 4 — Svaka particija dobija ceo globalni limit. Koordinator čeka i proverava svih 16 ograničenih uređenih rezultata pre k-strukog spajanja i globalnog limita; jedan nedostajući ili neispravan rezultat obara celo skeniranje bez delimičnog niza `items`.*

### Kako čitati sliku 4

Ovaj dijagram objašnjava obe polovine izraza „scatter–gather“:

1. Koordinator prvo preuzima jednu potpunu potvrđenu mapu metapodataka. Taj pogled određuje svih 16 primarnih replika za ovaj pokušaj.
2. **Raspoređuje** jedno ograničeno podskeniranje svakoj particiji. Svako dobija ceo klijentski limit `L`, jer bilo koja particija može da sadrži sve globalno najranije ključeve koji odgovaraju upitu.
3. Svaka particija vraća najviše `L` živih zapisa po lokalnom redosledu ključeva iz jednog važećeg lokalnog snapshot-a.
4. Koordinator čeka svih 16 odgovora i proverava njihove particije, epohe, revizije, opseg, redosled, jedinstvenost i veličinu pre izlaganja bilo čega.
5. **Prikuplja** važeće uređene tokove spajanjem 16 tokova, zatim jednom primenjuje globalni limit i vraća globalno uređen prefiks.
6. Ako bilo koji obavezan podrezultat nedostaje ili je neispravan, primenjuje se grana neuspeha i ceo zahtev ne uspeva. Odgovor ne sme da spoji 15 uspešnih particija sa jednom prećutno izostavljenom.

Na primer, ako je `L = 10`, spajanje razmatra najviše 160 vraćenih kandidata, a ne celu bazu. Slanje `ceil(10/16)` svakoj particiji bilo bi pogrešno jer svih deset najranijih ključeva mogu da se heširaju u istu particiju.

**Ideja ispravnosti.** Heš particionisanje ne daje leksikografsku lokalnost, pa globalni prefiks može da se utvrdi tek posle poređenja lokalnog prefiksa svake particije.

**Posledica za implementaciju.** Koristiti jedan rok i ograničenu konkurentnost za slanje podzahteva, proveravati pre spajanja i koristiti tačan zajednički komparator ključeva. Ovih 16 lokalnih snapshot-a ne moraju da budu istovremeni; CP2 ne obećava atomski snapshot skeniranja celog klastera.

**Često pogrešno tumačenje.** Spajanje ne razrešava replike iste particije. Svako podskeniranje već dolazi od merodavne primarne replike te particije; scatter–gather objedinjuje različite particije ključeva.

## P0.14 Granica kontrolne tačke

Ova kontrolna tačka proverava operacije sa COMMIT odlukom u zdravom sistemu, determinističko kašnjenje i dupliranu isporuku, trajno čuvanje cele mape, uredan restart posle završenog rada i neuspeh celog skeniranja kada jedan obavezan podrezultat nije dostupan ili nije ispravan.

Checkpoint 3 će namerno rušiti procese na granicama pripreme/COMMIT odluke, izolovati replike, menjati primarne replike i epohe, dopunjavati zastarele/prazne replike i dokazivati da je stara primarna replika ograđena. Stanje zapisano ovde mora da omogući odgovore na ta pitanja.

## P0.15 Rečnik za početnike

| Termin | Značenje u ovoj kontrolnoj tački |
|---|---|
| Logička particija | Jedna od 16 determinističkih grupa pripadnosti ključeva. |
| Replika | Lokalna trajna kopija particije na jednom skladišnom čvoru. |
| Skup replika | Uređena primarna i dve pomoćne replike jedne particije. |
| Ulazni čvor | Skladišni čvor kome se javni klijent prvo obraća. |
| Primarna replika | Replika koju potvrđeni metapodaci ovlašćuju da uređuje operacije za trenutnu epohu. |
| Pomoćna replika | Replika koja prihvata prepare/commit saobraćaj, ali ne poslužuje merodavna javna čitanja. |
| Revizija metapodataka | Verzija cele potvrđene mape particija. |
| Epoha | Monotoni fencing identitet pridružen jednoj dodeli primarne replike particije. |
| Redni broj particije | Redosled mutacija unutar jedne epohe particije koji dodeljuje primarna replika. |
| ID operacije | Torka `(partitionId, epoch, partitionSequence)`. |
| Mutacija | Jedan PUT ili DELETE koji menja stanje; čitanja i održavanje nisu mutacije. |
| Prepare | Trajno nevidljivo obećanje koje sadrži jednu tačnu mutaciju. |
| Commit | Trajna odluka da pripremljena mutacija mora da se primeni. |
| Apply | Idempotentno smeštanje mutacije sa COMMIT odlukom u lokalni LSM mehanizam. |
| P/C/A | Skraćenica za uređena stanja/zapise dnevnika PREPARE → COMMIT → APPLIED. Nije jedan objedinjeni zapis fajla. |
| Replikacioni dnevnik | P/C/A protokolski dnevnik svake replike u koji se samo dopisuje, odvojen od lokalnog LSM WAL-a. |
| Commit indeks | Najveći uzastopni redni broj particije za koji je trajno doneta COMMIT odluka. |
| Applied indeks | Najveći uzastopni redni broj sa COMMIT odlukom koji se odražava u lokalnom LSM mehanizmu. |
| Kvorum podataka | Dve od tri replike particije u standardnoj konfiguraciji. |
| Linearizabilno | Ponaša se kao da svaka operacija ima dejstvo u jednoj tački između poziva i odgovora uz poštovanje redosleda u kojem je jedna završena pre pozivanja druge. |
| Idempotentno | Ponavljanje iste identifikovane operacije ima isto dejstvo kao jedna primena. |
| Usaglašavanje | Isporuka operacije za koju je COMMIT već donet zdravoj trećoj replici posle kvoruma za odgovor. |
| Fencing token | Epoha particije koju nosi svaki zahtev osetljiv na nadležnost; zastarele epohe se odbijaju. |
| Scatter–gather | Slanje lokalnih skeniranja particijama, pa spajanje svakog obaveznog uređenog odgovora. |

## P0.16 Radni list za početnika: jedna distribuirana operacija

Ne počinjati istraživanje otkaza samo pitanjem „da li se PUT dogodio?“ U distribuiranom sistemu to pitanje skriva četiri različite činjenice. Za svaki trag popuniti ove kolone pre predviđanja rezultata:

| Pitanje | Dokazi za pregled | Primer odgovora tokom pauze pre COMMIT-a |
|---|---|---|
| Ko ima nadležnost? | Potvrđena revizija metapodataka, primarna replika i epoha | `storage-4`, particija 13, epoha 1 |
| Šta je trajno na svakoj replici? | P/C/A stanje dnevnika i dokaz force-a | Primarna i jedna pomoćna replika imaju samo PREPARE |
| Šta je vidljivo? | Commit/applied indeksi i CP1 mehanizam | Stara vrednost; pripremljena vrednost je nevidljiva |
| Šta je klijent saznao? | Poziv, odgovor, istek roka ili gubitak veze | Još nema uspešnog odgovora |

Tek kada su ta četiri odgovora izričita, tim treba da pita koji ponovni pokušaj ili oporavak je dozvoljen. Ova navika sprečava česte greške: tumačenje isteka roka kao odustajanja, tumačenje dva PREPARE zapisa kao vidljivih podataka ili korišćenje Raft mandata kao rednog broja korisničke mutacije. Obavezni testovi koriste ista četiri pitanja, pa dodaju tačan dozvoljen/zabranjen ishod.

# Deo I — zadatak i ugovor sistema

## 1. Cilj zadatka

Proširiti mehanizam iz Checkpoint 1 u statički particionisanu bazu sa primarnim i pomoćnim replikama, metapodacima potkrepljenim Raft-om i izvršavanjem u punom Docker klasteru.

Na kraju ove kontrolne tačke sistem mora da:

- potvrdi tačnu početnu mapu sa 16 particija kroz Raft grupu metapodataka;
- omogući klijentu da se obrati bilo kom spremnom skladišnom čvoru;
- deterministički usmeri svaki ključ ka trenutnoj primarnoj replici particije;
- replicira svaku uspešnu mutaciju na trajan kvorum upisa;
- zadrži pripremljene mutacije bez COMMIT odluke nevidljivim;
- idempotentno primeni mutacije sa COMMIT odlukom na ponovo upotrebljene lokalne LSM mehanizme;
- očuva podatke sa COMMIT odlukom kroz uredan restart celog klastera;
- posluži linearizabilne operacije nad pojedinačnim ključem kroz trenutnu primarnu repliku na putu rada zdravog sistema;
- izvršava distribuirana ograničena skeniranja slanjem upita svakoj particiji i globalno uređenim spajanjem;
- izloži dovoljno dokaza o metapodacima, usmeravanju, replikaciji i skeniranju za svaki obavezni test i pitanje na odbrani.

Ispravnost i mogućnost objašnjenja ostaju važnije od propusnosti. Jedna mutacija u datom trenutku po particiji i jedan interni HTTP zahtev po skeniranju particije predstavljaju prihvatljive osnove.

## 2. Šta se ponovo koristi iz Checkpoint 1

Svaka replika particije ponovo koristi:

- WAL, MemTable, SSTable, manifest, flush, compaction i oporavak pri pokretanju;
- lokalna tačkasta i opsežna čitanja;
- trajnost lokalnih mutacija;
- kontrolne zbirove, politiku oštećenja podataka, statistike i pomoćne funkcije za inspekciju;
- determinističke lokalne failpoint-e.

Sva 33 testa za Checkpoint 1 moraju i dalje da prolaze u standalone profilu. Checkpoint 2 sme da doda polja u verzionisane lokalne zapise i formate, ali mora da zadrži standalone kompatibilnost ili sprovede dokumentovanu migraciju formata koja ne slabi nijedan Checkpoint 1 scenario.

## 3. Obavezni profil izvršavanja

Checkpoint 2 koristi profil punog klastera iz dokumenta 01, odeljci 15–16:

- `meta-1`, `meta-2` i `meta-3` čine Raft grupu metapodataka;
- `storage-1` do `storage-5` izvršavaju rutere i replike particija;
- `student-tests` se pokreće po potrebi;
- servis `standalone` ne pokreće se uz klaster;
- svaki servis sa stanjem poseduje svoj volumen `/var/lib/dlsm`;
- javni, peer, admin i Raft portovi zadržavaju zajednička značenja.

Statičko članstvo, 16 particija, faktor replikacije 3, kvorum upisa 2 i formula početnog rasporeda su fiksirani. Standardni testovi ne prihvataju topologiju specifičnu za tim.

## 4. Opažljiva semantika podataka

Javni API i pravila ključeva/vrednosti nasleđuju se nepromenjeni. Dodatna semantika klastera je:

- svaki ispravan ključ preslikava se u tačno jednu particiju prema dokumentu 01, odeljak 16.2;
- svaki uspešan odgovor prijavljuje stvarnu particiju i trenutnu epohu;
- bilo koji spreman skladišni čvor prihvata javni zahtev kao ulazni čvor;
- trenutna primarna replika izvršava operaciju ili ulazni čvor posle ograničenih pokušaja usmeravanja vraća neuspeh prema zajedničkom ugovoru grešaka;
- distribuirani `SCAN` vraća jedan globalno uređen rezultat živih zapisa ili u celosti ne uspeva;
- lokalna kopija pomoćne replike predstavlja dijagnostičko/interno stanje, a ne izvor javnih čitanja.

Prazna vrednost ostaje različita od tombstone zapisa. Brisanja nepostojećih ključeva ostaju uspešne uređene mutacije i repliciraju se kao upisi.

## 5. Ugovor konzistentnosti i trajnosti

Checkpoint 2 na podržanom putu rada zdravog sistema pruža:

- linearizabilne uspešne `PUT`, `GET` i `DELETE` operacije po ključu;
- jedan potpuni redosled mutacija po particiji koji određuje primarna replika;
- trajnu primenu na kvorumu upisa pre uspeha mutacije;
- čitanje sopstvenih upisa kroz bilo koji ulazni čvor posle uspeha;
- jedan važeći lokalni snapshot po podskeniranju particije;
- bez atomskog snapshot-a celog klastera za distribuirano skeniranje.

Logička tačka linearizacije mutacije jeste trajna `COMMIT` odluka primarne replike. Pre force-a tog zapisa, pripremljena namera nema logički efekat; posle njega operacija ne sme da se poništi čak i ako pozivalac nikada ne dobije odgovor. Uspešan odgovor se zadržava dok kvorum upisa trajno ne primeni tu operaciju sa COMMIT odlukom. Ako se odgovor izgubi — ili rok istekne pre kvoruma primene — klijentski ishod može da bude nepoznat iako je COMMIT odluka doneta.

## 6. Granica podržanih otkaza za Checkpoint 2

Obavezno u ovoj kontrolnoj tački:

- deterministički odloženi interni zahtevi/odgovori;
- duplirana isporuka prepare/commit poruka;
- odbijanje zastarelih, budućih, konfliktnih internih poruka ili poruka za pogrešnu particiju;
- jedna spora treća replika dok primarna i jedna pomoćna čine kvorum;
- uredan restart klastera u kojem je za sve operacije doneta COMMIT odluka;
- trajno čuvanje mape metapodataka i idempotentno početno uspostavljanje;
- neuspeh distribuiranog skeniranja kada je bilo koji obavezan rezultat particije nedostupan, neispravno formiran, predstavljen konfliktnim/dodatnim logičkim duplikatom ili nekonzistentan (tačna transportna isporuka sa garancijom bar jednom sme da se deduplikuje);
- izričit neuspeh kada operacija na zdravom putu ne može da dobije obavezni kvorum pre roka.

Odloženo za Checkpoint 3:

- automatska zamena primarne replike;
- promene epohe i završavanje rada iz stare epohe;
- asimetrične ili dugotrajne podele mreže;
- pad na svakoj granici replikacionog dnevnika ili primene;
- usaglašavanje neizvesne pripremljene operacije;
- catch-up zastarele ili prazne replike;
- bezbedna promocija replike i fencing zastarele primarne replike;
- garancije napredovanja dok skladišni čvor ili čvor metapodataka nije dostupan.

Odlaganje se odnosi na algoritme oporavka/napredovanja, a ne na prečice u bezbednosti. Implementacija za Checkpoint 2 već mora da odbije neovlašćenu primarnu repliku i nikada ne sme da potvrdi uspeh bez kvoruma podataka.

## 7. Nepromenljive invarijante za Checkpoint 2

Koriste prefiks `D` za invarijante distribuiranih podataka i ne koriste ponovo identifikatore `I1–I9` iz Checkpoint 1 ili projektne `G1–G13`.

### D1 — Jedna deterministička vlasnička particija

Svaki ispravan ključ preslikava se u tačno jednu particiju standardizovanom SHA-256 funkcijom. Ruter i primarna replika nezavisno proveravaju isti rezultat.

### D2 — Potvrđeni metapodaci određuju nadležnost

Replika sme da deluje kao primarna samo kada potvrđena mapa metapodataka navodi njen čvor i epohu za tu particiju.

### D3 — Jedan uređen identitet operacije

Trenutna primarna replika dodeljuje svakoj prihvaćenoj mutaciji particije jednu jedinstvenu torku `(partitionId, epoch, partitionSequence)` u strogo rastućem redosledu rednih brojeva.

### D4 — Pripremljeno stanje je nevidljivo

Sam `PREPARE` zapis nikada ne menja rezultate javnih `GET` ili `SCAN` operacija.

### D5 — COMMIT odluka je trajna i monotona

Primarna replika beleži COMMIT odluku uz force tek pošto postoji trajan kvorum pripreme. Commit/applied indeksi nikada ne opadaju.

### D6 — Uspeh zahteva trajan kvorum primene

Odgovor mutacije je uspešan tek kada operacija sa COMMIT odlukom trajno postoji u lokalnom LSM mehanizmu na najmanje dve replike, uključujući primarnu.

### D7 — Interni ponovljeni pokušaji su idempotentni

Ponavljanje istog identiteta operacije i sadržaja ne dodeljuje drugi redni broj particije ili lokalnog mehanizma i ne menja logički rezultat.

### D8 — Konflikti identiteta izazivaju izričit neuspeh

Isti identitet operacije sa drugačijom vrstom, ključem, vrednošću ili digest-om predstavlja kršenje protokola; nikada se ne tretira kao obično ponavljanje.

### D9 — Čitanja sa primarne replike pokrivaju commit indeks

Pre posluživanja javnog čitanja primarna replika primenila je svaku operaciju sa COMMIT odlukom zaključno sa svojim prijavljenim commit indeksom.

### D10 — Usmeravanje na ulaznom čvoru je ograničeno

Prosleđivanje prati jedan pogled potvrđene mape, prenosi originalni ID zahteva i ne može beskonačno da kruži među skladišnim čvorovima.

### D11 — Distribuirano skeniranje je potpuno ili ne uspeva

Uspešno skeniranje sadrži važeći podrezultat svake od 16 obaveznih particija, globalno je uređeno i bez duplikata, a limit primenjuje tek posle globalnog spajanja.

### D12 — Konsenzus upravljačkog sloja i replikacija podataka ostaju odvojeni

Raft potvrđuje samo metapodatke; kvorum korisničkih mutacija i stanje replikacije particije implementira i trajno čuva studentski sloj podataka.

---

# Deo II — metapodaci, particije i lokalni raspored

## 8. Tačna početna mapa metapodataka

### Nastavno objašnjenje: jedan dogovoreni odgovor na pitanje „ko poseduje ovu particiju?“

Mapa metapodataka je mali imenik klastera. Za svaku particiju navodi tri replike, jednu trenutnu primarnu repliku i jednu epohu. Cela početna mapa potvrđuje se kroz Raft grupu metapodataka kao jedna revizija, tako da skladišni čvorovi ne računaju samostalno nadležnost pa se zatim prećutno razilaze.

Tabela rasporeda ispod namerno je fiksirana za ocenjivanje. Asistent ne mora da zapamti svih 16 redova; pokazati jedan red — particija 13 je koristan primer — i objasniti da se ista potvrđena mapa vraća svakom čvoru. Raft mandat, indeks Raft dnevnika, revizija metapodataka, epoha particije i redni broj particije različiti su brojači i ne smeju da se porede kao jedna brojevna osa.

Mašina stanja metapodataka čuva jednu potpunu mapu sa 16 unosa particija. Svaki unos počinje epohom `1` i koristi deterministički rotirajući raspored iz dokumenta 01, odeljak 16.3.

| Particija | Primarna replika | Pomoćna replika 1 | Pomoćna replika 2 |
|---:|---|---|---|
| 0 | `storage-1` | `storage-2` | `storage-3` |
| 1 | `storage-2` | `storage-3` | `storage-4` |
| 2 | `storage-3` | `storage-4` | `storage-5` |
| 3 | `storage-4` | `storage-5` | `storage-1` |
| 4 | `storage-5` | `storage-1` | `storage-2` |
| 5 | `storage-1` | `storage-2` | `storage-3` |
| 6 | `storage-2` | `storage-3` | `storage-4` |
| 7 | `storage-3` | `storage-4` | `storage-5` |
| 8 | `storage-4` | `storage-5` | `storage-1` |
| 9 | `storage-5` | `storage-1` | `storage-2` |
| 10 | `storage-1` | `storage-2` | `storage-3` |
| 11 | `storage-2` | `storage-3` | `storage-4` |
| 12 | `storage-3` | `storage-4` | `storage-5` |
| 13 | `storage-4` | `storage-5` | `storage-1` |
| 14 | `storage-5` | `storage-1` | `storage-2` |
| 15 | `storage-1` | `storage-2` | `storage-3` |

Standardni `config/cluster.json` koristi `clusterId = "dlsm-course"`. Revizija metapodataka počinje od `1` posle početnog uspostavljanja. Revizija, epoha, Raft mandat i indeks Raft dnevnika su odvojene vrednosti.

## 9. Mašina stanja metapodataka i početno uspostavljanje

### 9.1 Obavezna bootstrap komanda

`dbctl up cluster` podnosi jedan idempotentni bootstrap zahtev preko čvora metapodataka. Čvor ga po potrebi prosleđuje trenutnom Raft lideru. Komanda mašine stanja logički sadrži:

```json
{
  "command": "BOOTSTRAP_CLUSTER",
  "clusterId": "dlsm-course",
  "configurationDigest": "<lowercase SHA-256 hex>",
  "partitionCount": 16,
  "replicationFactor": 3,
  "writeQuorum": 2,
  "storageNodeIds": [
    "storage-1",
    "storage-2",
    "storage-3",
    "storage-4",
    "storage-5"
  ],
  "partitions": [
    {
      "partitionId": 0,
      "replicaIds": ["storage-1", "storage-2", "storage-3"],
      "primaryId": "storage-1",
      "epoch": 1,
      "state": "ACTIVE"
    }
  ]
}
```

Stvarni niz `partitions` sadrži svih 16 unosa u numeričkom redosledu. Digest konfiguracije je SHA-256 kanonskih bajtova konfiguracije dostavljenih za predmet; timovi ne smeju da izmisle heš objekta specifičan za programski jezik.

### 9.2 Ishodi početnog uspostavljanja

| Postojeće stanje | Zahtev | Obavezni ishod |
|---|---|---|
| Prazna mašina stanja metapodataka | Ispravna mapa predmeta | Atomski potvrditi celu mapu kao reviziju `1`. |
| Isti potvrđeni ID klastera i digest | Identično ponavljanje | Vratiti `ALREADY_BOOTSTRAPPED`, postojeću reviziju/digest mape i ne menjati stanje. |
| Postojeće stanje sa drugim ID-jem klastera ili digest-om | Drugačiji bootstrap | Vratiti `409 CLUSTER_CONFIG_MISMATCH`; očuvati postojeće stanje. |
| Neispravno formirana ili nepotpuna mapa | Bilo koje stanje | Vratiti `400 INVALID_REQUEST`; ne predlagati mutaciju. |

Mašina stanja proverava sve ID-jeve replika, brojeve, međusobnu različitost, pripadnost primarne replike, pokrivenost particija, epohe i formulu rasporeda. Raft potvrda ne opravdava neispravnu aplikacionu komandu.

### 9.3 Postupak početnog uspostavljanja

| Korak | Šta se dešava | Zašto postoji |
|---:|---|---|
| 1 | `dbctl` gradi kanonske bajtove konfiguracije i digest. | Svakom čvoru i testu potreban je jedan uporediv identitet cele mape. |
| 2 | HTTP handler metapodataka proverava omotač i šalje komandu Raft lideru. | Pratioci ne smeju da menjaju nezavisnu lokalnu mapu. |
| 3 | Lider predlaže jednu potpunu bootstrap komandu. | Delimično uspostavljanje po particijama moglo bi da izloži mapu sa nedostajućim vlasnicima. |
| 4 | Pri Raft primeni, deterministička mašina stanja proverava i ugrađuje svih 16 unosa zajedno. | Svaki čvor mora da izvede identične bajtove/stanje iz istog unosa dnevnika. |
| 5 | Primenjena mapa dobija reviziju metapodataka `1` i trajno je čuva Raft biblioteka/mašina stanja. | Skladišnim čvorovima potrebna je stabilna potvrđena verzija, a ne pretpostavka lokalnog procesa. |
| 6 | Odgovor sadrži ID klastera, reviziju, digest i identitet lidera. | Testovi mogu da dokažu koja potvrđena mapa je korišćena. |

## 10. Čitanje metapodataka i keš skladišnog čvora

### Nastavno objašnjenje: keširati jednu potvrđenu mapu, nikada ne izmišljati zamenu

Skladišni čvor prvo dobija **linearizabilno** čitanje metapodataka: čitanje potvrđeno kroz put provere nadležnosti Raft biblioteke, a ne samo ono što je pratilac poslednje zapamtio. Proverava celu mapu i čuva nepromenljivi memorijski snapshot za usmeravanje. U Checkpoint 2 mapa obično ostaje na reviziji `1`, ali kod i dalje prenosi reviziju i epohu kako bi kasnije kontrolne tačke mogle bezbedno da menjaju nadležnost.

Pravilo otkaza je jednostavno: kada metapodaci nisu dostupni, čvor čeka ili prijavljuje nedostupnost metapodataka. Ne sme da rekonstruiše „očekivanu“ mapu iz formule rasporeda i posluži je kao merodavnu.

### 10.1 Obavezni upit za metapodatke

Interni servis metapodataka izlaže linearizabilni upit za celu mapu na portu `8081`. Tačna putanja je:

```http
GET /internal/v1/metadata/map?consistency=linearizable
```

Uspešan odgovor sadrži:

```json
{
  "protocolVersion": 1,
  "clusterId": "dlsm-course",
  "metadataRevision": 1,
  "configurationDigest": "<lowercase SHA-256 hex>",
  "leaderId": "meta-2",
  "consistency": "LINEARIZABLE",
  "partitionCount": 16,
  "partitions": [
    {
      "partitionId": 13,
      "replicaIds": ["storage-4", "storage-5", "storage-1"],
      "primaryId": "storage-4",
      "epoch": 1,
      "state": "ACTIVE"
    }
  ]
}
```

Stvarni niz sadrži svih 16 unosa u numeričkom redosledu. Pratilac ili prosleđuje čitanje kroz podržani linearizabilni put biblioteke ili vraća mašinski čitljivo preusmeravanje na lidera; ne sme da označi zastareli lokalni pogled kao `LINEARIZABLE`.

Ako tim izabere preusmeravanje umesto prosleđivanja, odgovor je tačno HTTP `307 Temporary Redirect`, koristi kod `NOT_METADATA_LEADER`, uključuje `retryable=true`, `leaderId` i `Location` za istu internu putanju na tom lideru. Ako pratilac ne zna trenutnog lidera, vraća `503 METADATA_UNAVAILABLE` bez nagađanja lokacije. Pozivalac prati najviše jedno preusmeravanje unutar originalnog roka i beleži oba pokušaja.

### 10.2 Pravila keša skladišnog čvora

- Pre prve spremnosti skladišni čvor pribavlja i proverava jednu linearizabilnu potpunu mapu.
- Čuva mapu kao nepromenljivi memorijski snapshot i izlaže njenu reviziju i digest kroz status.
- Checkpoint 2 nema promene dodela, pa revizija tokom normalnog rada ostaje `1`. Kod ipak mora da prenosi reviziju i epohu umesto da ih hardkodira.
- Greška usmeravanja ili provere primarne replike sme da pokrene jedno ograničeno osvežavanje unutar originalnog roka zahteva.
- Skladišni čvor nikada samostalno ne konstruiše početnu mapu kao zamenu kada metapodaci nisu dostupni.

Deterministička formula rasporeda koristi se za testiranje i proveru početnog uspostavljanja; posle toga potvrđeni metapodaci određuju nadležnost.

## 11. Jedan lokalni mehanizam po replici particije

### Nastavno objašnjenje: svaka lokalna kopija je i dalje CP1 baza

Replikacija ne zamenjuje mehanizam za skladištenje iz Checkpoint 1. Čvor koji čuva tri particije otvara tri zasebna direktorijuma CP1 mehanizma i tri zasebna replikaciona dnevnika. Direktorijum particije obezbeđuje prostor imena; korisnički ključ ne prepisuje se u složeni ključ.

Nacrtati direktorijum jedne particije kao dva susedna okvira:

- `engine/` sadrži CP1 WAL, MemTable, SSTable, manifest i korisničke podatke;
- `replication/` sadrži P/C/A protokolsku istoriju te kopije.

Slojevi se usaglašavaju pri pokretanju, ali nisu zamenljivi. Nedostajući direktorijum posle inicijalizacije dokaz je gubitka podataka replike, a ne dozvola da se prećutno napravi prazna „zdrava“ replika.

Slika 3 u uvodu P0.8 prikazuje granicu između dva trajna sloja po particiji. Stablo direktorijuma ispod predstavlja normativni oblik tog razdvajanja na disku.

**OBAVEZNA OSNOVA (REQUIRED BASELINE)** za ovaj predmet jeste jedna konfigurisana instanca mehanizma iz Checkpoint 1 za svaku repliku particije koju čvor čuva. Zajednički LSM sa složenim ključevima nije prihvaćen jer zamagljuje oporavak po particiji, napredak rednih brojeva, inspekciju i buduću zamenu replike.

Raspored u klasterskom režimu je:

```text
/var/lib/dlsm/
  LOCK
  node.json
  partitions/
    p-00/
      partition.json
      engine/
        LOCK
        node.json
        lsm/
          MANIFEST.json
          wal/
          sst/
          tmp/
      replication/
        replication.log
        LOCK
    p-01/
      ...
```

Pravila:

- direktorijumi particija koriste dve male decimalne cifre `p-00..p-15`;
- korenski `node.json` je trajni identitet volumena i sadrži verziju formata, ID klastera, ID čvora, digest konfiguracije, oznaku završene inicijalizacije i ID-jeve inicijalizovanih particija;
- čvor stvara direktorijume samo za particije u čijem potvrđenom skupu replika se pojavljuje;
- `partition.json` sadrži ID klastera, ID čvora, ID particije, trenutnu epohu, digest skupa replika i verziju formata;
- direktorijum `engine/` prati ugovor iz Checkpoint 1 i poseduje prostor korisničkih ključeva samo za tu particiju;
- javni ključ čuva se nepromenjen jer direktorijum već razdvaja prostor particije;
- svaki mehanizam ima nezavisne lokalne identifikatore WAL-a/SSTable/manifesta i lokalne redne brojeve mutacija;
- `replication/replication.log` čuva protokolske činjenice sloja podataka, a ne stanje za korisnička čitanja;
- proces tokom celog životnog veka drži isključive brave nad korenom čvora i svakim otvorenim mehanizmom/dnevnikom particije.

Klasterski korenski `node.json` i svaki ugnježdeni CP1 `engine/node.json` predstavljaju različite identitete u različitim korenskim direktorijumima. Ugnježdeni raspored `engine/lsm/`, manifest, WAL, SSTable i pravila inicijalizacije ostaju tačno onakvi kao u dokumentu 03; kod ne sme da ih spljošti ili prećutno preimenuje u klasterskom režimu.

Na zaista praznom volumenu čvor inicijalizuje sve trenutno dodeljene direktorijume particija, pa atomski objavljuje korenski identitet sa `initializationComplete=true`. Kada je ta oznaka trajna, odsustvo inicijalizovanog direktorijuma particije dokaz je nedostajućih podataka, a ne nova prazna replika koju treba ponovo napraviti. Neprazan koren sa nedostajućim/neispravnim identitetom takođe odbija rad. Ovo razlikovanje čini slučajni gubitak volumena vidljivim, a ipak dopušta prvo pokretanje.

Vrednost `replicaSetDigest` malim slovima u `partition.json` jeste SHA-256 sledećeg tačnog kodiranja dodele, uz redosled replika iz potvrđenih metapodataka:

```text
formatVersion:u8 = 0x01
partitionId:u32-big-endian
epoch:u64-big-endian-positive
primaryIdLength:u32-big-endian
primaryIdBytes:ASCII[primaryIdLength]
replicaCount:u32-big-endian
repeated replicaCount times:
    replicaIdLength:u32-big-endian
    replicaIdBytes:ASCII[replicaIdLength]
```

Revizija metapodataka čuva se odvojeno i nije deo ovog digest-a po dodeli; neka buduća nepovezana promena mape ne sme da promeni neizmenjen skup replika.

Neočekivani direktorijum nedodeljene particije prijavljuje se kao `UNASSIGNED_PARTITION_DATA` i sprečava spremnost u Checkpoint 2. Njegovo prećutno posluživanje ili brisanje učinilo bi kasniju grešku dodele nevidljivom.

## 12. Obavezno proširenje lokalnog mehanizma

Checkpoint 2 dodaje internu operaciju ekvivalentnu sledećoj:

```text
applyCommitted(
    partitionId,
    epoch,
    partitionSequence,
    operationDigest,
    kind,
    key,
    value?
)
```

Ovo nije novi javni endpoint. Proširuje modul za skladištenje koji se ponovo koristi.

### 12.1 Identitet replikacije u trajnim zapisima

Prva stvarna primena replicirane operacije čuva sledeća dodatna logička polja u njenom Checkpoint 1 WAL zapisu i budućem SSTable zapisu:

| Polje | Obavezno značenje |
|---|---|
| `partitionId` | Particija dodeljena instanci mehanizma. |
| `partitionEpoch` | Epoha iz ID-ja operacije sa COMMIT odlukom. |
| `partitionSequence` | Redni broj mutacije unutar epohe koji dodeljuje primarna replika. |
| `operationDigest` | SHA-256 digest kanonske replicirane mutacije. |

Mehanizam i dalje dodeljuje svoj pozitivan lokalni redni broj za WAL redosled, razrešavanje u MemTable/SSTable i kompatibilnost sa Checkpoint 1. Klasterski kod ne sme da se ponaša kao da lokalni redni broj i redni broj particije pripadaju istom prostoru identifikatora.

Standalone zapisi smeju da izostave nova distribuirana polja ili kodiraju dokumentovane neutralne vrednosti. Verzija formata i pravilo migracije pripadaju fajlu `FORMAT.md`.

### 12.2 Pravila idempotentne primene

Pre dopisivanja još jednog zapisa u WAL lokalnog mehanizma, `applyCommitted` i njegov particioni sloj proveravaju oporavljeni replikacioni dnevnik/applied indeks i oporavljeni identitet operacije u mehanizmu:

- tačan već primenjeni ID operacije i digest → vratiti `ALREADY_APPLIED` i ne dodeliti lokalni redni broj;
- isti ID operacije sa drugačijim digest-om → neuspeh `OPERATION_CONFLICT`;
- naredna uzastopna operacija sa COMMIT odlukom → uobičajeno dopisati/uraditi force/primeniti;
- viši redni broj sa prazninom → neuspeh `SEQUENCE_GAP`;
- zastarela/buduća epoha → neuspeh sa tačnom greškom epohe, bez promene skladišta.

Zapis mehanizma iz Checkpoint 1 nosi identitet operacije kako bi oporavak mogao da usaglasi usku granicu na kojoj je force mehanizma završen, ali oznaka primene u replikacionom dnevniku nije. Checkpoint 3 proveravaće padove na toj granici; Checkpoint 2 proverava tačno dupliranu primenu.

### 12.3 Razrešavanje verzija

Unutar jedne zdrave epohe particije, operacije sa COMMIT odlukom primenjuju se po redosledu rednih brojeva particije, pa njihove prve lokalne primene dobijaju i rastuće lokalne redne brojeve. Uobičajeno Checkpoint 1 razrešavanje prema najvećem lokalnom rednom broju zato ostaje ispravno.

Distribuirana polja putuju sa svakim zadržanim zapisom kroz flush i compaction i ostaju dostupna inspector-ima. Normalni compaction i dalje sme da odbaci stariji potisnuti zapis prema pravilima iz Checkpoint 1; identitet njegove završene operacije ostaje u replikacionom dnevniku u koji se samo dopisuje. Tekuću operaciju sa COMMIT odlukom koja još nije označena kao APPLIED ne može da potisne druga, jer pravilo jedne operacije u toku blokira kasniji redni broj particije. Zajedno, te činjenice omogućavaju prepoznavanje i starih duplikata i uske granice između force-a mehanizma i oznake, bez večnog čuvanja svake zastarele verzije vrednosti.

## 13. Pokretanje i spremnost skladišnog čvora

Svaki skladišni čvor ostaje nespreman dok svi ovi koraci ne uspeju:

1. proveriti njegov stabilni identitet čvora i preuzeti bravu korena čvora;
2. pribaviti linearizabilnu potvrđenu mapu metapodataka i proveriti njen ID klastera, digest, reviziju, broj particija i članstvo skladišnih čvorova;
3. izvesti tačan skup particija dodeljenih ovom čvoru;
4. proveriti/napraviti `partition.json` samo za te dodele;
5. oporaviti replikacioni dnevnik svake particije;
6. oporaviti mehanizam iz Checkpoint 1 svake particije njegovim uobičajenim algoritmom;
7. usaglasiti svaki zapis dnevnika sa COMMIT odlukom sa odgovarajućim trajnim identitetom operacije u mehanizmu i završiti svaku bezbednu nedostajuću primenu;
8. zahtevati uzastopne `commitIndex` i `appliedIndex` za potpuno završeno stanje Checkpoint 2;
9. inicijalizovati stanje sledećeg rednog broja primarne replike na `commitIndex + 1` za particije u kojima je ovaj čvor primarni;
10. objaviti jedan nepromenljivi radni pogled dodela i izložiti spremnost.

### 13.1 Postupak pokretanja

| Korak | Zašto je ovde u redosledu |
|---:|---|
| 1 | Čvor ne sme da otvori trajne podatke drugog čvora ili dozvoli dva upisivača na jednom volumenu. |
| 2 | Potvrđeni metapodaci određuju koje direktorijume particija ovaj identitet sme da poseduje. |
| 3–4 | Fajlovi se porede sa nadležnošću pre stvaranja, posluživanja ili brisanja. |
| 5 | Činjenice replikacije govore koje operacije su pripremljene, dobile COMMIT odluku i smatrane primenjenim. |
| 6 | LSM mehanizam proverava stvarnu kopiju korisničkih podataka i rekonstruiše stanje lokalnih rednih brojeva. |
| 7 | Unakrsna provera oba trajna sloja sprečava da se unos dnevnika sa COMMIT odlukom tretira kao nedostajuća korisnička vrednost. |
| 8–9 | Primarna replika ne sme da ponovo koristi redni broj particije ili posluži COMMIT odluku koju nije primenila. |
| 10 | Usmeravanje postaje dostupno samo iz jedne međusobno usaglašene mape i snapshot-a stanja particija. |

Usamljeni završni `PREPARE` bez `COMMIT` prijavljuje se kao `UNRESOLVED_PREPARE` i drži particiju nespremnom u Checkpoint 2; tim ne sme da nagađa da li da donese COMMIT odluku ili odbaci operaciju. Checkpoint 3 definiše protokol usaglašavanja. `COMMIT` bez oznake `APPLIED` sme da se dovrši samo kada trajni identitet operacije u mehanizmu čini tu radnju idempotentnom.

---

# Deo III — usmeravanje i replicirane mutacije

## 14. Ugovor identifikatora i kanonske mutacije

### 14.1 Mapa identifikatora

| Naziv | Ko dodeljuje | Opseg | Pravilo ponovne upotrebe |
|---|---|---|---|
| `requestId` | Javni klijent/test | Pokušaj praćenja od početka do kraja | Klijent sme da ga ponovi; nije identitet izvršavanja tačno jednom |
| `messageId` | RPC pošiljalac | Jedan interni pokušaj isporuke | Svaki ponovljeni pokušaj dobija novu vrednost |
| `metadataRevision` | Mašina stanja metapodataka | Cela potvrđena mapa | Raste samo pri promeni stanja mape |
| `partitionEpoch` | Mašina stanja metapodataka | Jedna dodela primarne replike | Raste kada se promeni nadležnost dodele |
| `partitionSequence` | Trenutna primarna replika particije | Redosled mutacija unutar jedne epohe | Strogo rastuća pozitivna 64-bitna vrednost |
| `operationId` | Izvedena torka | Jedna replicirana mutacija | Tačno `(partitionId, epoch, partitionSequence)` |
| `localEngineSequence` | Jedna lokalna LSM instanca | Fizički redosled lokalnih zapisa | Nikada se ne koristi kao identitet distribuirane operacije |
| `message attempt` | Transportni adapter | Poklapanje pravila otkaza i trag | Može imati više pokušaja za jedan ID operacije |

Kanonski tekstualni prikaz u logovima i izveštajima je:

```text
p<partitionId>-e<epoch>-s<partitionSequence>
```

Na primer, `p13-e1-s42`. Sadržaji poruka nose i numerička polja; kod ne sme da rekonstruiše polja važna za ispravnost parsiranjem teksta loga.

### 14.2 Digest kanonske mutacije

Svaki `PREPARE`, `COMMIT`, zapis lokalne primene i inspector saglasni su oko jednog SHA-256 digest-a nad ovim kanonskim nizom bajtova:

```text
formatVersion:u8
partitionId:u32-big-endian
epoch:u64-big-endian-positive
partitionSequence:u64-big-endian-positive
kind:u8                       // 1 = PUT, 2 = DELETE
keyLength:u32-big-endian
keyBytes:ASCII[keyLength]
valueLength:u32-big-endian    // 0 for DELETE and possibly for empty PUT
valueBytes[valueLength]
```

Za ovu kontrolnu tačku, `formatVersion` u tom kanonskom ulazu za digest jeste tačno jedan bajt `0x01`. Buduća verzija formata na disku ne menja prećutno verziju digest-a mutacije.

`kind` razlikuje DELETE od praznog PUT-a kada oba imaju dužinu vrednosti nula. `requestId`, `messageId`, izvorni/ciljni čvor, revizija metapodataka, vremenske oznake i JSON formatiranje nisu deo digest-a mutacije. Opisuju pokušaj ili opažanje, a ne logičku repliciranu mutaciju.

Heksadecimalni zapis od 64 znaka malim slovima za SHA-256 prenosi se kroz JSON interfejse. Binarni zapisi dnevnika čuvaju 32 bajta digest-a.

## 15. Usmeravanje na ulaznom čvoru

### Nastavno objašnjenje: javni ulaz i nadležnost nad podacima su različite uloge

Bilo koji spreman skladišni čvor sme da primi klijentski HTTP zahtev. To ga čini **ulaznim čvorom**, a ne automatski primarnom replikom za ključ. Proverava zahtev, računa particiju, preuzima jedan pogled potvrđene mape i ili poziva svog lokalnog primary handler-a ili prosleđuje tačno jednom imenovanoj primarnoj replici.

Primarna replika koja prima zahtev ponovo proverava tvrdnju. Ova druga provera sprečava zastareli ili neispravan ulazni čvor da komanduje pogrešnoj particiji. Ograničeno osvežavanje metapodataka sme da ponovi pokušaj kod jednog neslaganja nadležnosti; zahtevi nikada ne smeju da odskaču od čvora do čvora dok im ne istekne rok.

Svaki spreman skladišni čvor izlaže javni API definisan u dokumentu 01, odeljak 18. Obavlja proveru i usmeravanje; klijent ne otkriva primarne replike.

### 15.1 Obavezni algoritam usmeravanja za jedan ključ

1. Proveriti metod, ID zahteva, rok, ključ i vrednost pre bilo kakve mutacije internog stanja.
2. Izračunati ID particije tačnom SHA-256 funkcijom.
3. Preuzeti jedan nepromenljivi pogled potvrđene mape metapodataka koji sadrži reviziju, skup replika, primarnu repliku i epohu.
4. Ako je ovaj čvor imenovana primarna replika, lokalno pozvati handler primarne replike particije kroz isti logički interfejs koji koristi prosleđivanje.
5. U suprotnom poslati jedan interni zahtev imenovanoj primarnoj replici, uz očuvanje javnog ID-ja zahteva i dodavanje particije, epohe, revizije metapodataka, izvora, cilja, jedinstvenog ID-ja poruke, preostalog roka i `routeHop=1`.
6. Primalac nezavisno proverava heš ključa, ulogu, epohu, cilj i broj prosleđivanja pre rada.
7. Ako primalac vrati `NOT_PRIMARY`, `STALE_EPOCH` ili `METADATA_REVISION_MISMATCH`, ulazni čvor sme jednom da osveži metapodatke i ponovi pokušaj unutar originalnog roka. Checkpoint 2 obično nema promenu mape, pa takav odgovor ukazuje na grešku ili namerno promenjen ulaz na odbrani.
8. Pretvoriti interni rezultat u zajednički javni omotač, uz očuvanje stvarne particije i epohe.

```mermaid
flowchart TB
    V["Proveri javnu metodu, ID, rok, ključ i vrednost"] --> H["Izračunaj SHA-256 particiju"]
    H --> M["Zabeleži jedan nepromenljivi pogled na potvrđenu mapu"]
    M --> D{"Da li je ovaj ulazni čvor imenovana primarna replika?"}
    D -->|"da (yes)"| L["Pozovi lokalni handler primarne replike"]
    D -->|"ne (no)"| F["Prosledi tačno jednom uz particiju, epohu, reviziju, odredište, rok i routeHop=1"]
    L --> R["Primarna replika nezavisno proverava hash, ulogu, epohu, reviziju, odredište i skok"]
    F --> R
    R -->|"validno"| P["Izvrši operaciju primarne replike"]
    P --> O["Vrati jedan zajednički javni rezultat"]
    R -->|"NOT_PRIMARY / STALE_EPOCH / REVISION_MISMATCH"| B{"Osvežavanje već iskorišćeno?"}
    B -->|"ne, rok još traje"| M
    B -->|"da (yes)"| E["Vrati grešku rutiranja u ograničenom vremenu"]
    R -->|"hop > 1 ili pogrešno odredište"| X["Odbij; primalac nikada ne prosleđuje ponovo"]
    classDef request fill:#dbeafe,stroke:#2563eb,color:#0f172a;
    classDef durable fill:#ccfbf1,stroke:#0f766e,color:#0f172a;
    classDef authority fill:#fef3c7,stroke:#d97706,color:#0f172a;
    classDef failure fill:#ffe4e6,stroke:#be123c,color:#0f172a;
    class V,H,L,F,R request;
    class M,D,B authority;
    class P,O durable;
    class E,X failure;
```

*Slika 5 — Lokalni poziv i udaljeno prosleđivanje ulaze u isti logički primary handler. Primalac ponovo proverava nadležnost i nikada ne prosleđuje dalje; samo usko određeno neslaganje nadležnosti dozvoljava jedno osvežavanje unutar originalnog roka.*

### Kako čitati sliku 5

Početi od provere i pratiti romb odluke:

1. Neispravan javni ulaz odbija se pre heširanja, prosleđivanja, upisa u dnevnik ili dodele rednog broja.
2. Ulazni čvor računa particiju i preuzima jedan nepromenljivi pogled potvrđene mape. Romb pita samo da li je ovaj ulazni čvor primarna replika imenovana tim pogledom.
3. Grana `yes` poziva primary handler unutar procesa. Grana `no` šalje jedan interni zahtev sa particijom, epohom, revizijom, ciljem, preostalim rokom i brojem prosleđivanja.
4. Obe grane stižu do istog logičkog primary handler-a. I prosleđeni zahtev je nepouzdan ulaz: primalac ponovo računa heš i proverava svoju ulogu, epohu, reviziju, cilj i broj prosleđivanja pre rada sa skladištem.
5. Usko određeno neslaganje nadležnosti sme da izazove jedno osvežavanje mape na originalnom ulaznom čvoru i ponavljanje unutar originalnog roka. Sam primalac nikada ne prosleđuje već prosleđen zahtev.
6. Drugo neslaganje, iscrpljen rok, pogrešan cilj ili broj prosleđivanja veći od jedan proizvode ograničenu grešku umesto petlje usmeravanja.

**Ideja ispravnosti.** Usmeravanje je pokazivač ka ovlašćenom handler-u, a ne prenos nadležnosti od pošiljaoca. Primalac deluje samo kada njegov sopstveni potvrđeni pogled potvrđuje zahtev.

**Posledica za implementaciju.** Lokalni i udaljeni put posle dekodiranja treba da pozovu isti servis operacija. Inače testovi često otkriju da jedan put zaboravlja proveru epohe, drugačije dodeljuje identitet ili vraća drugačiji omotač greške.

**Često pogrešno tumačenje.** „Osveži jednom“ ne resetuje klijentski rok i ne ovlašćuje rekurzivno prosleđivanje. To je jedno ograničeno ponavljanje cele odluke ulaznog čvora uz noviju potpunu mapu.

### 15.2 Postupak usmeravanja

| Korak | Zašto postoji |
|---:|---|
| 1 | Neispravan javni saobraćaj ne sme da potroši redni broj particije ili bajt dnevnika. |
| 2 | Ulazni čvor i primarna replika moraju da se slažu koji zapis vlasništva važi. |
| 3 | Jedan zahtev ne može da spoji primarnu repliku iz jedne revizije i epohu iz druge. |
| 4–5 | Ponašanje lokalnog i udaljenog ulaza ostaje ekvivalentno i proverljivo. |
| 6 | Neispravan ili zastareli ruter ne može da naloži proizvoljnoj pomoćnoj replici da menja podatke. |
| 7 | Jedno ograničeno osvežavanje obrađuje legitimno zastareo keš bez stvaranja petlje prosleđivanja. |
| 8 | Klijenti vide jedan rezultat nezavisan od programskog jezika, bez obzira na ulazni čvor. |

`routeHop` sme da bude `0` na originalnom ulaznom čvoru i `1` na trenutnoj primarnoj replici. Skladišni čvor nikada ne prosleđuje prosleđeni primarni zahtev drugom skladišnom čvoru. Zahtev koji stigne sa većim brojem prosleđivanja ne uspeva sa `ROUTING_LOOP`.

### 15.3 Interni zahtev primarnoj replici

Osnovni endpoint za prosleđene mutacije je:

```http
POST /internal/v1/partitions/{partitionId}/mutations
Content-Type: application/json
```

```json
{
  "protocolVersion": 1,
  "messageId": "storage-2-000042",
  "requestId": "put-coursework-7",
  "sourceNodeId": "storage-2",
  "targetNodeId": "storage-4",
  "partitionId": 13,
  "epoch": 1,
  "metadataRevision": 1,
  "routeHop": 1,
  "remainingTimeoutMs": 4200,
  "kind": "PUT",
  "key": "alpha",
  "value": "QQ=="
}
```

Za DELETE, `kind` je `DELETE`, a `value` se izostavlja. Odgovor primarne replike vraća `COMMITTED`, ID operacije, digest, particiju/epohu, commit/applied indekse i ID-jeve replika koje su ispunile kvorum za odgovor. Ulazni čvor ne izlaže interne ID-jeve čvorova u običnom javnom uspešnom omotaču, ali ih beleži u testnom tragu.

## 16. Replikacioni dnevnik particije

### Nastavno objašnjenje: protokolske činjenice pored LSM WAL-a, a ne u njemu

CP1 WAL odgovara: „Koje lokalne zapise korisničkih podataka ovaj mehanizam mora ponovo da primeni?“ Replikacioni dnevnik odgovara: „Dokle je ova replika stigla u distribuiranom P/C/A protokolu?“ Svakoj replici particije potrebna su oba.

Tri stanja su kumulativna:

| Trajni zapis | Značenje | Već javno vidljivo? |
|---|---|---:|
| `PREPARE` | Ova tačna operacija i sadržaj sačuvani su kao namera. | Ne. |
| `COMMIT` | Odluka je nepovratna i mora da se primeni. | Ne nužno; lokalna primena možda još traje. |
| `APPLIED` | CP1 mehanizam trajno sadrži operaciju sa COMMIT odlukom. | Podobno za čitanje, uz uobičajenu proveru nadležnosti/barijeru čitanja. |

Svi zapisi mogu bezbedno da se prime ponovo sa istim identitetom i digest-om. Isti identitet sa drugačijim sadržajem predstavlja konflikt, a ne ponovljeni pokušaj. Asistent može da razreši većinu pitanja o dnevniku tražeći ID operacije, digest, trenutno stanje i najveće uzastopne prepared/committed/applied indekse.

Svaka dodeljena replika particije poseduje jedan `replication/replication.log` u koji se samo dopisuje. Checkpoint 2 ne zahteva compaction dnevnika; opterećenje za ocenjivanje ostaje unutar globalnog ograničenja skladišta.

### 16.1 Obavezne vrste trajnih zapisa

| Vrsta | Obavezni sadržaj | Značenje |
|---|---|---|
| `PREPARE` | ID operacije, digest, vrsta mutacije, ključ, bajtovi vrednosti za PUT, ID zahteva za dijagnostiku | Ova tačna mutacija kasnije može da dobije COMMIT odluku; nije javno stanje. |
| `COMMIT` | ID operacije i digest | Ova pripremljena operacija mora da se primeni; odluka se nikada ne vraća unazad. |
| `APPLIED` | ID operacije, digest i prvi lokalni redni broj mehanizma | Mutacija sa COMMIT odlukom trajno je predstavljena u lokalnom LSM mehanizmu. |

Svaki zapis je uokviren, ograničen, verzionisan i zaštićen kontrolnim zbirom. Dnevnik počinje prepoznatljivom magic oznakom, verzijom formata, digest-om konfiguracije, ID-jem čvora, ID-jem particije i epohom nastanka. Timovi definišu tačne bajtove u `FORMAT.md` i gde je prikladno ponovo koriste proverene pomoćne funkcije iz Checkpoint 1 za potpuni upis, force, nepotpun završetak, kontrolne zbirove i inspekciju.

Obavezna pravila:

- konstruisati potpun okvir u memoriji;
- dopisati sve bajtove uz obradu delimičnih upisa;
- uraditi force dnevnika pre prijavljivanja stanja koje taj zapis predstavlja;
- nikada ne prepisivati ispravan prethodni okvir na mestu;
- pri pokretanju odseći samo strogo nepotpun završni okvir;
- prijaviti neuspeh particije za potpun zapis sa pogrešnim kontrolnim zbirom, neispravnu dužinu/zaglavlje, konfliktni duplikat, prazninu u rednim brojevima ili nemoguć prelaz stanja;
- oporavak nikada ne dopisuje duplirani `PREPARE`, `COMMIT` ili `APPLIED` samo zato što je ponovo primenio dnevnik.

### 16.2 Oporavljeno stanje

Ponovna primena dnevnika gradi uređenu tabelu operacija koja sadrži najmanje:

- ID operacije i digest;
- sadržaj mutacije za svaku pripremljenu operaciju;
- stanje `PREPARED`, `COMMITTED` ili `APPLIED`;
- prvi lokalni redni broj mehanizma kada je primenjena;
- najveće uzastopne prepared, committed i applied indekse;
- naredni očekivani redni broj primarne replike, za primarnu repliku.

Uz jednu mutaciju u toku po particiji, committed i applied stanja čine uzastopne prefikse. Praznina je izričito oštećenje/protokolski neuspeh, a ne razlog da se zapisi sortiraju i nagađa.

## 17. `PREPARE` handler pomoćne replike

### Nastavno objašnjenje: sačuvati nameru bez promene baze

Na `PREPARE`, pomoćna replika proverava da je pošiljalac potvrđena primarna replika, da su epoha i particija ispravne i da se njen nezavisno ponovo izračunati digest podudara. Zatim dopisuje i radi force jednog prepare zapisa. **Ne** poziva lokalni LSM mehanizam, pa `GET` i `SCAN` i dalje moraju da vraćaju staro stanje sa COMMIT odlukom.

Tačan duplikat daje idempotentan odgovor bez drugog zapisa. Praznina u rednim brojevima, pogrešna epoha, pogrešna primarna replika ili konfliktan digest odbijaju se bez lokalnog „popravljanja“ zahteva.

Primarna replika šalje:

```http
POST /internal/v1/partitions/{partitionId}/replication/prepare
Content-Type: application/json
```

sa zajedničkim poljima omotača i sledećim dodatkom:

```json
{
  "operationId": {
    "partitionId": 13,
    "epoch": 1,
    "partitionSequence": 42
  },
  "operationDigest": "<64 lowercase hex characters>",
  "kind": "PUT",
  "key": "alpha",
  "value": "QQ=="
}
```

### 17.1 Obavezni redosled pripreme

1. Proveriti verziju protokola, identitete izvora/cilja, ID-jeve zahteva/poruke, putanju particije, trenutnu reviziju metapodataka, članstvo replike i da je izvor potvrđena primarna replika za zadatu epohu.
2. Ponovo izračunati particiju ključa i digest kanonske mutacije.
3. Pod mutex-om replikacije particije uporediti ID operacije sa oporavljenim stanjem.
4. Za naredni očekivani redni broj dopisati i uraditi force jednog potpunog `PREPARE` zapisa.
5. Objaviti pripremljeno stanje u memoriji.
6. Vratiti `PREPARED` tek posle force-a; uključiti ID operacije, digest, ID čvora, pomeraj kraja dnevnika i prepared/commit/applied indekse.

### 17.2 Pravila duplikata i odbijanja

| Primljeno stanje | Obavezni odgovor | Efekat na skladište |
|---|---|---|
| Tačna već pripremljena/committed/applied operacija i digest | `ALREADY_PREPARED`, `ALREADY_COMMITTED` ili `ALREADY_APPLIED` | Bez novog okvira ili rednog broja. |
| Isti ID operacije, drugačiji digest/sadržaj | `409 OPERATION_CONFLICT` | Bez promene skladišta; particija ulazi u stanje protokolskog neuspeha. |
| Redni broj iznad narednog očekivanog | `409 SEQUENCE_GAP` | Nema. |
| Niži redni broj nepoznat posle pregleda zadržane istorije | `409 UNKNOWN_OLD_OPERATION` | Nema; ne izmišljati uspeh. |
| Zastarela epoha | `409 STALE_EPOCH` | Nema. |
| Buduća epoha nepoznata potvrđenim metapodacima | `409 FUTURE_EPOCH` | Nema. |
| Izvor nije potvrđena primarna replika | `409 NOT_PRIMARY` | Nema. |
| Primalac nije replika | `409 NOT_REPLICA` | Nema. |

Handler ne poziva lokalni LSM mehanizam. Pripremljeni podaci vidljivi su samo kroz status/inspekciju replikacije, nikada kroz javna čitanja.

## 18. `COMMIT` i lokalna primena na replici

### Nastavno objašnjenje: prvo odlučiti, zatim primeniti, pa zabeležiti dokaz

Pomoćna replika zahteva odgovarajuću trajnu pripremu. Radi force za `COMMIT` pre pozivanja CP1 mehanizma, jer iza vidljive vrednosti mora da stoji nepovratna protokolska odluka. Kada CP1 mehanizam trajno primeni operaciju, pomoćna replika radi force za `APPLIED`. Pad između te dve poslednje radnje bezbedan je za ponavljanje jer zapis mehanizma nosi isti identitet operacije.

Ključna razlika za asistenta jeste da odgovor koji kaže samo „committed“ ne dokazuje člana kvoruma primene. Primarna replika računa pomoćnu repliku za javni uspeh tek kada je odgovarajući napredak primene trajan.

Primarna replika šalje:

```http
POST /internal/v1/partitions/{partitionId}/replication/commit
Content-Type: application/json
```

Zahtev sadrži zajednički omotač, ID operacije i digest operacije. Ne mora ponovo da šalje bajtove vrednosti jer je tačan pripremljeni sadržaj trajan.

### 18.1 Obavezni redosled COMMIT odluke i primene

1. Proveriti identitet, članstvo, epohu, ID operacije i digest kao za `PREPARE`.
2. Zahtevati tačnu trajnu pripremu. Nedostajuća priprema vraća `409 MISSING_PREPARE` i ne menja stanje.
3. Ako COMMIT odluka nije već doneta, dopisati i uraditi force jednog `COMMIT` zapisa.
4. Označiti operaciju u memoriji kao committed. Posle toga nikada ne sme da se poništi.
5. Ako još nije primenjena, pozvati `applyCommitted` sa trajnim pripremljenim sadržajem i sačekati force/primenu WAL-a lokalnog mehanizma.
6. Dopisati i uraditi force jednog `APPLIED` zapisa koji sadrži prvi lokalni redni broj mehanizma.
7. Pomeriti uzastopne commit/applied indekse i vratiti `COMMITTED`.

Normalni uspešan COMMIT odgovor šalje se tek posle koraka 6. Ako duplikat zatekne operaciju COMMITTED, ali ne APPLIED, handler nastavlja ili čeka iste idempotentne korake 5–6; odgovor o napretku `ALREADY_COMMITTED` nije dokaz za kvorum primene upisa. Kada je primena dokazana, vraća `ALREADY_APPLIED` bez novog dopisivanja u WAL mehanizma. Primarna replika računa čvor samo na osnovu odgovarajućeg `appliedIndex`, nikada samo na osnovu reči „committed“.

### 18.2 Zašto `COMMIT` prethodi primeni u mehanizmu

Ako proces kasnije padne posle force-a COMMIT odluke, a pre lokalne primene, dnevnik dokazuje da oporavak mora da završi operaciju. Kada bi redosled bio obrnut, novovidljiva lokalna vrednost mogla bi da postoji bez trajne protokolske odluke.

Oznaka `APPLIED` sledi posle force-a mehanizma. Identitet operacije sačuvan u zapisu mehanizma čini usku granicu između force-a mehanizma i oznake idempotentnom.

## 19. Protokol mutacije na primarnoj replici

### Nastavno objašnjenje: ceo upis u zdravom sistemu u jednom pasusu

Trenutna primarna replika serijalizuje mutacije jedne particije, dodeljuje sledeći ID operacije i trajno priprema tačan sadržaj lokalno. Šalje istu pripremu obema pomoćnim replikama i čeka dok ona i jedna različita pomoćna replika ne formiraju kvorum pripreme. Zatim radi force svoje lokalne COMMIT odluke — nepovratne odluke — primenjuje kroz svoj CP1 mehanizam, beleži lokalni `APPLIED`, šalje COMMIT obema pomoćnim replikama i čeka da najmanje jedna različita pomoćna replika takođe trajno primeni operaciju. Tek tada sme da vrati javni uspeh. Treća zdrava replika sustiže u pozadini koristeći isti ID operacije.

Rečenica za tablu:

> `P quorum` čini nameravanu mutaciju oporavljivom; `C` čini odluku nepovratnom; `A quorum` dozvoljava javni uspeh.

Ako dođe do otkaza, koristiti odeljak 19.3 umesto intuicije. Naročito, Checkpoint 2 ne nagađa sudbinu nerazrešene pripremljene operacije posle restarta; Checkpoint 3 donosi tu logiku usaglašavanja.

Slika 2 u uvodu P0.7 daje vizuelni pregled puta zdravog sistema. Numerisani redosled ispod predstavlja normativni ugovor implementacije i ocenjivanja.

### 19.1 Obavezni redosled

Za jedan prihvaćen PUT ili DELETE trenutna primarna replika:

1. preuzima mesto za mutaciju particije i proverava ulogu/epohu prema jednom nepromenljivom pogledu potvrđenih metapodataka;
2. zahteva `commitIndex == appliedIndex` i odsustvo nerazrešene prethodne operacije;
3. dodeljuje sledeći pozitivan redni broj particije i kanonski ID operacije;
4. računa digest kanonske mutacije;
5. dopisuje i radi force lokalnog `PREPARE`;
6. šalje `PREPARE` konkurentno obema pomoćnim replikama;
7. čeka dok ne postoji kvorum pripreme — lokalna primarna i najmanje jedna **različita dodeljena** pomoćna replika sa istim ID-jem operacije/digest-om;
8. dopisuje i radi force lokalnog `COMMIT`, čime uspostavlja trajnu odluku;
9. idempotentno primenjuje mutaciju sa COMMIT odlukom na svoj lokalni mehanizam;
10. dopisuje i radi force lokalnog `APPLIED`;
11. šalje `COMMIT` obema pomoćnim replikama, uz prethodno ponovno slanje nedostajuće pripreme ako je potrebna sporoj zdravoj pomoćnoj replici;
12. čeka dok najmanje jedna **različita dodeljena** pomoćna replika ne prijavi trajno završenu primenu istog ID-ja operacije/digest-a, tako da primarna i ta pomoćna replika čine kvorum za odgovor; duplirani odgovori jednog čvora nikada se ne računaju kao druga replika;
13. objavljuje commit/applied napredak, oslobađa mesto za mutaciju particije i vraća javni uspeh ako originalni rok još dozvoljava odgovor;
14. nastavlja ograničenu pozadinsku isporuku trećoj zdravoj replici dok sve tri ne prijave operaciju sa COMMIT odlukom i primenom.

### 19.2 Postupak protokola

| Korak | Bezbednosna svrha |
|---:|---|
| 1–3 | Samo ovlašćena primarna replika dodeljuje jednu nedvosmislenu narednu operaciju. |
| 4–5 | Lokalna trajna priprema fiksira tačan sadržaj pre nego što se od bilo kog drugog čvora zatraži njegovo čuvanje. |
| 6–7 | Najmanje dve replike mogu da oporave nameravanu mutaciju pre COMMIT odluke. |
| 8 | COMMIT sa force-om je nepovratna logička odluka i tačka linearizacije javne mutacije. |
| 9–10 | Običan izvor čitanja primarne replike i dnevnik slažu se da je COMMIT primenjen. |
| 11–12 | Najmanje jedna pomoćna replika ima i protokolsku odluku i trajnu LSM kopiju pre uspeha. |
| 13 | Kasnije čitanje sa primarne replike ne može da zaostaje za vraćenim uspehom. |
| 14 | Faktor replikacije ostaje tri na zdravom putu iako je kvorum za odgovor dva. |

### 19.3 Otkaz pre ili posle trajne COMMIT odluke

| Poslednja dokazana granica | Dozvoljen klijentski uspeh? | Obavezno neposredno pravilo |
|---|---:|---|
| Pre force-a lokalne pripreme | Ne | Mutacija sme biti odsutna; prethodno stanje particije ostaje ispravno. |
| Samo lokalna priprema, bez kvoruma pripreme | Ne | Zaustaviti nove mutacije particije i izložiti nerazrešeno stanje; ne doneti COMMIT odluku nagađanjem. |
| Kvorum pripreme, pre force-a lokalnog COMMIT-a | Ne | Prema pravilima Checkpoint 2, COMMIT odluka nije doneta; razrešenje je odloženo, ne nagađa se. |
| Posle force-a lokalnog COMMIT-a | Još ne, do kvoruma primene | Operacija ima COMMIT odluku i mora da nastavi ka primeni čak i ako klijent prekine vezu. |
| Primarna primenila, nijedna pomoćna nije primenila | Ne | Javni ishod može biti nepoznat; ne slabiti kvorum. |
| Primarna i jedna pomoćna primenile | Da | Uspeh je dozvoljen; usaglašavanje treće replike se nastavlja. |

Checkpoint 3 definiše razrešenje pri restartu/failover-u za prvih pet neizvesnih distribuiranih granica. Checkpoint 2 ih proverava akcijom `PAUSE` i statusom gde je to bezbedno, umesto da tvrdi da podržava nepodržani oporavak.

## 20. Konkurentnost particije i redosled brava

### 20.1 Obavezni model konkurentnosti

- Najviše jedna mutacija u prvom planu može biti u toku po particiji.
- Različite particije smeju konkurentno da izvršavaju mutacije.
- Čitanje sa primarne replike čeka dok svaka operacija sa COMMIT odlukom zaključno sa `commitIndex` ne bude lokalno primenjena; inače sme da koristi brave za čitanje/snapshot iz Checkpoint 1.
- Čitanje pozvano dok je mutacija samo pripremljena sme da vrati starije stanje sa COMMIT odlukom ili da čeka; ne sme da vrati pripremljenu vrednost.
- Usmeravanje preuzima nepromenljivi pogled metapodataka i ne drži bravu metapodataka tokom mrežnog I/O-a.
- Usaglašavanje spore treće replike ne zadržava mesto za mutaciju particije u prvom planu pošto su kvorum uspeha i stanje odgovora završeni.

### 20.2 Preporučeni redosled brava

1. referenca nepromenljivog pogleda metapodataka (bez zadržane blokirajuće brave);
2. mutex mutacije/replikacije particije;
3. upisivač replikacionog dnevnika particije;
4. zaštitna brava mutacije lokalnog mehanizma iz Checkpoint 1;
5. objavljivanje snapshot-a statusa.

Nijedna nit ne drži globalnu bravu čvora dok čeka odgovor replike. Kašnjenje particije 13 ne sme da spreči završetak u particiji 4.

## 21. Odgovor klijentu i neizvesnost

Javni uspešan omotač zadržava oblik iz dokumenta 01, odeljak 18, i prijavljuje stvarnu particiju/epohu. Interni tragovi dodatno beleže ID operacije, digest, ID-jeve replika kvoruma, reviziju metapodataka i commit/applied indekse.

Istek roka ili izgubljen odgovor nikada ne dokazuju odsustvo operacije:

- ako COMMIT nije prošao force, ona može ostati samo pripremljena;
- ako je COMMIT prošao force, operacija logički ima COMMIT odluku iako klijent to nije saznao;
- ako se kvorum primene završio posle roka, oporavak/ponovljeni pokušaj kasnije može da uoči vrednost sa COMMIT odlukom.

Pre lokalnog COMMIT-a originalni rok sme da zaustavi dalje napredovanje u prvom planu i ostavi izričito pripremljeno stanje za kasnije razrešenje. Posle lokalnog COMMIT-a taj rok kontroliše samo da li pozivalac još sme da dobije odgovor; ne otkazuje niti poništava operaciju sa COMMIT odlukom. Interna primena/usaglašavanje nastavljaju se kroz dokumentovane ograničene servisne pokušaje dok zdrave replike ne završe ili particija ne uđe u izričito stanje neuspeha/potrebnog oporavka.

ID klijentskog zahteva ostaje ID traga. Checkpoint 2 ne obećava semantiku izvršavanja tačno jednom za potpuno nov javni ponovljeni pokušaj sa istim ID-jem zahteva. Interna ponavljanja već dodeljenog ID-ja operacije potpuno su idempotentna.

## 22. Usaglašavanje zdrave treće replike i uredan restart

Posle završetka kvoruma za odgovor, radnik za usaglašavanje na primarnoj replici ponavlja isti ID operacije prema svakoj zdravoj pomoćnoj replici koja zaostaje:

1. pregledati ili upitati stanje pomoćne replike za tu operaciju;
2. ponovo poslati tačan `PREPARE` ako nedostaje;
3. ponovo poslati `COMMIT` posle trajne pripreme;
4. stati kada se prijavi `APPLIED` sa odgovarajućim digest-om;
5. beležiti ograničeno ponavljanje/povećavanje razmaka i napredak kroz status.

Nikada ne dodeljuje novi redni broj particije za usaglašavanje. Konfliktan digest izaziva izričit neuspeh particije.

Isporuka svakoj pomoćnoj replici prati redne brojeve. Oslobađanje mesta u prvom planu ne dozvoljava da redni broj `n+1` preskoči nedostajući `n` na zaostaloj pomoćnoj replici: primarna replika/radnik za usaglašavanje prvo dovodi taj čvor kroz PREPARE i COMMIT za `n`, ili ga isključuje iz trenutnog kvoruma za odgovor dok ponavlja u pozadini. Novi rad u prvom planu i dalje može da se završi na primarnoj i drugoj ažurnoj pomoćnoj replici; poruke usaglašavanja za jedan čvor ostaju uređene po rednom broju particije.

Testovi urednog restarta za Checkpoint 2 prvo čekaju da sve zdrave replike prijave `appliedIndex == commitIndex`. Posle potpunog zaustavljanja i restarta klastera, svaka replika oporavlja isti logički model sa COMMIT odlukama i uzastopni napredak. Restart sa namerno zaostalom replikom/replikom koja ima samo pripremu pripada Checkpoint 3 i mora da se prijavi kao stanje koje zahteva usaglašavanje, umesto prećutne promocije ili nagađanja da je završeno.

---

# Deo IV — distribuirana čitanja i skeniranje

## 23. Tačkasta čitanja sa primarne replike

### Nastavno objašnjenje: nadležnost i napredak primene

Ulazni čvor usmerava `GET` trenutnoj primarnoj replici. Pre čitanja svog lokalnog CP1 mehanizma ta primarna replika dokazuje da je primenila svaku operaciju koju prijavljuje kao committed za particiju. Preuzima jednake commit/applied indekse zajedno sa stabilnim pogledom mehanizma i vraća i vrednost i dokaze nadležnosti/napretka.

Pomoćna replika ne sme direktno da odgovori samo zato što trenutno deluje ažurno. Checkpoint 2 definiše jedan put nadležnosti za jaka čitanja, što čini zaključivanje i testove izričitim.

Javni `GET` koji primi bilo koji skladišni čvor koristi algoritam usmeravanja iz odeljka 15. Trenutna primarna replika izvršava lokalno čitanje particije.

### 23.1 Interni endpoint tačkastog čitanja

```http
GET /internal/v1/partitions/{partitionId}/kv/{key}?epoch={epoch}&metadataRevision={revision}
```

Zajednička interna zaglavlja/omotač prenose ID poruke, ID zahteva, izvor, cilj, broj prosleđivanja i preostali rok.

### 23.2 Obavezni redosled čitanja sa primarne replike

1. Proveriti identitet cilja, ulogu, heš particije, epohu i reviziju metapodataka.
2. Na barijeri čitanja particije zahtevati `appliedIndex == commitIndex`; u suprotnom čekati unutar roka ili vratiti `PARTITION_NOT_APPLIED`. Preuzeti upravo taj par indeksa.
3. Izvršiti običan `GET` iz Checkpoint 1 nad pogledom lokalnog mehanizma vezanim za tu barijeru pre nego što kasnija primena mutacije može da obesmisli prijavljeno opažanje. Važeća je kratko zadržana brava čitanja ili zadržani snapshot mehanizma.
4. Vratiti tačnu vrednost/odsustvo uz ID particije, epohu, reviziju metapodataka, commit indeks, applied indeks i redni broj opažanja lokalnog mehanizma.
5. Ulazni čvor pretvara rezultat u zajednički javni omotač.

Javni zahtev koji stigne direktno pomoćnoj replici i dalje prati ulazni put. Pomoćna replika ne preskače usmeravanje i ne odgovara iz svog lokalnog mehanizma samo zato što je njena kopija trenutno jednaka.

### 23.3 Vremenski sled konzistentnosti čitanja

- Čitanje završeno pre trajne COMMIT odluke mutacije sme da vrati staru vrednost.
- Čitanje konkurentno sa pripremljenim radom sme da vrati staru vrednost ili da čeka.
- Čitanje koje opaža mutaciju sa COMMIT odlukom vraća je čak i ako je javni odgovor mutacije izgubljen.
- Čitanje pozvano posle uspešnog odgovora mutacije vraća tu mutaciju ili kasniju mutaciju sa COMMIT odlukom.

Ovi ishodi proveravaju se pomoću događaja poziva/završetka operacija i imenovanih protokolskih pauza, nikada nagađanjem prema vremenu na satu.

## 24. Lokalno skeniranje particije

Ulazni čvor traži uređen lokalni podrezultat od trenutne primarne replike svake particije pomoću:

```http
POST /internal/v1/partitions/{partitionId}/scan
Content-Type: application/json
```

```json
{
  "protocolVersion": 1,
  "messageId": "storage-2-scan-0007",
  "requestId": "scan-coursework-7",
  "sourceNodeId": "storage-2",
  "targetNodeId": "storage-4",
  "partitionId": 13,
  "epoch": 1,
  "metadataRevision": 1,
  "routeHop": 1,
  "remainingTimeoutMs": 4200,
  "start": "alpha",
  "end": "omega",
  "limit": 100
}
```

### 24.1 Obavezno ponašanje podskeniranja

1. Proveriti primarnu ulogu, dodelu, epohu, granice i limit.
2. Na barijeri čitanja particije sačekati `appliedIndex == commitIndex` i preuzeti upravo taj par indeksa.
3. Pre oslobađanja te barijere za kasniju primenu mutacije, preuzeti jedan običan snapshot mehanizma iz Checkpoint 1 čiji životni vek ostaje važeći prema lokalnim pravilima čitanja.
4. Skenirati `[start,end)` i vratiti najviše zadati `limit` živih stavki u strogom redosledu ključeva.
5. Interno proveriti da se svaki emitovani ključ hešira u ovu particiju; neslaganje je `PARTITION_DATA_MISMATCH`, a ne rezultat za prosleđivanje.
6. Vratiti particiju/epohu/reviziju, preuzete commit/applied indekse, tačan broj, `complete=true`, stavke i deterministički digest rezultata.

Ovde `complete=true` znači „ovaj ograničeni odgovor podskeniranja konstruisan je i prenet kao jedan potpun logički rezultat“, a ne „ne postoji dodatni ključ posle vraćenog limita“. Tokeni paginacije/iscrpljenosti su van API-ja; koordinatoru je potrebno samo prvih `limit` ključeva svake particije unutar opsega da izvede globalnih prvih `limit`.

Digest rezultata je SHA-256 nad kanonskim kodiranjem definisanim ovom kontrolnom tačkom: ID particije, epoha, granice, preuzeti commit indeks i svaki dekodirani par ključ/vrednost. Štiti testne tragove i proveru transporta; HTTPS/bezbednost od zlonamernih čvorova ostaju van obima.

Ulazni čvor ne sme da traži od svake particije samo deo globalnog limita. Svaki podzahtev nosi ceo javni limit.

### 24.2 Kanonski digest rezultata podskeniranja

Da bi „proveriti digest“ moglo da se implementira u svakom jeziku, tačan ulaz je:

```text
formatVersion:u8 = 0x01
partitionId:u32-big-endian
epoch:u64-big-endian-positive
metadataRevision:u64-big-endian-positive
capturedCommitIndex:u64-big-endian-nonnegative
capturedAppliedIndex:u64-big-endian-nonnegative
startLength:u32-big-endian
startBytes:ASCII[startLength]
endLength:u32-big-endian
endBytes:ASCII[endLength]
requestedLimit:u32-big-endian-positive
complete:u8 = 0x01
itemCount:u32-big-endian
repeated itemCount times in returned order:
    keyLength:u32-big-endian
    keyBytes:ASCII[keyLength]
    valueLength:u32-big-endian
    valueBytes[valueLength]
```

Odgovor nosi heksadecimalni zapis od 64 znaka malim slovima za SHA-256. JSON/Base64 tekst, ID-jevi poruke/zahteva, ID-jevi čvorova, vremenske oznake i redosled dolazaka izvan ovog pojedinačnog podrezultata nisu ulaz za digest. Primarna replika preuzima snapshot lokalnog mehanizma na particionoj barijeri gde važi `capturedAppliedIndex == capturedCommitIndex`; kasnija mutacija sme da nastavi tek kada taj snapshot ima stabilan životni vek prema pravilima čitanja iz Checkpoint 1.

## 25. Distribuirano scatter–gather skeniranje

### Nastavno objašnjenje: potpuno slanje podzahteva pre globalnog spajanja

Ključ pripada samo jednoj particiji, ali proizvoljan opseg može da sadrži ključeve iz svih 16. Ulazni čvor zato preuzima jednu potpunu mapu, šalje jedno logičko podskeniranje svakoj primarnoj replici particije i čeka svih 16. Proverava svaki uređeni odgovor — uključujući pripadnost particiji i digest — pre spajanja 16 iteratora i globalne primene javnog limita.

Asistent treba da naglasi dva manje očigledna pravila:

1. svaka particija dobija ceo javni limit, jer jedna particija može da sadrži sve globalno najranije ključeve;
2. uspeh je sve ili ništa — 15 važećih podrezultata i dovoljan broj stavki i dalje nisu potpuno distribuirano skeniranje.

Rezultat je važeći snapshot po particiji, a ne jedan atomski globalni snapshot.

Slika 4 u uvodu P0.13 prikazuje potpuno slanje podzahteva, kapiju provere, spajanje, globalni limit i strukturu neuspeha cele operacije. Koraci ispod definišu normativno ponašanje.

### 25.1 Obavezni algoritam

1. Proveriti javni ID zahteva, rok, granice i limit.
2. Preuzeti jednu potpunu potvrđenu mapu metapodataka.
3. Napraviti tačno jedno logičko podskeniranje za svaku particiju `0..15`, adresirano njenoj trenutnoj primarnoj replici i sa epohom te particije.
4. Slati podskeniranja konkurentno. Zahtevi za više particija na istoj primarnoj replici smeju da se prenesu odvojeno ili u dokumentovanoj grupi, ali status i testovi i dalje opažaju 16 logičkih rezultata.
5. Čekati da svaki logički podrezultat uspe unutar originalnog roka.
6. Proveriti omotač svakog odgovora, očekivanu particiju/primarnu repliku/epohu/reviziju, `complete=true`, digest, granice, broj, strogi redosled, jedinstvene lokalne ključeve, Base64 vrednosti i da se svaki ključ hešira nazad u prijavljenu particiju.
7. Izvršiti k-struko spajanje 16 uređenih iteratora koristeći redosled dekodiranih ASCII ključeva.
8. Ako se isti ključ pojavi u više odgovora particija, prijaviti neuspeh `DUPLICATE_PARTITION_KEY`; nikada ne izabrati jedan proizvoljno.
9. Emitovati prvih `limit` globalno uređenih stavki i vratiti `observedPartitions` sa svih 16 parova particija/epoha u numeričkom redosledu.

### 25.2 Zašto se spajanje vrši posle provere

Vraćanje prvih nekoliko stavki pre dolaska zakasnelog odgovora particije može prećutno da izostavi leksikografski raniji ključ. Isto tako, prihvatanje 15 važećih odgovora zato što je globalni limit već popunjen krši ugovor potpunog skeniranja. Sve obavezne particije proveravaju se pre javnog uspeha.

### 25.3 Ponašanje pri otkazu

Celo javno skeniranje ne uspeva i nema niz `items` kada bilo koje obavezno logičko podskeniranje:

- prekorači rok ili ne može da uspostavi vezu;
- prijavi pogrešnu primarnu repliku/zastarelu epohu, a jedno ograničeno potpuno ponavljanje ne može da se završi;
- ima neispravno formiran ili nepodržan omotač;
- koristi pogrešnu particiju, epohu, reviziju metapodataka ili cilj;
- nije označeno kao potpuno;
- sadrži ključ van granica, neuređen, dupliran, oštećen ili sa pogrešnim heširanjem;
- prijavi neuspeh lokalnog mehanizma/skladišta.

Greška identifikuje ID-jeve neuspešnih particija i stabilnu kategoriju bez uključivanja delimičnih korisničkih stavki.

### 25.4 Semantika konkurentnih mutacija

Svaki rezultat particije odgovara jednom važećem lokalnom snapshot-u. Različite particije mogu da preuzmu stanje pre ili posle konkurentnih COMMIT odluka, pa objedinjena lista ne mora da je postojala u jednom globalnom trenutku.

Međutim, unutar jedne particije podskeniranje ne sme da meša suprotne strane svog preuzetog snapshot-a. U celom rezultatu svaka stavka i dalje mora da poštuje granice, pripadnost prema hešu, sortiranje, jedinstvenost, filtriranje tombstone zapisa i globalni limit.

### 25.5 Ciljna složenost

Za javni limit `L`, ulazni čvor drži najviše `16 × L` vraćenih kandidata i jednu tekuću stavku po iteratoru. Spajanje koristi prioritetni red i košta `O(C log 16)` za `C ≤ 16L` pregledanih kandidata. Ne sme da materijalizuje celu bazu, upituje svaki vraćeni ključ zasebnim GET-om ili sortira spojene neograničene sadržaje particija.

---

# Deo V — kontrola, vidljivost stanja i izazivanje otkaza

## 26. Interni/admin API i ugovor grešaka

Svi interni endpoint-i koriste verzionisani omotač, rok zahteva i transportna pravila iz dokumenta 01, odeljci 17 i 19, uz stabilne identitete čvorova, UTF-8 JSON i port `8081`. Admin/test endpoint-i ostaju na `8082`.

### 26.1 Pregled endpoint-a za Checkpoint 2

| Metod i putanja | Pozivalac → primalac | Svrha |
|---|---|---|
| `POST /internal/v1/metadata/bootstrap` | `dbctl`/čvor metapodataka → lider metapodataka | Idempotentno potvrditi početnu mapu |
| `GET /internal/v1/metadata/map?consistency=linearizable` | skladište/admin → grupa metapodataka | Pribaviti merodavnu potpunu mapu |
| `POST /internal/v1/partitions/{p}/mutations` | ulazni čvor → primarna replika | Izvršiti jedan usmereni javni PUT/DELETE |
| `GET /internal/v1/partitions/{p}/kv/{key}` | ulazni čvor → primarna replika | Izvršiti jedan usmereni javni GET |
| `POST /internal/v1/partitions/{p}/scan` | ulazni čvor → primarna replika | Vratiti jedno uređeno lokalno podskeniranje particije |
| `POST /internal/v1/partitions/{p}/replication/prepare` | primarna → pomoćna replika | Trajno pripremiti jednu tačnu operaciju |
| `POST /internal/v1/partitions/{p}/replication/commit` | primarna → pomoćna replika | Doneti COMMIT odluku i trajno primeniti pripremljenu operaciju |
| `GET /internal/v1/partitions/{p}/replication/progress` | primarna replika/test → replika | Pročitati stanje operacije/napretka za usaglašavanje |
| `GET /admin/v1/replication/status` | test/operater → skladište | Posmatrati stanja replikacije svih lokalnih particija |
| `GET /admin/v1/replication/status/{p}` | test/operater → skladište | Detaljno posmatrati jednu lokalnu particiju |
| `POST /admin/v1/storage/flush?partitionId={p}` | test/operater → dodeljena skladišna replika | Pokrenuti nasleđeni CP1 flush na tačno jednom lokalnom mehanizmu particije |
| `POST /admin/v1/storage/compact?partitionId={p}` | test/operater → dodeljena skladišna replika | Pokrenuti nasleđeni CP1 compaction na tačno jednom lokalnom mehanizmu particije |

Timovi smeju da dodaju endpoint-e, ali ne smeju da preimenuju ili oslabe ove putanje koje se ocenjuju.

U klasterskom režimu particioni parametar lokalnog održavanja je obavezan i čvor primalac mora da poseduje tu repliku; održavanje se nikada ne usmerava ka primarnoj replici. Odgovor sadrži čvor, particiju, epohu, lokalni ciljni redni broj i nasleđeni CP1 rezultat. Nedodeljena particija vraća `NOT_REPLICA` i ne menja fajlove. Standalone režim zadržava originalni endpoint bez parametra i ponašanje svoje sintetičke particije `0`.

### 26.2 Obavezni kodovi distribuiranih grešaka

| HTTP | Kod | Značenje |
|---:|---|---|
| `307` | `NOT_METADATA_LEADER` | Interni pozivalac metapodataka sme jednom da prati identifikovanog lidera unutar svog originalnog roka |
| `400` | `INVALID_REQUEST`, `INVALID_PARTITION`, `INVALID_OPERATION_ID`, `INVALID_DIGEST`, `INVALID_PROTOCOL_MESSAGE` | Neispravno formiran zahtev; bez promene stanja |
| `409` | `NOT_PRIMARY`, `NOT_REPLICA`, `STALE_EPOCH`, `FUTURE_EPOCH`, `METADATA_REVISION_MISMATCH`, `SEQUENCE_GAP`, `UNKNOWN_OLD_OPERATION`, `MISSING_PREPARE`, `OPERATION_CONFLICT`, `ROUTING_LOOP`, `CLUSTER_CONFIG_MISMATCH` | Ispravno parsiran zahtev sukobljava se sa nadležnošću ili oporavljenim stanjem protokola |
| `500` | `REPLICATION_STORAGE_IO`, `REPLICATION_CORRUPT`, `PARTITION_DATA_MISMATCH`, `UNASSIGNED_PARTITION_DATA`, `DUPLICATE_PARTITION_KEY`, `INTERNAL_ERROR` | Lokalni neuspeh invarijante/skladišta |
| `503` | `NODE_NOT_READY`, `METADATA_UNAVAILABLE`, `PARTITION_NOT_READY`, `PARTITION_NOT_APPLIED`, `PARTITION_RECOVERY_REQUIRED`, `NO_QUORUM`, `REPLICA_RECOVERING`, `PARTITION_UNAVAILABLE` | Obavezni servis/stanje trenutno nisu upotrebljivi |
| `504` | `DEADLINE_EXCEEDED` | Originalni relativni rok zahteva je istekao |

Odgovori grešaka sadrže zajednička polja i poznate particiju, epohu, reviziju metapodataka, ID operacije i ID čvora primaoca. Nikada ne sadrže bajtove korisničke vrednosti ili delimičnu listu skeniranja.

Ova tabela proširuje, a ne zamenjuje tabelu javnih grešaka iz dokumenta 01, odeljak 18.7. Ulazni čvor sme da sačuva jedan od ovih kodova kada važi na javnom interfejsu; konkretnija interna greška skladišta/replikacije preslikava se na odgovarajuću javnu kategoriju iz dokumenta 01 (`STORAGE_IO`, `NO_QUORUM`, `REPLICA_RECOVERING` ili `PARTITION_UNAVAILABLE`), dok interni kod ostaje u tragu.

## 27. Obavezni status i brojači

Zajednički `GET /admin/v1/status` zadržava polja iz dokumenta 01, odeljak 20.2, i dodaje sažet pregled particija. Detaljni replikacioni endpoint vraća nizove uređene po ID-ju particije i ID-ju čvora replike.

### 27.1 Primer statusa replikacije skladišta

```json
{
  "protocolVersion": 1,
  "nodeId": "storage-4",
  "lifecycle": "READY",
  "clusterId": "dlsm-course",
  "metadataRevision": 1,
  "configurationDigest": "<lowercase SHA-256 hex>",
  "partitions": [
    {
      "partitionId": 13,
      "role": "PRIMARY",
      "epoch": 1,
      "replicaIds": ["storage-4", "storage-5", "storage-1"],
      "state": "PRIMARY_READY",
      "nextPartitionSequence": 43,
      "preparedIndex": 42,
      "commitIndex": 42,
      "appliedIndex": 42,
      "inFlightOperationId": null,
      "localEngine": {
        "lastAcceptedSequence": 117,
        "lastDurableSequence": 117
      },
      "peerProgress": [
        {"nodeId":"storage-1","preparedIndex":42,"commitIndex":42,"appliedIndex":42},
        {"nodeId":"storage-5","preparedIndex":42,"commitIndex":42,"appliedIndex":42}
      ],
      "lastProtocolError": null
    }
  ],
  "stats": {
    "metadataMapRefreshes": 1,
    "routesLocal": 8,
    "routesForwarded": 15,
    "routingRefreshRetries": 0,
    "replicationPrepareSent": 20,
    "replicationPrepareReceived": 18,
    "replicationCommitSent": 20,
    "replicationCommitReceived": 18,
    "replicationDuplicateMessages": 2,
    "replicationQuorumCompletions": 10,
    "replicationOperationsApplied": 10,
    "replicationConvergenceRetries": 1,
    "distributedScansStarted": 3,
    "partitionSubscansSent": 48,
    "partitionSubscansReceived": 12,
    "distributedScansSucceeded": 3,
    "distributedScansFailed": 0
  }
}
```

Unosi pomoćnih replika koriste ulogu/stanje `BACKUP`/`BACKUP_READY`, prijavljuju `nextPartitionSequence=null` i izostavljaju `peerProgress`. Nerazrešena priprema prijavljuje svoj tačan ID operacije i stanje umesto uvećavanja commit indeksa.

### 27.2 Granice uvećavanja brojača

| Brojač | Granica uvećavanja |
|---|---|
| `metadataMapRefreshes` | Posle zamene keširanog pogleda jednom proverenom potpunom mapom |
| `routesLocal` / `routesForwarded` | Kada proverena javna operacija izabere lokalnu primarnu repliku / pošalje prvi udaljeni pokušaj primarnoj replici |
| `replicationPrepareSent/Received` | Po stvarnom PREPARE RPC pokušaju koji izlazi/ulazi u transportni adapter |
| `replicationCommitSent/Received` | Po stvarnom COMMIT RPC pokušaju koji izlazi/ulazi u adapter |
| `replicationDuplicateMessages` | Posle prepoznavanja tačno dupliranog stanja operacije, bez okvira/primene |
| `replicationQuorumCompletions` | Jednom kada mutacija u prvom planu prvi put ispuni kvorum primene za odgovor |
| `replicationOperationsApplied` | Jednom po prvoj trajnoj lokalnoj primeni na ovom čvoru |
| `replicationConvergenceRetries` | Po pozadinskom ponovljenom pokušaju posle stanja odgovora u prvom planu |
| `distributedScansStarted` | Jednom posle javne provere i preuzimanja potpune mape |
| `partitionSubscansSent/Received` | Po logičkom zahtevu/rezultatu particije, čak i ako se koristi grupni transport |
| skeniranje uspelo/neuspelo | Tačno jednom pri konačnoj klasifikaciji javnog skeniranja |

`POST /admin/v1/replication/stats/reset` uspostavlja jednu atomsku epohu resetovanja brojača, ali ne resetuje reviziju metapodataka, epohe, redne brojeve particija, stanje dnevnika, aktiviranja failpoint-a ili lokalne mehanizme.

## 28. Strukturirani logovi i offline inspekcija

### 28.1 Obavezni strukturirani dokazi

Distribuirani log događaji dodaju, gde je primenljivo:

- reviziju metapodataka i ID lidera;
- ID particije, epohu i redni broj particije;
- kanonski ID operacije i digest, nikada celu vrednost;
- ID poruke, izvor, cilj, tip poruke i broj pokušaja;
- prepare/commit/applied prelaz;
- ID-jeve članova kvoruma pri prvom završetku;
- broj prosleđivanja i izabranu primarnu repliku;
- ID distribuiranog skeniranja i broj logičkih rezultata particija;
- stabilnu kategoriju greške.

Vremenske oznake ostaju samo dijagnostičke. Testovi proveravaju status, protokolske odgovore, inspector-e i stanje fajlova, a ne tačan slobodni tekst logova.

### 28.2 Obavezne komande za inspekciju

Checkpoint 2 dodaje:

```bash
./dbctl inspect metadata
./dbctl inspect routing <key>
./dbctl inspect replication --node <storage-id> --partition <0..15>
```

`inspect metadata` ispisuje potvrđeni ID klastera, reviziju, digest, opažanje lidera i svih 16 unosa po redosledu particija. Ne čita izmišljenu zamensku mapu jednog skladišnog čvora.

`inspect routing alpha` ispisuje prefiks digest-a, neoznačeni ceo broj, ID particije i potvrđeni unos replika/primarne replike/epohe bez slanja mutacije.

`inspect replication` radi dok je ciljni skladišni proces zaustavljen ili kroz dokumentovani snapshot samo za čitanje. Proverava ceo dnevnik i ispisuje okvire fizičkim redosledom sa pomerajima, vrstama, ID-jevima operacija, digest-ima, dužinama ključa/vrednosti sadržaja (podrazumevano bez bajtova vrednosti) i oporavljenim indeksima. Klasifikuje `VALID`, `TORN_TAIL`, `CORRUPT` i `UNRESOLVED_PREPARE` bez prećutne popravke fajla.

Obični inspector-i manifesta/WAL-a/SSTable iz Checkpoint 1 prihvataju dodatni izbor čvora/particije u klasterskom režimu, a u standalone režimu i dalje se ponašaju tačno kao ranije.

## 29. Deterministički failpoint-i za Checkpoint 2

### Nastavno objašnjenje: učiniti granice protokola vidljivim

Distribuirani testovi moraju da znaju da li je replika bila pre ili posle pripreme, COMMIT odluke, lokalne primene u mehanizmu ili force-a oznake primene. Ovi failpoint-i pauziraju, ruše ili izazivaju grešku tačno na imenovanim granicama, tako da trag može da opravda očekivani rezultat. Asistent treba da traži od studenata da predvide P/C/A stanja na sve tri replike pre oslobađanja hook-a ili izazivanja pada.

Katalog ispod je referentna tabela, a ne gradivo za pamćenje. Scenario treba da aktivira imenovani hook sa filterima, sačeka dokaz da je dostignut i proveri dokumentovani odgovor, stanje dnevnika, stanje mehanizma i brojače. Fiksno čekanje praćeno ubijanjem kontejnera ne može da uspostavi iste dokaze.

Važe zajednički failpoint API i bootstrap mehanizam. Svaki obavezni naziv podržava `PAUSE` i `CRASH`; `RETURN_ERROR` je obavezan za kontrolne granice usmeravanja/skeniranja, a `IO_ERROR` za pozive skladištenja dnevnika navedene ispod. Standardni scenariji za Checkpoint 2 prvenstveno koriste `PAUSE`; Checkpoint 3 ponovo koristi granice pada.

### 29.1 Obavezni katalog

#### Metapodaci i usmeravanje

- `metadata.after-bootstrap-commit.before-response`
- `routing.after-map-snapshot.before-forward`

#### Skladištenje replikacionog dnevnika

- `replication.journal.before-record-append`
- `replication.journal.after-record-append.before-sync`
- `replication.journal.after-sync.before-state-publish`

Sva tri prihvataju filtere za ID čvora, ID particije, vrstu zapisa, ID operacije, ID zahteva i broj aktiviranja.

#### Protokol mutacije na primarnoj replici

- `replication.primary.after-prepare-force.before-send`
- `replication.primary.after-prepare-quorum.before-commit`
- `replication.primary.after-commit-force.before-local-apply`
- `replication.primary.after-local-apply.before-applied-marker`
- `replication.primary.after-applied-marker.before-commit-send`
- `replication.primary.after-response-quorum.before-client-response`

#### Protokol pomoćne replike

- `replication.replica.after-prepare-force.before-response`
- `replication.replica.after-commit-force.before-local-apply`
- `replication.replica.after-local-apply.before-applied-marker`
- `replication.replica.after-applied-marker.before-response`

#### Usaglašavanje i distribuirano skeniranje

- `replication.convergence.before-retry`
- `scan.distributed.after-subresponses.before-merge`

Hook iz Checkpoint 1 `scan.after-snapshot.before-merge` ostaje obavezan unutar mehanizma svake particije.

### 29.2 Mapiranja za `IO_ERROR`

| Hook | Neuspešan poziv | Obavezni neposredni efekat |
|---|---|---|
| `replication.journal.before-record-append` | Prvo dopisivanje odgovarajućeg PREPARE/COMMIT/APPLIED okvira | Ne dopisati novi okvir, ne vratiti uspeh za taj protokolski prelaz i označiti put upisa particije kao neuspešan/sa potrebnim oporavkom. |
| `replication.journal.after-record-append.before-sync` | Force fajla dnevnika | Ne objaviti odgovarajuće stanje protokola, ne vratiti uspeh i zaustaviti kasnija dopisivanja iza neizvesnog završetka do restarta/usaglašavanja. |

Na `after-sync.before-state-publish`, force je dokazano uspešan; pad ili pauza proveravaju rekonstrukciju iz trajnog okvira. Ubacivanje `IO_ERROR` tu nema smisla jer je poziv skladišta već uspeo.

### 29.3 Mapiranja za `RETURN_ERROR`

| Hook | Obavezni neposredni efekat |
|---|---|
| `routing.after-map-snapshot.before-forward` | Vratiti konfigurisani `INTERNAL_ERROR` kroz omotač iz dokumenta 01, ne poslati interni zahtev, ne dodeliti redni broj particije i sačuvati originalni rok/ID zahteva. |
| `scan.distributed.after-subresponses.before-merge` | Odbaciti preuzete kandidate, vratiti `INTERNAL_ERROR` bez polja `items`, jednom uvećati brojač neuspelih skeniranja i ne emitovati delimičan javni odgovor. |

Ovo su deterministički putevi grešaka namenjeni samo testiranju. Produkcioni kod ne sme da ih bira bez aktiviranog failpoint-a, a akcija greške ne menja trajno stanje.

### 29.4 Tabela uzročne svrhe

| Failpoint | Šta njegovo dostizanje dokazuje | Glavno pitanje za Checkpoint 2 |
|---|---|---|
| Početni metapodaci potvrđeni | Raft je primenio tačnu mapu, ali pozivalac možda nema odgovor | Da li je identično bootstrap ponavljanje idempotentno? |
| Mapa za usmeravanje preuzeta | Ulazni čvor ima jedan nepromenljivi pogled nadležnosti | Da li prosleđeni rad koristi odgovarajuću primarnu repliku/epohu/reviziju? |
| Zapis dnevnika dopisan pre sync-a | Potpun okvir stigao je do fajl API-ja, ali trajnost nije dokazana | Da li se stanje protokola zadržava do force-a? |
| Sync dnevnika pre objavljivanja stanja | Trajan okvir postoji, ali stanje u memoriji nije promenjeno | Da li pauza/oporavak mogu da izvedu stanje iz diska, a ne iz vremena poziva? |
| Force pripreme na primarnoj replici pre slanja | Tačna mutacija trajna je samo na primarnoj replici | Da li je i dalje nevidljiva i bez COMMIT odluke? |
| Kvorum pripreme pre COMMIT-a | Postoje dve trajne pripreme, ali nema COMMIT odluke | Da li je commit indeks nepromenjen, a javna vrednost još neizložena? |
| Force COMMIT-a pre primene | COMMIT odluka je nepovratna, ali lokalni LSM zaostaje | Da li primarna replika uskraćuje uspeh/spremnost do primene? |
| Lokalna primena pre APPLIED oznake | Force LSM WAL-a je završen, ali oznaka dnevnika zaostaje | Da li je duplirana primena idempotentna? |
| Kvorum za odgovor pre klijentskog odgovora | Dve replike su trajno primenile operaciju; klijent još ne zna za uspeh | Da li bi izgubljen odgovor bio klasifikovan kao nepoznat ishod, umesto poništavanja? |
| Priprema pomoćne replike pre odgovora | Trajno stanje pomoćne replike postoji, ali primarna nema njenu potvrdu | Da li ponovljeni pokušaj vraća istu pripremu bez drugog okvira? |
| COMMIT pomoćne replike pre primene | Pomoćna replika mora da primeni operaciju, ali njena LSM kopija zaostaje | Da li je pripremljeni sadržaj zadržan i primena ispravno uređena? |
| Usaglašavanje pre ponavljanja | Kvorum u prvom planu je završen, a jedna zdrava replika zaostaje | Da li druga particija/klijent mogu da napreduju dok se usaglašavanje nastavlja? |
| Svi pododgovori skeniranja pre spajanja | Preuzeto je šesnaest važećih logičkih rezultata | Da li globalni redosled/limit određuje k-struko spajanje, a ne redosled dolaska? |

## 30. Deterministička mrežna pravila

### Nastavno objašnjenje: kontrolisati jedno svojstvo poruke u datom trenutku

Mrežna pravila omogućavaju testovima da odlože, odbace, dupliraju ili odbiju određeni tip i smer interne poruke. Simuliraju ponašanje vidljivo protokolu; nije potrebna stvarna mreža sa više mašina. Korisno pitanje nije „da li je mreža pokvarena?“, već „koji tačan pokušaj isporuke je sprečen ili ponovljen i koji dokazi kvoruma ostaju?“

Checkpoint 2 koristi ova pravila za proveru zdravog protokola uz ograničeno kašnjenje i nedostajuće replike. Opšti oporavak od podele mreže i promena nadležnosti ostaju posao za Checkpoint 3.

Checkpoint 2 koristi transportni adapter iz dokumenta 01, odeljak 22, sa sledećim tipovima poruka:

- `METADATA_LOOKUP`;
- `ROUTED_MUTATION`;
- `ROUTED_GET`;
- `PARTITION_SCAN`;
- `REPLICATION_PREPARE`;
- `REPLICATION_COMMIT`;
- `REPLICATION_PROGRESS`.

Obavezni testovi smeju da koriste `DELAY_REQUEST`, `DELAY_RESPONSE`, `DUPLICATE_REQUEST` i jedan `DROP_RESPONSE` praćen idempotentnim ponavljanjem. Ne zahtevaju dugotrajne podele mreže ili manipulaciju transportom Raft metapodataka u ovoj kontrolnoj tački.

Pravila se poklapaju prema izvoru, cilju, ID-ju particije, epohi, ID-ju operacije, tipu poruke, ID-ju zahteva, broju pogodaka i smeru gde je primenljivo. Adapter beleži determinističko dostignuto stanje. Test čeka taj dokaz umesto da spava i nada se da je paket u prenosu.

### 30.1 Obavezna radna stanja particije

| Stanje | Značenje | Javna nadležnost |
|---|---|---|
| `RECOVERING` | Unakrsna provera dnevnika/mehanizma/mape nije završena | Nema |
| `PRIMARY_READY` | Ovaj čvor je potvrđena primarna replika; indeksi su uzastopni i nema nerazrešenog rada | Sme da izvršava usmerene operacije |
| `BACKUP_READY` | Ovaj čvor je potvrđena pomoćna replika i može da prihvati replikaciju | Deluje samo kao ulazni čvor za javni saobraćaj |
| `MUTATING` | Jedna mutacija na primarnoj replici u prvom planu poseduje mesto particije | Čitanja poštuju barijeru iz odeljka 20 |
| `CONVERGING` | Kvorum za odgovor je završen; zdrava treća replika zaostaje | Primarna replika ostaje dostupna; napredak je vidljiv |
| `RECOVERY_REQUIRED` | Nerazrešeno/neizvesno stanje protokola zahteva logiku iz Checkpoint 3 | Bez nove mutacije ili merodavnog čitanja |
| `FAILED` | Oštećenje, konflikt identiteta ili fatalna greška skladišta | Nema |

Za spremnost klastera u Checkpoint 2, svaka dodeljena particija na svakom skladišnom čvoru mora biti spremna kao primarna ili pomoćna replika, ili u zdravom prelaznom stanju `MUTATING`/`CONVERGING`. Čvor sa dodeljenom particijom koja se oporavlja, zahteva oporavak ili je neuspešna prijavljuje nespremnost ili degradiranost i ne sme to da sakrije iza drugih zdravih particija.

---

# Deo VI — provera, predaja i ocenjivanje

## 31. Filozofija testiranja

Checkpoint 2 se ne prihvata zato što pet kontejnera odgovara na jedan `PUT`. Test distribuiranog skladišta mora da dokaže **ko je imao nadležnost**, **koja tačna operacija je replicirana**, **koji trajni prelaz je svaka replika dostigla** i **zašto je klijent smeo ili nije smeo da dobije uspeh**.

Standardni skup namerno je deo zadatka, a ne zaseban dokument. Studenti treba da implementiraju odgovarajući scenario uz svaki korak protokola. Ako tim ne može da izrazi očekivani rezultat preciznim oracle-om, verovatno još ne razume mehanizam koji implementira.

### 31.1 Osam delova testa za Checkpoint 2

| Polje | Šta test mora da zabeleži | Zašto je važno |
|---|---|---|
| Svrha/invarijante | Numerisane distribuirane invarijante koje se ispituju i jedno srodno svojstvo koje slučaj ne dokazuje. | Pozivanje endpoint-a nije dokaz svojstva koje endpoint treba da očuva. |
| Postavka | Identitet klastera/volumena, potvrđenu reviziju metapodataka, uloge particija, početni logički model, relevantne indekse, epohu resetovanja i aktivirana pravila. | Isti paketi mogu biti ispravni u jednoj epohi, a nedozvoljeni u drugoj. |
| Postupak/otkaz | Operacije uzročnim redosledom i tačan failpoint, transportno pravilo ili offline izmenu bajta. | Tempiranje spavanjem ne može da identifikuje granicu protokola. |
| Obavezni oracle | Javni rezultat, interni trag, logičko stanje, stanje dnevnika/mehanizma, ulogu/status i priraštaje brojača. | Sam završni `GET` može da sakrije dupliranu primenu, pogrešno vlasništvo ili nedozvoljen prerani odgovor. |
| Dozvoljeni ishodi | Konačan skup samo tamo gde ugovor namerno dopušta nedeterminizam. | „Distribuirani sistemi su nedeterministički“ nije dozvola za prihvatanje proizvoljnog stanja. |
| Zabranjeni ishodi | Opažanja koja obaraju slučaj čak i kada završni korisnički podaci slučajno izgledaju ispravno. | Prikrivene protokolske greške često prežive uspešno završno čitanje. |
| Varijacije nastavnog osoblja | Ulaze koji smeju da se promene bez promene svojstva. | Testovi moraju da implementiraju scenario, a ne da prepoznaju jednu postavku. |
| Pitanja za odbranu | Uzročna pitanja na koja može da se odgovori iz proizvedenog traga. | Ocenjivani rad uključuje razumevanje tima, a ne samo generisani kod. |

### 31.2 Zajednička pravila svih 30 scenarija

Ova pravila su normativna i nisu dodatni ID-jevi scenarija.

- Osim ako slučaj kaže drugačije, napraviti svež izolovan Compose projekat i pet praznih skladišnih volumena uz tri prazna volumena metapodataka. Uspostaviti tačnu mapu revizije `1` i čekati spremnost klastera uz ograničen rok.
- Jedan scenario nikada ne nasleđuje dnevnike, mehanizme, istoriju brojača, failpoint-e ili transportna pravila od drugog. Parametrizovani destruktivni podslučajevi dobijaju odvojene volumene ili identične snapshot-e napravljene dok su svi procesi zaustavljeni.
- Koristiti determinističke ID-jeve zahteva, pravila poruka i skeniranja, kao i vrednosti izvedene iz ID-ja scenarija, seed-a i indeksa operacije koji počinje nulom. Ponovljeni pokušaj čuva javni ID zahteva i ID operacije gde protokol to zahteva, ali koristi svež ID poruke.
- Beležiti poziv, završetak, HTTP/omotač greške, istek roka, gubitak veze, dokaze dostizanja/oslobađanja failpoint-a, pokušaj poruke i relevantni ID operacije. Vremenske oznake sa sata pomažu ljudima, ali nikada ne određuju ispravnost.
- `eventually` znači ograničeno periodično proveravanje dokumentovanog stanja, indeksa, brojača ili failpoint uslova. Nikada ne znači fiksno spavanje izabrano zato što obično radi na jednom laptopu.
- Resetovati brojače neposredno pre merenog intervala i proveravati priraštaje od vraćene epohe resetovanja. Ne proveravati zbirove zagađene početnim uspostavljanjem, proverama spremnosti ili prethodnom fazom.
- Osim ako slučaj izričito proverava prosleđivanje, isključiti automatsko klijentsko ponavljanje. Testni okvir ne sme da pretvori izgubljeni odgovor u neobjašnjen drugi javni zahtev.
- Javne provere uključuju omotač iz dokumenta 01, tačne bajtove ili tačan `NOT_FOUND`, ID particije, epohu, ID zahteva i ponašanje roka. Interne provere uključuju izvor, cilj, reviziju, broj prosleđivanja, ID operacije i digest.
- Logičko stanje proverava se tačnim tačkastim čitanjima i tačnim uređenim skeniranjima prema nezavisnom modelu. Fizičko stanje proverava se kroz status i inspector-e, a ne samo poklapanjem slobodnog teksta loga.
- `PREPARE` bez `COMMIT` je nevidljiv. Nijedno javno čitanje ili skeniranje ne sme da otkrije njegovu vrednost i on ne ažurira model.
- Mutacija u prvom planu sme da vrati uspeh tek kada primarna i najmanje jedna pomoćna replika prijave trajnu lokalnu primenu iste operacije sa COMMIT odlukom. Test beleži ID-jeve dva ili tri člana kvoruma.
- Scenario urednog restarta prvo čeka sva zdrava usaglašavanja trećih replika, proverava jednake commit/applied indekse, obavlja dokumentovano uredno gašenje, pa pokreće sveže procese nad istim volumenima. Oporavak nerazrešene mutacije posle pada pripada Checkpoint 3, osim ako je slučaj samo pregleda.
- Namerne offline izmene dnevnika vrše se samo dok je ciljni čvor zaustavljen. Zabeležiti čvor, particiju, fajl, pomeraj, stare/nove bajtove i dužinu.
- Posle svakog slučaja osloboditi/obrisati failpoint-e i pravila, prikupiti izveštaj, zaustaviti izolovani projekat i ukloniti samo njegove volumene. Čišćenje je vremenski ograničeno i izvršava se čak i posle neuspele provere.
- Izveštaj o neuspehu sadrži ID scenarija, seed, digest konfiguracije, reviziju mape, trag operacija/poruka, digest modela, relevantne indekse, epohu/priraštaje brojača i putanje artefakata inspector-a.
- Produkcioni i testni kod ne smeju da granaju ponašanje na osnovu ID-ja scenarija, posebnog ključa, seed-a ili postavke nastavnog osoblja. Osoblje sme da pregleda postojanje takvih grana na odbrani.

### 31.3 Nezavisni distribuirani referentni model

Minimalni sekvencijalni oracle je niz od 16 uređenih mapa. Test računa particiju sopstvenom jednostavnom SHA-256 implementacijom i primenjuje uspešnu javnu mutaciju na tačno jednu mapu. Nikada ne poziva produkcioni kod usmeravanja, digest-a, stanja replikacije, LSM spajanja ili spajanja skeniranja.

Za svaku particiju testni okvir čuva i mali protokolski model:

```text
epoch
nextPartitionSequence
prepared: operationId -> canonical mutation
commitIndex
appliedIndexByReplica[storageId]
```

Model se menja samo na osnovu opaženih, opravdanih događaja:

| Opažanje | Tretman u modelu |
|---|---|
| Javni uspeh | Primeniti tačnu mutaciju; najmanje dve navedene replike već moraju imati `appliedIndex >= operation sequence`. |
| Izričito odbijanje validacije/nadležnosti pre PREPARE-a | Ostaviti podatke i protokolski model nepromenjenim. |
| Ponovljen tačan PREPARE ili COMMIT | Ostaviti logički model nepromenjenim; očekivati idempotentan rezultat duplikata. |
| Pauza sa samo pripremom | Zabeležiti samo pripremljeno stanje protokola; logički podaci ostaju nepromenjeni. |
| Nema javnog odgovora pošto je COMMIT mogao da počne | Zabeležiti `UNKNOWN_TO_CLIENT`; ne nagađati odsustvo. Checkpoint 2 slučajevi ili završavaju istu zdravu operaciju kroz interno opažanje/ponavljanje ili staju pre nego što zatraže od klastera da je oporavi. |

Obično uspešno skeniranje poredi se sa jednostavnim globalnim spajanjem 16 mapa modela, uz naknadni uslov opsega i globalni limit. Ne koristiti produkciono k-struko spajanje kao oracle.

### 31.4 Jedan razrađen test: pripremljeno nije committed

Razmotriti `CP2-REP-004` za `PUT(alpha,A)` kada `alpha` pripada particiji 13:

1. Aktivirati `replication.primary.after-prepare-quorum.before-commit` sa `PAUSE` za njegov ID zahteva.
2. Pokrenuti javni PUT kroz ulazni čvor koji nije primarni i sačekati dokaz dostizanja. Sada postoje dva trajna PREPARE zapisa, ali nijedan trajan COMMIT.
3. Pročitati `alpha` kroz drugi ulazni čvor i skenirati njegov opseg. Oba moraju da opaze staru vrednost/odsustvo ako završe pre oslobađanja; rešenje zasnovano na barijeri sme umesto toga da ih ostavi na čekanju. Status i inspector lokalnog mehanizma moraju da pokažu da `A` još nije vidljivo.
4. Pregledati primarnu i pomoćnu repliku koja je potvrdila pripremu: prepared indeks/stanje sadrže isti ID operacije i digest; oba commit/applied indeksa ostaju ispod njega.
5. Osloboditi hook, dozvoliti operaciji da donese COMMIT odluku i vrati uspeh, pa zahtevati `A` sa svakog ulaznog čvora i eventualnu primenu na sve tri replike.

Ovo dokazuje D4 i uzročno mesto COMMIT odluke. Ne dokazuje ponašanje iz Checkpoint 3 ako se primarna replika ubije dok priprema ostaje nerazrešena.

## 32. Obavezni standardni skup testova

**Kako koristiti testove za učenje.** Pre pokretanja scenarija odvoji početno stanje, tačan događaj na kome se izvršavanje zaustavlja i ono što je svaka strana do tada saznala. Zatim predvidi javni odgovor, vidljivost podatka i trag u trajnom skladištu. Kod replikacije posebno razlikuj pripremljenu nameru, trajni commit, trajni apply i potvrdu koju je druga strana zaista primila. Posle pokretanja uporedi predviđanje sa konkretnim dokazima.

**Kako su objašnjenja organizovana.** Svaki test ima četiri prateće celine kao u CP1: šta se uči, kako čitati dokaze, primer obrazloženja na odbrani i granicu dokaza. Dodata su i pitanja „Predvidi pre pokretanja“ i „Promeni jedan uslov“, sa vidljivim odgovorima. Pokušaj prvo da izvedeš sopstveni odgovor. Primeri, male tabele i vremenski sledovi objašnjavaju postojeće pravilo; ne zamenjuju obaveznu pripremu, korake, podslučajeve ili minimalni obim kampanje. Ne uvode dodatne acceptance ID-jeve ni poene.

**Priprema za odbranu.** Obrazloženje poveži sa sopstvenom implementacijom: pokaži relevantni handler ili prelaz stanja, događaj iz trace-a i zapis/status koji potvrđuje tvrdnju. Zatim objasni šta bi promena jednog uslova dozvolila ili zabranila. Navedeni odgovori su primeri argumentacije, a ne tekst za recitovanje. Precizan oracle i dozvoljeni/zabranjeni ishodi ostaju u postojećoj specifikaciji ispod pratećeg objašnjenja svakog testa.

### Nastavno objašnjenje: šta šest grupa testova pokušava da dokaže

Specifikaciju pojedinačnog scenarija koristiti kao tačan oracle. Ova tabela je brz vodič za izbor odgovarajuće grupe kada student prijavi problem.

| Grupa testova | Pitanje jednostavnim jezikom | Dokazi koje asistent treba da traži |
|---|---|---|
| `CP2-META-*` | Da li je Raft mašina stanja uspostavila i vratila jednu tačnu, potvrđenu mapu nadležnosti? | Rezultat bootstrap-a, revizija/digest, čitanje koje je potvrdio lider, potpuna mapa sa 16 particija i rezultat ponovnog pokretanja. |
| `CP2-RTE-*` | Da li svaki ulazni čvor izračunava istog vlasnika i stiže do imenovane primarne replike bez petlji ili zastarele nadležnosti? | Nezavisni hash vektor, zabeležena revizija/epoha mape, trag prosleđivanja, broj skokova i tačan odgovor pri odbijanju. |
| `CP2-REP-*` | Da li je jedna mutacija prošla kroz usklađena trajna stanja P/C/A i sačekala kvorum primenjenih kopija pre uspešnog odgovora? | ID/digest operacije, stanje dnevnika/engine-a po replici, ID-jevi članova kvoruma, rezultat za klijenta i vrednost pročitana nakon operacije. |
| `CP2-SCN-*` | Da li je ulazni čvor prikupio, proverio i globalno spojio snapshot-e svih 16 particija? | Šesnaest logičkih odgovora, provere digest-a/vlasništva, uređeni referentni rezultat spajanja, globalni limit i dokaz neuspeha cele operacije. |
| `CP2-OBS-*` | Da li status, brojači, tragovi i offline inspektori opisuju istu istoriju protokola? | Epoha resetovanja i promene brojača povezane sa pomerajima u dnevniku, indeksima, identitetima operacija i događajima u tragu. |
| `CP2-MDL-*` | Da li veliki broj operacija sa zadatim seed-om, ponovnih pokušaja, kašnjenja i duplikata čuva pravila rutiranja i replikacije? | Ponovljiv seed/trag, nezavisni model sa 16 mapa, model protokola i završno poređenje posle konvergencije/ponovnog pokretanja. |

Kada pomažete na vežbama, počnite od prvog neuspešnog stabilnog ID-ja scenarija i pročitajte njegovu svrhu i zahtevani oracle. „Svi kontejneri rade“ i „konačna vrednost izgleda ispravno“ ne dokazuju ispravnu nadležnost, sastav kvoruma, obradu duplikata ili potpunost skeniranja.

Timovi implementiraju tačno **30** zasebno izlistivih acceptance scenarija za Checkpoint 2:

| Kategorija | ID-jevi | Broj |
|---|---|---:|
| Metapodaci i nadležnost zasnovana na Raft-u | `CP2-META-001`–`004` | 4 |
| Rutiranje i vlasništvo nad particijama | `CP2-RTE-001`–`006` | 6 |
| Replikacija u ispravnom klasteru | `CP2-REP-001`–`010` | 10 |
| Distribuirano skeniranje | `CP2-SCN-001`–`006` | 6 |
| Observability i inspekcija | `CP2-OBS-001`–`002` | 2 |
| Provera sa stanjem i nasumična provera | `CP2-MDL-001`–`002` | 2 |
| **Ukupno** |  | **30** |

Brojte stabilne ID-jeve scenarija, a ne šest naslova kategorija ili potprimere. Svaki ID mora biti moguće pokrenuti zasebno, na primer:

```bash
./dbctl test checkpoint-2 --case CP2-REP-004 --seed 12345
```

Ovih 30 scenarija ne zamenjuje male unit testove. Timovi treba da testiraju i svoj kanonski enkoder, SHA-256 vektore, konverziju za neoznačeni modulo, kodek dnevnika, tabelu prelaza stanja, heap za spajanje i pomoćne funkcije referentnog modela.

### 32.1 Metapodaci i nadležnost zasnovana na Raft-u — 4 testa

| ID | Scenario | Ključni dokaz |
|---|---|---|
| `CP2-META-001` | Tačan početni bootstrap i mapa | Jedna validna komanda stvara tačno zadatu nadležnost sa revizijom `1`. |
| `CP2-META-002` | Linearizabilno čitanje preko lidera i follower-a | Nijedan peer ne označava nepotvrđen lokalni pogled kao linearizabilan. |
| `CP2-META-003` | Idempotentnost bootstrap-a i odbijanje nepodudaranja | Ponovni pokušaj ne može da stvori reviziju `2`; drugačija konfiguracija klastera ne može da prepiše nadležnost. |
| `CP2-META-004` | Uredno ponovno pokretanje metadata grupe | Identitet potvrđene mape opstaje u sva tri nova procesa. |

#### `CP2-META-001` — Tačan početni bootstrap i mapa

**Šta se ovde uči.** Klasteru je potreban zajednički izvor nadležnosti: ko poseduje particiju i ko sme da bude primarna replika. Formula rasporeda omogućava da proverimo očekivanu mapu, ali potvrđena Raft mašina stanja tu mapu uspostavlja kao zajednički ugovor. Česta pogrešna pretpostavka je da je dovoljno da svaki storage čvor sam izračuna istu tabelu.

**Predvidi pre pokretanja — pa uporedi.** Ako se bootstrap pošalje peer-u koji nije lider, da li očekujemo drugu mapu? Ne: put zahteva može biti drugačiji, ali uspeh mora označavati istu celovitu mapu revizije `1`. Mapa sa samo delom particija nije privremeno prihvatljiv uspešan rezultat.

**Kako čitati dokaze.** Poveži kanonske konfiguracione bajtove, njihov nezavisno izračunat digest, rezultat bootstrap-a i linearizabilno čitanje. Zatim proveri svih 16 stavki i redosled replika. Sam broj stavki ne otkriva pogrešno članstvo, a tačan digest pogrešno izabranih bajtova ne dokazuje tačnu konfiguraciju.

**Na odbrani — primer obrazloženja.** „Prvo dokazujem identitet konfiguracije, zatim da je jedna komanda potvrdila celu mapu. Raft term opisuje izbor lidera, a metadata revizija verziju aplikativne mape; ta dva broja nemaju istu ulogu.“ U svojoj implementaciji pokaži primenu bootstrap komande i proveru potpune mape.

**Promeni jedan uslov — odgovor.** Ako se promeni redosled pokretanja metadata peer-ova, lider može biti drugi. Očekivani digest, revizija i raspored particija ostaju isti, pa test ne sme vezati ispravnost za unapred izabran broj peer-a.

**Granica dokaza.** Ovaj scenario proverava uspostavljanje početne nadležnosti. Ne dokazuje da je ijedna korisnička vrednost replicirana niti da promena članstva ili failover storage primarne replike radi.

- **Svrha/invarijante:** dokazati da metadata grupa, a ne kod storage čvorova, uspostavlja jednu potpunu nadležnost i da su ulazi za rutiranje D1/D2 tačni. Ovo ne dokazuje ponašanje pri otkazu lidera ili promeni članstva.
- **Priprema:** tri prazna metadata volumena; storage servisi još nisu spremni. Napravite kanonsku konfiguraciju predmeta i nezavisno izračunajte njen SHA-256 digest zapisan malim slovima.
- **Postupak/otkaz:** pokrenite tri metadata peer-a, pošaljite jedan `BOOTSTRAP_CLUSTER` preko peer-a koji nije lider, pa izvršite linearizabilno dohvatanje mape preko prijavljenog lidera. Ne ubrizgava se otkaz.
- **Zahtevani oracle:** bootstrap prijavljuje potvrđenu reviziju `1`, ID klastera `dlsm-course`, tačan digest i jedan identitet lidera. Dohvatanje vraća tačno 16 numerički uređenih ACTIVE stavki, epohu `1`, RF `3`, WQ `2` i svaku kombinaciju primarne/pomoćnih replika iz odeljka 8. `dbctl inspect metadata` daje saglasan rezultat. Raft mašina stanja primenila je jedan bootstrap prelaz, a ne 16 delimičnih prelaza.
- **Dozvoljeni ishodi:** ID lidera, Raft term/log index i peer koji prosleđuje zahtev mogu da se razlikuju.
- **Zabranjeni ishodi:** delimična mapa, revizija različita od `1`, promenjen redosled lista replika, nezavisno izmišljena storage mapa, digest konfiguracije dobijen serijalizacijom objekta programskog jezika ili spremnost pre potvrđivanja potpune mape.
- **Varijacije nastavnog osoblja:** metadata peer koji prima zahtev, trenutak izbora lidera, redosled pokretanja u Compose-u i lokacija kanonskog fajla; kanonski bajtovi i zadata mapa ostaju nepromenjeni.
- **Pitanja za odbranu:** Zašto revizija metapodataka nije Raft term? Zašto svih 16 stavki mora da se postavi jednim prelazom mašine stanja?

#### `CP2-META-002` — Linearizabilno čitanje preko lidera i follower-a

**Šta se ovde uči.** Linearizabilnost je garancija postupka čitanja, a ne oznaka izvedena iz slučajnog poklapanja odgovora. Follower može imati iste bajtove kao lider, ali samo čitanje njegovog lokalnog keša ne pruža zahtevanu potvrdu da se koristi merodavan pogled.

**Predvidi pre pokretanja — pa uporedi.** Tri peer-a vrate istu mapu, a trag ne pokazuje potvrdu lidera/kvoruma za dva odgovora. Da li je test dokazan? Nije: jednakost sadržaja proverava podatke odgovora, dok linearizabilni put mora imati zaseban dokaz iz podržane Raft operacije ili prosleđivanja.

**Kako čitati dokaze.** Za svaki uspešan odgovor prati početni peer, eventualno preusmeravanje, Raft mehanizam čitanja i lidera koji ga je potvrdio. Tek zatim uporedi reviziju, digest i sve stavke. Promena lidera između završenih poziva može biti dozvoljena; mešanje revizija unutar jednog odgovora nije.

| Opažanje | Šta podržava | Šta samo po sebi ne dokazuje |
|---|---|---|
| Isti digest i iste stavke | Sadržaji posmatranih odgovora su jednaki. | Da je lokalni keš follower-a linearizabilan izvor. |
| Zabeležena podržana Raft provera/prosleđivanje | Čitanje je prošlo put koji obezbeđuje traženu garanciju. | Da su sva polja odgovora pravilno sastavljena. |
| Jedan potpun pogled uz oba dokaza | Zahtevanu proveru sadržaja i načina njegovog dobijanja u ovom scenariju. | Ispravnost svih budućih rasporeda i otkaza. |

**Na odbrani — primer obrazloženja.** „Isti podaci nisu dovoljan dokaz o trenutku i nadležnosti čitanja. Pokazujem koju operaciju Raft biblioteke koristim i kako njen rezultat vezujem za jedan potpun odgovor.“ Pronađi taj poziv i odgovarajući događaj u svom tragu.

**Promeni jedan uslov — odgovor.** Ako prvo kontaktiramo follower, uspeh može stići posle propisanog prosleđivanja ili preusmeravanja. To menja put komunikacije, ali ne dozvoljava da follower sam proglasi nepotvrđen keš linearizabilnim.

**Granica dokaza.** Test proverava propisani put čitanja metapodataka i zabeležene pozive. Nije dokaz da Raft metapodaci automatski pružaju konzistentnost korisničkih GET operacija; njihova putanja proverava se zasebno.

- **Svrha/invarijante:** dokazati da metadata kvorum potvrđuje svaki uspešan `LINEARIZABLE` odgovor i da odgovor nosi jedan potpun potvrđen pogled.
- **Priprema:** ispravna metadata grupa sa završenim bootstrap-om na reviziji `1`; utvrdite trenutnog lidera pomoću statusa, a ne hardkodiranog broja peer-a.
- **Postupak/otkaz:** zatražite obaveznu linearizabilnu mapu jednom preko lidera i jednom preko svakog follower-a. Zabeležite preusmeravanja/prosleđivanja i konačno telo odgovora. Ponovite posle jednog uobičajenog Raft heartbeat intervala, koristeći dokaze spremnosti/stanja u ograničenom vremenu, umesto da samo čekanje bude oracle.
- **Zahtevani oracle:** sva uspešna tela odgovora imaju jednak ID klastera, reviziju, digest i normalizovane stavke particija jednake bajt po bajt. Follower ili završi linearizabilno čitanje/prosleđivanje koje biblioteka podržava, ili vrati zajedničko mašinski čitljivo preusmeravanje ka lideru koje harness prati jednom. Status/trag identifikuje lidera koji je potvrdio svako uspešno čitanje.
- **Dozvoljeni ishodi:** direktno prosleđivanje, ReadIndex ili druga mogućnost Raft biblioteke za linearizabilno čitanje; identitet lidera može da se promeni između završenih poziva.
- **Zabranjeni ishodi:** follower odgovara sa `LINEARIZABLE` iz nepotvrđenog lokalnog keša, `200` bez dokaza o lideru/kvorumu, pomešane revizije unutar jednog odgovora ili uspeh testa zasnovan samo na jednakim trenutnim vrednostima.
- **Varijacije nastavnog osoblja:** redosled poziva, peer kome se poziv upućuje, konkurentnost zahteva i promena lidera između poziva koja se u potpunosti završi bez mutacije u data plane-u.
- **Pitanja za odbranu:** Koja operacija biblioteke daje garanciju linearizabilnosti? Šta bi bilo nebezbedno u direktnom čitanju primenjene mape follower-a?

#### `CP2-META-003` — Idempotentnost bootstrap-a i odbijanje nepodudaranja

**Šta se ovde uči.** Izgubljen odgovor i neizvršena komanda nisu isto. Bootstrap je mogao trajno da uspostavi klaster iako pozivalac još čeka. Idempotentnost omogućava da se isti zahtev ponovi bez stvaranja nove verzije nadležnosti, dok druga konfiguracija mora biti odbijena.

**Predvidi pre pokretanja — pa uporedi.** Hook je dostignut posle bootstrap commit-a, pre odgovora. Šta vraća identičan ponovni pokušaj preko drugog peer-a? `ALREADY_BOOTSTRAPPED`, sa istom revizijom i digest-om. Drugi dolazak zahteva nije razlog za drugi prelaz aplikativne mašine stanja.

**Kako čitati dokaze.** Odvoji potvrđeno stanje grupe od sudbine prve klijentske veze. Zabeleži tačku pauze, pročitaj mapu i uporedi broj aplikativnih bootstrap prelaza pre/posle ponavljanja. Za odbijene promene pokaži da prvobitna mapa ostaje cela; ne zaključuj to samo iz HTTP greške.

**Na odbrani — primer obrazloženja.** „Idempotentnost vezujem za identitet konfiguracije i postojeće potvrđeno stanje, a ne za peer koji je primio zahtev. Ponovni pokušaj saznaje već donet ishod.“ Pokaži i razliku između nepravilnog zahteva i pravilno formirane, ali drugačije konfiguracije.

**Promeni jedan uslov — odgovor.** Ako ponovljeni zahtev ima promenjen ID klastera, više nije identičan bootstrap: pravilno formirana druga konfiguracija dobija `CLUSTER_CONFIG_MISMATCH`. Ako mu nedostaje particija, prvo pada validacija i ne predlaže se Raft komanda.

**Granica dokaza.** Ovo dokazuje idempotentnost bootstrap-a. Ne prenosi se automatski na novi javni PUT sa ponovljenim request ID-jem; CP2 zasebno garantuje idempotentnost internih identiteta operacija.

- **Svrha/invarijante:** dokazati bezbednost ponovnog pokušaja posle mogućeg gubitka odgovora i nepromenljiv identitet klastera posle bootstrap-a.
- **Priprema:** pokrenite praznu ispravnu metadata grupu, napravite tačan kanonski bootstrap zahtev i aktivirajte `metadata.after-bootstrap-commit.before-response` za njegov prvi request ID.
- **Postupak/otkaz:** pošaljite prvi bootstrap i sačekajte dokaz da je dostignuta tačka zaustavljanja. Mapa je sada potvrđena, iako prvobitni pozivalac nije dobio odgovor. Završite taj poziv ili ga ostavite na čekanju, pošaljite identičan ponovni pokušaj preko drugog peer-a, pa otpustite filtrirani hook prvobitnog poziva. Pošaljite dodatne ponovne pokušaje sa identičnim bajtovima preko svakog metadata peer-a i zabeležite reviziju, digest, broj primena na mašini stanja i izlaz inspektora. Na kraju pošaljite odvojene zahteve sa promenjenim ID-jem klastera, digest-om, nedostajućom particijom, dupliranom replikom i nevalidnim članstvom primarne replike.
- **Zahtevani oracle:** svaki identičan ponovni pokušaj prijavljuje `ALREADY_BOOTSTRAPPED`, istu reviziju/digest i nijedan dodatni prelaz mašine stanja. Drugačiji, pravilno formiran identitet vraća `409 CLUSTER_CONFIG_MISMATCH`; nepravilne mape vraćaju `400 INVALID_REQUEST` bez Raft predloga/primene. Završno linearizabilno dohvatanje i inspektor daju normalizovanu nadležnost bit po bit jednaku prvobitnoj.
- **Dozvoljeni ishodi:** pauzirani prvobitni pozivalac može dobiti uspešan odgovor ili izgubiti odgovor ako harness namerno zatvori njegovu vezu; identičan ponovni pokušaj je ipak determinističan.
- **Zabranjeni ishodi:** povećanje revizije, delimično prihvaćena promenjena mapa, greška nakon menjanja stanja ili tretiranje jednakih stavki particija sa drugačijim kanonskim digest-om kao identičnih.
- **Varijacije nastavnog osoblja:** validno polje koje se menja, peer/broj ponovnih pokušaja, aktiviranje failpoint-a i request ID.
- **Pitanja za odbranu:** Koja polja identiteta čine bootstrap idempotentnim? Zašto se nepravilan zahtev odbija pre nego što postane Raft komanda?

#### `CP2-META-004` — Uredno ponovno pokretanje metadata grupe

**Šta se ovde uči.** Potvrđena nadležnost mora preživeti zamenu svih procesa svojim novim instancama. Memorijski keš prethodnog lidera nije trajni izvor. Novi lider i veći Raft term mogu pratiti potpuno istu aplikativnu mapu.

**Predvidi pre pokretanja — pa uporedi.** Posle urednog restarta izabran je drugi lider. Da li metadata revizija mora da poraste? Ne: izbor lidera sam po sebi nije nova konfiguracija particija. Očekujemo istu reviziju `1`, digest i svih 16 stavki.

**Kako čitati dokaze.** Sačuvaj normalizovanu mapu pre gašenja i poredi je sa odgovorima novih procesa. Zadrži volumene, ali nemoj koristiti stare procesne objekte kao oracle. Rezultat ponovljenog bootstrap-a dodatno pokazuje da je stanje obnovljeno, a ne proglašeno novim praznim klasterom.

**Na odbrani — primer obrazloženja.** „Raft biblioteka obnavlja svoj log ili snapshot, a moja deterministička mašina stanja rekonstruiše istu nadležnost. Promena vođe ne menja identitet potvrđene konfiguracije.“ U fajlovima i kodu razlikuj stanje biblioteke od aplikativnog stanja.

**Promeni jedan uslov — odgovor.** Ako se prvi pokrene peer koji ranije nije bio lider, readiness i dalje čeka uspešno formiranu grupu i linearizabilno čitanje. Redosled pokretanja ne daje tom peer-u pravo da sam rekonstruiše mapu iz storage čvorova.

**Granica dokaza.** Provera koristi uredno gašenje i sačuvane volumene. Ne dokazuje ponašanje pri proizvoljnom oštećenju Raft podataka niti oporavak korisničkih mutacija.

- **Svrha/invarijante:** dokazati trajno čuvanje potvrđene nadležnosti control plane-a nezavisno od keševa storage čvorova.
- **Priprema:** ispravna metadata grupa na reviziji `1`; sačuvajte normalizovanu mapu/digest i status peer-ova. Storage čvorovi mogu biti zaustavljeni kako ne bi služili kao oracle.
- **Postupak/otkaz:** uredno zaustavite sva tri metadata procesa, sačuvajte njihove volumene, pokrenite tri nova procesa u promenjenom redosledu, sačekajte lidera i spremnost za linearizabilno čitanje, pa upitajte svaki peer i ponovite identičan bootstrap.
- **Zahtevani oracle:** sva uspešna dohvatanja reprodukuju tačnu reviziju `1`, digest i 16 stavki; postoji tačno jedan trenutni lider; ponovni pokušaj vraća `ALREADY_BOOTSTRAPPED`; nijedan peer ne prelazi na praznu mapu ili mapu rekonstruisanu formulom. Detalji Raft log-a/snapshot-a mogu da se razlikuju, ali se mašine stanja slažu.
- **Dozvoljeni ishodi:** novi lider, veći term i ponovna primena log-a ili obnavljanje iz snapshot-a prema izboru biblioteke.
- **Zabranjeni ishodi:** resetovanje/povećavanje revizije, potreba da se ponovo izvrši destruktivan bootstrap, rekonstrukcija na osnovu storage čvorova, više lidera posle ograničenog perioda stabilizacije ili promenjena normalizovana mapa.
- **Varijacije nastavnog osoblja:** redosled gašenja/pokretanja, lider pre gašenja, peer koji prima čitanje posle ponovnog pokretanja i postojanje prethodnog Raft snapshot-a.
- **Pitanja za odbranu:** Koji bajtovi pripadaju Raft biblioteci, a koje stanje je vaše deterministično aplikativno stanje? Zašto term može da se promeni dok revizija metapodataka ostaje `1`?

### 32.2 Rutiranje i vlasništvo nad particijama — 6 testova

| ID | Scenario | Ključni dokaz |
|---|---|---|
| `CP2-RTE-001` | Vektori za hash i raspoređivanje | Svaka komponenta izvodi istu particiju i čita njenu nadležnost iz metapodataka. |
| `CP2-RTE-002` | PUT preko svakog ulaznog čvora | Svaki storage ulazni čvor stiže tačno do stvarne primarne replike. |
| `CP2-RTE-003` | GET i DELETE preko čvorova koji nisu primarna replika | Sve javne operacije nad jednim ključem dele semantiku rutiranja sa ograničenim brojem skokova. |
| `CP2-RTE-004` | Nevalidni/zastareli omotači nadležnosti | Primalac odbija pogrešnu particiju, ulogu, epohu ili digest pre promene stanja. |
| `CP2-RTE-005` | Ograničeno prosleđivanje bez petlje | Jedan zahtev ima najviše jedan skok prosleđivanja između storage čvorova. |
| `CP2-RTE-006` | Dodeljeni engine-i i spremnost | Čvor ne može da prikrije lokalnu repliku particije koja nedostaje ili se ne podudara. |

#### `CP2-RTE-001` — Vektori za hash i raspoređivanje

**Šta se ovde uči.** Izbor particije i izbor nadležnog čvora dva su različita koraka. Standardizovani hash određuje particiju ključa, a potvrđena metadata mapa njene replike. Pogrešno je koristiti ugrađeni hash jezika ili iz tačne formule početnog rasporeda izvesti pravo da se preskoče metapodaci.

**Predvidi pre pokretanja — pa uporedi.** Za `alpha` ulazni čvor je `storage-2`. Gde ide zahtev? U particiju `13`, na primarnu repliku `storage-4`, prema propisanoj funkciji i potvrđenoj mapi. Promena ulaznog čvora ne menja vlasništvo.

**Kako čitati dokaze.** Poredi kanonske bajtove ključa, SHA-256, propisanu konverziju prefiksa u broj bez predznaka i modulo iz zajedničkog ugovora. Zatim proveri mapu, inspector i stvarno odredište internog GET-a. Oracle treba da računa nezavisno: pozivanje iste pogrešne produkcione funkcije sa obe strane sakrilo bi grešku.

**Na odbrani — primer obrazloženja.** „Prvi korak odgovara kojoj particiji ključ pripada; drugi ko za nju ima nadležnost. I odsutan ključ mora stići do tačne primarne replike.“ Prikaži ceo proračun za zadati ključ, uključujući tretman najvišeg bita.

**Promeni jedan uslov — odgovor.** Ako ključ zamenimo vektorom čiji propisani prefiks ima postavljen najviši bit, rezultat se i dalje računa kao broj bez predznaka. Negativan ostatak ili jezički hash nisu dozvoljene alternative.

**Granica dokaza.** Test dokazuje slaganje rutiranja za zadate i generisane vektore. Ne dokazuje replikaciju, a `NOT_FOUND` sam ne pokazuje da je odsustvo provereno kod pravog vlasnika.

- **Svrha/invarijante:** dokazati D1 i ukloniti nedoumice oko označenih bajtova/modula iz rutiranja pre uključivanja replikacije.
- **Priprema:** klaster sa završenim bootstrap-om; učitajte zadati vektor iz fajla 01, odeljak 16.2, kao i malu tabelu vektora u vlasništvu testa i najmanje 64 validna ASCII ključa generisana pomoću seed-a. Harness nezavisno izračunava pun SHA-256, neoznačeni ceo broj, particiju pomoću `mod 16` i raspored iz odeljka 8.
- **Postupak/otkaz:** pokrenite `dbctl inspect routing <key>` i pošaljite javni GET za svaki vektor, menjajući ulazni čvor. Uključite `alpha` i proverite particiju `13`, primarnu repliku `storage-4` i pomoćne replike `storage-5`,`storage-1`.
- **Zahtevani oracle:** bajtovi/prefiks digest-a u inspektoru, rezultat neoznačenog modula, particija, revizija metapodataka, primarna replika, replike i epoha odgovaraju nezavisnom oracle-u. Interni GET trag koristi istu zabeleženu nadležnost. Ključevi koji nedostaju mogu vratiti `NOT_FOUND`, ali moraju prijaviti tačnu particiju/epohu.
- **Dozvoljeni ishodi:** prikaz sme da skrati digest samo ako mašinski čitljiv artefakt sadrži sva 32 bajta; GET se može izvršiti lokalno ili biti prosleđen, zavisno od izabranog ulaznog čvora.
- **Zabranjeni ishodi:** Java `hashCode`, označeni ostatak pri deljenju, hash-ovanje dekodirane vrednosti, korišćenje formule za primarnu repliku umesto potvrđene mape ili neslaganje između inspektora, ulaznog čvora i primaoca.
- **Varijacije nastavnog osoblja:** ključevi, ulazni čvorovi, dužine ključeva, vodeći najviši bit digest-a i vektori blizu granica particija.
- **Pitanja za odbranu:** Pokažite konverziju koja izbegava greške sa označenim `BigInteger`. Zašto je formula raspoređivanja provera, a ne izvor nadležnosti tokom rada?

#### `CP2-RTE-002` — PUT preko svakog ulaznog čvora

**Šta se ovde uči.** Ulazni čvor je mesto prijema zahteva, a primarna replika mesto koje sme da odredi redosled mutacije. Jedan čvor može imati obe uloge za konkretan ključ, ali udaljeni ulazni čvor ne dobija pravo da sam dodeli redni broj samo zato što je prvi primio PUT.

**Predvidi pre pokretanja — pa uporedi.** PUT stigne na čvor koji nije replika te particije. Da li treba da dobije lokalni engine za nju? Ne: prosleđuje zahtev imenovanoj primarnoj replici, a podatke trajno čuvaju samo tri dodeljene replike.

**Kako čitati dokaze.** Poveži javni zahtev, jedan ID operacije i jedno izvršavanje primarnog handler-a. U tragu razdvoji ulazno prosleđivanje od kasnijih poruka replikacije. Završna čitanja dopuni proverom da nedodeljeni čvorovi nisu stvorili dodatno stanje particije.

**Na odbrani — primer obrazloženja.** „Lokalni i udaljeni ulaz koriste isti logički primarni handler. Zato promena mesta prijema ne menja validaciju nadležnosti, dodelu redosleda ni uslov kvoruma.“ Pokaži gde se hvata nepromenljivi pogled na mapu i gde se dodeljuje redni broj.

**Promeni jedan uslov — odgovor.** Ako sledeći zahtev pošaljemo direktno primarnoj replici, put postaje lokalni: raste `routesLocal` umesto `routesForwarded`. Obaveze PREPARE/COMMIT/APPLIED ostaju iste.

**Granica dokaza.** Provera svih ulaznih čvorova pokazuje da klijent ne mora sam da pronađe primarnu repliku. Ne pokazuje da je proizvoljan lanac prosleđivanja bezbedan; njegovu zabranu ispituje RTE-005.

- **Svrha/invarijante:** dokazati D2/D9/D10 za javne upise i ekvivalentnost lokalnog i prosleđenog pozivanja primarne replike.
- **Priprema:** nov klaster, brojači resetovani na svim storage čvorovima. Izaberite pet ključeva čije primarne replike zajedno obuhvataju svaki storage čvor; u svakoj rundi koristite po jedan ključ za svaki javni ulazni čvor.
- **Postupak/otkaz:** za svaki ulazni čvor od `storage-1` do `storage-5` pošaljite različit PUT čiji ključ nije uvek u nadležnosti tog ulaznog čvora. Sačekajte uspeh i potpunu konvergenciju ispravnog klastera pre sledeće merene provere.
- **Zahtevani oracle:** svaki zahtev ima tačno jedno izvršavanje na primarnoj replici, tačnu particiju/epohu i jedan kanonski ID operacije. Lokalni ulazni čvor uvećava `routesLocal`; udaljeni ulazni čvor uvećava `routesForwarded` i šalje jedan zahtev primarnoj replici sa `routeHop=1`. Samo primarna replika navedena u metapodacima dodeljuje redni broj particije/upisuje PREPARE u dnevnik; na kraju tačno njene tri dodeljene replike sadrže vrednost, dok dva čvora koja nisu replike nemaju engine/stanje za tu particiju. Čitanja preko svih ulaznih čvorova vraćaju tačne bajtove.
- **Dozvoljeni ishodi:** može da se razlikuje pomoćna replika koja dopuni kvorum za odgovor, kao i redosled pristizanja internih poruka.
- **Zabranjeni ishodi:** zahtev da klijent sam otkriva primarnu repliku, dva izvršavanja na primarnoj replici, pomoćna replika koja dodeljuje redni broj, storage prosleđivanje dalje od primarne replike, upis u nedodeljeni engine ili uspeh na osnovu samo jedne primenjene kopije.
- **Varijacije nastavnog osoblja:** par ulazni čvor/vlasnik, binarne vrednosti, redosled zahteva, ključevi i izbor odgovora ispravne pomoćne replike koji se odlaže.
- **Pitanja za odbranu:** Pokažite tačno mesto na kome se beleži jedan nepromenljivi pogled na mapu. Zašto lokalni ulazni čvor mora da koristi isti logički handler primarne replike kao udaljeni poziv?

#### `CP2-RTE-003` — GET i DELETE preko čvorova koji nisu primarna replika

**Šta se ovde uči.** Posedovanje kopije i nadležnost za javno čitanje nisu isto. CP2 koristi primarnu repliku za javni GET, dok DELETE ide kroz ceo protokol mutacije. Česta greška je da se brisanje svede na lokalno uklanjanje ključa na ulaznom čvoru.

**Predvidi pre pokretanja — pa uporedi.** Pomoćna replika ima tačnu trenutnu vrednost i primi javni GET. Da li sme odmah da je vrati iz svog engine-a? Ne: kao ulazni čvor prosleđuje zahtev primarnoj replici. Podudaranje kopija ne menja ugovor nadležnosti.

**Kako čitati dokaze.** U početnom GET-u pokaži odredište primarne replike. Kod DELETE-a pronađi novi identitet operacije, primenjenu oznaku brisanja i kvorum pre odgovora. Kasniji `NOT_FOUND` i odsustvo u scan-u poveži sa tom operacijom, a ne samo sa završnom prazninom u rezultatu.

**Na odbrani — primer obrazloženja.** „Rutiranje bira ko odlučuje i ko čita, a lokalni tombstone predstavlja rezultat potvrđene DELETE operacije. Prvo dokazujem put i trajnu mutaciju, zatim njenu vidljivost.“ Prati isti ključ kroz oba sloja.

**Promeni jedan uslov — odgovor.** Ako ponovimo DELETE već odsutnog ključa kao novu javnu mutaciju, i dalje nastaje nova replicirana operacija i tombstone. To nije interni duplikat prethodnog operation ID-ja.

**Granica dokaza.** Ova provera odnosi se na čitanje preko primarne replike i završene mutacije. Ne uvodi javna čitanja sa pomoćnih replika niti read quorum.

- **Svrha/invarijante:** dokazati da sve javne metode nad jednim ključem koriste istu proveru vlasništva i da se DELETE rutira kao replicirana mutacija.
- **Priprema:** izaberite po jedan ključ za svaku primarnu repliku, upišite različite binarne vrednosti pomoću PUT-a, dovedite sve replike do konvergencije i resetujte brojače rutiranja/replikacije.
- **Postupak/otkaz:** izvršite GET za svaki ključ preko dva ulazna čvora koja nisu primarna replika; obrišite svaki ključ pomoću DELETE-a preko drugog takvog ulaznog čvora; ponovite GET preko svih pet ulaznih čvorova i izvršite jedno distribuirano skeniranje koje obuhvata te ključeve.
- **Zahtevani oracle:** početni GET zahtevi vraćaju tačne bajtove sa primarne replike; svaki DELETE stvara jednu uređenu repliciranu operaciju i uspeva posle kvoruma primenjenih kopija; svi kasniji GET zahtevi vraćaju tačno `NOT_FOUND`; scan ne sadrži nijedan obrisani ključ. Broj skokova u tragu ograničen je na jedan, a brojači razlikuju prosleđena čitanja od PREPARE/COMMIT saobraćaja mutacija.
- **Dozvoljeni ishodi:** izabrani ulazni čvor može ujedno biti pomoćna replika; on ipak prosleđuje javne operacije za koje je potrebna nadležnost primarnoj replici.
- **Zabranjeni ishodi:** pomoćna replika opslužuje javni zahtev svojom lokalnom kopijom, DELETE vraća odgovor pre kvoruma, direktno brisanje na ulaznom čvoru, prazan PUT kao tombstone ili zastarela vrednost sa replike koja je konvergirala.
- **Varijacije nastavnog osoblja:** parovi ključ/ulazni čvor, ponovljeno brisanje ključa koji ne postoji, dužine vrednosti i redosled operacija.
- **Pitanja za odbranu:** Zašto to što je čvor replika ne čini taj čvor nadležnim za javna čitanja? Ispratite razliku između rutiranog DELETE-a i lokalnog tombstone-a.

#### `CP2-RTE-004` — Odbijanje nevalidnih ili zastarelih omotača nadležnosti

**Šta se ovde uči.** Interni endpoint je granica validacije: primalac sam proverava nadležnost i identitet poruke. Pouzdanost mreže ili poznat pošiljalac ne čine svako polje ispravnim. Odbijanje posle dopisivanja nije isto što i odbijanje bez efekta.

**Predvidi pre pokretanja — pa uporedi.** Digest odgovara poslatim bajtovima, ali ključ pripada drugoj particiji od one u URL-u. Da li digest opravdava prihvatanje? Ne: integritet sadržaja ne dokazuje vlasništvo. Zahtev mora pasti na odgovarajućoj proveri pre promene dnevnika i rednih brojeva.

**Kako čitati dokaze.** Za svaki potprimer prvo navedi koju proveru namerno kršiš i kakva greška je propisana. Uporedi dužine i potpise dnevnika, indekse, lokalne redne brojeve i model pre/posle. HTTP odbijanje bez tog poređenja moglo bi da sakrije već izvršenu mutaciju.

**Na odbrani — primer obrazloženja.** „Validacija je niz različitih uslova: integritet ne zamenjuje nadležnost, a ispravna epoha ne zamenjuje vlasništvo ključa. Prvi trajni upis dolazi tek posle svih relevantnih provera.“ Pokaži redosled u handler-u.

**Promeni jedan uslov — odgovor.** Ako pošiljalac jeste dodeljena replika, ali nije primarna za datu epohu, poruka time ne postaje ovlašćena. Tačan kod bira se prema endpoint-u i pravilima iz odeljka 26.2, ne prema tome da li čvor „poznajemo“.

**Granica dokaza.** Test proverava specificirane nevalidne omotače i odsustvo njihovog efekta na podatke. Ne zamenjuje opštu autentikaciju, zaštitu mreže ili CP3 protokol promene epohe.

- **Svrha/invarijante:** dokazati D1/D2/D6/D8: interni primalac nezavisno proverava nadležnost i identitet pre dodeljivanja rednog broja ili dopisivanja bajtova.
- **Priprema:** ispravan klaster; zabeležite početni status, dužine/digest-e dnevnika, lokalne redne brojeve engine-a, logički model i brojače za jednu particiju.
- **Postupak/otkaz:** pozovite interne endpoint-e za mutacije/GET/PREPARE u odvojenim potprimerima sa pogrešnom particijom u URL-u u odnosu na hash ključa, pogrešnim odredištem, pomoćnom replikom navedenom kao primarna, zastarelom epohom `0`, budućom epohom `2`, pogrešnom revizijom metapodataka, nepravilnim ID-jem operacije, pogrešnim digest-om i prazninom u rednim brojevima. Za potprimere koji menjaju stanje koristite nove izolovane klonove početnog stanja.
- **Zahtevani oracle:** tačan `400`/`409` kod iz odeljka 26.2; prisutni su ID primaoca i poznata polja nadležnosti. Nijedan odbijeni potprimer ne menja dužinu dnevnika, indekse, redni broj particije, lokalni redni broj engine-a, model ili brojač kvoruma. Ograničeno osvežavanje dozvoljeno je samo za dokumentovane greške nadležnosti pri rutiranju.
- **Dozvoljeni ishodi:** pogrešna revizija metapodataka može pokrenuti jedno osvežavanje i zahtev zatim i dalje može biti odbijen; povećanja dijagnostičkih brojača dozvoljena su ako su dokumentovana.
- **Zabranjeni ishodi:** prosleđivanje već prosleđenog zahteva, dopisivanje pa odbijanje, prihvatanje ispravnog digest-a uz pogrešno vlasništvo nad ključem, verovanje tvrdnjama pozivaoca o ulozi ili vraćanje generičkog `500` za specificiran konflikt.
- **Varijacije nastavnog osoblja:** nevalidno polje, tip endpoint-a, veličina epohe, particija, redni broj operacije i to da li je neispravni pošiljalac dodeljena replika.
- **Pitanja za odbranu:** Poređajte provere validacije pre prvog trajnog upisa. Koje odbijanje štiti od zastarele primarne replike, a koje od oštećenja podataka?

#### `CP2-RTE-005` — Ograničeno prosleđivanje i sprečavanje petlji

**Šta se ovde uči.** Ograničen put rutiranja sprečava da čvorovi odgovornost neprestano vraćaju jedan drugom. Osvežavanje metapodataka je kontrolisan novi pokušaj prvobitnog ulaznog čvora; primarna replika ne sme pretvoriti primljeni interni zahtev u novi lanac prosleđivanja.

**Predvidi pre pokretanja — pa uporedi.** Prvi pokušaj vrati `NOT_PRIMARY`, ulazni čvor osveži mapu, a drugi pokušaj vrati istu grešku. Šta sledi? Eksplicitan završetak neuspehom unutar prvobitnog roka, a ne treće osvežavanje.

**Kako čitati dokaze.** Nacrtaj svaki pokušaj kao put ulazni čvor → cilj. Na normalnom putu `routeHop` prelazi sa 0 na 1; novi dozvoljeni pokušaj nije skok sa jedne primarne replike na sledeću. Poveži pokušaje sa istim javnim zahtevom, preostalim rokom i brojačima.

**Na odbrani — primer obrazloženja.** „Broj skokova ograničava jedan put zahteva, a budžet osvežavanja broj dozvoljenih pokušaja. Oba ograničenja čuvam uz originalni deadline.“ Pokaži gde se proverava hop i gde se troši jedino osvežavanje.

**Promeni jedan uslov — odgovor.** Ako početni interni omotač već nosi `routeHop=2`, ne pokušavamo da ga spasemo novim prosleđivanjem: vraća se `ROUTING_LOOP` bez mutacije. Primalac ne sme resetovati broj skokova.

**Granica dokaza.** Ovo proverava ograničenost rutiranja i propisane greške. Ne obećava uspeh kada nadležna primarna replika nije dostupna niti dodaje automatski failover.

- **Svrha/invarijante:** dokazati D10 i obezbediti da obrada zastarelosti/grešaka ne može da stvori ciklus prosleđivanja ulazni čvor–primarna replika–ulazni čvor.
- **Priprema:** izaberite ključ koji nije u nadležnosti odabranog ulaznog čvora; resetujte brojače rutiranja i postavite praćenje transporta za `ROUTED_MUTATION` i `ROUTED_GET`.
- **Postupak/otkaz:** izvršite jedan uobičajen prosleđeni PUT i GET. Zatim direktno pošaljite inače validne omotače za primarnu repliku sa `routeHop=2`, nepodudaranjem odredišta i jedan prosleđeni zahtev pomoćnoj replici. Na kraju ubrizgajte jedan `NOT_PRIMARY` odgovor tako da prvobitni ulazni čvor izvrši svoje jedno ograničeno osvežavanje metapodataka/ponovni pokušaj.
- **Zahtevani oracle:** uobičajene operacije imaju skokove rutiranja `0 -> 1` i jedno izvršavanje na primarnoj replici. `routeHop>1` vraća `409 ROUTING_LOOP` bez mutacije. Ubrizgana greška nadležnosti izaziva najviše jedno osvežavanje i jedan novi pokušaj unutar prvobitnog roka; sledeća greška nadležnosti izričito završava zahtev. Trag ne obrazuje ciklus, a brojači odgovaraju stvarnim pokušajima.
- **Dozvoljeni ishodi:** ako osvežena revizija i dalje imenuje istu primarnu repliku, jedan ponovni pokušaj može vratiti istu eksplicitnu grešku; u tom sintetičkom potprimeru uspeh nije obavezan.
- **Zabranjeni ishodi:** neograničeno ponavljanje, resetovanje roka, ponovno prosleđivanje sa primarne replike, pomoćna replika koja izvršava javnu operaciju ili prikrivanje prve greške bez dokaza u tragu.
- **Varijacije nastavnog osoblja:** metoda operacije, ulazni čvor/particija, pokušaj u kome se ubrizgava greška, preostali rok i odgovor o grešci (`NOT_PRIMARY` ili `STALE_EPOCH`).
- **Pitanja za odbranu:** Zašto je dozvoljen jedan ponovni pokušaj? Koje polje dokazuje da druga interna poruka ostaje deo istog javnog pokušaja?

#### `CP2-RTE-006` — Dodeljeni engine-i particija i spremnost

**Šta se ovde uči.** Spremnost čvora je tvrdnja o svim njegovim dodeljenim particijama. Prazan direktorijum pri prvom startu i nestao direktorijum prethodno korišćene replike mogu izgledati slično, ali imaju različito značenje. Automatsko stvaranje prazne baze u drugom slučaju prikrilo bi gubitak podataka.

**Predvidi pre pokretanja — pa uporedi.** Iz već inicijalizovanog volumena uklonjen je direktorijum particije koja je čuvala podatke. Da li čvor sme da ga napravi ponovo i prijavi READY? Ne: očekivani podaci nedostaju i to mora biti vidljivo kroz neuspeh spremnosti i dijagnostiku.

**Kako čitati dokaze.** Kreni od potvrđene mape i markera inicijalizacije korena, pa pregledaj svaki dodeljeni engine, replikacioni dnevnik i trajni identitet. Ime direktorijuma je trag za pronalaženje; ne nadjačava upisani identitet particije i epohe.

**Na odbrani — primer obrazloženja.** „Jedan engine po replici razdvaja lokalno stanje i oporavak particija. Readiness ne proverava samo da proces odgovara, već i da nijedna njegova dodeljena replika nije izgubljena ili pomešana sa drugom.“ Pokaži proveru dodele i konkretno odbijeni volumen.

**Promeni jedan uslov — odgovor.** Ako dodamo nedodeljeni direktorijum sa podacima, čvor ne sme sam da ga obriše ili prisvoji. Neočekivani podaci zahtevaju eksplicitnu dijagnostiku; nisu dokaz nove dodele.

**Granica dokaza.** Test potvrđuje raspored i otkrivanje neusaglašenih volumena. Ne proverava automatsko preuzimanje izgubljene particije ili njenu dopunu sa drugih replika.

- **Svrha/invarijante:** dokazati raspored sa jednim engine-om po lokalnoj replici i to da status životnog ciklusa otkriva nepotpuno ili neusaglašeno stanje dodeljenih particija.
- **Priprema:** uobičajen klaster; upišite i potpuno usaglasite najmanje jedan ključ u izabranoj dodeljenoj particiji, pa zaustavite jedan izabrani storage čvor. Iz metapodataka zabeležite tačno koje particije mu pripadaju i njihove uloge i potvrdite njegov trajni marker inicijalizacije korena.
- **Postupak/otkaz:** pregledajte njegov volumen; ponovo ga pokrenite i proverite spremnost. U odvojenim kloniranim volumenima uklonite jedan direktorijum dodeljene particije, dodajte direktorijum nedodeljene particije koji sadrži podatke i izmenite sačuvane metapodatke o identitetu/epohi particije pre ponovnog pokretanja.
- **Zahtevani oracle:** ispravan volumen sadrži tačno jedan izolovan CP1 engine i jedan dnevnik replikacije po dodeljenoj particiji. Status navodi sve i samo dodeljene particije sa tačnim ulogama. Nedostajući podaci dodeljene particije, neočekivani neprazni podaci nedodeljene particije ili nepodudaranje identiteta sprečavaju spremnost i prijavljuju `PARTITION_DATA_MISMATCH`/`FAILED` sa ID-jem particije; nijedan direktorijum se ne stvara prećutno preko sumnjivih podataka niti se takvi podaci odbacuju.
- **Dozvoljeni ishodi:** nepostojeći potpuno nov prazan direktorijum dodeljene particije može se inicijalizovati samo prema izričito dokumentovanom pravilu prvog bootstrap-a; destruktivni potprimer sa već pripremljenim volumenom nije potpuno nov početak.
- **Zabranjeni ishodi:** jedan zajednički LSM sa složenim ključevima, prijavljivanje READY dok je dodeljena particija u neuspešnom stanju, automatsko brisanje nedodeljenih podataka ili verovanje imenu direktorijuma umesto trajno sačuvanom identitetu.
- **Varijacije nastavnog osoblja:** storage čvor, nedostajuća/neusaglašena particija, dodatni podaci, redosled pokretanja i to da li je čvor primarna ili pomoćna replika particije.
- **Pitanja za odbranu:** Zašto je jedan engine po replici važan za učenje? Koje provere razlikuju prazan prvi početak od slučajnog gubitka podataka?

### 32.3 Replikacija u ispravnom klasteru — 10 testova

| ID | Scenario | Ključni dokaz |
|---|---|---|
| `CP2-REP-001` | Jedan PUT kroz ceo protokol | PREPARE, COMMIT, primena, APPLIED i kvorum za odgovor nastupaju propisanim redosledom. |
| `CP2-REP-002` | Istorija prepisivanja i brisanja | Redni brojevi particije, tombstone zapisi i konačni podaci slažu se na svim replikama. |
| `CP2-REP-003` | Zakasnela treća replika i nedostupan kvorum | WQ=2 dozvoljava odgovor uz jednu zaostalu repliku, ali nikada samo sa primarnom; konvergencija do RF=3 ipak dovršava rad u ispravnom klasteru. |
| `CP2-REP-004` | Nevidljivost pripremljenog stanja i barijera čitanja potvrđenog stanja | PREPARE nije vidljiv, dok trajni COMMIT ne sme da bude zaobiđen zato što lokalna primena kasni. |
| `CP2-REP-005` | Duplirana isporuka PREPARE i COMMIT poruka | Interni ponovni pokušaji dopisuju/primenjuju tačno jednom. |
| `CP2-REP-006` | Konfliktni duplikat operacije | Isti identitet nikada ne može da označava različite bajtove. |
| `CP2-REP-007` | Konkurentne mutacije u jednoj particiji | Jedna particija ima jedan neprekinut redosled koji određuje primarna replika. |
| `CP2-REP-008` | Nezavisan napredak particija | Pauzirana particija ne stvara protokolsku bravu za ceo čvor. |
| `CP2-REP-009` | Uredno ponovno pokretanje posle potpune konvergencije | Dnevnici, engine-i i indeksi rekonstruišu potpun model. |
| `CP2-REP-010` | Idempotentna lokalna primena potvrđene operacije | Ponovna primena jednog distribuiranog identiteta ne troši drugi WAL/lokalni redni broj. |

#### `CP2-REP-001` — Jedan PUT kroz ceo protokol

**Šta se ovde uči.** Jedan uspešan `PUT` prolazi kroz više različitih granica trajnosti. `PREPARE` čuva nameru, `COMMIT` trajno odlučuje da se operacija izvrši, a `APPLIED` potvrđuje da je njen efekat trajno uveden u lokalni storage engine. Replikacioni dnevnik opisuje protokol između replika; CP1 WAL čuva lokalnu mutaciju. Zato samo prisustvo vrednosti u memoriji nije dovoljan dokaz uspešne replikacije.

**Predvidi pre pokretanja — pa uporedi.** Da li dva trajna `PREPARE` zapisa već opravdavaju uspešan odgovor klijentu? Ne. Oni omogućavaju donošenje odluke o commit-u, ali uspeh zahteva trajnu primenu na primary-ju i najmanje jednom različitom backup-u iz dodeljenog replica skupa.

**Kako čitati dokaze.** Prati isti `operationId` i digest od zahteva do fizičkih zapisa. Na svakoj replici proveri redosled `PREPARE → COMMIT → trajni CP1 apply → APPLIED`; pozicija `APPLIED` markera mora da odgovara već završenoj trajnoj primeni. Poveži trenutak javnog uspeha sa potvrdama primene dve različite replike. U metapodacima traži nepromenjeno rutiranje, jer korisnička vrednost ne pripada Raft log-u metapodataka.

**Na odbrani — primer obrazloženja.** „Test proverava ceo put jedne mutacije. Commit je odluka, a apply je njen efekat u lokalnom engine-u. Uspešan odgovor sam povezao sa dokazima trajnog apply-ja primary-ja i backup-a, a zatim proverio i treću repliku.“ Pokaži identitet operacije u dnevnicima i mesto u trace-u na kome su ispunjeni uslovi za odgovor.

**Promeni jedan uslov — odgovor.** Šta ako primary završi apply, a nijedan backup još nije potvrdio apply? Primary može imati lokalno primenjenu promenu, ali javni `PUT` još nema uslov za uspeh. Protokol mora da nastavi da traži odgovarajuću potvrdu unutar roka zahteva; ne sme da izjednači lokalnu vidljivost sa write quorum-om.

**Granica dokaza.** Jedna uspešna operacija pokazuje osnovni redosled i quorum za tu operaciju. Ne dokazuje ponašanje pri duplikatima, paralelnim upisima ili restartu; za to postoje naredni testovi.

- **Svrha/invarijante:** dokazati D3–D6/D12 i osnovni redosled trajnih upisa od koga zavisi celokupno kasnije ponašanje replikacije. Ovaj slučaj ne dokazuje failover ili oporavak nerazrešene operacije.
- **Priprema:** nov klaster; izaberite nepostojeći ključ i nezavisno odredite njegovu particiju i tri replike. Proverite da su sva tri indeksa `0`, resetujte brojače i omogućite strukturirano beleženje poruka/prelaza.
- **Postupak/otkaz:** pošaljite jedan binarni PUT preko ulaznog čvora koji nije primarna replika. Ne ubrizgavajte otkaz. Zabeležite svaki prelaz u dnevniku, primenu u engine-u, formiranje kvoruma, javni odgovor i kasniju konvergenciju treće replike.
- **Zahtevani oracle:** svuda se koriste jedan ID operacije `p<partitionId>-e1-s1` i jedan kanonski digest, pri čemu se `<partitionId>` zamenjuje izabranim numeričkim ID-jem particije. Na svakoj replici fizički redosled je tačno PREPARE, COMMIT, APPLIED, a svaki zapis je force-ovan pre objavljivanja njegovog stanja/odgovora. COMMIT force na primarnoj replici prethodi svakoj lokalnoj primeni; svaki APPLIED upućuje na prvi lokalni redni broj engine-a koji sadrži taj identitet. Javni uspešan odgovor nastupa pošto primarna i najmanje jedna pomoćna replika dostignu APPLIED, imenuje taj kvorum za odgovor u tragu i prethodi kasnijoj trećoj primeni ili se poklapa s njom. Konačni indeksi su `prepared=commit=applied=1` na sve tri replike; GET/scan vraćaju tačne bajtove. PUT ne menja reviziju metapodataka/stanje mape i nijedna metadata komanda ili vrednost mašine stanja ne sadrži njegov key/value payload; dokaze data plane-a daju P/C/A dnevnik i CP1 engine-i.
- **Dozvoljeni ishodi:** bilo koja pomoćna replika može biti član kvoruma za odgovor; poruke ka dvema pomoćnim replikama i konvergencija treće replike mogu da se prepliću.
- **Zabranjeni ishodi:** commit na pomoćnoj replici bez prepare-a, primena pre trajnog COMMIT-a, uspeh samo sa primenjenom primarnom kopijom, dva ID-ja operacije, dupliran okvir, vrednost vidljiva iz pripremljenog stanja ili neslaganje digest-a između dnevnika i engine-a.
- **Varijacije nastavnog osoblja:** ključ/particija, ulazni čvor, binarna/prazna vrednost, izabrani odloženi odgovor i početni nenulti potpuno usaglašen prefiks.
- **Pitanja za odbranu:** Pokažite logički događaj commit-a/linearizacije. Koja dva različita force-a moraju biti dokazana pre nego što pomoćna replika sme da odgovori sa COMMITTED?

#### `CP2-REP-002` — Istorija prepisivanja i brisanja

**Šta se ovde uči.** Replikacioni redosled prati prihvaćene mutacije, čak i kada se njihov efekat ne vidi kao nova obična vrednost. Brisanje nepostojećeg ključa i dalje je mutacija sa sopstvenim identitetom i tombstone zapisom. Prazna vrednost je postojeća vrednost dužine nula; ona nije ni odsustvo ključa ni tombstone.

**Predvidi pre pokretanja — pa uporedi.** Posle `DELETE(k)` i zatim `PUT(k, E)`, gde je `E` niz od nula bajtova, da li je `k` pronađen? Jeste: poslednja operacija ponovo uspostavlja ključ, sa praznom vrednošću. Pogrešno je za oba ishoda vratiti „nije pronađen“.

**Kako čitati dokaze.** Uz rezultat čitanja prati svih pet različitih identiteta operacija. Sledeća tabela prati zadatu sekvencu u svežoj particiji; `missing` na početku ne postoji.

| `partitionSeq` | Mutacija | Logičko stanje koje treba objasniti |
|---|---|---|
| 1 | `PUT(k, A)` | `k` postoji sa vrednošću `A`. |
| 2 | `PUT(k, B)` | Novija vrednost `B` zamenjuje `A`. |
| 3 | `DELETE(k)` | `k` nije pronađen; brisanje je predstavljeno tombstone-om. |
| 4 | `DELETE(missing)` | `missing` ostaje odsutan, ali operacija ima svoj redni broj i tombstone. |
| 5 | `PUT(k, E)` | `k` ponovo postoji, sada sa praznom vrednošću. |

**Na odbrani — primer obrazloženja.** „Razlikujem broj mutacija od broja trenutno vidljivih ključeva. Ovde postoji pet operacija iako je završno vidljiv samo `k`. Prazan payload predstavlja vrednost, a tombstone predstavlja brisanje.“ Pokaži kako se to razlikuje u javnom odgovoru i u trajnim zapisima.

**Promeni jedan uslov — odgovor.** Da li uzastopno ponavljanje `DELETE(missing)` sme da preskoči dodelu novog rednog broja zato što ključ već ne postoji? Za novi prihvaćeni javni zahtev ne sme: to je nova mutacija. To nije isti slučaj kao ponovna isporuka interne poruke sa već postojećim `operationId`.

**Granica dokaza.** Test proverava semantiku ovih mutacija i njihov zajednički redosled na replikama. Ne dokazuje da se zastarele fizičke verzije moraju zauvek čuvati u SSTable fajlovima; lokalni engine i dalje sledi pravila compaction-a iz CP1.

- **Svrha/invarijante:** dokazati strog redosled unutar particije, semantiku najnovije verzije i to da je DELETE — uključujući brisanje nepostojećeg ključa — replicirana mutacija, a ne prečica koja obavlja samo čitanje.
- **Priprema:** nov klaster; izaberite dva ključa u istoj particiji, `k` i `missing`; nezavisno utvrdite njihov raspored.
- **Postupak/otkaz:** izvršite `PUT(k,A)`, `PUT(k,B)`, `DELETE(k)`, `DELETE(missing)` i `PUT(k,E)`, gde je `E` prazna vrednost. Sačekajte sve tri replike posle svake operacije ili barem pre inspekcije.
- **Zahtevani oracle:** operacije dobijaju neprekinute redne brojeve `1..5` i tačne različite digest-e. Dnevnik svake replike ima istih pet logičkih P/C/A trojki istim redosledom; svaki lokalni engine sadrži odgovarajuće distribuirane identitete u svojim lokalnim rednim brojevima. Posle koraka 3, `k` ne postoji; brisanje nepostojećeg ključa uspeva i ostaje fizički tombstone, a na kraju `k` postoji sa nula bajtova. Point read i scan preko svakog ulaznog čvora odgovaraju modelu pre i posle urednog lokalnog flush-a na svakoj replici.
- **Dozvoljeni ishodi:** lokalni redni brojevi engine-a mogu se razlikovati između replika jer predstavljaju lokalne fizičke identitete; logički ID-jevi operacija ne smeju da se razlikuju.
- **Zabranjeni ishodi:** redosled prema vremenskim oznakama, ponovna upotreba rednog broja particije, DELETE kodiran kao prazan PUT, preskakanje brisanja nepostojećeg ključa, ponovno pojavljivanje A/B ili isti distribuirani identitet operacije povezan sa različitim bajtovima mutacije.
- **Varijacije nastavnog osoblja:** obrazac operacija, ponavljanja, dva ili više ključeva iste particije, bajtovi vrednosti i ubacivanje GET/scan posmatranja između mutacija.
- **Pitanja za odbranu:** Zašto se lokalni redni brojevi i redni brojevi particije razlikuju? Zašto brisanje nepostojećeg ključa ipak mora da zauzme replicirani redni broj?

#### `CP2-REP-003` — Zakasnela treća replika i nedostupan kvorum

**Šta se ovde uči.** Replication factor `RF=3` određuje broj dodeljenih kopija, dok write quorum `WQ=2` određuje koliko replika mora da potvrdi trajni apply pre uspeha. Treća replika može privremeno da kasni. Nasuprot tome, bez ijednog dostupnog backup-a primary nema ni quorum pripremljenih kopija potreban za commit u ovom scenariju.

**Predvidi pre pokretanja — pa uporedi.** Ako su primary i jedan backup trajno primenili operaciju, a treća replika je zadržana, da li odgovor mora da čeka treću? Ne. Uslov za uspeh je ispunjen, dok stanje konvergencije i dalje treba da pokaže zaostajanje treće replike.

**Kako čitati dokaze.** Razdvoji dva fixture-a. U prvom poveži javni uspeh sa dve potvrde apply-ja, pa odvojeno prati sustizanje treće replike. U drugom su oba backup `PREPARE` zahteva blokirana; proveri da nema `COMMIT` odluke ni engine apply-ja. Sledeća tabela opisuje baš te kontrolisane uslove.

| Uslov | Šta je dokazano | Posledica |
|---|---|---|
| Primary i jedan backup imaju trajni apply; treći kasni | Ostvaren je `WQ=2`, ali nisu sustigle sve tri replike. | Javni zahtev može uspešno da se završi; konvergencija još traje. |
| Nijedan backup nije trajno pripremio operaciju jer su oba zahteva zadržana | Postoji najviše primary `PREPARE`; nema prepare quorum-a. | Nema commit-a ni apply-ja; zahtev ne sme da uspe. |

**Na odbrani — primer obrazloženja.** „Tri kopije su cilj replikacije, a dve trajno primenjene kopije uslov za odgovor. U drugom fixture-u neuspeh dodatno dokazujem odsustvom commit-a, jer sam kontrolisao baš granicu pre backup prepare-a.“ Pokaži odvojene dokaze za odgovor klijentu i stanje svake replike.

**Promeni jedan uslov — odgovor.** Ako posle isteka roka klijent samo vidi timeout, može li u opštem slučaju zaključiti da upis nije izvršen? Ne. Odsustvo commit-a ovde znamo iz kontrolisane blokade i dnevnika. Timeout sam po sebi ne govori da li je operacija u nekom drugom rasporedu već commit-ovana.

**Granica dokaza.** Fixture sa oba blokirana backup-a ostavlja nerešen `PREPARE` i završava se prema propisanom izolovanom postupku. Test ne uvodi CP3 oporavak, failover ili obećanje da će ponavljanje javnog zahteva rešiti neizvesnost.

- **Svrha/invarijante:** dokazati razliku između kvoruma za odgovor `2` i ciljnog faktora replikacije `3`, kao i konvergenciju ispravnog klastera prema D5/D6.
- **Priprema:** nov klaster, jedan nepostojeći ključ. Izaberite jednu pomoćnu repliku kao repliku za odgovor i postavite determinističko `DELAY_REQUEST` pravilo za PREPARE/COMMIT ka drugoj pomoćnoj replici, filtrirano po particiji i operaciji; resetujte brojače. Pripremite zaseban nov fixture u kome je isporuka PREPARE poruka obema pomoćnim replikama zadržana.
- **Postupak/otkaz:** pošaljite PUT i sačekajte njegov odgovor dok isporuka izabranoj trećoj replici ostaje zadržana. Pročitajte ključ, pregledajte sva tri stanja, pa otpustite saobraćaj i sačekajte konvergenciju u ograničenom vremenu. U zasebnom fixture-u pošaljite PUT sa validnim kratkim rokom dok su PREPARE poruke ka obe pomoćne replike zadržane; posmatrajte konačan rezultat za klijenta i stanje protokola, pa zaustavite/odbacite taj nerazrešeni fixture bez tvrdnje da je oporavak dokazan.
- **Zahtevani oracle:** uspeh se vraća nakon što tačno primarna i pomoćna replika za odgovor trajno dostignu APPLIED; zadržana pomoćna replika kasni, a primarna prijavljuje `CONVERGING` sa njenim tačnim napretkom. Merodavni GET na primarnoj replici vraća novu vrednost. Za konvergenciju se ne dodeljuje novi redni broj particije. Nakon otpuštanja, treća replika čuva istu operaciju/digest, dostiže jednake indekse, stanje se vraća u spremno, a brojači pokušaja konvergencije odgovaraju stvarnim ponovnim pokušajima. U fixture-u sa dve zadržane pomoćne replike klijent ne dobija uspeh (`504 DEADLINE_EXCEEDED` za propisani raspored roka), ne postoji COMMIT niti primena u lokalnom engine-u, a status/inspekcija prikazuju PREPARE samo na primarnoj replici/nerazrešeno stanje umesto da prikazuju nepostojeći kvorum. Pripremljena vrednost nije javni podatak.
- **Dozvoljeni ishodi:** primarna replika je možda poslala početni zadržani PREPARE pre uspešnog odgovora; broj ponovnih pokušaja/backoff-a i izbor zakasnele pomoćne replike mogu se razlikovati unutar ograničene politike. Ako alternativni raspored nastavnog osoblja dokaže da su obe pomoćne replike nedostupne pre isteka roka, `503 NO_QUORUM` je takođe validan neuspešan ishod.
- **Zabranjeni ishodi:** čekanje sve tri replike pre svakog uspeha, uspeh pre primene na bilo kojoj pomoćnoj replici, odustajanje od RF=3 posle WQ=2, stvaranje zamenske operacije, blokiranje čitanja sa primarne replike samo zato što ispravna treća replika kasni posle kvoruma za odgovor, prećutno odbacivanje nerazrešenog prepare-a ili primena rednog broja 2 pre nedostajućeg 1.
- **Varijacije nastavnog osoblja:** zakasnela pomoćna replika ili replike, tip/pokušaj zadržane poruke, ključ/particija, rok, trajanje kašnjenja kontrolisano dokazom otpuštanja i dodatno ubrizgavanje dupliranog odgovora.
- **Pitanja za odbranu:** Koji trajni zapisi postoje na svakoj replici u trenutku odgovora? Zašto je treća replika i dalje obavezna ako nije bila član kvoruma?

#### `CP2-REP-004` — Nevidljivost pripremljenog stanja i barijera čitanja potvrđenog stanja

**Šta se ovde uči.** Trajnost namere ne daje pravo da se nova vrednost čita, a postojanje stare vrednosti u engine-u ne daje pravo da se ona vrati posle novog commit-a. Read barrier povezuje logički commit sa lokalnim apply-jem: novo čitanje mora da sačeka primenu svih commit-ovanih operacija koje njegov barrier obuhvata ili da vrati dozvoljenu grešku u okviru roka.

**Predvidi pre pokretanja — pa uporedi.** U engine-u je još `A`, ali je `PUT(k, B)` već trajno commit-ovan. Sme li novopokrenuti `GET(k)` odmah uspešno da vrati `A`? Ne. To bi ignorisalo noviju odluku o commit-u. To što engine još fizički sadrži `A` objašnjava zašto je čekanje potrebno.

**Kako čitati dokaze.** Posmatraj dva odvojena fixture-a i trenutak pokretanja čitanja u odnosu na aktivirani hook. „Prethodni“ i „novi“ u tabeli označavaju prefikse operacija, ne dodatne fiksne vrednosti indeksa.

| Zaustavljena granica za `PUT(k, B)` | `commitIndex` / `appliedIndex` primary-ja | Šta novo čitanje sme da pokaže |
|---|---|---|
| Posle prepare quorum-a, pre commit-a | Oba su na prethodnom prefiksu. | `A` ili čekanje; `B` je još samo pripremljen. |
| Posle trajnog commit-a, pre lokalnog apply-ja | Commit obuhvata novu operaciju; apply je na prethodnom prefiksu. | Čekanje ili propisana ograničena greška; nema uspešnog zastarelog `A`. |
| Posle trajnog apply-ja nove operacije | Lokalni apply je sustigao commit. | Barrier više ne sprečava čitanje `B`; write odgovor zasebno zahteva potvrđen write quorum. |

**Na odbrani — primer obrazloženja.** „U prvom fixture-u nova vrednost još nije commit-ovana i zato je nevidljiva. U drugom je odluka već trajna, ali lokalna primena kasni, pa staru vrednost ne smem da predstavim kao važeći odgovor novog čitanja.“ Pokaži indekse, sadržaj engine-a i vreme početka čitanja.

**Promeni jedan uslov — odgovor.** Šta ako klijent odustane dok je primary zaustavljen posle trajnog commit-a? Odluka se ne poništava. Posle otpuštanja hook-a protokol mora da sprovede već donetu odluku; prekid veze nije rollback commit-a.

**Granica dokaza.** Ovaj scenario proverava čitanja pokrenuta na navedenim granicama. Ne treba ga proširivati tvrdnjom da snapshot uhvaćen pre commit-a mora retroaktivno da postane noviji, niti da CP2 garantuje globalni snapshot svih particija.

- **Svrha/invarijante:** dokazati obe strane D4/D9: trajni PREPARE je nevidljiv, ali kada COMMIT postane trajan, čitanje sa primarne replike ne sme da zaobiđe lokalnu primenu koja kasni i vrati starije stanje kao da commit ne postoji.
- **Priprema:** napravite dva nezavisna fixture-a od istog potpuno usaglašenog stanja `key=A`. U fixture-u 1 aktivirajte `replication.primary.after-prepare-quorum.before-commit` sa `PAUSE` za prepisivanje vrednošću `B`. U fixture-u 2 aktivirajte `replication.primary.after-commit-force.before-local-apply` za isto logičko prepisivanje pod novim identitetom operacije. Resetujte relevantne brojače u svakom fixture-u.
- **Postupak/otkaz:** u fixture-u 1 pokrenite PUT, sačekajte hook kvoruma pripreme, pošaljite GET zahteve preko primarne replike i drugih ulaznih čvorova, kao i scan koji obuhvata ključ, i pregledajte primarnu i pomoćnu repliku iz kvoruma pre otpuštanja. U fixture-u 2 pokrenite PUT, sačekajte dokaz COMMIT force-a dok primarni engine i dalje ima `A`, pa pošaljite javni GET i direktno validirano podskeniranje particije sa ograničenim rokovima. Posmatrajte ih pre otpuštanja hook-a primene; zatim otpustite hook, dovršite mutaciju i dovedite sve replike do konvergencije.
- **Zahtevani oracle:** u fixture-u 1 najmanje dve replike imaju tačan PREPARE, commit/applied indeksi ostaju na starom prefiksu, ne postoji novi CP1 zapis i svako čitanje koje se završi pre otpuštanja vraća `A`; nijedno ne otkriva `B`. U fixture-u 2 `commitIndex` je napredovao, dok `appliedIndex` kasni. GET ili podskeniranje pozvano u tom trenutku ili ostaje na čekanju do primene, ili vraća tačan vremenski ograničen neuspešan ishod `PARTITION_NOT_APPLIED`/isteka roka; ne sme uspešno da se završi sa zastarelim `A`. Posle otpuštanja dešavaju se tačno jedna CP1 primena i APPLIED marker, PUT uspeva kada se ispune uslovi kvoruma, a naredni GET/scan vraća `B` na usaglašenom klasteru.
- **Dozvoljeni ishodi:** u fixture-u sa samo pripremljenim stanjem konkurentno čitanje može vratiti stari snapshot ili čekati. U fixture-u sa potvrđenim, ali još neprimenjenim stanjem može čekati ili izričito završiti neuspešno unutar svog roka; uspešan odgovor sa zastarelim podacima nije dozvoljen ishod. Posle otpuštanja čitanje koje već čeka može vratiti novo stanje.
- **Zabranjeni ishodi:** otkrivanje `B` pre COMMIT-a, uspešno vraćanje `A` nakon što je test dokazao `commitIndex > appliedIndex`, tretiranje PREPARE kvoruma kao commit tačke, dodeljivanje nove operacije dok je slot pauziran, dvostruka primena ili prepisivanje pripremljenog identiteta.
- **Varijacije nastavnog osoblja:** nepostojeća naspram stare vrednosti, PUT naspram DELETE-a, pomoćna replika koja potvrđuje prepare, izabrani ulazni čvor i point read naspram podskeniranja.
- **Pitanja za odbranu:** Koja činjenica nedostaje PREPARE-u? Zašto je posle COMMIT force-a čekanje bezbednije od vraćanja stare lokalne vrednosti? Koja dva indeksa čine tu razliku vidljivom?

#### `CP2-REP-005` — Duplirana isporuka PREPARE i COMMIT poruka

**Šta se ovde uči.** Ista logička operacija može da izazove više isporuka poruka. `messageId` opisuje pojedinačnu poruku, a `operationId` sa proverom digest-a opisuje mutaciju koju treba primeniti najviše jednom. Idempotentnost mora da važi i dok operacija napreduje i posle konvergencije.

**Predvidi pre pokretanja — pa uporedi.** Da li dva različita `messageId` znače da treba upisati dve mutacije u CP1 WAL? Ne, ako poruke nose isti validni `operationId` i isti payload/digest. Druga isporuka mora da prepozna postojeće stanje operacije.

**Kako čitati dokaze.** Uporedi trace prijema poruka sa fizičkim zapisima: na posmatranoj replici više prijema sme da odgovara jednom `PREPARE`, jednom `COMMIT`, jednom `APPLIED` i jednom engine apply-ju za dati identitet. Primer objašnjava zašto zakasneli odgovor nije razlog za novu mutaciju.

| Događaj | Šta zna pošiljalac | Šta mora da sačuva primalac |
|---|---|---|
| Originalna poruka je obrađena, odgovor je odložen. | Još nema potvrdu obrade. | Trajno stanje već obrađene operacije. |
| Stiže duplikat sa drugim `messageId`. | Ponovna isporuka još može biti u toku. | Isti efekat operacije, bez dodatnog zapisa ili nove lokalne sekvence. |
| Odgovori konačno stignu. | Dobija potvrdu dostignutog stanja. | Jedinstvenost efekta i dalje važi. |

**Na odbrani — primer obrazloženja.** „Ne brojim mrežne poruke kao mutacije. Povezao sam sve duplikate sa istim identitetom i proverio da broj trajnih efekata ostaje jedan.“ Objasni zašto odgovor na duplikat može da opisuje već dostignuto kasnije stanje, u zavisnosti od trenutka obrade.

**Promeni jedan uslov — odgovor.** Šta ako se isti duplikat pošalje tek pošto sve replike konvergiraju? I dalje mora da bude prepoznat. Završetak foreground zahteva nije dozvola da replika zaboravi identitet operacije.

**Granica dokaza.** Ovo je idempotentnost internih poruka. Ne sledi da dva javna `PUT` zahteva, čak ni sa istim klijentskim `requestId`, moraju da budu jedna mutacija; takvo obećanje nije ugovor ovog testa.

- **Svrha/invarijante:** dokazati D7, odnosno interni **efekat** tačno jednom (exactly-once effect) uz isporuku najmanje jednom (at-least-once delivery); ovo ne tvrdi da se javni zahtevi izvršavaju tačno jednom.
- **Priprema:** nova particija, resetovani brojači i deterministička pravila dupliranja zahteva za prvi PREPARE i prvi COMMIT ka jednoj pomoćnoj replici. Zabeležite njenu početnu dužinu dnevnika i sledeći lokalni redni broj engine-a.
- **Postupak/otkaz:** izvršite jedan PUT, pri čemu se svaki izabrani interni zahtev isporučuje dvaput pod različitim ID-jevima poruka. Posle konvergencije ponovo pošaljite potpuno iste PREPARE i COMMIT operacije preko internih endpoint-a.
- **Zahtevani oracle:** sve isporuke nose jedan ID/digest operacije. Ciljna pomoćna replika čuva tačno jedan PREPARE, jedan COMMIT i jedan APPLIED okvir i jednu mutaciju lokalnog engine-a. Odgovori na duplikate su `ALREADY_PREPARED`/`ALREADY_COMMITTED`/`ALREADY_APPLIED`, prema dostignutom stanju; brojač duplikata jednak je broju prepoznatih pokušaja; prepared/commit/applied indeksi, dužina dnevnika posle prve trojke, dužina LSM WAL-a i sledeći lokalni redni broj ne napreduju pri kasnijim ponovnim slanjima. Klijent vidi jedan logički PUT.
- **Dozvoljeni ishodi:** konkurentni handler-i duplikata mogu se serijalizovati tako da oba kasnija odgovora budu `ALREADY_APPLIED`; tačna oznaka odgovora može odražavati stanje dostignuto pre nego što je taj handler preuzeo mutex.
- **Zabranjeni ishodi:** drugi okvir bilo koje vrste, drugi lokalni redni broj, `SEQUENCE_GAP` za tačan zadržani duplikat, brojanje transportne isporuke kao logičke primene ili korišćenje request ID-ja umesto operation ID-ja za idempotentnost.
- **Varijacije nastavnog osoblja:** broj pokušaja PREPARE/COMMIT koji se duplira, primarna ili bilo koja pomoćna replika, broj duplikata i odlaganje originala naspram duplikata.
- **Pitanja za odbranu:** Gde se proverava jednakost duplikata? Koja polja pripadaju identitetu i zašto ID-jevi poruka mogu bezbedno da se razlikuju?

#### `CP2-REP-006` — Konfliktni duplikat operacije

**Šta se ovde uči.** Idempotentnost ne znači „ignoriši sve što ima poznat identitet“. Poznati `operationId` mora biti vezan za tačan sadržaj operacije. Isti identitet sa drugim payload-om ili neodgovarajućim digest-om predstavlja konflikt, a tiho prihvatanje bi moglo da ostavi različite podatke na replikama pod istom oznakom operacije.

**Predvidi pre pokretanja — pa uporedi.** Da li je drugi payload bezbedan ako mu ponovo ispravno izračunamo digest? Nije. Ispravan digest dokazuje sadržaj te poruke, ali ne dozvoljava zamenu sadržaja koji je već vezan za postojeći identitet.

**Kako čitati dokaze.** Prvo izdvoji originalnu operaciju i njen trajni trag. Zatim poveži konfliktnu poruku sa `409 OPERATION_CONFLICT`, nepromenjenim originalnim zapisima i odsustvom novog apply-ja. Uporedi i stanje pogođene particije: ona mora da prestane da radi kao zdrava. Nemoj zahtevati da konflikt sam bude upisan kao novi replikacioni frame; odgovor, trace i stanje dokazuju odbijanje.

**Na odbrani — primer obrazloženja.** „Duplikat ponavlja istu operaciju, a konflikt pokušava da pod istim identitetom podmetne drugu. Zato proveravam i identitet i sadržaj. Posle konflikta originalni podatak nije zamenjen, a particija je označena kao neuspešna.“ Pokaži razliku između ova dva slučaja u konkretnim porukama.

**Promeni jedan uslov — odgovor.** Da li je konflikt manje ozbiljan ako je original već primenjen? Nije. Identitet ostaje vezan za originalni sadržaj i nakon apply-ja; zabranjeni su i zamena vrednosti i dodatni engine apply.

**Granica dokaza.** Test dokazuje otkrivanje i ograničavanje konkretnog konflikta. Ne zahteva da sve ostale particije na istom čvoru postanu neupotrebljive i ne proverava automatsku popravku pogođene particije.

- **Svrha/invarijante:** dokazati D8: jedan identitet operacije trajno je vezan za jednu kanonsku mutaciju i digest.
- **Priprema:** stvorite i potpuno primenite jednu operaciju, sačuvajte snimak dnevnika/statusa dodeljenih replika i klonirajte zaustavljene volumene za destruktivne potprimere.
- **Postupak/otkaz:** pošaljite isti ID operacije u PREPARE-u sa (a) promenjenom vrednošću i ponovo izračunatim digest-om, (b) promenjenim payload-om, ali originalnim digest-om i (c) promenjenom vrstom mutacije. U drugom klonu napravite pauzirano stanje sa samo PREPARE-om i ubrizgajte konflikt pre commit-a.
- **Zahtevani oracle:** svaki konflikt vraća `409 OPERATION_CONFLICT`, ne dopisuje okvir, ne primenjuje LSM mutaciju i identifikuje postojeću operaciju/digest bez otkrivanja bajtova vrednosti. Pogođena particija prelazi u izričito neuspešno stanje protokola i odbija kasnije operacije za koje je potrebna nadležnost; nepovezane particije ostaju upotrebljive. Offline inspekcija i dalje potvrđuje nepromenjene originalne okvire; sam odbijeni konflikt dokazuje se zabeleženim odgovorom, strukturiranim tragom i izveštajem testa, umesto izmišljanjem okvira u dnevniku.
- **Dozvoljeni ishodi:** ceo čvor može prijaviti `DEGRADED` ili `FAILED` prema dokumentovanom objedinjavanju statusa životnog ciklusa, ali ne sme prijaviti pogođenu particiju kao spremnu.
- **Zabranjeni ishodi:** last-writer-wins za jednak ID operacije, prihvatanje digest-a koji pozivalac pošalje bez ponovnog izračunavanja, dopisivanje konflikta pre odbijanja, prećutni izbor jednog payload-a ili onesposobljavanje nepovezanih particija.
- **Varijacije nastavnog osoblja:** konfliktno polje, replika/uloga, postojeće potvrđeno naspram pripremljenog stanja i redni broj operacije.
- **Pitanja za odbranu:** Zašto je konflikt ozbiljniji od obične nepravilne poruke? Koji trajno sačuvani bajtovi omogućavaju ponovo pokrenutom inspektoru da dokaže prvu vrednost?

#### `CP2-REP-007` — Konkurentne mutacije u jednoj particiji

**Šta se ovde uči.** Više istovremenih zahteva unutar jedne particije mora da dobije jedan zajednički redosled. Različiti ključevi u istoj particiji ne stvaraju nezavisne tokove dodele `partitionSeq`. Pravilo o jednoj foreground mutaciji štiti kontinualan prefiks operacija i sprečava da naredna mutacija preskoči prethodnu dok je ona na propisanoj granici.

**Predvidi pre pokretanja — pa uporedi.** Prvi zahtev je zaustavljen posle trajnog `PREPARE`, pre slanja backup-ima. Sme li drugi zahtev za drugi ključ iste particije već dobiti sledeći redni broj i napraviti svoj `PREPARE`? Ne. U ovom testu i dodela sledeće sekvence mora da sačeka oslobađanje prethodne foreground mutacije.

**Kako čitati dokaze.** Dok hook drži prvi zahtev, proveri da ostali nemaju novu dodeljenu sekvencu ni `PREPARE`. Posle otpuštanja rekonstruiši redosled po `partitionSeq` i primeni ga na referentni model. Za ponavljani ključ pobednik je poslednja mutacija u tom redosledu. Početak niti ili redosled pristizanja HTTP odgovora nije pouzdana zamena za taj dokaz.

**Na odbrani — primer obrazloženja.** „Istovremeni pozivi ne moraju u svakom pokretanju da pobede istim redom. Zahtevam jedan dozvoljen redosled bez rupa, koji sve replike dele, i proveravam stanje prema njemu.“ Pokaži i zaustavljeno stanje i završni prefiks, a ne samo krajnju vrednost jednog ključa.

**Promeni jedan uslov — odgovor.** Šta ako drugi poziv počne tek pošto se prvi uspešno završi? Tada ne govorimo o slobodnom redosledu konkurentnih poziva: drugi mora doći posle prvog. Preklapanje zahteva daje više mogućih rasporeda, ali ne briše već potvrđen realni redosled.

**Granica dokaza.** Serijalizacija jedne particije ne dokazuje nezavisnost različitih particija. Implementacija sa jednim globalnim zaključavanjem mogla bi zadovoljiti deo ovog testa, a pasti na sledećem.

- **Svrha/invarijante:** dokazati D3/D5 i pravilo jedne operacije u toku pri stvarnom preklapanju klijentskih poziva.
- **Priprema:** izaberite najmanje osam ključeva koji hash-ovanjem pripadaju istoj particiji, uključujući ponovljene operacije nad jednim ključem. Aktivirajte `replication.primary.after-prepare-force.before-send` sa `PAUSE` za prvi zahtev.
- **Postupak/otkaz:** pokrenite prvi PUT i sačekajte dokaz da je hook dostignut. Pozovite preostale PUT/overwrite/DELETE operacije konkurentno preko različitih ulaznih čvorova i zabeležite istoriju njihovih pozivanja/završavanja. Otpustite prvi poziv i sačekajte sve pozive i potpunu konvergenciju.
- **Zahtevani oracle:** dok je izvršavanje pauzirano, samo prva operacija poseduje slot particije; ne dodeljuje se nijedan drugi redni broj niti se dopisuje PREPARE. Posle otpuštanja svaka uspešna mutacija dobija jedan jedinstven redni broj u neprekinutom nizu, a svaka replika ima istu uređenu listu operacija/digest-a. Konačne vrednosti po ključu odgovaraju primeni redosleda rednih brojeva particije; poštuje se vremenski poredak poziva koji se ne preklapaju. Nijedan uspešan odgovor ne prethodi svom kvorumu primenjenih kopija.
- **Dozvoljeni ishodi:** konkurentno pozvane operacije mogu preuzeti slot bilo kojim redosledom; izveštaj izvodi prihvaćeni potpuni redosled iz ID-jeva operacija, umesto da pretpostavlja redosled pokretanja niti.
- **Zabranjeni ishodi:** duplirani redni broj/praznina u rednim brojevima, dve istovremeno pripremljene operacije, konačno stanje zasnovano na redosledu pristizanja odgovora umesto na redosledu particije, deadlock ili gubitak uspešne mutacije.
- **Varijacije nastavnog osoblja:** nivo konkurentnosti, kolizije ključeva, kombinacija operacija, ulazni čvorovi, prvi pauzirani zahtev i seed raspoređivača.
- **Pitanja za odbranu:** Koji događaj dodeljuje redosled? Zašto redosled pozivanja nije dovoljan oracle za pozive koji se preklapaju?

#### `CP2-REP-008` — Pauzirana particija ne blokira drugu

**Šta se ovde uči.** Jedinica serijalizacije je particija. Dve particije na istom primary čvoru dele proces i resurse, ali čekanje mrežne potvrde za jednu ne sme automatski da zaustavi nezavisne operacije druge. Ovo razlikuje opravdano uređivanje jednog toka od nepotrebnog blokiranja celog čvora.

**Predvidi pre pokretanja — pa uporedi.** Particija A je zaustavljena na replikacionom hook-u. Sme li svih 20 mutacija particije B da ostane blokirano samo zato što A drži zajednički čvor? Ne. Upravo zato se bira isti primary: uspeh B dok je A i dalje zadržana otkriva da nije uvedeno globalno čekanje oko replikacije.

**Kako čitati dokaze.** Prvo dokaži da obe particije zaista imaju isti primary i da je A dostigla hook. Zatim, pre otpuštanja A, pokaži završene mutacije, `GET` i interni lokalni scan za B. Vremenska oznaka uspeha B u odnosu na otpuštanje A daje jači dokaz od završnog stanja pročitanog tek kada obe particije nastave rad.

**Na odbrani — primer obrazloženja.** „A je ostala zaustavljena dok je B završavala rad. Time proveravam opseg zaključavanja, a ne samo krajnju ispravnost podataka. Svaka particija mora da zaštiti svoj redosled bez držanja globalne brave tokom mrežnog čekanja.“ Pokaži isti interval u trace-u obe particije.

**Promeni jedan uslov — odgovor.** Da li javni globalni `SCAN` može da zameni lokalni scan particije B kao dokaz njene nezavisnosti? Ne može pouzdano: globalni scan obuhvata i A. Njegovo čekanje ne bi samo po sebi pokazalo da je nezavisni lokalni rad B blokiran.

**Granica dokaza.** Test proverava napredovanje nezavisne particije u zadatoj kontrolisanoj pauzi. Ne postavlja dodatni benchmark propusnosti, ne obećava potpuno odsustvo deljenja resursa i ne uvodi globalnu transakciju između A i B.

- **Svrha/invarijante:** dokazati konkurentnost na nivou particije i odsustvo brave za ceo čvor koja se drži tokom mrežnih/protokolskih čekanja.
- **Priprema:** izaberite dve particije sa istim primarnim storage čvorom (na primer 0 i 5 na reviziji `1`) i validne ključeve za svaku. Aktivirajte filtriranu pauzu posle lokalnog PREPARE force-a particije A, pre slanja.
- **Postupak/otkaz:** pokrenite PUT za A i sačekajte dokaz da je hook dostignut. Dok je A zadržana, izvršite najmanje 20 uzastopnih/konkurentnih mutacija, uz GET zahteve i jedno direktno validirano interno skeniranje lokalno za particiju B, koristeći različite ulazne putanje rutiranja gde je primenljivo. Javno distribuirano skeniranje namerno se ne koristi za ovu proveru jer mora da sačeka i particiju A. Zatim otpustite A i dovršite/usaglasite obe particije.
- **Zahtevani oracle:** operacije nad B dodeljuju neprekinute redne brojeve lokalne za B, postižu kvorume primenjenih kopija, vraćaju tačne rezultate unutar uobičajenih ograničenih rokova i nikada ne dotiču dnevnik/slot particije A. A ostaje samo pripremljena i nevidljiva do otpuštanja. Konačni modeli po particijama i indeksi svih replika su tačni; trag dokazuje da nijedan monitor na nivou celog čvora ne poseduje obe putanje.
- **Dozvoljeni ishodi:** nadmetanje za CPU može promeniti proteklo vreme; ispravnost se proverava ograničenim rokovima servisa i uzročnim završavanjem dok je A i dalje vidljivo pauzirana.
- **Zabranjeni ishodi:** B čeka otpuštanje A, zajednički globalni redni broj, okvir u dnevniku pogrešne particije, metadata brava koja se drži tokom RPC faze particije A ili scan koji izmišlja pripremljenu vrednost A.
- **Varijacije nastavnog osoblja:** par particija sa zajedničkom primarnom ili pomoćnom replikom, protokolski hook koji pauzira A, obim opterećenja B i ulazni čvorovi.
- **Pitanja za odbranu:** Pokažite instancu/ključ brave za svaku particiju. Koji dokaz pokazuje da je B završena pre otpuštanja A, a ne tek posle?

#### `CP2-REP-009` — Uredno ponovno pokretanje posle potpune konvergencije

**Šta se ovde uči.** Čist restart mora da obnovi i podatke i identitet napretka replikacije. Samo vraćanje završnih vrednosti nije dovoljno: ako čvor zaboravi već korišćene identitete ili nastavi pogrešnom sekvencom, sledeća operacija može da naruši istoriju iako prvi `GET` posle pokretanja izgleda ispravno.

**Predvidi pre pokretanja — pa uporedi.** Sve vrednosti su tačne posle restarta, ali sledeći upis ponovo koristi prethodni `partitionSeq`. Da li test prolazi? Ne. Nastavak mora da koristi naredni odgovarajući redni broj i da sačuva vezu identiteta sa prethodno obrađenim sadržajem.

**Kako čitati dokaze.** Pre gašenja zabeleži model podataka i potpuno konvergirane prefikse svih particija. Posle ponovnog pokretanja svih osam procesa uporedi javna čitanja, identitete i indekse sa tim zapisom, pa proveri sledeću mutaciju. Traži isti logički sadržaj na replikama; fizički raspored SSTable fajlova i lokalne engine sekvence ne moraju biti jednaki između različitih replika.

**Na odbrani — primer obrazloženja.** „Pre gašenja sam dokazao da nema nerešenih operacija. Posle pokretanja proveravam da su trajni podaci i replikacioni prefiks obnovljeni, a da nova mutacija nastavlja istoriju umesto da je započinje ispočetka.“ Pokaži snimke pre i posle i identitet prvog sledećeg upisa.

**Promeni jedan uslov — odgovor.** Da li isti dokaz važi ako se čvor ugasi sa nerešenim `PREPARE` zapisom ili tokom commit-a? Ne. To više nije uslov ovog clean-restart testa. Takav eksperiment zahteva odgovarajući recovery ugovor i ne sme se predstaviti kao isti CP2 scenario.

**Granica dokaza.** Prolazak dokazuje oporavak iz čistog, potpuno konvergiranog stanja. Ne dokazuje CP3 oporavak posle pada, automatski izbor novog primary-ja ili saniranje dugotrajne mrežne particije.

- **Svrha/invarijante:** dokazati da se ispravno potvrđeno stanje i distribuirani napredak rekonstruišu iz trajnih dnevnika i CP1 engine-a, a ne iz nestalne memorije peer-ova.
- **Priprema:** nov klaster i nezavisan model sa 16 mapa. Napravite najmanje 200 uspešnih mutacija koje pokrivaju svaku particiju, prepisivanja, prazne vrednosti i tombstone zapise; prinudno pokrenite nekoliko lokalnih flush operacija. Sačekajte konvergenciju svih replika.
- **Postupak/otkaz:** zabeležite normalizovane metapodatke i prefiks operacija/indekse svake replike; uredno zaustavite svih osam procesa, sačuvajte volumene i ponovo pokrenite nove procese drugačijim redosledom. Ne ponavljajte bootstrap destruktivno.
- **Zahtevani oracle:** metapodaci ostaju na reviziji `1`; svaka dodeljena replika proverava i ponovo primenjuje svoj dnevnik, unakrsno proverava identitete u engine-u i dostiže odgovarajuću spremnu ulogu. Za svaku particiju tri replike imaju jednake distribuirane liste operacija/digest-a i jednake neprekinute indekse, sledeći redni broj primarne replike je prethodni commit plus jedan i ne pojavljuje se duplirani okvir/primena WAL-a tokom oporavka. Tačni GET rezultati i globalni scan rezultati preko svih ulaznih čvorova jednaki su modelu.
- **Dozvoljeni ishodi:** lokalni ID-jevi fajlova engine-a, raspored u MemTable/SSTable, Raft term/lider i lokalni redni brojevi mogu se razlikovati dok se distribuirani identiteti i logički zapisi slažu.
- **Zabranjeni ishodi:** resetovan redni broj, ponovna primena operacije pod novim lokalnim rednim brojem, korišćenje stanja peer-ova kao jedinog izvora oporavka, prihvatanje nepodudaranja dnevnika/engine-a ili spremnost pre provere svih dodeljenih particija.
- **Varijacije nastavnog osoblja:** opterećenje/seed, mesta flush operacija, redosled zaustavljanja/pokretanja, lider, ulazni čvor za proveru i dužina istorije particije.
- **Pitanja za odbranu:** Rekonstruišite jednu izabranu particiju samo iz fajlova. Kako APPLIED posle ponovnog pokretanja upućuje na odgovarajući zapis u CP1 engine-u?

#### `CP2-REP-010` — Idempotentna lokalna primena potvrđene operacije

**Šta se ovde uči.** Između trajnog engine apply-ja i replikacionog `APPLIED` markera postoji granica na kojoj podatak već može biti primenjen. Zato engine mora trajno da pamti vezu operacije sa njenom prvom lokalnom sekvencom. Provera samo replikacionog markera ne bi sprečila ponovnu primenu kada se ista commit-ovana operacija ponovo obradi.

**Predvidi pre pokretanja — pa uporedi.** Ako drugi poziv `applyCommitted` dobije isti identitet i isti digest, sme li da vrati novu lokalnu sekvencu zato što je vrednost ostala ista? Ne. Isti vidljivi bajtovi nisu dovoljan dokaz idempotentnosti: mora da vrati prvu lokalnu sekvencu bez dodatnog WAL zapisa.

**Kako čitati dokaze.** U direktnom delu uporedi rezultat prvog i ponovljenog produkcionog poziva, fizički WAL i rezultat posle ponovnog pokretanja engine-a. U klasterskom delu zaustavi izvršavanje posle lokalnog apply-ja, pre markera, pa pošalji duplikat `COMMIT`. Duplikat sme da sačeka postojeći mutex; bitno je da, kada se obrada završi, nije nastala druga mutacija.

| Dokaz | Šta potvrđuje |
|---|---|
| Isti `operationId` i digest vraćaju prvu lokalnu sekvencu. | Ponovljeni poziv prepoznaje istu već primenjenu operaciju. |
| WAL nema dodatnu mutaciju, uključujući proveru posle restarta engine-a. | Zaštita nije samo privremena memorijska evidencija. |
| Posle otpuštanja hook-a u dnevniku posmatrane replike postoji tačno jedan odgovarajući `APPLIED`. | Replikaciona evidencija završava istu operaciju bez dupliranja efekta. |

**Na odbrani — primer obrazloženja.** „Vrednost može ostati ista čak i kada je implementacija pogrešno napravila dva WAL zapisa. Zato proveravam i trajni identitet, lokalnu sekvencu i fizički broj mutacija.“ Objasni razliku između engine evidencije primene i kasnijeg replikacionog markera.

**Promeni jedan uslov — odgovor.** Šta ako isti identitet ponovo stigne sa drugim digest-om? To nije bezopasan retry. U zasebnom fixture-u mora nastati propisani konflikt, bez druge primene i bez prepisivanja originalnog sadržaja.

**Granica dokaza.** Direktni restart engine-a i kontrolisana klasterska pauza proveravaju trajnu idempotentnost. Ne predstavljaju zahtev da klaster u CP2 automatski oporavi pad na proizvoljnoj nerešenoj replikacionoj granici.

- **Svrha/invarijante:** dokazati usko definisanu vezu COMMIT→engine→APPLIED i D7 nezavisno od spoljnog RPC handler-a duplikata.
- **Priprema:** koristite produkciono proširenje CP1 engine-a u integracionom fixture-u unutar procesa ili test kontejneru sa čistim engine-om particije. Napravite jedan validan potvrđen identitet/digest operacije i zabeležite dužinu WAL-a engine-a, sledeći lokalni redni broj i indeks distribuiranih identiteta.
- **Postupak/otkaz:** pozovite `applyCommitted` dvaput sa argumentima identičnim bajt po bajt, ponovo pokrenite engine i pozovite ga treći put. Izvršite i potprimer u klasteru koji pauzira `replication.replica.after-local-apply.before-applied-marker`, isporučuje duplirani COMMIT, otpušta hook i postiže konvergenciju. Na kraju u izolovanom fixture-u pokušajte isti identitet operacije sa drugačijim digest-om.
- **Zahtevani oracle:** prvi poziv izvršava jedan WAL force/primenu i vraća svoj lokalni redni broj; identični pozivi pre/posle ponovnog pokretanja vraćaju isti redni broj i ne troše nove WAL bajtove, redni broj, MemTable verziju niti uvećavaju brojač primene. Pauzirani potprimer u klasteru takođe stvara jedan zapis u engine-u i kasnije jedan APPLIED marker. Drugačiji digest daje eksplicitan konflikt bez promene stanja.
- **Dozvoljeni ishodi:** duplirani COMMIT blokiran iza mutex-a particije može odgovoriti tek posle APPLIED; direktni fixture proširenja dokazuje trajno sačuvanu idempotentnost same metode.
- **Zabranjeni ishodi:** skup duplikata koji postoji samo u memoriji, dodeljivanje novog lokalnog rednog broja posle ponovnog pokretanja, poređenje request ID-ja umesto distribuiranog identiteta/digest-a ili uspešan odgovor za konfliktne bajtove.
- **Varijacije nastavnog osoblja:** čvor/particija, PUT/DELETE/prazna vrednost, broj ponovljenih primena, tačka ponovnog pokretanja i hook za pauziranje primarne naspram pomoćne replike.
- **Pitanja za odbranu:** Gde se u WAL/SSTable čuva distribuirani identitet? Zašto APPLIED sledi posle engine force-a i koju granicu pada procesa će koristiti Checkpoint 3?

### 32.4 Distribuirano skeniranje — 6 testova

| ID | Scenario | Ključni dokaz |
|---|---|---|
| `CP2-SCN-001` | Slanje na svih 16 particija i spajanje | Uspešan scan proverava po jedan potpun podrezultat za svaku particiju i globalno ih spaja. |
| `CP2-SCN-002` | Globalni limit posle spajanja | Limit se niti deli među particijama niti primenjuje prema redosledu pristizanja. |
| `CP2-SCN-003` | Verzije, tombstone zapisi i prazne vrednosti | Distribuirani scan čuva tačnu CP1 logičku semantiku između particija. |
| `CP2-SCN-004` | Isti scan preko svakog ulaznog čvora | Svaki storage ulazni čvor može koordinirati ekvivalentan scatter–gather. |
| `CP2-SCN-005` | Nedostajući ili nevalidan podrezultat | Ne vraća se delimična lista stavki kada bilo koja obavezna particija nije dokazana. |
| `CP2-SCN-006` | Kontrolisane konkurentne mutacije | Svaka particija daje validan lokalni snapshot; globalni snapshot se ne obećava. |

#### `CP2-SCN-001` — Slanje na svih 16 particija i globalno spajanje

**Šta se ovde uči.** Hash particionisanje ne čuva leksikografski redosled. Ključevi jednog opsega mogu biti raspoređeni po svih 16 particija, pa koordinator prvo prikuplja i proverava lokalne rezultate, a tek zatim ih globalno spaja. Ispravno sortiran mali uzorak sam po sebi ne dokazuje da nijedna particija nije preskočena.

**Predvidi pre pokretanja — pa uporedi.** Ako particija `0` odgovori prva, smeju li njene stavke prve u javni odgovor? Ne. Broj particije i brzina odgovora ne određuju redosled ključeva. Neka sporija particija može sadržati globalno najmanji ključ.

**Kako čitati dokaze.** Prvo proveri skup identiteta logičkih podrezultata: mora sadržati svaku particiju `0..15` jednom, sa potpunim i validnim rezultatom. Zatim nezavisno proveri globalni ASCII redosled, granice opsega i dekodirane bajtove vrednosti. Broj mrežnih poziva može zavisiti od grupisanja transporta, ali broj dokazanih logičkih particija ostaje 16.

**Na odbrani — primer obrazloženja.** „Ne nadovezujem odgovore onako kako stignu. Potpunost dokazujem skupom particija, ispravnost svakog toka njegovom validacijom, a konačan redosled spajanjem prema ključu.“ Pokaži bar jedan par ključeva čiji se redosled razlikuje od redosleda pristizanja njihovih podrezultata.

**Promeni jedan uslov — odgovor.** Šta ako jedna particija nema nijedan ključ u traženom opsegu? I dalje je potreban njen validan, potpun prazan podrezultat. Odsustvo podataka je informacija koju mora da potvrdi odgovarajuća particija; koordinator je ne sme pretpostaviti.

**Granica dokaza.** Ovaj scenario koristi stabilne, konvergirane podatke i veliki limit. Ne dokazuje ponašanje pri malom globalnom limitu, nevalidnom podrezultatu ili konkurentnim promenama; ta pitanja proveravaju naredni slučajevi.

- **Svrha/invarijante:** dokazati D11 i celu putanju scatter–validate–merge, a ne samo da je nekoliko ključeva slučajno sortirano.
- **Priprema:** generišite najmanje tri ključa unutar opsega za svaku particiju i nekoliko ključeva izvan izabranog poluotvorenog opsega. Sačuvajte determinističke binarne vrednosti, postignite potpunu konvergenciju, napravite nezavisan globalni uređeni model i resetujte scan brojače na svim čvorovima.
- **Postupak/otkaz:** pošaljite jedan scan preko storage ulaznog čvora koji nije primarna replika, sa limitom većim od broja živih ključeva u opsegu. Nasumično odložite izabrane odgovore podskeniranja tako da se redosled particija razlikuje od redosleda pristizanja.
- **Zahtevani oracle:** trag sadrži tačno jedno uspešno logičko podskeniranje za svaku particiju `0..15`, adresirano pomoću jedne zabeležene mape sa revizijom `1`. Svaki rezultat je potpun, lokalno sortiran, sa validnim digest-om i vlasništvom i nosi odgovarajuće granice/epohu. Javni izlaz je tačan globalno sortiran isečak modela, sadrži tačne dekodirane bajtove i prijavljuje svih 16 posmatranih parova particija/epoha numeričkim redosledom. Promena brojača koordinatora pokazuje jedan započet/uspešan scan i 16 poslatih zahteva/logičkih rezultata; primarne replike ukupno primaju 16.
- **Dozvoljeni ishodi:** transportno grupisanje i redosled pristizanja odgovora mogu se razlikovati; logički trag/brojači i dalje moraju prikazivati 16 rezultata.
- **Zabranjeni ishodi:** upiti samo particijama za koje deluje verovatno da sadrže ključeve, nadovezivanje prema redosledu particija/pristizanja, materijalizacija jednim GET-om po stavci, prihvatanje podataka sa pogrešnim hash vlasništvom ili odgovor pre validacije svih 16 rezultata.
- **Varijacije nastavnog osoblja:** opseg, raspodela ključeva, ulazni čvor, odložene particije, vrednosti, prazne particije i dovoljno veliki limit.
- **Pitanja za odbranu:** Zašto leksikografski rani ključ može biti u bilo kojoj particiji? Koje provere se izvršavaju pre slanja prve javne stavke?

#### `CP2-SCN-002` — Globalna primena limita posle spajanja

**Šta se ovde uči.** Javni limit `L` ograničava globalni rezultat, a ne broj mesta unapred rezervisanih za svaku particiju. Jedna particija može sadržati svih prvih `L` ključeva. Dovoljno je zatražiti do `L` lokalnih kandidata od svake particije: ključ iza prvih `L` u jednom lokalnom toku već ima najmanje `L` prethodnika i zato ne može u globalnih prvih `L`.

**Predvidi pre pokretanja — pa uporedi.** Zašto je pogrešno poslati `ceil(L/16)` svakoj particiji? Pogledaj mali ilustrativni skup ispod za `L=3`, opseg `[k0000,k0050)` i samo ova četiri živa ključa. Particije su izračunate propisanom SHA-256 funkcijom. Ovaj primer objašnjava pravilo; obavezni scenario i dalje koristi najmanje 40 ključeva i `L=7`.

| Ključ u ASCII redosledu | Particija | Mesto u globalnom rezultatu za `L=3` |
|---|---|---|
| `k0000` | `7` | 1 |
| `k0035` | `7` | 2 |
| `k0048` | `7` | 3 |
| `k0049` | `6` | Ne ulazi u prva tri. |

Slanje kvote `ceil(3/16)=1` sakrilo bi `k0035` i `k0048` od koordinatora. Slanje punog limita `3` svakoj od svih 16 particija omogućava tačan rezultat; ostale particije u ovom malom primeru vraćaju prazne validne rezultate.

**Kako čitati dokaze.** Na hook-u pre merge-a proveri svih 16 podzahteva sa `limit=7`, svih 16 validiranih rezultata i odsustvo započetog javnog odgovora. Zatim uporedi prvih sedam stavki sa nezavisnim modelom. Gornja granica `16×7` opisuje kandidate, ne javni izlaz: izlaz ima najviše sedam stavki.

**Na odbrani — primer obrazloženja.** „Lokalni limit je dovoljan broj kandidata, a globalni limit primenjujem nakon poređenja tokova. Ne mogu unapred znati koliko će pobedničkih ključeva dati koja particija.“ Na tabeli objasni i zašto rano pristigli `k0049` ne sme da potisne zakasneli manji ključ.

**Promeni jedan uslov — odgovor.** Ako postavimo `L=1`, da li je dozvoljeno uzeti prvu pristiglu stavku? Nije. Potrebni su validni rezultati svih particija, a zatim globalni minimum među njihovim kandidatima, bez obzira na brzinu odgovora.

**Granica dokaza.** Mali kontraprimer nije zamena za obavezni fixture, pregled ograničenja memorije ili dokaze k-strukog spajanja. Tačan izlaz sam po sebi ne otkriva implementaciju koja interno skenira i sortira neograničen skup.

- **Svrha/invarijante:** dokazati suptilno pravilo slanja celog limita svakoj particiji i ograničeno k-struko spajanje, umesto kvote po particiji ili politike prvog pristiglog odgovora.
- **Priprema:** napravite najmanje 40 ključeva unutar opsega čijih prvih 12 u globalnom ASCII redosledu obuhvata više particija. Uključite particiju koja čuva nekoliko globalno najmanjih ključeva. Neka javni limit bude `L=7`; izračunajte tačnih prvih sedam pomoću nezavisnog uređenog modela.
- **Postupak/otkaz:** odložite odgovore koji sadrže leksikografski najmanje kandidate i dozvolite da particije sa većim ključevima odgovore prve. Aktivirajte `scan.distributed.after-subresponses.before-merge` sa `PAUSE`, pregledajte sve zabeležene podzahteve/rezultate, otpustite pauzu i primite odgovor.
- **Zahtevani oracle:** svih 16 podzahteva nosi ceo javni limit `7`; nijedan ne dobija `ceil(7/16)`, nulu ili prilagodljivu kvotu zasnovanu na pristizanju. Na hook-u postoji 16 proverenih logičkih rezultata i javni odgovor još nije započet. Konačni izlaz sadrži tačno prvih sedam stavki globalnog modela, redom; osma stavka se ne pojavljuje. Broj kandidata je najviše `16×7`, a dijagnostika spajanja odgovara redu sa prioritetom za 16 tokova.
- **Dozvoljeni ishodi:** particija sa manje od sedam živih stavki u opsegu vraća sve; implementacija može prestati da čita validirane iteratore nakon emitovanja sedam stavki.
- **Zabranjeni ishodi:** sedam stavki iz rano pristiglog odgovora, po sedam stavki po particiji u javnom izlazu, zahtevanje neograničenih lokalnih skeniranja, sortiranje neograničenog nadovezanog skupa ili promene rezultata uzrokovane redosledom pristizanja odgovora.
- **Varijacije nastavnog osoblja:** `L`, uključujući `1` i maksimum, raspodela najmanjih ključeva, odložene particije, prazne particije i granice.
- **Pitanja za odbranu:** Dajte kontraprimer za deljenje `L` sa 16. Zašto svih 16 odgovora mora da se proveri čak i kada je sedam kandidata već dostupno?

#### `CP2-SCN-003` — Verzije, tombstone zapisi i prazne vrednosti

**Šta se ovde uči.** Distribuirani scan spaja logičke lokalne poglede. Jedan ključ može imati više fizičkih verzija u MemTable/SSTable strukturama, ali izlaz treba da sadrži samo njegovu važeću živu vrednost. Tombstone uklanja ključ iz rezultata; vrednost dužine nula ostavlja ključ u rezultatu.

**Predvidi pre pokretanja — pa uporedi.** Stara vrednost je u SSTable-u, noviji tombstone u MemTable-u. Sme li koordinator da dobije staru vrednost zato što je fajl na disku? Ne. Lokalni scan mora da primeni pravila verzija i brisanja pre nego što predstavi svoj logički rezultat.

**Kako čitati dokaze.** Za granične ključeve uporedi članstvo u `[start,end)`: donja granica se uključuje, gornja ne. Za prepisane i obrisane ključeve prati istoriju do poslednje važeće operacije, nezavisno od fizičkog smeštaja. Za praznu vrednost proveri prisutan ključ i tačno nula dekodiranih bajtova. Posebno proveri da pripremljena, još necommit-ovana mutacija nije procurila u izlaz.

**Na odbrani — primer obrazloženja.** „Lokalni engine uklanja fizičke duplikate i tumači tombstone, a koordinator proverava ugovor podrezultata i globalno ga spaja. Prazna vrednost je podatak; obrisan ključ nije stavka rezultata.“ Pokaži oba slučaja u modelu i javnom odgovoru.

**Promeni jedan uslov — odgovor.** Da li `start=end` predstavlja uspešan scan bez stavki? Ne. Takav zahtev je nevalidan. Uspešan prazan rezultat dobija se za validan opseg sa `start<end` u kome nema živih ključeva.

**Granica dokaza.** Ispravni rezultati kroz različit fizički raspored ne zahtevaju identične SSTable fajlove na replikama. Test ne daje globalni snapshot konkurentnih promena i ne dozvoljava da koordinator prikriva nevalidne lokalne rezultate naknadnim „popravljanjem“.

- **Svrha/invarijante:** dokazati da distribuirani scan objedinjuje logički pogled CP1 engine-a i ne otkriva fizičke verzije ili pripremljene podatke.
- **Priprema:** u najmanje osam particija napravite prepisivanja starih vrednosti novim, brisanja, ponovljena brisanja nepostojećih ključeva, prazne vrednosti i nekoliko ključeva tačno ispod/na/iznad izabranih granica opsega. Pokrenite flush operacije tako da zapisi budu raspoređeni po aktivnim/nepromenljivim MemTable strukturama i više SSTable fajlova; postignite potpunu konvergenciju.
- **Postupak/otkaz:** izvršite skeniranja celog opsega, više poluotvorenih podopsega, validnih opsega bez živih rezultata i sa limitima oko broja rezultata, preko različitih ulaznih čvorova. (`start >= end` ostaje nevalidno prema fajlu 01, odeljak 18.1; to nije uspešan „prazan opseg“.) Tokom jednog pokretanja zadržite nezavisno prepisivanje u samo pripremljenom stanju, kao u `CP2-REP-004`.
- **Zahtevani oracle:** svaki rezultat tačno odgovara nezavisnom modelu najnovijih živih vrednosti: samo najnovije potvrđene vrednosti, bez tombstone zapisa, bez obrisanih/nepostojećih ključeva, prazna vrednost je prisutna, strog ASCII redosled, ispravan `[start,end)` i globalni limit. Pripremljena vrednost se nikada ne pojavljuje. Hash svakog vraćenog ključa odgovara particiji koja ga prijavljuje, a ključ se globalno pojavljuje jednom.
- **Dozvoljeni ishodi:** scan može čekati na bravu particije pripremljene mutacije; ako se završi pre commit-a, prikazuje staro stanje, a posle commit-a može prikazati novo stanje u skladu sa zabeleženim lokalnim snapshot-om.
- **Zabranjeni ishodi:** duplirane fizičke verzije, tombstone kodiran kao prazna vrednost, ponovno pojavljivanje stare vrednosti, uključena gornja granica, UTF-8 redosled prema lokalnim jezičkim pravilima, pripremljena vrednost ili duplirani ključ između particija.
- **Varijacije nastavnog osoblja:** raspored MemTable/SSTable struktura, istorije mutacija, granični ključevi, prazne vrednosti, opseg/limit i pripremljeni PUT naspram DELETE-a.
- **Pitanja za odbranu:** Na kom sloju se fizičke verzije uklanjaju iz scan rezultata? Kako koordinator proverava da je ključ vratila njegova prava particija?

#### `CP2-SCN-004` — Ekvivalentan scan preko svakog ulaznog čvora

**Šta se ovde uči.** Ulazni storage čvor ima ulogu koordinatora konkretnog javnog scan zahteva. Nije potreban poseban unapred određeni ruter. Koordinator mora jednako da tretira particiju dostupnu lokalnim pozivom i particiju dostupnu preko mreže: obe daju podrezultat sa istim pravilima validacije.

**Predvidi pre pokretanja — pa uporedi.** Ako jedan ulazni čvor poseduje više primary particija nego drugi, sme li za isti stabilni skup da vrati drugačije stavke? Ne. Menja se fizički put podzahteva, ali isti opseg i limit nad nepromenjenim podacima daju isti uređeni rezultat.

**Kako čitati dokaze.** Za svaki od pet izolovanih poziva zabeleži ulazni čvor, njegov jedan početak i konačan ishod koordinacije, kao i svih 16 logičkih podskeniranja. Uporedi stavke i listu posmatranih particija. Različiti request/message ID-jevi i vreme dolaska nisu razlika u korisničkom sadržaju koju test traži.

**Na odbrani — primer obrazloženja.** „Koordinator je čvor kome je klijent poslao ovaj zahtev. On čuva prvobitni rok, prikuplja kompletan skup i spaja rezultate. Činjenica da neku particiju može pozvati u istom procesu ne oslobađa ga validacije.“ Pokaži jedan lokalni i jedan udaljeni podrezultat u istom trace-u.

**Promeni jedan uslov — odgovor.** Ako izmenimo redosled kašnjenja pododgovora pri svakom ulaznom čvoru, da li moramo dobiti iste ID-jeve poruka i istu hronologiju? Ne. Zahtevana jednakost odnosi se na logičke stavke i propisane dokaze potpunosti, uz dozvoljene razlike transporta.

**Granica dokaza.** Pet ekvivalentnih poziva na stabilnim podacima dokazuje nezavisnost rezultata od ulaznog čvora u ovom scenariju. Ne dokazuje iste rezultate za pozive između kojih se menjaju podaci niti otpornost na proizvoljan pad primary-ja.

- **Svrha/invarijante:** dokazati da je scatter–gather koordinacija funkcija ulaznog čvora i da ne zavisi od kontaktiranja posebnog rutera ili metadata čvora.
- **Priprema:** netrivijalni potpuno usaglašeni podaci u svih 16 particija i jedan tačan nezavisan rezultat opsega. Resetujte brojače pre svakog izolovanog poziva.
- **Postupak/otkaz:** pošaljite javni scan sa identičnim bajtovima, uz različite request ID-jeve, po jednom preko svakog čvora `storage-1`…`storage-5`. Menjajte redosled pristizanja pododgovora za svaki poziv.
- **Zahtevani oracle:** svih pet javnih tela odgovora sadrži potpuno iste uređene key/value stavke i listu posmatranih particija. Za svaki poziv samo ulazni čvor koji ga primi beleži jedan početak/konačnu klasifikaciju distribuiranog skeniranja i 16 poslatih logičkih podskeniranja; primarne replike ukupno primaju 16. Lokalne particije mogu koristiti poziv unutar procesa, ali prolaze isti ugovor validacije/rezultata.
- **Dozvoljeni ishodi:** svaki ulazni čvor ima drugačiji skup podskeniranja lokalnih primarnih replika i drugačije ID-jeve transportnih poruka/redosled pristizanja.
- **Zabranjeni ishodi:** zavisnost od unapred određenog koordinatora, prosleđivanje celog javnog skeniranja jednom storage čvoru i brojanje toga kao scatter-a, 15 particija zato što ulazni čvor ne poseduje nijednu/poseduje jednu ili različit izlaz zavisno od ulaznog čvora.
- **Varijacije nastavnog osoblja:** redosled ulaznih čvorova, opsezi, limiti, raspodela podataka i izbor odloženih odgovora.
- **Pitanja za odbranu:** Koji čvor je odgovoran za prvobitni rok i konačno spajanje? Kako lokalna i udaljena podskeniranja ostaju ekvivalentna u posmatranim dokazima?

#### `CP2-SCN-005` — Neuspeh celog skeniranja pri nedostajućem ili nevalidnom podrezultatu

**Šta se ovde uči.** Potpunost odgovora je deo njegove ispravnosti. Koordinator ne sme da pretvori nepoznato stanje jedne particije u tvrdnju da ona nema relevantne ključeve. Zato čak ni popunjen limit iz ostalih particija ne opravdava uspešan delimičan rezultat.

**Predvidi pre pokretanja — pa uporedi.** Petnaest particija već je dalo sedam kandidata, a šesnaesta nije odgovorila. Možemo li vratiti tih sedam? Ne. Nedostajuća particija može imati ključeve ispred svih prikupljenih. Bez njenog validnog rezultata ne znamo tačan globalni prefiks.

**Kako čitati dokaze.** Za svaki potprimer pokaži konkretan razlog odbijanja i javnu grešku bez polja `items`, pa proveri da je neuspeh izbrojan jednom. Pri proveri dubljih pravila, kao što je hash vlasništvo, digest falsifikovanog odgovora mora biti ponovo ispravno izračunat: inače bi test zaustavila ranija provera checksum-a i ciljana grana ne bi bila dokazana.

| Situacija sa jednom particijom | Šta koordinator sme da zaključi |
|---|---|
| Validan, potpun prazan podrezultat | Ta particija nema živih stavki u zadatom lokalnom snapshot-u i opsegu. |
| Odgovor nedostaje ili ima `complete=false` | Potpunost nije dokazana; nema uspešnog javnog rezultata. |
| Odgovor ima validan digest, ali pogrešno hash vlasništvo ključa | Integritet prenetih bajtova ne dokazuje ispravnost njihovog sadržaja; podrezultat se odbija. |
| Jedna particija odgovori dvaput, druga nedostaje | Dve poruke nisu dve različite logičke particije. |

**Na odbrani — primer obrazloženja.** „Ne mešam dokazano prazno sa nedostajućim. Svaki uspešan scan dokazuje svih 16 particija, pa greška jedne obara ceo zahtev i ne vraća prividno upotrebljive delimične stavke.“ Pokaži potprimer koji bi bez ove provere dao uverljiv, ali pogrešan rezultat.

**Promeni jedan uslov — odgovor.** Ako odgovor ukazuje na zastarelu nadležnost i dozvoljen je jedan ponovni pokušaj, da li se rok računa ispočetka? Ne. Osvežavanje i retry ostaju unutar prvobitnog roka. Retry nije ni dozvola za neograničeno čekanje ni za vraćanje ranije prikupljenog nepotpunog skupa.

**Granica dokaza.** Test proverava odbijanje specificiranih nevalidnih rezultata i potpunost javnog odgovora. Digest nije dokaz zaštite od svih zlonamernih čvorova; bezbednost takvog sistema nije predmet ovog ugovora.

- **Svrha/invarijante:** dokazati D11 semantiku „potpuno ili neuspešno“ i zaštititi klijente od delimičnih podataka koji izgledaju uverljivo.
- **Priprema:** opseg sa živim ključevima u svakoj particiji; sačuvajte tačan uspešan rezultat modela. Za svaki destruktivan/falsifikovan potprimer koristite novo izolovano pokretanje ili klon zaustavljenog volumena.
- **Postupak/otkaz:** odvojeno izazovite: istek vremena jednog podskeniranja/nedostupnu primarnu repliku; `complete=false`; nepravilan Base64/broj stavki; pogrešnu particiju/epohu/reviziju; neispravan digest rezultata; nesortiran ključ, ključ van opsega, lokalni duplikat ili ključ sa pogrešnim hash vlasništvom; jedan duplirani logički odgovor particije pod novim ID-jem poruke dok druga particija nedostaje; isti ključ falsifikovan u dva odgovora particija. Osim u potprimeru sa neispravnim digest-om, ponovo izračunajte sintaksički ispravan kanonski digest kako bi odgovor odbila nameravana dublja provera, a ne ranije nepodudaranje kontrolnog zbira.
- **Zahtevani oracle:** svaki potprimer vraća specificiranu javnu kategoriju neuspeha sa ID-jevima neuspešnih particija, request ID-jem i **bez polja `items`/delimičnih vrednosti**; brojač neuspeha povećava se tačno jednom, a brojač uspeha ne raste. Za not-primary/zastarelu epohu dozvoljeni su jedno ograničeno osvežavanje nadležnosti i ponovni pokušaj; ako i on ne uspe, ceo scan završava se unutar prvobitnog roka. Tačan duplikat transportne isporuke može se deduplikovati, ali nikada ne sme da se broji kao druga logička particija. Duplirani ključ između odgovora daje `DUPLICATE_PARTITION_KEY`.
- **Dozvoljeni ishodi:** više nezavisno nevalidnih particija može se prijaviti zajedno ili prva uzročno otkrivena stabilna kategorija može biti glavna, prema dokumentovanim pravilima; korisničke stavke izostaju u oba slučaja.
- **Zabranjeni ishodi:** delimičan uspeh, popunjavanje limita iz 15 particija, prećutno sortiranje nevalidnog podrezultata, izbor jedne duplirane vrednosti, resetovanje roka pri ponovnom pokušaju ili otkrivanje delimičnih vrednosti u grešci/log-u.
- **Varijacije nastavnog osoblja:** neuspešna particija, nevalidno polje/stavka, uzrok koji dozvoljava ponovni pokušaj naspram konačnog uzroka, limit koji je već popunjen pre neuspeha i redosled odgovora.
- **Pitanja za odbranu:** Zašto popunjen limit nije dokaz potpunosti? Koji falsifikovani slučajevi predstavljaju transportne greške, a koji ukazuju na lokalno oštećenje podataka?

#### `CP2-SCN-006` — Kontrolisane konkurentne mutacije i lokalni snapshot-i

**Šta se ovde uči.** Lokalni snapshot garantuje stabilan pogled jedne particije. Ako različite particije taj pogled uhvate u različito vreme, njihov spoj ne mora odgovarati jednom globalnom trenutku. To je dozvoljena granica CP2 scan ugovora, ali mešanje nespojivih verzija unutar jednog lokalnog snapshot-a nije dozvoljeno.

**Predvidi pre pokretanja — pa uporedi.** Da li je rezultat `A0+B1` nužno greška ako su globalna stanja bila samo `A0+B0`, `A1+B0` i `A1+B1`? Nije. Sledeći kontrolisani sled pokazuje kako nastaje iz dva ispravna lokalna snapshot-a. Ostale particije u ovom objašnjenju ostaju stabilne.

| Redosled događaja | Trenutno globalno stanje A i B | Šta scan već ima |
|---|---|---|
| Početno konvergirano stanje | `A0+B0` | Još nema ova dva podrezultata. |
| 1. Podskeniranje A završi; zahtev B još je zadržan. | `A0+B0` | Sačuvan rezultat `A0`. |
| 2. Potvrdi se promena A u `A1`. | `A1+B0` | I dalje sačuvan rezultat `A0`. |
| 3. Potvrdi se promena B u `B1`. | `A1+B1` | I dalje čeka B. |
| 4. Otpusti se zahtev B; njegov snapshot obuhvati `B1`. | `A1+B1` | Spaja ranije `A0` sa kasnijim `B1`. |

**Kako čitati dokaze.** Redosled u tabeli dokaži događajima iz trace-a i stvarnim podrezultatima, a ne trajanjem čekanja. U drugom potprimeru odvojeno pregledaj stabilnost jednog lokalnog snapshot-a tokom prepisivanja/brisanja. Lokalno zaključavanje sme odložiti mutaciju; druga implementacija sme nastaviti mutaciju uz sačuvan prethodni snapshot. Oba moraju sačuvati jedan dosledan lokalni pogled.

**Na odbrani — primer obrazloženja.** „Globalni rezultat nije transakcioni snapshot, ali nije ni proizvoljna mešavina. Za svaku particiju pokazujem njen tačno zabeležen lokalni snapshot, a zatim ispravno spajanje tih rezultata.“ Na vremenskoj tabeli objasni zašto `A0+B1` nikada nije bilo tekuće globalno stanje i zašto je ipak dozvoljeno.

**Promeni jedan uslov — odgovor.** Ako zahtev B pustimo i njegov snapshot uhvatimo pre promene B, koji rezultat treba koristiti za B? Zabeleženi `B0`. Koordinator ne sme naknadno da ga zameni sa `B1` samo da bi izlaz izgledao svežije ili odgovarao zamišljenom globalnom trenutku.

**Granica dokaza.** Test precizira lokalnu konzistentnost i odsustvo obećanja globalnog snapshot-a. Za jaču garanciju bio bi potreban dodatni protokol koji usaglašava zajednički trenutak/verziju čitanja; sama istovremena slanja zahteva to ne obezbeđuju. Ovaj slučaj ne proverava D12 razdvajanje metapodataka i korisničkih podataka.

- **Svrha/invarijante:** precizno dokazati ugovor konzistentnosti skeniranja iz odeljaka 5/25.4: lokalni snapshot-i su obavezni, ali transakciono globalni snapshot nije. Ovaj slučaj ne dokazuje D12 razdvajanje control plane-a i data plane-a.
- **Priprema:** izaberite particije A i B sa starim/novim ključevima/vrednostima koje je moguće razlikovati. Na početku sačuvajte `A0` i `B0`; postignite potpunu konvergenciju. Pripremite nezavisan oracle za svaku verziju particije i transportno pravilo koje zadržava zahtev za podskeniranje B.
- **Postupak/otkaz:** pokrenite distribuirani scan. Dozvolite da se podskeniranje A završi sa `A0` dok zahtev za B još nije isporučen, koristeći dokaze iz traga. Potvrdite A→`A1`, zatim potvrdite B→`B1`, pa otpustite B tako da zabeleži `B1`. U drugom potprimeru koristite nasleđenu CP1 pauzu `scan.after-snapshot.before-merge` na jednoj particiji dok se poziva prepisivanje/brisanje, pa je deterministički otpustite.
- **Zahtevani oracle:** prvi objedinjeni rezultat može sadržati stari snapshot A i novi snapshot B, iako taj par nikada nije istovremeno postojao globalno; rezultat ostaje pravilno sortiran, jedinstven, ograničen i sa validnim vlasništvom. Ne sme zameniti rezultat sa A1 ili B0 suprotno zabeleženim podrezultatima. Drugi potprimer vraća jedno potpuno lokalno stanje particije pre ili posle promene, nikada mešavinu suprotnih strana; kasnija skeniranja prikazuju potpuno potvrđen model.
- **Dozvoljeni ishodi:** implementacije u kojima CP1 snapshot brava blokira konkurentnu lokalnu mutaciju mogu vratiti potpun stari lokalni pogled; rešenja sa kopiranjem/brojanjem referenci mogu dozvoliti da se mutacija završi uz zadržavanje istog starog pogleda.
- **Zabranjeni ishodi:** tvrdnja o globalnom snapshot-u uz neobjašnjenu mešavinu, mešanje dve verzije unutar jednog lokalnog snapshot-a, prerano javno emitovanje, duplirana/nedostajuća stavka koja nije posledica izbora verzije ili zaključivanje o redosledu podskeniranja samo na osnovu čekanja.
- **Varijacije nastavnog osoblja:** particije, redosled/tip mutacija, zadržano podskeniranje, opseg, lokalna tačka pauziranja i to da li je validan mešoviti rezultat postojao u jednom globalnom trenutku.
- **Pitanja za odbranu:** Nacrtajte četiri uzročna događaja i objasnite zašto je A0+B1 dozvoljeno. Koji dodatni protokol bi bio potreban da se obeća jedan globalni snapshot?

### 32.5 Observability i inspekcija — 2 testa

| ID | Scenario | Ključni dokaz |
|---|---|---|
| `CP2-OBS-001` | Status, brojači i trag se slažu | Operateri mogu rekonstruisati rutiranje, kvorum i napredak bez nagađanja na osnovu tekstualnih log-ova. |
| `CP2-OBS-002` | Klasifikacije offline inspektora | Validni dnevnici, dnevnici sa nepotpunim završetkom, oštećeni dnevnici i nerazrešeni dnevnici razlikuju se bez popravke. |

#### `CP2-OBS-001` — Status, brojači i trag se slažu

**Šta se ovde uči.** Observability nije samo dodatni ispis tokom rada, već način da se spolja proveri šta je sistem stvarno uradio. Brojač pokušaja, brojač jedinstvenih primena i stanje konvergencije opisuju različite događaje. Ako se svi povećavaju pri prijemu zahteva, njihove vrednosti mogu delovati uverljivo, a ipak prikrivati grešku protokola.

**Predvidi pre pokretanja — pa uporedi.** Duplikat interne poruke je stvarno primljen. Da li zbog toga mora da poraste i broj prvih lokalnih apply-ja? Ne. Prijem poruke jeste novi transportni događaj, ali efekat iste operacije već može biti primenjen. Idempotentnost se upravo vidi u razlici tih brojeva.

**Kako čitati dokaze.** Zabeleži epohe resetovanja i upoređuj promene brojača unutar istog mernog intervala. Za konkretan `operationId` poveži slanja, prijeme, trajne zapise, prvi apply i quorum. Na granici uspešnog odgovora sa zakašnjelom trećom replikom proveri `CONVERGING`, a kasnije jednaka napredovanja replika i vraćenu spremnost. Očekivani broj pokušaja izvedi iz kontrolisanog trace-a, ne iz pretpostavke da retry nikada neće biti potreban.

**Na odbrani — primer obrazloženja.** „Za ovaj brojač mogu da pokažem tačan događaj koji ga je povećao. Dve isporuke ne znače dve mutacije, a uspeh zahteva ne znači da je treća replika već sustigla ostale.“ Pokaži jedan duplikat i jedan interval konvergencije kroz povezane izvore dokaza.

**Promeni jedan uslov — odgovor.** Ako resetujemo brojače pre novog merenja, smeju li i `commitIndex`, `appliedIndex` ili redni brojevi da krenu od nule? Ne. Reset merenja menja dijagnostički interval, a ne istoriju i trajno stanje protokola.

**Granica dokaza.** Usklađeni status i brojači dopunjuju dokaze iz dnevnika i rezultata. Sami nisu zamena za proveru trajnih bajtova, a slobodan tekst u log-u nije dovoljan oracle. Za objašnjavanje događaja nisu potrebne sirove korisničke vrednosti u log-ovima.

- **Svrha/invarijante:** dokazati da obavezne mogućnosti observability-ja mere semantičke granice i mogu otkriti neispravnu implementaciju.
- **Priprema:** ispravan klaster, svi brojači atomski resetovani i zabeležene epohe resetovanja. Pripremite jedan lokalno rutiran PUT, jedan prosleđeni PUT sa zakasnelom trećom replikom, jednu tačnu dupliranu internu isporuku, point GET zahteve i jedan distribuirani scan.
- **Postupak/otkaz:** izvršite pripremljeno opterećenje, zabeležite status na granici odgovora sa zakasnelom trećom replikom i posle konvergencije, pa prikupite strukturirane tragove i promene brojača svih čvorova.
- **Zahtevani oracle:** nizovi u statusu sortirani su po particiji, a uloge/replike odgovaraju metapodacima. ID-jevi operacija, digest-i, indeksi, stanje operacije u toku, napredak peer-ova i ID-jevi članova kvoruma slažu se između odgovora, statusa, dnevnika i traga. Svaki stvarni pokušaj slanja/prijema odgovara tačno jednom događaju na svojoj granici brojanja; logičko formiranje kvoruma i prva lokalna primena broje se jednom; duplikat se ne broji kao primena; početak/konačan ishod skeniranja broje se jednom i vidljivo je 16 logičkih podskeniranja. Na granici sa zakasnelom replikom stanje je `CONVERGING`, a nakon toga indeksi su jednaki i spremnost se vraća.
- **Dozvoljeni ishodi:** broj ponovnih pokušaja i ispravna pomoćna replika koja dopuni kvorum zavise od determinističkog rasporeda; izveštaj izvodi tačne očekivane promene iz zabeleženih pokušaja umesto da hardkodira jedan ishod trke.
- **Zabranjeni ishodi:** uvećavanje brojača pri nameri umesto na granici događaja, resetovanje koje briše redne brojeve/indekse, bajtovi vrednosti u log-ovima, status koji skriva zaostalu repliku, neusaglašen digest, nesortirani nizovi ili provere zasnovane samo na frazama u slobodnom tekstu.
- **Varijacije nastavnog osoblja:** kombinacija opterećenja, odložena/duplirana poruka, ulazni čvorovi, particija, vreme resetovanja pre merenog intervala i izabrani snimak statusa.
- **Pitanja za odbranu:** Povežite jednu promenu brojača sa pojedinačnim događajima u tragu. Koja polja statusa razlikuju pripremljeno, potvrđeno, primenjeno stanje i stanje konvergencije?

#### `CP2-OBS-002` — Klasifikacije offline inspektora replikacije

**Šta se ovde uči.** Nepotpun zapis, oštećen potpun zapis i nedovršena protokolska operacija tri su različita problema. Inspektor treba da opiše ono što je zatekao, sa fizičkim pomerajima, bez izmene dokaza. `PREPARE` može biti potpuno ispravno zapisan, a da operacija još nije commit-ovana.

**Predvidi pre pokretanja — pa uporedi.** Ako je poslednji frame kompletan po dužini, ali mu je checksum pogrešan, smemo li ga označiti kao običan nepotpun završetak? Ne. Potpun zapis sa pogrešnim kontrolnim zbirom je `CORRUPT`; kraj fajla sam po sebi ne čini svako oštećenje `TORN_TAIL` slučajem.

**Kako čitati dokaze.** Za svaki zaseban zaustavljeni klon navedi šta je tačno izmenjeno, gde je poslednja validna granica i koju klasifikaciju inspektor vraća. Sledeća tabela razlikuje osnovne primere; dodatne provere zaglavlja i dužina ostaju deo obaveznog postupka.

| Zatečeni dokaz | Klasifikacija / tumačenje |
|---|---|
| Fajl se završava strogim nepotpunim prefiksom završnog frame-a. | `TORN_TAIL`; navodi se poslednji validni pomeraj. |
| Potpun frame ima pogrešan checksum. | `CORRUPT`; navodi se pomeraj greške. |
| Validan `PREPARE` nema odluku o commit-u. | `UNRESOLVED_PREPARE`; namera nije javno vidljiv podatak. |

Posle inspekcije ponovo uporedi dužinu i hash sa vrednostima pre komande. Tako dokazuješ da tumačenje nije usput promenilo ulaz.

**Na odbrani — primer obrazloženja.** „Validnost bajtova i završenost operacije nisu isto. Mogu imati validan nerešen prepare ili oštećen frame. Inspektor čuva fizički redosled i samo prijavljuje nalaz, pa dokaz mogu ponovo da pregledam.“ Pokaži pomeraj i granicu koji opravdavaju jednu izabranu klasifikaciju.

**Promeni jedan uslov — odgovor.** Šta ako prebacimo oštećenje sa nepotpunog završetka na zaštićeni bajt potpunog srednjeg frame-a? To postaje dokaz oštećenja potpunog zapisa, a ne bezbedan razlog da se ostatak tiho odbaci. Komanda inspekcije ni tada ne sme skraćivati fajl.

**Granica dokaza.** Ovo je offline dijagnostika nad zaustavljenim kopijama. Klasifikacija i poslednji validni pomeraj nisu izvršen recovery, niti ovaj test dokazuje da CP2 sme automatski da razreši nerešenu distribuiranu operaciju.

- **Svrha/invarijante:** dokazati da se trajni dokazi protokola mogu nezavisno objasniti i da se nepotpun završetak (torn tail) ne meša sa oštećenjem potpunog zapisa.
- **Priprema:** napravite potpuno primenjen dnevnik sa više operacija na jednoj replici i validan dnevnik samo sa PREPARE-om u drugom izolovanom fixture-u. Zaustavite ciljne procese i klonirajte volumene za potprimere sa izmenama bajtova.
- **Postupak/otkaz:** pregledajte validan dnevnik i dnevnik samo sa PREPARE-om. U odvojenim klonovima skratite završni okvir na više mesta koja ostavljaju strogi prefiks; promenite jedan zaštićeni bajt u potpunom srednjem okviru; oštetite ograničenu dužinu/zaglavlje zapisa; oštetite identitet/verziju/kontrolni zbir zaglavlja fajla dnevnika; pa ponovo izvršite inspekciju. Nikada ne pokrećite oporavak nad izmenjenim klonovima.
- **Zahtevani oracle:** validan izlaz navodi fizičke pomeraje i tačne uređene P/C/A identitete/digest-e, ponovo izračunava indekse i slaže se sa vezama ka lokalnom engine-u. Stanje samo sa PREPARE-om je `UNRESOLVED_PREPARE` i nije javni podatak. Strogo nepotpuni završni okviri su `TORN_TAIL` sa poslednjim validnim pomerajem; potpun zapis sa neispravnim kontrolnim zbirom/nevalidno potpuno uokviravanje je `CORRUPT` sa pomerajem greške. Inspektor je samo za čitanje: dužina/hash fajla pre i posle su identični i ne dopisuje se okvir za popravku.
- **Dozvoljeni ishodi:** tim određuje izgled čitljiv ljudima; obavezna mašinski čitljiva polja/klasifikacije ne određuje tim.
- **Zabranjeni ishodi:** klasifikovanje greške kontrolnog zbira potpunog zapisa kao nepotpunog završetka, prećutno skraćivanje, podrazumevano ispisivanje sirovih bajtova vrednosti, sortiranje okvira umesto fizičkog redosleda, ignorisanje identiteta zaglavlja ili tvrdnja da je nerazrešeni prepare potvrđen.
- **Varijacije nastavnog osoblja:** čvor/particija, broj operacija, mesto skraćivanja, oštećeni bajt/oblast, vrsta zapisa i vrsta pripremljene operacije.
- **Pitanja za odbranu:** Koja granica bajtova čini završetak bezbednim za skraćivanje tokom kasnijeg oporavka? Zašto ova offline komanda mora da odbije da popravlja ono što pregleda?

### 32.6 Provera sa stanjem i nasumična provera — 2 testa

| ID | Scenario | Ključni dokaz |
|---|---|---|
| `CP2-MDL-001` | Distribuirani model mašine stanja sa zadatim seed-om | Hiljade običnih operacija preko proizvoljnih ulaznih čvorova odgovaraju nezavisnom globalnom modelu kroz održavanje/ponovna pokretanja. |
| `CP2-MDL-002` | Kampanja kontrolisanih poremećaja protokola ispravnog klastera sa zadatim seed-om | Svaka granica protokola i podržani transportni ponovni pokušaj čuvaju tačan model i postižu zahtevanu pokrivenost. |

#### `CP2-MDL-001` — Distribuirani model mašine stanja sa zadatim seed-om

**Šta se ovde uči.** Referentni model je mala, nezavisna definicija očekivanog ponašanja, bez replikacije i LSM detalja. Njegova uloga je da proveri svaki korak duge istorije, uključujući trenutke pre i posle održavanja. Seed omogućava da ponovo dobijemo istu generisanu istoriju i pronađemo prvi pogrešan prelaz.

**Predvidi pre pokretanja — pa uporedi.** Ako se model ažurira čim pošaljemo `PUT`, pre javnog uspeha, da li pouzdano opisuje potvrđeno stanje za ovaj test? Ne. U ovoj sekvencijalnoj kampanji model prihvata mutaciju tek po uspešnom javnom odgovoru. Neuspešan zahtev ne sme nevidljivo da se ponavlja dok slučajno ne dobije željeni ishod.

**Kako čitati dokaze.** Pre velikog pokretanja ručno prođi sledeći mali primer. `E` označava praznu vrednost, a `alpha` pripada particiji `13` prema zajedničkom testnom vektoru. Početni model je prazan; svaka mutacija u tabeli uspešno se završi pre sledećeg koraka. Tabela služi za objašnjenje modela, a ne kao zamena za obaveznu kampanju od najmanje 5 000 operacija.

| Korak | Javna operacija | Očekivani model / rezultat |
|---|---|---|
| 1 | `PUT(alpha, A)` | Posle uspeha mapa particije `13` sadrži `alpha → A`. |
| 2 | `GET(alpha)` | Vraća tačne bajtove `A`; model se ne menja. |
| 3 | `PUT(alpha, E)` | Posle uspeha `alpha` postoji sa nula bajtova. |
| 4 | `GET(alpha)` | Uspešno pronađena prazna vrednost; nije „nije pronađen“. |
| 5 | `DELETE(alpha)` | Posle uspeha model više ne sadrži `alpha`. |
| 6 | `GET(alpha)` | Ključ nije pronađen; model ostaje prazan. |
| 7 | `SCAN [a,z)` sa limitom `3` | Validan opseg daje prazan rezultat, uz potrebne dokaze svih particija. |

U velikoj kampanji isti način razmišljanja proširi na svih 16 mapa. Proveri svaki `GET`/`SCAN` odmah, a pri održavanju i restartu uporedi očekivano stanje pre i posle. Model ne sme pozivati produkcione funkcije za hash, merge ili prelaze stanja: zajednička greška tada bi mogla da prođe neprimećeno.

**Na odbrani — primer obrazloženja.** „Seed mi vraća istu logičku istoriju. Za prvi neuspešni indeks mogu da rekonstruišem prethodni model i očekivani rezultat, pa tek onda da ispitam implementaciju.“ Za dati indeks pokaži ključ, particiju, ulazni čvor i relevantne ranije uspešne mutacije.

**Promeni jedan uslov — odgovor.** Ako isti seed izabere iste javne operacije, ali druga pomoćna replika prva dopuni quorum, da li ponovljivost automatski pada? Ne. Generisana istorija i očekivani logički ishodi moraju ostati isti; dozvoljeni redosled pristizanja i izbor pomoćne replike ne moraju biti bajt-po-bajt isti.

**Granica dokaza.** Hiljade operacija i više seed-ova povećavaju obuhvat, ali ne dokazuju sve moguće rasporede. Ova kampanja koristi uredne restarte posle konvergencije; ne proširuje CP2 na pad procesa sa nerešenom mutacijom. Završno tačno stanje ne opravdava raniji netačan odgovor.

- **Svrha/invarijante:** zajedno proveriti D1–D12 kroz dugu istoriju i otkriti interakcije koje izolovani primeri propuštaju, bez ubrizgavanja nerazrešenih distribuiranih otkaza.
- **Priprema:** prihvatite obavezan seed; napravite čist klaster, deterministički prostor od najmanje 1 024 validna ključa sa pokrivenošću svih 16 particija i nezavisan niz uređenih mapa. Nasumični izbor koristi samo jedan dokumentovan generator sa zadatim seed-om.
- **Postupak/otkaz:** izvršite najmanje 5 000 uzastopnih javnih operacija preko nezavisno izabranog jednog od pet ulaznih čvorova. Preporučena raspodela je 45% PUT, 20% DELETE, 20% GET i 15% SCAN. Vrednosti obuhvataju prazne, binarne, ponovljene i veličine blizu maksimuma; skeniranja obuhvataju prazne/pune/uske opsege i različite limite. Na determinističkim mestima koja obezbeđuju zadatu pokrivenost sačekajte potpunu konvergenciju, izvršite najmanje 20 lokalnih flush/compaction aktivnosti održavanja na različitim replikama particija i najmanje 10 urednih ponovnih pokretanja celog klastera. Nema pada procesa dok je mutacija u toku.
- **Zahtevani oracle:** odmah uporedite svaki GET/SCAN sa nezavisnim modelom; ažurirajte model tek posle uspeha javne mutacije. Najmanje na svakih 100 uspešnih mutacija, napredak/digest-i sve tri replike pogođenih particija konvergiraju. Posle svakog ponovnog pokretanja i na kraju izvršavanja, tačna skeniranja celog opsega preko svih pet ulaznih čvorova, point uzorci koji pokrivaju svaku particiju i offline/status provere jednaki su modelu. Metapodaci ostaju na reviziji `1`, redni brojevi svake particije čine neprekinut niz i nijedna uspešna operacija ne nedostaje.
- **Zahtev ponovljivosti:** isti seed/konfiguracija generišu isti raspored operacija, ulaznih čvorova, vrednosti, održavanja i ponovnih pokretanja. Neuspeh prijavljuje indeks operacije koji počinje od nule, poslednjih 100 događaja, request/operation ID-jeve, očekivani/stvarni digest modela, reviziju mape, napredak replika i artefakte; ponovno izvršavanje mora dostići isti logički neuspeh pre smanjivanja primera.
- **Dozvoljeni ishodi:** pomoćna replika izabrana za kvorum za odgovor, fizički LSM fajlovi, lokalni redni brojevi, redosled pristizanja poruka i Raft lider mogu se razlikovati bez promene generisane klijentske istorije ili logičkih/distribuiranih identiteta.
- **Zabranjeni ishodi:** deljenje produkcionog koda za hash/spajanje/prelaze stanja sa oracle-om, provera samo konačnog stanja, ignorisanje međurezultata koji se ne podudara, fiksna čekanja, nasumičnost bez seed-a, nevidljivo ponavljanje neuspešne javne mutacije ili nastavak posle konflikta replike.
- **Varijacije nastavnog osoblja:** seed, broj operacija iznad minimuma, raspodela, veličine prostora ključeva/vrednosti, niz ulaznih čvorova, opsezi/limiti, mesta održavanja/ponovnog pokretanja, prag MemTable-a i redosled pokretanja u Compose-u.
- **Pitanja za odbranu:** Za dati indeks neuspešne operacije reprodukujte njenu particiju, vlasnika, prethodni model i očekivani rezultat bez čitanja produkcionog koda. Zašto održavanje mora da sačeka potpunu konvergenciju u testu ponovnog pokretanja ove kontrolne tačke?

#### `CP2-MDL-002` — Kampanja kontrolisanih poremećaja protokola ispravnog klastera sa zadatim seed-om

**Šta se ovde uči.** Kontrolisani poremećaj proverava tačnu granicu između „još nije urađeno“, „trajno je urađeno“ i „druga strana zna da je urađeno“. Dosegnut hook dokazuje mesto zaustavljanja tek kada ga povežemo sa stanjem i uzročno nedostajućim narednim korakom. Zato samo broj aktiviranih hook-ova nije dovoljan dokaz pokrivenosti.

**Predvidi pre pokretanja — pa uporedi.** Backup trajno primeni operaciju, ali se njegov odgovor odbaci. Da li ponovni pokušaj treba da napravi novu mutaciju? Ne. Odgovor je izgubljen, efekat nije. Retry nosi isti identitet i digest, prepoznaje već dostignuto stanje i omogućava pošiljaocu da ga potvrdi bez dupliranja.

**Kako čitati dokaze.** Pre cele kampanje prati ovaj mali tok. Radi jasnog objašnjenja pretpostavi da je primary već trajno primenio operaciju, a da druga pomoćna replika još ne daje potrebnu potvrdu. Primer ne zamenjuje matricu svih 17 granica ni obavezne minimalne brojeve operacija i ciklusa.

| Događaj | Trajno stanje izabranog backup-a | Znanje primary-ja / dozvoljeni sledeći korak |
|---|---|---|
| Backup završi apply i `APPLIED`, ali njegov odgovor bude odbačen. | Operacija ima jedan trajni efekat. | Primary još nema tu potvrdu; ne sme je pretpostaviti samo zato što je poslao poruku. |
| Primary ponovi internu poruku sa istim identitetom i digest-om. | Prepoznaje postojeću operaciju; nema druge mutacije. | Čeka odgovarajuću potvrdu, unutar važećeg roka. |
| Stigne validna potvrda već primenjene operacije. | Efekat je i dalje jedan. | Sada može da dokaže write quorum sa sopstvenom trajnom primenom; javni uspeh sledi samo uz ostale uslove i rok. |

Za svaku pauzu zasebno navedi šta već mora biti u fajlu/engine-u, koji objavljeni indeks sme da napreduje i koja poruka još ne sme biti poslata. Kod `IO_ERROR` razlikuj nula dopisanih ciljnih bajtova pre append-a od neizvesnog završetka posle append-a, pre sync-a. Vidljivi bajtovi bez dokaza force-a ne opravdavaju objavljivanje novog protokolskog stanja.

**Na odbrani — primer obrazloženja.** „Ne dokazujem samo da je izvršavanje stalo na nazvanoj liniji. Pokazujem trajne činjenice, objavljeno stanje i znanje svake strane. Posle otpuštanja proveravam dozvoljeni sledeći prelaz i jedinstven efekat.“ Izaberi jednu granicu iz obavezne matrice i objasni njen oracle bez čitanja naziva hook-a kao odgovora.

**Promeni jedan uslov — odgovor.** Ako `IO_ERROR` nastane pri dopisivanju `APPLIED` markera, da li se raniji `COMMIT` i već trajni engine apply poništavaju? Ne. Greška sprečava bezbedan nastavak pogođene putanje i objavljivanje nedokazanog markera, ali ne briše ranije trajne činjenice. Izolovani fixture završava se dokazom tog stanja, bez zahteva za CP3 recovery-jem.

**Granica dokaza.** Kampanja proverava specificirane pauze, transportne ponovne pokušaje i izolovane greške. Dozvoljeni ishodi moraju biti izvedeni pre posmatranja rezultata. Ni izgubljen odgovor ni I/O greška nisu opravdanje da se prihvati proizvoljan ishod, a `PAUSE` pokrivenost nije dokaz oporavka posle `CRASH` akcije.

- **Svrha/invarijante:** pretvoriti protokol u izvršivu mašinu stanja dostizanjem svake granice Checkpoint-a 2 uz pauze/ponovne pokušaje, ostajući unutar podržanog opsega oporavka u ispravnom klasteru.
- **Priprema:** prihvatite seed; pripremite glavni ispravan klaster, nezavisne modele podataka i protokola po particiji, deterministički raspoređivač otkaza i izolovane fixture-e za bootstrap i fatalne I/O greške. Zahtevajte najmanje 1 000 uspešnih mutacija i 100 ciklusa kontrolisanih poremećaja koji obuhvataju sve particije.
- **Postupak/otkaz:** tokom kampanje dostignite i otpustite svaki od 17 failpoint-a Checkpoint-a 2 iz odeljka 29.1 sa `PAUSE` najmanje jednom; dostignite nasleđeni hook lokalnog skeniranja najmanje jednom; primenite deterministička kašnjenja zahteva/odgovora, duplirane interne zahteve i najmanje jedan odbačen interni odgovor praćen idempotentnim ponovnim pokušajem. Dodatne izolovane iteracije proveravaju oba obavezna mapiranja `IO_ERROR` za dnevnik i `RETURN_ERROR` za rutiranje/skeniranje. **Ne** koristite `CRASH` da biste u ovoj kontrolnoj tački zahtevali razrešavanje pripremljenog/potvrđenog, ali nedovršenog rada.
- **Zahtevani oracle:** posle svakog otpuštenog kontrolisanog poremećaja u ispravnom klasteru, javni rezultati i tačno GET/scan stanje odgovaraju nezavisnom modelu; svaki uspeh ima kvorum primenjenih kopija; duplikati ne menjaju logičko stanje; odbačeni interni odgovor dovodi do ponovnog pokušaja sa istim ID-jem operacije koji se na kraju završava jednom. Različite particije napreduju dok je jedna pauzirana. Pre završne provere sve replike konvergiraju i uredno ponovno pokretanje reprodukuje tačan model.
- **Zahtevani oracle granice:** svaki dostignuti hook zadovoljava matricu ispod. Izveštaj prilaže relevantni status, pomeraj okvira, redni broj engine-a, dokaz poruke i digest modela; dostizanje imenovanog hook-a bez provere njegovog uzročnog stanja nije pokrivenost.

| Granica na kojoj se pauzira | Stanje koje se mora dokazati tokom pauze |
|---|---|
| `metadata.after-bootstrap-commit.before-response` | Mapa sa revizijom `1` je potvrđena/dostupna za linearizabilno čitanje; prvobitni pozivalac nema odgovor; identičan ponovni pokušaj ne može stvoriti novu reviziju. |
| `routing.after-map-snapshot.before-forward` | Zabeležen je jedan nepromenljivi pogled na reviziju/epohu/primarnu repliku; još nije bilo internog prosleđivanja niti promene stanja particije. |
| `replication.journal.before-record-append` | Ciljni okvir doprinosi nula bajtova i ne objavljuje se njegovo protokolsko stanje/indeks. |
| `replication.journal.after-record-append.before-sync` | Proces može videti jedan potpun dopisan okvir, force/objavljivanje stanja nisu dokazani i nijedan zavisni odgovor/stanje nije objavljen. |
| `replication.journal.after-sync.before-state-publish` | Dokaz inspektora/istog procesa identifikuje force-ovan tačan okvir dok objavljeni indeks u memoriji i dalje pokazuje prethodno stanje; otpuštanje ga objavljuje jednom. |
| `replication.primary.after-prepare-force.before-send` | Samo primarna replika ima trajni PREPARE; pomoćne replike i commit/applied indeksi ostaju na prethodnom prefiksu. |
| `replication.primary.after-prepare-quorum.before-commit` | Primarna i najmanje jedna pomoćna replika imaju tačan PREPARE; ne postoje COMMIT, primena ili uspeh. |
| `replication.primary.after-commit-force.before-local-apply` | Odluka primarne replike je nepovratno COMMITTED; primarni LSM/APPLIED i javni uspeh još kasne. |
| `replication.primary.after-local-apply.before-applied-marker` | Primarni LSM trajno sadrži identitet jednom; dnevnik još nema APPLIED; nema javnog uspeha. |
| `replication.primary.after-applied-marker.before-commit-send` | Primarna replika je trajno APPLIED; pomoćne replike ostaju pripremljene; kvorum primenjenih kopija za odgovor nije zadovoljen. |
| `replication.primary.after-response-quorum.before-client-response` | Primarna i jedna pomoćna replika su trajno APPLIED sa jednakim digest-om; klijentski poziv još nema odgovor; otpuštanje vraća najviše jedan uspešan odgovor. |
| `replication.replica.after-prepare-force.before-response` | Izabrana pomoćna replika ima trajni PREPARE; primarna još nije uračunala tu potvrdu i ponovni pokušaj ne sme stvoriti duplirani okvir. |
| `replication.replica.after-commit-force.before-local-apply` | Pomoćna replika ima trajni COMMIT i sačuvan payload; njen engine/APPLIED i COMMIT odgovor kasne. |
| `replication.replica.after-local-apply.before-applied-marker` | Engine pomoćne replike sadrži identitet jednom; APPLIED/odgovor kasne i duplikat ne može stvoriti drugu lokalnu mutaciju. |
| `replication.replica.after-applied-marker.before-response` | Pomoćna replika je trajno APPLIED, ali primarna još nije videla ovaj odgovor; po potrebi odložite drugu pomoćnu repliku tako da se uspeh klijenta ne može prerano pretpostaviti. |
| `replication.convergence.before-retry` | Kvorum za uspešan odgovor prvobitnom zahtevu već postoji, izabrana ispravna treća replika kasni i ponovni pokušaj će nositi originalni ID/digest operacije. |
| `scan.distributed.after-subresponses.before-merge` | Postoji tačno 16 potpunih validiranih logičkih podrezultata; nisu emitovane javne stavke/odgovor i redosled pristizanja nema semantički uticaj. |

- **Zahtevani oracle I/O greške:** `before-record-append` ne dopisuje nijedan ciljni bajt, ne vraća protokolski uspeh, ostavlja protokol na prethodnoj trajnoj granici i označava pogođenu putanju upisa kao neuspešnu/sa potrebnim oporavkom. Zato neuspešno dopisivanje PREPARE-a nema stanje mutacije, neuspešno dopisivanje COMMIT-a ostavlja pripremljenu/nevidljivu nameru, dok neuspešno dopisivanje APPLIED markera ne sme da poništi već force-ovan COMMIT ili primenu u lokalnom engine-u. `after-record-append.before-sync` takođe ne objavljuje ciljno stanje/uspeh i blokira kasnija dopisivanja iza svog neizvesnog završetka; logičke činjenice dokazane pre tog zapisa ostaju. Svaki izolovani fixture završava se posle dokaza neposrednog statusa/fajlova; razrešavanje pri ponovnom pokretanju ne broji se prećutno kao uspeh Checkpoint-a 2.
- **Zahtev pokrivenosti/ponovljivosti:** emitujte tabelu sa nazivom failpoint-a, akcijom, čvorom/particijom/vrstom zapisa, aktivacijom, ID-jem operacije, dokazom dostizanja/otpuštanja i rezultatom oracle-a, kao i tabele za mrežna pravila, `IO_ERROR` i `RETURN_ERROR`. Nedostajuća/nedostignuta pokrivenost obara scenario. Isti seed mora ponovo generisati izbore i istoriju operacija; izjednačena pristizanja na nivou raspoređivača mogu se razlikovati samo unutar izričito modelovanih ishoda.
- **Dozvoljeni ishodi:** pomoćna replika koja prva dopuni kvorum, validan redosled konkurentno pozvanih operacija nad različitim particijama i fizičko baferovanje pre nedokazanog force-a. Svi dozvoljeni izbori se izvode i beleže unapred, nikada se ne dodaju posle viđenog rezultata.
- **Zabranjeni ishodi:** oporavak posle pada izvan opsega ove kontrolne tačke, „sve je moguće“ posle izgubljenog odgovora, uspeh pre kvoruma primenjenih kopija, otkrivanje vrednosti iz prepare-a, pokrivenost hook-a bez provera granice, čekanje da bi se pogodilo stanje, nastavak iza neizvesnog završetka dnevnika, neograničen ponovni pokušaj ili seed koji ne daje ponovljiv rezultat.
- **Varijacije nastavnog osoblja:** seed, broj ciklusa/operacija, permutacija i filter hook-ova, vrsta zapisa, odložen/dupliran/odbačen pokušaj, konkurentnost particija, pomoćna replika za odgovor, scan opseg i aktivacija I/O greške.
- **Pitanja za odbranu:** Za izabrani ciklus izvedite trajno i objavljeno stanje svake replike pre otpuštanja. Ako bi proces tada bio ubijen, koji deo je već specificiran ovde, a koja odluka oporavka je namerno ostavljena za Checkpoint 3?

Referentni model i raspoređivač protokola moraju biti testni kod, a ne drugi režim unutar produkcione implementacije replikacije. Kampanja koja samo šalje nasumičan saobraćaj i proverava da kontejneri ostaju živi ne zadovoljava nijedan scenario sa stanjem.

## 33. Šta nastavno osoblje može da menja

Tokom automatskog pregleda ili odbrane nastavno osoblje može menjati svaki ulaz naveden u pojedinačnom scenariju, uključujući:

- javni ulazni čvor, ključ, particiju, binarnu vrednost i redosled operacija;
- seed, broj operacija iznad minimuma, konkurentnost i raspodelu ključeva;
- granice skeniranja, limit, raspored podataka i redosled pristizanja odgovora;
- metadata peer/lidera i redosled pokretanja kontejnera;
- izbor ispravne pomoćne replike koja formira kvorum za odgovor ili kasni;
- smer/tip/pokušaj poruke, filter failpoint-a i broj aktivacija;
- lokalni prag MemTable-a i fizički raspored SSTable fajlova;
- pomeraj skraćivanja dnevnika ili zaštićeni bajt promenjen dok je proces zaustavljen;
- rokove zahteva unutar objavljenog validnog opsega;
- mesta urednog ponovnog pokretanja i održavanja posle potpune konvergencije.

Nastavno osoblje ne menja zadatu mapu, RF/WQ, javnu semantiku, invarijante ili značenje ID-ja scenarija unutar jednog izdanja kontrolne tačke. Testovi ne smeju sadržati hardkodiran odgovor za jedan vidljivi fixture.

## 34. Obavezni artefakti predaje

Svaki tim predaje jedan commit repozitorijuma koji sadrži:

- izvorni kod i definicije Java/Go/Raft/transportnih zavisnosti sa fiksiranim verzijama;
- Dockerfile fajlove, Compose profile, tačan `config/cluster.json` i `dbctl`;
- svih 30 testova Checkpoint-a 2 sa stabilnim ID-jevima i prateće unit testove;
- svih 33 acceptance testova Checkpoint-a 1 koji i dalje prolaze u standalone režimu;
- ažurirane `DESIGN.md`, `FORMAT.md` i `AI_USAGE.md`;
- novi `PROTOCOL.md` opisan ispod;
- generisane mašinski čitljive i ljudima čitljive izveštaje testova Checkpoint-a 2;
- commit hash/tag repozitorijuma prijavljen za ocenjivanje.

### 34.1 Dopune za `DESIGN.md`

Proširite postojeći dokument dizajna sledećim:

- granice modula control plane-a i data plane-a;
- beleženje i validacija pogleda na metapodatke;
- vlasništvo nad direktorijumima i objektima po čvoru/particiji;
- putanja poziva rutiranja za lokalne i udaljene primarne replike;
- konkurentnost particija, barijere čitanja, redosled brava i pozadinski worker-i;
- scatter–gather validacija i k-struko spajanje;
- objedinjavanje životnog ciklusa i svako namerno odstupanje od preporuke.

### 34.2 Dopune za `FORMAT.md`

Dokumentujte:

- tačno zaglavlje dnevnika replikacije i bajtove uokvirenih P/C/A zapisa;
- redosled bajtova celih brojeva, granice dužine, pokrivenost kontrolnim zbirom i force granice;
- kanonsko kodiranje digest-a mutacije sa jednim objašnjenim dekodiranim/heksadecimalnim primerom;
- trajno sačuvan identitet operacije unutar putanje CP1 WAL/SSTable zapisa;
- APPLIED vezu iz dnevnika ka engine-u i pravila klasifikacije inspektora;
- verziju formata i ponašanje pri nekompatibilnom volumenu.

### 34.3 Obavezni `PROTOCOL.md`

Ovo je sažeta mapa protokola specifična za implementaciju tima. Mora da sadrži:

- jedan dijagram sekvence uobičajene mutacije i tačan predikat javnog uspeha;
- tabele prelaza primarne i pomoćne replike, uključujući svaki duplikat/odbijanje;
- vlasništvo nad poljima nadležnosti/identiteta;
- dodeljivanje rednih brojeva i pravila praznina u nizu;
- vlasništvo nad bravama/njihov redosled;
- barijeru čitanja i algoritam scan koordinatora;
- ponašanje pri isteku vremena, ponovnom pokušaju, neizvesnom ishodu za klijenta i konvergenciji ispravnog klastera;
- za svaki failpoint iz odeljka 29: trajno stanje, objavljeno stanje, dozvoljeni odgovor i metod koji nastavlja rad posle otpuštanja.

Dokument mora da opisuje predati kod, umesto da prekopira ovu specifikaciju.

### 34.4 Dopune za `AI_USAGE.md`

Navedite koji su distribuirani delovi/testovi izrađeni uz AI pomoć, reprezentativne prompt-ove ili opise zadataka, kako je pregledan generisani kod protokola, koji testovi su ga nezavisno proverili i poznate nerazrešene nedoumice. Upotreba AI-ja je dozvoljena; svaki član tima i dalje mora umeti da isprati, izmeni i odbrani rezultat.

## 35. Standardni skup komandi

Iz čistog checkout-a, najmanje:

```bash
./dbctl build
./dbctl up standalone
./dbctl test checkpoint-1 --seed 12345
./dbctl down
./dbctl up cluster
./dbctl status
./dbctl test checkpoint-2 --list
./dbctl test checkpoint-2 --seed 12345
./dbctl test checkpoint-2 --case CP2-REP-004 --seed 12345
./dbctl inspect metadata
./dbctl inspect routing alpha
./dbctl inspect replication --node storage-4 --partition 13
./dbctl inspect wal --node storage-4 --partition 13
./dbctl inspect manifest --node storage-4 --partition 13
./dbctl down
```

`checkpoint-2 --list` ispisuje tačno 30 ID-jeva iz odeljka 32, po jedan stabilan ID u svakoj mašinski čitljivoj stavci. Potpuno izvršavanje pokreće svaki ID i emituje polja izveštaja iz fajla 01, odeljak 25.3, uz digest konfiguracije, reviziju metapodataka, uključene particije, ID-jeve operacija, tabele pokrivenosti i putanje artefakata. `--case` ne sme prećutno pokretati druge slučajeve niti zavisiti od njihovih zaostalih podataka.

Cela test kolekcija Checkpoint-a 2 mora stati u osam minuta predviđenih za ocenjivanje u fajlu 01, odeljak 26.1, na referentnom okruženju. To je razlog da se koriste failpoint-i vođeni događajima, mali nezavisni modeli, paralelna priprema klastera gde je bezbedna i vremenski ograničeno proveravanje stanja — nije razlog da se uklone obavezni potprimeri ili oslabe oracle provere.

## 36. Rubrika ocenjivanja — 25 poena

Kontrolna tačka ocenjuje se po timu, prema prijavljenom commit-u.

### 36.1 Ispravnost implementacije — 12 poena

| Oblast | Poeni |
|---|---:|
| Bootstrap/čitanje nadležnosti metapodataka zasnovanih na Raft-u i raspored engine-a particija | 2 |
| Determinističko rutiranje, validacija primaoca i ograničeno prosleđivanje | 2 |
| Dnevnik replikacije, uređeni/idempotentni P/C/A protokol, kvorum primenjenih kopija i konvergencija ispravnog klastera | 5 |
| Čitanja sa primarne replike i potpuno, validirano distribuirano skeniranje sa globalnim limitom | 3 |

### 36.2 Provere koje pišu studenti — 6 poena

| Oblast | Poeni |
|---|---:|
| Svi obavezni scenariji, provere specifične za granice i nezavisni logički/protokolski oracle-i | 4 |
| Determinizam, pokrivenost, izolacija, izveštaji, inspektori i dijagnostika neuspeha | 2 |

### 36.3 Odbrana i razumevanje — 7 poena

| Oblast | Poeni |
|---|---:|
| Praćenje jedne izabrane mutacije/skeniranja kroz nadležnost, poruke, dnevnike, engine-e i rezultat za klijenta | 3 |
| Predviđanje i obrazlaganje varijacije nastavnog osoblja na imenovanoj granici | 2 |
| Pronalaženje, objašnjenje i mala relevantna izmena koda/testa | 2 |

Tim mora osvojiti najmanje **4 od 7 poena na odbrani** da bi kontrolna tačka bila prihvaćena. U suprotnom nastavno osoblje može zahtevati ponovnu odbranu čak i ako predati testovi prolaze. CP2 ne može biti prihvaćen ako je narušen nasleđeni CP1 ugovor trajnosti: nastavno osoblje može ponovo pokrenuti svaki relevantan CP1 scenario kada distribuirani neuspeh ukazuje na lokalni engine.

## 37. Format odbrane

Odbrana koristi predati commit, čiste izolovane volumene i ulaze scenarija koje bira nastavno osoblje. Tipična odbrana izgleda ovako:

1. nastavno osoblje bira jedan standardni scenario i dodeljuje uloge članovima tima;
2. jedan član izračunava ključ→particija→replike i predviđa trag protokola;
3. drugi u kodu pronalazi provere nadležnosti, force/tačku linearizacije i predikat odgovora;
4. nastavno osoblje menja kašnjenje poruke, duplikat, aktivaciju failpoint-a, ulazni čvor, opseg ili vrednost;
5. tim pre izvršavanja predviđa status, stanje dnevnika/engine-a, brojače i javni rezultat;
6. test se pokreće iz izolovanog fixture-a i tim objašnjava svako odstupanje;
7. jedan član pravi malu izmenu implementacije ili oracle-a i ponovo pokreće usko određeni slučaj.

Nastavno osoblje može ispitivati bilo kog člana jer su predaja i ocena zajedničke za tim. Korisna pitanja uključuju:

- Zašto prepare kvorum ne dozvoljava javni uspešan odgovor?
- Koji događaj je logička odluka mutacije i koji kasniji događaji čine odgovor trajnim na dva uobičajena izvora čitanja?
- Kako duplirani COMMIT može stići sa novim ID-jem poruke, ali istim efektom?
- Zašto request ID nije distribuirani identitet operacije?
- Šta sprečava pomoćnu repliku ili zastareli ruter da menja proizvoljnu particiju?
- Na kojoj pauziranoj granici primarna replika sme da čita stare podatke, čeka ili mora da koristi nove podatke?
- Zašto svako podskeniranje dobija ceo globalni limit?
- Zašto dozvoljeni distribuirani scan može spojiti stanja pojedinačnih particija koja nikada nisu postojala istovremeno globalno?
- Šta bi bilo nebezbedno u upotrebi Raft-a za metapodatke uz pretpostavku da je replicirao i korisničke vrednosti?

## 38. Preporučeni redosled implementacije

Ovaj redosled je savetodavan, ali svaka faza treba da završi svoje testove pre nego što sledeći sloj počne da zavisi od nje.

### Faza A — Identitet klastera i višekratno upotrebljivi lokalni engine-i

- sačuvajte standalone režim i sve CP1 testove;
- uspostavite vlasništvo nad direktorijumima i status po čvoru/particiji;
- integrišite jednu Raft biblioteku za determinističku metadata mašinu stanja;
- implementirajte tačan bootstrap, linearizabilno čitanje, keš i inspektore;
- završite `CP2-META-*` i `CP2-RTE-006`.

### Faza B — Determinističko rutiranje i identifikatori

- prvo implementirajte nezavisne testove hash-a/vektora;
- beležite nepromenljive poglede na metapodatke;
- definišite omotače, ID operacije, kanonski digest i redosled validacije;
- rutirajte lokalne/udaljene GET i zahteve za mutacije uz najviše jedan skok;
- završite `CP2-RTE-001`–`005` pre pisanja logike replikacije.

### Faza C — Dnevnik replikacije i mašina stanja mutacije

- implementirajte/pregledajte uokvirene PREPARE, COMMIT i APPLIED zapise;
- proširite CP1 engine trajno idempotentnim `applyCommitted`;
- napravite handler-e pomoćnih replika i tabele duplikata/konflikata;
- napravite protokol primarne replike sa jednom operacijom u toku i kvorum primenjenih kopija za odgovor;
- dodajte konvergenciju ispravne treće replike i `CP2-REP-*` testove.

### Faza D — Čitanja i distribuirano skeniranje

- dodajte barijeru applied indeksa primarne replike;
- implementirajte jedan lokalni snapshot particije/digest rezultata;
- pošaljite tačno 16 logičkih zahteva i potpuno ih proverite;
- implementirajte ograničeno k-struko spajanje/globalni limit i greške po pravilu „potpuno ili neuspešno“;
- završite `CP2-SCN-*` pre optimizacije grupisanja transportnih poruka.

### Faza E — Dokazi i duge kampanje

- dovršite brojače, strukturirani trag i offline unakrsne provere;
- obezbedite da svi failpoint-i/mrežna pravila budu deterministički i podržavaju filtriranje;
- implementirajte `CP2-OBS-*`, pa obe kampanje sa nezavisnim modelima;
- izvršite CP1 regresiju, čist CP2, ponavljanja sa zadatim seed-om i probnu odbranu.

## 39. Šta izričito nije cilj Checkpoint-a 2

Nemojte implementirati sledeće umesto obavezne ispravnosti:

- failover primarne replike, promociju ili promenu epohe/dodele;
- oporavak podataka za nerazrešeni PREPARE, ponovno pokretanje sa potvrđenim, ali neprimenjenim stanjem ili namerno zaostalu repliku;
- dugotrajne mrežne podele, razrešavanje split-brain stanja, hinted handoff, anti-entropy ili popravku replika;
- dinamičko članstvo storage/metadata čvorova, rebalansiranje ili pomeranje opsega;
- Raft replikaciju korisničkih PUT/DELETE vrednosti;
- kvorum za čitanje, javna čitanja sa pomoćnih replika, podesivu konzistentnost ili režime eventualno konzistentnog čitanja;
- transakcije nad više ključeva, atomske grupe operacija, globalne snapshot-e ili sekundarne distribuirane transakcije;
- SQL, planiranje upita, join operacije ili novi korisnički jezik za sekundarne indekse;
- compaction/skraćivanje dnevnika replikacije;
- uklanjanje zastarelih tombstone zapisa između replika;
- merenje performansi, prilagodljivi sharding, keširanje, kompresiju, šifrovanje ili postavljanje u više regiona.

Retki indeks i Bloom filter iz Checkpoint-a 1 ostaju obavezni unutar svakog lokalnog engine-a; Checkpoint 2 ne dodaje drugi nezavisan projekat indeksiranja.

## 40. Zadate odluke i odluke tima

### 40.1 Zadato ugovorom projekta

- pet storage čvorova, tri metadata čvora, 16 fiksnih particija, RF `3`, WQ `2`;
- tačna mapa sa revizijom `1` i statične dodele tokom celog Checkpoint-a 2;
- Raft samo za metapodatke control plane-a;
- potvrđeni metapodaci, a ne formula raspoređivanja/pretpostavka iz keša, određuju nadležnost;
- jedan izolovan CP1 engine i dnevnik replikacije po lokalnoj replici particije;
- javna čitanja/upisi rutirani ka primarnoj replici i jedan skok prosleđivanja između storage čvorova;
- ID operacije `(partition, epoch, partitionSequence)` i kanonski digest;
- jedna mutacija u prvom planu po particiji, različite particije rade konkurentno;
- trajni PREPARE → trajni COMMIT → idempotentna lokalna primena → trajni APPLIED;
- javni uspeh tek pošto su primarna i jedna pomoćna replika trajno primenile operaciju;
- konvergencija iste operacije na trećoj ispravnoj replici;
- efekat tačnog duplikata je idempotentan, a konfliktni duplikat fatalan/eksplicitan;
- svih 16 particija učestvuje u svakom uspešnom distribuiranom skeniranju;
- snapshot po particiji, potpuna validacija, k-struko globalno spajanje, jedan globalni limit;
- deterministički failpoint-i, transportna pravila, inspektori i 30 standardnih testova.

### 40.2 Određuje tim, uz dokumentovanje

- Java ili Go i izabrana održavana Raft biblioteka/verzija;
- tačan raspored bajtova dnevnika unutar logičkog ugovora uokviravanja/kontrolnog zbira;
- HTTP klijentske/serverske biblioteke i biblioteke za serijalizaciju;
- organizacija niti/executor-a i konkretna implementacija brave particije;
- način predstavljanja trajno sačuvane pretrage distribuiranih identiteta u engine-u;
- konstante ograničenog ponavljanja/backoff-a unutar prvobitnih rokova;
- da li logička podskeniranja koja dele primarnu repliku koriste odvojene RPC pozive ili dokumentovanu grupu, uz očuvanje svih 16 logičkih opažanja;
- bezbedno ponašanje lokalnog čitanja posle otkaza putanje upisa particije;
- objedinjavanje životnog ciklusa čvora kada jedna dodeljena particija otkaže;
- dopune šeme dijagnostičkih log-ova/događaja koje ne otkrivaju korisničke vrednosti.

### 40.3 Odloženo za Checkpoint 3

- otkrivanje otkaza primarne replike i bezbedna promocija;
- prelazi dodele/epohe metapodataka preko Raft-a;
- kvorumski oporavak pripremljenih, potvrđenih i delimično primenjenih operacija;
- catch-up, popravka i ponovno pridruživanje replike posle propuštenih operacija;
- mrežne podele, zakasnele poruke stare epohe, ponovljeni padovi i promene lidera tokom oporavka;
- bezbedan nastavak dostupnosti/izričita nedostupnost pri tim otkazima;
- odgovarajući scenariji pada/oporavka i njihove varijacije nastavnog osoblja.

---

# Dodatak A — Radni list za bezbednost mutacije

Za svaku mutaciju i pauziranu granicu član tima treba da ume da popuni ovu tabelu pomoću traga i inspektora pre predviđanja rezultata za klijenta:

| Poslednja dokazana granica | Trajne kopije protokola | Uobičajene LSM kopije | Da li se javna vrednost sme čitati? | Da li je uspeh dozvoljen? | Preostala radnja u Checkpoint-u 2 |
|---|---:|---:|---:|---:|---|
| Pre PREPARE force-a primarne replike | 0 | 0 | Ne | Ne | Odbiti/zaustaviti bez efekta. |
| PREPARE primarne replike je force-ovan | 1 pripremljena | 0 | Ne | Ne | Dobiti prepare pomoćne replike. |
| Kvorum pripreme | Najmanje 2 pripremljene | 0 | Ne | Ne | Force-ovati COMMIT primarne replike. |
| COMMIT primarne replike je force-ovan | Najmanje 2 pripremljene; primarna potvrđena | 0 | Commit postoji, ali merodavno čitanje mora da sačeka lokalnu primenu | Ne | Primeniti na primarnoj replici. |
| Primarna replika APPLIED | Primarna potvrđena/primenjena; pomoćne pripremljene | 1 | Da, sa primarne replike posle barijere | Ne | Potvrditi/primeniti na pomoćnoj replici. |
| Kvorum primenjenih kopija za odgovor | Primarna + najmanje 1 pomoćna potvrđene/primenjene | Najmanje 2 | Da | Da, unutar roka | Odgovoriti i usaglasiti treću repliku. |
| Uspešan odgovor poslat klijentu | Isto ili više | Najmanje 2 | Da | Već poslat | Nastaviti konvergenciju treće replike. |
| Sve tri replike su usaglašene | 3 potvrđene/primenjene | 3 | Da | Već poslat | Spremnost/uredno ponovno pokretanje je bezbedno. |

Brojevi nisu zamena za identitet: svaka prebrojana kopija mora se odnositi na isti ID operacije i digest. „Dve replike imaju neku vrednost“ nije dokaz kvoruma.

## A.1 Radni list za nadležnost

| Pitanje | Zahtevani odgovor |
|---|---|
| Koja mapa je odobrila zahtev? | ID klastera, digest konfiguracije, revizija metapodataka i zabeležena stavka. |
| Ko sme da dodeli redni broj? | Samo imenovana primarna replika za tu particiju i epohu. |
| Koja je tačna mutacija? | ID operacije, kanonski digest, vrsta, ključ i dužina/digest vrednosti. |
| Koje poruke su ponovni pokušaji? | Isti ID/digest operacije, različiti ID-jevi pokušaja poruke. |
| Koja stanja replika se računaju za odgovor? | Trajni APPLIED na primarnoj i najmanje jednoj dodeljenoj pomoćnoj replici. |
| Šta sme da koristi javno čitanje? | Engine trenutne primarne replike nakon što applied indeks pokrije commit indeks. |
| Čemu scan koordinator sme da veruje? | Svim 16 validiranim podrezultatima primarnih replika iz jedne zabeležene mape. |

# Dodatak B — Samoprovera pre odbrane

Pre proglašavanja Checkpoint-a 2 završenim, svaki član tima treba da ume da:

- izračuna particiju zadatog ključa i pročita njenu reviziju/epohu/replike;
- isprati uobičajen PUT do tri dnevnika replikacije i lokalnih LSM zapisa;
- razlikuje zahtev, poruku, operaciju, redni broj particije i lokalni redni broj;
- predvidi svaki red dodatka A bez pokretanja koda;
- objasni zašto svako odbijanje ne upisuje nijedan bajt;
- dokaže idempotentnost duplikata preko identiteta vidljivog posle ponovnog pokretanja;
- objasni tačan trenutak odgovora sa WQ=2 i kasniju konvergenciju do RF=3;
- napravi scatter–gather kontraprimer koji pokazuje grešku limita po particiji;
- dijagnostikuje neuspešan scenario pomoću statusa/brojača/inspektora, umesto slike teksta u konzoli;
- reprodukuje neuspeh sa zadatim seed-om pomoću ID-ja scenarija i indeksa operacije;
- identifikuje šta CP2 namerno odbija da oporavi i šta CP3 mora da doda;
- napravi malu relevantnu izmenu koda ili oracle-a bez oslanjanja na člana koji je prvobitno implementirao taj modul.
