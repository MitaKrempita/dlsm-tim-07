# Veliki podaci — semestralni projekat distribuirane LSM baze

## Osnove projekta, izvršavanje i zajednička pravila proverljivosti

**Radni naslov:** Izrada distribuirane LSM baze ključ–vrednost otporne na otkaze  
**Namenjeno:** studentskim timovima četvrte godine i nastavnom osoblju  
**Status:** zajednički uvod za studente i specifikacija pravila celog projekta, usklađena sa sve tri kontrolne tačke (checkpoint)  
**Organizacija nastave:** 13 vežbi × 90 minuta  
**Timovi:** 3–4 studenta  
**Ocenjivanje:** 75 poena, raspoređenih na tri kontrolne tačke od po 25 poena  
**Prateća uputstva za implementaciju:** [Checkpoint 1 — lokalni LSM mehanizam sa garancijom trajnosti](Checkpoint%201.md), [Checkpoint 2 — particionisanje, usmeravanje i replikacija u uslovima normalnog rada](Checkpoint%202.md) i [Checkpoint 3 — ispravnost distribuiranog sistema pri otkazima](Checkpoint%203.md)  
**Prateće uputstvo za nastavu:** [Uputstvo za asistente za 13 implementacionih vežbi](../../Uputstvo%20za%20Asistente.md)

> Ovo je jedinstvena zajednička specifikacija projekta. Objašnjava konačan sistem, zajedničke pojmove, Docker okruženje, javne interfejse, mogućnosti praćenja sistema (observability), kontrolisano izazivanje otkaza, komande i format izveštaja o testiranju. Dokument svake kontrolne tačke zatim objašnjava i precizno određuje mehanizam i izvršive testove uvedene u toj kontrolnoj tački.

---

## Prvo pročitajte ovo

Počnite odavde pre nego što otvorite dokument neke kontrolne tačke. Ovaj fajl odgovara na četiri česta pitanja:

1. **Šta pravimo i zašto?**
2. **Koja zajednička pravila važe za implementaciju svakog tima?**
3. **Kako baza mora da se izgradi, pokrene, prati, izloži otkazima i testira?**
4. **Koja kontrolna tačka precizno određuje algoritam, format bajtova i kriterijum ispravnosti ishoda testa (test oracle)?**

Ovaj fajl namerno ne ponavlja svaki bajt dnevnika prethodnog upisa (write-ahead log, WAL), svaki prelaz replikacionog dnevnika (replication journal), sertifikat za dodelu uloge primarnog čvora (promotion) ili pojedinačni postupak testiranja. Ti detalji nalaze se u odgovarajućem checkpoint dokumentu, uz kod čiju izradu usmeravaju i testove koji ih dokazuju.

### Jedna zajednička specifikacija, bez dve konkurentne osnove

U ranijim nacrtima osnove projekta bile su odvojene od pravila izvršavanja i proverljivosti. Zbog toga su studenti morali da prelaze između dokumenata da bi razumeli jedan zahtev, a zajednička pravila mogla su da postanu neusaglašena. Ovaj fajl sada objedinjuje obe uloge. Stari dokument 02 zadržan je samo kao pokazivač za stare veze i ne sadrži samostalne zahteve.

### „Mutacija“ znači jednu operaciju `PUT` ili `DELETE`

**Mutacija (mutation)** je jedan klijentski zahtev kojim se pokušava promena logičkog stanja baze:

- `PUT(key,value)` stvara ili zamenjuje vrednost;
- `DELETE(key)` beleži oznaku brisanja (tombstone), čak i kada ključ već ne postoji;
- `GET` i `SCAN` su operacije čitanja;
- prenos memorijske tabele na disk (flush) i spajanje i preuređivanje tabela (compaction) jesu operacije održavanja: menjaju način predstavljanja podataka, a ne logički odgovor;
- ponovno izvođenje zapisa tokom oporavka (recovery replay) rekonstruiše staru mutaciju i ne sme da izmisli novu.

Ovaj pojam koristi se u svim projektnim dokumentima. U kontrolnoj tački 1 svaka prihvaćena lokalna mutacija dobija pozitivan redni broj mutacije i jedan WAL zapis. Kasnije ista logička mutacija nosi i identifikatore particije i replikacije potrebne distribuiranom protokolu.

### Izrazi koji određuju obaveznost pravila

| Oznaka | Šta studenti treba da urade |
|---|---|
| **REQUIRED / MUST — OBAVEZNO / MORA** | Implementirati i testirati ovo ponašanje koje se ocenjuje. |
| **MUST NOT / PROHIBITED — NE SME / ZABRANJENO** | Ne koristiti ovu prečicu niti dozvoliti ovaj ishod. |
| **RECOMMENDED BASELINE — PREPORUČENA OSNOVA** | Prednost dati ovom najjednostavnijem podržanom rešenju; drugačije rešenje mora imati ekvivalentne garancije i testove. |
| **TEAM CHOICE / MAY — IZBOR TIMA / MOŽE** | Izabrati u navedenim granicama i dokumentovati izbor. |
| **OPTIONAL — OPCIONO** | Korisno, ali nije neophodno za poene. |
| **OUT OF SCOPE — VAN OBIMA ZADATKA** | Ne trošiti projektno vreme na implementaciju ovoga radi ocenjivanja. |

Kada se kratko objašnjenje i precizna tabela prividno razlikuju po preciznosti, merodavno je tačno numerisano pravilo ili tabela. Ako kontrolna tačka dodatno precizira zajedničku ideju, njeno konkretnije pravilo važi za tu kontrolnu tačku; ono ne sme da oslabi garanciju koja važi za ceo projekat.

### Koji dokument odgovara na koje pitanje?

| Dokument | Za šta je merodavan | Primer pitanja |
|---|---|---|
| Dokument 01 — ova zajednička specifikacija | Obrazovni ciljevi, konačna arhitektura, zajedničko Docker/API/test okruženje, garancije celog projekta i ono što nije cilj | Koja krajnja tačka (endpoint) aktivira failpoint i zašto je Raft odvojen od korisničkih podataka? |
| [Dokument 03 — Checkpoint 1](Checkpoint%201.md) | Precizno ponašanje lokalnog LSM mehanizma, pravila za WAL/SSTable/manifest, oporavak, 33 testa i prva rubrika za 25 poena | Kada sme da se odseče nepotpun završetak WAL-a? |
| [Dokument 04 — Checkpoint 2](Checkpoint%202.md) | Precizna mapa metapodataka, particionisanje, usmeravanje, replikacija u uslovima normalnog rada, distribuirani scan, 30 testova i druga rubrika | Kada je pripremljena mutacija vidljiva? |
| [Dokument 05 — Checkpoint 3](Checkpoint%203.md) | Precizna pravila oporavka, dodele uloge primarnog čvora, fencing mehanizma, dopune replika (catch-up), provere nadležnosti (authority barrier), 30 testova i završna rubrika | Kada novi primarni čvor sme da obrađuje zahteve? |
| [Dokument 06 — Uputstvo za asistente](../../Uputstvo%20za%20Asistente.md) | Kako asistent priprema, objašnjava, demonstrira i podržava 13 vežbi | Šta treba prikazati na vežbi 9? |

Dokumenti se nadovezuju i njihovi zahtevi moraju biti ispunjeni zajedno. Ovaj fajl određuje zajednički format mrežnih poruka ili komandi; kontrolna tačka može ga proširiti poljima, stanjima, endpoint-ima, failpoint-ima i greškama potrebnim njenom mehanizmu.

### Semestar kroz tri kontrolne tačke

| Kontrolna tačka | Šta studenti dodaju | Kako se pokreće | Obavezni testovi | Poeni |
|---|---|---|---:|---:|
| 1 — Lokalni mehanizam sa garancijom trajnosti | WAL, MemTable tabele, SSTable tabele, retki indeks (sparse index), Bloom filter, manifest, flush, compaction, oporavak i deterministički testovi lokalnih otkaza | Jedan Docker servis `standalone` i jedan trajni volumen (persistent volume) | 33 | 25 |
| 2 — Distribucija u uslovima normalnog rada | Fiksno logičko particionisanje, usmeravanje, operacije unutar particije, replike podataka, replikacija u uslovima normalnog rada i distribuirani scatter–gather scan | Tri Raft čvora metapodataka i pet skladišnih čvorova | 30 | 25 |
| 3 — Ispravnost distribuiranog sistema pri otkazima | Ponašanje kvoruma, podele mreže, neizvesnost pri ponavljanju zahteva, catch-up, dodela uloge primarnog čvora, epohe/fencing, odbijanje zastarelog primarnog čvora i ponovljeni oporavak | Isti kompletan klaster uz kontrolisano izazvane otkaze | 30 | 25 |

Četvrta kolona predstavlja broj zasebno izvršivih obaveznih scenarija, a ne poene. Ukupno postoje **93 obavezna checkpoint testa**. Njihovi potpuni postupci i kriterijumi ispravnosti nalaze se u tri checkpoint fajla; ne postoji poseban fajl sa specifikacijom studentskih testova. Implementacija kontrolne tačke 1 ne odbacuje se posle odbrane. Svaka kasnija replika podataka ugrađuje taj isti lokalni mehanizam, a kasniji testovi mogu otkriti raniju grešku.

### Kako čitati ovaj fajl

- Ako se prvi put susrećete sa projektom, pročitajte pojmovni uvod u nastavku i odeljke 1–6.
- Pre izbora biblioteka ili arhitekture pročitajte odeljke 8–10 i 14.
- Pre odbrane kontrolne tačke ponovo pročitajte garancije, globalne invarijante, odgovornost pri korišćenju AI alata, odeljke 21–26 i precizne testove odgovarajuće kontrolne tačke.
- Ne pokušavajte da zapamtite svaku grupu otkaza iz odeljka 7. Koristite ga kao mapu pitanja koja checkpoint dokumenti pretvaraju u izvršive scenarije.
- Tokom implementacije držite ovaj fajl otvoren radi zajedničkih naziva, portova, omotača poruka (envelope), komandi životnog ciklusa, failpoint mehanizama i polja izveštaja; dokument trenutne kontrolne tačke koristite za algoritam i kriterijum ispravnosti.

| Oblast | Odeljci | Na šta bi trebalo da možete da odgovorite posle čitanja |
|---|---|---|
| Svrha i tok rada tokom semestra | 1–3 | Šta pravimo, šta se ocenjuje i kako se projekat razvija? |
| Arhitektura i garancije | 4–6 | Gde se nalaze podaci/metapodaci i šta obećava uspešna operacija? |
| Razmišljanje o otkazima | 7 | Koji padovi procesa, I/O i mrežni problemi, zastareli čvorovi i situacije pri oporavku su bitni? |
| Granice implementacije | 8–9 | Koje mehanizme studenti moraju da naprave, koje biblioteke su dozvoljene i šta je van obima zadatka? |
| Ispravnost i odgovornost za rešenje | 10–12 | Koje globalne invarijante važe u svakoj kontrolnoj tački i šta tim mora da razume/preda? |
| Zajedničko izvršno okruženje i API | 14–20 | Koje procese, portove, formate zahteva i javne operacije mora da obezbedi svaki tim? |
| Kontrola otkaza i dokazi | 21–26 | Kako testovi izazivaju precizan otkaz, čuvaju volumene, pokreću scenarije i beleže dokaze? |
| Merodavnost i brzi pregled | 27–28 | Koji izbori su ovde fiksirani i koja kontrolna tačka određuje tačan mehanizam? |

### Brzi uvod za asistenta

Ceo projekat može se uvesti jednom pričom:

> Kontrolna tačka 1 obezbeđuje trajnost jedne mutacije na jednom čvoru. Kontrolna tačka 2 preslikava njen ključ u jednu particiju i obezbeđuje da ista mutacija bude trajna i primenjena na dve od tri replike pre potvrde uspeha. Kontrolna tačka 3 čuva ispravnost tog uspeha kada procesi padaju, poruke nestaju i nadležnost se prenosi: sama sumnja ne daje ovlašćenje, viša epoha se trajno uspostavlja fencing postupkom i usaglašava na kvorumu, a svako jako konzistentno čitanje ili upis dokazuje i aktuelnost podataka i važeću nadležnost.

Kada objašnjavate neko ponašanje, postavite sledeća pitanja ovim redom:

1. Koja logička operacija se pokušava?
2. Koji trajni dokazi postoje upravo na ovoj granici izvršavanja?
3. Koji čvor ili epoha trenutno imaju nadležnost potvrđenu u metapodacima?
4. Šta klijent sme da zaključi iz odgovora — ili njegovog izostanka?
5. Koji obavezni test i prateći artefakt dokazuju odgovor?

Ako odgovor zavisi od tačnih bajtova, prelaza stanja ili dozvoljenih ishoda pada procesa, otvorite odgovarajuću checkpoint tabelu umesto da improvizujete.

## Pojmovni uvod — baza na jednoj stranici

### Logičko i fizičko stanje

**Logičko stanje (logical state)** jeste ono što klijent treba da vidi: na primer, `alpha=A`, dok `beta` ne postoji. **Fizičko stanje (physical state)** jeste način na koji je taj odgovor trenutno predstavljen: WAL zapisi, stavke memorijske tabele (MemTable), zapisi sortirane nepromenljive tabele na disku (SSTable), tombstone oznake, metapodaci manifesta, a kasnije i kopije na više replika.

Flush, compaction i oporavak ispravni su samo ako mogu da menjaju fizičko stanje uz očuvanje zahtevanog logičkog stanja. Ova razlika objašnjava zašto je provera samog postojanja fajla slab dokaz i zašto provera samo jednog završnog `GET` odgovora može propustiti opasnu grešku manifesta ili WAL-a.

### Lanac lokalne trajnosti

U kontrolnoj tački 1 jedna mutacija prolazi kroz više slojeva:

```mermaid
flowchart LR
    C["Klijentski PUT"] --> W["Trajno sinhronizovan WAL zapis"]
    W --> M["MemTable"]
    M --> S["SSTable objavljena u manifestu"]
    S --> R["Oporavljeno stanje"]
```

WAL štiti mutaciju čiji je uspeh potvrđen pre nego što ona dospe u merodavnu SSTable tabelu. MemTable omogućava brzo čitanje novijih zapisa, ali nestaje sa procesom. SSTable je nepromenljiv sortiran fajl. Manifest određuje koje SSTable tabele pripadaju bazi; fajl koji deluje ispravno, ali na koji manifest ne upućuje, jeste samo nepridruženi fajl (orphan). Zato su „upisao sam fajl“ i „baza je objavila fajl“ različite tvrdnje.

### Distribucija dodaje kopije i nadležnost

Particionisanje (partitioning) odgovara na pitanje **kojoj logičkoj particiji pripada ovaj ključ?** Replikacija (replication) odgovara na pitanje **koji čvorovi čuvaju kopije te particije?** Primarna replika (primary) koordinira operacije jedne particije; kvorum upisa (write quorum) određuje koliko trajnih kopija mora da postoji pre potvrde uspeha. Epoha (epoch) omogućava da fencing mehanizam spreči delovanje nekadašnje primarne replike nakon promene nadležnosti.

Raft se koristi samo za malo stanje upravljačkog sloja (control plane) koje određuje ko je za šta odgovoran. Ne čuva sve korisničke vrednosti i ne zamenjuje lokalni WAL ili replikaciju podataka koju studenti implementiraju.

### Replikacija u normalnom radu razdvaja nameru, odluku i čuvanje podataka

Kontrolna tačka 2 koristi tri izraza koji se ne smeju svesti na isto značenje:

- **PREPARE** trajno vezuje jednu tačno određenu operaciju i njen sadržaj (payload) za repliku, ali promena još nije vidljiva javnim operacijama čitanja;
- **COMMIT** beleži neopozivu odluku primarne replike;
- **APPLIED** dokazuje da je operacija za koju je doneta COMMIT odluka prošla kroz uobičajeni mehanizam kontrolne tačke 1 i sada pripada vidljivom lokalnom stanju ključ–vrednost.

Potvrda uspeha javne operacije čeka lokalno stanje sa donetom COMMIT odlukom i izvršenom primenom na primarnoj i bar jednoj drugoj, pomoćnoj replici (backup replica). Replikacioni dnevnik beleži činjenice o usaglašavanju; WAL i LSM fajlovi iz kontrolne tačke 1 čuvaju korisničku mutaciju. Nijedan dnevnik ne zamenjuje drugi.

### Oporavak od otkaza menja nadležnost u fazama

Izostali signal prisutnosti (heartbeat) stvara sumnju, a ne novu primarnu repliku. U kontrolnoj tački 3 promena nadležnosti prolazi kroz trajne dokaze:

```mermaid
flowchart TB
    S["Sumnja na otkaz primarne replike"] --> P["Raft potvrđuje višu epohu na čekanju"]
    P --> F["Kvorum podataka blokira staru epohu"]
    F --> R["Kvorum usaglašava jednu istoriju"]
    R --> A["Raft aktivira kandidata sa spremnim podacima"]
```

Kandidat ne sme da obrađuje zahteve samo zato što je imenovan. Kvorum podataka prvo trajno beleži zabranu starijih epoha (fence) za višu epohu, usaglašava jednu bezbednu istoriju i postaje spreman u pogledu podataka (data-ready). Raft zatim aktivira dodelu nadležnosti. Jako konzistentne operacije i dalje koriste svežu proveru nadležnosti na kvorumu (authority barrier), tako da zastareli ili odvojeni čvorovi ne mogu da završe operaciju stare epohe. Istek roka (timeout) može pokrenuti proveru, ali sam protok vremena nikada ne daje nadležnost.

### Jedna mutacija kroz završen projekat

Pretpostavimo da klijent šalje `PUT(alpha,A)`:

1. Ulazni skladišni čvor (entry node) proverava ispravnost zahteva prema zajedničkom API-ju i izračunava particiju ključa.
2. Potvrđeni metapodaci određuju trenutnu primarnu repliku, skup replika i epohu te particije.
3. Primarna replika određuje redosled mutacije, a svaka učesnička replika koristi svoj lokalni mehanizam iz kontrolne tačke 1 da doda zapis i prinudno sinhronizuje trajno stanje sa skladištem (force).
4. Tek kada je stanje trajno na zahtevanom kvorumu podataka **i** sveža authority barrier provera potvrdi da taj kvorum još pripada aktivnoj epohi, završeni sistem sme da pošalje uspešan odgovor.
5. Ako se odgovor izgubi, ishod je klijentu nepoznat: za mutaciju je možda već doneta COMMIT odluka.
6. Ako se nadležnost kasnije prenese, viša epoha se trajno uspostavlja fencing postupkom na kvorumu podataka; presek učesnika provera za čitanje i upis sa tim kvorumom sprečava staru primarnu repliku da uspešno završi zastarele operacije.

Kontrolna tačka 1 implementira lokalnu trajnu primenu iz koraka 3. Kontrolna tačka 2 dodaje usmeravanje i usaglašavanje replika u normalnom radu. Kontrolna tačka 3 dodaje oporavak, promene nadležnosti i završnu authority barrier proveru.

### Testovi su izvršiva objašnjenja

Test baze zahteva više od ulaza i jedne očekivane vrednosti. On određuje poznato početno stanje, tačan redosled operacija, determinističku granicu otkaza, ono što je klijent opazio, dozvoljeno oporavljeno logičko stanje, merodavne fajlove ili replike i invarijantu koju dokazuje. Zato su checkpoint testovi deo specifikacije, a ne naknadni dodatak.

### Rečnik za početnike

| Pojam | Značenje u ovom projektu |
|---|---|
| Ključ / vrednost (key / value) | Ključ identifikuje jednu stavku; njena vrednost je niz bajtova čiji sadržaj baza ne tumači i koji ne mora biti tekst. |
| WAL | Dnevnik prethodnog upisa u koji se samo dodaje na kraj (append-only) i koji se prinudno sinhronizuje pre nego što lokalna mutacija sme da dobije potvrdu uspeha. |
| MemTable | Uređen prikaz novijih zapisa u memoriji; brz, ali nestaje sa gubitkom memorijskog stanja. |
| SSTable | Nepromenljivi sortirani zapisi na disku, uz metapodatke indeksa/filtera. |
| Tombstone | Zapis brisanja sa rednim brojem koji skriva starije vrednosti. Nije prazna vrednost. |
| Manifest | Trajan spisak merodavnih SSTable tabela i povezanih metapodataka za oporavak. |
| Flush | Prenos jedne nepromenljive MemTable generacije u novoobjavljenu SSTable tabelu. |
| Compaction | Spajanje objavljenih SSTable tabela bez promene logičkog rezultata. |
| Particija (partition) | Deterministički deo prostora ključeva kojim se raspodeljuje nadležnost za podatke. |
| Skup replika (replica set) | Čvorovi koji čuvaju kopije jedne particije. |
| Primarna replika (primary) | Replika trenutno ovlašćena da koordinira operacije jedne particije. |
| Ulazni čvor / ruter (entry node / router) | Skladišni čvor kome se klijent prvo obraća; pronalazi nadležnu primarnu repliku ili joj prosleđuje zahtev. |
| Kvorum (quorum) | Najmanji broj učesnika potreban za bezbednu odluku ili potvrdu. |
| Epoha (epoch) | Monotono rastući identifikator za fencing pri dodeli uloge primarne replike. |
| Prepared / committed / applied | Trajna namera / neopoziva odluka replike / mutacija primenjena kroz uobičajeni lokalni mehanizam. |
| Raft | Protokol/biblioteka za konsenzus, ovde korišćen samo za metapodatke klastera. |
| Sloj podataka / upravljački sloj (data plane / control plane) | Korisničke vrednosti i njihove replike / potvrđeni metapodaci koji određuju nadležnost. |
| Epoha na čekanju (pending epoch) | Pokušaj oporavka koji je Raft odobrio, ali koji još ne sme da obrađuje javne zahteve. |
| Fence | Trajno obećanje replike da će i posle ponovnog pokretanja odbijati poruke kojima se traži ostvarivanje nadležnosti niže epohe. |
| Authority barrier | Svež dokaz dobijen od kvoruma replika podataka koje ispunjavaju uslove da jako konzistentna operacija i dalje pripada aktivnoj epohi. |
| Catch-up | Proveren prenos/ponovno izvođenje zapisa kojim se zastarela ili prazna replika dovodi do jedne kanonske istorije pre nego što postane spremna. |
| Nepoznat ishod (unknown outcome) | Klijent nije dobio konačan odgovor iako mutacija možda već jeste trajna. |
| Failpoint | Imenovana deterministička tačka u kodu na kojoj test pauzira izvršavanje, ruši proces ili izaziva grešku. |
| Test oracle | Tačno određena opažanja koja razlikuju ispravan ishod od zabranjenog. |

# Deo I — Šta pravimo i zašto

## 1. Sažetak projekta

Tokom semestra svaki tim napraviće malu distribuiranu bazu ključ–vrednost čiji je lokalni mehanizam za skladištenje podataka (storage engine) zasnovan na LSM stablu (log-structured merge-tree).

Baza se neće oslanjati na postojeći mehanizam za skladištenje. Studenti će sami implementirati osnovne mehanizme: WAL, tabele u memoriji, nepromenljive tabele na disku, indekse, Bloom filtere, tombstone oznake, compaction i oporavak posle pada procesa. Zatim će bazu distribuirati na više Docker kontejnera koristeći logičko particionisanje i replikaciju.

Za upravljački sloj koji čuva metapodatke klastera može se koristiti Raft biblioteka. Protokol replikacije podataka, lokalno trajno čuvanje, logika oporavka i testovi otkaza ostaju odgovornost studenata.

Konačan sistem namerno je mnogo manji od produkcione baze. Njegova svrha je da osnovni mehanizmi baza i distribuiranog skladištenja postanu vidljivi, izvršivi i proverljivi.

## 2. Obrazovni cilj

Projekat je uspešan kada studenti prestanu da posmatraju trajnost baze (durability), indekse, replikaciju i preuzimanje uloge posle otkaza (failover) kao neprozirne usluge. Treba da umeju da prate zahtev od klijenta, kroz memoriju i operativni sistem, do trajnog skladišta i replika, i da objasne šta je moguće nakon otkaza u svakom koraku.

Po završetku projekta studenti treba da umeju da:

1. Objasne tok upisa i tok čitanja u LSM mehanizmu za skladištenje.
2. Razlikuju memoriju procesa, keš stranica operativnog sistema (page cache) i trajno skladište.
3. Objasne zašto upis bajtova u fajl nije isto što i obezbeđivanje trajnosti upisa.
4. Osmisle WAL sa uokvirenim zapisima i kontrolnim zbirovima i oporave podatke iz njega.
5. Objasne zajednički rad SSTable tabela, retkih indeksa, Bloom filtera, tombstone oznaka i compaction postupka.
6. Navedu invarijante koje sprečavaju gubitak podataka za koje je potvrđen uspeh prilikom pada procesa.
7. Objasne razliku između particionisanja i replikacije.
8. Razmišljaju o primarnim replikama, kvorumima, zastarelim replikama, failover postupku i situacijama u kojima više odvojenih čvorova smatra da ima primarnu ulogu (split-brain).
9. Objasne šta Raft štiti u ovom projektu, a šta ne štiti.
10. Prepoznaju da timeout i izostanak odgovora ne dokazuju neuspeh operacije.
11. Naprave determinističke testove koji ruše ili izoluju komponentu u precizno određenoj tački operacije.
12. Dijagnostikuju distribuirani otkaz na osnovu trajnog stanja, dnevnika, epoha i tragova poruka, umesto samo na osnovu intuicije.

## 3. Organizacija projekta

- Studenti rade u timovima od tri ili četiri člana.
- Razvoj traje tokom 13 vežbi. Vežbe pružaju vreme za vođenu implementaciju, ali se očekuje i značajan rad van nastave.
- Projekat se ocenjuje na tri kumulativne kontrolne tačke. Kasnije kontrolne tačke zahtevaju ispravljanje nedostataka otkrivenih u ranijim, čak i kada pripadaju već ocenjenoj funkcionalnosti. Pravila ponovne predaje i odbrane definisana su u odeljku o ocenjivanju svakog checkpoint dokumenta.
- Svaki tim od početka projekta održava jedan repozitorijum pod kontrolom verzija.
- Ceo sistem mora biti ponovljivo izgradiv i pokretljiv u Docker-u na jednom fizičkom računaru. Nije potreban pristup većem broju fizičkih računara.
- Testovi su deo implementacije, a ne opcioni dodatak posle završetka baze.
- Ocena se dodeljuje timu. Na svakoj kontrolnoj tački drugi član vodi usmenu odbranu, a svi članovi odgovorni su za razumevanje celog predatog sistema.

## 4. Pregled sistema

Sistem ima dva konceptualna sloja:

- **Sloj podataka (data plane)** čuva korisničke ključeve i vrednosti. Obuhvata LSM mehanizam, logičke particije, primarne replike, ostale replike i protokol replikacije podataka koji studenti implementiraju.
- **Upravljački sloj (control plane)** čuva malu količinu metapodataka klastera, kao što su mapa particija, raspored replika, trenutne dodele primarne uloge i monotono rastuće konfiguracione epohe. Ovi metapodaci repliciraju se pomoću Raft-a.

```mermaid
flowchart TB
    C["Klijent"] --> E["Ulazni čvor i ruter"]
    E --> P["Trenutna primarna replika particije"]
    P --> R1["Replika A"]
    P --> R2["Replika B"]
    M["Raft grupa metapodataka"] --> E
    M --> P
```

Dijagram prikazuje odgovornosti pri obradi zahteva, a ne zaseban program za svaku kutiju. Fiksirana konfiguracija ima tri namenska kontejnera za metapodatke i pet kontejnera za skladištenje. Svaki skladišni kontejner može istovremeno biti ulazni ruter, primarni za neke particije i pomoćna replika za druge. Raft čvorovi metapodataka nisu smešteni zajedno sa skladišnim čvorovima. Kontrolna tačka 1 pokreće samo odvojeni profil `standalone`; odeljci 15–17 definišu sve nazive servisa i portove.

### 4.1 Lokalno skladištenje

Svaki skladišni čvor poseduje lokalni LSM mehanizam koji može da čuva podatke jedne ili više logičkih particija. Mehanizam najmanje mora da obuhvati:

- dnevnik prethodnog upisa (WAL);
- uređenu MemTable tabelu i nepromenljivo MemTable stanje;
- nepromenljive SSTable fajlove;
- retki SSTable indeks;
- Bloom filtere;
- tombstone oznake obrisanih ključeva;
- flush i compaction;
- trajne metapodatke koji opisuju važeće stanje na disku;
- oporavak pri pokretanju nakon neregularnog prekida procesa.

Kontrolna tačka 1 definiše i testira ove mehanizme u standalone režimu. Kasniji skladišni čvorovi moraju ponovo da koriste isti mehanizam, umesto da implementiraju drugi, nezavisan put trajnog čuvanja podataka.

### 4.2 Particionisanje

Prostor ključeva podeljen je na **16 fiksnih logičkih particija**, numerisanih `0..15`. SHA-256 funkcija nezavisna od programskog jezika preslikava svaki važeći ključ u tačno jednu particiju. Logičke particije omogućavaju da broj particija ne mora biti jednak broju od pet pokrenutih skladišnih čvorova. Odeljak 16.2 određuje tačne bajtove sažetka (digest) i modulo računanje, tako da Java, Go i nastavnički izvršavač testova dobijaju isti rezultat.

Članstvo u klasteru i broj logičkih particija fiksni su tokom jednog pokretanja testova. Dodavanje i uklanjanje čvorova tokom rada i automatska preraspodela podataka (rebalancing) van su obaveznog obima.

### 4.3 Replikacija

Svaka logička particija ima konfigurisan skup replika: jednu trenutnu primarnu i dve pomoćne replike. Fiksirani faktor replikacije je `3`; standardni klaster ima pet skladišnih čvorova, a uspešna distribuirana mutacija zahteva kvorum upisa od `2` replike podataka na kojima je mutacija trajno primenjena: primarnu i bar jednu različitu pomoćnu repliku. U završnoj kontrolnoj tački aktivna primarna replika pribavlja i zahtevane sveže dokaze nadležnosti od replika koje ispunjavaju uslove. Kvorum metapodataka i kvorum podataka su odvojeni: jedan usaglašava nadležnost, a drugi štiti korisničke podatke.

Studenti implementiraju protokol koji prenosi mutacije na replike podataka, prati njihov napredak, obrađuje ponavljanja zahteva i priprema oporavljenu ili zamensku repliku da bezbedno obrađuje zahteve.

### 4.4 Konsenzus o metapodacima

Raft grupa od tri čvora replicira metapodatke klastera. Studenti ne moraju da implementiraju sam Raft algoritam, ali moraju da integrišu odobrenu biblioteku, definišu mašinu stanja metapodataka (state machine), pravilno trajno čuvaju njeno stanje i demonstriraju izbor lidera i oporavak.

Raft nije zamena za WAL baze ili protokol replikacije podataka. Korisnički podaci koje čuva LSM mehanizam ne upisuju se u Raft dnevnik metapodataka.

## 5. Model podataka i operacije

Baza čuva vrednosti čiji sadržaj ne tumači, adresirane jedinstvenim ključevima. Nema šeme, tabele, spajanja (join) ni upitni jezik.

- Ključevi sadrže `1..128` ASCII znakova iz skupa `[A-Za-z0-9._~-]` i uređeni su leksikografski po bajtovima tumačenim kao neoznačene vrednosti.
- Vrednosti su nizovi do 262 144 dekodirana bajta čiji se sadržaj ne tumači; u JSON API-ju koriste standardni Base64 sa dopunom (padding). Prazna vrednost je važeća i nije isto što i odsustvo.
- Novi `PUT` za postojeći ključ zamenjuje prethodnu vrednost.
- `DELETE` je logički idempotentan — ponavljanje i dalje ostavlja ključ odsutnim — ali svaki prihvaćeni poziv jeste nova mutacija sa novim identitetom za određivanje redosleda i interno je predstavljen tombstone oznakom.
- Interno uređivanje mora koristiti logičke redne brojeve i konfiguracione epohe, a ne vremenske oznake zidnog sata (wall-clock timestamps).

### 5.1 Obavezne klijentske operacije

| Operacija | Obavezno spolja vidljivo ponašanje |
|---|---|
| `PUT(key, value)` | Stvara ili zamenjuje vrednost povezanu sa ključem. |
| `GET(key)` | Vraća najnoviju vrednost čiji je upis uspešno završen ili jasan rezultat da ključ nije pronađen. |
| `DELETE(key)` | Čini ključ odsutnim i uspešna je i ako ključ već nije postojao. |
| `SCAN(startKey, endKey, limit)` | Vraća najviše `limit` živih parova ključ–vrednost, u globalnom redosledu ključeva, iz poluotvorenog intervala `[startKey, endKey)`. |

### 5.2 Distribuirani scan

Ograničeno uređeno skeniranje (scan) obavezno je i u lokalnom LSM mehanizmu i u distribuiranoj bazi. Distribuirana operacija koristi postupak slanja zahteva particijama i objedinjavanja odgovora (scatter–gather):

1. Ulazni čvor određuje koje logičke particije mogu sadržati ključeve u traženom intervalu.
2. Šalje zahtev za lokalni scan trenutnoj primarnoj replici svake potrebne particije.
3. Svaka primarna replika izvršava uređeni lokalni scan koji razrešava MemTable tabele, SSTable tabele, duplirane verzije i tombstone oznake.
4. Ulazni čvor izvršava k-struko spajanje (k-way merge) sortiranih rezultata particija.
5. Vraća globalno sortirane žive parove ključ–vrednost, najviše do traženog limita.

Projekat koristi particionisanje heširanjem (hash partitioning), pa je relevantna svaka od 16 logičkih particija: susedni ključevi u sortiranom redosledu mogu biti preslikani u nepovezane particije. To je namerno manje efikasno od isključivanja nerelevantnih particija kod particionisanja po opsezima (range-partition pruning), ali zahteva da studenti implementiraju stvarno grananje zahteva (fan-out) i ograničeni k-way merge bez uvođenja preraspodele podataka tokom rada.

Operacija ne vraća delimičan uspeh. Ako bilo koja potrebna particija ne može dati važeći odgovor pre roka operacije, ceo distribuirani scan završava se jasnom greškom. Paginacija i tokeni za nastavak van su obaveznog obima; obavezna operacija ograničena je jednim parametrom `limit`.

## 6. Spolja vidljive garancije

### 6.1 Atomskost nad jednim ključem

Mutacija jednog ključa je atomska (atomic). Klijenti nikada ne smeju videti delimično upisanu vrednost. `PUT` i `DELETE` utiču na tačno jedan ključ. Ne postoje atomske operacije nad više ključeva.

### 6.2 Konzistentnost po ključu

Uspešno završene operacije `PUT`, `GET` i `DELETE` nad pojedinačnim ključem moraju imati linearizabilno ponašanje (linearizability):

- svaka završena operacija deluje kao da se dogodila u jednoj tački između svog zahteva i odgovora;
- posle uspešnog `PUT`, kasniji uspešan `GET` vraća tu vrednost, osim ako ju je kasnija mutacija zamenila ili obrisala;
- posle uspešnog `DELETE`, kasniji uspešan `GET` prijavljuje da ključ ne postoji, osim ako ga je kasniji `PUT` ponovo stvorio;
- stara primarna replika ne sme uspešno završavati operacije nakon uspostavljanja novije epohe primarne replike.

Ne garantuju se totalni poredak, transakcija ni atomski snimak stanja (snapshot) preko različitih ključeva ili particija.

### 6.3 Trajnost

Uspešan odgovor na mutaciju znači da je mutacija trajna u okviru podržanog modela otkaza.

U lokalnom mehanizmu uspešna mutacija mora preživeti neposredan pad procesa i ponovno pokretanje uz isti trajni volumen. U klasterskom režimu kontrolne tačke 2 uspešna mutacija ima trajnu COMMIT odluku i trajno je primenjena kroz lokalni mehanizam na zahtevanom kvorumu podataka, pod fiksnom aktivnom dodelom nadležnosti. U završenom sistemu kontrolne tačke 3 uspeh dodatno zahteva svežu authority barrier proveru koja dokazuje da učesnički kvorum i dalje ispunjava uslove u aktivnoj epohi. Trajnost podataka i aktuelna nadležnost odvojene su činjenice; konačan tok do uspeha mora utvrditi obe.

Poziv upisa u fajl na nivou programskog jezika, pražnjenje aplikacionog bafera ili slanje replikacione poruke sami po sebi nisu dovoljan dokaz trajnosti. Implementacija mora izričito preći odgovarajuću granicu trajnog skladištenja.

Ako klijent dobije timeout, reset veze ili uopšte ne dobije odgovor, ishod je **nepoznat**. Operacija je možda izvršena iako odgovor o uspehu nije isporučen. Testovi i logika oporavka moraju dozvoliti ovu neizvesnost; ne smeju prećutno pretpostaviti da je svaka operacija bez odgovora neuspešna.

Kontrolisano izazvana I/O greška ili greška sinhronizacije nikada ne sme biti pretvorena u uspešan odgovor na mutaciju.

### 6.4 Dostupnost i gubitak kvoruma

Sistem daje prednost očuvanju ispravnosti (safety) u odnosu na dostupnost (availability).

Kada i grupa metapodataka i relevantan skup replika podataka koje ispunjavaju uslove imaju zahtevani kvorum, sistem bi trebalo da nastavi napredovanje uprkos jednom nedostupnom čvoru, nakon koraka oporavka i utvrđivanja nadležnosti zahtevanih kontrolnom tačkom. Kada ne postoji neophodan kvorum ili proverena nadležnost, sistem sme da odbije operacije ili ih završi istekom roka, ali ne sme da potvrdi sukobljene upise ili vrati rezultat kao jako konzistentan kada to ne može bezbedno da utvrdi.

Ovaj projekat ne zahteva da baza ostane dostupna tokom svake moguće podele mreže (network partition).

### 6.5 Semantika scan operacije

Svaki lokalni podscan particije mora predstavljati važeći pogled na tu particiju u nekom trenutku tokom podzahteva. Jednostavna implementacija može držati odgovarajuće zaključavanje za čitanje particije dok gradi lokalni rezultat. U završenom sistemu ulazni čvor za jedan pokušaj beleži jednu potpunu potvrđenu reviziju mape metapodataka, a rezultat svake particije mora dokazati očekivanu particiju i aktivnu epohu prema pravilima kontrolne tačke za nadležnost pri čitanju. Pokušaj sa zastarelim ili pomešanim nadležnostima ponavlja se u celini u okviru prvobitnog roka ili u celini završava neuspehom.

Objedinjeni distribuirani rezultat **nije** atomski snimak celog klastera. Različite particije mogu biti posmatrane u različitim trenucima. Kada se mutacije izvršavaju konkurentno sa distribuiranim scan-om, vraćeni skup zato ne mora odgovarati jednom globalnom trenutku. Ipak, rezultat mora:

- sadržati samo ključeve iz intervala `[startKey, endKey)`;
- biti globalno sortiran prema standardizovanom redosledu ključeva;
- biti bez dupliranih ključeva;
- izostaviti ključeve čija je najnovija vidljiva verzija unutar particije tombstone;
- sadržati najviše `limit` stavki;
- završiti neuspehom u celini ako je rezultat bilo koje potrebne particije nedostupan ili nevažeći.

## 7. Model otkaza

Ispravnost se ocenjuje u prisustvu otkaza. Projekat mora navesti koje otkaze obrađuje, umesto da samo opšto tvrdi da je „otporan na otkaze“.

### 7.1 Obavezne klase otkaza — pregled pokrivenosti

Ovaj odeljak je mapa pokrivenosti, a ne iscrpan katalog pojedinačnih testova. Svaka stavka u nastavku predstavlja grupu koja se može razraditi u mnogo konkretnih scenarija. Konkretan scenario otkaza određuje se kroz više dimenzija:

| Dimenzija | Primeri |
|---|---|
| Operacija | `PUT`, `DELETE`, `GET`, lokalni `SCAN`, distribuirani `SCAN`, flush, compaction, catch-up, ažuriranje metapodataka |
| Tačka otkaza | Pre upisa, tokom delimičnog upisa, posle upisa ali pre sinhronizacije, posle sinhronizacije, posle postizanja kvoruma ali pre odgovora |
| Pogođena komponenta | Ulazni čvor, trenutna primarna replika, pomoćna replika, Raft lider metapodataka, Raft pratilac metapodataka |
| Početno trajno stanje | Prazna baza, aktivni WAL, nepromenljiva MemTable tabela, više SSTable tabela, tombstone, zastarela replika |
| Stanje mreže | Normalan rad, zakasneo odgovor, prekinuta veza, asimetrična podela, obnovljena povezanost posle podele uz zakasnele poruke |
| Postupak oporavka | Neposredno ponovno pokretanje, pokretanje sa zastarelim diskom, zamena praznim čvorom, ponavljanje zahteva, dodela primarne uloge, ponovljeni pad tokom oporavka |
| Očekivani kriterijum ishoda | Mora da oporavi, mora da odbije, sme da bude nedostupno, ishod operacije sme da bude neizvestan, mora izričito da prijavi neuspeh |

Detaljni scenariji nalaze se uz mehanizme koje ocenjuju:

- Odeljci 21–26 ovog fajla definišu zajedničku infrastrukturu izvršavanja: komande testova, izveštaje, početne vrednosti generatora (seed), rokove, kontrolu failpoint-a i mrežnih pravila i životni ciklus Docker okruženja.
- [Checkpoint 1](Checkpoint%201.md) definiše WAL, MemTable, SSTable, manifest, flush, compaction, matricu otkaza lokalnog oporavka i specifikacije sva 33 testa kontrolne tačke 1.
- [Checkpoint 2](Checkpoint%202.md) definiše usmeravanje, particionisanje, replikaciju u normalnom radu, scatter–gather scenarije i specifikacije svih 30 testova kontrolne tačke 2.
- [Checkpoint 3](Checkpoint%203.md) definiše scenarije kvoruma, podela mreže, dodele primarne uloge, fencing-a, catch-up-a i ponovljenog oporavka, kao i specifikacije svih 30 testova kontrolne tačke 3.

Ne postoji zaseban paket specifikacije testova namenjen studentima. Svaka kontrolna tačka sadrži sopstveni katalog scenarija, tačne postupke, dozvoljene i zabranjene ishode, varijacije koje nastavno osoblje može da uvede i pitanja za odbranu, tako da implementacija i dokaz njene ispravnosti ne mogu da se raziđu u različitim dokumentima.

Na nivou pokrivenosti, završni projekat mora da obradi ili bezbedno odbije operacije iz svih sledećih grupa:

1. Proces se prekida bez izvršavanja procedura za gašenje (`kill -9`).
2. Pad se događa na granici dodavanja u WAL, sinhronizacije, rotacije ili ponovnog izvođenja zapisa.
3. Pad se događa između trajnog dodavanja u WAL, izmene MemTable tabele i odgovora klijentu.
4. Pad ili delimičan upis događa se tokom stvaranja SSTable tabele, stvaranja indeksa, sinhronizacije fajla, objavljivanja ili ažuriranja manifesta.
5. Pad se događa tokom compaction postupka, pre ili posle objavljivanja izlaza i pre ili posle uklanjanja ulaznih fajlova.
6. Operacija upisa, sinhronizacije, preimenovanja fajla ili rada sa manifestom vraća kontrolisano izazvanu I/O grešku.
7. Proces se ponovo pokreće uz prethodne važeće fajlove i nepotpune WAL, privremene ili neobjavljene fajlove.
8. Replika podataka postaje privremeno nedostupna i kasnije se vraća sa zastarelim stanjem.
9. Replika gubi lokalno stanje i mora da se ponovo uključi na osnovu važeće kopije pre nego što postane aktivna.
10. Replikacioni zahtevi ili odgovori kasne, gube se, ponavljaju, dupliraju ili stižu pošto je pogled pošiljaoca već zastareo.
11. Primarna replika podataka otkazuje pre replikacije, posle replikacije na jednu repliku, posle postizanja kvoruma ili posle COMMIT odluke ali pre nego što klijent primi odgovor.
12. Raft lider metapodataka otkazuje pre ili posle predloga, potvrđivanja, primene ili odgovora, a zatim se bira novi lider metapodataka.
13. Podskup čvorova odvojen je simetričnom ili asimetričnom simuliranom podelom mreže.
14. Nekadašnja primarna replika vraća se nakon uspostavljanja nove primarne epohe i pokušava da obrađuje zahteve, replicira ili završi stare operacije.
15. Ruter postupa po zastarelim metapodacima dok se menja dodela particije ili primarna epoha.
16. Distribuirani scan nailazi na nedostupnu particiju, promenu primarne replike, zakasneo podrezultat ili nevažeći/dupliran odgovor particije.
17. Čvor ponovo pada tokom ponovnog izvođenja zapisa, popravke ili catch-up postupka, a kasnije se pokreće iz delimično završenog pokušaja oporavka.
18. Klijent ponavlja zahtev posle timeout-a sa neizvesnim ishodom dok drugi klijenti izdaju konkurentne operacije nad istim ključem.

Testovi će koristiti determinističke failpoint-e za precizno određivanje trenutka pada. Dodatni testovi preko spoljašnjeg interfejsa (black-box tests) mogu spolja zaustavljati ili izolovati kontejnere. Testovi zasnovani na svojstvima (property-based tests) i mašinama stanja mogu istraživati kombinacije izvan izričito navedenih primera, ali se na predmetu neće tvrditi da se testira ceo Dekartov proizvod svih dimenzija.

### 7.2 Očekivano napredovanje sistema

Obavezni testovi napredovanja (liveness) po pravilu će istovremeno učiniti nedostupnim najviše jedan skladišni čvor i sačuvaće i kvorum metapodataka i kvorum podataka. Pod tim uslovima klaster mora da se oporavi i nastavi koristan rad.

Kada se kvorum izgubi, svojstva očuvanja ispravnosti moraju i dalje važiti iako napredovanje nije obavezno. Kada se povezanost i potrebni procesi vrate, sistem mora biti sposoban da se usaglasi do važećeg stanja.

### 7.3 Pretpostavke o mreži i časovnicima

- Poruke mogu kasniti ili se izgubiti zato što veza ne može da se uspostavi ili odgovor ne stigne pre isteka roka.
- Zahtevi na aplikacionom nivou mogu biti ponovljeni; zato primaoci moraju podnositi duplikate tamo gde protokol dozvoljava ponavljanje.
- Čvorovi se ne smeju oslanjati na sinhronizovane zidne časovnike da bi uredili upise ili odredili koja je vrednost novija.
- Timeout predstavlja sumnju na otkaz, a ne dokaz da je udaljeni čvor stao.
- Ne pretpostavlja se zlonamerno menjanje sadržaja poruka tokom prenosa.

### 7.4 Otkazi van obaveznog obima

Sledeće nije obavezno:

- vizantijski (Byzantine) ili zlonamerni čvorovi;
- zaštita od zlonamernih klijenata;
- proizvoljan istovremeni gubitak svih replika ili trajan gubitak kvoruma;
- oporavak od proizvoljnog neotkrivenog propadanja bitova na disku (bit rot);
- ispravnost nakon što operativni sistem netačno prijavi da je trajna sinhronizacija završena;
- geografska replikacija ili posebna obrada otkaza WAN mreže;
- postupci oporavka od katastrofe, pravljenja rezervnih kopija ili vraćanja podataka na produkcionom nivou.

Kontrolni zbirovi treba da otkriju oštećene ili nepotpune zapise tamo gde se to zahteva. Sistem koji ne može bezbedno da se oporavi treba izričito da prijavi neuspeh, umesto da prećutno izmišlja ili odbacuje stanje čiji je uspeh već potvrđen.

## 8. Granice arhitekture

### 8.1 Šta studenti obavezno implementiraju

Studenti su odgovorni za implementaciju:

- uokvirivanja WAL zapisa, kontrolnih zbirova, dodavanja na kraj, sinhronizacije i oporavka;
- životnog ciklusa MemTable tabela;
- SSTable formata, stvaranja, pretrage i iteracije;
- retkog indeksiranja i logike Bloom filtera;
- obrade tombstone oznaka;
- flush i compaction postupaka, uključujući objavljivanje koje ostaje ispravno pri padu procesa;
- logičkog particionisanja ključeva i usmeravanja zahteva;
- replikacije podataka između skladišnih čvorova;
- praćenja napretka replika i catch-up postupka;
- epoha primarne replike i zaštite od zastarele primarne replike;
- integracije sloja podataka sa metapodacima za koje se koristi Raft;
- determinističkih failpoint-a i obaveznih skupova testova;
- pakovanja za Docker i ponovljivog pokretanja.

### 8.2 Dozvoljene biblioteke

Studenti smeju da koriste standardne ili uobičajene infrastrukturne biblioteke za:

- HTTP ili RPC prenos;
- serijalizaciju;
- kontrolne zbirove i osnovne hash funkcije;
- beleženje događaja i metrike;
- parsiranje komandne linije i konfiguracije;
- okvire za jedinične testove;
- integraciju sa Docker-om;
- Raft implementaciju koja se koristi samo za upravljački sloj metapodataka.

Smeju koristiti i standardne kolekcije u memoriji, kao što je uređena mapa, kao internu strukturu podataka MemTable tabele.

### 8.3 Zabranjene zamene

Studenti ne smeju da koriste biblioteku ili spoljašnju uslugu koja već obezbeđuje centralni mehanizam koji se ocenjuje, uključujući:

- ugrađenu ili spoljašnju bazu kao mehanizam za skladištenje;
- postojeću implementaciju LSM stabla;
- trajnu bazu ključ–vrednost skrivenu ispod obaveznog API-ja;
- distribuiranu bazu, replicirani dnevnik ili posrednik poruka (message broker) kao zamenu za replikaciju podataka koju studenti treba sami da implementiraju;
- okvir koji obezbeđuje automatsko particionisanje (sharding), failover ili catch-up replika;
- Raft dnevnik metapodataka kao mesto čuvanja svih korisničkih podataka.

Checkpoint dokumenti mogu navesti dodatne dozvoljene pomoćne biblioteke, ali nijedna zavisnost ne sme zameniti mehanizam koji se ocenjuje. Kada postoji nedoumica, timovi moraju tražiti odobrenje pre nego što usvoje zavisnost, umesto da tek na odbrani saznaju da su centralnu implementaciju prepustili biblioteci.

## 9. Šta izričito nije cilj

Obavezni projekat ne obuhvata:

- SQL parsiranje, relacionu algebru, join operacije ili optimizator upita;
- šeme ili relaciona ograničenja;
- transakcije nad više ključeva ili distribuirane transakcije;
- sekundarne indekse;
- atomsku scan ili snapshot semantiku na nivou celog klastera;
- dinamičko članstvo u klasteru i automatsku preraspodelu podataka tokom rada;
- autentikaciju, autorizaciju, TLS ili bezbednost u neprijateljskom mrežnom okruženju;
- kompresiju, šifrovanje, rezervne kopije ili inkrementalne snimke stanja;
- postavljanje na Kubernetes;
- propusnost, latenciju ili efikasnost skladištenja na produkcionom nivou.

Ispravnost je važnija od rezultata merenja performansi (benchmark). Ipak, implementacija mora zaista koristiti MemTable tabele ograničene veličine, indeksirane nepromenljive fajlove i compaction. Implementacija koja učitava celu bazu u memoriju ili linearno pretražuje svaku SSTable tabelu za svaki `GET` ne ispunjava projekat samo zato što prolazi mali funkcionalni primer.

## 10. Globalne invarijante projekta

Sledeće invarijante čine konceptualnu osnovu celog projekta. Koriste prefiks `G` za **globalno**, kako se ne bi mešale sa lokalnim checkpoint invarijantama `I1–I9` u dokumentu 03. Checkpoint dokumenti razrađuju ove šire obaveze u invarijante i testove konkretnih mehanizama.

| ID | Invarijanta |
|---|---|
| G1 | Čvor ne prijavljuje mutaciju kao trajnu pre nego što se završi WAL force koji zahteva trenutni režim i, u klasterskom režimu, trajno beleženje COMMIT odluke i primena kroz lokalni mehanizam na zahtevanom kvorumu podataka. |
| G2 | Mutacija prijavljena kao uspešna može se oporaviti posle svakog niza otkaza obuhvaćenog obaveznim modelom otkaza. |
| G3 | Nepotpun zapis ili zapis sa nevažećim kontrolnim zbirom nikada se ne primenjuje kao važeća mutacija. |
| G4 | Čitanja razrešavaju sve verzije u memoriji i na disku tako da pobedi najnovija važeća logička verzija; ako je najnovija verzija tombstone, rezultat je „nije pronađeno“. |
| G5 | Flush ili compaction objavljuje se atomski: posle pada oporavak koristi ili prethodni važeći skup fajlova ili novi važeći skup fajlova, nikada slučajnu mešavinu. |
| G6 | Svaki ključ deterministički se preslikava u tačno jednu logičku particiju. |
| G7 | Svaka prihvaćena replicirana mutacija nosi epohu i identitet za određivanje redosleda dovoljne da se odbiju poruke zastarele primarne replike i duplirana ponovna izvođenja. |
| G8 | Primarna replika ne može uspešno potvrditi upis bez zahtevanog trajnog kvoruma podataka; u završnoj kontrolnoj tački mora završiti i svežu authority barrier proveru zahtevanu za aktivnu epohu. |
| G9 | Raspored replika i dodela primarne uloge korišćeni za uspešne operacije potiču iz potvrđenih metapodataka, a ne iz nepotvrđene lokalne pretpostavke. |
| G10 | Zastarela replika ili replika koja se oporavlja ne sme obrađivati zahteve u merodavnoj ulozi niti dobiti primarnu ulogu pre usaglašavanja. |
| G11 | Gubitak kvoruma dovodi do gubitka dostupnosti, a ne do prećutnog slabljenja obećane garancije konzistentnosti. |
| G12 | Svaki obavezni test otkaza ponovljiv je iz poznatog početnog stanja i beleži korišćeni seed i failpoint. |
| G13 | Uspešan distribuirani scan uključuje važeće odgovore svih potrebnih particija i daje jedan ograničen, globalno sortiran objedinjeni rezultat bez duplikata; u suprotnom završava neuspehom u celini. |
| G14 | Sumnja, timeout, lokalna kandidatura ili prelaz metapodataka na čekanju sami po sebi ne daju primarnoj replici nadležnost za javne zahteve. |
| G15 | Viša epoha postaje aktivna tek posle usaglašavanja na kvorumu koji je trajno zabeležio fence i dokaza spremnosti podataka iz kontrolne tačke 3; svaki stari kvorum ima presek sa tim fencing kvorumom. |
| G16 | Replika koja se oporavlja, zastarela replika ili prazna replika ne može se računati u kvorum za čitanje, upis, fencing ili dodelu primarne uloge dok catch-up i priprema za spremnost nisu trajno završeni. |
| G17 | Konsenzus upravljačkog sloja i trajnost sloja podataka ostaju odvojeni: potvrđeni metapodaci ne mogu zameniti replike korisničkih podataka, a kopije na replikama ne mogu same stvoriti nadležnost. |

## 11. Upotreba generativne AI

Alati generativne veštačke inteligencije (AI) su dozvoljeni. Projekat ocenjuje inženjersko razumevanje i odgovornost, a ne sposobnost dokazivanja ko je otkucao svaki red.

Studenti ostaju odgovorni za svaki predati red koda, svaku projektnu odluku i svaki prijavljeni rezultat testa. „AI je to generisao“ nije objašnjenje ponašanja niti odbrana neispravne implementacije.

Na kontrolnoj tački asistent može od bilo kog člana tima tražiti da:

- prati zahtev kroz predatu implementaciju;
- odredi tačnu granicu trajnosti ili konzistentnosti;
- predvidi rezultat pomeranja failpoint-a;
- objasni zašto test potvrđuje određenu invarijantu;
- odredi šta isti test **ne** potvrđuje;
- izmeni ili dijagnostikuje mali deo implementacije;
- objasni naizgled suvišnu sinhronizaciju, epohu, kontrolni zbir ili operaciju nad fajlom.

Prolazak automatizovanih testova jeste neophodan, ali nije dovoljan za prolazak kontrolne tačke bez pokazivanja zahtevanog razumevanja.

Obavezni `AI_USAGE.md` je kratak inženjerski zapis. Navodi značajnu pomoć alata, način pregleda generisanog rada i poznate slabosti. Podržava osvrt na rad i odbranu, umesto kažnjavanja upotrebe alata; obim korišćenja AI alata sam po sebi nije kriterijum ocenjivanja.

## 12. Kada je projekat završen

Tim je završio semestralni projekat kada može da pokaže da:

1. Isti repozitorijum može iz čistog okruženja da izgradi i pokrene propisani Docker klaster.
2. Lokalni LSM mehanizam trajno čuva, pronalazi, briše, spaja i preuređuje podatke postupkom compaction i oporavlja ih bez korišćenja postojećeg mehanizma baze.
3. Ključevi se deterministički particionišu i čuvaju na konfigurisanim skupovima replika.
4. Distribuirani scan za svaki pokušaj beleži jednu potpunu mapu nadležnosti, koristi scatter–gather preko svih 16 particija i vraća ograničen globalno sortiran rezultat, bez prećutnog izostavljanja particija ili mešanja zastarelih particionih rezultata.
5. Upravljački sloj postiže konsenzus o metapodacima pomoću Raft-a.
6. Uspešne mutacije ispunjavaju deklarisane garancije trajnosti, kvoruma, nadležnosti i linearizabilnosti po ključu.
7. Sistem bezbedno obrađuje obavezne scenarije pada procesa, ponovnog pokretanja, zastarele replike, failover-a i podele mreže.
8. Obavezni studentski testovi i testovi nastavnika izvršavaju se kroz standardizovani interfejs projekta.
9. Članovi tima mogu da objasne relevantne invarijante i implementaciju koja ih čuva.

## 13. Fiksirane projektne odluke

Ove odluke sada su deo specifikacije projekta. Kontrolna tačka može detaljnije objasniti njihovu implementaciju, ali ne sme da ih prećutno zameni.

| Odluka | Fiksirani izbor | Obrazloženje |
|---|---|---|
| Podržani jezici | Java je zvanično podržana osnova; Go je dozvoljen timu koji ga svesno izabere. | Pojmovi baza podataka ostaju glavni cilj učenja, umesto obaveznog usvajanja novog jezika. |
| Osnovni distribuirani API | `PUT`, `GET`, `DELETE` i ograničeni `SCAN`. | Obuhvata operacije nad jednim ključem i jedan izričit put distribuiranog upita. |
| Scan | Obavezni su lokalni scan particije i distribuirani scatter–gather; ceo zahtev mora biti neuspešan ako je potrebna particija nedostupna. Nema globalnog snapshot-a ni paginacije. | Vežbaju se uređeno skladištenje, fan-out, k-way merge i razmišljanje o delimičnim otkazima bez koordinacije snimka stanja preko particija. |
| Konzistentnost | Linearizabilne uspešne operacije po ključu; bez garancija preko više ključeva. | Precizno i proverljivo određuje failover i ponašanje zastarele primarne replike. |
| Dostupnost | Nastaviti rad uz kvorum metapodataka i kvorum podataka; inače očuvati ispravnost i odbijati zahteve ili završavati istekom roka. | Jasno prikazuje kompromis iz CAP teoreme. |
| Particionisanje | 16 SHA-256 hash particija i statičko članstvo u klasteru tokom jednog izvršavanja. | Uvodi particionisanje bez preraspodele podataka tokom rada. |
| Replikacija podataka | Protokol primarne i pomoćnih replika koji studenti sami implementiraju. | Otkazi replikacije jedan su od centralnih ciljeva učenja. |
| Upotreba Raft-a | Biblioteka je dozvoljena samo za replicirane metapodatke klastera. | Studenti se susreću sa konsenzusom bez trošenja semestra na implementaciju samog Raft-a. |
| Razdvajanje slojeva | Tri namenska čvora metapodataka odvojena su od pet skladišnih čvorova. | Nadležnost metapodataka i trajnost korisničkih podataka mogu nezavisno otkazivati i biti testirane. |
| Raspored podataka | Pet skladišnih čvorova, faktor replikacije tri, kvorum upisa dva. | Omogućava napredovanje posle otkaza jedne replike uz jasno određen kvorum podataka. |
| Obavezni otkaz za proveru napredovanja | Jedan nedostupan skladišni čvor u datom trenutku, uz očuvane neophodne kvorume. | Postavlja zahtevan, ali dostižan semestralni cilj. |
| Pravila o AI | AI je dozvoljen; razumevanje, testovi i odbrana ostaju obavezni. | Ocenjuje se ovladavanje sistemom umesto neproverljivih tvrdnji o autorstvu. |
| Performanse | Nema takmičarske ocene za benchmark, ali asimptotski odgovarajući LSM mehanizmi su obavezni. | Sprečava da podešavanje performansi potisne ispravnost, a istovremeno isključuje trivijalne zamene. |

# Deo II — Zajedničko okruženje i pravila komunikacije

Ostatak ovog fajla fiksira zajednički okvir svake implementacije. Ovo je referentni materijal: studenti ne moraju da zapamte svako JSON polje pre nego što razumeju bazu. Pri implementaciji i testiranju moraju koristiti upravo ove nazive i strukture.

## 14. Podržane implementacione tehnologije

### 14.1 Zvanična Java osnova

Podržani početni projekat i nastavni primeri koriste:

- Java 21;
- Maven Wrapper sačuvan u repozitorijumu;
- Apache Ratis 3.2.2 za Raft grupu metapodataka;
- jednostavan HTTP/JSON skup biblioteka izabran u početnom projektu.

Verzija zavisnosti je fiksirana. Izuzetak za Raft dozvoljava biblioteci da replicira metapodatke; ne dozvoljava da bibliotečka baza čuva korisničke vrednosti.

### 14.2 Dozvoljena Go alternativa

Tim može izabrati Go pre predaje kontrolne tačke 1. Za predmet su fiksirani:

- Go 1.26.5;
- fajlovi `go.mod` i `go.sum` sačuvani u repozitorijumu;
- HashiCorp Raft v1.7.3 za Raft grupu metapodataka.

Samo za početni Java projekat garantuje se objašnjavanje red po red na vežbama. Izbor Go-a ne menja ni obavezno ponašanje ni ocenjivanje.

### 14.3 Granica nezavisna od programskog jezika

Svi spoljašnji interfejsi koji se ocenjuju nezavisni su od jezika: nazivi Docker servisa, HTTP/JSON API-ji, failpoint-i, mrežna pravila, `dbctl` komande i JSON izveštaji. Java serijalizacija, Go `gob` i drugi mrežni formati specifični za jezik nisu dozvoljeni na interfejsima koji se ocenjuju.

Verzije zavisnosti moraju biti fiksirane wrapper-om, lock fajlom ili izričitom verzijom. Već izgrađen klaster ne sme da preuzima zavisnosti pri pokretanju. Podržani zahtevi za računar domaćina su Git, POSIX-kompatibilna komandna ljuska, Docker Engine i Docker Compose; prevođenje izvornog koda može se obaviti unutar Docker-a.

## 15. Interfejsi i Docker topologija

### Objašnjenje za učenje

Projekat ima različite ulaze za različite poslove. Javni klijenti ne treba da aktiviraju otkaze, a testni endpoint ne treba da postane skriveni drugi put do podataka. Razdvajanje tih ulaza olakšava razumevanje i dizajna i odbrane.

| Interfejs | Port ili komanda | Koristi se za | Ne sme se koristiti za |
|---|---|---|---|
| Javni klijentski API | `8080` | `PUT`, `GET`, `DELETE` i `SCAN` | Uvid u interno stanje ili kontrolu otkaza |
| Peer/data API | `8081` | Usmeravanje, replikaciju, catch-up, zahteve unutar particije i HTTP servis metapodataka | Prečice za javne klijente ili privatni Raft saobraćaj |
| Admin/test API | `8082` | Proveru rada i spremnosti, status, failpoint-e, mrežna pravila i kontrole specifične za checkpoint | Uobičajeni saobraćaj korisničkih podataka |
| Raft transport | `8083` | Privatnu komunikaciju biblioteke između Raft čvorova metapodataka | Replikaciju podataka koju studenti implementiraju |
| Komanda repozitorijuma | `./dbctl ...` | Izgradnju, životni ciklus, testove, pregled i ponovljivo ocenjivanje | Lažiranje ponašanja servisa za poznati test |

### 15.1 Obavezni servisi

```mermaid
flowchart TB
    C["Klijent ili izvršavač testova"] --> S["Bilo koji spreman ulazni skladišni čvor"]
    S --> D["Primarna replika particije i replike podataka"]
    S --> M["Servis potvrđenih metapodataka"]
    subgraph R["Raft grupa od tri čvora"]
        M1["meta-1"]
        M2["meta-2"]
        M3["meta-3"]
    end
    M --> R
```

| Uloga servisa | Broj | Stalni Compose nazivi | Odgovornost |
|---|---:|---|---|
| Raft čvor metapodataka | 3 | `meta-1`, `meta-2`, `meta-3` | Raft dnevnik i mašina stanja metapodataka klastera |
| Skladišni čvor | 5 | `storage-1` … `storage-5` | Usmeravanje, lokalni mehanizmi particija, replikacija podataka i lokalni oporavak |
| Izvršavač studentskih testova | 1 po potrebi | `student-tests` | Klijenti, modeli, pripremljena testna stanja (fixtures), alati za pregled i provere (assertions) koje tim izrađuje |
| Samostalno skladište | 1 po potrebi | `standalone` | Kontrolna tačka 1 bez distribucije ili Raft-a |

Uobičajeni klaster zato ima osam dugotrajno pokrenutih kontejnera. `student-tests` pokreće se samo na zahtev. `standalone` i pun klaster predstavljaju odvojene Compose profile i uobičajeno se ne pokreću zajedno.

Tri Raft čvora metapodataka čine upravljački sloj: odgovaraju na pitanje „ko je nadležan?“ Pet skladišnih čvorova čine sloj podataka: odgovaraju na pitanje „koji korisnički zapisi su trajno sačuvani i dostupni za čitanje?“ Korisničke vrednosti nikada ne ulaze u Raft dnevnik metapodataka.

### 15.2 Stalan identitet i statičko članstvo

Identiteti svih osam distribuiranih čvorova fiksni su tokom jednog pokretanja testova. Ponovno stvaranje kontejnera čuva konfigurisani identitet i montirani volumen. Dodavanje i uklanjanje čvorova tokom rada i automatska preraspodela van su obima zadatka.

Skladišni čvor koji se vraća sa praznim ili zastarelim volumenom zadržava konfigurisani ID čvora, ali ne dobija odmah merodavnu ulogu. Kontrolna tačka 3 određuje kako nadoknađuje stanje i stiče spremnost. Redosled pokretanja ne sme se koristiti kao pravilo za dodelu nadležnosti.

## 16. Logičke particije, raspored i režimi izvršavanja

### 16.1 Fiksni parametri klastera

- 16 logičkih particija, numerisanih `0..15`;
- 5 skladišnih čvorova;
- faktor replikacije `3`;
- kvorum upisa `2` za mutacije korisničkih podataka;
- jedna aktivna primarna replika po particiji;
- početna epoha particije `1`;
- kvorum metapodataka `2` od 3 Raft čvora.

Kvorum metapodataka odlučuje o nadležnosti. Kvorum podataka štiti korisničke podatke. Jedan ne može zameniti drugi.

### 16.2 Tačna funkcija preslikavanja ključa u particiju

Svaka implementacija izvršava iste korake:

1. Proverava ključ prema odeljku 18.1.
2. Kodira ga kao ASCII bajtove.
3. Izračunava SHA-256 tih bajtova.
4. Čita prva četiri bajta sažetka kao jedan **neoznačen 32-bitni ceo broj u big-endian redosledu** `h`.
5. Izračunava `partitionId = h mod 16`.

Hash funkcije za stringove specifične za jezik su zabranjene, jer bi se inače Java, Go i izvršavač testova razilazili.

Razrađeni testni vektor: SHA-256 ASCII niza `alpha` počinje sa `8e d3 f6 ad`. Ta četiri bajta predstavljaju neoznačeni decimalni broj `2396255917`; `2396255917 mod 16 = 13`. Zato `alpha` pripada particiji `13`.

### 16.3 Deterministički početni raspored

Neka niz skladišnih čvorova, indeksiran od nule, bude:

`[storage-1, storage-2, storage-3, storage-4, storage-5]`.

Za particiju `p`:

- primarna replika = `storage[(p + 0) mod 5]`;
- pomoćna replika 1 = `storage[(p + 1) mod 5]`;
- pomoćna replika 2 = `storage[(p + 2) mod 5]`.

Tako particija `13` početno koristi primarnu repliku `storage-4` i pomoćne replike `storage-5` i `storage-1`. Cela početna mapa potvrđuje se kroz mašinu stanja metapodataka tačno jednom; skladišni čvorovi ne smeju nezavisno da je izmišljaju.

Svaka potvrđena stavka particije sadrži najmanje `partitionId`, uređeni niz `replicaIds`, `primaryId`, monotono rastuću `epoch`, stanje spremnosti/oporavka zahtevano kontrolnom tačkom i reviziju metapodataka na nivou celog klastera. Epoha particije je aplikacioni fencing token, a ne Raft term niti vremenska oznaka.

### 16.4 Standalone režim

Kontrolna tačka 1 pokreće jedan servis `standalone` sa jednim trajnim volumenom, bez Raft grupe metapodataka i bez replikacije podataka. Mora koristiti isti kod lokalnog mehanizma koji će kasnije biti ugrađen u svaku repliku particije.

Samo radi kompatibilnosti zajedničkog API-ja, standalone zahtevi prijavljuju veštačke vrednosti `partitionId=0` i `epoch=0`. Standalone scan prijavljuje tu jednu veštačku particiju. Ove vrednosti ne znače da je kontrolna tačka 1 implementirala particionisanje ili izabrala primarnu repliku.

### 16.5 Klasterski režim

Kontrolne tačke 2 i 3 pokreću sva tri čvora metapodataka i pet skladišnih čvorova. Klijent može kontaktirati bilo koji spreman skladišni čvor. Taj ulazni čvor mora usmeriti ili proslediti zahtev; od klijenta se ne zahteva da pronađe primarnu repliku.

### 16.6 Testni režim

Failpoint-i, deterministička mrežna pravila i administrativne kontrole koje menjaju stanje omogućeni su samo uz `TEST_MODE=true`. Pri ocenjivanju testni režim je uključen. Ponašanje produkcionog koda nikada ne sme zavisiti od prepoznavanja poznatog ID-ja testnog scenarija.

## 17. Portovi i zajednička pravila zahteva

### 17.1 Interni portovi

| Port | Protokol | Uloga |
|---:|---|---|
| `8080` | HTTP/1.1 sa UTF-8 JSON-om | Javni API na standalone i skladišnim čvorovima |
| `8081` | HTTP/1.1 sa UTF-8 JSON-om | Peer/data RPC koji studenti implementiraju i HTTP servis metapodataka |
| `8082` | HTTP/1.1 sa UTF-8 JSON-om | Provera rada i spremnosti, status, kontrola pregleda, failpoint-i i mrežna pravila |
| `8083` | Specifičan za Raft biblioteku | Privatni Raft transport metapodataka |

Ocenjuju se samo interni nazivi servisa i portovi. Preslikavanje portova na računar domaćina tim prilagođava svojim potrebama. Kontejner poziva `http://standalone:8080`, čak i ako razvojni laptop preslikava taj servis na `localhost:18080`.

### 17.2 Identifikator zahteva

Svaki javni zahtev sadrži:

`X-Request-Id: <identifier>`

Identifikator sadrži 1–64 znaka iz skupa `[A-Za-z0-9._:-]`. Vraća se u odgovoru i prosleđuje kroz usmeravanje, replikaciju, dnevnike, tragove i failpoint filtere.

ID zahteva služi za povezivanje događaja, a ne kao obećanje izvršavanja tačno jednom (exactly-once). Replikacioni protokol definiše sopstveni identitet operacije; neizvesnost pri ponavljanju zahteva ne rešava se poređenjem samo `X-Request-Id`.

### 17.3 Relativni timeout

Klijent može poslati:

`X-Request-Timeout-Ms: <100..10000>`

Podrazumevana vrednost je `5000` milisekundi. Vrednost predstavlja relativno trajanje mereno monotonim časovnikom. Svako prosleđivanje i ponavljanje troši prvobitni vremenski budžet; ne sme ponovo da postavi rok. Istek roka može ostaviti klijentski ishod mutacije nepoznatim.

### 17.4 Pravila sadržaja

- JSON koristi UTF-8.
- Nepoznata polja mogu se ignorisati radi kompatibilnosti sa budućim proširenjima.
- Nedostajuća obavezna polja, nevažeći ključevi, nevažeći Base64 i vrednosti van opsega vraćaju `400` bez promene logičkog stanja ili stanja protokola.
- Odgovori ne smeju otkrivati tragove steka (stack traces) ili apsolutne putanje računara domaćina.
- Javni odgovori sadrže `Cache-Control: no-store`.
- TLS, autentikacija i kompresija van su obima unutar izolovane mreže predmeta.

## 18. Ključ, vrednost, uređivanje i javni API

### 18.1 Ključevi i vrednosti

| Stavka | Tačno zajedničko pravilo |
|---|---|
| Dužina ključa | 1–128 ASCII znakova |
| Skup znakova ključa | `[A-Za-z0-9._~-]` |
| Poređenje ključeva | Leksikografsko poređenje ASCII bajtova kao neoznačenih vrednosti, uz razlikovanje velikih i malih slova |
| Značenje vrednosti | Bajtovi čiji sadržaj baza ne tumači; prazan niz bajtova je važeći i razlikuje se od odsustva |
| Najveća vrednost | 262 144 dekodirana bajta (256 KiB) |
| JSON prikaz | Standardni Base64 sa dopunom; jedan bajt `A` je `"QQ=="`, a prazan niz bajtova je `""` |

Unicode normalizacija se ne izvršava. `null` nije drugi način zapisivanja prazne vrednosti.

`SCAN` koristi poluotvoreni interval `[startKey,endKey)`. Obe granice moraju biti važeće, `startKey` mora u poređenju biti strogo manji od `endKey`, a `limit` je obavezan i mora biti u opsegu `1..1000`. Paginacija je van obima.

### 18.2 Gde je API dostupan

Sve javne rute dostupne su na `standalone:8080` u kontrolnoj tački 1 i na svakom `storage-N:8080` u klasterskom režimu. Primeri u nastavku prikazuju klasterski kontekst. U standalone režimu koristite `partitionId=0` i `epoch=0` kad god je taj veštački kontekst poznat, uključujući `NOT_FOUND` za važeći ključ.

### 18.3 PUT

```http
PUT /v1/kv/{key}
Content-Type: application/json
X-Request-Id: put-001

{"value":"SGVsbG8="}
```

Uspešan HTTP `200` odgovor sadrži zajednička polja:

```json
{
  "status": "OK",
  "requestId": "put-001",
  "partitionId": 7,
  "epoch": 3
}
```

Uspeh je dozvoljen tek kada su ispunjeni uslovi trajnosti i nadležnosti odgovarajuće kontrolne tačke.

### 18.4 GET

```http
GET /v1/kv/{key}
X-Request-Id: get-001
```

```json
{
  "status": "OK",
  "requestId": "get-001",
  "key": "alpha",
  "value": "SGVsbG8=",
  "partitionId": 7,
  "epoch": 3
}
```

Ključ koji ne postoji ili je označen tombstone zapisom vraća HTTP `404` sa kodom `NOT_FOUND`. Prazna vrednost vraća HTTP `200` sa `"value":""`.

### 18.5 DELETE

```http
DELETE /v1/kv/{key}
X-Request-Id: delete-001
```

Uspešno brisanje koristi isti zajednički format uspešnog odgovora kao `PUT`. Brisanje nepostojećeg ključa je uspešno i ipak stvara dokaz o redosledu potreban da spreči ponovno pojavljivanje starije vrednosti.

### 18.6 SCAN

```http
GET /v1/scan?start=alpha&end=omega&limit=100
X-Request-Id: scan-001
```

```json
{
  "status": "OK",
  "requestId": "scan-001",
  "items": [
    {"key":"alpha","value":"QQ=="},
    {"key":"beta","value":"Qg=="}
  ],
  "count": 2,
  "observedPartitions": [
    {"partitionId":0,"epoch":1},
    {"partitionId":1,"epoch":1}
  ]
}
```

Standalone režim prijavljuje jednu opaženu veštačku particiju `(0,0)`. Klasterski režim prijavljuje tačno jednu proverenu stavku za svaku od 16 logičkih particija. Stavke su globalno sortirane, bez duplikata i bez ključeva obrisanih tombstone zapisima, a limit se primenjuje tek posle spajanja.

Uspešan odgovor je po principu sve ili ništa (all-or-nothing). Ako jedna potrebna particija nedostaje, nije važeća, zastarela je za zabeleženi pokušaj ili kasni preko prvobitnog roka, zahtev vraća grešku bez delimičnog niza `items`. Kontrolna tačka 3 određuje tačan postupak ponavljanja celog pokušaja i provere nadležnosti pri čitanju.

### 18.7 Omotač greške

Svaka greška, uključujući `NOT_FOUND`, koristi ovaj zajednički format:

```json
{
  "status": "ERROR",
  "code": "NO_QUORUM",
  "message": "A data quorum is not currently available.",
  "requestId": "put-001",
  "retryable": true,
  "partitionId": 7,
  "epoch": 3
}
```

`partitionId` i `epoch` izostavljaju se samo kada nisu poznati. Kontrolne tačke proširuju skup kodova, ali ne uvode drugi omotač.

| HTTP status | Zajednički kodovi |
|---:|---|
| `400` | `INVALID_REQUEST`, `VALUE_TOO_LARGE` |
| `404` | `NOT_FOUND` |
| `409` | `STALE_EPOCH`, `NOT_PRIMARY` kada bezbedno interno osvežavanje/ponavljanje ne može da se završi |
| `500` | `STORAGE_IO`, `INTERNAL_ERROR` |
| `503` | `NODE_NOT_READY`, `METADATA_UNAVAILABLE`, `NO_QUORUM`, `PARTITION_UNAVAILABLE`, `REPLICA_RECOVERING` |
| `504` | `DEADLINE_EXCEEDED` |

Ulazni čvor obično interno obrađuje `NOT_PRIMARY` i `STALE_EPOCH` osvežavanjem potvrđenih metapodataka i ponavljanjem u okviru prvobitnog roka. Nijedna grana obrade greške ne sme da izmisli uspeh.

## 19. Pravila interne komunikacije

Kontrolna tačka 1 nema RPC između čvorova. Kontrolne tačke 2 i 3 svoje precizno definisane poruke na portu `8081` smeštaju u ovaj zajednički omotač:

```json
{
  "protocolVersion": 1,
  "messageId": "storage-2-000042",
  "requestId": "put-001",
  "sourceNodeId": "storage-2",
  "targetNodeId": "storage-4",
  "partitionId": 7,
  "epoch": 3,
  "messageType": "REPLICATION_MESSAGE"
}
```

Svaki odgovor ponavlja `protocolVersion`, `messageId`, `partitionId` i `epoch` i vraća stabilan kod rezultata. Kontrolna tačka definiše identitet operacije, payload, digest, faze i dodatna polja. Zajednički omotač ostaje vidljiv mehanizmima beleženja i filterima mrežnih pravila.

Obavezan je samo `protocolVersion=1`. Nepodržana verzija vraća izričitu grešku i ne menja stanje.

Skladišni čvorovi koriste HTTP/JSON servis čvorova metapodataka na portu `8081`; čvorovi metapodataka koriste svoju Raft biblioteku na `8083`. Svako uspešno čitanje metapodataka navodi potvrđenu reviziju i epohu particije. Pratilac (follower) sme da prosledi mutaciju lideru ili jasno preusmeri zahtev na njega, ali ne sme da prikaže zastareli lokalni pogled kao linearizabilan. Timeout metapodataka ne dokazuje da predlog nije potvrđen.

## 20. Provera rada, status i strukturirani dnevnici

### Objašnjenje za učenje

„Proces ima socket koji prihvata veze“ i „čvor sme bezbedno da obavlja svoju ulogu“ različite su tvrdnje. Provera da li proces radi (liveness) odgovara na prvo pitanje; provera spremnosti (readiness) na drugo. Testovi periodično proveravaju vidljivo stanje uz rok, umesto da samo sačekaju i nadaju se.

### 20.1 Endpoint-i za proveru rada i spremnosti

`GET /health/live` na portu `8082` vraća `200` kada proces i administrativni server rade. Proces može biti živ dok se oporavlja ili čeka metapodatke.

`GET /health/ready` vraća `200` tek kada su završeni obavezni lokalni oporavak i preduslovi za ulogu. U suprotnom vraća `503` sa trenutnim stanjem životnog ciklusa.

Zajednička stanja životnog ciklusa su:

`STARTING`, `RECOVERING`, `JOINING`, `READY`, `DEGRADED`, `FAILED`, `STOPPING`.

Checkpoint dokumenti dodaju preciznija stanja particije, održavanja, oporavka i nadležnosti. Ta proširenja nisu druga imena za `READY`: replika može biti živa dok joj je zabranjeno da se računa u kvorum.

### 20.2 Zajednički status

`GET /admin/v1/status` na portu `8082` vraća snimak stanja nezavisan od programskog jezika. Skladišni čvor prijavljuje najmanje verziju protokola, identitet čvora, ulogu, životni ciklus, reviziju/lidera metapodataka kada su poznati, a za svaku particiju ulogu, epohu, spremnost i trajno zabeležen napredak zahtevan kontrolnom tačkom. Čvor metapodataka prijavljuje najmanje identitet, životni ciklus, Raft ulogu/term, indeks potvrđivanja (commit index), indeks poslednje primene (last applied index), lidera i reviziju metapodataka.

Status je dokaz za dijagnostiku, a ne alternativni protokol. Klijent ne sme iz jednog dijagnostičkog odgovora da zaključi ko je nadležan kada kontrolna tačka zahteva čitanje potvrđenog stanja, sertifikat ili barrier proveru.

`GET /admin/v1/metadata` vraća trenutni pogled čvora na metapodatke sa skupovima replika particija, primarnim replikama, epohama i revizijom i navodi da li potiče iz linearizabilnog čitanja sa lidera ili samo iz lokalno primenjenog pogleda.

Kontrolna tačka 1 dodaje tačan endpoint za status skladištenja i brojače. Kontrolne tačke 2 i 3 proširuju zajednički status dokazima o replikaciji, oporavku, fencing-u, catch-up-u i nadležnosti.

### 20.3 Dnevnici u formatu JSON Lines

Svaki servis ispisuje jedan JSON objekat po redu na standardni izlaz. Svaki događaj sadrži najmanje:

- dijagnostički `timestamp`, `level`, stabilan simbolički `event` i `nodeId`;
- `requestId` za klijentsku operaciju;
- `partitionId`, `epoch` i redni broj operacije kada su poznati;
- `peerId` i `messageId` za komunikaciju između čvorova kada su poznati;
- stabilan kod greške i sažetu poruku za neuspehe.

Vremenske oznake zidnog sata pomažu da se rekonstruiše izvršavanje, ali nikada ne odlučuju koja je vrednost novija. Pune vrednosti i Base64 payload ne treba podrazumevano upisivati u dnevnike.

# Deo III — Deterministički otkazi, automatizacija i dokazi

## 21. Deterministički failpoint-i

### Objašnjenje za učenje

Koristan test pada mora da zna koji trajni korak se dogodio pre nego što je proces prestao da radi. Fiksno čekanje to ne može dokazati. **Failpoint** je imenovano mesto za intervenciju (hook) u stvarnom produkcionom toku. Kontrolna tačka projekta određuje gde se taj hook nalazi, a time i šta test sme da zaključi.

Na primer, `wal.after-sync.before-memtable` sme se aktivirati samo nakon što se uobičajeni WAL force uspešno završio i pre uobičajene izmene MemTable tabele. Hook ne sme da se ponaša kao da je force izvršen ako nije.

### 21.1 Zajednički kontrolni API

Svaki servis u testnom režimu izlaže isti failpoint API na portu `8082`.

`GET /admin/v1/failpoints/catalog` navodi svako implementirano ime i podržanu akciju. Odsustvo imena obaveznog za kontrolnu tačku predstavlja neuspeh pri ocenjivanju.

Aktiviranje pravila sa tokenom koji bira pozivalac:

```http
PUT /admin/v1/failpoints/{token}
Content-Type: application/json

{
  "name": "wal.after-append.before-sync",
  "action": "PAUSE",
  "afterHits": 0,
  "maxTriggers": 1,
  "filters": {
    "requestId": "put-001",
    "partitionId": 7
  },
  "errorCode": "INJECTED_IO_ERROR",
  "pauseTimeoutMs": 30000
}
```

`afterHits=0` znači da sledeći dolazak na tačku koji odgovara filterima izaziva aktiviranje. Izostavljeni filteri prihvataju sve vrednosti.

| Akcija | Obavezno ponašanje |
|---|---|
| `PAUSE` | Blokira samo operaciju na hook-u, označava je kao `TRIGGERED` i ostavlja administrativni izvršavač sposobnim da odgovara. |
| `CRASH` | Odmah zaustavlja proces bez shutdown hook-ova ili urednog čišćenja. |
| `IO_ERROR` | Dovodi do toga da imenovana stvarna operacija skladištenja vrati zadatu I/O grešku. |
| `RETURN_ERROR` | Dovodi do toga da odgovarajuća operacija koja nije I/O vrati konfigurisanu internu grešku. |

Za praćenje i čišćenje koriste se:

- `GET /admin/v1/failpoints/{token}` → `ARMED`, `TRIGGERED`, `RELEASED`, `EXHAUSTED` ili `UNKNOWN`;
- `POST /admin/v1/failpoints/{token}/release` za nastavak jedne pauzirane operacije;
- `DELETE /admin/v1/failpoints/{token}` za deaktiviranje jednog pravila;
- `DELETE /admin/v1/failpoints` za uklanjanje svih pravila i oslobađanje pauza tokom čišćenja.

Pauza koja dostigne `pauseTimeoutMs` nastavlja izvršavanje sa deterministički izazvanom timeout greškom; ne sme blokirati zauvek. Scenario `CRASH` posmatra prestanak rada kontejnera umesto da čeka završni odgovor zaustavljenog procesa.

Testovi čekaju vidljivo failpoint stanje ili izlazak procesa uz ograničen rok. `sleep(100)` nije dokaz da je hook dostignut.

### 21.2 Failpoint-i pri pokretanju i oporavku

Neki hook-ovi oporavka izvršavaju se pre dostupnosti HTTP-a. U testnom režimu servisi prihvataju:

`DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64=<standard-Base64 UTF-8 JSON>`

Dekodirani JSON je niz uobičajenih pravila sa dodatnim poljem `token`:

```json
[
  {
    "token": "recovery-crash-1",
    "name": "recovery.after-manifest-load",
    "action": "CRASH",
    "afterHits": 0,
    "maxTriggers": 1,
    "filters": {}
  }
]
```

Pravila se parsiraju i aktiviraju pre početka oporavka ili priključivanja. Ona su testna konfiguracija, a ne trajno stanje baze: nikada se ne kopiraju na volumen, ne repliciraju niti automatski ponovo koriste. Neispravan Base64, JSON, pravilo ili akcija prekidaju pokretanje pre izmene trajnog stanja.

Svaka kontrolna tačka određuje tačna imena failpoint-a, njihov položaj u uzročnom toku, filtere i obavezne ishode otkaza. Ovaj odeljak određuje samo zajedničke mehanizme upravljanja njima.

## 22. Deterministička pravila aplikacione mreže

Kontrolna tačka 1 nema mrežnu komunikaciju između čvorova. Kontrolne tačke 2 i 3 provode odlazni HTTP/RPC saobraćaj koji studenti implementiraju kroz transportni adapter koji se može testirati. U testnom režimu port `8082` prihvata pravila poput sledećeg:

```http
PUT /admin/v1/network-rules/{token}
Content-Type: application/json

{
  "peerId": "storage-4",
  "messageType": "REPLICATION_MESSAGE",
  "action": "DROP_RESPONSE",
  "afterHits": 0,
  "maxTriggers": 1,
  "delayMs": 0
}
```

| Akcija | Vidljivo značenje |
|---|---|
| `DROP_REQUEST` | Udaljeni čvor nikada ne prima izabrani zahtev. |
| `DROP_RESPONSE` | Udaljeni čvor izvršava zahtev, ali pošiljalac ne dobija odgovor. |
| `DELAY_REQUEST` | Isporuka izabranog zahteva kasni. |
| `DELAY_RESPONSE` | Isporuka izabranog odgovora kasni. |
| `DUPLICATE_REQUEST` | Ista izabrana poruka isporučuje se više puta. |
| `REJECT` | Kod pošiljaoca nastaje lokalni neuspeh kao da nije mogao da se poveže. |

Pravila su usmerena, pa testovi mogu napraviti asimetrične podele. Koriste iste konvencije za token, broj pogodaka, status i brisanje kao failpoint-i. Adapter obuhvata RPC sloja podataka koji studenti implementiraju, HTTP klijente metapodataka i scatter–gather. Testovi izoluju privatni saobraćaj Raft biblioteke na `8083` pauziranjem, rušenjem ili spoljašnjom izolacijom kontejnera metapodataka; studenti ne menjaju transport biblioteke.

Checkpoint dokumenti definišu tačne tipove poruka i dodatna polja za podudaranje. Transport mora usporiti, duplirati, odbaciti ili odbiti stvarnu poruku; ne sme neposredno dodeliti očekivano stanje baze.

## 23. Trajno skladištenje i životni ciklus

### 23.1 Korenski direktorijum trajnog stanja

Svaki servis sa stanjem montira jedan volumen u koji može da piše na putanju:

`/var/lib/dlsm`

Skladišni čvorovi tu čuvaju stalan identitet i lokalno LSM/replikaciono stanje. Čvorovi metapodataka tu čuvaju stalan identitet i stanje Raft dnevnika/snimaka. Privremeni fajlovi koje oporavak može proveriti ili odbaciti takođe se nalaze ispod ovog korenskog direktorijuma. Kontrolna tačka 1 fiksira precizan raspored lokalnog skladišta i formate bajtova.

Kontejner je zamenljivo izvršno pakovanje; njegov montirani volumen je trajni dokaz. Zato:

- ponovno pokretanje/stvaranje nad istim volumenom mora sačuvati stanje;
- `docker compose down` ne sme obrisati volumene;
- `./dbctl reset` namerno briše projektne volumene i stvara novu bazu;
- test sme ukloniti tačno jedan određeni volumen skladišne replike za scenario obnove iz praznog stanja;
- izvorni kod, rezultati izgradnje i izveštaji ne pripadaju volumenima baze.

### 23.2 Identitet i pokretanje

Trajni identitet na volumenu mora odgovarati konfigurisanom identitetu servisa. Čvor pokrenut sa volumenom drugog čvora ulazi u `FAILED` i izričito prijavljuje nepodudaranje umesto da obrađuje zahteve.

Ispravnost ne sme zavisiti od toga da Compose pokrene servise određenim redom. Servisi koriste ograničena ponavljanja, prikazuju napredak životnog ciklusa i postaju spremni tek po ispunjenju preduslova. `depends_on` može olakšati rad; nije mehanizam ispravnosti.

Oporavak i catch-up moraju moći da se ponovo pokrenu. Drugi pad tokom tih tokova mora ostaviti trajne dokaze koji se pri sledećem pokretanju mogu bezbedno klasifikovati.

## 24. Pravila repozitorijuma i komandi

### 24.1 Obavezne stavke repozitorijuma

U korenu repozitorijuma:

```text
README.md
DESIGN.md
FORMAT.md
AI_USAGE.md
docker-compose.yml
dbctl
config/cluster.json
reports/
```

`dbctl` je izvršiva POSIX shell komanda za Linux okruženje za ocenjivanje. Može prosleđivati posao Compose-u, Maven-u, Go-u ili skriptama repozitorijuma.

`DESIGN.md` beleži trenutne invarijante, arhitektonske odluke i poznata ograničenja. `FORMAT.md` dokumentuje tačan format bajtova koje tim trajno čuva i proširuje se kako kontrolne tačke dodaju formate dnevnika/oporavka. `AI_USAGE.md` beleži značajnu pomoć alata, obavljeni pregled i poznate slabosti; obim korišćenja AI alata sam po sebi se ne ocenjuje.

### 24.2 Standardne komande

| Komanda | Obavezni efekat |
|---|---|
| `./dbctl build` | Izgrađuje sve obavezne slike kontejnera bez pokretanja servisa. |
| `./dbctl up standalone` | Pokreće standalone profil i čeka spremnost. |
| `./dbctl up cluster` | Pokreće tri čvora metapodataka i pet skladišnih čvorova i čeka spremnost. |
| `./dbctl down` | Zaustavlja kontejnere bez brisanja volumena. |
| `./dbctl reset` | Zaustavlja projekat i briše projektne volumene i privremene izveštaje. |
| `./dbctl status` | Ispisuje mašinski čitljiv status servisa i klastera. |
| `./dbctl logs` | Ispisuje ili prati dnevnike servisa bez promene stanja. |
| `./dbctl test checkpoint-X --seed N` | Pokreće svaki obavezni test za kontrolnu tačku `X`. |
| `./dbctl test checkpoint-X --case ID --seed N` | Pokreće jedan imenovani scenario odbrane. |
| `./dbctl test checkpoint-X --list` | Navodi implementirane stabilne ID-jeve bez pokretanja testova. |
| `./dbctl inspect manifest` | Dekodira manifest zaustavljenog standalone servisa. |
| `./dbctl inspect wal` | Klasifikuje/dekodira standalone WAL segmente bez popravke. |
| `./dbctl inspect sstable <file-or-table-id>` | Proverava/dekodira jednu SSTable tabelu zaustavljenog standalone servisa. |

Komande vraćaju `0` samo pri uspehu. Testna komanda vraća vrednost različitu od nule ako bilo koji izabrani obavezni test ne prođe, nedostaje ili je preskočen bez izričito dozvoljenog razloga.

`--list` za kontrolnu tačku 1 ima tačno 33 ID-ja; za kontrolne tačke 2 i 3 po tačno 30. Kontrolne tačke smeju dodati argumente alatima za pregled ili komande specifične za mehanizam, ali ne smeju preimenovati ovaj zajednički interfejs za životni ciklus i testiranje.

## 25. Pravila izvršavanja testova i dokaza

### Objašnjenje za učenje

Test koji prolazi mora dokazati tvrdnju o bazi, a ne samo pozvati endpoint. Za test otkaza tim treba da ume da kaže:

1. koje trajno stanje je postojalo pre izazvanog otkaza;
2. koji tačno hook ili pravilo za poruke je aktivirano;
3. šta je klijent smeo da opazi;
4. koje stanje je oporavak morao da rekonstruiše ili odbije;
5. koji status, izlaz alata za pregled, trag ili dokaz iz fajla potvrđuje kriterijum ispravnosti;
6. koje blisko povezano svojstvo test **ne** dokazuje.

Broj kategorija u kontrolnoj tački ne znači „šest testova“. Jedan red sa stabilnim ID-jem `CP1-...`, `CP2-...` ili `CP3-...` predstavlja jedan zasebno izvršiv obavezni scenario. Ukupni brojevi su redom 33, 30 i 30.

### 25.1 Obavezni nivoi testiranja

Kroz skupove testova kontrolnih tačaka timovi namenski kombinuju:

1. jedinične testove kodera/dekodera (codecs), komparatora, hash funkcija i čistih prelaza stanja;
2. komponentne testove koji koriste stvarni produkcioni izvršni program i izolovane direktorijume trajnog stanja;
3. black-box testove preko javnih/admin API-ja;
4. testove pada/ponovnog pokretanja pomoću failpoint-a ili spoljašnjeg zaustavljanja procesa;
5. testove mašine stanja sa zadatim seed-om, proverene prema jednostavnom referentnom modelu;
6. testove distribuirane topologije i usmerenih mrežnih otkaza.

Brzi jedinični testovi pomažu razvoju, ali ne zamenjuju obavezni scenario. Svaka kontrolna tačka uz mehanizam čuva tačnu postavku, postupak, kriterijum ispravnosti, dozvoljene/zabranjene ishode, varijacije za nastavno osoblje i pitanja za odbranu. Ne postoji poseban dokument specifikacije studentskih testova.

### 25.2 Izvršavač studentskih testova

Slika `student-tests` sadrži testne klijente, referentne modele, alate za izgradnju testnih stanja, alate za pregled i provere koje izrađuje tim. Izvorni kod testova čuva se u repozitorijumu. Interno se sme koristiti okvir specifičan za jezik, ali ceo scenario uvek može da se pozove preko `dbctl`.

`dbctl` na računaru za ocenjivanje upravlja životnim ciklusom. Sme da stvara izolovane volumene, pokreće/ruši/ponovo stvara servise, izvršava faze testa, kopira volumen zaustavljenog servisa ili, kroz kratkotrajni pomoćni kontejner, obavlja offline izmene dozvoljene kontrolnom tačkom. Sam `student-tests` **ne** dobija Docker socket.

Dozvoljene su dve organizacije testiranja i mogu se kombinovati:

1. **Black-box test kojim upravlja domaćin:** `dbctl` upravlja stvarnim Compose servisom i poziva klijentske faze i faze provere u `student-tests` oko prelaza životnog ciklusa.
2. **Proces dete kojim upravlja izvršavač testova:** komponentni/test pada pokreće isti produkcioni izvršni program servisa kao proces dete unutar `student-tests`, usmeren na jedan izolovan montirani direktorijum.

Oba pristupa moraju izvršavati produkcione tokove WAL-a, SSTable tabela, replikacije, oporavka i servisa koji se odnose na scenario. Memorijska imitacija, poseban testni mehanizam ili neposredno dodeljivanje željenog stanja životnog ciklusa ne ispunjava scenario.

Svaki scenario počinje jedinstvenim praznim volumenom/direktorijumom, osim ako njegov postupak gradi dokumentovano pripremljeno testno stanje. Direktne izmene bajtova i kloniranje volumena obavljaju se samo dok nijedan proces baze ne drži izvor pod svojom kontrolom. Čišćenje sme brisati samo resurse sa generisanim identifikatorom tog pokretanja; široko čišćenje koje može obrisati nepovezane studentske podatke je zabranjeno.

### 25.3 Mašinski čitljiv izveštaj

Svako pokretanje zapisuje:

`reports/<checkpoint>-<seed>.json`

sa najmanje sledećim sadržajem:

```json
{
  "schemaVersion": 1,
  "suite": "checkpoint-1",
  "seed": "123456",
  "selectedCaseIds": ["CP1-WAL-005"],
  "cases": [
    {
      "id": "CP1-WAL-005",
      "status": "PASSED",
      "seed": "123456",
      "durationMs": 842,
      "artifactPaths": [
        "reports/artifacts/CP1-WAL-005/trace.json"
      ]
    }
  ]
}
```

Dozvoljena stanja su `PASSED`, `FAILED` i `SKIPPED`. Preskočen obavezni scenario čini ceo skup neuspešnim. Svaki izabrani ID dobija tačno jednu stavku izveštaja čak i kada priprema ne uspe. Stavka neuspeha beleži i fazu neuspeha, sažetu dijagnostiku i putanje do traga operacija i sačuvanih artefakata pregleda. Izvršavač zapisuje izveštaj pre nego što vrati izlazni kod različit od nule.

Izveštaj služi nastavku dijagnostike, a ne samo potvrdi ocenjivanja: ID određuje pravilo koje se proverava, seed rekonstruiše raspored, faza sužava mesto problema, a artefakti prikazuju dokaze koje kriterijum ispravnosti koristi.

### 25.4 Izvršavač testova nastavnika

Izvršavač nastavnika je zaseban black-box kontejner na Compose mreži. Ne uvozi studentske Java ili Go klase. Sme da poziva objavljene API-je, aktivira objavljene failpoint-e/pravila, zaustavlja ili izoluje kontejnere, ukloni jedan određeni volumen replike, pregleda status/izveštaje/dozvoljene trajne artefakte i menja ključeve, vrednosti, seed-ove, ulazne čvorove, vreme poruka i konkretne tačke otkaza.

Objavljeni scenario ne znači da skriveni testovi koriste isti ključ, particiju, primarnu repliku, redosled zahteva ili tačan trenutak pada.

### 25.5 Pravila determinističkog testiranja

- Svaki randomizovani test prihvata i beleži zadati neoznačeni 64-bitni seed.
- Izveštaj o neuspehu sadrži dovoljno informacija da se ponovi niz operacija i otkaza.
- Testovi periodično proveravaju vidljivo stanje uz ograničene rokove; fiksna čekanja nisu provere ispravnosti.
- Testovi ne pretpostavljaju deterministički raspored Raft izbora ili niti operativnog sistema; čekaju jedan dozvoljeni stabilan ishod.
- Čišćenje je idempotentno i izvršava se i posle uspeha i posle neuspeha kad god kontroler ostane živ.
- Klijentski timeout i gubitak veze tretiraju se kao potencijalno neizvesni ishodi mutacije, osim ako precizan checkpoint kriterijum dokazuje drugačije.

## 26. Pravila vremena, resursa i bezbednog ocenjivanja

### 26.1 Referentni vremenski budžeti

| Aktivnost | Najduže očekivano trajanje |
|---|---:|
| Izgradnja uz već popunjen keš | 5 minuta |
| Dostizanje standalone spremnosti | 20 sekundi |
| Dostizanje spremnosti celog klastera | 45 sekundi |
| Uobičajen pojedinačni test na odbrani | 90 sekundi |
| Ceo skup testova kontrolne tačke 1 | 5 minuta |
| Ceo skup testova kontrolne tačke 2 | 8 minuta |
| Ceo skup testova kontrolne tačke 3 | 12 minuta |

Proširene randomizovane kampanje smeju koristiti vremenski budžet odgovarajućeg celog skupa testova i mogu se pokrenuti pre usmenog dela; kratko ponavljanje na odbrani ne zamenjuje predatu punu kampanju.

Klaster treba približno da se uklopi u 4 CPU jezgra, 4 GiB RAM-a i 2 GiB projektnih podataka, ne računajući izgradnju. Ovo nije takmičenje u performansama. Timeout izazvan uzajamnim blokiranjem (deadlock), neograničenim ponavljanjem ili pretragom celog fajla tamo gde je obavezan indeks i dalje predstavlja grešku ispravnosti.

### 26.2 Bezbednosna pravila

- Admin/test API-ji su bez autentikacije samo unutar izolovane mreže predmeta.
- Studentski servisi i `student-tests` ne smeju montirati Docker socket.
- Servisi ne smeju pregledati ili menjati fajlove izvršavača testova nastavnika.
- Nijedan servis tokom ocenjivanja ne komunicira sa javnom mrežom.
- Implementacija ne sme prepoznati ID testa i izmisliti njegov rezultat.
- Dnevnici, status, alati za pregled i izveštaji opisuju stvarno izvršeno ponašanje.

# Deo IV — Fiksirane zajedničke odluke i merodavnost

## 27. Zajedničke granice kompatibilnosti

Sledeći izbori fiksirani su za celo izdanje predmeta. Kontrolna tačka sme da ih proširi, ali ne sme da ih prećutno preimenuje ili drugačije protumači.

| Oblast | Fiksirani zajednički izbor |
|---|---|
| Topologija | Tri odvojena čvora metapodataka i pet skladišnih čvorova |
| Kvorum metapodataka | Dva od tri Raft čvora |
| Raspored korisničkih podataka | 16 SHA-256 particija, faktor replikacije 3, kvorum upisa 2 |
| Početni raspored | Deterministički rotirajući raspored preko pet skladišnih čvorova |
| Java osnova | Java 21, Maven Wrapper, Apache Ratis 3.2.2 |
| Go alternativa | Go 1.26.5, HashiCorp Raft v1.7.3 |
| Mrežni protokol koji se ocenjuje | HTTP/1.1 sa UTF-8 JSON-om; privatni Raft transport je izuzet |
| Model ključ/vrednost | ASCII ključevi bezbedni za URL; vrednosti čiji se sadržaj ne tumači, predstavljene kao Base64, do 256 KiB |
| Javne operacije | `PUT`, `GET`, `DELETE`, ograničeni `SCAN` po principu sve ili ništa |
| Ulaz za klijenta | Bilo koji spreman skladišni čvor prihvata i usmerava zahtev |
| Kontrola otkaza | Imenovani failpoint-i i usmerena pravila aplikacione mreže |
| Profili | Standalone za kontrolnu tačku 1; pun klaster za kontrolne tačke 2 i 3 |
| Automatizacija | Jedan interfejs `dbctl` i JSON izveštaji o testovima |
| Merodavnost testova | Tačni postupci testiranja nalaze se unutar svake kontrolne tačke |

Kontrolna tačka 2 fiksira dodatne granice kompatibilnosti na koje se oslanja kontrolna tačka 3: identitet operacije, kanonski digest, strogi redosled unutar svake epohe, značenje `PREPARE`/`COMMIT`/`APPLIED`, bajtove dnevnika, jedan lokalni mehanizam po replici particije i tok koji u normalnom radu vodi do uspeha tek posle primene na kvorumu. Kontrolna tačka 3 sme dodati stanja i zapise; ne sme drugačije protumačiti stari važeći volumen.

## 28. Gde se nalaze tačni detalji

„U nadležnosti kontrolne tačke“ znači da je tema tamo obavezna, a ne opciona.

| Pitanje | Tačno merodavan dokument |
|---|---|
| Šta završni sistem obećava i kako se pokreće svaka predaja? | Ovaj fajl |
| Koja su tačna pravila za WAL, MemTable, SSTable, Bloom filter, manifest, flush, compaction i lokalni oporavak? | [Checkpoint 1](Checkpoint%201.md) |
| Koja su imena 21 lokalnog failpoint-a i kriterijumi ispravnosti 33 CP1 testa? | [Checkpoint 1](Checkpoint%201.md) |
| Koje su komande metapodataka, pravila validacije usmeravanja, identitet operacije, bajtovi replikacionog dnevnika, P/C/A protokol i pravila čitanja/scan-a u normalnom radu? | [Checkpoint 2](Checkpoint%202.md) |
| Koji su distribuirani failpoint-i/pravila i kriterijumi ispravnosti 30 CP2 testova? | [Checkpoint 2](Checkpoint%202.md) |
| Koje su tačne odluke oporavka, pending/active stanja metapodataka, algoritmi fencing-a, kanonske istorije, aktiviranja, authority barrier provere i catch-up-a? | [Checkpoint 3](Checkpoint%203.md) |
| Koji su hook-ovi za adversarijalno izazvane otkaze i kriterijumi ispravnosti 30 CP3 testova? | [Checkpoint 3](Checkpoint%203.md) |
| Šta asistent treba da objasni i demonstrira na svakoj od 13 vežbi? | [Uputstvo za asistente](../../Uputstvo%20za%20Asistente.md) |

### Završno pravilo za studente i nastavno osoblje

Ovaj fajl koristite za zajedničko okruženje i smisao celog projekta. Dokument trenutne kontrolne tačke koristite za tačnu implementaciju i dokaz. Nikada ne popunjavajte prazninu nagađanjem na osnovu toga „šta baze obično rade“: odredite merodavan dokument, pročitajte navedeno pravilo i napišite deterministički test koji razlikuje bezbedno ponašanje od uverljive, ali neispravne prečice.
