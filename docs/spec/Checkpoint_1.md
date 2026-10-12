# Checkpoint 1 — lokalni LSM mehanizam sa garancijom trajnosti

## Studentska specifikacija i uputstvo za implementaciju

**Predmet:** Veliki podaci  
**Projekat:** Distribuirana LSM baza ključ–vrednost  
**Namenjeno:** studentskim timovima  
**Vrednost kontrolne tačke:** 25 poena  
**Svrha:** pojmovni uvod, obavezna pravila, postupno objašnjenje implementacije i vodič za učenje oporavka/testiranja  
**Status dokumenta:** nacrt za pregled nastavnog tima  
**Obavezna zajednička specifikacija:** [Osnove projekta, izvršavanje i zajednička pravila proverljivosti](Project%20Info.md)  

---

## Prvo pročitajte: dve konvencije koje važe kroz ceo dokument

Ovo je prva implementaciona specifikacija projekta. Lokalni mehanizam napravljen ovde nije prototip za odbacivanje: svaki skladišni čvor uveden u kasnijim kontrolnim tačkama ugrađivaće upravo ovaj mehanizam.

Ovo je priručnik, a ne tekst koji treba zapamtiti odjednom. Izaberite redosled čitanja prema poslu koji trenutno obavljate.

### „Mutacija“ znači jednu operaciju `PUT` ili `DELETE`

U ovom projektu **mutacija (mutation)** je jedna klijentska operacija koja pokušava da promeni logičko stanje baze:

- `PUT(key,value)` je mutacija jer stvara ili zamenjuje vrednost;
- `DELETE(key)` je mutacija jer stvara oznaku brisanja (tombstone), čak i kada ključ prethodno nije postojao;
- `GET` i `SCAN` su **čitanja**, a ne mutacije;
- flush i compaction su **operacije održavanja**, a ne mutacije: menjaju fizičke fajlove skladišta, ali ne smeju promeniti logički rezultat ključ/vrednost;
- ponovno izvođenje pri oporavku (recovery replay) ne stvara novu mutaciju: rekonstruiše već postojeću iz njenog WAL zapisa i ne sme dodeliti novi redni broj niti dodati drugu kopiju.

Svaka mutacija koja stigne do dodele rednog broja u odeljku 9 dobija jedan redni broj mutacije, a sledeći korak za nju kodira tačno jedan predviđeni okvir WAL zapisa (record frame). Uspeh operacije potvrđuje se tek posle prinudne sinhronizacije tog okvira sa trajnim skladištem (force). Kada dokument govori o „toku mutacije“, „redosledu mutacija“, „mutaciji sa potvrđenim uspehom“ ili „trajnosti mutacije“, misli se na zajedničko ponašanje `PUT` i `DELETE`.

| Operacija | Mutacija? | Dodeljuje redni broj mutacije? | Dodaje WAL zapis? |
|---|---|---|---|
| `PUT(alpha,A)` | Da | Da | Da |
| `DELETE(alpha)` | Da | Da | Da, sa tombstone oznakom |
| `GET(alpha)` | Ne — čitanje | Ne | Ne |
| `SCAN[alpha,omega)` | Ne — čitanje | Ne | Ne |
| Flush ili compaction | Ne — održavanje | Ne | Nema novog zapisa mutacije |
| Recovery replay | Ne — oporavak stare mutacije | Ne | Nema druge kopije |

Primer: `PUT(alpha,A)` može dobiti redni broj mutacije `42`; kasniji `GET(alpha)` nema redni broj mutacije; `DELETE(alpha)` može dobiti broj `43` i učiniti ključ logički odsutnim.

### Postoje 33 obavezna testa, raspoređena u šest kategorija

Šest pododeljaka odeljka 29 predstavljaju **kategorije testova**, a ne šest testova. Jedan red sa ID-jem scenarija poput `CP1-WAL-005` predstavlja jedan obavezni test. Obavezni ukupan broj je:

| Kategorija | Pojedinačni testovi |
|---|---:|
| Ponašanje API-ja i modela | 5 |
| Trajnost WAL-a i oporavak | 8 |
| Flush i objavljivanje manifesta | 7 |
| SSTable, indeks, Bloom filter i scan | 6 |
| Compaction | 5 |
| Provera sa stanjem i randomizovana provera | 2 |
| **Ukupno** | **33** |

Merodavan spisak pojedinačnih scenarija nalazi se u [odeljku 29](#29-obavezni-standardni-skup-testova). Odeljci 28.1 i 28.2 sadrže razrađene primere projektovanja nekih testova; ne zamenjuju 33 obavezna scenarija.

## Kako koristiti ovaj dokument

### Mapa dokumenta

- [Brzi uvod za asistenta](#brzi-uvod-za-asistenta): kratka priča o lokalnom mehanizmu, objašnjenja za čas i vodič za odgovaranje na pitanja.
- [Pojmovni uvod](#pojmovni-uvod--upoznajte-mehanizam-za-skladištenje-pre-implementacije): terminologija i jedan potpun put podataka.
- [Deo I](#deo-i--zadatak-i-ugovor-sistema): zadatak, semantika i invarijante.
- [Deo II](#deo-ii--put-podataka-i-konkurentnost): `PUT`, `DELETE`, `GET`, `SCAN`, rotacija i zaključavanja.
- [Deo III](#deo-iii--ugovor-o-trajnim-fajlovima): direktorijum, WAL, SSTable, indeks, Bloom filter i formati manifesta.
- [Deo IV](#deo-iv--prelazi-stanja-i-oporavak): flush, compaction i oporavak.
- [Deo V](#deo-v--kontrola-pregled-i-ubrizgavanje-otkaza): admin API, pregled, brojači i failpoint-i.
- [Deo VI](#deo-vi--provera-predaja-i-ocenjivanje): 33 pojedinačno imenovana testa, predaja, odbrana i poeni.
- [Preporučeni redosled implementacije](#35-preporučeni-redosled-implementacije): faze pisanja koda.

### Tri korisna načina čitanja

| Situacija | Pročitajte sada | Namerno odložite |
|---|---|---|
| Priprema objašnjenja jedne teme | Brzi uvod za asistenta, zatim odgovarajuće „Objašnjenje za učenje“ i numerisana pravila | Nepovezane formate i algoritme |
| Prvih 30 minuta upoznavanja | Uvod P0.1–P0.7, P0.10–P0.16; odeljke 1, 4, 6 i 7 | Tačne bajtove fajlova, failpoint-e i tabele ocenjivanja |
| Neposredno pre implementacije komponente | Njen deo uvoda, obavezni algoritam, postupno objašnjenje, pa obavezne testove | Internu strukturu ostalih komponenti |
| Priprema odbrane kontrolne tačke | Invarijante, tabele ishoda pada, svrhu failpoint-a, pristup testiranju i obaveze dokazivanja | Opcione optimizacije |

### Slike i izvori za uređivanje

Slike vizuelno objašnjavaju okolni tekst; ne zamenjuju numerisane algoritme, pravila formata fajlova ili kriterijume ispravnosti testova. Svaka slika ugrađena je direktno kao Mermaid, tako da samostalan Markdown pregled ne zavisi od pronalaženja susednih fajlova slika. Pet numerisanih slika ima i odgovarajuće SVG verzije visoke rezolucije i izmenjive `.mmd` izvore zajedno u `assets/checkpoint-1/`; tri sažete implementacione mape ostaju samostalni ugrađeni Mermaid blokovi.
U SVG skupu plava označava prolazno stanje/čitanje, tirkizna trajne podatke, žuto-narandžasta merodavnost objavljivanja, a crvena granicu pada/greške.

### Normativni jezik

Sledeće oznake imaju precizno značenje u celom dokumentu:

| Oznaka | Značenje |
|---|---|
| **REQUIRED** / **MUST** | OBAVEZNO / MORA: ponašanje koje se ocenjuje. Izostavljanje ili slabljenje može doneti gubitak poena ili pad obaveznog testa. |
| **MUST NOT** | NE SME: zabranjeno ponašanje. |
| **RECOMMENDED BASELINE** / **SHOULD** | PREPORUČENA OSNOVA / PREPORUČENO: najjednostavnije podržano rešenje. Tim sme izabrati drugo samo ako čuva svaku obaveznu garanciju i dokumentuje/testira razliku. |
| **TEAM CHOICE** / **MAY** | IZBOR TIMA / MOŽE: namerno je dozvoljeno više implementacija; izabrana se dokumentuje kada se to traži. |
| **OPTIONAL** | OPCIONO: nije obavezno i ne nadoknađuje nedostajuće obavezno ponašanje. |
| **OUT OF SCOPE** | VAN OBIMA: ne implementirati za ovu kontrolnu tačku. |

Svaka stavka odeljka sa naslovom „Obavezno“, svaki numerisani obavezni algoritam, svaka invarijanta i svaki obavezni test jesu **REQUIRED**, čak i ako se oznaka ne ponavlja u svakom redu. Pojmovni uvod služi objašnjenju i ne uvodi zahtev koji ne postoji u kasnijoj specifikaciji.

### Format pravila i postupnog objašnjenja

Važni postupci namerno su predstavljeni dvaput:

- kratak numerisani algoritam služi kao kontrolna lista implementacije i merilo ocenjivanja;
- postupno objašnjenje odmah ispod njega tumači značenje koraka, njegov položaj i otkaz koji sprečava.

Studenti prvo treba da implementiraju prema kontrolnoj listi, pa da pomoću objašnjenja pregledaju kod i testove. Na odbrani nije dovoljno ponoviti spisak: tim mora objasniti uzročnu vezu koraka i invarijante koju štiti.

### Pre prvog pisanja koda

Za početak uradite samo sledeće:

1. Pročitajte uvod P0.1–P0.7 i kompletan primer u P0.16.
2. Implementirajte interni zapis, dodelu pozitivnih rednih brojeva i uređenu mapu u memoriji.
3. Implementirajte `PUT`, `GET`, `DELETE` i `SCAN` samo nad memorijom, uz testove sa referentnim modelom.
4. Definišite WAL okvir na papiru i napišite jedan test kodiranja i dekodiranja sa vraćanjem početnog zapisa (round-trip).
5. Zatim nastavite zajedničkim tokom trajnosti `PUT`/`DELETE` — tokom mutacije — iz odeljka 9.

Ne počinjite od compaction postupka, distribuiranog koda, Raft-a ili produkcionog LSM dizajna sa nivoima (leveled LSM).

### Brzi uvod za asistenta

Ovaj pododeljak namenjen je asistentu koji treba da objasni kontrolnu tačku bez potrebe da prethodno postane stručnjak za LSM implementaciju. Precizna pravila kasnije u dokumentu ostaju merodavna; ovo je kratak nastavni put kroz njih.

Cela kontrolna tačka može se predstaviti jednom pričom:

> Upis prvo ide u trajni dnevnik u koji se samo dodaje na kraj (append-only). Tek posle force operacije nad dnevnikom upis sme postati vidljiv i dobiti potvrdu uspeha. Memorija drži novije zapise sortirane. Flush pretvara jednu zamrznutu memorijsku generaciju u nepromenljiv sortiran fajl na disku. Manifest određuje koji fajlovi zvanično pripadaju bazi. Čitanja biraju najnoviju verziju iz memorije i svih objavljenih fajlova. Compaction zamenjuje više objavljenih fajlova ekvivalentnim novim. Posle pada oporavak veruje manifestu, proverava njegove fajlove i ponovo izvodi važeće WAL zapise koji već nisu obuhvaćeni objavljenim SSTable tabelama.

Za svaku komponentu objasnite četiri pitanja iz tabele. Asistent može poslednju kolonu koristiti gotovo doslovno na času.

| Komponenta | Koji problem rešava? | Šta mora prethoditi uspehu ili objavljivanju? | Šta se očekuje pri padu? | Kratko objašnjenje studentima |
|---|---|---|---|---|
| Tok mutacije | Čuva `PUT` ili `DELETE` sa potvrđenim uspehom posle ponovnog pokretanja. | Dodati ceo WAL okvir i izvršiti WAL force pre vidljivosti u MemTable tabeli ili uspeha za klijenta. | Ponovo izvesti važeći sinhronizovani zapis; odbaciti samo dozvoljeni nepotpuni završni okvir; prijaviti oštećenje potpunog zapisa. | „Prvo sačuvajte zapis dnevnika. Tek onda prikažite novu vrednost i vratite uspeh.“ |
| Rotacija MemTable | Nastavlja prihvatanje uređenih upisa dok se stabilna generacija priprema za disk. | Atomski upariti novu aktivnu MemTable sa njenim aktivnim WAL-om; staru generaciju više nikada ne menjati. | Ponovo izvesti zaštićene zapise starog WAL-a i stvoriti novu aktivnu generaciju; ne pomešati koji WAL štiti koje podatke. | „Zamrznite staru sortiranu mapu, otvorite novu mapu i dnevnik, pa flush-ujte zamrznutu.“ |
| SSTable | Čuva nepromenljiv sortiran prikaz na disku koji se pretražuje bez učitavanja svega. | Upisati sve oblasti, proveriti kontrolne zbirove, izvršiti force privremenog fajla, preimenovati ga i izvršiti force direktorijuma. | Neobjavljeni konačni fajl je samo nepridruženi fajl; oštećen objavljeni fajl je greška. | „SSTable je sortiran fajl samo za čitanje, sa pomoćnim strukturama za pronalaženje ključeva.“ |
| Manifest | Imenuje tačan zvanični skup SSTable tabela. | Atomski i trajno objaviti jednu potpunu zamenu. | Verovati ili starom potpunom ili novom potpunom manifestu — nikada mešavini. | „Fajl nije deo baze samo zato što postoji; manifest mora da ga navede.“ |
| Flush | Prenosi zaštitu jedne nepromenljive MemTable sa WAL zapisa na objavljenu SSTable. | Završiti SSTable, objaviti je kroz manifest i tek onda ukloniti suvišne WAL segmente. | Pre objavljivanja manifesta ponovo izvesti WAL; posle objavljivanja koristiti SSTable i podneti naknadno čišćenje WAL-a. | „Napravite tabelu, učinite je zvaničnom, pa povucite dnevnik koji više nije potreban.“ |
| Compaction | Smanjuje broj preklopljenih fajlova uz iste logičke odgovore. | Spojiti izabrane tabele, završiti izlaze i objaviti jedan zamenski manifest pre brisanja ulaza. | Koristiti ili stari ili novi objavljeni skup. | „Compaction menja fajlove, a ne ono što `GET` ili `SCAN` treba da vrate.“ |
| Oporavak | Rekonstruiše jedno bezbedno stanje mehanizma iz trajnih dokaza. | Proveriti manifest i navedene fajlove, ponovo izvesti važeće nepokrivene WAL zapise, stvoriti nov WAL, pa postati spreman. | Ponavljanje oporavka posle novog pada mora voditi istom logičkom stanju. | „Oporavak ne nagađa i ne stvara nove upise; obnavlja stanje iz proverenih dokaza.“ |

Kada student postavi detaljno pitanje, asistent ne mora da izmišlja odgovor. Koristite ovo pravilo:

| Vrsta pitanja | Odgovor asistenta |
|---|---|
| „Zašto je ovaj korak potreban?“ | Navesti otkaz koji sprečava i pokazati odgovarajuću invarijantu ili tabelu ishoda pada. |
| „Koje tačne bajtove ili API polje koristimo?“ | Pročitati odgovarajući obavezni format ili tabelu zajedničke specifikacije; ne odgovarati po sećanju. |
| „Može li naša arhitektura biti drugačija?“ | Samo tamo gde piše `TEAM CHOICE`, uz očuvanje svake invarijante i obaveznog testa. |
| „Zašto ovaj test ne prolazi?“ | Tražiti ID scenarija, očekivani kriterijum ispravnosti, opaženi rezultat, failpoint dokaze i relevantan izlaz pregleda/statusa. |
| „Da li je ovaj ishod pada dozvoljen?“ | Pronaći poslednju dokazanu granicu trajnosti. Već vraćen uspeh znači da mutacija mora opstati; bez odgovora su dozvoljeni samo izričito navedeni potpuni ishodi. |

Od asistenta se ne očekuje da izvede novi format fajla, otkloni greške celog repozitorijuma ili odluči da je nenavedeni ishod otkaza „verovatno u redu“. Ako precizno pravilo ostane nejasno posle čitanja navedenog odeljka, zabeležite pitanje za rukovodioca predmeta.

## Preuzeta pravila interfejsa — brzi pregled

Objedinjena zajednička specifikacija u dokumentu 01 ostaje merodavna. Ovo su pravila najčešće potrebna pri implementaciji kontrolne tačke 1:

| Stavka | Vrednost za kontrolnu tačku 1 |
|---|---|
| Javni API | `PUT /v1/kv/{key}`, `GET /v1/kv/{key}`, `DELETE /v1/kv/{key}`, `GET /v1/scan` na portu `8080` |
| Admin/test API | Provera rada i spremnosti, status, upravljanje skladištem i failpoint-i na portu `8082` |
| Identitet zahteva | `X-Request-Id`, 1–64 znaka iz `[A-Za-z0-9._:-]` |
| Rok zahteva | `X-Request-Timeout-Ms`, podrazumevano `5000`, dozvoljeno `100..10000` |
| Ključ | 1–128 ASCII znakova iz `[A-Za-z0-9._~-]`; leksikografski redosled neoznačenih bajtova |
| Vrednost | Proizvoljni dekodirani bajtovi, najviše 262 144 bajta; standardni Base64 sa dopunom u JSON-u |
| Scan | `[start,end)`, `start < end`, `limit` od 1 do 1000 |
| Polja standalone kompatibilnosti | `partitionId = 0`, `epoch = 0`; fiksne zamenske API vrednosti u kontrolnoj tački 1, a ne metapodaci lokalnog konsenzusa |
| Zajednički omotač uspeha/greške | Definisan u dokumentu 01, odeljak 18.7; I/O skladišta koristi `STORAGE_IO`, nespreman servis `NODE_NOT_READY`, istek roka `DEADLINE_EXCEEDED` |

Primeri poput `A1`, `B1` ili `D` u ovom vodiču radi čitljivosti označavaju dekodirane bajtove logičke vrednosti. U javnom JSON API-ju ti bajtovi su Base64 kodirani.

## Rečnik za početnike

| Pojam | Značenje u ovom projektu |
|---|---|
| Mutacija (mutation) | Jedan `PUT` ili `DELETE` koji menja stanje. Dobija redni broj mutacije i WAL zapis; vidi [„Mutacija“ znači jednu operaciju `PUT` ili `DELETE`](#mutacija-znači-jednu-operaciju-put-ili-delete). |
| Mutacija sa potvrđenim uspehom (acknowledged mutation) | Mutacija za koju je klijent primio HTTP odgovor o uspehu. Ima najjaču obavezu trajnosti. |
| Nepoznat ishod (unknown outcome) | Klijent je dobio timeout, gubitak veze ili nije dobio odgovor; mutacija ipak može biti trajna. |
| Trajno (durable) | Može se oporaviti posle podržanog pada procesa/kontejnera koristeći isti trajni volumen. |
| Operacija u prvom planu (foreground operation) | Rad na putu klijentskog zahteva pre odgovora. |
| Pozadinsko održavanje (background maintenance) | Flush ili compaction posao koji konceptualno ne pripada jednoj klijentskoj mutaciji. |
| Logičko stanje | Rezultati ključ/vrednost koje baza treba da prikaže, nezavisno od fajlova koji trenutno sadrže verzije. |
| Fizičko stanje | Stvarni WAL segmenti, MemTable tabele, SSTable tabele, privremeni fajlovi i manifest jednog čvora. |
| Merodavan (authoritative) | Objekat kome pravila oporavka trenutno veruju kao stanju baze. |
| Objavljivanje (publish) | Uključivanje potpunog trajnog objekta u merodavno stanje. Samo stvaranje ili preimenovanje SSTable ne objavljuje je; to radi manifest. |
| Okvir (frame) | Prikaz jednog WAL zapisa omeđen dužinom i proveren validacijom. |
| EOF | Kraj fajla: položaj bajta neposredno posle poslednjeg postojećeg bajta fajla. |
| Nepotpun završetak (torn tail) | Strogo nepotpun završni WAL okvir koji ostaje kada je dodavanje prekinuto pre završetka. |
| Replay | Ponovna primena važećih postojećih WAL zapisa radi obnove prolaznog stanja; ne dodaje nove kopije. |
| Orphan | Privremena ili konačna SSTable koju merodavni manifest ne navodi. |
| High-water mark | Granica rednog broja do koje su efekti svih važećih mutacija već predstavljeni objavljenim SSTable tabelama. |
| Linearizabilno (linearizable) | Svaka operacija može se smestiti u jedan trenutak između poziva i odgovora uz poštovanje stvarnog vremenskog redosleda. |
| Tačka linearizacije (linearization point) | Događaj implementacije izabran kao taj konceptualni trenutak. |
| Snapshot | Jedan stabilan lokalni pogled na bazu koji ne kombinuje stanja koja nikada nisu mogla postojati zajedno. |
| Backpressure | Privremeno odlaganje novih mutacija ili završavanje istekom roka zato što ograničeno interno skladište još ne može bezbedno da se rotira. Nije gubitak podataka. |
| Idempotentno | Ponavljanje operacije ili koraka oporavka daje isti logički rezultat, umesto ponovne primene efekta. |
| Rebase | Ponovno računanje planirane izmene manifesta nad najnovijim manifestom, uz očuvanje nepovezanih konkurentnih izmena. |
| Failpoint | Imenovano determinističko mesto u kodu gde test može pauzirati, srušiti proces ili izazvati grešku. |
| Test oracle | Tačan skup rezultata i trajnih stanja koji znači da test prolazi. |
| FIFO | First in, first out: starije MemTable generacije prolaze flush pre novijih. |
| k-way merge | Spajanje `k` pojedinačno sortiranih iteratora u jedan sortiran tok, obično pomoću reda sa prioritetom. |

## Mapa identifikatora i verzija

Ovi brojevi imaju različite svrhe i ne smeju se porediti kao da pripadaju istoj vremenskoj liniji:

| Naziv | Primer | Šta uređuje? | Gde se trajno čuva? |
|---|---:|---|---|
| Redni broj mutacije | `42` | Lokalne verzije mutacija; porede se zapisi istog ključa | WAL i SSTable zapisi |
| ID WAL segmenta | `6` | Nazive WAL fajlova/redosled obilaska, a ne svežinu vrednosti | Naziv WAL fajla i zaglavlje segmenta |
| MemTable generacija | `8` | Redosled rotacije aktivnih/nepromenljivih tabela | Metapodaci tokom rada i dijagnostika; veza sa WAL segmentom/segmentima |
| SSTable ID | `11` | Jedinstveni identitet SSTable fajla, a ne svežinu vrednosti | Naziv fajla, SSTable metapodaci, manifest |
| Generacija manifesta | `12` | Potpune zamene manifesta | `MANIFEST.json` |
| Verzija formata fajla | `1` | Kompatibilnost binarnog čitača/pisača | WAL/SSTable zaglavlja i metapodaci |
| Verzija formata zapisa | `1` | Kompatibilnost WAL okvira zapisa | Svaki WAL okvir ili ugovor njegovog verzionisanog segmenta |
| Verzija API protokola | `1` | Kompatibilnost JSON/RPC pravila | Omotači zahteva/odgovora gde su obavezni |
| Epoha particije | `0` u standalone režimu | Kasniji fencing distribuirane primarne replike | Fiksna zamenska vrednost u CP1; definisana kasnijom kontrolnom tačkom |

U kodu i dokumentaciji koristite precizne nazive — `mutationSequence`, `walSegmentId`, `memtableGeneration`, `tableId` i `manifestGeneration` — umesto neodređene promenljive `version` ili `generation`.

---

# Pojmovni uvod — upoznajte mehanizam za skladištenje pre implementacije

Uvod pretpostavlja poznavanje uobičajenih struktura podataka, fajlova i osnova relacionih baza, ali ne i prethodno iskustvo u implementaciji LSM mehanizma. Namerno je neformalan i može se čitati pre odgovarajućih predavanja ili vežbi.

Uvod objašnjava način razmišljanja. Kasniji odeljci definišu pravila koja se ocenjuju. Ako pojednostavljena tvrdnja ovde deluje manje precizno od kasnijeg zahteva **MUST**, kasniji zahtev je merodavan.

## P0.1 Šta je LSM mehanizam?

LSM mehanizam nije jedna posebna klasa stabla. To je niz memorijskih i diskovnih struktura zasnovanih na jednostavnoj ideji:

> Prihvatite upise preko sekvencijalnog trajnog dnevnika i memorije; kasnije pretvorite grupe tih upisa u nepromenljive sortirane fajlove.

Naziv potiče od **Log-Structured Merge tree**. „Log-structured“ znači da sistem uglavnom dodaje nove trajne informacije umesto da odmah pronalazi i prepisuje proizvoljnu staru lokaciju na disku. „Merge“ označava pozadinski posao koji kombinuje sortirane fajlove i razrešava više verzija istog ključa.

Pojednostavljeno poređenje:

| Ažuriranje zasnovano na stranicama | Ažuriranje u LSM stilu |
|---|---|
| Pronaći promenljivu stranicu na disku i ažurirati je na mestu. | Dodati mutaciju u WAL i ažurirati uređenu mapu u memoriji. |
| Nasumični upisi stranica deo su operacije u prvom planu. | Diskovni rad u prvom planu prvenstveno je sekvencijalno dodavanje u WAL i sinhronizacija. |
| Struktura stranica već je struktura za čitanje. | Čitanja mogu usaglašavati memoriju i više nepromenljivih sortiranih fajlova. |
| Prostor se reorganizuje deljenjem/spajanjem stranica. | Prostor i verzije reorganizuju se flush i compaction postupcima. |

Nijedna porodica nije uvek „bolja“. Projekat koristi LSM jer pokazuje dnevnike, nepromenljive fajlove, indekse, probabilističke filtere, pozadinsko održavanje i oporavak u obliku koji studenti mogu neposredno izgraditi i testirati.

Produkcioni LSM mehanizmi često dodaju nivoe ili slojeve, keševe blokova, kompresiju, grupne upise, složen izbor za compaction i politike zadržavanja tombstone oznaka. Kontrolna tačka 1 to namerno ne radi. Studenti ne treba da kopiraju dodatne mehanizme iz članka ili AI dizajna osim ako ih specifikacija zahteva i tim ume da ih objasni.

## P0.2 Potpun put podataka

```mermaid
flowchart TB
    subgraph FG["Mutacija u prvom planu"]
        C["PUT ili DELETE"] --> A["Dopiši kompletan WAL okvir"]
        A --> F["Izvrši force WAL-a do trajnog skladišta"]
        F --> M["Objavi u aktivnoj MemTable"]
        M --> OK["Vrati uspeh (Return success)"]
    end

    subgraph BG["Pozadinsko održavanje"]
        M -->|"prag veličine / ručna rotacija"| I["Nepromenljiva MemTable + stari WAL"]
        I -->|"flush"| S["SSTable kandidat sa izvršenim force-om"]
        S -->|"objavljivanje manifesta"| L["Živi skup SSTable"]
        L -->|"sažmi izabrane tabele"| L2["Novi živi skup SSTable"]
    end

    subgraph RD["Čitanja"]
        R["GET ili SCAN"] --> M
        R --> I
        R --> L
        R --> L2
    end

    subgraph RC["Oporavak posle pada"]
        X["Pad procesa"] --> MF["Učitaj manifest + validiraj žive SSTable"]
        X --> W["Ponovo primeni važeće WAL zapise iznad high-water granice"]
        MF --> RM["Oporavljeno stanje memorije"]
        W --> RM
    end

    classDef volatile fill:#dbeafe,stroke:#2563eb,color:#0f172a;
    classDef durable fill:#ccfbf1,stroke:#0f766e,color:#0f172a;
    classDef authority fill:#fef3c7,stroke:#d97706,color:#0f172a;
    classDef failure fill:#ffe4e6,stroke:#be123c,color:#0f172a;
    class M,I,RM volatile;
    class A,F,S,L,L2,W durable;
    class MF authority;
    class X failure;
```

*Slika 1 — Upisi u prvom planu postaju trajni u WAL-u pre ulaska u čitljivu memoriju. Pozadinsko održavanje menja fizički prikaz, dok manifest i važeći WAL sufiks pružaju dokaze potrebne posle pada.*

### Kako čitati sliku 1

Posmatrajte tri vremenska toka koja dele skladišne strukture, a ne jednu veliku operaciju koju `PUT` mora završiti pre odgovora:

1. Pratite **Mutaciju u prvom planu** sleva nadesno. Zahtev se prvo kodira u jedan potpun WAL okvir. Tek posle force operacije nad okvirom ista mutacija sme ući u aktivnu MemTable i postati čitljiva. Odgovor o uspehu je poslednji.
2. **Pozadinsko održavanje** je kasniji posao. Rotacija zamrzava trenutnu MemTable i uparuje je sa starim WAL-om koji je još štiti. Flush stvara novu SSTable, a objavljivanje manifesta čini je merodavnom.
3. Pratite **Čitanja** do svake žive generacije. Noviji ključ može biti u aktivnoj memoriji, starija generacija može biti nepromenljiva, a još starije verzije u SSTable tabelama. Čitanje usaglašava kandidate; ne staje na kutiji koja je slučajno nacrtana prva.
4. Pratite **Oporavak posle pada** od trajnih dokaza ka memoriji. Oporavak veruje manifestu za objavljene tabele, a važeći WAL sufiks ponovo izvodi za mutacije koje još nisu pokrivene tim tabelama.
5. Primetite da compaction menja jedan objavljeni skup fajlova drugim bez stvaranja nove korisničke mutacije. Logički rezultat ključ/vrednost mora ostati isti iako se nazivi i raspored fajlova menjaju.

**Ideja ispravnosti.** WAL štiti mutaciju pre nego što postane vidljiva; kasnije SSTable tabele objavljene manifestom mogu preuzeti tu ulogu. Na svakoj granici pada mora postojati bar jedan merodavan trajni prikaz.

**Posledica za implementaciju.** Ne pozivajte flush ili compaction iz klijentskog zahteva samo zato što su strelice povezane. Zahtev duguje samo trajnost WAL-a i objavljivanje u MemTable. Rotacija, flush i compaction mogu biti asinhroni uz sopstvena pravila sinhronizacije.

**Često pogrešno tumačenje.** Strelica iz aktivne u nepromenljivu MemTable ne kopira mutaciju u drugu bazu. Menja ulogu jedne memorijske generacije kako bi nova aktivna generacija prihvatala kasnije upise.

Važan tok mutacije u prvom planu je:

1. kodirati je kao WAL zapis;
2. dodati i sinhronizovati zapis;
3. smestiti je u aktivnu MemTable;
4. vratiti uspeh.

Kasnije, izvan tog pojedinačnog zahteva:

1. aktivna MemTable postaje nepromenljiva kada dostigne limit;
2. nepromenljiva MemTable upisuje se kao SSTable;
3. manifest atomski objavljuje tu SSTable;
4. pokriveni WAL segmenti mogu se obrisati;
5. compaction vremenom spaja više SSTable tabela.

Čitanje može zahtevati pregled više generacija jer novi i stari podaci privremeno žive na različitim mestima. Redni brojevi i tombstone oznake čine da ti izvori izgledaju kao jedna logička baza ključ–vrednost.

## P0.3 Mapa komponenti

| Komponenta | Gde se nalazi | Glavni posao | Šta sama po sebi **ne** dokazuje |
|---|---|---|---|
| Redni broj | U svakoj verziji | Uređuje mutacije bez zidnog vremena. | Ne čini zapis trajnim. |
| WAL | Append-only segment na disku | Rekonstruiše mutacije sa potvrđenim uspehom posle gubitka prolazne memorije. | Običan upis bez sinhronizacije nije garancija trajnosti. |
| Aktivna MemTable | Memorija | Omogućava brzo pronalaženje novijih upisa i drži ključeve uređene. | Sama ne preživljava gubitak procesa. |
| Nepromenljiva MemTable | Memorija | Daje zamrznut, stabilan ulaz za flush. | Zamrzavanje je ne smešta u SSTable. |
| SSTable | Nepromenljiv fajl na disku | Čuva sortiranu grupu verzija u blokovima sa kontrolnim zbirovima. | Samo prisustvo u direktorijumu ne čini je živim podacima. |
| Retki indeks | Memorija i SSTable metapodaci | Preslikava opsege ključeva u kandidatske blokove podataka. | Ne sadrži svaki ključ i nije sekundarni korisnički indeks. |
| Bloom filter | Memorija i SSTable metapodaci | Izbegava mnoga diskovna čitanja sigurno odsutnih ključeva. | Pozitivan rezultat ne dokazuje postojanje ključa. |
| Tombstone | MemTable/WAL/SSTable zapis | Predstavlja verziju koja briše ključ. | Ne sme se odbaciti samo zato što trenutno nije vidljiva živa vrednost. |
| Manifest | Mali trajni fajl metapodataka | Određuje merodavni SSTable skup i flush high-water mark. | Ne sadrži same korisničke vrednosti. |
| Flush | Pozadinski prelaz | Pretvara jednu nepromenljivu MemTable u objavljenu SSTable. | Nije isto što i prinudna sinhronizacija aplikacionog bafera. |
| Compaction | Pozadinski prelaz | Spaja SSTable tabele i uklanja potisnute verzije uz očuvan logički sadržaj. | Nije samo kompresija fajlova i ne obavlja flush novih WAL podataka. |
| Kontrolni zbir | Sačuvani metapodaci integriteta | Otkriva mnoge slučajne izmene bajtova ili nepotpune strukture. | Ne čini bajtove trajnim i obično ih ne može popraviti. |

## P0.4 Verzije i redni brojevi

LSM mehanizam često čuva više zapisa istog korisničkog ključa. To je očekivano, a ne odmah greška.

Primer istorije:

| Redni broj | Zapis |
|---:|---|
| 4 | `PUT(alpha, A1)` |
| 9 | `PUT(alpha, A2)` |
| 12 | `DELETE(alpha)` |
| 18 | `PUT(alpha, A3)` |

Na rednom broju `9`, `GET(alpha)` vraća `A2`. Na broju `12` vraća `NOT_FOUND` jer je tombstone najnovija verzija. Na broju `18` vraća `A3` jer je kasniji put ponovo stvorio ključ.

Verzije mogu biti raspoređene između aktivne MemTable i više SSTable tabela. Mehanizam zato ne pita „Koji fajl deluje najnovije?“, već „Koji važeći zapis ima najveći logički redni broj?“

Zidni časovnici nisu pogodni za ovaj posao. Mogu ići unazad, imati ograničenu rezoluciju i razlikovati se između računara. Kontrolna tačka 1 uspostavlja jednostavan lokalni redosled mutacija; kasnije se dodaju epohe particija i identiteti repliciranih operacija.

## P0.5 Dnevnik prethodnog upisa (WAL)

### Šta je to

**Dnevnik prethodnog upisa (write-ahead log)** jeste append-only zapis nameravanih mutacija baze za potrebe oporavka. „Write-ahead“ znači da trajni zapis dnevnika mora biti završen pre nego što odgovarajuća promena postane vidljiva samo u prolaznoj memoriji.

Ovaj WAL nije isto što i dijagnostički dnevnik aplikacije na standardnom izlazu. Red poput `INFO put alpha succeeded` namenjen je ljudima i praćenju. WAL baze ima verzionisan binarni okvir, ograničene dužine, redni broj, vrstu operacije, bajtove ključa/vrednosti i provere integriteta koje oporavak može deterministički parsirati.

Nije ni Raft dnevnik metapodataka uveden kasnije. WAL lokalne baze štiti mutacije korisničkih podataka jednog mehanizma. Dnevnik kojim upravlja Raft biblioteka repliciraće metapodatke upravljačkog sloja. Jedan ne može zameniti drugi.

Konceptualni zapis:

```text
[protected frame length]
[record version]
[PUT or DELETE]
[sequence]
[key length][value length]
[key bytes][value bytes]
[record checksum]
```

### Zašto se dodaje samo na kraj

Dodavanje čini uobičajenu poziciju upisa predvidljivom i izbegava menjanje mnogih starih diskovnih lokacija. Oporavku daje prirodan redosled: segmenti se čitaju od najstarijeg do najnovijeg, a zapisi od početka do kraja.

WAL je podeljen u **segmente** da bi baza kasnije mogla obrisati staru pokrivenu istoriju. Jedan beskonačno rastući fajl u početku bi bio jednostavan, ali bi čišćenje, izolacija oštećenja i vreme ponovnog pokretanja postajali sve lošiji.

### Zašto dodavanje nije dovoljno

Operativni sistem obično kešira upise u fajlove. Uspešan `write` na nivou jezika znači da je API fajlova prihvatio bajtove, ne nužno da je pređena zahtevana granica trajnog skladišta. Projekat zato zahteva force/sync poziv pre potvrde uspeha.

Posle pada oporavak može naići na:

- potpun važeći okvir → može se ponovo izvesti;
- strogo nepotpun završni okvir → u podržanom modelu otkaza to je torn tail bez potvrđenog uspeha i može se odseći;
- potpun okvir sa nevažećom zaštitom/kontrolnim zbirom → oporavak izričito prijavljuje neuspeh;
- nevažeći okvir iza kog slede dodatni bajtovi → oporavak prijavljuje neuspeh umesto nagađanja gde počinje naredni zapis.

### Šta znači replay

Replay obnavlja prolazno stanje iz već postojećih WAL zapisa. **Ne** dodaje novu WAL kopiju svakog ponovo izvedenog zapisa. To bi uvećavalo dnevnik pri svakom pokretanju i učinilo da sam oporavak menja trajnu istoriju.

## P0.6 Aktivne i nepromenljive MemTable tabele

**MemTable** je uređena mapa u memoriji koja za ključ čuva najnoviji trenutno zadržani zapis u toj memorijskoj generaciji.

Dozvoljena je standardna uređena kolekcija poput Java `TreeMap`, pod dokumentovanim zaključavanjem mehanizma. Ocenjuje se učešće mape u trajnosti, čitanju, rotaciji i oporavku, a ne ponovna implementacija balansiranog stabla pretrage.

Postoji zato što bi čitanje WAL-a za svaki `GET` bilo sporo i nepraktično. WAL je optimizovan za dodavanje i oporavak; MemTable za pronalaženje tokom rada i uređenu iteraciju.

Kontrolna tačka 1 koristi dve uloge:

- **aktivna MemTable:** prihvata nove mutacije;
- **nepromenljiva MemTable:** zamrznuta je i može se čitati, ali više ne menjati.

Zašto uopšte zamrzavati? SSTable pisač mora obilaziti stabilan sortiran ulaz. Ako bi upisi menjali istu mapu dok flush računa blokove, indeksne stavke, kontrolne zbirove i high-water mark, izlaz bi mogao opisati mešavinu koja nikada nije postojala.

Prelaz je zato:

```text
active generation + active WAL
              |
              | rotate
              v
immutable generation + old WAL     new active generation + new WAL
              |
              | flush and publish
              v
         published SSTable
```

MemTable je prolazna, ali njene mutacije sa potvrđenim uspehom ne štiti memorija, već njen sinhronizovani WAL. Stari WAL nepromenljive tabele ostaje potreban dok manifest ne objavi SSTable koja pokriva tu generaciju.

## P0.7 SSTable tabele

### Značenje naziva

**SSTable** obično znači **Sorted String Table**, iako projekat čuva bajtovske vrednosti i eksplicitne metapodatke, a ne samo stringove. Važna svojstva su:

- stavke su sortirane po ključu;
- fajl je nepromenljiv posle objavljivanja;
- podeljen je u ograničene blokove podataka sa kontrolnim zbirovima;
- metapodaci lociraju blokove bez obilaska celog fajla;
- sadrži verzije zapisa i tombstone oznake, a ne samo žive vrednosti.

### Zašto sortiranje pomaže

Sortiranje omogućava:

- binarnu pretragu retkog indeksa;
- efikasnu uređenu iteraciju kroz opseg;
- spajanje više fajlova kao tokova tokom `SCAN` i compaction postupka;
- sekvencijalno stvaranje iz uređene MemTable.

### Zašto nepromenljivost pomaže

Posle objavljivanja SSTable se nikada ne menja. Za promenu fizičke organizacije mehanizam piše nov fajl i atomski menja manifest.

Tako je lakše razumeti konkurentnost i oporavak:

- čitaoci koji drže stari pogled na fajl ne vide izmene na mestu;
- pad ne može ostaviti objavljenu tabelu napola ažuriranu compaction postupkom;
- kontrolni zbirovi ostaju vezani za fiksne bajtove;
- manifest može preći sa starog potpunog skupa na novi potpuni skup.

### Pojednostavljena fizička slika

```mermaid
flowchart LR
    Q["GET(echo)"] --> R["Provera opsega"]
    R --> B["Bloom filter"]
    B -->|"sigurno odsutan"| N["Preskoči ovu tabelu"]
    B -->|"možda prisutan"| I["Pretraga retkog indeksa"]
    I --> D["Pročitaj jedan kandidat za blok podataka"]
    D --> V["Proveri kontrolnu sumu bloka"]
    V --> E["Tačno poređenje ključa"]

    subgraph FILE["Jedna nepromenljiva SSTable"]
        H["Zaglavlje"]
        D0["Blok podataka 0: alpha … charlie"]
        D1["Blok podataka 1: delta … foxtrot"]
        D2["Blok podataka 2: gamma … omega"]
        SI["Retki indeks: prvi ključ → offset/dužina"]
        BF["Bloom filter"]
        FT["Footer: offset-i oblasti + kontrolna suma"]
    end

    B -. "čita" .-> BF
    I -. "bira" .-> SI
    D -. "ograničeno čitanje" .-> D1
    FT -. "pronalazi metapodatke" .-> SI
    FT -. "pronalazi metapodatke" .-> BF

    classDef durable fill:#ccfbf1,stroke:#0f766e,color:#0f172a;
    classDef index fill:#fef3c7,stroke:#d97706,color:#0f172a;
    classDef read fill:#dbeafe,stroke:#2563eb,color:#0f172a;
    class H,D0,D1,D2,FT durable;
    class SI,BF index;
    class Q,R,B,I,D,V,E read;
```

*Slika 2 — Footer locira metapodatke tabele; Bloom filter i retki indeks sužavaju posao; samo ograničeno čitanje bloka sa proverenim kontrolnim zbirom i tačno poređenje ključa daju kandidatski zapis. Precizan raspored bajtova propisan je u odeljku 17.*

### Kako čitati sliku 2

Gornji red prikazuje tok odluka za `GET(echo)`; donji okvir je SSTable koja se proverava. Čitajte ovim redom:

1. Provera opsega poredi `echo` sa najmanjim i najvećim ključem tabele. Ako je van intervala, tabela ga ne može sadržati.
2. Bloom filter govori samo da je ključ **sigurno odsutan** ili **možda prisutan**. Negativan odgovor bezbedno preskače tabelu. Pozitivan samo dozvoljava nastavak.
3. Retki indeks određuje jedan blok podataka čiji interval ključeva može sadržati `echo`. Nema stavku za svaki korisnički ključ.
4. Čitač izvršava jedno ograničeno čitanje sačuvanim pomerajem i dužinom, proverava kontrolni zbir bloka, pa tek onda pretražuje dekodirane zapise.
5. Tačno poređenje ključa određuje ima li ova SSTable kandidata. Kandidat se i dalje poredi sa verzijama iz MemTable i drugih SSTable tabela.

Isprekidane strelice označavaju pristup metapodacima, a ne redosled izgradnje fajla. Footer omogućava pronalaženje oblasti retkog indeksa i Bloom filtera bez skeniranja celog fajla.

**Ideja ispravnosti.** Bloom filter i indeks mogu smanjiti I/O, ali nijedan nije dokaz da vrednost postoji. Samo proveren zapis sa tačnim ključem sme se vratiti kao kandidat.

**Posledica za implementaciju.** Proveriti pomeraje, dužine, kontrolne zbirove i granice zapisa pre alokacije ili pozicioniranja. Oštećen kandidatski blok je greška skladišta; nikada se ne sme pretvoriti u `NOT_FOUND`.

**Često pogrešno tumačenje.** Lažno pozitivan rezultat Bloom filtera je normalan i košta samo jedno čitanje bloka. Lažno negativan rezultat sakrio bi stvarne podatke i predstavlja grešku ispravnosti.

Više SSTable tabela može sadržati verzije istog ključa. Zato je SSTable jedan nepromenljiv izvor, a ne izdvojena minijaturna baza čije prvo podudaranje automatski pobeđuje.

## P0.8 Retki indeksi

Indeks odgovara na pitanje „Gde da tražim?“ Obavezni **retki indeks (sparse index)** čuva jednu stavku po bloku podataka, umesto po ključu.

Za prethodna tri bloka indeks može sadržati:

| Prvi ključ | Pomeraj bloka | Dužina bloka |
|---|---:|---:|
| `alpha` | 128 | 4010 |
| `delta` | 4138 | 3988 |
| `gamma` | 8126 | 2760 |

Za pronalaženje `echo`, čitač binarno pretražuje indeks tražeći poslednji prvi ključ koji nije veći od `echo`. To je `delta`, pa je kandidat samo blok podataka 1. Čitač učitava taj ograničeni blok, proverava kontrolni zbir i pretražuje njegov sadržaj.

Indeks je redak jer `beta`, `charlie`, `echo` i drugi pojedinačni ključevi nemaju sopstvene indeksne stavke. Zato je indeks u memoriji mnogo manji od kompletnog skupa podataka.

To nije ni relacioni sekundarni indeks. Ne omogućava klijentu upit „sve vrednosti čiji kupac ima 30 godina“. To je interni fizički indeks nad redosledom primarnih ključeva jedne SSTable.

## P0.9 Bloom filteri

### Na koje pitanje odgovaraju

Bloom filter je kompaktna probabilistička struktura za proveru pripadnosti skupu. U ovom projektu svaka SSTable ima Bloom filter koji odgovara:

> Da li bi ovaj ključ mogao biti prisutan u ovoj SSTable?

Dva moguća odgovora nisu simetrična:

- **sigurno nije prisutan**;
- **možda je prisutan**.

Ispravna implementacija nema lažno negativne rezultate: kada se proverava sačuvan ključ, filter nikada ne sme reći „sigurno odsutan“. Lažno pozitivni rezultati su dozvoljeni: za odsutan ključ filter može reći „možda prisutan“, što izaziva jedno nepotrebno pretraživanje bloka.

### Osnovna konstrukcija

1. Alocirati niz od `m` bitova, početno postavljenih na nulu.
2. Za svaki umetnuti ključ izabrati `k` determinističkih bit-pozicija izvedenih heširanjem.
3. Postaviti svih `k` pozicija na jedan.
4. Pri proveri ključa ponovo izračunati iste pozicije.
5. Ako je bilo koji izabrani bit nula, ključ sigurno nije umetnut.
6. Ako su svi jedan, ključ možda jeste umetnut, ili su drugi ključevi slučajno postavili te bitove.

Mali konceptualni primer:

```text
bits: 0 0 0 0 0 0 0 0 0 0 0 0

insert alpha -> positions 1, 5, 9
bits: 0 1 0 0 0 1 0 0 0 1 0 0

query beta -> positions 1, 4, 9
position 4 is zero -> beta is definitely absent
```

Stvarne implementacije koriste veći niz bitova i mogu izvesti više probnih pozicija iz dva osnovna hash-a, na primer `h1 + i*h2`, umesto računanja sedam nezavisnih skupih hash funkcija.

Približna verovatnoća lažno pozitivnog rezultata je:

\[
p \approx \left(1-e^{-kn/m}\right)^k
\]

gde je `n` broj umetnutih ključeva, `m` broj bitova, a `k` broj proba. Oko 10 bitova po ključu i 7 proba daju teorijsku verovatnoću manju od 1% uz odgovarajuće heširanje; deterministička granica od 5% u kontrolnoj tački ostavlja prostor za razlike implementacije i uzorka.

Formula služi objašnjenju. Studenti ne moraju da je izvode tokom implementacije ili odbrane. Konkretno osnovno pravilo dimenzionisanja dato je u odeljku 17.5.

### Važna pravila

- Bloom filter proverava se tek posle odbacivanja na osnovu opsega tabele, a pre čitanja bloka podataka.
- Negativan rezultat preskače blok podataka te tabele.
- Pozitivan rezultat i dalje zahteva pretragu indeksa, proveru kontrolnog zbira bloka i tačno poređenje ključa.
- Umetnuti su i ključevi sa tombstone oznakama. Njihovo izostavljanje moglo bi lažno negativnim rezultatom preskočiti najnovije brisanje i otkriti stariju vrednost.
- Filter može poboljšati performanse, ali ispravnost i dalje određuju redni brojevi verzija i pravila tombstone oznaka.

## P0.10 Tombstone oznake

**Tombstone** je zapis „ovaj ključ je obrisan počev od rednog broja X“. Nije samo odsustvo vrednosti.

Pretpostavimo da SSTable 2 sadrži:

```text
alpha @ 10 = A
```

Klijent zatim briše `alpha` na rednom broju `20`. Mehanizam tokom klijentskog zahteva ne može pronaći i izbrisati svaku stariju nepromenljivu kopiju. Umesto toga čuva:

```text
alpha @ 20 = DELETE
```

Čitanja porede dve verzije, utvrđuju da broj `20` pobeđuje i vraćaju `NOT_FOUND`.

Ako bi compaction neoprezno uklonio tombstone dok SSTable 2 ostaje mogući izvor, `alpha @ 10 = A` ponovo bi postalo vidljivo. To se naziva **oživljavanje obrisanih podataka (resurrection)**. Produkcioni sistemi mogu uklanjati zastarele tombstone oznake tek kada dokažu da se nijedna starija verzija ne može vratiti iz bilo kog relevantnog izvora ili replike. Kontrolna tačka 1 ih namerno zadržava.

## P0.11 Manifest

Manifest je mali trajni katalog objavljenih SSTable tabela baze. Odgovara na pitanja:

- Koji SSTable fajlovi pripadaju trenutnom stanju baze?
- Koja je trenutna generacija manifesta?
- Koji ID tabele sme sledeći da se dodeli?
- Do kog rednog broja mutacije su WAL efekti ugrađeni u objavljene SSTable tabele?

Ključno pravilo je:

> Važeći SSTable fajl nije živ samo zato što postoji. Postaje živ tek kada ga trenutni važeći manifest navodi.

Zašto? Pad se može dogoditi kada flush ili compaction završi i preimenuje izlaz, ali pre objavljivanja metapodataka. Oporavak nalazi potpuno ispravan konačni `.sst` fajl uz stari manifest. Manifest određuje da je staro stanje merodavno, pa je novi fajl orphan i može se ukloniti.

Sam manifest zamenjuje se upisom potpune privremene sledeće verzije, njenom sinhronizacijom, atomskim preimenovanjem i sinhronizacijom roditeljskog direktorijuma. Stari ulazni fajlovi brišu se tek kada je objavljivanje trajno.

## P0.12 Flush i compaction su različiti

Obe operacije stvaraju SSTable tabele, ali rešavaju različite probleme.

```mermaid
flowchart TB
    subgraph FL["FLUSH — prebaci jednu generaciju memorije na disk"]
        IM["Nepromenljiva MemTable"]
        OW["Stari WAL je i dalje štiti"]
        IM --> FS["Izgradi novu SSTable + izvrši force"]
        OW -. "zadržan do objavljivanja" .-> FM
        FS --> FM["Objavi sledeći manifest"]
        FM --> FO["Nova SSTable je merodavna"]
        FO --> FH["Pomeri flushedThroughSequence"]
        FH --> FD["Obriši samo pokrivene WAL segmente"]
    end

    subgraph CP["COMPACTION — reorganizuj objavljene fajlove na disku"]
        A["Objavljena SSTable A"] --> KM["K-struko spajanje"]
        B["Objavljena SSTable B"] --> KM
        C["Objavljena SSTable C"] --> KM
        KM --> CO["Zadrži najveći redni broj po ključu\ni sačuvaj tombstone zapise"]
        CO --> CS["Izgradi zamensku SSTable + izvrši force"]
        CS --> CM["Objavi manifest usklađen sa najnovijim stanjem"]
        CM --> CD["Obriši izabrane ulaze kada čitaoci završe"]
    end

    FH --> SAME["Logički rezultat ključ/vrednost je nepromenjen"]
    CM --> SAME
    CM --> UNCHANGED["Flush high-water je nepromenjen"]

    classDef volatile fill:#dbeafe,stroke:#2563eb,color:#0f172a;
    classDef durable fill:#ccfbf1,stroke:#0f766e,color:#0f172a;
    classDef authority fill:#fef3c7,stroke:#d97706,color:#0f172a;
    class IM volatile;
    class OW,FS,FO,A,B,C,CS durable;
    class FM,FH,CM authority;
```

*Slika 3 — Flush prenosi odgovornost za trajnost jedne memorijske generacije sa njenog WAL-a na SSTable objavljenu manifestom i pomera flush high-water mark. Compaction zamenjuje već objavljene SSTable tabele i ne menja tu granicu.*

### Kako čitati sliku 3

Dve kolone namerno počinju različitim izvorima:

1. U koloni **flush**, nepromenljiva MemTable još zavisi od starog WAL-a. Mehanizam piše SSTable kandidata i izvršava force, pa objavljuje novi manifest. Tek objavljivanje čini SSTable živom.
2. Posle objavljivanja `flushedThroughSequence` manifesta sme se pomeriti kroz tu memorijsku generaciju. WAL segment može se brisati samo kada objavljeni prefiks pokriva svaku mutaciju koju segment štiti.
3. U koloni **compaction** svi ulazi već su objavljene SSTable tabele. k-way merge grupiše jednake ključeve, zadržava verziju najvećeg rednog broja i — prema CP1 pravilima — zadržava pobednički tombstone.
4. Zamenska tabela upisuje se i prinudno sinhronizuje pre nego što manifest preračunat nad najnovijim stanjem zameni stari ulazni skup novim izlaznim.
5. Stari compaction ulazi brišu se tek posle objavljivanja i kada ih oslobode čitaoci koji su zabeležili stari pogled.

Oba toka daju istu logičku garanciju: održavanje sme promeniti gde zapisi žive, ali ne i značenje `GET` i `SCAN`.

**Ideja ispravnosti.** Flush menja trajnog zaštitnika memorijske generacije, pa sme pomeriti granicu pokrivenosti WAL-a. Compaction reorganizuje podatke čiju trajnost već obezbeđuju objavljene SSTable tabele, pa tu granicu ne sme pomerati.

**Posledica za implementaciju.** Implementirati flush i compaction kao zasebne prelaze stanja čak i kada dele SSTable pisač. Naročito ne brisati stari WAL ili compaction ulaz samo zato što je zamenski fajl preimenovan; objavljivanje manifesta već mora biti trajno.

**Često pogrešno tumačenje.** „SSTable fajl postoji“ i „SSTable je živa“ nisu isto. Potpun izlaz koji manifest ne navodi posle pada jeste orphan.

| Svojstvo | Flush | Compaction |
|---|---|---|
| Ulaz | Jedna nepromenljiva MemTable. | Dve ili više objavljenih SSTable tabela. |
| Zašto se izvršava | Memorijska generacija mora preći u nepromenljiv prikaz na disku. | Previše fajlova/verzija čini čitanje i skladištenje neefikasnim. |
| Izlaz | Nova SSTable koja predstavlja tu memorijsku generaciju. | Nova SSTable koja predstavlja izabrane ulazne fajlove posle razrešavanja verzija. |
| Odnos prema WAL-u | Pomera granicu objavljenog prefiksa mutacija `flushedThroughSequence`; pokriveni WAL kasnije se može obrisati. | Ne uključuje novu WAL generaciju i zato samostalno ne pomera flush high-water mark. |
| Rad sa verzijama | Piše jedan zadržani zapis po ključu prisutan u toj nepromenljivoj generaciji. | Bira zapis najvećeg rednog broja za svaki ključ kroz izabrane tabele. |
| Tombstone u CP1 | Upisuje se kao i ostali zapisi. | Zadržava se u izlazu. |
| Logički rezultat | Ne sme menjati vidljiv sadržaj ključ/vrednost. | Ne sme menjati vidljiv sadržaj ključ/vrednost. |

Reč „flush“ ima više značenja u sistemskom programiranju. U ovom dokumentu:

- pražnjenje bafera jezika prenosi bajtove ka interfejsu fajlova operativnog sistema;
- force/sync fajla prelazi podržanu granicu trajnog skladišta;
- **LSM flush** gradi i objavljuje SSTable iz nepromenljive MemTable.

To su tri zasebne radnje.

## P0.13 Trajnost, integritet i atomskost su različiti

Ovi mehanizmi rešavaju različita pitanja otkaza:

| Mehanizam | Na koje pitanje pomaže da odgovorimo |
|---|---|
| Dužine i verzionisani okviri | Može li čitač bezbedno locirati i protumačiti predviđenu strukturu? |
| Kontrolni zbir | Da li su ovo isti bajtovi za koje je pisač izračunao kontrolni zbir? |
| Upis u fajl | Da li je API fajlova prihvatio bajtove? |
| Pražnjenje aplikacionog bafera | Da li su baferovani bajtovi izvršnog okruženja predati API-ju fajlova operativnog sistema? |
| File force/sync | Da li je operacija prešla podržanu granicu trajnog skladišta? |
| Atomsko preimenovanje | Da li naziv upućuje na potpun stari ili potpun novi objekat, umesto delimično prepisanog? |
| Sinhronizacija direktorijuma | Da li je promena prostora imena nastala preimenovanjem/brisanjem prinudno sinhronizovana prema obaveznom modelu sistema fajlova? |
| WAL | Može li se rekonstruisati prolazno stanje mutacija? |
| Manifest | Koji potpuni skup nepromenljivih fajlova je merodavan? |

Kontrolni zbir nije rezervna kopija i ne čini upis trajnim. Sync ne govori oporavku koja SSTable koju manifest ne navodi treba da bude živa. Atomsko preimenovanje ne pomaže ako fajl nije potpuno upisan i prinudno sinhronizovan. Ispravnost proizlazi iz redosleda i kombinacije tih mehanizama.

## P0.14 Oporavak na jednoj stranici

Posle pada procesa memorija nestaje, ali trajni volumen ostaje. Oporavak konceptualno radi sledeće:

1. sprečava drugi proces da koristi isti volumen;
2. učitava manifest kao merodavan izvor;
3. proverava svaku SSTable koju on navodi;
4. uklanja privremene i nepridružene izlazne tabele;
5. proverava WAL segmente redom;
6. odseca samo dozvoljeni nepotpuni završni WAL okvir;
7. ponovo izvodi važeće zapise iznad flush high-water mark manifesta;
8. smešta rekonstruisano stanje u oporavljenu nepromenljivu MemTable;
9. stvara i sinhronizuje nov WAL uparen sa praznom aktivnom MemTable;
10. postaje spreman tek kada je celo stanje bezbedno za obradu zahteva.

Oporavak nije vraćanje rezervne kopije niti poziv na nagađanje. Ako je obavezan potpun objekat oštećen, a lokalni mehanizam nema drugu pouzdanu kopiju, bezbedan ishod je `FAILED`, a ne naizgled zdrava baza kojoj prećutno nedostaju podaci.

## P0.15 Kako četiri API operacije koriste ove delove

```mermaid
flowchart TB
    A["Aktivna MemTable\nalpha@42 = A3\nbeta@44 = DELETE"] --> M["Grupiši kandidate po ključu\ni izaberi najveći redni broj"]
    I["Nepromenljiva MemTable\nalpha@35 = DELETE\ngamma@36 = G"] --> M
    S11["SSTable 11\nalpha@30 = A2\nbeta@31 = B"] --> M
    S7["SSTable 7\nalpha@10 = A1\ndelta@12 = D"] --> M

    M --> GA["GET(alpha) → A3"]
    M --> GB["GET(beta) → NOT_FOUND"]
    M --> SC["SCAN[alpha, omega)\n(alpha,A3), (delta,D), (gamma,G)"]

    T["ID tabele i mesto izvora ne određuju svežinu"] -.-> M
    O["Bloom filteri i retki indeksi samo pronalaze kandidate"] -.-> M

    classDef volatile fill:#dbeafe,stroke:#2563eb,color:#0f172a;
    classDef durable fill:#ccfbf1,stroke:#0f766e,color:#0f172a;
    classDef resolve fill:#fef3c7,stroke:#d97706,color:#0f172a;
    class A,I volatile;
    class S11,S7 durable;
    class M resolve;
```

*Slika 4 — Čitanja usaglašavaju kandidate svih izvora jednog zabeleženog pogleda. Pobeđuje najveći redni broj mutacije; pobednički tombstone daje `NOT_FOUND` i izostavlja se iz scan izlaza. Lokacija izvora i ID tabele nikada ne određuju svežinu.*

### Kako čitati sliku 4

Svaki levi izvor interno je sortiran, ali isti korisnički ključ može biti u više izvora. Središnja kutija razrešava logičke verzije:

1. Zabeležiti jedan stabilan pogled za čitanje sa aktivnom MemTable, eventualnom nepromenljivom MemTable i trenutno objavljenim SSTable skupom.
2. Za svaki traženi ključ sakupiti sve kandidate pronađene u tom pogledu. Bloom filteri i retki indeksi samo pojeftinjuju pretragu.
3. Porediti kandidate prema rednom broju mutacije. Za `alpha` postoje brojevi 42, 35, 30 i 10, pa pobeđuje `alpha@42 = A3`, iako je druga verzija u tabeli drugačijeg ID-ja.
4. Protumačiti vrstu pobedničkog zapisa. Za `beta`, tombstone sa brojem 44 pobeđuje `B` sa brojem 31, pa `GET(beta)` vraća `NOT_FOUND`.
5. Scan isto razrešavanje obavlja za svaki ključ, uklanja ključeve sa pobedničkim tombstone zapisom i emituje ostale ključeve rastuće.

**Ideja ispravnosti.** Redni brojevi daju jedan redosled svežine nezavisan od lokacije skladištenja. Prenos zapisa iz memorije na disk ne sme ga učiniti starijim ili novijim.

**Posledica za implementaciju.** Čitanje pojedinačnog ključa može sakupiti mali skup kandidata, dok scan obično koristi red sa prioritetom nad sortiranim iteratorima. U oba slučaja grupisati sve jednake ključeve pre izbora pobednika; emitovanje prve pronađene kopije može oživeti obrisane ili zastarele podatke.

**Često pogrešno tumačenje.** Veći SSTable ID ne znači noviji zapis. ID-jevi tabela identifikuju fizičke fajlove; redni brojevi mutacija uređuju logičke verzije.

### `PUT`

Dodati i sinhronizovati `PUT` WAL zapis, primeniti njegov broj/vrednost na aktivnu MemTable, pa potvrditi uspeh.

### `DELETE`

Dodati i sinhronizovati `DELETE` WAL zapis, primeniti tombstone na aktivnu MemTable, pa potvrditi uspeh. Sledi isti put trajnosti kao vrednost.

### `GET`

Pronaći kandidatske verzije u aktivnoj i nepromenljivoj memoriji i relevantnim SSTable tabelama. Metapodaci opsega, Bloom filteri i retki indeksi SSTable smanjuju I/O. Pobeđuje kandidat najvećeg rednog broja; pobednički tombstone znači `NOT_FOUND`.

### `SCAN`

Otvoriti sortirane iteratore nad stabilnim pogledom svih relevantnih izvora. k-way merge-om grupisati sve verzije svakog ključa, izabrati najveći redni broj, potisnuti tombstone oznake i emitovati žive rezultate redosledom ključeva.

## P0.16 Kompletan primer

Počnite praznom bazom čiji je sledeći redni broj `1`.

### Faza A — noviji upisi

1. `PUT(alpha,A1)` dobija redni broj `1`: prvo WAL sync, pa aktivna MemTable.
2. `PUT(beta,B1)` dobija broj `2`: isti redosled.
3. `GET(alpha)` čita aktivnu MemTable i vraća `A1`.

Sada WAL štiti korisniku vidljive vrednosti, a MemTable omogućava brza čitanja.

### Faza B — rotacija i flush

1. Aktivna MemTable dostiže konfigurisani prag.
2. Stvara se i sinhronizuje nov WAL.
3. Stara MemTable postaje nepromenljiva; nova aktivna MemTable koristi novi WAL.
4. Flush upisuje brojeve `1–2` u SSTable 1, uključujući indeks i Bloom filter.
5. Fajl se sinhronizuje i preimenuje; manifest ga objavljuje i postavlja `flushedThroughSequence = 2`.
6. Tek sada stari pokriveni WAL sme da se obriše.

Logičke vrednosti se nisu promenile. Njihov merodavni trajni prikaz prešao je sa starog WAL-a i memorije na SSTable koju manifest navodi.

### Faza C — novije verzije

1. `PUT(alpha,A2)` dobija broj `3` u novoj WAL/MemTable generaciji.
2. `DELETE(beta)` dobija broj `4` kao tombstone.
3. `GET(alpha)` poredi `alpha @ 3` sa starim `alpha @ 1` i vraća `A2`.
4. `GET(beta)` poredi tombstone `beta @ 4` sa starom vrednošću `beta @ 2` i vraća `NOT_FOUND`.

Ako proces sada padne, oporavak čita SSTable 1 preko manifesta i ponovo izvodi WAL zapise `3–4` jer su iznad high-water mark `2`.

### Faza D — kasniji flush i compaction

Pošto brojevi `3–4` prođu flush u SSTable 2, compaction može spojiti SSTable 1 i 2. Izlaz zadržava:

```text
alpha @ 3 = A2
beta  @ 4 = DELETE
```

Stare potisnute verzije `alpha @ 1` i `beta @ 2` nestaju iz izabrane fizičke istorije. Tombstone ostaje, pa `beta` ne može oživeti.

## P0.17 Česte zablude

| Zabluda | Ispravno razumevanje |
|---|---|
| „WAL je samo naš JSON aplikacioni dnevnik.“ | To je strogi format oporavka sa tačnim bajtovima mutacije i okvirima za proveru integriteta. |
| „Uspešan `write` znači trajno.“ | Obavezni sync/force mora uspeti pre potvrde uspeha. |
| „MemTable je keš, pa njen gubitak nije problem.“ | Njen sadržaj sa potvrđenim uspehom oporavljiv je samo zato što je WAL prethodno sinhronizovan. |
| „Nepromenljiva MemTable već je na disku.“ | To je zamrznuta memorija koja čeka flush. |
| „SSTable znači jednu SQL tabelu.“ | To je jedan interni nepromenljiv sortiran fajl sa verzijama ključeva. |
| „Najnoviji naziv fajla sadrži najnoviju vrednost.“ | Redni broj zapisa određuje najnoviju verziju, a ne naziv fajla ili ID tabele. |
| „Pozitivan Bloom rezultat znači da ključ postoji.“ | Znači samo „možda“; precizna proverena pretraga i dalje je obavezna. |
| „Bloom filter ponekad sme propustiti sačuvan ključ.“ | Lažno negativni rezultati su greške ispravnosti, a ne prihvaćena verovatnoća. |
| „DELETE odmah uklanja svaku staru kopiju.“ | Dodaje noviji tombstone koji skriva starije nepromenljive verzije. |
| „Važeći `.sst` fajl pronađen pri pokretanju treba učitati.“ | Samo trenutni važeći manifest objavljuje SSTable. |
| „Flush i compaction su isto.“ | Flush prenosi nepromenljivu memorijsku generaciju na disk; compaction reorganizuje objavljene diskovne fajlove. |
| „Kontrolni zbir popravlja oštećenje.“ | Otkriva ga; bez druge pouzdane kopije bezbedan postupak može biti prijava neuspeha. |
| „Oporavak treba da spase što više.“ | Mora očuvati obećanu semantiku; prećutan gubitak podataka pri pokušaju spasavanja gori je od izričitog neuspeha. |

## P0.18 Predlog vežbe na papiru pre predavanja

Pre koda nacrtajte tri kolone **WAL**, **Memorija** i **Objavljene SSTable tabele**. Ručno pratite niz:

1. `PUT(a,1)`;
2. `PUT(b,2)`;
3. pad posle WAL sync-a za `PUT(a,3)`, ali pre primene u MemTable;
4. ponovno pokretanje i oporavak;
5. rotacija i pad posle SSTable preimenovanja, a pre objavljivanja manifesta;
6. ponovno pokretanje, uspešan flush i brisanje `b`;
7. stvaranje još jedne SSTable i compaction.

Na svakoj strelici odgovorite:

- Šta bi vratili `GET(a)` i `GET(b)`?
- Koja mutacija je dobila potvrdu uspeha, a koja nije dobila odgovor?
- Koji trajni objekat trenutno štiti svaku mutaciju sa potvrđenim uspehom?
- Koji skup fajlova manifest objavljuje?
- Koji fajlovi su privremeni ili nepridruženi?
- Šta bi oporavak ponovo izveo?

Ako tim to ume da odgovori pre implementacije, većina kasnijeg koda imaće jasnu svrhu, umesto da deluje kao niz nepovezanih operacija nad fajlovima.

---

# Deo I — zadatak i ugovor sistema

## 1. Cilj zadatka

Napravite trajnu bazu podataka ključ–vrednost na jednom čvoru, čiji je mehanizam skladištenja zasnovan na strukturi Log-Structured Merge tree.

Na kraju ove kontrolne tačke baza mora da:

- potvrdi mutaciju tek kada je ona trajno sačuvana;
- oporavi sve potvrđene mutacije posle naglog pada procesa;
- nikada ne vrati delimično upisanu vrednost;
- podržava čitanje pojedinačnog ključa i uređeno pretraživanje opsega;
- pretvara stanje iz memorije u nepromenljive SSTable fajlove;
- koristi retki indeks i Bloom filter pri traženju pojedinačnog ključa;
- sažima nepromenljive fajlove bez promene sadržaja baze vidljivog korisniku;
- otkriva oštećenje podataka umesto da neprimetno izmišlja ili gubi podatke;
- izlaže dovoljno informacija o stanju da se svaki važan prelaz može objasniti i testirati.

Glavni cilj je ispravnost u prisustvu otkaza, a ne propusna moć. Jednostavna implementacija sa jasno obrazloženim redosledom mutacija ima prednost nad optimizacijom čije ponašanje pri otkazu tim ne ume da objasni.

## 2. Šta se ponovo koristi kasnije

Sledeće komponente moraju biti projektovane kao moduli za ponovnu upotrebu, a ne kao kod HTTP handlera:

- WAL writer i reader;
- aktivne i nepromenljive MemTable;
- SSTable writer, reader, retki indeks i Bloom filter;
- upravljač manifestom;
- upravljač operacijama flush i compaction;
- postupak oporavka;
- lokalne operacije `PUT`, `GET`, `DELETE` i `SCAN`;
- statistike skladišta i alati za pregled fajlova.

U kontrolnim tačkama 2 i 3 oko ovog lokalnog mehanizma biće dodati mrežna komunikacija, rutiranje particija, replikacija i metapodaci upravljačkog sloja. Te distribuirane funkcije izričito su van opsega ovog zadatka.

### 2.1 Granica ponovne upotrebe

Mehanizam iz Checkpoint 1 upravlja jednim uređenim prostorom ključeva. Režim standalone mapira taj prostor na sintetičku particiju `0`, sa epohom `0`, ali jezgro skladištenja ne sme u svojim WAL/SSTable algoritmima da ima ugrađena HTTP pravila rutiranja, nazive Docker servisa, heširanje ili pravila izbora lidera.

Jezgro treba da izloži interni interfejs ekvivalentan operacijama mutacije, čitanja pojedinačnog ključa, čitanja opsega, flush, compaction, statusa i oporavka, uz direktorijum podataka zadat konfiguracijom. Kasniji storage čvor može da napravi instance ovog mehanizma ili da mu razdvoji prostore imena za particije koje čuva. Checkpoint 2 će definisati dodatnu epohu particije i identitet operacije replikacije; ova kontrolna tačka ne sme prerano izmišljati ta pravila, niti njihovu kasniju integraciju usloviti prepisivanjem algoritama za trajno čuvanje.

## 3. Obavezni profil izvršavanja

Checkpoint 1 pokreće se kroz Docker Compose profil `standalone`, definisan u dokumentu File 01, odeljak 16.4.

- Pokreće se jedan proces baze.
- Njegov trajni direktorijum montiran je na `/var/lib/dlsm`.
- Javni i administrativni HTTP interfejsi prate zajednički API projekta.
- Nema Raft procesa, rutera particija, protokola replika ni distribuiranih metapodataka.
- Svi važeći ključevi pripadaju lokalnom mehanizmu.
- Test može da zaustavi proces signalom `SIGKILL` i pokrene nov proces nad istim volumenom.

Uredno gašenje mora da radi, ali ono nije mehanizam za obezbeđivanje trajnosti. Testovi će prvenstveno koristiti nagli prekid.

Granica trajnosti koja se ocenjuje jeste ugovor operativnog sistema o trajnom skladištenju, dostupan kroz obavezne force/sync pozive na montiranom lokalnom sistemu fajlova. Nestanak napajanja hosta nakon što uređaj netačno prijavi uspešan flush, neispravan firmware skladišta i gubitak celog volumena ostaju van podržanog modela otkaza.

## 4. Vidljiva semantika podataka

Lokalni mehanizam implementira:

- `PUT(key, value)`: ubacivanje ili zamenu trenutne vrednosti;
- `GET(key)`: vraćanje trenutne vrednosti ili `NOT_FOUND`;
- `DELETE(key)`: stvaranje tombstone zapisa za ključ;
- `SCAN(startInclusive, endExclusive, limit)`: vraćanje živih zapisa u rastućem redosledu ključeva.

Dodatna pravila:

- Za ključeve važe ograničenja iz dokumenta File 01, odeljak 18.1.
- Vrednosti su proizvoljni nizovi bajtova koji se kroz JSON prenose u Base64 obliku.
- Prazna vrednost razlikuje se od nepostojećeg ključa.
- Brisanje nepostojećeg ključa uspeva i ostavlja tombstone.
- `SCAN` koristi poluotvoreni interval `[startInclusive, endExclusive)`.
- Rezultat sadrži najviše `limit` živih zapisa.
- Nema transakcija nad više ključeva.
- Fizičko vreme ne sme odlučivati koja je verzija novija.

## 5. Ugovor o konzistentnosti

Standalone mehanizam obezbeđuje:

- **linearizabilne operacije** za `PUT`, `GET` i `DELETE`;
- **jedan lokalni snapshot** za svaki `SCAN`;
- čitanje sopstvenih upisa (read-your-writes) nakon uspešnog odgovora na mutaciju;
- oporavak svake potvrđene mutacije nakon pada.

Jednostavna implementacija može da drži read lock, referencu na snapshot ili ekvivalentan stabilan pogled tokom čitavog skeniranja. Konkretna strategija zaključavanja je **TEAM CHOICE**, ali skeniranje ne sme spajati nemoguću mešavinu stanja.

### 5.1 Konzistentnost kroz konkretan vremenski tok

**Linearizabilno** ne znači „operacije se dešavaju u istoj CPU instrukciji“. To znači da se njihovo spolja vidljivo ponašanje može objasniti kao da je svaka stupila na snagu u jednom trenutku unutar intervala svog zahteva i odgovora.

- `PUT` ili `DELETE` linearizuje se pri uspešnom WAL force pozivu. Čitanja su sinhronizovana tako da nijedno ne može da prođe kroz kratak interni interval između tog force poziva i objavljivanja u MemTable.
- `GET` se linearizuje dok drži ili preuzima stabilan pogled na mehanizam i pronalazi najveći redni broj za svoj ključ.
- `SCAN` preuzima jedan lokalni pogled i vraća tačno ono što bi njegovo spajanje proizvelo iz tog pogleda. To nije transakcija sa više operacija i ne rezerviše to stanje posle odgovora.
- „Read-your-writes“ pretpostavlja da posle toga ne pobedi neka kasnija ili konkurentna mutacija. Ako drugi klijent konkurentno obriše ključ, a to brisanje se linearizuje kasnije, naredno čitanje ispravno vidi brisanje.

Primer: pisac W izvršava force za `PUT(alpha,A)` i još drži zaštitu za pisanje u mehanizam. Čitalac R već je pozvao `GET(alpha)`, ali ne može da dobije zaštitu za čitanje. W objavljuje zapis u MemTable i oslobađa zaštitu; R zatim nastavlja i vraća `A`. Nijedan čitalac ne može da vidi stanje „W je potvrđen, ali ga nema ni u jednom izvoru dostupnom za čitanje“.

## 6. Osnovni interni zapis

Svaka sačuvana verzija logički je predstavljena sledećim poljima:

| Polje | Značenje |
|---|---|
| `key` | Korisnički ključ. |
| `sequence` | Monotono rastući pozitivan 64-bitni logički redni broj u opsegu `1..2^63-1`. |
| `kind` | `PUT` ili `DELETE`. |
| `value` | Niz bajtova za `PUT`; odsutan za `DELETE`. |

Za jedan ključ merodavan je zapis sa najvećim rednim brojem. Ako je taj zapis tombstone, ključ nije vidljiv.

Mehanizam mora da uspostavi jedan potpuni redosled prihvaćenih lokalnih mutacija. Jedan mutex za mutacije prihvatljiv je i preporučen za ovu kontrolnu tačku.

Redni brojevi:

- počinju od `1` za novu bazu;
- koriste Java `long` / Go `int64` i serijalizuju se kao nenegativan 8-bajtni ceo broj;
- dodeljuju se unutar kritične sekcije koja određuje redosled mutacija;
- strogo rastu u redosledu WAL-a;
- trajno se čuvaju kroz WAL i SSTable;
- mogu imati praznine nakon neuspelih ili dvosmislenih operacija;
- mogu biti ponovo iskorišćeni posle ponovnog pokretanja samo ako pokušani broj ne postoji ni u jednom važećem trajnom zapisu;
- nikada ne smeju da se prelivaju; kada iscrpi opseg, alokator prelazi u `FAILED` i više ne potvrđuje nijednu mutaciju;
- nikada se ne izvode iz vremenskih oznaka.

Iscrpljivanje rednih brojeva ne očekuje se pri ocenjivanju. Izričito pravilo postoji da Java timovima ne bi bili potrebni `BigInteger` ili poređenje neoznačenih brojeva i da prekoračenje nikada ne bi pretvorilo nov zapis u naizgled star.

## 7. Invarijante o kojima nema pregovora

Projektovanje i odbranu organizujte oko ovih invarijanti.

### I1 — potvrda podrazumeva trajnost WAL-a

Pre nego što `PUT` ili `DELETE` vrati uspeh, njegov kompletan WAL zapis mora biti prinudno sinhronizovan sa trajnim skladištem.

### I2 — vidljivost nikada ne prethodi trajnosti

Mutacija se ne ubacuje u MemTable i čitanje je ne može videti pre nego što njen WAL force uspe.

### I3 — pobeđuje najveći redni broj

Među aktivnom MemTable, nepromenljivom MemTable i svim objavljenim SSTable fajlovima, zapis sa najvećim rednim brojem za ključ određuje rezultat.

### I4 — SSTable objavljuje samo manifest

Postojanje `.sst` fajla ne čini ga delom baze. Samo trenutni važeći manifest određuje skup objavljenih SSTable fajlova.

### I5 — nepromenljivi fajlovi nikada se ne menjaju na mestu

Posle objavljivanja SSTable se nikada ne uređuje. Flush i compaction stvaraju nove fajlove i atomski objavljuju nov manifest.

### I6 — oporavak je idempotentan

Ponavljani padovi i ponovna pokretanja tokom oporavka ne smeju da udvostruče, ožive ili izgube podatke.

### I7 — oštećenje nije odsustvo

Kompletan zapis ili referencirani fajl sa neispravnom kontrolnom sumom izaziva izričit otkaz. Ne sme se tretirati kao nedostajući ključ niti neprimetno preskočiti.

### I8 — tombstone učestvuje u određivanju redosleda

Tombstone je prava verzija. On se indeksira, uključuje u Bloom filtere, zapisuje kroz flush i zadržava tokom compaction operacije u Checkpoint 1.

### I9 — objavljeno stanje je interno konzistentno

Proces izlaže `READY` samo kada manifest, svaki referencirani SSTable, oporavljeno stanje rednih brojeva i aktivni WAL čine važeće stanje baze.

---

# Deo II — put podataka i konkurentnost

## 8. Obavezna arhitektura

```mermaid
flowchart TD
    API["Lokalni API"] --> MUT["Određivanje redosleda mutacija"]
    MUT --> WAL["Aktivni WAL segment"]
    WAL --> MEM["Aktivna MemTable"]
    MEM --> IMM["Nepromenljiva MemTable"]
    IMM --> FLUSH["Flush"]
    FLUSH --> SST["Objavljene SSTable"]
    SST --> COMPACT["Major compaction"]
    READ["GET / SCAN"] --> MEM
    READ --> IMM
    READ --> SST
    MAN["Manifest"] --> SST
```

*Mapa arhitekture — lokalni mehanizam ima jedan uređen tok mutacija, dve generacije u memoriji, nepromenljive objavljene fajlove i put čitanja koji usklađuje sve trenutno vidljive izvore. Manifest imenuje merodavan skup na disku.*

### Kako čitati mapu arhitekture

Ovo je mapa komponenti, a ne potpun graf poziva. Počnite od puta upisa na vrhu: lokalni API ulazi u određivanje redosleda mutacija, dopisuje aktivni WAL i izvršava force, pa tek onda ažurira aktivnu MemTable. Kada se aktivna generacija rotira, postaje nepromenljiva MemTable; flush pretvara tu generaciju u kandidata za SSTable, a objavljivanje ga dodaje u živi skup.

Sada pogledajte tri strelice koje polaze od `GET / SCAN`. Čitanje ne prolazi kroz WAL, flush ili compaction. Ono direktno konsultuje preuzete izvore iz aktivne i nepromenljive MemTable i objavljenih SSTable fajlova, pa primenjuje pravilo razrešavanja verzija sa slike 4. WAL je dokaz za oporavak, a ne indeks za redovno čitanje.

Strelica manifesta znači da su objavljeni SSTable fajlovi merodavni samo zato što ih trenutni manifest referencira. Compaction uzima izabrane objavljene tabele, stvara zamenske tabele i objavljuje zamenski skup kroz nov manifest; povratna strelica izostavljena je iz dijagrama da pregled ne bi postao ciklus.

**Ideja ispravnosti.** Svaki blok ima jednu glavnu odgovornost: WAL obezbeđuje trajnost pre objavljivanja, MemTable obezbeđuju trenutno uređeno stanje u memoriji, SSTable obezbeđuju nepromenljivo stanje na disku, a manifest objavljuje koji fajlovi pripadaju tom stanju.

**Posledica po implementaciju.** Održite ove granice vidljivim u kodu čak i ako više klasa deli pomoćne funkcije. Konkretno, HTTP validacija pripada sloju iznad mehanizma, dok redosled za obezbeđivanje trajnosti, snapshot-i i oporavak moraju ostati ispravni i kada testovi direktno pozivaju mehanizam.

**Česta pogrešna interpretacija.** „Nepromenljiva MemTable“ znači da mehanizam više ne prihvata nove mutacije u tu generaciju. To ne znači da je Java kopirala ili čarobno učinila nepromenljivim svaki sadržani bajt; implementacija mora da obezbedi da nijedan pisac ne menja tu generaciju posle rotacije.

API sloj može da obavlja validaciju i serijalizaciju, ali ispravnost skladištenja mora da bude obezbeđena ispod njega. Obavezni testovi treba da mogu da proveravaju mehanizam i direktno i kroz HTTP.

### 8.1 Preporučena polazna osnova za Java 21

Java je polazni jezik predmeta, pa timovi ne moraju da izmišljaju skup niskonivojskih pomoćnih alata pre nego što počnu da proučavaju bazu. Sledeće predstavlja **RECOMMENDED BASELINE**, a ne obavezan dijagram klasa niti dozvolu da mehanizam skladištenja zamenite bibliotekom za bazu podataka.

| Problem | Jednostavan izbor u Javi | Važan detalj |
|---|---|---|
| Logički zapis | Mali nepromenljivi `record` ili final klasa sa ključem, rednim brojem, vrstom i zaštitnom kopijom bajtova vrednosti | Prazan `byte[0]` jeste vrednost; `null` predstavlja odsustvo vrednosti samo za tombstone ili nedostajući rezultat. |
| Uređena MemTable | `TreeMap<String, InternalRecord>` pod dokumentovanom bravom mehanizma | Prirodni redosled Java `String` vrednosti odgovara obaveznom redosledu bajtova jer ključevi projekta sadrže samo dozvoljene ASCII znakove. |
| Binarno kodiranje | `ByteBuffer` sa `ByteOrder.BIG_ENDIAN` ili eksplicitne pomoćne funkcije za upis bajtova | Izričito postavite redosled i proverite svaku dekodiranu dužinu pre dodele memorije. |
| Pristup fajlovima | `FileChannel` | Ponavljajte dok ceo bafer ne bude upisan ili pročitan; jedan poziv `write` ili `read` ne garantuje kompletan okvir. |
| Granica trajnosti fajla | `FileChannel.force(true)` | Najpre ispraznite sve bafere višeg nivoa. Sam uspešan običan `write` nije granica trajnosti ove kontrolne tačke. |
| Kontrolne sume | `java.util.zip.CRC32C` | Precizno definišite koji bajtovi ulaze u kontrolnu sumu i koristite istu definiciju u writer-u, reader-u, inspector-u i testovima oštećenja. |
| Brave za MemTable i objavljivanje | Pravedni `ReentrantReadWriteLock` uz `ReentrantLock` opisan u odeljku 13 | Čuvajte jednu napisanu tabelu redosleda brava u `DESIGN.md`; ne preuzimajte isti par u suprotnim redosledima. |
| Radnik za održavanje | Jedan jednonični `ExecutorService` | Jedan radnik prirodno odgovara serijalizovanom osnovnom dizajnu za flush/compaction. Mora da prijavi otkaze umesto da neprimetno izgubi zadatak. |
| Spajanje više izvora | `PriorityQueue` sa jednom trenutnom stavkom po uređenom iteratoru | Grupisati sve jednake ključeve pre izbora najvećeg rednog broja. |
| Bloom bitovi | Namerno definisana serijalizacija `byte[]` | Zadajte numerisanje bitova i redukciju heša. Ne oslanjajte se na nedokumentovanu predstavu objekta `BitSet` na disku. |
| Atomska promena putanje | `Files.move` sa `ATOMIC_MOVE` i opcijama koje zahteva odeljak 18 | Finalizacija SSTable i zamena manifesta imaju različita očekivanja u pogledu prepisivanja; nepodržano atomsko premeštanje tretirajte kao grešku. |
| Vlasništvo nad direktorijumom | `FileChannel.tryLock()` nad `LOCK` | Kanal i dobijenu bravu održavajte aktivnim tokom celog životnog veka procesa. |
| Testovi | JUnit 5 za testove mehanizma/komponenti i black-box testovi kroz Docker | Privremeni direktorijumi izoluju testove stanja fajlova; ponovna pokretanja kontejnera i dalje su obavezna za put pada koji se ocenjuje. |

Minimalna pomoćna funkcija za dopisivanje ima sledeći oblik. Ovo je pseudokod: produkcionoj verziji i dalje su potrebni klasifikacija grešaka, brojači, failpoint-i i zaključavanje.

```java
void appendFullyAndForce(FileChannel wal, ByteBuffer completeFrame) throws IOException {
    while (completeFrame.hasRemaining()) {
        int written = wal.write(completeFrame);
        if (written <= 0) {
            throw new IOException("WAL append made no progress");
        }
    }
    wal.force(true);
}
```

Analogni obrazac za trajno objavljivanje glasi „upiši svaki bajt privremenog fajla → izvrši force nad privremenim fajlom → atomski preimenuj → izvrši force nad roditeljskim direktorijumom“. Taj izraz sa četiri koraka ponavlja se zato što su sadržaj fajla i promene imena u direktorijumu odvojene obaveze trajnosti.

## 9. Put mutacije: `PUT` i `DELETE`

### Objašnjenje za nastavu: redosled koji štiti svaki upis

Asistent može da objasni ovaj odeljak bez razmatranja binarnog kodiranja:

> `PUT` i `DELETE` koriste isti tok. Baza najpre određuje redosled operacije, upisuje jedan kompletan WAL zapis i izvršava force nad tim dnevnikom. Tek tada sme da smesti zapis u MemTable, dozvoli čitaocima da ga vide i vrati uspeh. Pad posle force poziva mora sačuvati operaciju čak i ako klijent nikada nije video odgovor.

Tražite od studenata da pokažu tačan red svog koda koji izvršava WAL force i tačan red koji objavljuje zapis u MemTable. Ako drugi može da se izvrši prvi, implementacija krši centralno pravilo. Ako student pita šta znači određeni pad, pronađite ga na slici 5 i klasifikujte poslednju završenu granicu pre nego što pogledate kod.

Ovde **mutacija znači tačno jedan zahtev `PUT` ili jedan zahtev `DELETE`**. Oba koriste isti put obezbeđivanja trajnosti naveden ispod; `GET`, `SCAN`, flush i compaction ga ne koriste. Deset koraka izvršava se jednom za svaku prihvaćenu klijentsku mutaciju.

Sledeći redosled je obavezan:

1. Validirati ključ i vrednost.
2. Ući u lokalnu kritičnu sekciju za određivanje redosleda mutacija.
3. Odbiti zahtev ako je mehanizam u stanju otkaza ili bezbedno čekati/isteći rok ako su upisi pod backpressure-om.
4. Dodeliti sledeći redni broj.
5. Kodirati jedan kompletan WAL zapis.
6. Dopisati sve bajtove zapisa u aktivni WAL segment.
7. Izvršiti force nad WAL fajlom do trajnog skladišta.
8. Primeniti zapis na aktivnu MemTable.
9. Učiniti mutaciju vidljivom čitaocima.
10. Napustiti kritičnu sekciju i vratiti uspeh.

```mermaid
flowchart LR
    V["Validiraj"] --> O["Odredi redosled + dodeli redni broj"]
    O --> E["Kodiraj + dopiši WAL okvir"]
    E --> F["Force WAL"]
    F --> M["Objavi zapis u MemTable (Publish MemTable record)"]
    M --> R["Vrati uspeh (Return success)"]

    C0["Pad pre bajtova:\nmutacija odsutna"] -.-> V
    C1["Nepotpun završni okvir:\nodseci završetak; mutacija odsutna"] -.-> E
    C2["Kompletan okvir pre force-a:\nmutacija može biti odsutna ili prisutna"] -.-> F
    C3["Posle uspešnog force-a:\nmutacija mora preživeti kroz replay"] -.-> M
    C4["Posle MemTable, pre odgovora:\ntrajna mutacija; ishod klijenta nepoznat"] -.-> R

    classDef ordinary fill:#e2e8f0,stroke:#475569,color:#0f172a;
    classDef durable fill:#ccfbf1,stroke:#0f766e,color:#0f172a,stroke-width:3px;
    classDef visible fill:#dbeafe,stroke:#2563eb,color:#0f172a;
    classDef failure fill:#ffe4e6,stroke:#be123c,color:#0f172a;
    class V,O,E,R ordinary;
    class F durable;
    class M visible;
    class C0,C1,C2,C3,C4 failure;
```

*Slika 5 — uspešan WAL force predstavlja granicu trajnosti i logičkog potvrđivanja. Objavljivanje u MemTable uspostavlja vidljivost, a kasniji odgovor menja samo ono što klijent zna. Testovi klasifikuju pad prema poslednjoj dokazanoj granici.*

### Kako čitati sliku 5

Pune strelice prikazuju normalan redosled jedne mutacije. Isprekidane napomene o padu opisuju šta oporavak sme ili mora da zaključi na svakoj granici:

1. Pre nego što postoji ijedan WAL bajt, mutacija je odsutna.
2. Dok je završni okvir nepotpun, oporavak odseca samo taj dozvoljeni završetak i tretira mutaciju kao odsutnu.
3. Kompletan okvir čiji force nije uspeo ima neizvestan fizički ishod: bajtovi mogu, ali ne moraju, preživeti pad, pa testovi prihvataju bilo koje kompletno stanje kada klijent nije dobio uspeh.
4. Kada force prijavi uspeh, oporavak mora ponovo da primeni kompletan okvir čak i ako proces padne pre objavljivanja u MemTable.
5. Kada je zapis objavljen u MemTable, čitanja ga mogu videti. Pad pre odgovora i dalje ostavlja trajnu, potvrđenu mutaciju, dok klijent ne zna da li je završena.

Naglašeni blok `Force WAL` zato je granica trajne odluke; `Publish MemTable record` je granica vidljivosti; `Return success` je granica klijentovog saznanja. Namerno su u pitanju tri različita trenutka.

**Posledica po implementaciju.** Održite redosled mutacija tokom WAL dopisivanja, force poziva i objavljivanja u MemTable. Ako druga operacija može da prođe između tih koraka, redosled rednih brojeva, vidljivosti i ponovne primene mogu se razlikovati.

**Česta pogrešna interpretacija.** „Ishod za klijenta je nepoznat“ ne znači da mehanizam sme da poništi mutaciju. To znači da ponovljeni pokušaj mora da podnese mogućnost da je prvi pokušaj već prisutan.

Implementacija mora da obradi kratke upise: ne pretpostavlja se da jedan poziv za upis u fajl upisuje ceo bafer.

Za Javu je osnovna operacija za trajnost `FileChannel.force(true)`. Za Go je to `File.Sync()`. Baferovani izlaz na nivou jezika mora se isprazniti pre force poziva nad fajlom.

### 9.1 Prolazak kroz put mutacije

| Korak | Šta implementacija radi | Zašto korak postoji i zašto je na ovom mestu |
|---:|---|---|
| 1 | Parsira i validira zahtev pre dodirivanja stanja rednih brojeva ili fajlova. Proverava sintaksu ključa, dužinu dekodirane vrednosti, vrstu operacije i ograničenja zahteva. | Odbijen zahtev ne sme imati sporedni efekat na skladište. Ako bi dodela rednog broja ili upis u WAL nastupili ranije, neispravan saobraćaj mogao bi da stvori praznine, besmislene zapise ili mutaciju za koju je klijentu rečeno da je nevažeća. |
| 2 | Ulazi u mutex ili ekvivalentan mehanizam koji uređuje sve lokalne mutacije. Zadržava operaciju u tom redosledu kroz WAL force i primenu na MemTable. | Dva pisca ne smeju dobiti isti redni broj, isprepletati bajtove u WAL-u ili postati vidljiva u redosledu različitom od WAL redosleda. Jedan globalni mutex namerno je prihvatljiv jer se ocenjuje ispravnost, a ne maksimalni paralelizam upisa. |
| 3 | Proverava režim mehanizma dok drži zaštitu redosleda. Mehanizam u stanju `FAILED` odbija mutaciju. Pisac pod backpressure-om čeka na uslovu koji atomski oslobađa i kasnije ponovo preuzima zaštitu redosleda, ili vraća definisani timeout kada rok zahteva istekne. | Posle neizvesne WAL I/O greške, dalje dopisivanje moglo bi da postavi važeće zapise iza nepouzdanog završetka. Pisac tokom čekanja ne sme držati bravu potrebnu objavljivaču flush rezultata, jer bi backpressure postao deadlock. Backpressure takođe ne sme postati dozvola da se upis odbaci ili da se bez ograničenja stvaraju dodatne MemTable. |
| 4 | Čita i rezerviše sledeći logički redni broj, pa pomera alokator u memoriji. Rezervisani broj vezuje samo za ovu operaciju. | Redni broj predstavlja redosled verzija u bazi. Dodela unutar iste kritične sekcije usklađuje WAL redosled, MemTable redosled i vidljivi redosled mutacija. Rezervisani broj može postati bezopasna praznina ako operacija kasnije ne uspe; ponovna upotreba u istom procesu nije potrebna i otežava obrazlaganje. |
| 5 | Gradi kompletan uokviren WAL zapis u memoriji, sa ograničenim dužinama i kontrolnom sumom, pre dopisivanja. | Kodiranje unapred razdvaja izgradnju logičkog zapisa od I/O operacija nad fajlom. Ako sama serijalizacija ne uspe, WAL ostaje netaknut. Oporavak time dobija i jednoznačnu dužinu okvira i oblast za kontrolnu sumu. |
| 6 | Dopisuje okvir na trenutni kraj WAL-a, ponavljajući upise dok svaki bajt ne bude upisan ili ne nastane greška. Beleži početni offset za dijagnostiku i testove prekinutog završetka. | API-ji za fajlove smeju da izvrše kratak upis. Pretpostavka da je jedan poziv upisao ceo bafer može stvoriti delimičan zapis i tokom inače normalnog rada, ne samo pri padu. Još ništa nije vidljivo, pa neuspešno dopisivanje ne može procuriti kroz čitanja. |
| 7 | Prazni sve aplikativne bafere i izvršava force nad WAL fajlom do podržane granice trajnog skladištenja. Prijavljenu grešku tretira kao neizvestan završetak i prebacuje pisca u `FAILED`. | Ovo je granica trajnosti. Običan poziv za upis može stići samo do keša operativnog sistema. Primena na MemTable pre ovog koraka omogućila bi čitaocu, a možda i klijentu, da vidi vrednost koja nestaje pri ponovnom pokretanju. |
| 8 | Ubacuje tačan zapis u aktivnu MemTable koristeći njegov redni broj i vrstu. Ako noviji zapis za isti ključ već postoji, koristi poređenje rednih brojeva umesto vremena poziva. | WAL sada može da rekonstruiše zapis, pa je bezbedno napraviti brzu predstavu u memoriji. Ako ovaj korak katastrofalno otkaže posle sync poziva, klijent ne dobija uspeh, a oporavak pri ponovnom pokretanju ponovo primenjuje trajni zapis. |
| 9 | Objavljuje promenu MemTable čitaocima kao jedan prelaz stanja, dok sinhronizacija mutacija i čitanja još sprečava posmatranje međustanja. | „Primenjeno na privatnu strukturu podataka“ i „vidljivo kroz `GET`“ ne moraju biti isti red koda. Implementacija mora da identifikuje tačku posle koje konkurentno čitanje može vratiti novu verziju i obezbedi da je ta tačka posle WAL sync poziva. |
| 10 | Oslobađa resurse za određivanje redosleda i formira uspešan odgovor. Vraća isti ID zahteva i zajedničke standalone metapodatke. | Oslobađanje brave omogućava naredne operacije. Ako proces ili mreža otkaže pre dolaska odgovora, već sinhronizovana mutacija ostaje potvrđena; to je predviđeni nepoznati ishod za klijenta, a ne zahtev za poništavanje. |

#### Razrađen primer: jedan uspešan `PUT`

Pretpostavimo da je sledeći redni broj `42` i da klijent šalje `PUT(alpha, "A")`.

1. Mehanizam validira `alpha` i vrednost.
2. Rezerviše redni broj `42` i kodira WAL okvir kao što je `(PUT, 42, alpha, A, checksum)`.
3. Dopisuje ceo okvir i uspešno izvršava force nad WAL-om.
4. Čuva `(alpha, 42, PUT, A)` u aktivnoj MemTable.
5. Tek sada `GET(alpha)` sme vratiti `A`, i tek sada `PUT` sme vratiti uspeh.

Ako proces stane između koraka 3 i 4, klijent možda neće dobiti odgovor, ali oporavak pronalazi redni broj `42` u WAL-u i rekonstruiše MemTable. Ako proces stane pre završetka koraka 3, redni broj `42` može biti odsutan ili prisutan posle ponovnog pokretanja, ali klijentu nikada nije obećan uspeh.

### 9.2 Tačka linearizacije

U ovoj kontrolnoj tački mutacija postaje logički potvrđena kada se njen uspešan WAL force završi. Primena na MemTable sledi odmah, dok je operacija još uređena u odnosu na čitanja.

### 9.3 Neuspele ili dvosmislene mutacije

Ishodi otkaza namerno su strogo definisani:

| Mesto otkaza | Odgovor klijentu | Može se pojaviti posle ponovnog pokretanja? | Obavezno ponašanje |
|---|---|---:|---|
| Pre upisa ijednog WAL bajta | Neuspeh/bez odgovora | Ne | Postojeće stanje ostaje važeće. |
| Tokom dopisivanja WAL zapisa | Neuspeh/bez odgovora | Ne, ako je zapis nepotpun | Oporavak odseca samo nepotpuni završetak. |
| Posle kompletnog dopisivanja, pre uspešnog force poziva | Neuspeh/bez odgovora | Da ili ne | Oba ishoda su dozvoljena; oporavak mora proizvesti važeće stanje. |
| Posle uspešnog force poziva, pre primene na MemTable | Neuspeh/bez odgovora | Da | Oporavak ponovo primenjuje mutaciju. |
| Posle primene na MemTable, pre odgovora | Neuspeh/bez odgovora | Da | Mutacija ostaje trajna i vidljiva posle oporavka. |
| Posle uspešnog odgovora | Uspeh | Da | Gubitak znači pad kontrolne tačke. |

Ako dopisivanje ili force prijavi I/O grešku, mehanizam mora preći u `FAILED` za nove mutacije. Ne sme nastaviti dopisivanje iza neizvesnog završetka WAL-a. Čitanja takođe mogu biti odbijena; tim mora da dokumentuje svoj izbor. Obavezan je oporavak kroz čisto ponovno pokretanje.

HTTP odgovor ne sme tvrditi da je operacija uspela posle I/O greške, čak i ako zapis kasnije slučajno može da se oporavi.

### 9.4 Group commit

Group commit nije obavezan i ne preporučuje se za Checkpoint 1. Tim koji ga implementira mora da očuva iste garancije potvrđivanja, redosleda, vidljivosti i otkaza i doda testove za sve pisce koji učestvuju.

## 10. MemTable

Mehanizam ima:

- tačno jednu aktivnu MemTable;
- nijednu ili jednu nepromenljivu MemTable koja čeka flush ili je flush u toku.

MemTable moraju biti uređene po ključu. Mogu se koristiti uređene mape iz standardne biblioteke ili dobro testirane biblioteke kolekcija; studenti ne moraju da implementiraju balansirano stablo.

Unutar jedne MemTable dovoljno je zadržati samo zapis sa najvećim rednim brojem za svaki ključ.

Logičko računanje veličine MemTable standardizovano je da bi konfiguracija i testovi imali isto značenje:

```text
entryBytes = 32 + keyByteLength + storedValueByteLength
```

- `storedValueByteLength` je nula za tombstone i za praznu vrednost;
- zamena ključa oduzima logičke bajtove starog zapisa i dodaje logičke bajtove novog zapisa;
- fiksna 32 bajta služe za obračun pri ocenjivanju i nisu tvrdnja o stvarnoj veličini JVM/Go objekta na heap-u;
- status prijavljuje ovaj logički zbir kao `activeMemtable.logicalBytes` (i isti obračun kao `immutableMemtable.logicalBytes` kada ona postoji).

Obavezna konfiguracija:

- `MEMTABLE_MAX_BYTES`, podrazumevano `1 MiB`;
- mora biti podržana manja vrednost za testove;
- mora biti podržan i ručni flush.

Pošto je mutacija trajno primenjena, ako je aktivni logički zbir veći od ili jednak `MEMTABLE_MAX_BYTES`, mehanizam označava da je rotacija potrebna. Ta mutacija može normalno da se završi. Pre nego što neka naredna mutacija počne dopisivanje, obavezna rotacija mora da se završi ili ta naredna mutacija čeka/ističe joj rok kroz backpressure.

Time okidač postaje deterministički, a uspeh mutacije ne zavisi od nepovezanog stvaranja novog WAL-a. Jedan zapis veći od konfigurisanog praga prihvata se u praznu aktivnu MemTable, pa izaziva rotaciju te generacije; ograničenje veličine nikada ne deli niti odbija inače važeću vrednost.

Pri rotaciji:

1. novi WAL segment se potpuno stvara, nad njim se izvršava force, atomski se finalizuje i sinhronizuje njegov direktorijum;
2. aktivna MemTable i njena prethodna WAL generacija postaju nepromenljive;
3. nova prazna aktivna MemTable vezuje se za novi WAL;
4. nepromenljiva MemTable stavlja se u red za flush.

### 10.1 Prolazak kroz rotaciju

| Korak | Šta implementacija radi | Zašto je redosled važan |
|---:|---|---|
| 1 | Dodeljuje ID novog WAL segmenta i završava protokol stvaranja iz odeljka 16: upis privremenog fajla, force fajla, atomsko preimenovanje i force WAL direktorijuma, pre nego što novi segment sme primiti mutaciju. | Rotacija ne sme ostaviti mehanizam bez bezbednog imenovanog mesta za sledeći upis. Ako stvaranje ili sync ne uspe, stari aktivni WAL i MemTable ostaju upareni i ostaju trenutna generacija. Prazan, potpuno finalizovan novi segment koji ostane posle pada može se bezbedno klasifikovati pri oporavku. |
| 2 | Zamrzava staru aktivnu MemTable i beleži njenu generaciju, najveći redni broj i pridruženi stari WAL segment. Nijedna kasnija mutacija ne sme je menjati. | Flush-u je potreban stabilan uređen ulaz. Kada bi pisci mogli da nastave izmene MemTable dok SSTable writer prolazi kroz nju, izlaz i njegov high-water mark mogli bi opisivati različite podatke. Veza starog WAL-a sa zamrznutom generacijom čuva njenu trajnost do objavljivanja. |
| 3 | Atomski postavlja novu praznu aktivnu MemTable uparenu sa novim WAL-om nad kojim je force već izvršen. Pisci koji dolaze posle ove promene koriste samo novi par. | Par mora da se promeni zajedno. Izlaganje nove MemTable sa starim WAL-om ili novog WAL-a sa starom promenljivom tabelom onemogućava odluku koji WAL sme da se obriše posle flush-a. Ova zamena je tačka linearizacije rotacije. |
| 4 | Predaje zamrznutu generaciju flush radniku i izlaže njeno stanje kroz status. | Rotacija samo menja uloge podataka u memoriji; ne čini SSTable trajnom. Zato je stari WAL i dalje neophodan dok flush ne objavi manifest koji pokriva nepromenljivu generaciju. Vidljivo stanje reda omogućava testovima da pauziraju flush bez oslanjanja na tajming. |

#### Primer backpressure-a

Pretpostavimo da je generacija `7` već nepromenljiva i da je njen flush pauziran. Generacija `8` je aktivna i dostiže granicu veličine. Mehanizam ne može da stvori drugu nepromenljivu generaciju jer kontrolna tačka dozvoljava najviše jednu. Nove mutacije zato čekaju uz poštovanje rokova zahteva, dok se čitanja nastavljaju iz aktivne generacije `8`, nepromenljive generacije `7` i SSTable fajlova. Kada generacija `7` bude objavljena i povučena, generacija `8` može da se rotira, a mutacije koje čekaju da nastave. Ni u jednom trenutku se generacija iz memorije ne odbacuje.

Ako bi druga rotacija bila potrebna dok nepromenljiva MemTable još postoji, zahtevi mutacija podležu backpressure-u dok flush ne napreduje. Mehanizam ne sme neprimetno dozvoliti neograničen broj nepromenljivih tabela i ne sme odbacivati upise.

Rotacija i flush su različite operacije. Rotacija stvara novu aktivnu generaciju za upis; flush trajno objavljuje staru.

## 11. Put čitanja pojedinačnog ključa: `GET`

`GET(key)` pretražuje izvore od najnovijeg ka najstarijem:

1. aktivnu MemTable;
2. nepromenljivu MemTable, ako postoji;
3. objavljene SSTable čiji opsezi ključeva mogu sadržati ključ.

Mehanizam može da stane čim dokaže da nijedan preostali izvor ne može sadržati veći redni broj. Alternativno, može prikupiti kandidate i izabrati najveći redni broj. Ispravnost je važnija od konkretne optimizacije.

Identifikator SSTable ili mesto u listi manifesta nije zamena za redni broj zapisa. Flush i compaction mogu da proizvedu tabele koje se preklapaju, pa prva SSTable koja sadrži ključ nije automatski merodavna.

### 11.1 Prolazak kroz redosled izvora

| Izvor | Šta se tu može naći | Kako razmišljati o tome |
|---:|---|---|
| 1 — aktivna MemTable | Mutacije prihvaćene od poslednje rotacije. | Proverava se prva jer obično sadrži najnoviju lokalnu aktivnost. Poklapanje je kandidat, ali implementacija i dalje koristi njegov redni broj umesto da veruje samo mestu u memoriji. |
| 2 — nepromenljiva MemTable | Zamrznuta generacija koja trenutno čeka flush ili je flush u toku. | Rotacija uklanja generaciju iz aktivne mape, ali je ne uklanja logički. Njeno izostavljanje stvara privremenu rupu u čitanju: potvrđeni podaci postoje u WAL-u i memoriji, ali ih `GET` ne može pronaći. |
| 3 — objavljene SSTable | Svaka generacija koju je manifest već učinio merodavnom, uključujući preklopljene rezultate flush i compaction operacija. | Opsezi ključeva mogu isključiti tabele, ali svi preostali odgovarajući zapisi predstavljaju verzije istog ključa. Pobednika bira redni broj zapisa, a ne ID tabele. Najnoviji tombstone uspešno razrešava rezultat u `NOT_FOUND`; nije razlog da se nastavi traženje starije vrednosti. |

Za svaku razmatranu SSTable normalan put pretrage je:

1. odbaciti je prema opsegu ključeva tabele ako je moguće;
2. proveriti Bloom filter;
3. ako je Bloom filter negativan, ne čitati blok podataka;
4. koristiti retki indeks u memoriji za pronalaženje kandidata za blok;
5. pročitati kandidat za blok i proveriti kontrolnu sumu;
6. potražiti ključ u bloku.

### 11.2 Prolazak kroz pretragu jedne SSTable

| Korak | Šta reader radi | Obrazovna svrha i izbegnuti otkaz |
|---:|---|---|
| 1 | Poredi traženi ključ sa validiranim najmanjim i najvećim ključem tabele. | Ključ van sačuvanog opsega ne može biti u fajlu. Ovo jeftino odbacivanje izbegava i rad Bloom filtera i disk I/O i pokazuje da su metapodaci fajla deo algoritma čitanja, a ne ukras u statusu. |
| 2 | Proverava ključ u Bloom filteru tabele koji je u memoriji. | Filter odgovara „sigurno odsutan“ ili „možda prisutan“. On je samo optimizacija: pozitivan odgovor nikada ne dokazuje postojanje i nikada ne određuje vraćenu vrednost. |
| 3 | Pri negativnom Bloom rezultatu uvećava brojač preskakanja i prekida pretragu te tabele bez čitanja bloka podataka. | Bloom filteri su korisni zato što su lažno negativni rezultati zabranjeni. Ako stvarno sačuvan ključ da negativan odgovor, baza logički gubi podatak; zato testovi ubacuju poznate ključeve i proveravaju svaki od njih. |
| 4 | Pri mogućem poklapanju binarno pretražuje retki indeks za poslednji početni ključ bloka koji nije veći od traženog ključa. Validira dobijeni offset i dužinu. | Retki indeks sužava pretragu na jedan kandidat za blok bez držanja svih ključeva u memoriji. Validacija offset-a sprečava da oštećeni metapodaci izazovu dodelu van opsega ili proizvoljno pozicioniranje u fajlu. |
| 5 | Čita ograničeni kandidat za blok i proverava njegovu kontrolnu sumu pre parsiranja zapisa. | Kratko čitanje ili nepoklapanje kontrolne sume je greška skladišta. Vraćanje `NOT_FOUND` ovde bi pogrešno pretvorilo oštećenje u legitimno odsustvo i moglo izložiti stariju, potisnutu verziju iz druge tabele. |
| 6 | Pretražuje uređene zapise unutar validiranog bloka i vraća odgovarajuću verziju ili odsustvo kandidata iz ove tabele. | Rezultat na nivou tabele i dalje je samo jedan kandidat. Mehanizam poredi njegov redni broj sa kandidatima iz drugih izvora pre razrešavanja rezultata vidljivog korisniku. |

#### Razrađen primer: nedostajući ključ

Za `GET(kappa)`, SSTable A ima opseg `[alpha, delta]`, SSTable B opseg `[epsilon, omega]`, a SSTable C opseg `[beta, zulu]`.

- A se odbacuje prema opsegu.
- Bloom filter tabele B daje negativan rezultat, pa se ne čita nijedan blok podataka iz B.
- Bloom filter tabele C daje pozitivan rezultat, pa njen retki indeks bira jedan blok; provereni blok ne sadrži `kappa`, što je dozvoljen lažno pozitivan Bloom rezultat.

Ako kandidat iz MemTable ne postoji, konačan rezultat je `NOT_FOUND`. Test može dokazati da je optimizacija zaista korišćena tako što resetuje brojače i proveri jedno Bloom preskakanje i samo jedno čitanje kandidata za blok.

Normalna pretraga pojedinačnog ključa ne sme skenirati celu SSTable i ne sme učitati ceo odeljak podataka u memoriju.

Konačan rezultat:

- najnoviji zapis je `PUT` → vratiti njegove tačne bajtove;
- najnoviji zapis je `DELETE` → vratiti `NOT_FOUND`;
- nijedan zapis ne postoji → vratiti `NOT_FOUND`.

## 12. Put čitanja opsega: `SCAN`

`SCAN(startInclusive, endExclusive, limit)` najpre preuzima jedno stabilno lokalno stanje i stvara uređen iterator za svaki relevantan izvor:

- aktivnu MemTable;
- nepromenljivu MemTable;
- svaku objavljenu SSTable koja se preklapa sa opsegom.

Zatim obavlja sledeće k-struko spajanje:

1. preuzeti stabilan pogled na aktivnu/nepromenljivu MemTable i manifest i zaštititi njegov životni vek;
2. pozicionirati svaki iterator na prvi mogući zapis na ili posle `startInclusive`;
3. staviti trenutni zapis svakog nepraznog iteratora u min-heap uređen po korisničkom ključu;
4. ukloniti i prikupiti **sve** trenutne zapise sa najmanjim ključem, uključujući više verzija iz različitih izvora;
5. izabrati prikupljeni zapis sa najvećim rednim brojem;
6. emitovati ključ i vrednost samo ako je pobednički zapis `PUT`;
7. pomeriti svaki iterator koji je doprineo tom ključu i ponovo ubaciti njegov sledeći zapis unutar opsega;
8. stati kada je emitovano `limit` živih vrednosti, kada je heap prazan ili kada njegov najmanji ključ dostigne `endExclusive`.

### 12.1 Prolazak kroz spajanje pri skeniranju

| Korak | Šta implementacija uspostavlja | Zašto je naizgled jednostavnija alternativa pogrešna |
|---:|---|---|
| 1 | Pod dokumentovanom bravom za čitanje/stanje preuzima pogled na aktivnu i nepromenljivu MemTable i trenutne nepromenljive reference na manifest/SSTable. Ili zadržava tu bravu tokom skeniranja ili kopira snapshot/uvećava broj njegovih referenci pre oslobađanja brave. | Kopiranje samo referenci na tabele uz nastavak iteriranja kroz aktivnu mapu koja se menja nije snapshot. Isto tako, compaction ne sme obrisati preuzetu SSTable. Jednostavna implementacija može blokirati lokalne mutacije tokom ograničenog skeniranja; konkurentnija mora dokazati ekvivalentnu bezbednost životnog veka. |
| 2 | Svaki iterator počinje blizu donje granice. MemTable koriste pozicioniranje uređene mape; SSTable koriste retki indeks, pa pozicioniranje unutar bloka. | Početak svake SSTable od prvog bloka daje ispravne male primere, ali ograničeno skeniranje pri kraju velike tabele pretvara u skeniranje celog fajla. Brojači čitanja opsega omogućavaju otkrivanje toga. |
| 3 | Heap sadrži najviše jednu trenutnu stavku iz svakog iteratora i izlaže globalno najmanji trenutni ključ. | Nadovezivanje izvora ne bi bilo globalno uređeno. Sortiranje svih zapisa nakon učitavanja trošilo bi memoriju srazmernu celoj skeniranoj istoriji umesto broju izvora i ograničenju rezultata. |
| 4 | Sve verzije najmanjeg ključa uklanjaju se kao jedna grupa pre bilo kakve odluke. | Emitovanje prve pronađene verzije može proizvesti duplikate ili zastarelu vrednost. Pomeranje samo jednog iteratora može dovesti do ponovnog razmatranja istog ključa i njegovog dvostrukog emitovanja. |
| 5 | Poređenje rednih brojeva razrešava grupu nezavisno od toga da li je zapis došao iz memorije, nedavnog flush-a ili compaction operacije. | Položaj izvora i identifikator tabele predstavljaju istoriju skladištenja, a ne verziju vrednosti. Najveći logički redni broj je jedini dozvoljeni pobednik. |
| 6 | Pobednički tombstone obrađuje ključ bez emitovanja; pobednički `PUT` emituje tačno jednu stavku. | Ignorisanje tombstone zapisa pre izbora verzije može oživeti stariju vrednost. Uračunavanje tombstone zapisa u `limit` vratilo bi manje živih stavki nego što je traženo i kada su dostupni dodatni živi ključevi. |
| 7 | Svaki izvor koji je dao obrađeni ključ pomera se napred, posle čega se njegova nova trenutna stavka vraća u heap. | Time se održava invarijanta heap-a i garantuje napredak. Ako se ne pomere svi učesnici, može nastati beskonačna petlja ili duplirani izlaz. |
| 8 | Uslov za kraj proverava se prema broju emitovanih živih stavki i poluotvorenoj gornjoj granici, pa se oslobađaju sve zadržane reference čitalaca ili brave. | `limit` se primenjuje posle uklanjanja duplikata i filtriranja tombstone zapisa. Sam `endExclusive` nikada ne sme da se pojavi, čak i ako ga iterator izvora može vratiti. Oslobađanje zaštite životnog veka neophodno je da čišćenje posle compaction operacije i pisci koji čekaju mogu napredovati. |

#### Razrađen primer: spajanje više verzija

Pretpostavimo da skeniranje opsega `[alpha, omega)` vidi:

- aktivna MemTable: `beta @ 12 = DELETE`, `delta @ 13 = D`;
- nepromenljiva MemTable: `alpha @ 8 = A2`, `beta @ 9 = B`;
- SSTable 7: `alpha @ 3 = A1`, `gamma @ 6 = G`.

Heap najpre grupiše obe verzije ključa `alpha` i emituje `A2` jer pobeđuje redni broj `8`. Zatim grupiše obe verzije ključa `beta` i ne emituje ništa jer je redni broj `12` tombstone. Emituje `delta` i `gamma` po redosledu ključeva. Rezultat je zato `[(alpha,A2), (delta,D), (gamma,G)]`, bez dupliranog `alpha` i bez oživljenog `beta`.

Obavezna svojstva:

- rezultati su strogo rastući po ključu;
- ključ se pojavljuje najviše jednom;
- ključevi obrisani tombstone zapisom su odsutni;
- ključevi van poluotvorenog intervala su odsutni;
- `limit` broji emitovane žive ključeve, a ne tombstone ili potisnute verzije;
- skeniranje se zasniva na jednom stabilnom lokalnom stanju.

SSTable iterator mora da koristi retki indeks za pozicioniranje blizu `startInclusive`, a zatim da čita uzastopne blokove. Ne sme za svako ograničeno skeniranje počinjati od prvog bloka.

## 13. Model konkurentnosti

Implementacija mora da dokumentuje svoje brave i redosled njihovog preuzimanja u `DESIGN.md`.

### 13.1 Preporučeni osnovni dizajn zaključavanja

Sledeći namerno konzervativan dizajn u Javi je dovoljan. To je **RECOMMENDED BASELINE**, a ne cilj performansi.

| Resurs | Osnovno ponašanje zaključavanja |
|---|---|
| `engineLock` | Jedan pravedni `ReentrantReadWriteLock`. |
| `PUT` / `DELETE` | Držati write lock od provere stanja kroz dodelu rednog broja, WAL append/sync, objavljivanje u MemTable i svako potrebno ažuriranje oznaka stanja. |
| `GET` | Držati read lock tokom preuzimanja/pretraživanja kompletnog lokalnog pogleda na izvore. |
| `SCAN` | Držati read lock tokom ograničenog skeniranja. To može odložiti mutacije i prihvatljivo je. |
| Rotacija/zamena referenci | Držati write lock. |
| `maintenanceLock` | Jedan `ReentrantLock` drži se tokom celog flush ili compaction posla i serijalizuje održavanje u osnovnom dizajnu. |
| Izgradnja SSTable | Dok se drži `maintenanceLock`, preuzeti ulaze pod `engineLock`, osloboditi `engineLock`, pa izvršiti skupu izgradnju fajla tako da obični upisi mogu da se nastave u aktivnoj generaciji. |
| Objavljivanje manifesta/stanja u memoriji | Ponovo preuzeti engine write lock, ponovo validirati preuzete pretpostavke, trajno objaviti, zameniti pogled, signalizirati piscima pod backpressure-om, pa osloboditi. |
| Čekanje zbog backpressure-a | Uslov povezan sa engine write lock-om; `await` oslobađa tu bravu dok održavanje napreduje i ponovo je preuzima pre nego što pisac ponovo proveri stanje. |

Osnovni redosled brava uvek je `maintenanceLock` → `engineLock` kada su potrebne obe. Klijentska mutacija nikada ne preuzima `maintenanceLock`, a održavanje nikada ne čeka na `maintenanceLock` dok drži `engineLock`. Time se izbegava najočigledniji ciklus u redosledu brava.

Osnovni dizajn blokira `GET` dok mutacija izvršava WAL sync i serijalizuje izgradnju pri flush-u sa izgradnjom pri compaction-u. To je prihvatljivo: nema ciljne propusne moći.

### 13.2 Konkurentniji izbori tima

**TEAM CHOICE:** tim može koristiti poseban mutex za mutacije, bravu stanja, reference čitalaca/brojanje referenci i preklapanje izgradnje pri flush i compaction operacijama. U tom slučaju mora očuvati iste garancije linearizacije, životnog veka čitalaca, objavljivanja, backpressure-a i redosleda brava, uz dodatne testove novih trka. Složenost sama po sebi ne donosi poene.

Obavezno ponašanje:

- konkurentne mutacije istog ključa su linearizabilne;
- čitalac nikada ne vidi zapis u MemTable čiji WAL force nije uspeo;
- čitalac vidi ili stari objavljeni skup fajlova ili novi, nikada delimičnu mešavinu;
- održavanje ne menja fajlove koje koriste postojeći čitaoci;
- deadlock i neograničeno izgladnjivanje pri zaključavanju znače pad testa;
- backpressure je vidljiv u statusu i logovima.

U ovoj kontrolnoj tački nema ciljne propusne moći niti nagrade za složen lock-free kod.

---

# Deo III — ugovor o trajnim fajlovima

## 14. Obavezni raspored direktorijuma

Trajni volumen koristi ovaj raspored:

```text
/var/lib/dlsm/
├── LOCK
├── node.json
└── lsm/
    ├── MANIFEST.json
    ├── wal/
    │   └── wal-00000000000000000001.log
    ├── sst/
    │   └── sst-00000000000000000001.sst
    └── tmp/
```

Pravila:

- Identifikatori fajlova su nenegativni decimalni brojevi sa 20 cifara, dopunjeni nulama sleva.
- Privremeni i konačni fajlovi moraju biti na istom montiranom sistemu fajlova.
- `tmp/` nikada nije izvor objavljenog stanja.
- Samo jedan proces sme biti vlasnik direktorijuma baze. Mora da preuzme `LOCK` ili prekine pokretanje sa greškom.
- `node.json` sadrži stabilan lokalni identitet i informacije o formatu, a ne tekući sadržaj LSM-a.
- Svaki tim mora da dostavi `FORMAT.md` koji opisuje tačan izabrani binarni format.

Testovi mogu da pregledaju, skraćuju, oštećuju, kopiraju ili uklanjaju fajlove dok je proces baze zaustavljen.

### 14.1 Identitet i brava direktorijuma

`node.json` ima ovu minimalnu logičku šemu:

```json
{
  "formatVersion": 1,
  "nodeId": "standalone"
}
```

`nodeId` potiče iz konfigurisanog identiteta servisa. Pri prvoj inicijalizaciji upisuje se istom disciplinom privremenog fajla, sinhronizacije fajla, atomskog preimenovanja i sinhronizacije direktorijuma koja se koristi za ostale male trajne metapodatke. Pri svakom kasnijem pokretanju, nedostajući/neispravan identitet u nepraznoj bazi ili vrednost različita od konfigurisanog ID-ja čvora izaziva `FAILED`; ne sme se neprimetno ponovo napraviti.

`LOCK` je stabilna putanja fajla za zaključavanje, a ne logička zastavica. **RECOMMENDED osnovni pristup u Javi:** otvoriti ga kroz `FileChannel`, pozvati `tryLock()`, održavati i kanal i bravu aktivnim tokom celog životnog veka procesa i prekinuti pokretanje ako se brava ne može dobiti. Samo postojanje fajla ne znači da drugi proces radi, a fajl ne mora biti obrisan pri gašenju; operativni sistem oslobađa držanu bravu kada proces završi.

### 14.2 Vrednosti pri prvoj inicijalizaciji

Dokazano nov prazan volumen koristi ove početne vrednosti da bi svaki tim i test nastavnog osoblja videli iste granične oznake:

| Stavka | Početna vrednost | Značenje |
|---|---:|---|
| Redni broj mutacije | `1` | Prva mutacija; redni broj `0` nikada nije verzija zapisa. |
| `flushedThroughSequence` | `0` | Efekat nijedne mutacije još nije objavljen u SSTable. |
| Generacija manifesta | `0` | Početni kompletan prazan manifest. |
| `nextTableId` | `1` | Prvi ID SSTable koji se može rezervisati. |
| ID WAL segmenta | `1` | Prvi aktivni segment pri potpuno čistoj inicijalizaciji. |
| Generacija MemTable | `1` | Prva generacija memorije lokalna za proces kada nema nepromenljive tabele nastale ponovnom primenom. |

Početni manifest je zato logički:

```json
{
  "formatVersion": 1,
  "generation": 0,
  "nextTableId": 1,
  "flushedThroughSequence": 0,
  "sstables": []
}
```

Prva inicijalizacija koristi ovaj redosled trajnog upisa:

1. preuzeti `LOCK`, napraviti `lsm/`, `wal/`, `sst/` i `tmp/`, pa izvršiti force nad obuhvaćenim roditeljskim direktorijumima;
2. atomski upisati i objaviti `node.json`;
3. atomski upisati i objaviti prazan manifest generacije 0;
4. stvoriti i trajno finalizovati prvi aktivni WAL protokolom stvaranja segmenta iz odeljka 16;
5. postaviti praznu aktivnu MemTable i postati spreman.

Ovaj redosled određuje jedina delimična stanja inicijalizacije iz kojih je dozvoljen nastavak. Ako postoje direktorijumi, ali nema konačnog `node.json`, može se ponovo krenuti od koraka 1. Uz važeći odgovarajući `node.json`, bez manifesta i bez WAL/SSTable fajlova, može se nastaviti od koraka 3. Uz važeći čvor i prazan manifest, bez upotrebljivog aktivnog WAL-a, može se dodeliti i prinudno sinhronizovati nov segment. Nasuprot tome, manifest bez `node.json`, bilo koji WAL/SSTable bez manifesta, nedostajući obavezni direktorijum nakon objavljivanja stabilnih metapodataka ili neispravan/neodgovarajući identitet nisu „nova prazna baza“; pokretanje se prekida sa greškom umesto ponovnog stvaranja dokaza. Zaostali privremeni fajlovi metapodataka nikada ne nadjačavaju važeći konačni fajl i smeju se ukloniti tek posle ove klasifikacije.

Generacija MemTable služi dijagnostici i lokalna je za proces: posle ponovnog pokretanja procesa može opet početi od `1` i nikada ne sme odlučivati o svežini zapisa. Ako oporavak izgradi nepromenljivu MemTable od ponovo primenjenih WAL zapisa, ta oporavljena tabela dobija procesno lokalnu generaciju `1`, a nova aktivna MemTable dobija generaciju `2`. Nasuprot tome, trajni WAL i SSTable ID-jevi dodeljuju se iznad svakog relevantnog ID-ja pronađenog na disku; pad zato može stvoriti bezopasne praznine.

## 15. Zajednička pravila binarnog formata

Tačan raspored bajtova WAL-a i SSTable je **TEAM CHOICE** unutar obaveznih logičkih rasporeda ispod. Moraju zadovoljiti sva sledeća pravila:

- fiksni magic bajtovi identifikuju vrstu fajla;
- prisutna je eksplicitna verzija formata;
- kodiranje celih brojeva i redosled bajtova su dokumentovani;
- svakom polju promenljive dužine prethodi ograničena dužina;
- neispravne dužine odbijaju se pre dodele memorije;
- kontrolne sume pokrivaju precizno dokumentovane bajtove;
- reader-i odbijaju nepodržane verzije;
- reader-i nikada ne veruju offset-ima ili dužinama van stvarnog fajla;
- fajl se može pregledati bez pokretanja servera baze.

Nenegativni celi brojevi fiksne širine u big-endian redosledu bajtova i CRC32C kontrolne sume predstavljaju **RECOMMENDED BASELINE**. Svi identifikatori i redni brojevi koji se ocenjuju staju u pozitivan opseg označenog 64-bitnog broja. Druga kontrolna suma može se koristiti samo ako je dostupna u oba podržana jezička okruženja, deterministička i dokumentovana.

Ne koristite izvornu Java serijalizaciju objekata, Go `gob` niti format koji zavisi od rasporeda klase u memoriji. Format na disku mora ostati eksplicitno verzionisan i pogodan za pregled.

## 16. Dnevnik prethodnog upisa (write-ahead log)

### Objašnjenje za nastavu: WAL je dokaz za oporavak

WAL je niz pojedinačno uokvirenih zapisa mutacija u koji se samo dopisuje. Okvir sadrži dovoljno informacija o dužini, vrsti, identitetu, sadržaju i kontrolnoj sumi da se utvrdi da li je kompletan i važeći. Postoji da bi se nedavna potvrđena mutacija mogla obnoviti kada memorija nestane.

Razlika koju treba naglasiti:

- **nepotpun završni okvir** može biti obična posledica pada tokom dopisivanja, pa oporavak sme da odseče taj strogo ograničeni završetak;
- **kompletan okvir sa lošom kontrolnom sumom** dokaz je oštećenja, pa čvor mora izričito da prijavi otkaz umesto da se ponaša kao da mutacije nije bilo;
- uspešan običan poziv za upis nije granica trajnosti — to je obavezni force/sync poziv.

Asistent ne mora da pamti offset-e okvira. Za pitanja na nivou bajtova koristite odeljke 16.2–16.4 i tražite od studenata da pokažu povratno kodiranje/dekodiranje i test oštećenja.

### 16.1 Životni ciklus segmenta

Svaka normalna aktivna MemTable generacija poseduje jedan aktivni WAL segment. Pri pokretanju zapisi ponovo primenjeni iz jednog ili više starih WAL segmenata formiraju oporavljenu nepromenljivu generaciju; novi upisi posle oporavka koriste zasebnu praznu aktivnu MemTable i nov WAL.

- Zaglavlje segmenta upisuje se i nad njim se izvršava force pre nego što segment prihvati zapise.
- Zapisi se samo dopisuju.
- Postojeći bajtovi nikada se ne prepisuju tokom normalnog rada.
- Rotacija zatvara stari segment tek kada je novi upotrebljiv.
- Zastareli segmenti brišu se tek kada njihov sadržaj pokrije high-water mark objavljenog manifesta.

Stvaranje segmenta je i samo mali protokol objavljivanja. Upišite kompletno zaglavlje u privremeni fajl jedinstvenog imena na istom volumenu, izvršite force nad fajlom, atomski ga premestite na rezervisanu konačnu WAL putanju i izvršite force nad `lsm/wal/`. Tek nakon tih koraka mehanizam sme da veže segment za aktivnu MemTable ili dopiše mutaciju. Pad pre finalizacije ostavlja privremeni fajl koji se može ukloniti; pad posle finalizacije može ostaviti važeći prazan konačni segment koji oporavak može klasifikovati i bezbedno povući. Postojeće konačno odredište je greška dodele/skladišta i nikada se ne prepisuje.

WAL ID-jevi koriste sinhronizovani alokator odvojen od SSTable ID-jeva. Pri pokretanju, pre čišćenja, njegova sledeća vrednost je `max(1, 1 + greatest syntactically valid WAL ID found in wal/ or tmp/)`. Vraća trenutnu vrednost i uvećava je. ID-jevi smeju imati praznine i uređuju samo generacije segmenata; svežinu vrednosti i dalje određuje redni broj mutacije.

### 16.2 Obavezno logičko zaglavlje segmenta

Zaglavlje sadrži najmanje:

- WAL magic;
- verziju formata;
- identifikator segmenta;
- kontrolnu sumu zaglavlja.

### 16.3 Obavezni logički okvir zapisa

Svaki zapis sadrži najmanje:

| Polje | Svrha |
|---|---|
| Zaštićena ukupna dužina okvira | Omogućava ograničeno uokvirivanje i otkrivanje završnog zapisa; uključuje komplement dužine, kontrolnu sumu zaglavlja ili ekvivalentnu zaštitu od oštećenog polja dužine. |
| Verzija zapisa | Omogućava budući razvoj formata. |
| Vrsta operacije | `PUT` ili `DELETE`. |
| Redni broj | Uspostavlja redosled mutacija. |
| Dužina ključa | Ograničena pre dodele memorije. |
| Dužina vrednosti | Nula/odsutna za tombstone; ograničena pre dodele memorije. |
| Bajtovi ključa | Tačni bajtovi korisničkog ključa. |
| Bajtovi vrednosti | Tačna vrednost za `PUT`. |
| Kontrolna suma | Otkriva kompletan, ali oštećen okvir. |

Kontrolna suma mora da pokriva operaciju, redni broj, dužine, ključ i vrednost. Da li pokriva i prefiks dužine jeste **TEAM CHOICE**, dokumentovan u `FORMAT.md`.

Zaštita dužine okvira/zaglavlja obavezna je čak i ako završna kontrolna suma zapisa pokriva i te bajtove. Oporavak mora razlikovati sledeće slučajeve pre nego što poveruje deklarisanoj veličini za dodelu memorije:

- fizički EOF preseca zaštićeno zaglavlje → nepotpun završni zapis;
- kompletno zaštićeno zaglavlje je važeće, ali njegov ograničeni deklarisani okvir prelazi EOF → nepotpun završni zapis;
- kompletno zaštićeno zaglavlje ne prolazi zaštitnu proveru → oštećenje, uključujući slučaj kada je poslednji zapis;
- važeći kompletan okvir ne prolazi proveru završne kontrolne sume → oštećenje.

Duplirana dužina u obliku bitovskog komplementa ili mali CRC zaglavlja prihvatljivi su dizajni. Tačan raspored je **TEAM CHOICE**, prikazan u `FORMAT.md`.

#### 16.3.1 Konkretan preporučeni WAL raspored

Timovi koji ne žele da projektuju drugačije kodiranje mogu tačno usvojiti ovaj **RECOMMENDED BASELINE**. Svi celi brojevi su big-endian. `u16` i `u32` označavaju nenegativan bitovski obrazac sačuvan u dva ili četiri bajta; Java kod ih po potrebi proširuje pre aritmetičkih operacija.

Preporučeno zaglavlje segmenta od 24 bajta:

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| `0` | `8` | ASCII magic `LSMWAL01` | Tačno poklapanje bajtova. |
| `8` | `2` | verzija formata fajla `1` (`u16`) | Odbiti svaku nepodržanu vrednost. |
| `10` | `2` | rezervisana nula | Odbiti vrednost različitu od nule u verziji 1. |
| `12` | `8` | pozitivan ID segmenta | Mora odgovarati ID-ju u imenu fajla. |
| `20` | `4` | CRC32C zaglavlja | Pokriva bajtove `0..19`. |

Preporučeni okvir zapisa promenljive dužine, gde su `k` i `v` dekodirane dužine ključa/vrednosti u bajtovima:

| Offset | Veličina | Polje | Validacija |
|---:|---:|---|---|
| `0` | `4` | `totalFrameLength` (`u32`) | Tačno `30 + k + v`; ograničeno javnim maksimumima ključa/vrednosti pre dodele memorije. |
| `4` | `4` | bitovski komplement `totalFrameLength` | Mora biti jednak `totalFrameLength XOR 0xFFFFFFFF`. |
| `8` | `2` | verzija zapisa `1` (`u16`) | Odbiti nepodržane vrednosti. |
| `10` | `1` | vrsta | `1 = PUT`, `2 = DELETE`. |
| `11` | `1` | rezervisana nula | Odbiti vrednost različitu od nule u verziji 1. |
| `12` | `8` | pozitivan redni broj mutacije | Mora rasti u redosledu skeniranja WAL-a. |
| `20` | `2` | dužina ključa `k` (`u16`) | `1..128`, zatim važeći bajtovi ključa projekta. |
| `22` | `4` | dužina vrednosti `v` (`u32`) | `0..262144` za `PUT`; tačno `0` za `DELETE`. |
| `26` | `k` | bajtovi ključa | Obavezni ASCII/UTF-8 bajtovi. |
| `26 + k` | `v` | bajtovi vrednosti | Prisutni za `PUT`; prazan PUT ima nula bajtova. |
| `26 + k + v` | `4` | CRC32C zapisa | Pokriva bajtove `8..(25 + k + v)`, od verzije zapisa do poslednjeg bajta ključa/vrednosti. |

Najmanji važeći zapis projekta ima `31` bajt jer ključ ima najmanje jedan bajt; najveći ima `262302` bajta. Dekoder najpre čita osmobajtno zaštićeno zaglavlje dužine, proverava komplement i granice, pa tek onda dodeljuje memoriju za ostatak okvira ili ga čita. Zatim proverava da unutrašnje dužine tačno objašnjavaju `totalFrameLength`, validira pravila vrste/ključa i na kraju proverava CRC. Upravo taj redosled razlikuje „nepotpun završetak“ od „kompletnog oštećenog okvira“.

Ova osnova je namerno jednostavna, a ne prostorno optimalna. Tim koji bira drugačiji raspored preuzima odgovornost da dokaže iste granice i razlike između otkaza i prikaže tačne bajtove u `FORMAT.md`.

### 16.4 Pravila validacije WAL-a

Pri oporavku:

- zapisi moraju imati strogo rastuće redne brojeve u redosledu skeniranja;
- nepotpun završni okvir na fizičkom EOF-u sme se odseći do početka okvira samo kada EOF preseca zaštićeno zaglavlje ili kada kompletno važeće zaštićeno zaglavlje deklarisani ograničeni okvir proteže preko EOF-a;
- potpuno prisutan okvir sa neispravnom kontrolnom sumom jeste oštećenje i prekida pokretanje;
- nevažeći okvir u unutrašnjosti segmenta prekida pokretanje;
- bajtovi posle oštećenog ili nepotpunog unutrašnjeg okvira nikada se ne smeju neprimetno preskočiti;
- nepoznate vrste ili verzije zapisa prekidaju pokretanje;
- identifikator segmenta koji nije usaglašen sa njegovim validiranim zaglavljem prekida pokretanje.

Samo nepotpun završni okvir podleže automatskom odsecanju. „Kontrolna suma je pogrešna blizu EOF-a“ nije dovoljan razlog da se odseče kompletan okvir.

Ovo pravilo se oslanja na podržanu pretpostavku o skladištu: bajtovi uspešno završenog sync poziva kasnije ne nestaju. Završetak nastao padom tokom nepotvrđenog dopisivanja može se oporaviti. Namerno odsecanje bajtova iz prethodno potvrđenog završnog WAL okvira ne može se posmatranjem razlikovati od takvog prekinutog dopisivanja ako ne postoji druga trajna kopija; zato Checkpoint 1 ne tvrdi da obezbeđuje uspešan oporavak od tog jačeg oblika oštećenja. Kasnija replikacija daje dodatne kopije, ali ne menja pravilo lokalnog parsera.

### 16.5 Evidencija WAL poziva za trajnost

Mehanizam izlaže brojače za:

- pokušaje dopisivanja zapisa;
- završena dopisivanja zapisa;
- pokušaje WAL force poziva;
- uspešne WAL force pozive;
- upisane WAL bajtove;
- zapise ponovo primenjene pri oporavku;
- odsečene prekinute završetke.

Ovi brojači su dokaz za testove, a ne metrike performansi.

## 17. Format SSTable

### Objašnjenje za nastavu: jedan nepromenljiv uređen fajl na disku

SSTable je diskovna predstava uređenog skupa internih zapisa. Sadrži podatke i dovoljno metapodataka da se fajl validira i da se izbegne skeniranje od početka pri svakoj pretrazi. Retki indeks sužava pretragu na malu oblast. Bloom filter može reći „sigurno nije ovde“ ili „možda je ovde“; pozitivan odgovor i dalje mora da se proveri nad stvarnim podacima.

Najvažnija razlika za nastavu jeste između **finalizovanog** i **objavljenog**. Kompletan `.sst` fajl može bezbedno postojati posle pada, ali ne utiče na odgovore baze dok ga manifest ne navede. Studenti treba da mogu da pokažu asistentu validaciju zaglavlja/footer-a, jednu kontrolnu sumu bloka, jednu pretragu retkog indeksa i put lažno pozitivnog Bloom rezultata koji i dalje vraća ispravan rezultat.

SSTable je nepromenljiva i uređena po korisničkom ključu. Flush zapisuje najviše jedan zapis po ključu iz svoje nepromenljive MemTable. Izlaz compaction operacije takođe sadrži najviše jedan trenutni zapis po ključu među izabranim ulazima.

### 17.1 Obavezne logičke oblasti

```mermaid
flowchart LR
    H["Zaglavlje"] --> D["Blokovi podataka sa kontrolnim sumama"]
    D --> I["Retki indeks"]
    I --> B["Bloom filter"]
    B --> F["Footer sa kontrolnom sumom"]
```

*Mapa oblasti SSTable — jedna SSTable sastoji se od uređenih blokova podataka sa kontrolnim sumama, iza kojih slede ili ih na drugi način prate metapodaci koji sužavaju čitanja i omogućavaju fajlu da validira sopstvenu strukturu. Strelice prikazuju logičko pronalaženje oblasti, a ne obaveznu susednost bajtova.*

### Kako čitati mapu oblasti SSTable

Čitajte lanac kao listu odgovornosti:

1. Zaglavlje identifikuje fajl i format pre nego što reader poveruje dekodiranim poljima.
2. Blokovi podataka sadrže stvarne interne zapise po redosledu korisničkih ključeva. Svaki blok ima svoju kontrolnu sumu, tako da se ograničeno čitanje može nezavisno validirati.
3. Retki indeks mapira reprezentativne prve ključeve na offset-e i dužine blokova podataka. Sužava pretragu na kandidat za blok.
4. Bloom filter daje jeftinu proveru „sigurno odsutan / možda prisutan“ za ključeve zastupljene u tabeli, uključujući tombstone zapise.
5. Footer beleži dovoljno offset-a, dužina, brojača, opsega i kontrolnih suma da se ostale oblasti pronađu i validiraju. Footer fiksne veličine je praktičan jer ga reader može pronaći na osnovu dužine fajla.

Tačan raspored bajtova sme da se razlikuje od crteža samo ako je predati format i dalje deterministički, samoopisujući, ograničen, zaštićen kontrolnim sumama i dokumentovan u `FORMAT.md`.

**Ideja ispravnosti.** Metapodaci su deo pouzdanog puta čitanja. Oštećenje indeksa, filtera, offset-a ili footer-a može sakriti stvarne podatke ili uputiti na pogrešno mesto jednako pouzdano kao oštećenje bloka vrednosti.

**Posledica po implementaciju.** Gradite fajl iz kompletnog uređenog ulaza, beležite stvarne offset-e dok se bajtovi upisuju, izvršite force nad kompletnim kandidatom i validirajte sve oblasti pri otvaranju objavljene tabele. Nikada ne izvodite neproveren offset iz rasporeda Java objekta ili formata izvorne serijalizacije.

**Česta pogrešna interpretacija.** Strelice ne zahtevaju pet zasebnih fajlova, niti znače da Bloom filter sadrži vrednosti. Ovo su logičke oblasti jednog nepromenljivog SSTable fajla.

Tačan redosled može se razlikovati, ali fajl mora sadržati ekvivalentne samoopisujuće metapodatke.

### 17.2 Zaglavlje i footer

Zajedno identifikuju i lociraju najmanje:

- magic fajla i verziju formata;
- identifikator tabele;
- oblast podataka;
- oblast retkog indeksa;
- oblast Bloom filtera;
- najmanji i najveći ključ;
- najmanji i najveći redni broj;
- broj logičkih zapisa;
- kontrolne sume metapodataka potrebnih za pronalaženje drugih oblasti.

Preporučuje se footer fiksne veličine kako bi reader mogao da pronađe metapodatke jednim ograničenim čitanjem.

`entryCount` znači broj fizički sačuvanih logičkih zapisa u toj jednoj tabeli, uključujući tombstone zapise. Pošto važeći izlaz flush/compaction operacije zadržava najviše jedan zapis po ključu, to je i broj različitih ključeva zastupljenih u toj SSTable; nije broj trenutno živih korisničkih vrednosti u celoj bazi.

### 17.3 Blokovi podataka

- Zapisi unutar bloka uređeni su po ključu.
- Svaki blok podataka ima kontrolnu sumu.
- Ciljna veličina bloka je približno `4 KiB`.
- Pojedinačni zapis veći od ciljne veličine formira sopstveni veći blok.
- Granice i dužine blokova validiraju se pre dodele memorije ili pozicioniranja.
- Oštećen blok mora proizvesti izričitu grešku skladišta i ne sme biti protumačen kao `NOT_FOUND`.

Svaki zapis podataka sadrži ključ, redni broj, vrstu i vrednost kada je primenljiva.

**RECOMMENDED BASELINE pravilo pakovanja:** koristiti `DATA_BLOCK_TARGET_BYTES = 4096` za kodirani sadržaj zapisa. Pre dodavanja zapisa, ako trenutni blok nije prazan i novi kodirani zapis bi podigao njegov sadržaj iznad 4096 bajtova, završiti trenutni blok i staviti zapis u sledeći. Bajtovi okvira/kontrolne sume bloka mogu učiniti fizički blok neznatno većim. Jedan kodirani zapis iznad 4096 bajtova formira jedan uvećani blok. Ocenjuje se ograničen indeksirani pristup, a ne tačna fizička granica fajla od četiri kibibajta.

**REQUIRED politika pokretanja:** pre prijavljivanja `READY`, mehanizam prolazi strimovanjem kroz svaku SSTable referenciranu manifestom i validira njenu kompletnu fizičku strukturu: zaglavlje, okvir/kontrolnu sumu svakog bloka podataka i redosled ključeva, retki indeks, metapodatke/kontrolnu sumu Bloom filtera, footer, granice oblasti i slaganje sa metapodacima manifesta. Ovaj izbor u Checkpoint 1 ima složenost O(ukupno objavljenih bajtova) i služi jednostavnoj semantici oštećenja; nije preporuka za produkcione performanse pokretanja. Validacija se obavlja strimovanjem i ne sme zadržavati sve blokove podataka u memoriji.

Čitanja i dalje validiraju svaki kandidat za blok pri pristupu, jer oštećenje može nastati posle validacije pri pokretanju ili buduća implementacija može ponovo otvoriti fajl.

### 17.4 Retki indeks

Retki indeks mapira najmanje prvi ključ svakog bloka podataka na offset i dužinu tog bloka.

Obavezno ponašanje:

- indeks se učitava u memoriju pri otvaranju SSTable;
- pretraga pojedinačnog ključa koristi binarnu ili ekvivalentnu logaritamsku pretragu stavki indeksa;
- uspešna ili neuspešna pretraga u jednoj SSTable normalno čita najviše jedan kandidat za blok podataka; dva čitanja su prihvatljiva za dokumentovan dizajn granica;
- iteriranje opsega pozicionira se na prvi mogući blok i nastavlja redom.

Pun indeks svih ključeva u memoriji izvan je namere vežbe i ne zadovoljava zahtev za retkim indeksom.

### 17.5 Bloom filter

Svaka SSTable sadrži Bloom filter nad svim ključevima u tabeli, uključujući ključeve sa tombstone zapisima.

Obavezna svojstva:

- nema lažno negativnih rezultata;
- lažno pozitivni rezultati su dozvoljeni;
- dodeliti `m = max(64, 10 * n)` bitova, zaokruženo naviše na cele sačuvane bajtove, gde je `n` broj izlaznih zapisa;
- izvođenje heševa i broj proba su dokumentovani;
- metapodaci filtera zaštićeni su kontrolnom sumom;
- negativan odgovor sprečava čitanje bloka podataka.

**RECOMMENDED BASELINE:** koristiti `k = 7` proba i izvesti ih iz dva stabilna heša. Jednostavan Java izbor bez dodatnih zavisnosti jeste heširanje UTF-8 ključa algoritmom SHA-256, tumačenje prva dva osmobajtna dela digest-a kao `long` vrednosti `h1` i `h2`, postavljanje `h2` na neparnu vrednost i izvođenje probe `i` izrazom sa prelivanjem `h1 + i*h2`. Pretvorite rezultat u položaj bita pomoću `Long.remainderUnsigned(combined, m)`; ne koristite označeni `% m` nad potencijalno negativnom vrednošću. Sačuvajte mali identifikator algoritma/verzije heša u Bloom metapodacima da reader i inspector reprodukuju isto pravilo. Ovaj kriptografski heš izabran je radi jasnoće implementacije, a ne zato što Bloom filteri zahtevaju kriptografiju; dokumentovana stabilna alternativa je **TEAM CHOICE**.

Flush zna `n` iz nepromenljive MemTable. Compactor može napraviti prolaz za brojanje, baferovati samo izlazne metapodatke ili izračunati veličinu iz zbira brojeva zapisa izabranih ulaza; poslednja opcija može dodeliti više od 10 bitova po stvarnom izlaznom ključu i prihvatljiva je. Prazni ulazi ne proizvode SSTable i zato im nije potreban Bloom filter.

Standardni deterministički testni skup mora zabeležiti najviše 5% lažno pozitivnih rezultata među probama odsutnih ključeva. To je funkcionalna zaštita od zamenskog filtera koji uvek odgovara pozitivno, a ne univerzalna probabilistička garancija.

### 17.6 Prolazak kroz izgradnju SSTable

Flush i compaction pozivaju isti SSTable builder. Njihovi ulazni iteratori se razlikuju, ali algoritam izgradnje fajla ne treba da zna da li zapisi dolaze iz MemTable ili spajanja.

| Korak | Šta builder radi | Zašto se radi tako |
|---:|---|---|
| 1 | Stvara nov privremeni fajl i upisuje samoidentifikujuće zaglavlje sa samo već poznatim vrednostima, kao što su magic, verzija formata i ID tabele. Inicijalizuje statistike tabele, praznu listu retkog indeksa i Bloom builder veličine prema očekivanom broju zapisa. | Putanja je privremena jer fajl nije kompletan. Još nepoznati offset-i ne smeju se nagađati; mogu biti u konačnom footer-u ili bezbedno prepisanom zaglavlju pre objavljivanja, prema dokumentovanom formatu. Objavljene SSTable nikada se ne prepisuju. |
| 2 | Preuzima zapise ulaznog iteratora u strogo rastućem redosledu ključeva. Odbija duplirane izlazne ključeve ili opadajući ulaz umesto da neprimetno proizvede neispravnu tabelu. | I flush i compaction obećavaju najviše jednu izabranu verziju po ključu. Provera ulaza builder-a otkriva grešku spajanja blizu njenog izvora i garantuje da binarna pretraga i iteriranje opsega ostanu važeći. |
| 3 | Kodira svaki logički zapis sa ograničenim dužinama ključa/vrednosti, rednim brojem, vrstom i bajtovima vrednosti kada postoje. Dodaje svaki ključ, uključujući tombstone, u Bloom builder. | Zapisi na disku moraju očuvati informacije o verziji i brisanju, a ne samo korisničke vrednosti. Izostavljanje tombstone ključeva iz Bloom filtera može stvoriti lažno negativne rezultate koji otkrivaju potisnute starije vrednosti. |
| 4 | Skuplja kodirane zapise u trenutnom bloku podataka dok sledeći zapis ne bi premašio ciljnu veličinu. Ako blok nije prazan, prvo ga završava; pojedinačno veliki zapis postaje blok sa jednim zapisom. | Granice blokova daju čitanjima pojedinačnog ključa ograničenu I/O jedinicu. Posebno pravilo za veliki zapis neophodno je jer dozvoljena veličina vrednosti može premašiti uobičajeni cilj `4 KiB`. Zapis se nikada ne deli dvosmisleno preko blokova sa nezavisnim kontrolnim sumama. |
| 5 | Pri završavanju bloka beleži prvi ključ, offset u fajlu i kodiranu dužinu u retkom indeksu; upisuje okvir, sadržaj i kontrolnu sumu bloka; ažurira najmanji/najveći ključ, opseg rednih brojeva, broj zapisa i statistike bajtova. | Indeks mora opisivati stvarne konačne offset-e, pa stavke nastaju u trenutku raspoređivanja blokova. Validacija kontrolne sume po bloku omogućava reader-u da razlikuje oštećenje od odsustva bez čitanja celog fajla. |
| 6 | Posle poslednjeg bloka podataka serijalizuje retki indeks i računa njegovu kontrolnu sumu, pa serijalizuje kompletan Bloom filter i računa njegovu kontrolnu sumu, uz broj bitova, broj proba, metapodatke heša/verzije i broj zapisa. | Reader-ima je potrebno dovoljno metapodataka da tačno reprodukuju writer-ovo tumačenje filtera i indeksa. Kontrolne sume ovih oblasti sprečavaju da oštećena optimizacija neprimetno preskoči važeće podatke ili se pozicionira na proizvoljan offset. |
| 7 | Upisuje footer fiksne veličine ili na drugi način direktno lociran footer sa offset-ima i dužinama oblasti, kompletnim statistikama tabele, verzijom formata i kontrolnom sumom footer-a. Validira da je svaka oblast unutar stvarnog fajla i da nema nedozvoljenog preklapanja. | Reader počinje od footer-a, pa je footer mapa fajla. Njegova ograničena veličina i kontrolna suma izbegavaju skeniranje od nultog bajta samo da bi se pronašao indeks. |
| 8 | Završava fajl, nad privremenim izlazom pokreće isti strukturni reader koji se koristi pri pokretanju i vraća validirane metapodatke pozivaocu flush/compaction operacije. Pozivalac zatim izvršava obaveznu sinhronizaciju fajla, preimenovanje, sinhronizaciju direktorijuma i objavljivanje manifesta. | Samoprovera writer-a otkriva neusaglašene pretpostavke writer-a i reader-a pre objavljivanja. To nije korak trajnosti: tek kasniji sync i protokol manifesta koje izvršava pozivalac čine izlaz merodavnim. Ponovna upotreba produkcionog reader-a proverava i granicu formata, dok nezavisni testovi i dalje proveravaju njegovu ispravnost. |

#### Mali primer rasporeda

Pretpostavimo da uređeni zapisi `alpha`, `beta` i `gamma` formiraju dva bloka: blok 0 počinje sa `alpha`, a blok 1 sa `gamma`. Retki indeks sadrži dve stavke, ne tri: `(alpha → block 0)` i `(gamma → block 1)`. Pretraga za `beta` binarnom pretragom dolazi do stavke `alpha` i čita blok 0. Pretraga za `delta` takođe bira blok 0 ili može biti odbačena validiranim granicama/filterom, zavisno od metapodataka; nikada ne zahteva skeniranje oba bloka samo zato što `delta` ne postoji.

## 18. Manifest

### Objašnjenje za nastavu: manifest je zvanična lista fajlova

Direktorijum može sadržati privremene fajlove, stare fajlove ili potpuno upisane orphan SSTable fajlove. Oporavak ne sme zaključivati o merodavnosti na osnovu imena fajlova. Čita jedan važeći manifest, a taj manifest navodi tačan objavljeni skup SSTable fajlova i opseg rednih brojeva koji je tamo već zaštićen.

Rečenica koju vredi napisati na tabli glasi:

> Finalizacija SSTable čini fajl kompletnim; zamena manifesta čini fajl delom baze.

Atomska zamena sprečava da pad izloži polovinu stare liste fajlova i polovinu nove. Tačna polja manifesta i pozivi za trajnost ostaju u ugovoru ispod; asistent treba samo da jasno održi ideju „zvanične liste“.

`MANIFEST.json` je potpun opis trenutnog objavljenog skupa SSTable fajlova. Nije istorija u koju se samo dopisuje.

Sadrži najmanje:

```json
{
  "formatVersion": 1,
  "generation": 7,
  "nextTableId": 12,
  "flushedThroughSequence": 812,
  "sstables": [
    {
      "tableId": 11,
      "file": "sst-00000000000000000011.sst",
      "minKey": "customer:0001",
      "maxKey": "customer:0999",
      "minSequence": 401,
      "maxSequence": 812,
      "entryCount": 377,
      "sizeBytes": 28194
    }
  ]
}
```

Ovo je logička šema. Timovi mogu dodavati polja. Ključevi projekta koriste standardizovan bezbedan ASCII alfabet, pa su `minKey` i `maxKey` obični JSON stringovi; binarni korisnički ključevi nisu deo ovog projekta.

Obavezna značenja:

- `generation` raste pri svakoj objavljenoj zameni manifesta;
- `nextTableId` je veći od svakog identifikatora tabele rezervisanog pre serijalizacije tog manifesta;
- `flushedThroughSequence = H` znači da je logički efekat svakog **važećeg trajnog zapisa mutacije** sa rednim brojem `<= H` ugrađen u objavljeno SSTable stanje;
- `sstables` je ceo merodavni skup, a ne razlika u odnosu na prethodno stanje.

„Ugrađen“ ne znači da se svaki istorijski WAL zapis i dalje pojavljuje kao zaseban SSTable zapis. Ako posle `PUT(alpha,A)` sa rednim brojem `5` sledi `PUT(alpha,B)` sa rednim brojem `9` u istom objavljenom prefiksu, zadržavanje `alpha @ 9 = B` ispravno ugrađuje i zamenjuje redni broj `5`. Tvrdnja high-water mark-a odnosi se na konačni logički efekat celog prefiksa, a ne na WAL arhivu identičnu bajt po bajt.

Redni brojevi mogu sadržati praznine. Praznina nije mutacija koja nije prošla flush. Na primer, važeći zapisi mogu imati redne brojeve `31`, `33` i `34` zato što pokušani redni broj `32` nikada nije postao važeći trajni okvir. Kada efekti sva tri važeća zapisa budu objavljeni, high-water mark može napredovati do `34`. Oporavak preskače važeće zapise `<= 34`; ne zahteva zapis za svaki ceo broj.

### 18.1 Atomska zamena manifesta

Za objavljivanje novog stanja:

1. serijalizovati kompletan sledeći manifest u `tmp/MANIFEST-<generation>.tmp`;
2. izvršiti force nad privremenim fajlom;
3. atomski ga preimenovati preko `lsm/MANIFEST.json` na istom sistemu fajlova;
4. izvršiti force nad direktorijumom `lsm/`;
5. tek tada objaviti novo stanje u memoriji i obrisati zastarele fajlove.

Tri bliska termina namerno su različita:

- **finalizovana SSTable:** njen kompletan privremeni fajl sinhronizovan je, preimenovan u konačno `.sst` ime i direktorijum `sst/` je sinhronizovan; to je trajan važeći orphan kandidat, ali još nije živo stanje baze;
- **trajno objavljen manifest:** kompletan sledeći manifest sinhronizovan je, atomski preimenovan u `MANIFEST.json` i direktorijum `lsm/` je sinhronizovan; oporavak sada tretira skup koji on referencira kao merodavan;
- **objavljen pogled tokom rada:** pokrenuti proces zamenio je reference na manifest/tabele u memoriji tako da odgovaraju trajno objavljenom manifestu.

Osim ako je izričito drugačije kvalifikovano, „objaviti SSTable“ u ovom dokumentu znači učiniti je merodavnom kroz trajno objavljen manifest, a ne samo dati njenom fajlu konačno ime.

#### Prolazak kroz objavljivanje

| Korak | Šta implementacija radi | Koje svojstvo bezbednosti stvara |
|---:|---|---|
| 1 | Polazi od najnovijeg validiranog manifesta, primenjuje planiranu promenu skupa tabela u memoriji, uvećava generaciju i serijalizuje **celo** sledeće stanje u privremeni fajl jedinstvenog imena. | Stari manifest ostaje netaknut tokom izgradnje novog. Upis kompletnog snapshot-a čini oporavak nezavisnim od nepotpunog lanca razlika metapodataka. Implementacija treba da validira kandidata pre bilo kog preimenovanja. |
| 2 | Izvršava force nad privremenim manifestom nakon upisa svih bajtova. | Atomsko preimenovanje menja samo ime; ne može učiniti trajnim neupisan ili samo keširan sadržaj fajla. Posle ovog koraka bajtovi kandidata kompletni su na podržanoj granici skladištenja, ali on još nije merodavan. |
| 3 | Atomski preimenuje privremeni fajl preko `MANIFEST.json` na istom sistemu fajlova. | Ovo je promena prostora imena: čitalac te putanje vidi ili kompletan stari ili kompletan novi fajl, nikada poluprepisanu mešavinu. Kopiranje praćeno brisanjem ne daje isto svojstvo. |
| 4 | Izvršava force nad roditeljskim direktorijumom `lsm/`. | Stavke direktorijuma su metapodaci sistema fajlova. Force samo nad fajlom ne uspostavlja obaveznu trajnost samog preimenovanja. Posle pada na toj granici oporavak može prihvatiti onaj kompletan manifest koji je sistem fajlova zadržao, pa oba moraju biti bezbedna. |
| 5 | Zamenjuje odgovarajući pogled na manifest u memoriji, pa povlači i na kraju briše objekte koji se više ne referenciraju. | Brisanje starih WAL ili SSTable ulaza pre nego što je novi manifest trajan može ostaviti obe predstave neupotrebljivim posle pada. Objavljivanje u memoriji posle trajnog objavljivanja takođe sprečava da pokrenuti proces opslužuje skup fajlova koji oporavak ne bi prepoznao. |

#### Razrađen primer: objavljivanje generacije 8

Generacija `7` referencira SSTable `{4, 9}`. Flush je potpuno izgradio SSTable `11`, pa kandidat generacije `8` referencira `{4, 9, 11}`. Dok se nad privremenim manifestom ne izvrši force i on ne bude preimenovan, generacija `7` ostaje merodavna, a SSTable `11` je samo orphan kandidat. Posle objavljivanja generacija `8` je merodavna. Ako stari WAL još nije obrisan, on je suvišan, ali bezbedan jer `flushedThroughSequence` govori oporavku koje zapise da preskoči.

Obavezni sistem fajlova Linux kontejnera mora podržavati atomsko preimenovanje. Java zamena manifesta koristi `Files.move(temp, manifest, ATOMIC_MOVE, REPLACE_EXISTING)`. Finalizacija SSTable koristi `ATOMIC_MOVE` na novorezervisanu konačnu putanju i tretira već postojeće odredište kao grešku dodele ID-ja/skladišta umesto da ga prepiše. Ako atomsko premeštanje nije podržano, operacija ne uspeva; ne sme neprimetno preći na kopiranje/brisanje ili neatomsku zamenu.

Mehanizam za force direktorijuma zavisi od platforme i mora biti implementiran i testiran u obaveznoj Linux slici. Java tim može otvoriti direktorijum kroz `FileChannel` koji to okruženje podržava; Go tim može otvoriti direktorijum i pozvati `Sync`. „Poziv za preimenovanje se završio“ nije zamena za obavezni force direktorijuma.

Ako pad nastupi posle preimenovanja, ali pre force poziva nad direktorijumom, oporavak može videti ili stari ili novi kompletan manifest. Oba stanja moraju biti bezbedna jer nijedan zastareli ulaz nije obrisan pre završetka objavljivanja.

### 18.2 Validacija manifesta

Pokretanje se prekida pre `READY` ako:

- JSON nije ispravan ili nedostaju obavezna polja;
- verzija formata nije podržana;
- generacije ili identifikatori krše dokumentovane granice;
- dve stavke navode isti fajl ili identifikator tabele;
- nedostaje referencirana SSTable;
- zaglavlje, blok podataka, redosled ključeva, indeks, Bloom filter, footer, kontrolna suma ili granica oblasti bilo koje referencirane SSTable ne prolaze validaciju;
- identitet SSTable ili deklarisani metapodaci protivreče manifestu;
- high-water mark vrednosti rednih brojeva nisu konzistentne.

Proces ne sme praviti „best effort“ manifest nabrajanjem sadržaja SSTable direktorijuma.

### 18.3 Dodela identifikatora tabela

Flush i compaction dobijaju identifikatore tabela iz jednog sinhronizovanog alokatora tokom rada. Isti identifikator nikada se konkurentno ne dodeljuje dvama izlazima.

Pri pokretanju, pre brisanja privremenih ili orphan tabela, izračunati:

```text
runtimeNextTableId = max(
    manifest.nextTableId,
    1 + greatest syntactically valid table ID found in sst/ or tmp/
)
```

Ako nijedno ime fajla ne sadrži ID, drugi član je `1`. Alokator vraća trenutni `runtimeNextTableId`, pa ga uvećava. Zato početni manifest sa `nextTableId = 1` zaista dodeljuje tabelu `1`, dok orphan tabela `12` pomera sledeću dodelu na najmanje `13`. Prekoračenje izaziva izričit otkaz umesto ponovne upotrebe ID-ja.

To sprečava sudar sa izlazom stvorenim pre pada, ali neobjavljenim. Preskakanje identifikatora je bezopasno. Identifikatori tabela identifikuju fajlove; ne uređuju zapise i ne smeju se koristiti kao zamena za redne brojeve zapisa.

---

# Deo IV — prelazi stanja i oporavak

## 19. Flush protokol

### Objašnjenje za nastavu: promena mesta na kome su isti podaci zaštićeni

Flush ne stvara nove logičke mutacije. Pre flush-a, zapise nepromenljive MemTable štite WAL segmenti. Flush upisuje iste te zapise u novu SSTable, čini je zvaničnom kroz manifest i tek onda uklanja WAL segmente koji su postali suvišni.

U svakom koraku koristite jedno pitanje: **ako proces ovde stane, koji trajni objekat i dalje štiti zapise?** Pre objavljivanja manifesta odgovor mora biti WAL. Posle objavljivanja odgovor može biti SSTable. Ako studenti obrišu WAL pre nego što mogu odgovoriti na to pitanje, pronašli su grešku koja gubi podatke.

Flush pretvara najstariju nepromenljivu MemTable u jednu SSTable i pomera high-water mark objavljenog prefiksa mutacija.

### 19.1 Obavezni redosled

1. Obezbediti da postoje aktivni WAL i aktivna MemTable.
2. Uzeti nepromenljivu MemTable izabranu po FIFO redosledu generacija.
3. Dodeliti nov identifikator tabele.
4. Upisati njen uređeni sadržaj u `tmp/sst-<id>.sst.tmp`.
5. Završiti sve blokove, indeks, filter, footer i kontrolne sume.
6. Izvršiti force nad privremenim SSTable fajlom.
7. Atomski ga preimenovati u `lsm/sst/sst-<id>.sst`.
8. Izvršiti force nad direktorijumom `lsm/sst/`.
9. Napraviti kompletan sledeći manifest sa novom tabelom i pomerenim `flushedThroughSequence`.
10. Objaviti manifest atomskim protokolom iz odeljka 18.
11. Atomski objaviti odgovarajuće stanje u memoriji i povući nepromenljivu MemTable.
12. Obrisati WAL segmente u celosti pokrivene vrednošću `flushedThroughSequence`.
13. Izvršiti force nad direktorijumom `lsm/wal/` posle brisanja.

### 19.2 Prolazak kroz flush

Flush je prenos odgovornosti. Na početku WAL nepromenljive generacije štiti njene potvrđene mutacije. Na kraju ih štiti SSTable referencirana manifestom. Svaki međukorak mora da očuva najmanje jednu merodavnu trajnu predstavu.

| Korak | Šta implementacija radi | Zašto je bezbedno ili neophodno |
|---:|---|---|
| 1 | Proverava da mehanizam ima važeći aktivni WAL/MemTable par. Ako ručni flush zatekne samo nepraznu aktivnu tabelu, najpre izvršava protokol rotacije da bi pisci mogli nastaviti u novoj generaciji. | Flush mora koristiti nepromenljiv snapshot, a ne mapu koju pisci menjaju. Ručni flush čiji je preuzeti cilj već pokriven vraća tačan `NO_OP` odgovor iz odeljka 23 umesto stvaranja beskorisne tabele. |
| 2 | Bira najstariju nepromenljivu generaciju i preuzima njene zapise, pridruženi WAL segment ili skup segmenata oporavka i najveći redni broj. | FIFO redosled čuva svojstvo high-water prefiksa. Flush generacije `9` pre generacije `8` koja čeka, uz tvrdnju o višoj granici, izazvao bi da oporavak preskoči važeće WAL podatke koji nikada nisu ušli u SSTable. Oporavljenu nepromenljivu generaciju može štititi više starih segmenata i svi ostaju dok ih objavljivanje ne pokrije. |
| 3 | Rezerviše ID tabele bez sudara kroz alokator iz odeljka 18.3. | ID povezuje ime fajla, SSTable zaglavlje/footer, stavku manifesta, status i izlaz pregleda. Identifikuje izlaz, ali ne određuje svežinu zapisa. |
| 4 | Strimuje nepromenljivu mapu po redosledu ključeva u privremenu SSTable putanju. Upisuje zadržanu verziju svakog ključa, uključujući tombstone. | Privremeno ime sprečava da nepotpun fajl izgleda spreman za objavljivanje. Strimovanje iz uređenog nepromenljivog ulaza daje uređen izlaz bez učitavanja još jedne potpune kopije u memoriju. |
| 5 | Završava preostale blokove podataka, njihove kontrolne sume, retki indeks, Bloom filter, metapodatke i footer, pa zatvara logički format fajla. | Fajl koji sadrži samo zapise podataka još nije čitljiv jer mu mogu nedostajati indeks i footer. SSTable postaje strukturno kompletna tek kada se finalizuju sve obavezne oblasti i offset-i. |
| 6 | Izvršava force nad završenom privremenom SSTable. | Stari WAL je i dalje merodavan, pa greška force poziva može bezbedno prekinuti flush. Mehanizam ne sme staviti fajl u manifest samo zato što su se svi pozivi za upis završili. |
| 7 | Atomski preimenuje kompletan privremeni izlaz u konačno `.sst` ime. | To sprečava da druge komponente i oporavak vide delimično izgrađen konačni fajl. Fajl je sada važeći orphan kandidat, ali još nije stanje baze. |
| 8 | Izvršava force nad direktorijumom `sst/` tako da konačno ime fajla bude trajno pre nego što ga bilo koji manifest referencira. | Prethodno objavljivanje manifesta moglo bi stvoriti trajnu referencu na ime fajla koje nestaje posle pada. Smer zavisnosti mora biti „trajan fajl, pa trajna referenca“. |
| 9 | Ponovo računa promenu nad najnovijim manifestom, dodaje novu tabelu, čuva nepovezane konkurentne promene i pomera high-water mark tačno kroz ovu FIFO generaciju. | Metapodaci kandidata opisuju prelaz. Rebase sprečava da konkurentni compaction ili flush bude slučajno izbrisan manifestom sastavljenim iz starog snapshot-a. |
| 10 | Koristi kompletan atomski protokol manifesta da učini SSTable merodavnom. | Ovo je granica trajnog objavljivanja. Pre nje oporavak koristi WAL; posle nje može koristiti tabelu i preskočiti WAL zapise zaključno sa novim high-water mark-om. |
| 11 | Zamenjuje odgovarajući pogled na skup fajlova u memoriji i povlači nepromenljivu MemTable. Budi pisce koji čekaju zbog backpressure-a. | Tekuća čitanja moraju atomski preći sa starih na nove izvore. Ranije povlačenje memorije stvorilo bi rupu u čitanju; njeno trajno zadržavanje rasipalo bi memoriju i otežalo razumevanje izvora. |
| 12 | Briše samo WAL segmente čiji je najveći važeći redni broj manji od ili jednak novobjavljenom high-water mark-u. | Brisanje je čišćenje, a ne objavljivanje. Zaostali pokriveni WAL je bezbedan jer ga replay preskače. Prerano obrisan nepokriveni WAL može izgubiti potvrđene podatke i ne može se popraviti iz trenutnih SSTable fajlova. |
| 13 | Izvršava force nad WAL direktorijumom posle brisanja. | To čini čišćenje trajnim i sprečava ponovljeno vraćanje zastarelih segmenata posle ponovnog pokretanja. Otkaz ovde ne čini već objavljene podatke nevažećim; oporavak može jednostavno ponovo zateći i ukloniti suvišan WAL. |

#### Razrađen primer: gde su podaci zaštićeni

Pretpostavimo da nepromenljiva generacija `5` sadrži redne brojeve mutacija `31–40`, njen WAL je `wal-...05.log`, a aktivna generacija sadrži redne brojeve `41–47` u drugom WAL-u.

- Pre koraka 10, redne brojeve `31–40` štiti WAL 5. Privremena ili konačna, ali nereferencirana SSTable sme biti obrisana posle pada.
- U koraku 10 novi manifest referencira SSTable 12 i pomera `flushedThroughSequence` sa `30` na `40`.
- Posle koraka 10 SSTable 12 štiti logičke efekte rednih brojeva `31–40`. WAL 5 možda i dalje postoji, ali oporavak preskače njegove pokrivene zapise.
- WAL za redne brojeve `41–47` nije pokriven i mora ostati. Flush ne sme da ga obriše samo zato što mu je ID segmenta numerički blizak.

Izgradnja fajla može teći konkurentno sa čitanjima i novim upisima. Objavljivanje i povlačenje moraju izgledati atomski čitaocima.

### 19.3 Ishodi pada tokom flush-a

| Poslednji završen trajni korak | Merodavno za oporavak | Obavezno čišćenje |
|---|---|---|
| Pre force poziva nad SSTable | Stari manifest + WAL | Obrisati privremeni izlaz. |
| Force nad SSTable završen, pre konačnog preimenovanja | Stari manifest + WAL | Obrisati privremeni izlaz. |
| Konačna SSTable postoji, pre novog manifesta | Stari manifest + WAL | Obrisati nereferenciranu konačnu SSTable. |
| Novi manifest objavljen, stari WAL još postoji | Novi manifest + WAL iznad high-water mark-a | Preskočiti pokrivene WAL zapise, pa obrisati zastareli segment. |
| Stari WAL obrisan | Novi manifest | Normalno pokretanje. |

Potvrđeni upis zaštićen je sve vreme: pre objavljivanja manifesta WAL-om, a posle objavljivanja referenciranom SSTable.

## 20. Compaction protokol

### Objašnjenje za nastavu: zamena fajlova bez promene odgovora

Compaction čita više objavljenih uređenih fajlova, razrešava višestruke verzije i upisuje zamenske fajlove. U ovoj kontrolnoj tački zadržava tombstone zapise. Novi fajlovi postaju merodavni samo kroz zamenski manifest; stari ulazni fajlovi brišu se tek nakon toga.

Asistent može proveriti ideju skeniranjem pre i posle: lista fajlova može da se promeni, ali svaki odgovor `GET` i `SCAN` mora ostati identičan. Pad pre objavljivanja manifesta ostavlja stari skup merodavnim. Pad posle objavljivanja ostavlja novi skup merodavnim čak i ako stari fajlovi još nisu očišćeni.

Checkpoint 1 koristi namerno jednostavan **major compaction**.

### 20.1 Izbor i okidač

- Automatski compaction pokreće se kada su objavljene najmanje četiri SSTable.
- Administrativni API može izričito zatražiti compaction.
- Jedan compaction bira stabilan snapshot svih SSTable objavljenih u trenutku izbora.
- **RECOMMENDED BASELINE:** jedna brava održavanja serijalizuje cele flush i compaction poslove; izgradnje se ne preklapaju.
- **TEAM CHOICE:** izgradnje se mogu preklapati. U tom dizajnu kasniji flush može objaviti tabelu koju tekući compaction nije izabrao.
- **REQUIRED u svakom dizajnu:** objavljivanje manifesta je serijalizovano, a svaki objavljivač učitava najnoviji manifest i ponovo validira pretpostavke o ulazima dok drži zaštitu objavljivanja/mehanizma.

Konkretno, posle oporavka pri pokretanju i posle svakog objavljivanja manifesta, spreman mehanizam proverava broj objavljenih tabela. Ako ih ima najmanje četiri i nijedan automatski compaction već nije u redu ili u toku, stavlja jedan u red. Po završetku tog posla proverava ponovo jer preklopljeni flush može i dalje ostaviti četiri ili više tabela. Okidač ne mora odlagati odgovor mutacije u prvom planu, ali ne sme biti neprimetno zaboravljen; stanje reda/izvršavanja vidljivo je u statusu skladišta. Ručni poziv može sažeti dve ili više tabela iako je automatski prag četiri.

### 20.2 Pravilo spajanja

Compactor obavlja k-struko spajanje izabranih ulaznih tabela:

- za svaki ključ zadržava zapis sa najvećim rednim brojem;
- zadržava tombstone zapise;
- čuva rastući redosled ključeva;
- pravi nov retki indeks i Bloom filter;
- upisuje jednu novu izlaznu SSTable, osim ako je ulazni skup prazan.

Uklanjanje tombstone zapisa (garbage collection) zabranjeno je u Checkpoint 1. Bez zasebno dokazanog pravila pokrivenosti, brisanje tombstone zapisa moglo bi oživeti stariju vrednost iz neizabranog ili kasnije viđenog izvora.

### 20.3 Obavezni redosled objavljivanja

1. Preuzeti identitete izabranih ulaznih tabela pod stabilnim pogledom na manifest.
2. Spojiti ih u jednu privremenu izlaznu SSTable.
3. Izvršiti force nad završenim izlaznim fajlom.
4. Atomski ga preimenovati u konačno SSTable ime.
5. Izvršiti force nad SSTable direktorijumom.
6. Proveriti da izabrani ulazi i dalje mogu biti zamenjeni.
7. Objaviti kompletan nov manifest koji uklanja izabrane ulaze i dodaje izlaz.
8. Objaviti odgovarajuće stanje u memoriji.
9. Obrisati zastarele ulazne fajlove.
10. Izvršiti force nad SSTable direktorijumom posle brisanja.

### 20.4 Prolazak kroz compaction

Compaction menja fizičku predstavu, a ne logički sadržaj. Ako `GET` ili `SCAN` vrati drugačiji rezultat samo zato što je compaction izvršen, razrešavanje verzija ili objavljivanje je neispravno.

| Korak | Šta implementacija radi | Zašto je potrebno |
|---:|---|---|
| 1 | Pod stabilnim pogledom na manifest beleži izabrane ID-jeve ulaza, njihove metapodatke i osnovnu generaciju manifesta. Preuzima bezbedne reference za čitanje tih nepromenljivih fajlova. | Spajanje mora imati definisan ulazni skup. Preuzimanje ID-jeva daje objavljivanju precizan uslov za ponovnu validaciju umesto poređenja neodređenih brojeva tabela. To ostaje korisno čak i kada serijalizacija održavanja u osnovnom dizajnu čini proveru trivijalno uspešnom. |
| 2 | Otvara uređene iteratore izabranih tabela i obavlja k-struko spajanje u privremeni izlaz. Za svaki ključ čuva zapis sa najvećim rednim brojem i zadržava tombstone zapise. | Nadovezivanje bi narušilo redosled i očuvalo sukobljene verzije. Izbor prema starosti tabele umesto prema rednom broju može vratiti zastarele podatke. Izbacivanje tombstone zapisa bez dokazanog pravila pokrivenosti može oživeti stariju vrednost. |
| 3 | Završava kompletnu izlaznu SSTable i izvršava force, uključujući njen nov indeks, filter, metapodatke i kontrolne sume. | Ulazi su i dalje merodavni, pa se pri svakom otkazu izgradnje ili sinhronizacije izlaz može odbaciti bez logičke štete. Izlaz bez izvršenog force poziva ne može bezbedno zameniti trajne ulaze. |
| 4 | Atomski premešta izlaz na njegovo konačno ime tabele. | Time se završen privremeni fajl pretvara u važećeg kandidata sa konačnim imenom. I dalje ostaje orphan dok ga manifest ne referencira. |
| 5 | Izvršava force nad SSTable direktorijumom. | Konačno ime mora biti trajno pre nego što manifest zavisi od njega. To je isti redosled zavisnosti koji koristi flush. |
| 6 | Preuzima zaštitu objavljivanja manifesta/mehanizma, učitava najnoviji trenutni manifest i potvrđuje da je svaki izabrani ulaz još prisutan i još referencira očekivani nepromenljivi fajl. | U osnovnom serijalizovanom modelu ovo treba da uspe. U dizajnu sa preklapanjem, flush ili drugi dozvoljeni objavljivač može promeniti generaciju. Compactor sme da sačuva nepovezane dodatke, ali ne sme ukloniti ulaz na osnovu zastarelih pretpostavki. |
| 7 | Pravi i atomski objavljuje kompletan manifest ponovo izračunat nad najnovijim stanjem: uklanja tačno izabrane ulaze, dodaje izlaz, zadržava svaku nepovezanu trenutnu tabelu i čuva trenutni flushed high-water mark. | Jedan atomski prelaz metapodataka sprečava da oporavak izabere slučajnu mešavinu, kao što su istovremeno nedostajući ulazi i izlaz. Compaction nije prebacio nove WAL podatke kroz flush, pa ne sme samostalno pomerati `flushedThroughSequence`. |
| 8 | Objavljuje isti nov skup tabela novim čitaocima, dok postojeći čitaoci zadržavaju bezbedne reference na prethodni nepromenljivi pogled. | Novi zahtevi treba da prestanu da koriste suvišne ulaze, ali čitalac koji je počeo pre objavljivanja mora moći da završi konzistentno. Nepromenljivi pogledi čine ovu predaju razumljivom. |
| 9 | Kada nijedan čitalac više ne može koristiti stare reference fajlova, briše izabrane ulazne SSTable. | Fizičko brisanje je namerno poslednje. Pad pre brisanja ostavlja bezopasne orphan fajlove; brisanje pre objavljivanja manifesta može uništiti jedinu merodavnu predstavu. |
| 10 | Izvršava force nad SSTable direktorijumom posle brisanja. | Time se čišćenje trajno završava. Ako ne uspe, manifest i dalje štiti ispravnost i oporavak može prepoznati zaostale ulaze kao orphan fajlove. |

#### Razrađen primer: verzije i opciono konkurentni flush

Izabrani ulazi sadrže:

- SSTable 4: `alpha @ 10 = A`, `beta @ 11 = B`;
- SSTable 7: `alpha @ 18 = DELETE`, `gamma @ 19 = G`.

Izlaz compaction operacije zadržava `alpha @ 18 = DELETE`, `beta @ 11 = B` i `gamma @ 19 = G`. U implementaciji sa preklapanjem održavanja, flush može objaviti SSTable 9 sa `delta @ 25 = D` dok to spajanje traje. Pri objavljivanju compaction ponovo računa promenu nad najnovijim manifestom, zamenjuje samo tabele 4 i 7 svojim izlazom i čuva tabelu 9. U preporučenoj serijalizovanoj osnovi flush jednostavno čeka i objavljuje posle toga. Oba ishoda su ispravna. Nijedan dizajn ne poredi ID-jeve tabela da bi odlučio da li je zapis noviji.

Ako su se uslovi za zamenu promenili, odbaciti izlaz kao orphan i pokušati kasnije. Nikada ne objavljujte manifest izračunat na osnovu zastarelih pretpostavki.

### 20.5 Ishodi pada tokom compaction operacije

| Trenutak pada | Merodavno stanje posle oporavka |
|---|---|
| Pre objavljivanja izlaznog manifesta | Stare ulazne SSTable; izlaz je privremen ili orphan. |
| Posle objavljivanja izlaznog manifesta, pre brisanja ulaza | Nova izlazna SSTable; stari ulazi su orphan fajlovi. |
| Tokom brisanja orphan fajlova | Manifest ostaje merodavan; čišćenje se nastavlja. |

Čitaoci koji već koriste stari nepromenljivi pogled na manifest smeju da završe pre fizičkog brisanja njegovih fajlova. Implementacija mora uskladiti životni vek čitalaca ili odložiti brisanje tako da nikada ne ukloni fajl koji je još u aktivnoj upotrebi.

## 21. Oporavak pri pokretanju

### Objašnjenje za nastavu: obnova iz merodavnog stanja, pa iz dnevnika

Oporavak prati dokaze utvrđenim redosledom:

1. preuzeti isključivo vlasništvo nad direktorijumom;
2. učitati i validirati manifest;
3. validirati svaku SSTable koju on navodi;
4. skenirati WAL segmente redom i obraditi samo dozvoljeni nepotpun završetak;
5. ponovo primeniti važeće zapise novije od high-water mark-a manifesta bez njihovog ponovnog dopisivanja;
6. stvoriti novu aktivnu WAL/MemTable generaciju;
7. izložiti spremnost tek kada je celo stanje upotrebljivo.

Asistent treba da naglasi da je čišćenje podređeno ispravnosti. Dodatni orphan fajl prihvatljiv je do čišćenja; neprimetno ignorisanje oštećenog referenciranog fajla ili gubitak važećeg nepokrivenog WAL zapisa nisu. „Idempotentan oporavak“ znači da posle drugog pada tokom ovih koraka isti postupak oporavka može ponovo da se izvrši bez dupliranja ili gubitka mutacije.

Proces mora ostati `NOT_READY` dok svaki obavezni korak ne uspe.

### 21.1 Obavezni algoritam oporavka

1. Preuzeti isključivo vlasništvo nad direktorijumom baze.
2. Validirati ili bezbedno nastaviti inicijalizaciju `node.json` i obaveznih direktorijuma.
3. Učitati trenutni manifest ili atomski stvoriti početni prazan manifest samo za dokazano novu/nepotpuno inicijalizovanu praznu bazu.
4. Strimovanjem validirati kompletan sadržaj i metapodatke svake SSTable referencirane manifestom.
5. Klasifikovati fajlove koji nisu WAL kao referencirane, privremene ili orphan i identifikovati kandidate za WAL segmente bez pretpostavke o pokrivenosti njihovih rednih brojeva.
6. Ukloniti bezbedne privremene i orphan fajlove; izvršiti force nad obuhvaćenim direktorijumima.
7. Čitati WAL segmente rastućim redosledom identifikatora segmenta.
8. Validirati svako zaglavlje segmenta i svaki okvir zapisa.
9. Odseći i izvršiti force samo za nepotpun završni WAL okvir na fizičkom EOF-u.
10. Ponovo primeniti zapise čiji je redni broj veći od `flushedThroughSequence` u jednu oporavljenu nepromenljivu MemTable, ako takvi zapisi postoje.
11. Postaviti sledeći redni broj na `max(flushedThroughSequence, greatest valid WAL sequence) + 1`.
12. Dodeliti i trajno finalizovati nov aktivni WAL segment protokolom stvaranja iz odeljka 16, pa ga upariti sa novom praznom aktivnom MemTable. Oporavak nikada ne nastavlja dopisivanje u ranije korišćen segment.
13. Obrisati stare prazne WAL segmente i segmente potpuno pokrivene objavljenim high-water mark-om; zadržati svaki segment koji štiti oporavljenu nepromenljivu generaciju i novi aktivni segment.
14. Rekonstruisati indekse, filtere i nepromenljive metapodatke u memoriji potrebne za čitanja.
15. Izložiti `READY` tek kada sva validacija i rad oporavka uspeju.

### 21.2 Prolazak kroz oporavak

Oporavak nije „učitaj svaki fajl koji deluje korisno“. To je postupak dokazivanja koji polazi od jednog merodavnog manifesta, validira svaki objekat od kog on zavisi i ponovo primenjuje samo WAL sufiks koji taj manifest već ne predstavlja.

| Korak | Šta oporavak radi | Zašto je ovaj redosled obavezan |
|---:|---|---|
| 1 | Preuzima isključivu bravu baze pre pregleda ili menjanja trajnog stanja. | Dva procesa koji se oporavljaju ili opslužuju isti volumen mogla bi oba skratiti WAL, dodeliti isti ID, brisati fajlove onog drugog ili konkurentno dopisivati. Otkrivanje drugog vlasnika bezbednije je od pokušaja koordinacije koju projekat ne implementira. |
| 2 | Proverava stabilan identitet čvora, verziju formata, konfigurisanu putanju i obavezne direktorijume. Nastavlja samo usko definisan slučaj prazne inicijalizacije opisan ispod. | Oporavak mora razlikovati „novu praznu bazu“ od „postojeće baze kojoj nedostaju fajlovi“. Slepo ponovno stvaranje nedostajućeg direktorijuma ili fajla identiteta može pretvoriti gubitak podataka u naizgled zdrav prazan čvor. |
| 3 | Čita i parsira `MANIFEST.json`; stvara početni prazan manifest samo kada nema WAL ni SSTable fajlova i korak 2 je utvrdio važeći odgovarajući `node.json`. | To omogućava bezbedan nastavak posle pada između prvog stvaranja identiteta i manifesta. Ako bilo koji WAL/SSTable postoji, a manifest nedostaje, pokretanje ne uspeva jer oporavak ne može dokazati koji su podaci objavljeni. Žive tabele definiše manifest, a ne nabrajanje direktorijuma. |
| 4 | Validira strukturu manifesta, pa strimuje svaku referenciranu SSTable i proverava identitet, svaki blok/kontrolnu sumu i redosled ključeva, indeks, filter, footer, granice i slaganje sa manifestom bez zadržavanja celog odeljka podataka. | `CP1-SST-006` zahteva da oštećenje bilo koje referencirane oblasti prekine pokretanje, umesto čekanja na slučajnu kasniju pretragu. Validacija prethodi čišćenju da oporavak nikada ne briše dokaze oslanjajući se na neispravan merodavni izvor. Čitanja tokom rada i dalje ponovo proveravaju blokove kojima pristupaju. |
| 5 | Poredi stvarne stavke direktorijuma sa važećim manifestom. Klasifikuje SSTable i privremene fajlove kao referencirane, privremene ili orphan i prikuplja WAL imena kao kandidate čijim zaglavljima i zapisima još ne veruje. | Odluke o čišćenju izvode se iz merodavnog stanja, a ne samo iz imena fajlova. Konačni `.sst` fajl odsutan iz manifesta je orphan čak i kada su sve kontrolne sume važeće; referencirani fajl nikada nije orphan samo zato što deluje staro. Pokrivenost WAL-a ne može se bezbedno utvrditi dok kasniji koraci ne validiraju i skeniraju segmente. |
| 6 | Briše dokazano privremene ili orphan fajlove, pa izvršava force nad svakim obuhvaćenim direktorijumom. Ne briše nijedan WAL čija pokrivenost rednih brojeva nije utvrđena. | Napušteni izlaz ne sme kasnije izazvati sudar pri dodeli ili zbuniti inspector-e. Samo čišćenje je bezbedno pri padu: ako oporavak stane tokom brisanja, ponovljena klasifikacija prema nepromenjenom manifestu daje isti zaključak. |
| 7 | Uređuje WAL segmente prema njihovim validiranim ID-jevima i skenira ih od najstarijeg ka najnovijem. | Redni broj zapisa predstavlja redosled mutacija, a redosled segmenata govori kako su raspoređene generacije dopisivanja. Redosled listanja sistema fajlova i vreme izmene nisu signali ispravnosti. |
| 8 | Validira zaglavlja segmenata, ograničene dužine okvira, vrste operacija, redne brojeve i kontrolne sume pre primene zapisa. Sprovodi strogo rastući redosled rednih brojeva. | Replay nikada ne sme tumačiti proizvoljne ili oštećene bajtove kao mutaciju. Primena pre otkrivanja oštećenja mogla bi privremeno izložiti izmišljeno stanje ili doneti delimične odluke o čišćenju na osnovu njega. |
| 9 | Ako i samo ako fizički EOF preseca poslednji očekivani okvir, skraćuje fajl do početnog offset-a tog okvira i izvršava force nad popravljenim fajlom. Kompletan okvir sa lošom kontrolnom sumom prekida oporavak. | Nepotpun završni okvir ima jedno bezbedno tumačenje: dopisivanje je stalo pre završetka i nikada nije potvrđeno. Kompletan okvir sa lošom kontrolnom sumom može odražavati oštećenje potvrđene mutacije; nagađanje da sme biti odbačen neprimetno bi oslabilo trajnost. Force skraćenja čini drugi pad tokom oporavka idempotentnim. |
| 10 | Za svaki važeći zapis iznad `flushedThroughSequence` primenjuje pravilo pobede najvećeg rednog broja u jednu oporavljenu MemTable bez ponovnog dopisivanja zapisa. Zamrzava tu tabelu kao nepromenljivu generaciju oporavka povezanu sa svim starim WAL segmentima koji je štite. Ako nema zapisa za replay, ne stvara oporavljenu nepromenljivu tabelu. | High-water mark sprečava da se zapisi već ugrađeni u SSTable ponovo primene kao nov posao. Ponovno dopisivanje tokom replay-a uvećavalo bi dnevnik pri svakom restartu. Razdvajanje ponovo primenjenih podataka od sledeće aktivne generacije čuva i pravilo da se WAL briše tek kada je objavljena tačno ona memorijska generacija koju štiti. |
| 11 | Računa sledeći redni broj kao broj za jedan veći od maksimuma objavljenog high-water mark-a i svakog viđenog važećeg WAL rednog broja, uključujući potisnute verzije. | Sledeći broj ne sme da se sudari sa trajnim zapisom samo zato što je taj zapis prepisan u oporavljenoj MemTable. Praznine su bezbedne; ponovna upotreba nije. |
| 12 | Dodeljuje ID segmenta iznad svakog pronađenog WAL ID-ja, trajno finalizuje nov WAL kroz privremeni upis, force fajla, atomsko preimenovanje i force WAL direktorijuma i atomski ga uparuje sa novom praznom aktivnom MemTable. Ne dopisuje u segment korišćen pre pada. ID-jevi WAL segmenata i SSTable su zasebni prostori imena. | Novi upisi sada imaju jednu jasnu generaciju posle oporavka. Oporavljena nepromenljiva tabela ostaje zaštićena starim ponovo primenjenim WAL segmentima dok je flush ne objavi. Ako oporavak padne nakon stvaranja novog praznog segmenta, sledeći oporavak može bezbedno da ga klasifikuje i stvori još jedan; preskočeni ID-jevi ne utiču na logičko stanje. |
| 13 | Briše stare prazne WAL segmente i segmente čiji je kompletan opseg rednih brojeva na ili ispod high-water mark-a manifesta, pa izvršava force nad WAL direktorijumom. Zadržava sve segmente sa ponovo primenjenim zapisima i novi aktivni segment. | Pokriveni segmenti su suvišni jer objavljene SSTable već štite njihove logičke efekte. WAL zapisi iznad granice i dalje su neophodni jer štite oporavljenu nepromenljivu generaciju, čak i ako je susedni stariji segment obrisan. Napušten prazan segment ne nosi mutaciju i može bezbedno da se očisti kada više nije aktivan. |
| 14 | Gradi ograničene reader-e u memoriji: validirane retke indekse, Bloom filtere, metapodatke tabela, oporavljeno MemTable stanje i trenutni nepromenljivi pogled na manifest. | Otvaranje HTTP porta pre postojanja ovih struktura može usmeriti čitanja kroz nepotpuno stanje ili navesti implementaciju da kao prečicu učita cele SSTable. Otkazi izgradnje zadržavaju čvor nespremnim. |
| 15 | Atomski izlaže kompletno stanje mehanizma i tek tada vraća `200` iz provere spremnosti. | `READY` je tvrdnja o ispravnosti: zahtevi sada mogu da se oslone na sve potvrđene podatke, validaciju fajlova i WAL spreman za pisanje. Aktivan administrativni server može postojati ranije, ali klijentski saobraćaj ne sme se trkati sa oporavkom. |

#### Razrađen primer oporavka

Manifest je generacije `12`, referencira dve važeće SSTable i navodi `flushedThroughSequence = 40`. WAL segment 6 sadrži važeće zapise `41–47`; njegovi završni bajtovi su samo prefiks okvira za redni broj `48`.

1. Oporavak validira manifest i obe referencirane tabele.
2. Validira zapise `41–47`, prepoznaje strogo nepotpun završetak za `48`, skraćuje do početka okvira i izvršava force skraćenja.
3. Ponovo primenjuje `41–47` u jednu oporavljenu nepromenljivu MemTable jer su iznad `40`. Ne primenjuje ponovo niti rekonstruiše redne brojeve `1–40` iz zastarelog WAL-a jer su njihovi efekti već u SSTable.
4. Sledeći redni broj mutacije postaje `48`; nepotpun pokušani zapis nikada nije trajno posedovao taj redni broj.
5. Oporavak stvara i prinudno sinhronizuje nov WAL segment uparen sa praznom aktivnom MemTable, stavlja oporavljenu nepromenljivu generaciju u red za flush, gradi strukture za čitanje i zatim postaje spreman.

Ako bi okvir za `48` bio kompletan, ali sa pogrešnom kontrolnom sumom, korak 2 bi umesto toga prebacio čvor u `FAILED`. Oporavak nema dokaz da odbacivanje tog kompletnog zapisa čuva potvrđene podatke.

Oporavak mora moći da se ponovo pokrene. Ako proces padne posle bilo kog koraka čišćenja, skraćivanja završetka, replay-a ili stvaranja novog segmenta, ponovno izvršavanje istog algoritma mora biti bezbedno.

### 21.3 Pravilo ponovne primene (replay)

Za svaki važeći WAL zapis sa `sequence > flushedThroughSequence`:

- primeniti ga po pravilu pobede najvećeg rednog broja;
- ne upisivati drugu kopiju zapisa u WAL samo zato što se ponovo primenjuje;
- očuvati tombstone zapise potpuno isto kao vrednosti;
- brojati ponovnu primenu radi vidljivosti stanja.

Oporavljena nepromenljiva generacija sme premašiti normalni MemTable prag jer replay ne sme odbacivati važeće WAL zapise. Mehanizam može izvršiti njen flush pre spremnosti ili je staviti u red za neposredni flush posle spremnosti. Dok taj flush ne objavi rezultat, aktivna generacija može prihvatati upise, ali ako se napuni, primenjuje normalno backpressure pravilo jedne nepromenljive generacije. Izabrano ponašanje spremnosti mora biti determinističko i dokumentovano.

### 21.4 Otkazi oporavka

Čvor prelazi u `FAILED`, ostaje nespreman i emituje preciznu dijagnostiku kada naiđe na:

- kompletan WAL zapis sa lošom kontrolnom sumom;
- nevažeći WAL redosled ili uokvirivanje van dozvoljenog prekinutog završetka;
- neispravan ili nekonzistentan manifest;
- nedostajuću ili oštećenu referenciranu SSTable, uključujući oštećenje bloka podataka, indeksa, Bloom filtera ili footer-a;
- nepodržanu verziju formata na disku;
- nemogućnost preuzimanja isključivog vlasništva nad direktorijumom;
- nemogućnost stvaranja ili force sinhronizacije bezbednog aktivnog WAL-a.

Testovi moraju moći da razlikuju ovaj rezultat od zdrave prazne baze.

## 22. Mašina stanja tokom rada

```mermaid
stateDiagram-v2
    [*] --> RECOVERING
    RECOVERING --> SERVING: validacija i replay uspevaju
    RECOVERING --> FAILED: oštećenje ili I/O otkaz
    SERVING --> BACKPRESSURED: nepromenljiva tabela blokira rotaciju
    BACKPRESSURED --> SERVING: flush objavljuje
    SERVING --> FAILED: neizvestan WAL ili fatalan storage I/O
    BACKPRESSURED --> FAILED: fatalan storage I/O
    FAILED --> [*]: potreban restart procesa
```

*Mapa stanja tokom rada — pri pokretanju se trajno stanje validira pre opsluživanja; normalan rad može privremeno usporiti upise backpressure-om; neizvesno stanje trajnosti je završno za taj proces i zahteva oporavak pri ponovnom pokretanju.*

### Kako čitati mapu stanja tokom rada

Dijagram stanja opisuje dozvoljene prelaze, a ne samo oznake koje izlaže health endpoint:

1. Svaka instanca procesa počinje u `RECOVERING`. Ne sme opsluživati obične zahteve dok validacija manifesta, otvaranje SSTable, WAL replay i stvaranje novog WAL-a nisu završeni.
2. Uspešan oporavak ulazi u `SERVING`. To je normalan režim lokalnog mehanizma.
3. Ako se aktivna MemTable napuni dok jedna nepromenljiva generacija još čeka objavljivanje, mehanizam ulazi u `BACKPRESSURED`. Čitanja mogu ostati dostupna, dok novi upisi bezbedno čekaju ili dostižu svoj definisani timeout.
4. Uspešan flush uklanja prepreku rotaciji i vraća mehanizam u `SERVING`.
5. Oštećenje, neizvestan WAL I/O ili druga fatalna greška skladišta vode u `FAILED`. Namerno nema strelice u istom procesu od `FAILED` nazad ka `SERVING`; oporavak pri pokretanju mora ponovo uspostaviti kojem trajnom stanju se veruje.

`SERVING` i `BACKPRESSURED` su interni režimi ispod zajedničke vrednosti životnog ciklusa `READY`. Polja za vidljivost stanja razlikuju ih bez uvođenja nove lifecycle enum vrednosti za sve kontrolne tačke.

**Ideja ispravnosti.** Backpressure je kontrolisani uslov napredovanja; otkaz je gubitak bezbednih dokaza. Tretiranje oba kao generičkog izuzetka ili izaziva nepotrebne prekide rada ili dopušta upise posle neizvesnog završetka.

**Posledica po implementaciju.** Centralizujte prelaze stanja i učinite ih vidljivim. Pisci koji čekaju moraju osloboditi brave potrebne flush-u, a fatalni prelaz mora probuditi one koji čekaju da bi dobili neuspeh umesto da zauvek ostanu blokirani.

**Česta pogrešna interpretacija.** Ne pretpostavlja se da restart popravlja oštećenje. On samo ponovo pokreće oporavak; ako merodavni bajtovi ostanu nevažeći, i naredni proces mora ući u `FAILED`.

`SERVING` i `BACKPRESSURED` su režimi lokalnog mehanizma, a ne dodaci zajedničkom lifecycle enum-u. Oba normalno prijavljuju životni ciklus `READY`; razlikuju ih `writeBackpressure` i polja održavanja. Health endpoint prijavljuje zajednička stanja životnog ciklusa `RECOVERING`, `READY` ili `FAILED`.

---

# Deo V — kontrola, pregled i ubrizgavanje otkaza

## 23. Administrativne operacije

Checkpoint 1 dodaje ove operacije zajedničkom administrativnom API-ju:

| Metod i putanja | Obavezno ponašanje |
|---|---|
| `POST /admin/v1/storage/flush` | Preuzeti ciljni redni broj mutacije, izvršavati flush po FIFO redosledu dok cilj ne bude objavljen i sačekati završetak. |
| `POST /admin/v1/storage/compact` | Preuzeti i sažeti trenutni objavljeni skup SSTable koji ispunjava uslove, pa sačekati završetak. |
| `GET /admin/v1/storage/status` | Vratiti stanje životnog ciklusa, MemTable, WAL-a, manifesta, SSTable, održavanja i backpressure-a. |
| `POST /admin/v1/storage/stats/reset` | Resetovati testne brojače koje je bezbedno resetovati; nikada ne menjati sadržaj baze. |

Dva `POST` endpoint-a za održavanje prihvataju ili prazno telo ili JSON objekat `{}`. Poštuju `X-Request-Timeout-Ms`. Ručni pozivi održavanja su idempotentni u odnosu na logički sadržaj ključ/vrednost: ponavljanje može ponovo promeniti fizičke fajlove, ali ne sme promeniti ono što vraćaju `GET` ili `SCAN`.

**RECOMMENDED BASELINE** serijalizuje konkurentne pozive održavanja. Tim umesto toga može odbiti konkurentni poziv sa HTTP `409` i kodom `MAINTENANCE_CONFLICT`. Nikada ne sme slučajno izvršavati dva objavljivanja manifesta istovremeno. Ostali otkazi koriste zajednički omotač greške i sledeće kodove:

| HTTP status | Administrativno značenje |
|---:|---|
| `400` | `INVALID_REQUEST` za nevažeće telo ili zaglavlje. |
| `409` | `MAINTENANCE_CONFLICT` samo ako tim dokumentuje odbijanje umesto serijalizacije. |
| `500` | `STORAGE_IO` ili `INTERNAL_ERROR`. |
| `503` | `NODE_NOT_READY` dok oporavak nije završen ili je mehanizam u stanju otkaza. |
| `504` | `DEADLINE_EXCEEDED`; pozivalac mora proveriti status jer prihvaćeni posao održavanja možda ipak završi. |

### 23.1 Tačan ugovor ručnog flush-a

Po dobijanju mesta za održavanje i stabilnog pogleda na mehanizam, flush poziv beleži `targetSequence`, najveći redni broj mutacije tada zastupljen u bilo kom validiranom izvoru mehanizma — uključujući tombstone — ili `0` ako nema nijednog zapisa mutacije. Zatim izvršava FIFO flush operacije dok `flushedThroughSequence` manifesta ne bude najmanje jednak tom cilju:

1. prvo izvršiti flush već nepromenljive generacije;
2. ako ciljni zapisi koji nisu prošli flush ostaju u aktivnoj MemTable, rotirati je i izvršiti flush nastale nepromenljive generacije;
3. ponavljati samo koliko je potrebno da se pokrije preuzeti cilj;
4. vratiti odgovor posle objavljivanja odgovarajućeg manifesta i pogleda tokom rada.

Mutacije prihvaćene posle preuzimanja cilja ne proširuju obavezu ovog poziva. Mogu ostati aktivne ili biti uključene u generaciju koja sadrži i ciljne zapise; zato vraćeni `flushedThroughSequence` može biti veći od `targetSequence`. Ovaj fiksni cilj sprečava da intenzivan upis natera jedan ručni poziv da zauvek juri nove upise.

Uspeh koristi HTTP `200` i tačno ova obavezna polja:

```json
{
  "protocolVersion": 1,
  "status": "OK",
  "operation": "FLUSH",
  "result": "PUBLISHED",
  "targetSequence": 42,
  "publishedTableIds": [11],
  "manifestGeneration": 8,
  "flushedThroughSequence": 47
}
```

`result` je `PUBLISHED` ako je poziv objavio najmanje jedan flush manifest, a `NO_OP` ako je preuzeti cilj već bio pokriven. Za `NO_OP`, `publishedTableIds` je prazan, a generacija je nepromenjena. Lista sadrži svaku tabelu koju je ovaj poziv objavio, po redosledu objavljivanja.

### 23.2 Tačan ugovor ručnog compaction-a

Po dobijanju mesta za održavanje, poziv preuzima ID-jeve svih trenutno objavljenih SSTable koje ispunjavaju uslove za major compaction iz Checkpoint 1. Sa manje od dve ulazne tabele vraća `NO_OP`. U suprotnom sažima taj preuzeti skup, ponovo ga validira, objavljuje jedan zamenski izlaz i čeka odgovarajući pogled tokom rada. Dozvoljeni dizajn sa preklapanjem mora očuvati svaku tabelu objavljenu posle izbora; serijalizovana osnova jednostavno sprečava to preklapanje.

Uspeh koristi HTTP `200` i ova obavezna polja:

```json
{
  "protocolVersion": 1,
  "status": "OK",
  "operation": "COMPACTION",
  "result": "PUBLISHED",
  "inputTableIds": [4, 7],
  "outputTableId": 12,
  "manifestGeneration": 9
}
```

Za `NO_OP`, `inputTableIds` sadrži nijedan ili jedan viđeni ID tabele, `outputTableId` je JSON `null`, a generacija je nepromenjena. Ako implementacija sa preklapanjem otkrije da preuzeti ulaz više ne ispunjava uslove, mora ponoviti pokušaj sa novim izborom unutar roka ili vratiti `MAINTENANCE_CONFLICT`; ne sme objaviti zastarelu zamenu.

## 24. Obavezni status i statistike

`GET /admin/v1/storage/status` vraća jedan interno konzistentan dijagnostički snapshot. Nizovi su uređeni po numeričkom identifikatoru da testovi ne bi zavisili od redosleda listanja sistema fajlova. Obavezni oblik prikazan je ispod; timovi mogu dodavati polja, ali ne smeju preimenovati obavezna polja niti menjati njihove tipove.

```json
{
  "protocolVersion": 1,
  "nodeId": "standalone",
  "lifecycle": "READY",
  "engineMode": "SERVING",
  "writeBackpressure": false,
  "backpressuredWriters": 0,
  "lastFatalError": null,
  "nextSequence": 48,
  "activeMemtable": {
    "generation": 6,
    "walSegmentId": 6,
    "entryCount": 5,
    "logicalBytes": 211,
    "minSequence": 41,
    "maxSequence": 47,
    "rotationRequired": false
  },
  "immutableMemtable": null,
  "walSegments": [
    {
      "segmentId": 6,
      "role": "ACTIVE",
      "minSequence": 41,
      "maxSequence": 47,
      "sizeBytes": 684
    }
  ],
  "manifest": {
    "generation": 8,
    "nextTableId": 12,
    "flushedThroughSequence": 40,
    "sstableCount": 1
  },
  "sstables": [
    {
      "tableId": 11,
      "file": "sst-00000000000000000011.sst",
      "minKey": "alpha",
      "maxKey": "omega",
      "minSequence": 1,
      "maxSequence": 40,
      "entryCount": 31,
      "sizeBytes": 28194
    }
  ],
  "maintenance": {
    "operation": "NONE",
    "phase": "IDLE",
    "targetSequence": null,
    "inputTableIds": []
  },
  "stats": {
    "resetEpoch": 0,
    "walAppendAttempts": 47,
    "walAppendsCompleted": 47,
    "walForceAttempts": 47,
    "walForcesSucceeded": 47,
    "walBytesWritten": 5221,
    "flushAttempts": 3,
    "flushPublications": 3,
    "compactionAttempts": 1,
    "compactionPublications": 1,
    "sstableDataBlocksRead": 12,
    "sstableDataBytesRead": 49152,
    "bloomNegativeSkips": 9,
    "bloomPositiveProbes": 14,
    "rangeScanBlocksRead": 4,
    "orphanFilesRemoved": 1,
    "temporaryFilesRemoved": 2,
    "walRecordsReplayed": 7,
    "walTornTailsTruncated": 1
  }
}
```

Pravila polja:

- `engineMode` je `RECOVERING`, `SERVING`, `BACKPRESSURED` ili `FAILED`; dopunjuje zajednički životni ciklus, a ne zamenjuje ga.
- `lastFatalError` je `null` ili objekat sa string poljima `code` i `message`.
- `nextSequence` je sledeći pozitivan broj koji se može dodeliti, ili `null` samo posle iscrpljivanja rednih brojeva.
- `minSequence` i `maxSequence` su `null` za praznu aktivnu MemTable ili WAL segment.
- svaki MemTable/SSTable `entryCount` uključuje tombstone i prazne vrednosti kao sačuvane zapise; nije broj živih ključeva u celoj bazi.
- `immutableMemtable` je `null` kada ne postoji. Kada postoji, ima `generation`, `entryCount`, `logicalBytes`, `minSequence`, `maxSequence` i `walSegmentIds` (rastuće uređen niz jer oporavak može povezati više segmenata sa jednom rekonstruisanom generacijom).
- WAL `role` je `ACTIVE`, `IMMUTABLE` ili `COVERED_PENDING_DELETE`.
- `maintenance.operation` je `NONE`, `FLUSH` ili `COMPACTION`. Njegov `phase` je jedan od `IDLE`, `CAPTURE`, `WRITE_OUTPUT`, `SYNC_OUTPUT`, `FINALIZE_OUTPUT`, `PUBLISH_MANIFEST`, `RETIRE_INPUTS` ili `CLEANUP`.
- `maintenance.targetSequence` nije null samo za flush; `inputTableIds` nije prazan samo za compaction posle izbora.
- svaki brojač je nenegativan broj događaja tokom rada od pokretanja procesa ili poslednjeg resetovanja. Brojači opisuju stvarne događaje u imenovanoj kategoriji; ne smeju se rekonstruisati iz logova.

Granice uvećavanja brojača takođe su standardizovane:

| Brojač | Granica uvećavanja |
|---|---|
| `walAppendAttempts` | Neposredno pre prvog pokušaja upisa u fajl za jedan okvir mutacije. |
| `walAppendsCompleted` | Nakon što je API fajla prihvatio svaki bajt okvira, pre force poziva. |
| `walForceAttempts` / `walForcesSucceeded` | Neposredno pre jednog WAL force poziva / samo nakon što se taj poziv uspešno završi. |
| `walBytesWritten` | Za pozitivan broj bajtova koji vrati svaki WAL write poziv, uključujući bajtove delimičnog dopisivanja koje kasnije ne uspe. |
| `flushAttempts` / `flushPublications` | Kada jedna nepromenljiva generacija počne pokušaj flush-a / nakon objavljivanja njenog manifesta i pogleda tokom rada. Ručni `NO_OP` ne uvećava nijedan. |
| `compactionAttempts` / `compactionPublications` | Kada izabrani skup od najmanje dva ulaza počne izgradnju izlaza / nakon objavljivanja njegovog zamenskog pogleda. `NO_OP` ne uvećava nijedan. |
| `sstableDataBlocksRead` / `sstableDataBytesRead` | Jednom po logičkom učitavanju bloka podataka iz fajla / za fizičke bajtove pročitane za taj uokvireni blok. Validacija pri pokretanju se računa osim ako su brojači posle nje resetovani. |
| `bloomNegativeSkips` / `bloomPositiveProbes` | Jednom po konsultovanoj SSTable čiji filter kaže sigurno odsutan / možda prisutan. Skeniranja opsega ne konsultuju Bloom filtere. |
| `rangeScanBlocksRead` | Jednom po SSTable bloku podataka učitanom za `SCAN`; uključen je i u `sstableDataBlocksRead`. |
| brojači čišćenja/replay-a/završetaka | Jednom po stvarno uklonjenom fajlu, stvarno ponovo primenjenom važećem zapisu ili stvarno odsečenom WAL završetku — ne samo po otkrivenom. |

Status služi posmatranju: druga operacija može promeniti mehanizam odmah posle snapshot-a. Interno nekonzistentne kombinacije unutar jednog odgovora — na primer, `sstableCount` različit od dužine vraćenog objavljenog niza `sstables` — nisu dozvoljene.

Zajednički endpoint `GET /admin/v1/status` takođe uključuje sažet objekat `standaloneStorage` sa poljima `engineMode`, `manifestGeneration`, `flushedThroughSequence`, `activeWalSegmentId`, `sstableCount` i `writeBackpressure`. Njegov obavezni niz `partitions` sadrži tačno sintetičku particiju `0`, sa epohom `0`, tokom Checkpoint 1. Standalone režim koristi `metadataRevision = 0`, `metadataLeaderId = null` i ulogu `PRIMARY`; to su zamenske vrednosti za API kompatibilnost, a ne minijaturni upravljački sloj.

```json
{
  "protocolVersion": 1,
  "nodeId": "standalone",
  "nodeRole": "STORAGE",
  "lifecycle": "READY",
  "metadataRevision": 0,
  "metadataLeaderId": null,
  "partitions": [
    {
      "partitionId": 0,
      "role": "PRIMARY",
      "epoch": 0,
      "ready": true,
      "lastAcceptedSequence": 47,
      "lastDurableSequence": 47
    }
  ],
  "standaloneStorage": {
    "engineMode": "SERVING",
    "manifestGeneration": 8,
    "flushedThroughSequence": 40,
    "activeWalSegmentId": 6,
    "sstableCount": 1,
    "writeBackpressure": false
  }
}
```

U interno konzistentnom `READY` snapshot-u, `lastAcceptedSequence` je najveći redni broj vidljiv u lokalnom mehanizmu, a `lastDurableSequence` najveći redni broj u važećem WAL zapisu nad kojim je force izvršen ili u objavljenoj SSTable. Obično su jednaki jer vidljivost sledi WAL force. Oba su `0` u novoj praznoj bazi.

### 24.1 Resetovanje brojača

`POST /admin/v1/storage/stats/reset` uspostavlja jednu atomsku granicu resetovanja navedenih brojača i uvećava procesno lokalni `resetEpoch`. Ne resetuje brojeve aktiviranja failpoint-a, ID-jeve fajlova, generaciju manifesta, redni broj mutacije ni sadržaj baze. Operacije posle te granice mogu uvećati brojač pre nego što pozivalac sledeći put pročita status.

Uspeh koristi HTTP `200`:

```json
{
  "protocolVersion": 1,
  "status": "OK",
  "resetEpoch": 3
}
```

## 25. Komande za offline pregled

`dbctl` mora podržavati:

```bash
./dbctl inspect manifest
./dbctl inspect wal
./dbctl inspect sstable <file-or-table-id>
```

Komande rade nad standalone volumenom dok je baza zaustavljena ili kroz dokumentovan mehanizam snapshot-a samo za čitanje.

Redosled izlaza je deterministički: WAL segmenti i SSTable uređeni su po numeričkom ID-ju, zapisi po fizičkom položaju u fajlu, a stavke retkog indeksa po ključu. `inspect wal` klasifikuje segment kao `VALID`, `TORN_TAIL` uz tačne offset-e početka okvira/EOF-a ili `CORRUPT` uz tačan offset i razlog greške. Prepoznat popravljiv prekinuti završetak prijavljuje se, ali se ne odseca i računa se kao uspešan pregled, pa `VALID` i `TORN_TAIL` završavaju kodom `0`. Oštećenje, nedostajući traženi objekat ili nepodržana verzija daju izlazni kod komande različit od nule.

Ispisuju najmanje:

- otkriveni format i verziju fajla;
- strukturne metapodatke i status kontrolnih suma;
- zapise sa rednim brojem i vrstom operacije;
- offset-e blokova i stavke indeksa za SSTable;
- jasnu razliku između tombstone zapisa i praznih vrednosti.

Komanda za pregled mora prijaviti oštećenje; ne sme normalizovati, skraćivati, brisati ili na drugi način popravljati fajl osim ako budući zadatak izričito ne doda komandu za popravku. Inspector treba ponovo da koristi dekodere formata, ali nikada ne sme kao sporedni efekat pokrenuti čišćenje koje se obavlja pri pokretanju.

## 26. Deterministički failpoint-i

### Objašnjenje za nastavu: stati na imenovanoj granici, a ne u nagađanom trenutku

Failpoint je hook samo za testove postavljen na tačan prelaz, kao što je „posle WAL force-a, pre objavljivanja u MemTable“. Može da pauzira, obori proces ili vrati kontrolisanu grešku. Time test može dokazati uzrok i posledicu: zna koja granica je završena pre otkaza.

Asistent ne mora da zna svaki hook napamet. Tražite od studenata da pokažu odgovarajući hook u odeljku 26.1, sačekaju dokaz `TRIGGERED`, pa predvide dozvoljeno stanje posle ponovnog pokretanja pre nego što izvrše test. Test koji koristi samo fiksno čekanje i ubija proces na nepoznatom mestu ne dokazuje navedeno ponašanje pri padu.

API za kontrolu failpoint-a prati File 01, odeljak 21. Failpoint se aktivira kada se dostigne njegov imenovani prelaz, a ne posle proizvoljnog čekanja.

Svaki obavezni failpoint za Checkpoint 1 podržava `PAUSE` i `CRASH`. `IO_ERROR` je obavezan samo za granice skladištenja navedene ispod; tim ga može oglasiti i na dodatnim smislenim mestima. Endpoint kataloga je mašinski čitljiv merodavan izvor podržanih akcija za svako ime.

Imena oblika `component.after-A.before-B` koriste jednu konvenciju:

- dostizanje hook-a dokazuje da se akcija A uspešno završila;
- `PAUSE` blokira pre B i nastavlja sa B tek posle oslobađanja;
- `CRASH` zaustavlja proces pre B;
- gde je `IO_ERROR` podržan, B se ne izvršava, a njegov storage wrapper vraća ubrizgani otkaz.

„Manifest publish“ u imenu hook-a znači da su force pozivi nad manifest fajlom i direktorijumom `lsm/` uspeli i da je odgovarajući pogled tokom rada postavljen. „SSTable/output finalize“ znači da su force pozivi nad izlaznim fajlom i direktorijumom `sst/` uspeli, ali nijedan manifest još ne referencira izlaz.

### 26.1 Obavezni katalog failpoint-a

#### Mutacije i WAL

- `wal.before-append`
- `wal.after-record-prefix`
- `wal.after-append.before-sync`
- `wal.after-sync.before-memtable`
- `memtable.after-apply.before-response`

`wal.after-record-prefix` mora deterministički ostaviti strogi prefiks jednog zapisa kada se koristi sa `CRASH`. Konfigurisani argument bira ili beleži dužinu prefiksa da bi test bio ponovljiv.

#### Rotacija

- `rotation.after-new-wal-sync.before-switch`
- `rotation.after-switch.before-flush`

#### Snapshot-i za čitanje

- `scan.after-snapshot.before-merge`

#### Finalizacija SSTable i objavljivanje manifesta

- `sstable.after-write.before-sync`
- `sstable.after-sync.before-rename`
- `sstable.after-rename.before-directory-sync`
- `manifest.after-temp-sync.before-rename`
- `manifest.after-rename.before-directory-sync`

#### Flush

- `flush.after-sstable-finalize.before-manifest`
- `flush.after-manifest-publish.before-wal-delete`

#### Compaction

- `compaction.after-selection.before-output`
- `compaction.after-output-finalize.before-manifest`
- `compaction.after-manifest-publish.before-input-delete`

#### Oporavak

- `recovery.after-manifest-load`
- `recovery.after-wal-tail-truncate`
- `recovery.after-wal-replay.before-ready`

#### Obavezna `IO_ERROR` mapiranja

| Failpoint | Poziv skladišta koji se prisiljava na otkaz | Obavezni neposredni efekat |
|---|---|---|
| `wal.before-append` | Prvo dopisivanje novog okvira | Ne dopisati nijedan novi bajt zapisa, ne vratiti uspeh mutacije i prebaciti put upisa u `FAILED`. |
| `wal.after-record-prefix` | Nastavak istog dopisivanja | Ostaviti upisani strogi prefiks kao neizvestan završetak, ne vratiti uspeh mutacije i prebaciti put upisa u `FAILED`. |
| `wal.after-append.before-sync` | Force WAL fajla | Ne učiniti zapis vidljivim niti prijaviti uspeh; prebaciti put upisa u `FAILED`. |
| `sstable.after-write.before-sync` | Force privremenog SSTable fajla | Završiti pokušaj održavanja neuspehom; zadržati merodavnost starog WAL-a/manifesta. |
| `sstable.after-sync.before-rename` | Atomsko preimenovanje privremenog u konačni fajl | Završiti pokušaj održavanja neuspehom; zadržati staru merodavnost i ostaviti samo izlaz bezbedan za čišćenje. |
| `sstable.after-rename.before-directory-sync` | Force direktorijuma `sst/` | Ne objaviti manifest; zadržati staru merodavnost i klasifikovati konačni izlaz kao orphan kandidat. |
| `manifest.after-temp-sync.before-rename` | Atomska zamena `MANIFEST.json` | Zadržati stari manifest i sve njegove ulaze; završiti pokušaj održavanja neuspehom. |
| `manifest.after-rename.before-directory-sync` | Force direktorijuma `lsm/` | Ne obrisati nijedan ulaz, preći u `FAILED` i zahtevati restart radi bezbednog izbora kompletnog starog ili novog manifesta. |

Za `wal.after-record-prefix`, telo zahteva za aktiviranje dodaje:

```json
{
  "parameters": {
    "prefixBytes": 17
  }
}
```

`prefixBytes` broji bajtove od početka novog okvira zapisa i mora biti u `1..frameLength-1` za odgovarajuću mutaciju. Sa `CRASH`, upisuje se tačno taj prefiks pre zaustavljanja procesa. Sa `PAUSE`, operacija čeka posle tog prefiksa i nastavlja preostalo dopisivanje nakon oslobađanja. Sa `IO_ERROR`, nastavak ne uspeva i prefiks ostaje za oporavak. Izabrana vrednost i stvarna dužina okvira vidljive su u statusu/log dokazima failpoint-a da bi test mogao ponoviti presek.

### 26.2 Šta svaki failpoint treba da nauči

| Failpoint | Granica koja se ispituje | Pitanje na koje odgovarajući test mora odgovoriti |
|---|---|---|
| `wal.before-append` | Ne postoji nijedan bajt novog zapisa. | Da li pad pre upisa ostavlja sve ranije potvrđeno stanje važećim, a novu mutaciju odsutnom? |
| `wal.after-record-prefix` | Postoji samo strogi prefiks jednog završnog okvira. | Može li oporavak razlikovati prekinut završetak od važećeg zapisa, skratiti do tačne prethodne granice i očuvati ranije okvire? |
| `wal.after-append.before-sync` | Kompletan okvir stigao je do API-ja fajla, ali sync nije uspeo. | Da li test dozvoljava da mutacija bez odgovora bude prisutna ili odsutna, uz zabranu oštećenja i gubitka ranije potvrđenih upisa? |
| `wal.after-sync.before-memtable` | Zapis je trajan, ali nije prisutan u nestalnom stanju za čitanje. | Da li ga oporavak ponovo primenjuje i time pokazuje da sadržaj MemTable nije trajni izvor istine? |
| `memtable.after-apply.before-response` | Postoji trajna i vidljiva mutacija, ali klijent još nije saznao za uspeh. | Da li sistem čuva mutaciju i da li test klasifikuje klijentski rezultat kao nepoznat umesto da je poništi? |
| `rotation.after-new-wal-sync.before-switch` | Važeći prazan novi segment završio je sync fajla i WAL direktorijuma, dok stari par ostaje aktivan. | Može li restart klasifikovati dodatni segment bez gubitka ili dupliranja stare generacije? |
| `rotation.after-switch.before-flush` | Stara generacija je zamrznuta, a nova aktivna, ali SSTable nije izgrađena. | Može li WAL replay rekonstruisati obe generacije iako je razlika aktivno/nepromenljivo u memoriji nestala pri padu? |
| `scan.after-snapshot.before-merge` | Skeniranje je preuzelo i zaštitilo jedan stabilan pogled na izvore, ali još nije preuzelo prvi zapis. | Može li test postaviti mutacije na drugu stranu granice snapshot-a i odbiti nemoguć mešoviti rezultat? |
| `sstable.after-write.before-sync` | Privremeni izlaz je strukturno upisan, ali force nije izvršen. | Da li ga oporavak ignoriše/briše i oslanja se na još merodavni WAL ili compaction ulaze? |
| `sstable.after-sync.before-rename` | Kompletan izlaz nad kojim je force izvršen još ima privremeno ime. | Da li važeći privremeni fajl ostaje nemerodavan i bezbedan za brisanje? |
| `sstable.after-rename.before-directory-sync` | Zatraženo je konačno ime fajla, ali trajnost direktorijuma nije uspostavljena. | Da li je ispravnost očuvana bez obzira na to da li je to konačno orphan ime vidljivo ili odsutno posle restarta? |
| `manifest.after-temp-sync.before-rename` | Kompletan sledeći manifest postoji samo kao privremeni fajl. | Da li stari `MANIFEST.json` ostaje jedini merodavan izvor? |
| `manifest.after-rename.before-directory-sync` | Promena prostora imena se dogodila, ali je njena trajnost neizvesna. | Može li oporavak bezbedno prihvatiti ili kompletan stari ili kompletan novi manifest bez pronalaženja prerano obrisanih ulaza? |
| `flush.after-sstable-finalize.before-manifest` | Postoji konačna SSTable nad kojom je force izvršen, ali je manifest ne referencira. | Da li je oporavak tretira kao orphan i ponovo primenjuje stari WAL umesto da nagađa da je tabela trenutna? |
| `flush.after-manifest-publish.before-wal-delete` | SSTable i high-water mark su merodavni, dok pokriveni WAL ostaje. | Da li replay preskače pokrivene zapise i kasnije čisti suvišan dnevnik bez promene logičkog sadržaja? |
| `compaction.after-selection.before-output` | Izabrani ID-jevi ulaza i osnovni pogled na manifest su fiksirani, ali izgradnja izlaza nije počela. | Može li konkurentni flush ili bezbedno čekati ili objaviti nepovezanu tabelu koju compaction kasnije čuva pri rebase-u? |
| `compaction.after-output-finalize.before-manifest` | Kompletan konačni izlaz postoji, dok ulazi ostaju referencirani. | Da li oporavak zadržava stari ulazni skup i uklanja samo nereferencirani izlaz? |
| `compaction.after-manifest-publish.before-input-delete` | Novi izlaz je referenciran, dok zamenjeni ulazi ostaju na disku. | Da li manifest ima prednost, a stari ulazi se tretiraju kao orphan fajlovi samo za čišćenje, umesto kao duplirani živi izvori? |
| `recovery.after-manifest-load` | Merodavno stanje je pročitano, ali čišćenje i WAL replay nisu završeni. | Može li drugi restart početi od istog manifesta i bezbedno ponoviti klasifikaciju? |
| `recovery.after-wal-tail-truncate` | Force popravke prekinutog završetka je izvršen, ali oporavak nije završen. | Da li sledeći restart vidi isti važeći prefiks bez odsecanja dodatnog kompletnog zapisa? |
| `recovery.after-wal-replay.before-ready` | Važeći WAL sufiks rekonstruisan je samo u nestalnom stanju. | Da li drugi restart jednostavno ponavlja replay bez dopisivanja duplih zapisa oporavka ili izlaganja delimične spremnosti? |

### 26.3 Aktiviranje failpoint-a pri pokretanju i oporavku

Hook-ovi oporavka mogu se izvršiti pre nego što HTTP testni klijent stigne da ih aktivira. Zato u testnom režimu pokretač može postaviti opcionu promenljivu okruženja:

```text
DLSM_TEST_BOOTSTRAP_FAILPOINTS_B64=<standard-Base64 UTF-8 JSON>
```

Dekodirani JSON je niz istih pravila koja prihvata zajednički failpoint API, uz dodatno obavezno polje `token`:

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

Proces parsira i aktivira ova pravila pre početka algoritma oporavka. Promenljiva je testna konfiguracija, a ne stanje baze: nikada se ne kopira u trajni volumen, a testni harness je izričito uklanja ili menja za sledeći restart. Neispravna Base64 vrednost, neispravno pravilo, nepoznata obavezna akcija ili upotreba van testnog režima prekidaju pokretanje preciznom greškom testne konfiguracije pre menjanja fajlova baze. Pravila aktivirana pri pokretanju pojavljuju se kroz isti endpoint statusa tokena kada proces ostane živ, a inače imaju potpuno istu semantiku brojanja pogodaka, `PAUSE`, `CRASH`, oslobađanja i logovanja kao pravila aktivirana API-jem.

### 26.4 Pravila bezbednosti failpoint-a

- Failpoint-i su omogućeni samo u testnom režimu.
- Onemogućen failpoint nema uticaja na ponašanje.
- Broj aktiviranja i izabrana akcija vidljivi su kroz administrativni API.
- `IO_ERROR` prolazi kroz istu produkcionu granu obrade greške kao stvaran otkaz mapiranog poziva skladišta; testovi ne smeju koristiti zaseban lažni prelaz stanja koji produkcija nikada ne može dostići.
- `PAUSE` izlaže dostignuto stanje na koje se može čekati i zahteva izričito oslobađanje.
- `CRASH` odmah završava proces bez urednog čišćenja.
- Testovi moraju čekati dokaz dostizanja failpoint-a umesto spavanja pretpostavljeno dovoljno dugo.

Timovi mogu dodavati failpoint-e. Ne smeju preimenovati niti oslabiti obavezne.

## 27. Logovi

Strukturirani logovi moraju uključiti, gde je primenljivo:

- ID čvora;
- stanje životnog ciklusa;
- operaciju i redni broj;
- ID WAL segmenta ili SSTable;
- generaciju manifesta;
- fazu održavanja;
- ime i akciju failpoint-a;
- kategoriju oštećenja i offset u fajlu;
- uzrok greške bez ispisivanja sadržaja vrednosti.

Logovi su dijagnostički dokaz. Testovi prvenstveno moraju proveravati rezultate API-ja, stanje fajlova, status i brojače, umesto osetljivih poruka slobodnog teksta.

---

# Deo VI — provera, predaja i ocenjivanje

## 28. Filozofija testiranja

Ispravnost baze nije dokazana time što je jedan zahtev u idealnom slučaju uspeo. Za studente ovaj skup testova je izvršiva definicija mehanizma: glavna povratna sprega koja pokazuje koja granica trajnosti, prelaz fajlova ili invarijanta čitanja jeste ispravna, a koja nije. Timovi treba da pokreću odgovarajući slučaj dok implementiraju svaki mehanizam, umesto da prvo implementiraju ceo mehanizam, pa na kraju dodaju testove.

Test ove kontrolne tačke mora navesti:

1. početno stanje baze;
2. tačne izvršene operacije;
3. tačan failpoint ili uvedeno oštećenje;
4. da li je svaka klijentska mutacija dobila uspeh, neuspeh ili nije dobila odgovor;
5. očekivane logičke podatke posle restarta;
6. očekivani odnos trajnih fajlova ili stanje životnog ciklusa;
7. invarijantu koja se testira.

### 28.1 Zašto su svakom testu potrebna ovih sedam delova

| Deo | Šta autor testa zapisuje | Koju dvosmislenost uklanja |
|---:|---|---|
| 1 | Opisuje da li je volumen nov ili pripremljen, koja je generacija manifesta trenutna, koji WAL/SSTable fajlovi postoje i koji su ključevi logički vidljivi. Prednost dati izgradnji stanja kroz javne/administrativne operacije, osim ako je predmet namerno oštećenje. | Rezultat otkaza nema značenje ako je početno stanje nepoznato. Ponovna upotreba ostataka drugog testa može učiniti ispravnu implementaciju naizgled pogrešnom ili dozvoliti neispravnoj da prođe. |
| 2 | Navodi operacije redom, uključujući ID-jeve zahteva, vrednosti ili digest-e vrednosti, uloge niti i završene odgovore. | Time se razdvaja ponašanje baze od namere harness-a. U konkurentnim testovima beležiti događaje pozivanja i završetka da bi se navedena linearizacija mogla proveriti. |
| 3 | Aktivira jedan imenovani failpoint sa filterima i brojem pogodaka ili opisuje tačan bajt fajla promenjen dok je proces zaustavljen. Čeka deterministički dokaz aktiviranja. | „Ubij ga posle otprilike 100 ms“ ne identifikuje granicu skladištenja i daje nestabilne rezultate iz kojih se teško uči. Imenovano mesto čini uzročno pitanje ponovljivim. |
| 4 | Klasifikuje odgovor svake mutacije kao uspeh, izričit neuspeh, timeout, gubitak veze ili odsustvo odgovora. | Obaveze trajnosti zavise od onoga što je klijent saznao. Uspešna mutacija mora preživeti; mutacija bez odgovora može biti prisutna ili odsutna; mutacija odbijena pre upisa mora biti odsutna. |
| 5 | Navodi tačan dozvoljeni logički model posle oporavka, uključujući vrednosti, tombstone zapise, redosled i namerno dvosmislen skup operacija. | Sama provera uspešnog pokretanja propušta izgubljene potvrđene podatke, oživljene vrednosti, duplikate i nedozvoljene delimične vrednosti. Za dvosmislen zahtev, oracle treba da dozvoli dva opravdana kompletna ishoda, a ne bilo šta. |
| 6 | Navodi koji manifest sme biti merodavan, koji fajlovi moraju biti referencirani ili orphan, koji WAL opseg sme ponovo da se primeni i da li spremnost mora biti `READY` ili `FAILED`. | Dve implementacije mogu vratiti iste trenutne vrednosti, a da jedna ima neispravan high-water mark koji gubi podatke pri sledećem restartu. Provere fajlova i životnog ciklusa otkrivaju tu skrivenu grešku. |
| 7 | Imenuje konkretnu invarijantu i objašnjava kako bi je opažanja opovrgla. Navodi i jedno blisko svojstvo koje test **ne** dokazuje. | To sprečava mehaničko prepisivanje testova bez razumevanja. Na primer, jedan restart posle uspešnih upisa proverava trajnost na toj granici, ali ne dokazuje obradu prekinutog završetka, otkrivanje grešaka kontrolne sume ili bezbednost compaction operacije. |

#### Razrađen dizajn testa: `CP1-WAL-005`

- **Početno stanje:** čista spremna baza; nema vrednosti za `alpha`.
- **Operacija:** aktivirati `wal.after-sync.before-memtable` sa `CRASH` za zahtev `put-42`, pa poslati `PUT(alpha,A)`.
- **Opaženi rezultat klijenta:** veza se završava bez uspešnog odgovora jer proces staje na hook-u.
- **Logički oracle posle restarta:** `GET(alpha)` mora vratiti `A`; odsustvo je zabranjeno jer je WAL sync već uspeo.
- **Oracle skladišta:** oporavak prijavljuje replay odgovarajućeg rednog broja; nije prijavljen oštećen/prekinut okvir; pre spremnosti postoji nov WAL.
- **Invarijanta:** trajnost u smislu I1/I2 preko granice između trajnog dnevnika i nestalne MemTable.
- **Nije dokazano:** test ne dokazuje da mutacija prekinuta pre sync-a mora biti odsutna, niti da se kompletan okvir sa oštećenom kontrolnom sumom otkriva.

„Proces nije pao“ nije dovoljan oracle. Ni „svi ključevi se mogu pročitati“ nije dovoljno kada test treba da dokaže redosled, brisanje, ograničena čitanja ili trajnost.

### 28.2 Razrađeni deterministički testovi konkurentnosti

Testovima konkurentnosti potrebno je kontrolisano preklapanje, a ne `sleep(100)` i nada. Obavezni failpoint-i i izričiti signali „dostignuto“ služe kao mehanizam kontrole.

#### Redosled istog ključa preko WAL/MemTable granice

1. Aktivirati `wal.after-sync.before-memtable` sa `PAUSE`, filtrirano na zahtev `put-A`.
2. Pokrenuti `PUT(alpha,A)` i sačekati da status failpoint-a bude `TRIGGERED`. U tom trenutku WAL force za A — a time i tačka linearizacije A — završen je, iako A još nije u MemTable i odgovor još nije vraćen.
3. Pozvati `PUT(alpha,B)` iz drugog klijenta. Može čekati iza osnovne brave mehanizma ili nastaviti u konkurentnijem ispravnom dizajnu.
4. Osloboditi failpoint i sačekati oba uspešna odgovora.
5. `GET(alpha)` mora vratiti `B` i mora i dalje vraćati `B` posle restarta.

Test je deterministički jer drugi poziv nastupa tek posle dokaza tačne granice za A. Vraćanje A na kraju značilo bi da je tajming poziva ili kasna primena na MemTable prepisala zapis sa većim rednim brojem. Ovaj test sam po sebi ne dokazuje ponašanje snapshot-a pri skeniranju.

#### Snapshot skeniranja bez nemoguće mešavine

1. Sačuvati `alpha=A` i `gamma=G`.
2. Aktivirati `scan.after-snapshot.before-merge` sa `PAUSE`, filtrirano na ID zahteva skeniranja; pokrenuti `SCAN[alpha,omega)` i sačekati da status failpoint-a bude `TRIGGERED`.
3. Iz drugih niti pozvati `PUT(beta,B)` i `DELETE(gamma)` i zabeležiti da su oba poziva počela.
4. Osloboditi failpoint skeniranja, pa dozvoliti svim operacijama da završe.
5. Pauzirano skeniranje mora vratiti tačno `[(alpha,A),(gamma,G)]`; kasnije skeniranje mora vratiti tačno `[(alpha,A),(beta,B)]`.

Prvi rezultat je preuzeti stari snapshot, a drugi novo stanje. Rezultat kao `[(alpha,A),(beta,B),(gamma,G)]` meša suprotne strane kontrolisane granice i obara test. U preporučenom dizajnu zaključavanja mutacije jednostavno čekaju read lock skeniranja; dizajn sa kopiranjem/brojanjem referenci mora proizvesti iste snapshot-e bez oslanjanja na takvo blokiranje.

### 28.3 Izgradnja nezavisnog referentnog modela

Za sekvencijalne testove modela dovoljan je mali `TreeMap<String, byte[]>`:

- `PUT` čuva zaštitnu kopiju dekodiranih bajtova;
- `DELETE` uklanja ključ iz logičke mape, iako stvarni mehanizam mora zadržati fizički tombstone;
- prazan `byte[0]` ostaje prisutan i nikada se ne predstavlja kao `null`;
- `GET` poredi tačne bajtove ili tačno odsustvo;
- `SCAN` koristi iste poluotvorene granice, ASCII redosled ključeva, logički sadržaj bez tombstone zapisa i ograničenje broja živih stavki;
- `flush`, compaction, uredan restart i resetovanje brojača ne menjaju model.

Ne pozivajte produkcioni kod za razrešavanje zapisa, spajanje skeniranja, WAL dekodiranje ili SSTable iz ovog oracle-a. Deljenje Base64 pomoćne funkcije je bezopasno; deljenje algoritma koji se testira omogućava modelu da ponovi istu grešku.

Za test pada klasifikujte klijentski rezultat pre ažuriranja oracle-a:

| Opažanje klijenta | Postupak u modelu |
|---|---|
| Uspešan odgovor | Primeniti kompletnu mutaciju; svaki dozvoljeni oporavljeni model je sadrži. |
| Izričito odbijanje pre bilo kog dopisivanja | Ostaviti model nepromenjenim. |
| Bez odgovora, gubitak veze ili timeout oko neizvesne granice | Zadržati oba kompletna kandidata: stanje bez mutacije i stanje sa kompletnom mutacijom. Nikada ne dozvoliti delimičnu vrednost. |
| Failpoint dokazuje da je WAL force završen | Zadržati samo kandidat koji sadrži mutaciju, čak i ako odgovor nije stigao. |

**RECOMMENDED BASELINE** harness za pad drži najviše jednu klijentsku mutaciju u toku, pa skup kandidata ima najviše dva stanja. Posle oporavka tačna opažanja `GET`/`SCAN` eliminišu nekonzistentne kandidate. Ako tim namerno izaziva pad sa više konkurentnih operacija u toku, potreban mu je pravi proverivač istorije/linearizabilnosti koji uzima u obzir dozvoljeni redosled operacija; nezavisno uključivanje/isključivanje svake mutacije nije dovoljan oracle.

Svaki randomizovani test mora prihvatati i ispisivati ponovljiv seed, indeks generisane operacije i poslednji prihvaćeni model kandidata kada ne uspe. Izveštaj o grešci iz kog se ne može ponovo generisati isti niz operacija ne omogućava debagovanje na odbrani.

## 29. Obavezni standardni skup testova

**Kako da svaki test koristiš za učenje.** Pre implementacije ili pokretanja pročitaj objašnjenje i predvidi rezultat. Odredi pripremljeno stanje, operaciju ili granicu otkaza, očekivani klijentski rezultat i dokaze koji razlikuju ispravnu implementaciju od naizgled dobrog odgovora. Oracle ovde označava nezavisno određen očekivani rezultat i provere kojima se ocenjuje izvršavanje.

**Priprema za odbranu.** Svaki scenario sada sadrži šta se njime uči, kako se čitaju dokazi, primer uzročnog objašnjenja i granicu tog dokaza. Primer služi učenju: poveži ga sa svojim kodom, konkretnim zapisima, brojačima i tragom izvršavanja, umesto da ga naučiš napamet kao dokaz. Detaljni zahtevi ispod ostaju merodavni; ova objašnjenja ne dodaju testne ID-jeve, poene, obavezne podslučajeve ili politiku implementacije. Kada se na odbrani promeni granica otkaza, izvedi novi ishod iz ugovora umesto da ponoviš primer.

### Objašnjenje za nastavu: šta šest grupa testova pokušava da dokaže

Pojedinačne specifikacije scenarija ispod su merodavne. Ova tabela služi asistentu kao kratko objašnjenje zašto je skup testova podeljen u šest grupa.

| Grupa testova | Pitanje jednostavnim jezikom | Dokazi koje asistent treba da traži |
|---|---|---|
| `CP1-API-*` | Da li baza vraća ispravnu logičku vrednost, brisanje, redosled i snapshot skeniranja? | Tačne dekodirane vrednosti i uređen izlaz skeniranja upoređeni sa nezavisnim modelom u memoriji. |
| `CP1-WAL-*` | Da li potvrđena nedavna mutacija preživljava i da li oporavak razlikuje prekinut završetak od oštećenja? | Ishod klijenta, granica failpoint-a, pregled WAL-a, dokaz replay-a i vrednosti posle restarta. |
| `CP1-FLS-*` | Može li se zaštita bezbedno preneti sa WAL/MemTable na SSTable objavljenu manifestom? | Generacija manifesta, referencirani/orphan fajlovi, zadržani ili uklonjeni WAL segmenti, spremnost i tačno logičko stanje. |
| `CP1-SST-*` | Mogu li nepromenljivi fajlovi, indeksi, Bloom filteri i čitanja više izvora pronaći pravu verziju bez skrivanja oštećenja? | Rezultati pretrage/skeniranja, ograničeni brojači čitanja blokova, Bloom ponašanje i izričit otkaz za oštećene objavljene podatke. |
| `CP1-CMP-*` | Može li mehanizam zameniti preklopljene fajlove bez promene odgovora ili oživljavanja obrisanih vrednosti? | Isti logički model pre/posle, ispravan skup manifesta, zadržani tombstone zapisi i bezbedni ishodi pada. |
| `CP1-MDL-*` | Da li mnogo operacija sa zadatim seed-om i granica otkaza održava ista pravila tokom vremena? | Ponovljiv seed, trag operacija, nezavisan model, ograničeni skup kandidata za ishod i konačno poređenje posle restarta. |

Pri pomoći na času počnite od prvog stabilnog ID-ja scenarija koji ne prolazi. Pročitajte njegovu **Svrhu**, **Postavku**, **Postupak/otkaz** i **Obavezni oracle** pre pregleda koda. Sam završni `GET` nije dovoljan kada scenario zahteva i proveru manifesta, WAL-a, statusa, brojača ili oštećenja.

Timovi implementiraju sva **33** testa ispod. Nastavno osoblje pokretaće iste ID-jeve scenarija, moguće sa drugačijim ključevima, vrednostima, seed-ovima, brojem operacija i brojem aktiviranja failpoint-a.

> **Pravilo brojanja:** ne brojite šest naslova `29.x`; oni su samo kategorije. Brojite redove sa jedinstvenim ID-jem scenarija `CP1-...`. Ukupno ima `5 + 8 + 7 + 6 + 5 + 2 = 33` pojedinačno izvršiva testa.

Svaki ID mora biti nezavisno dostupan za listanje i pokretanje, na primer komandom `./dbctl test checkpoint-1 --case CP1-WAL-005 --seed 12345`. Jedna velika testna metoda koja neformalno sadrži mnogo scenarija ne zadovoljava zahtev osim ako interfejs komande i dalje zasebno izlaže i prijavljuje sva 33 stabilna ID-ja.

Ova 33 ID-ja su scenariji prihvatanja, a ne ograničenje broja običnih unit testova. Od timova se očekuje da dodaju brze testove za enkodere, dekodere, kontrolne sume, komparatore, pretragu indeksa, Bloom heširanje i pomoćne funkcije referentnog modela. Ti pomoćni testovi ne stvaraju dodatne ID-jeve kontrolne tačke i ne zamenjuju nijedan obavezni scenario ili podslučaj ispod.

### Zajednička pravila za svaki scenario — nisu dodatni test

Detaljne specifikacije ispod su normativne. Scenario prolazi samo kada prođe svaki obavezni podslučaj i oracle; „proces je ostao živ“ ili „završni `GET` je delovao ispravno“ nikada nisu zamena za ostale provere.

- Osim ako scenario kaže **pripremljen volumen**, početi sa izolovanim praznim trajnim volumenom, pokrenuti `standalone` i čekati spremnost uz ograničen rok.
- Parametrizovani podslučajevi koji oštećuju podatke ili ruše proces na različitim granicama koriste nezavisne kopije volumena ili ponovo grade propisano početno stanje. Ostaci jednog podslučaja ne smeju uticati na drugi.
- Koristiti jedinstvene determinističke ID-jeve zahteva izvedene iz ID-ja scenarija, seed-a i indeksa operacije. Beležiti pozivanje, odgovor, timeout, gubitak veze i dokaze failpoint-a u izveštaju.
- `eventually` znači ograničeno periodično proveravanje dokumentovanog statusnog/failpoint uslova; nikada ne znači beskonačnu petlju ili fiksno čekanje izabrano zato što „obično radi“.
- Restart uvek koristi nov proces nad istim trajnim volumenom. Korak pada koristi navedenu akciju `CRASH`, ekvivalent `Runtime.halt` ili `SIGKILL`, nikada uredno gašenje.
- Resetovati brojače tokom rada neposredno pre merenog intervala. Proveravati razlike od vraćene epohe resetovanja, a ne istorijske zbirove preostale od pokretanja ili drugog testa.
- Provere javnog API-ja uključuju HTTP status, kod greške gde je primenljiv, vraćeni ID zahteva, tačne dekodirane bajtove i standalone polja `partitionId = 0`, `epoch = 0`.
- Provere logičkog stanja porede tačne rezultate `GET` za obuhvaćene ključeve i tačne uređene rezultate `SCAN`. Fizičke provere koriste status skladišta, dokaze failpoint-a, inspector-e manifesta/WAL-a/SSTable i postojanje fajlova — ne samo poklapanje slobodnog teksta loga.
- Kada je potrebna namerna izmena fajla, prvo zaustaviti proces, promeniti tačno dokumentovane bajtove uz očuvanje svih ostalih i zabeležiti ID fajla, offset, stari/novi bajt i dužinu fajla.
- Posle svakog testa osloboditi/obrisati failpoint-e, zaustaviti procese i ukloniti samo volumen i privremeni izveštaj tog testa. Neuspela provera i dalje mora pokrenuti vremenski ograničeno čišćenje.
- Svaki izveštaj o neuspehu sadrži ID scenarija, seed, konfiguraciju, trag operacija, poslednji uspešni oracle, relevantne ID-jeve/generacije i putanje artefakata dovoljne za ponavljanje.

Svaki detaljni scenario koristi isto tumačenje:

| Polje | Šta određuje |
|---|---|
| Svrha/invarijante | Svojstvo koje se dokazuje, a ne samo funkciju koja se poziva. |
| Postavka | Tačan logički i fizički preduslov. |
| Postupak/otkaz | Uređene akcije i determinističku granicu. |
| Obavezni oracle | Klijentska, logička, fizička, statusna i brojačka opažanja koja moraju važiti. |
| Dozvoljeni ishodi | Namerno ograničen skup samo tamo gde je model trajnosti zaista dvosmislen. |
| Zabranjeni ishodi | Rezultate koji moraju oboriti scenario čak i ako neki konačni ključevi deluju ispravno. |
| Varijacije nastavnog osoblja | Ulaze koje osoblje sme promeniti bez promene svojstva. |
| Pitanja za odbranu | Uzročna pitanja na koja svaki član tima treba da ume da odgovori iz traga izvršavanja. |

### 29.1 API i ponašanje modela

| ID | Scenario | Obavezni oracle |
|---|---|---|
| `CP1-API-001` | Upis, čitanje, prepisivanje i prazna vrednost | Vraćaju se tačni najnoviji bajtovi; prazno nije `NOT_FOUND`. |
| `CP1-API-002` | Brisanje postojećih i nepostojećih ključeva | Oba brisanja uspevaju; čitanja vraćaju `NOT_FOUND`; tombstone je dostupan za pregled. |
| `CP1-API-003` | Ograničeno uređeno skeniranje | Tačna uređena lista živih parova ključ/vrednost u `[start,end)`, sa ispravnim limitom. |
| `CP1-API-004` | Konkurentne mutacije istog ključa | Opaženi rezultat odgovara jednom dozvoljenom potpunom redosledu i uspešne operacije nisu izgubljene. |
| `CP1-API-005` | Skeniranje konkurentno sa mutacijama | Rezultat je jednak jednom važećem lokalnom snapshot-u, a ne nemogućoj mešavini. |

#### `CP1-API-001` — upis, čitanje, prepisivanje i prazna vrednost

**Šta se ovde uči.** Ključ ima jednu trenutnu logičku vrednost iako se u njegovoj istoriji pojavljuje više mutacija. Prazan niz bajtova i dalje je sačuvana vrednost; brisanje je druga vrsta zapisa. Zato baza čuva i bajtove i vrstu operacije, umesto da postojanje ključa zaključuje iz dužine vrednosti.

**Kako čitati dokaze.** Posle svakog prepisivanja uporedi dekodirane bajtove, pa poveži istoriju u WAL-u sa jednim zadržanim zapisom u MemTable. Brojači append i force operacija pokazuju da zamena zapisa u memoriji nije zaobišla put koji obezbeđuje trajnost.

**Na odbrani — primer obrazloženja.** „WAL čuva prihvaćene mutacije potrebne za oporavak; MemTable treba da zadrži samo pobedničku verziju ovog ključa. Čitanje poslednje, prazne vrednosti uspeva zato što je njen zapis PUT, a ne tombstone.“ U svom tragu izvršavanja pokaži vrstu zapisa i odgovor.

**Granica dokaza.** Ovaj scenario proverava redovno upisivanje i čitanje. Brojači uspešnih force operacija podržavaju proveru redosleda, ali preživljavanje naglog restarta proveravaju WAL scenariji.

- **Svrha/invarijante:** dokazati tačno očuvanje bajtova, pravilo pobede najvećeg rednog broja i razliku između prazne vrednosti i odsutnog ključa. Ovo prvenstveno proverava I1–I3 bez pada.
- **Postavka:** čist volumen, podrazumevani MemTable prag, spreman čvor. Resetovati brojače skladišta. Koristiti ključ `alpha`; neka `A` sadrži najmanje jedan netekstualni bajt, `B` drugačije bajtove, a `E` niz bajtova nulte dužine.
- **Postupak:** `PUT(alpha,A)` → `GET(alpha)` → `PUT(alpha,B)` → `GET(alpha)` → `PUT(alpha,E)` → `GET(alpha)` → `SCAN[alpha,alphb)` sa limitom većim od jedan. Koristiti različit ID zahteva za svaki poziv.
- **Obavezni klijentski/logički oracle:** sva tri PUT poziva vraćaju `200`; GET pozivi vraćaju redom tačno `A`, `B` i `E`; završno skeniranje sadrži tačno jednu stavku `(alpha,E)`. Prazan Base64 dekodira se u nula bajtova i i dalje koristi HTTP `200`, nikada `404`.
- **Obavezni fizički/statusni oracle:** potrošena su tačno tri redna broja mutacija; pri čistom izvršavanju `nextSequence = 4`, `lastAcceptedSequence = lastDurableSequence = 3`, a razlike brojača pokazuju tri završena WAL dopisivanja i tri uspešna WAL force poziva. Aktivna MemTable zadržava jedan zapis za `alpha`, a ne tri.
- **Dozvoljeni ishodi:** nema dozvoljene logičke dvosmislenosti. Tim definiše fizičke detalje WAL baferovanja i tačne veličine okvira.
- **Zabranjeni ishodi:** UTF-8/string konverzija proizvoljnih bajtova, zastareli `A`/`B`, `NOT_FOUND` za `E`, više od jedne stavke skeniranja za `alpha` ili uspešan PUT bez uvećanja njegovog force brojača.
- **Varijacije nastavnog osoblja:** ključ, binarni obrasci bajtova, broj prepisivanja, položaj prazne vrednosti i vrednosti do javnog maksimuma.
- **Pitanja za odbranu:** Zašto je prazno različito od tombstone zapisa? Zašto MemTable sme zadržati jedan zapis iako WAL sadrži tri?

#### `CP1-API-002` — brisanje postojećih i nepostojećih ključeva

**Šta se ovde uči.** Brisanje ostavlja verzionisanu oznaku brisanja, odnosno tombstone. Samo uklanjanje ključa iz memorije ne bi poručilo kasnijem čitanju da potisne stariju sačuvanu vrednost. Brisanje nepostojećeg ključa prati isti ugovor o redosledu mutacija, iako se njegovo vidljivo stanje već vodi kao odsutno.

**Kako čitati dokaze.** Sam rezultat da ključ ne postoji ne razlikuje ispravan tombstone od prećutno ignorisane DELETE operacije. Pregledaj objavljene zapise i njihove redne brojeve, uz odgovore pre i posle restarta.

**Na odbrani — primer obrazloženja.** „Brisanje dobija redni broj jer učestvuje u redosledu verzija. Pobednički tombstone nalaže čitaocu da vrati odsustvo umesto da nastavi do starijeg PUT zapisa. Po našem ugovoru, i brisanje nepostojećeg ključa mora da ostavi ovu oznaku.“ Pokaži obe oznake u inspektoru.

**Granica dokaza.** Ova postavka proverava semantiku brisanja i njegovo fizičko čuvanje. Ne konstruiše svaki mogući raspored starijih vrednosti u više SSTable fajlova; scenariji spajanja izvora i compaction operacije proširuju tu proveru.

- **Svrha/invarijante:** dokazati da je DELETE mutacija, da brisanje nepostojećeg ključa uspeva i da tombstone zapisi ostaju pravi uređeni zapisi prema I3/I8.
- **Postavka:** čist spreman čvor. Uspešno sačuvati `PUT(alpha,A)`; potvrditi `GET(alpha)=A`.
- **Postupak:** poslati `DELETE(alpha)`, pa `GET(alpha)`; poslati `DELETE(ghost)` za nikada stvoren ključ, pa `GET(ghost)`; zatražiti ručni flush i sačekati objavljivanje; restartovati nad istim volumenom.
- **Obavezni klijentski/logički oracle:** oba DELETE poziva vraćaju `200`. Oba GET poziva pre i posle restarta vraćaju standardni omotač `404 NOT_FOUND`. Skeniranje koje pokriva oba ključa i ima dovoljno veliki limit ne emituje nijedan od njih.
- **Obavezni fizički/statusni oracle:** dva DELETE zapisa dobijaju veće redne brojeve od starog PUT-a. Inspector objavljene SSTable pokazuje tombstone za `alpha` i za `ghost`; nijedan ne kodira kao prazan PUT. High-water mark manifesta pokriva oba redna broja brisanja.
- **Dozvoljeni ishodi:** stari PUT za `alpha` možda više ne postoji u tabeli nastaloj flush-om jer ga je noviji tombstone zamenio unutar iste MemTable generacije.
- **Zabranjeni ishodi:** vraćanje `404` iz samog DELETE-a, izostavljanje tombstone zapisa nepostojećeg ključa, predstavljanje DELETE-a kao prazne vrednosti ili oživljavanje `A` posle flush-a/restarta.
- **Varijacije nastavnog osoblja:** imena postojećeg/nepostojećeg ključa, broj ponovljenih brisanja, prethodna prepisivanja i pregled pre ili posle restarta.
- **Pitanja za odbranu:** Zašto brisanje nepostojećeg ključa i dalje mora dodeliti redni broj? Kako bi izbacivanje tombstone zapisa moglo otkriti stariju vrednost iz SSTable?

#### `CP1-API-003` — ograničeno uređeno skeniranje

**Šta se ovde uči.** Opsežno čitanje odgovara na pitanje o trenutno prisutnim ključevima, a ne o svakom fizičkom zapisu na koji naiđe. Najpre razrešava verzije i brisanja, pa broji emitovane rezultate. Poluotvorene granice omogućavaju da se susedni opsezi dodiruju bez dvostrukog uključivanja zajedničke granične vrednosti.

**Kako čitati dokaze.** Prati zašto `beta` ne daje rezultat, zašto `epsilon` ipak daje praznu vrednost i zašto je `omega` isključena iz `[alpha,omega)`. Manji limit mora da skrati već razrešenu listu prisutnih ključeva, umesto da broji obrisani ključ.

**Na odbrani — primer obrazloženja.** „Biram najnoviju verziju svakog ključa, odbacujem pobednički tombstone i tek onda prisutan rezultat brojim prema `limit`. Donja granica je uključena, a gornja isključena, pa naredni susedni opseg može tu da počne bez dupliranja.“ Pokaži to na očekivanim listama.

**Granica dokaza.** Tačne liste dokazuju zadatu semantiku opsega za ovu postavku. Ne dokazuju efikasno pozicioniranje u velikom fajlu niti bezbednost snapshot-a tokom konkurentnih izmena; za to postoje zasebni scenariji.

- **Svrha/invarijante:** dokazati poluotvorene granice, redosled neoznačenih ASCII bajtova, uklanjanje duplikata, filtriranje tombstone zapisa, očuvanje praznih vrednosti i primenu limita posle filtriranja.
- **Postavka:** na čistom čvoru napraviti `a=A`, `alpha=A1`, `beta=B`, `delta=D1`, `epsilon=empty`, `omega=O` i `zulu=Z`; prepisati `delta=D2`; obrisati `beta`.
- **Postupak:** izvršiti: (a) `SCAN[alpha,omega), limit=100`; (b) isti opseg sa `limit=2`; (c) `SCAN[a,alpha), limit=100`; i (d) `SCAN[omega,zulu), limit=100`.
- **Obavezni klijentski/logički oracle:** (a) je tačno `[(alpha,A1),(delta,D2),(epsilon,empty)]`; (b) su tačno prve dve stavke te liste; (c) je tačno `[(a,A)]`; (d) je tačno `[(omega,O)]`. Svaka lista je strogo uređena, nema duplirane ključeve, prijavljuje tačan broj i sadrži samo sintetičku opaženu particiju `(0,0)`.
- **Dozvoljeni ishodi:** nijedan izvan tačnih lista. Interni redosled iteratora nije važan ako se spoljašnji rezultat poklapa.
- **Zabranjeni ishodi:** uključivanje `omega` u prvi opseg, uračunavanje obrisanog `beta` u limit, izostavljanje praznog `epsilon`, vraćanje `D1`, vraćanje duplikata ili sortiranje po redosledu ubacivanja.
- **Varijacije nastavnog osoblja:** granični prefiksi, vrednosti, obrisani ključevi, mesta prepisivanja, krajevi opsega i limiti iz `1..1000`.
- **Pitanja za odbranu:** Zašto je gornja granica isključiva? U kojoj fazi se primenjuje `limit` u odnosu na izbor verzije i tombstone zapise?

#### `CP1-API-004` — konkurentne mutacije istog ključa

**Šta se ovde uči.** Konkurentnim zahtevima potreban je definisan logički redosled čak i kada se izvršavanje niti odloži. Uspešan WAL force predstavlja tačku linearizacije mutacije. Ovde pauza dokazuje da je raniji zahtev prošao tu tačku pre nego što je kasniji zahtev uopšte pozvan.

**Kako čitati dokaze.** Aktivirani hook i vremenski sled zahteva određuju obavezni redosled; redosled završavanja odgovora ga ne određuje. Poveži rastuće redne brojeve u WAL-u sa konačnom pobedničkom verzijom u memoriji i posle restarta. I dozvoljena implementacija koja blokira kasniji zahtev proverava predviđeni ugovor.

**Na odbrani — primer obrazloženja.** „Raniji zahtev je već linearizovan pri force operaciji. Kasniji zahtev zato mora da dobije veći redni broj i pobedi za ovaj ključ. Odložena primena u MemTable ne može da pretvori stariji redni broj u noviju verziju.“ Pokaži sinhronizaciju i poređenje koji to obezbeđuju u vašoj implementaciji.

**Granica dokaza.** Ovo kontrolisano preplitanje otkriva konkretnu grešku u redosledu. Ne dokazuje svaku moguću konkurentnu istoriju niti zahteva da kasniji upis završi dok je raniji još pauziran.

- **Svrha/invarijante:** dokazati jedan dozvoljeni potpuni redosled mutacija, force pre vidljivosti i razrešavanje prema rednom broju kada je primena na MemTable namerno odložena.
- **Postavka:** čist čvor; resetovati brojače. Aktivirati `wal.after-sync.before-memtable` sa `PAUSE`, filtrirano na zahtev `CP1-API-004-A`.
- **Postupak/otkaz:** pokrenuti `PUT(alpha,A)` i sačekati stanje failpoint-a `TRIGGERED`. Tek tada pozvati `PUT(alpha,B)` iz drugog klijenta. Zabeležiti pozivanje, osloboditi pauziranu operaciju i čekati oba odgovora uz ograničene rokove. Pročitati `alpha`, naglo ubiti proces, restartovati isti volumen i ponovo pročitati.
- **Obavezni klijentski/logički oracle:** oba PUT poziva vraćaju `200`. Pošto je force za A završen pre pozivanja B, B mora dobiti kasniji redni broj; GET pre pada i posle restarta vraća tačno `B`.
- **Obavezni fizički/statusni oracle:** postoje dva kompletna uspešna WAL okvira u strogo rastućem redosledu rednih brojeva i izbrojana su dva uspešna force poziva. Pobednik u MemTable/SSTable je B čak i ako se odložena primena A izvrši posle dela rada koji pripada B.
- **Dozvoljeni ishodi:** B sme blokirati do oslobađanja A ili nastaviti u konkurentnijem dizajnu. Ne ocenjuje se redosled završetka odgovora, već logički redosled rednih brojeva.
- **Zabranjeni ishodi:** konačni `A`, izgubljena uspešna mutacija, jednaki/obrnuti redni brojevi, isprepletani WAL bajtovi, deadlock ili izbor pobednika prema poslednjoj niti koja je pozvala `Map.put`.
- **Varijacije nastavnog osoblja:** vrednosti, ključ, zahtev koji se pauzira, raspoređivanje niti i dodatni treći pisac posle oslobađanja.
- **Pitanja za odbranu:** Zašto je A već linearizovan na pauzi? Zašto poređenje rednih brojeva štiti od kasne primene na MemTable?

#### `CP1-API-005` — skeniranje konkurentno sa mutacijama

**Šta se ovde uči.** Snapshot fiksira stanje koje jedno opsežno čitanje posmatra. Kasnije mutacije mogu da promene bazu, ali ne mogu naknadno da promene taj uhvaćeni pogled. Zaštita pogleda podrazumeva i da njegovi memorijski izvori i fajlovi ostanu upotrebljivi do završetka čitanja.

**Kako čitati dokaze.** Koristi snapshot hook da razdvojiš uhvaćeno staro stanje od kasnijeg stanja posle obe mutacije. Čak i lista koja bi mogla da postoji u nekom drugom trenutku nije ispravna za ovaj već uhvaćeni snapshot. Blokiranje upisa je dozvoljeno; test ne sme da čeka njihov završetak pre oslobađanja čitanja.

**Na odbrani — primer obrazloženja.** „Pauzirano čitanje zadržava stari pogled, pa uključuje ranije prisutan ključ i isključuje kasnije dodati ključ. Naredno čitanje vidi obe završene mutacije. Naša brava ili snapshot handle objekti sprečavaju i promenu uhvaćenih podataka i brisanje fajlova koje pogled još koristi.“ Pokaži njihov životni vek u kodu.

**Granica dokaza.** Ovde se proverava lokalni snapshot jednog opsežnog čitanja, a ne transakcija koja obuhvata više klijentskih zahteva. Prolazak testa ne obećava da sva odvojena kasnija čitanja vide isto staro stanje.

- **Svrha/invarijante:** dokazati da SCAN koristi jedan zaštićeni lokalni snapshot umesto spajanja stanja izvora koja nikada nisu istovremeno postojala.
- **Postavka:** čist čvor sa `alpha=A` i `gamma=G`. Aktivirati `scan.after-snapshot.before-merge` sa `PAUSE`, filtrirano na zahtev `CP1-API-005-scan`.
- **Postupak/otkaz:** pokrenuti `SCAN[alpha,omega)` i sačekati `TRIGGERED`, što dokazuje da je pogled preuzet. Pozvati `PUT(beta,B)` i `DELETE(gamma)` iz drugih klijenata, pa osloboditi skeniranje. Sačekati skeniranje i obe mutacije, pa ponovo poslati isto skeniranje. Restartovati i ponoviti završno skeniranje.
- **Obavezni klijentski/logički oracle:** pauzirano skeniranje je tačno `[(alpha,A),(gamma,G)]`. Posle uspeha obe mutacije, kasnije skeniranje i skeniranje posle restarta su tačno `[(alpha,A),(beta,B)]`.
- **Dozvoljeni ishodi:** dok je prvo skeniranje pauzirano, mutacije smeju blokirati iza njegovog read lock-a ili završiti uz zasebno zaštićen snapshot. Obe implementacije su važeće.
- **Zabranjeni ishodi:** nemoguća mešavina kao `[(alpha,A),(beta,B),(gamma,G)]`, dupliran ključ, upotreba posle brisanja/greška fajla, deadlock ili gubitak mutacije posle restarta.
- **Varijacije nastavnog osoblja:** ključevi na granicama blokova/tabela, ubačeni/obrisani ključ, opseg i limit i to da li održavanje objavi nepovezanu tabelu dok se snapshot zadržava.
- **Pitanja za odbranu:** Koji objekat ili brava štiti preuzeti pogled? Kada compaction sme obrisati fajlove koje koristi pauzirano skeniranje?

### 29.2 Trajnost WAL-a i oporavak

| ID | Scenario | Obavezni oracle |
|---|---|---|
| `CP1-WAL-001` | Prekid posle potvrđenih mutacija | Svaka potvrđena mutacija prisutna je posle restarta. |
| `CP1-WAL-002` | Pad na `wal.after-record-prefix`, uz promenu preseka unutar zaštićenog zaglavlja i tela | Pokretanje odseca samo nepotpun završetak; raniji zapisi ostaju; nepotpuna mutacija je odsutna. |
| `CP1-WAL-003` | Oštećenje jednog bajta kompletnog WAL okvira, uključujući izvršavanje koje menja njegovu zaštićenu dužinu/zaglavlje | Pokretanje ostaje nespremno i prijavljuje oštećenje uokvirivanja ili kontrolne sume; ne klasifikuje pogrešno kompletan okvir kao prekinut završetak. |
| `CP1-WAL-004` | `IO_ERROR` tokom dopisivanja ili force poziva | Mutacija nije prijavljena kao uspešna niti učinjena vidljivom; mehanizam odbija kasnije upise do oporavka. |
| `CP1-WAL-005` | Pad posle force-a, pre MemTable | Mutacija se ponovo primenjuje i vidljiva je posle restarta uprkos odsustvu odgovora. |
| `CP1-WAL-006` | Pad posle dopisivanja, pre force-a | Mutacija sme biti prisutna ili odsutna; stanje je važeće, nema delimične vrednosti i ranije potvrđeni podaci ostaju. |
| `CP1-WAL-007` | Oporavak više rotiranih segmenata | Redosled replay-a i sledeći redni broj ispravni su preko granica segmenata. |
| `CP1-WAL-008` | Ponavljani padovi tokom oporavka | Konačan sadržaj odgovara oporavku bez pada; replay je idempotentan. |

#### `CP1-WAL-001` — prekid posle potvrđenih mutacija

**Šta se ovde uči.** Uspešan odgovor predstavlja obećanje trajnosti. Naglo gašenje procesa uklanja mogućnost da se podaci naknadno spasu tokom urednog gašenja i uništava njegovu nestalnu MemTable. WAL već mora da sadrži sve što je potrebno za oporavak potvrđenog logičkog stanja.

**Kako čitati dokaze.** Poveži završene klijentske odgovore, priraštaje brojača uspešnih force operacija, trag ponovne primene i rekonstruisani model. Dodatna mutacija posle oporavka proverava da se dodela rednih brojeva nastavlja posle oporavljene istorije, a ne samo da su vrednosti ponovo čitljive.

**Na odbrani — primer obrazloženja.** „U trenutku gašenja, poslednju potvrđenu mutaciju štiti njen WAL zapis za koji je force uspeo. Sam povratak iz baferovanog upisa ne bi uspostavio tu garanciju. Oporavak proverava dnevnik, rekonstruiše stanje i bira redni broj koji se ne sudara sa zadržanim zapisima.“ Pokaži taj zapis i novi redni broj.

**Granica dokaza.** Ovde se proverava nagli pad procesa u okviru ugovora o skladištenju ove kontrolne tačke. Ne simulira se gubitak celog volumena niti uređaj koji lažno prijavljuje uspešan force.

- **Svrha/invarijante:** neposredno dokazati I1 i I6: svaki uspešan odgovor ostaje važeći kada nestane nestalno stanje procesa.
- **Postavka:** čist volumen sa MemTable pragom dovoljno velikim da zapisi testa ne izazovu automatsku rotaciju. Napraviti nezavisan referentni model. Resetovati brojače.
- **Postupak/otkaz:** izvršiti najmanje 25 sekvencijalnih uspešnih mutacija sa PUT operacijama, prepisivanjima, brisanjima, brisanjem nepostojećeg ključa, praznom vrednošću i binarnim vrednostima. Proveravati izabrana čitanja tokom izvršavanja. Potvrditi da su svi odgovori mutacija završeni, pa poslati `SIGKILL` bez flush-a ili urednog gašenja. Restartovati isti volumen.
- **Obavezni klijentski/logički oracle:** posle spremnosti, svaki generisani ključ i nekoliko ograničenih skeniranja tačno odgovaraju referentnom modelu. Svako potvrđeno brisanje ostaje odsutno, a svaka potvrđena prazna vrednost ostaje prisutna.
- **Obavezni fizički/statusni oracle:** interval pre pada izbrojao je jedan uspešan WAL force po potvrđenoj mutaciji. Oporavak prijavljuje replay svakog važećeg zapisa iznad high-water granice, stvara nov aktivni WAL pre spremnosti i postavlja `nextSequence` iznad najvećeg važećeg zapisa. Jedna dodatna uspešna mutacija dobija taj sledeći redni broj i preživljava drugi prekid/restart.
- **Dozvoljeni ishodi:** oporavak sme izvršiti flush ponovo primenjene nepromenljive MemTable pre spremnosti ili odmah posle nje; raspored fajlova sme se razlikovati, ali logičko stanje ne sme.
- **Zabranjeni ishodi:** gubitak bilo koje potvrđene mutacije, oživljavanje, delimična vrednost, ponovna upotreba/sudar rednog broja, spremnost pre replay-a ili oslanjanje na uredno gašenje radi prolaska.
- **Varijacije nastavnog osoblja:** broj mutacija, mešavina operacija, prostor ključeva, vrednosti, prekid posle bilo kog potvrđenog odgovora i manji prag koji izaziva flush nekih ranijih generacija.
- **Pitanja za odbranu:** Koji trajni objekat štiti poslednju potvrđenu operaciju u trenutku prekida? Zašto je uspešan odgovor jači dokaz od „write poziv se završio“?

#### `CP1-WAL-002` — nepotpun završni okvir na više mesta preseka

**Šta se ovde uči.** Nepotpuni završetak dnevnika, odnosno torn tail, nastaje kada se dodavanje poslednjeg okvira prekine pre njegovog završetka. Raniji potpuni okviri ostaju upotrebljivi. Popravka uklanja samo taj nepotpuni sufiks; nije dozvola da se odbaci bilo koji zapis koji oporavak teško dekodira.

**Kako čitati dokaze.** Sačuvani pomeraj `L` određuje tačnu granicu popravke nezavisno od oporavka. Pregledaj fajl pre pokretanja, pa poveži popravljenu dužinu, brojač popravki, očuvane početne vrednosti i drugi restart. Uklanjanje fajla posle kasnijeg objavljivanja ne treba pomešati sa dodatnim skraćivanjem.

**Na odbrani — primer obrazloženja.** „Ubačeni prekid dokazuje da je poslednji okvir samo pravi prefiks. Skraćujem fajl do početka tog okvira i radim force popravke, tako da novi pad ne zahteva postepeno uklanjanje ranijih zapisa. Za potpun okvir sa pogrešnim kontrolnim zbirom nemam takvo opravdanje i oporavak mora da prijavi neuspeh.“ Pokaži granice okvira.

**Granica dokaza.** Rezultat obuhvata nepotpune završne okvire na ispitanim mestima prekida. Ne dozvoljava prećutnu popravku oštećenja u sredini fajla ili potpunog oštećenog okvira, čak ni blizu kraja fajla.

- **Svrha/invarijante:** dokazati usko pravilo prekinutog završetka: odseca se samo strogo nepotpun završni okvir, a svaki raniji kompletan okvir ostaje nepromenjen.
- **Postavka:** za svaki podslučaj napraviti nov volumen, potvrditi `PUT(base1,V1)` i `PUT(base2,V2)`, zabeležiti ID aktivnog WAL-a i tačnu dužinu u bajtovima `L` i nezavisno znati kodiranu dužinu sledećeg testnog okvira.
- **Postupak/otkaz:** aktivirati `wal.after-record-prefix` sa `CRASH` za `PUT(torn,T)`. Izvršiti najmanje tri važeća `prefixBytes` preseka: unutar zaštićenog zaglavlja dužine, neposredno posle zaštićenog zaglavlja i jedan bajt pre kraja kompletnog okvira. Sačekati završetak kontejnera. Pre oporavka `inspect wal` mora klasifikovati završni segment kao `TORN_TAIL` na početku okvira `L`. Restartovati isti volumen, pa ga restartovati još jednom.
- **Obavezni klijentski/logički oracle:** `base1` i `base2` ostaju tačni; `torn` je `NOT_FOUND` posle oba restarta jer kompletan okvir nije postojao.
- **Obavezni fizički/statusni oracle:** prvi oporavak skraćuje tačno na `L`, izvršava force popravke i jednom uvećava brojač prekinutih završetaka. Ne prijavljuje oštećenje. Kasniji oporavak ne uklanja nijedan dodatni kompletan okvir i ostaje idempotentan; ako popravljeni stari segment još postoji, njegov važeći kraj ostaje `L`.
- **Dozvoljeni ishodi:** čišćenje sme kasnije obrisati popravljeni stari segment nakon bezbednog objavljivanja njegovih zapisa. ID-jevi fajlova smeju imati praznine zbog stvaranja novog WAL-a.
- **Zabranjeni ishodi:** prihvatanje delimične mutacije, brisanje bilo kog osnovnog zapisa, skraćivanje na offset različit od početka nepotpunog okvira, tretiranje strogog prefiksa kao važećeg praznog/podrazumevanog zapisa ili ponovljeno skraćivanje WAL-a.
- **Varijacije nastavnog osoblja:** svako važeće mesto preseka, vrsta okvira, dužina ključa/vrednosti, ID segmenta i broj ponavljanja pada.
- **Pitanja za odbranu:** Koji dokaz dozvoljava bezbedno odbacivanje ovog završetka? Zašto bi kompletan okvir sa lošom kontrolnom sumom zahtevao drugačiji ishod?

#### `CP1-WAL-003` — oštećenje kompletnog okvira

**Šta se ovde uči.** Potpun oštećen zapis može da sadrži već potvrđenu mutaciju. Njegovo odbacivanje moglo bi da poništi obećanje dato klijentu. Zaštićeno uokviravanje i kontrolni zbirovi razlikuju strukturno oštećenje od usko definisanog nepotpunog sufiksa koji sme da se popravi.

**Kako čitati dokaze.** Očuvanje dužine fajla uz promenu jednog poznatog bajta čini ovo eksperimentom sa oštećenjem podataka. Kasniji potpun okvir sprečava da se ceo preostali sufiks proglasi običnim prekinutim dodavanjem. Dijagnostika mora da odredi oštećenje bez skraćivanja fajla ili izlaganja delimične baze.

**Na odbrani — primer obrazloženja.** „Blizina kraja fajla ne znači da zapis sme da se odbaci. Okvir je potpun, ili je njegovo zaštićeno zaglavlje neispravno, pa oporavak ne može da dokaže da skraćivanje čuva potvrđene upise. Prijavljujem pomeraj i odbijam spremnost umesto da nagađam.“ Pokaži promenjeni bajt i odgovarajuću proveru.

**Granica dokaza.** Eksplicitni neuspeh baze ovde je očekivani ispravan ishod testa. Scenario proverava detekciju i odbijanje posluživanja nepouzdanog stanja; ne zahteva popravku ili rekonstrukciju oštećenih potvrđenih podataka.

- **Svrha/invarijante:** dokazati I7 i obezbediti da oštećeno uokvirivanje ne može biti prikazano kao običan prekinut završetak.
- **Postavka:** napraviti i potvrditi najmanje tri mutacije koje postoje samo u WAL-u, tako da iza izabranog kompletnog ciljnog okvira postoji kompletan zapis. Naglo zaustaviti proces, pa klonirati pripremljeni volumen za nezavisne podslučajeve. Zabeležiti ciljni fajl, granice okvira i izvornu dužinu fajla.
- **Postupak/otkaz:** dok je proces zaustavljen, promeniti tačno jedan bajt i očuvati dužinu fajla. Obavezni podslučajevi menjaju: (a) bajtove operacije/ključa/vrednosti pokrivene kontrolnom sumom; (b) sačuvanu kontrolnu sumu zapisa; (c) zaštićenu dužinu/zaglavlje zapisa ili njegovu zaštitu; i (d) magic zaglavlja segmenta, identitet/verziju ili kontrolnu sumu zaglavlja. Pokrenuti čvor posle svake nezavisne izmene.
- **Obavezni klijentski/lifecycle oracle:** spremnost ostaje `503`; životni ciklus prelazi u `FAILED` sa dijagnostikom uokvirivanja/kontrolne sume i offset-om fajla. Javni KV saobraćaj se ne opslužuje.
- **Obavezni fizički oracle:** dužina oštećenog fajla se ne smanjuje, nema „best effort“ skeniranja sufiksa i `inspect wal` prijavljuje `CORRUPT` na izmenjenom zapisu ili zaglavlju segmenta. Raniji važeći ključevi ne izlažu se kroz delimično spremnu bazu.
- **Dozvoljeni ishodi:** precizna kategorija greške može biti `WAL_FRAME`, `WAL_LENGTH_GUARD` ili `CHECKSUM`, prema izmenjenom polju, pod uslovom da je izričita i stabilna.
- **Zabranjeni ishodi:** odsecanje kompletnog oštećenog okvira kao prekinutog završetka, preskakanje i primena kasnijih okvira, pokretanje kao prazne/delimično čitljive baze ili neprimetna popravka bajtova.
- **Varijacije nastavnog osoblja:** položaj ciljnog okvira, polje zaglavlja segmenta, izmenjeno zaštićeno polje, bit maska, PUT naspram DELETE i to da li je oštećeni okvir unutrašnji ili fizički poslednji, ali potpuno prisutan.
- **Pitanja za odbranu:** Zašto „blizu EOF-a“ ne dozvoljava odsecanje loše kontrolne sume? Koji bajtovi omogućavaju parseru da zna da je samo kompletno zaglavlje oštećeno?

#### `CP1-WAL-004` — ubrizgane greške dopisivanja i force-a

**Šta se ovde uči.** Prijavljena I/O greška razdvaja ono što tekući proces sme da prikaže od onoga što kasniji oporavak može da pronađe. Neuspešan force ne daje garanciju trajnosti, ali ni ne dokazuje da su svi dodati bajtovi nestali. Nastavak upisivanja iza takvog neizvesnog završetka vezao bi kasnije zapise za nepouzdano uokviravanje.

**Kako čitati dokaze.** Uporedi slučajeve bez bajtova, sa pravim prefiksom i sa potpunim okvirom bez uspešnog force-a. U svim slučajevima tekući proces mora da uskrati uspeh i vidljivost i odbije naredni upis. Samo slučaj potpunog okvira dopušta potpuno prisustvo posle restarta.

**Na odbrani — primer obrazloženja.** „Zaustavljam put upisivanja jer ne mogu bezbedno da dodajem iza ove granice neuspeha. Kandidat nikada nije objavljen tekućim čitanjima. Posle restarta, provereni potpuni bajtovi mogu da ga rekonstruišu, ali delimični prefiks ne može da postane vrednost.“ Poveži svaki ishod sa ubačenom greškom na stvarnom I/O putu.

**Granica dokaza.** Prisustvo tokom oporavka posle greške force operacije ne opravdava uspešan odgovor pre restarta. To su različita opažanja sa različitim dokazima; ranije potvrđena početna vrednost sve vreme ostaje obavezna.

- **Svrha/invarijante:** dokazati I2 i pravilo fatalnog otkaza puta upisa: nijedna mutacija sa neuspelim I/O ne postaje vidljiva u živom procesu i nijedno kasnije dopisivanje ne postavlja se iza neizvesnog završetka.
- **Postavka:** svaki podslučaj počinje čistim volumenom sa potvrđenim `PUT(base,V)` i resetovanom epohom brojača.
- **Postupak/otkaz:** izvršiti tri nezavisna podslučaja: (a) `IO_ERROR` na `wal.before-append`; (b) `IO_ERROR` na `wal.after-record-prefix` sa važećim strogim prefiksom; (c) `IO_ERROR` na `wal.after-append.before-sync`. Poslati `PUT(candidate,C)`, posmatrati odgovor, pokušati `GET(candidate)` ako su čitanja i dalje omogućena, pa pokušati još jednu mutaciju. Ubiti/restartovati mehanizam u otkazu i proveriti stanje.
- **Obavezni klijentski/statusni oracle:** `candidate` nikada ne dobija uspeh i nikada nije vidljiv pre restarta. Režim mehanizma postaje `FAILED` za upise; kasnija mutacija odbija se neuspešnom storage/not-ready greškom i ne dopisuje zapis iza neuspelog završetka.
- **Obavezni fizički oracle:** podslučaj (a) ne dopisuje nijedan bajt kandidata; (b) ostavlja strogi završetak koji oporavak odseca i kandidat je odsutan; (c) broji završeno dopisivanje i pokušaj force-a, ali ne i uspešan force. Posle podslučaja (c) oporavak sme dati tačno jedan od dva kompletna modela — kandidat je odsutan ili je tačno `C` — jer je kompletan okvir bez force-a imao nepoznat ishod trajnosti.
- **Dozvoljeni ishodi:** posle otkaza puta upisa čitanja smeju biti odbijena ili nastaviti da opslužuju poslednji trajni čitljivi pogled. Za otkaz force-a posle restarta dozvoljeni su samo potpuno odsustvo ili potpuno prisustvo.
- **Zabranjeni ishodi:** uspešan odgovor, vidljivost kandidata pre restarta, delimična vrednost, nastavak kasnijih WAL dopisivanja, tretiranje podslučaja delimičnog prefiksa kao oštećenja umesto oporavljivog završetka ili dozvoljavanje proizvoljnog stanja posle restarta.
- **Varijacije nastavnog osoblja:** redni poziv upisa koji otkazuje, dužina prefiksa, force naspram dopisivanja, ključevi/vrednosti i to da li je sledeća odbijena operacija PUT ili DELETE.
- **Pitanja za odbranu:** Zašto prijavljena force greška znači neizvestan završetak? Zašto je prelazak u `FAILED` bezbedniji od prostog ponavljanja dopisivanja u isti segment?

#### `CP1-WAL-005` — pad posle force-a, pre objavljivanja u MemTable

**Šta se ovde uči.** Trajnost, vidljivost u memoriji i klijentovo saznanje predstavljaju odvojene trenutke. Na ovom hook-u WAL force je uspeo, iako MemTable nije ažurirana i uspešan odgovor nije stigao klijentu. Oporavak zato ima jednoznačnu obavezu.

**Kako čitati dokaze.** Hook dokazuje više nego što bi sam izostanak odgovora mogao. Pronađi potpun zapis za koji je force uspeo i njegovu ponovnu primenu, pa proveri tačnu vrednost posle oba restarta i odsustvo novih WAL kopija nastalih ponovnom primenom.

**Na odbrani — primer obrazloženja.** „Klijent ne zna ishod, ali WAL zapis za koji je force uspeo znači da je mutacija već trajno prihvaćena u okviru ovog ugovora. Oporavak mora da je vrati iako nije stigla do stare MemTable. Ponovna primena čita postojeći merodavni zapis; ne podnosi novu mutaciju.“ Pokaži to razdvajanje u kodu.

**Granica dokaza.** Obavezno prisustvo proizlazi iz dokaza o uspešnom force-u. Ne prenosi ovaj zaključak na svaki zahtev bez odgovora; susedni scenario pre force-a namerno ima drugačije dozvoljene ishode.

- **Svrha/invarijante:** izdvojiti granicu trajnosti između merodavnog WAL-a i nestalnog stanja za čitanje prema I1/I2.
- **Postavka:** čist čvor bez `alpha`; aktivirati `wal.after-sync.before-memtable` sa `CRASH`, filtrirano na zahtev `CP1-WAL-005-put`.
- **Postupak/otkaz:** poslati `PUT(alpha,A)`. Sačekati završetak procesa, zabeležiti da uspešan odgovor nije završen i restartovati isti volumen. Pročitati `alpha`, pregledati brojače/status oporavka, pa restartovati još jednom.
- **Obavezni klijentski/logički oracle:** `GET(alpha)` vraća tačno `A` posle oba restarta. Odsustvo nije dozvoljen dvosmislen ishod jer hook dokazuje uspešan force.
- **Obavezni fizički/statusni oracle:** oporavak validira i ponovo primenjuje sinhronizovani zapis, ne dopisuje kopiju oporavka, postavlja sledeći redni broj iznad njega i stvara nov aktivni WAL pre spremnosti.
- **Dozvoljeni ishodi:** klijent sme videti gubitak veze ili odsustvo odgovora; ne sme dobiti izmišljen odgovor greške pre naglog zaustavljanja.
- **Zabranjeni ishodi:** nedostajući `alpha`, duple verzije nastale dopisivanjem tokom replay-a, ponovna upotreba rednog broja, prijava prekinutog/oštećenog okvira ili prijavljivanje spremnosti pre nego što `alpha` može da se rekonstruiše.
- **Varijacije nastavnog osoblja:** PUT/DELETE, ključ/vrednost, raniji potvrđeni zapisi, broj aktiviranja i drugi pad na `recovery.after-wal-replay.before-ready`.
- **Pitanja za odbranu:** Zašto je ova operacija bez odgovora ipak obavezna posle oporavka? Gde je bila njena jedina merodavna kopija neposredno posle force-a?

#### `CP1-WAL-006` — pad posle kompletnog dopisivanja, pre force-a

**Šta se ovde uči.** Završetak append operacije i garantovanje trajnosti predstavljaju različite granice. Pre uspešnog force-a okruženje za skladištenje može da zadrži potpun okvir ili da ga izgubi. Test mora da prihvati upravo te alternative, bez ublažavanja zaštite ranije potvrđenih podataka.

**Kako čitati dokaze.** Izvedi moguće modele pre oporavka: samo stari model, ili taj model sa potpunom kandidatskom mutacijom. Uporedi celo oporavljeno stanje sa jednim kandidatom, pa proveri da kasnija potvrđena mutacija opstaje bez sudara rednih brojeva.

**Na odbrani — primer obrazloženja.** „Uspešan force nije dokazan, pa ne mogu da zahtevam ni prisustvo ni odsustvo. Mogu da zahtevam celovitu vrednost ako postoji i očuvanje svih ranijih potvrda. Naredni redni broj mora da bude veći od rednih brojeva svih ispravnih zadržanih okvira, uključujući ovaj ako je opstao.“ Pokaži zatečenu zadržanu istoriju.

**Granica dokaza.** Izvršavanje u kojem bajtovi ostanu demonstrira jedan dozvoljen ishod; ne čini njihovo zadržavanje obaveznim u budućim izvršavanjima. Neizvesnost nikada ne dozvoljava delimične vrednosti, gubitak početnog stanja ili proizvoljan neuspeh oporavka.

- **Svrha/invarijante:** objasniti namerno dvosmislen ishod pre force-a bez slabljenja obaveza prema starijim potvrđenim podacima.
- **Postavka:** čist čvor sa potvrđenim `PUT(base,V)`; aktivirati `wal.after-append.before-sync` sa `CRASH` za zahtev `CP1-WAL-006-put`.
- **Postupak/otkaz:** poslati `PUT(candidate,C)`, sačekati završetak/odsustvo odgovora i restartovati. Pročitati oba ključa i zabeležiti oporavljeni model kandidata. Poslati `PUT(after,R)`, ponovo restartovati i proveriti sve rezultate/redne brojeve.
- **Obavezni oracle:** `base=V` i kasnije potvrđeni `after=R` uvek preživljavaju. Neposredno posle prvog restarta kandidat je ili tačno `C` ili potpuno odsutan; drugi bajtovi/vrednosti nisu dozvoljeni. Sledeći redni broj veći je od svakog važećeg okvira koji je oporavak stvarno zadržao, pa kasnija mutacija nikada ne pravi sudar.
- **Dozvoljeni ishodi:** oba kompletna modela `{base}` i `{base,candidate=C}` su ispravna jer je dopisivanje završeno, ali force nije.
- **Zabranjeni ishodi:** gubitak base, delimičan/oštećen kandidat predstavljen kao podatak, proizvoljan neuspeh pokretanja za inače važeći kompletan okvir, tvrdnja da kandidat mora biti odsutan ili ponovna upotreba rednog broja već prisutnog u zadržanom okviru.
- **Varijacije nastavnog osoblja:** to da li okruženje slučajno zadržava bajtove bez force-a, vrsta/veličina zapisa, broj prethodnih segmenata i ponovljeni restart.
- **Pitanja za odbranu:** Zašto test ne sme insistirati na odsustvu? Kako oporavak bira `nextSequence` ako je kompletan okvir bez force-a prisutan?

#### `CP1-WAL-007` — replay više WAL segmenata redom

**Šta se ovde uči.** Identifikatori segmenata uređuju fajlove dnevnika, dok redni brojevi mutacija određuju redosled verzija zapisa. Praznine među identifikatorima fajlova su bezopasne; ponovljeni ili opadajući redni brojevi zapisa krše ugovor dnevnika. Oporavak proverava postojeću istoriju umesto da sortiranjem neispravnog ulaza izmisli neku moguću istoriju.

**Kako čitati dokaze.** Prati prepisivanja i brisanje preko granica segmenata, pa pregledaj nezavisno izračunati naredni redni broj i identifikator novog segmenta. Kopijom sa neispravnim redosledom pokaži da pojedinačno ispravni kontrolni zbirovi ne dokazuju globalno ispravnu istoriju.

**Na odbrani — primer obrazloženja.** „Obilazim segmente po identifikatoru i pri dekodiranju proveravam strogo rastuće redne brojeve mutacija. Najveći redni broj određuje vrednost. Sortiranje neispravne istorije rednih brojeva sakrilo bi kršenje pravila skladištenja umesto da ga otkrije.“ Odredi prvu neispravnu granicu u pripremljenom ulazu.

**Granica dokaza.** Postavka proverava i dozvoljene praznine i neispravan redosled zapisa. Ne dozvoljava da se veći identifikator segmenta ili tabele koristi umesto poređenja rednih brojeva zapisa.

- **Svrha/invarijante:** dokazati globalnu validaciju rednih brojeva i razrešavanje po najvećem rednom broju preko granica segmenata, umesto po redosledu listanja sistema fajlova.
- **Postavka:** napraviti pripremljen važeći volumen koristeći dokumentovani format i nezavisan graditelj testnih podataka: prazan manifest generacije 0; ID-jevi WAL segmenata `2`, `5` i `9`; segment 2 ima redne brojeve `1: PUT(alpha,A1)`, `2: PUT(beta,B1)`; segment 5 ima `3: PUT(alpha,A2)`, `4: DELETE(beta)`; segment 9 ima `5: PUT(gamma,G)`, `6: PUT(alpha,A3)`. Izvršiti force nad svakim pripremljenim fajlom. Nijedna SSTable ne pokriva ove zapise.
- **Postupak:** pokrenuti važeći pripremljeni skup, sačekati spremnost, pročitati sve ključeve, pregledati status, poslati `PUT(delta,D)`, ubiti/restartovati i ponovo pročitati. U nezavisnom podslučaju pripremljenog volumena očuvati važeće uokvirivanje/kontrolne sume, ali kodirati dupliran ili opadajući redni broj mutacije preko granice segmenta, pa pokušati pokretanje.
- **Obavezni klijentski/logički oracle:** posle oporavka `alpha=A3`, `beta=NOT_FOUND` i `gamma=G`; posle nove mutacije i drugog restarta i `delta=D`.
- **Obavezni fizički/statusni oracle:** u važećem pripremljenom skupu ponovo se primenjuje tačno šest zapisa po redosledu rednih brojeva; `nextSequence` je `7` pre delta; ID novog aktivnog WAL-a veći je od `9`; replay ne stvara duple WAL kopije. Praznine u ID-jevima segmenata i redosled listanja direktorijuma ne utiču na redosled vrednosti. Pripremljeni skup sa nevažećim redosledom ostaje nespreman, prijavljuje stabilnu dijagnostiku redosleda sa tačnim problematičnim segmentom/offset-om i ne sortira niti primenjuje zapise u nagađanom redosledu.
- **Dozvoljeni ishodi:** oporavak važećeg skupa sme objaviti rekonstruisanu nepromenljivu generaciju pre ili ubrzo posle spremnosti i zatim ukloniti pokrivene pripremljene segmente. Skup sa nevažećim redosledom nema zdrav ishod.
- **Zabranjeni ishodi:** izbor A2/A1 po imenu/listi segmenata, oživljavanje beta, dodela rednog broja `<=6`, ponovna upotreba WAL ID-ja `9` ili logička ponovna primena istog fizičkog zapisa više puta.
- **Varijacije nastavnog osoblja:** neuzastopni ID-jevi segmenata, raspodela zapisa po segmentima, prepisivanja/tombstone zapisi na granicama, prazni segmenti i mesto/vrsta obavezne varijante nevažećeg redosleda.
- **Pitanja za odbranu:** Šta uspostavlja redosled ID-jeva segmenata, a šta redni broj mutacije? Zašto su to odvojeni prostori imena?

#### `CP1-WAL-008` — ponavljani padovi tokom oporavka

**Šta se ovde uči.** I sam oporavak može da se prekine padom. Idempotentnost znači da njegovo ponavljanje čuva isti logički rezultat, bez ponovljenog skraćivanja ispravnih podataka ili stvaranja novih mutacija ponovnom primenom. Fizičko čišćenje i dodela identifikatora ipak mogu da ostave različite, bezopasne identifikatore fajlova.

**Kako čitati dokaze.** Kopija oporavljena bez pada daje kontrolni rezultat iz istog prekinutog volumena. Poredi logički sadržaj i efekte popravke i ponovne primene; ne zahtevaj identičan spisak fajlova. Ponavljani prekid pre spremnosti nikada ne sme da izloži delimično rekonstruisan mehanizam.

**Na odbrani — primer obrazloženja.** „Skraćivanje popravlja precizan sufiks i čini popravku trajnom. Ponovna primena rekonstruiše memoriju iz postojećih zapisa bez njihovog ponovnog dodavanja. Ponavljanje tih koraka ne sme da skrati još jedan ispravan okvir ili umnoži istoriju.“ Pokaži ispravan kraj fajla i trag ponovne primene kroz pokretanja.

**Granica dokaza.** Idempotentan oporavak ne zahteva da direktorijumi budu identični bajt po bajt posle svakog pokušaja. Pravljenje novog praznog WAL-a i čišćenje mogu da promene raspored fajlova uz očuvanje svih obaveznih logičkih pravila i pravila merodavnosti.

- **Svrha/invarijante:** dokazati I6 pokazujući da učitavanje manifesta, popravka završetka i replay mogu pojedinačno da se ponavljaju bez gomilanja sporednih efekata.
- **Postavka:** potvrditi nekoliko osnovnih mutacija, pa napraviti jedan strogo prekinut završni okvir pomoću `wal.after-record-prefix` i `CRASH`. Pre bilo kog oporavka klonirati volumen posle pada: jedna kopija je kontrola bez pada, a druga kopija za višestruko prekidani test.
- **Postupak/otkaz:** normalno oporaviti kontrolnu kopiju i zabeležiti njen logički model. Na testnoj kopiji uzastopno pokretati proces sa bootstrap `CRASH` pravilima na: (1) `recovery.after-manifest-load`; (2) `recovery.after-wal-tail-truncate`; (3) `recovery.after-wal-replay.before-ready`; i (4) još jednom na replay hook-u. Konačno pokrenuti bez bootstrap pravila.
- **Obavezni klijentski/logički oracle:** konačan sadržaj testne kopije tačno odgovara kontroli bez pada; svaka potvrđena osnovna mutacija prisutna je prema svom konačnom modelu, a nepotpuna mutacija je odsutna.
- **Obavezni fizički/statusni oracle:** popravka završetka nikada ne uklanja više od tog jednog strogog prefiksa; posle popravke kasnija pokretanja vide isti važeći WAL kraj. Replay nikada ne dopisuje kopije oporavljenih zapisa. Čišćenje privremenih/orphan fajlova može se ponavljati, a konačno pokretanje stvara jedan upotrebljiv aktivni WAL i dostiže spremnost.
- **Dozvoljeni ishodi:** ID-jevi fajlova/segmenata smeju sadržati dodatne praznine zbog prekinutog stvaranja ili čišćenja; suvišni prazni fajlovi smeju opstati samo dok ih normalna klasifikacija oporavka ne ukloni.
- **Zabranjeni ishodi:** rast WAL-a pri svakom replay-u, ponovljeno odsecanje kompletnih zapisa, duplirana logička primena, gubitak potvrđenog stanja, spremnost tokom međukoraka oporavka ili zavisnost od jednog konkretnog redosleda padova.
- **Varijacije nastavnog osoblja:** redosled hook-ova, broj ponavljanja, broj WAL/SSTable ulaza, prisustvo/odsustvo prekinutog završetka i seed kontrole bez pada.
- **Pitanja za odbranu:** Koji koraci oporavka smeju menjati disk? Zašto je replay namerno odvojen od dopisivanja u nov aktivni WAL?

### 29.3 Flush i objavljivanje manifesta

| ID | Scenario | Obavezni oracle |
|---|---|---|
| `CP1-FLS-001` | Ručni flush, pa restart | Podaci se čitaju iz objavljene SSTable; manifest i high-water mark se slažu. |
| `CP1-FLS-002` | Pad pre force-a ili preimenovanja SSTable | WAL oporavlja sve potvrđene podatke; privremeni izlaz se uklanja. |
| `CP1-FLS-003` | Pad posle preimenovanja SSTable, pre manifesta | Stari manifest i WAL ostaju merodavni; orphan izlaz se uklanja. |
| `CP1-FLS-004` | Pad posle objavljivanja manifesta, pre brisanja WAL-a | Nijedan ključ nije izgubljen niti dupliran; pokriveni WAL zapisi se preskaču; zastareli WAL se čisti. |
| `CP1-FLS-005` | Ubrizgana greška pre atomskog preimenovanja manifesta | Stari manifest ostaje merodavan i svi potvrđeni podaci mogu da se oporave. |
| `CP1-FLS-006` | Pad/greška posle preimenovanja manifesta, pre sinhronizacije direktorijuma | Oporavak vidi ili stari ili novi kompletan manifest; oba daju isti logički sadržaj i nijedan ulaz nije prerano obrisan. |
| `CP1-FLS-007` | Rotacija blokirana sporim flush-om | Upisi vidljivo podležu backpressure-u i nastavljaju bez gubitka posle završetka flush-a. |

#### `CP1-FLS-001` — ručni flush, no-op flush i restart

**Šta se ovde uči.** Flush menja mesto na kojem su postojeće mutacije trajno predstavljene. Objavljivanje kroz manifest prenosi odgovornost sa starog WAL-a na SSTable; ne stvara novi logički upis. Za već pokriveni cilj nije potrebno novo objavljivanje.

**Kako čitati dokaze.** Zajedno pročitaj uhvaćeni cilj, gornju granicu pokrivenosti, reference manifesta i izmerena SSTable čitanja. Ispravne vrednosti same bi još mogle da dolaze iz memorije i ne bi dokazale prenos. Drugi flush bez novih mutacija proverava da održavanje ne izmišlja posao.

**Na odbrani — primer obrazloženja.** „SSTable postaje merodavna kada se završi ceo protokol objavljivanja manifesta. Uhvaćeni cilj određuje koje ranije mutacije poziv mora da pokrije; kasniji upisi mogu da se nastave odvojeno. Poziv bez posla ne zahteva ni novu tabelu ni novu generaciju manifesta.“ Pokaži ta polja odgovora.

**Granica dokaza.** Redovan put demonstrira završen prenos odgovornosti i stvarno odsustvo posla pri ponovnom pozivu. Sam ne dokazuje bezbednost pri padu u međukoracima objavljivanja; naredni flush scenariji izdvajaju te korake.

- **Svrha/invarijante:** dokazati normalan prenos odgovornosti sa WAL-a/nepromenljive MemTable na SSTable objavljenu manifestom prema I4/I5/I9.
- **Postavka:** čist čvor. Primeniti mešavinu za referentni model koja sadrži PUT, prepisivanje, praznu vrednost i DELETE; zabeležiti najveći redni broj mutacije `T`. Obezbediti da nema prethodne SSTable.
- **Postupak:** pozvati `POST /admin/v1/storage/flush`, sačekati uspeh, sačekati mirovanje održavanja i preuzeti status. Ponovo pozvati ručni flush bez nove mutacije. Resetovati brojače čitanja, pročitati/skenirati podatke, ubiti/restartovati isti volumen, ponovo resetovati brojače i ponoviti čitanja.
- **Obavezni klijentski/logički oracle:** pre i posle restarta tačno GET/SCAN stanje odgovara modelu. Prvi flush vraća `PUBLISHED`, `targetSequence = T`, nepraznu listu objavljenih tabela i `flushedThroughSequence >= T`. Drugi flush vraća `NO_OP`, praznu listu tabela i nepromenjenu generaciju manifesta.
- **Obavezni fizički/statusni oracle:** manifest referencira novu važeću SSTable; posle završetka nema nepromenljive MemTable; pokriveni WAL je obrisan ili izričito `COVERED_PENDING_DELETE` do vremenski ograničenog čišćenja. Čitanja posle resetovanja zahtevaju čitanja SSTable blokova podataka, što dokazuje da podatke ne daje MemTable koja nije prošla flush.
- **Dozvoljeni ishodi:** flush sme uključiti mutacije prihvaćene odmah posle preuzimanja cilja, pa high-water može premašiti `T`; čišćenje sme kratko kasniti za objavljivanjem.
- **Zabranjeni ishodi:** logička promena, uvećanje generacije pri no-op pozivu, SSTable koja postoji ali nije u vraćenom/objavljenom manifestu, high-water ispod cilja ili brisanje nepokrivenog WAL-a.
- **Varijacije nastavnog osoblja:** mešavina operacija, aktivno/nepromenljivo stanje pri pozivu, veličina cilja, konkurentni upis neposredno posle preuzimanja cilja i ponovljeni no-op pozivi.
- **Pitanja za odbranu:** U kom tačno koraku SSTable postaje merodavna? Zašto endpoint može stati na preuzetom cilju dok se novi upisi nastavljaju?

#### `CP1-FLS-002` — pad pre force-a ili konačnog preimenovanja SSTable

**Šta se ovde uči.** Privremeni SSTable je rezultat izgradnje čak i kada su svi njegovi bajtovi trajno upisani force operacijom. Baza još nije objavila novu merodavnu verziju. Čuvanje starog WAL-a do objavljivanja omogućava bezbedno odbacivanje prekinute izgradnje.

**Kako čitati dokaze.** Pregledaj klasifikaciju privremenog fajla i nepromenjen merodavni manifest, pa poveži oporavak sa WAL-om koji štiti podatke. Strukturno ispravan privremeni fajl mora da bude tretiran kao nemerodavan isto kao i nepotpun privremeni izlaz.

**Na odbrani — primer obrazloženja.** „Force čini bajtove privremenog fajla trajnim; ne čini fajl delom objavljenog skupa tabela. Stari WAL i dalje štiti potvrđene mutacije, pa oporavak može da ukloni napušteni izlaz i rekonstruiše stanje.“ Odredi segmente koji ga štite.

**Granica dokaza.** Ovde se proveravaju otkazi pre finalizacije na imenovanim hook-ovima. Ne zaključuj o pripadnosti manifestu na osnovu ispravnog kontrolnog zbira, potpunosti fajla ili činjenice da bi brisanje privremenog izlaza uklonilo naizgled korisne bajtove.

- **Svrha/invarijante:** dokazati da nepotpun/privremen izlaz nikada ne zamenjuje još merodavni WAL.
- **Postavka:** svaki podslučaj počinje potvrđenim podacima koji nisu prošli flush i beleži generaciju/skup tabela manifesta `M`.
- **Postupak/otkaz:** pokrenuti ručni flush i nezavisno izazvati pad na (a) `sstable.after-write.before-sync` i (b) `sstable.after-sync.before-rename`. Zahtev održavanja ne dobija uspeh. Restartovati svaki volumen i sačekati čišćenje/spremnost.
- **Obavezni klijentski/logički oracle:** svaka potvrđena mutacija oporavlja se tačno prema WAL semantici; logičko stanje jednako je modelu pre flush-a.
- **Obavezni fizički/statusni oracle:** merodavni manifest ostaje `M`; nijedna nepotpuna/privremena tabela nije referencirana. Oporavak uklanja privremeni izlaz i uvećava brojač čišćenja privremenih fajlova. Stari WAL ostaje do kasnijeg uspešnog flush-a.
- **Dozvoljeni ishodi:** pre oporavka privremeni fajl sme biti odsutan, delimično prisutan ili strukturno kompletan, zavisno od hook-a; uvek je nemerodavan.
- **Zabranjeni ishodi:** objavljivanje privremenog fajla, brisanje zaštitnog WAL-a, tretiranje privremenog fajla kao žive tabele zato što mu kontrolna suma slučajno prolazi, gubitak podataka ili neuspeh oporavka samo zato što je nereferencirani privremeni fajl nepotpun.
- **Varijacije nastavnog osoblja:** oba hook-a, veličina izlaza/broj blokova, aktiviranje pada, prethodne nepovezane SSTable i ponovni pokušaj posle oporavka.
- **Pitanja za odbranu:** Zašto privremeni fajl nad kojim je force izvršen još nije tabela baze? Koji objekat štiti upise u svakom podslučaju?

#### `CP1-FLS-003` — pad posle finalizacije SSTable, pre manifesta

**Šta se ovde uči.** Finalizacija i objavljivanje odgovaraju na različita pitanja: da li je fajl trajno dovršen i da li je merodavan izvor podataka baze? Finalizovani SSTable koji nije naveden u manifestu jeste fajl bez reference, odnosno orphan, koliko god njegovi zapisi izgledali korisno.

**Kako čitati dokaze.** Uporedi konačno ime i ispravan sadržaj fajla sa tačnim skupom referenci starog manifesta. Oporavak mora da rekonstruiše model kroz WAL i klasifikuje ovaj izlaz kao orphan, bez pomeranja granice pokrivenosti samo zato što fajl postoji.

**Na odbrani — primer obrazloženja.** „Konačno ime dokazuje završenu izgradnju fajla, a ne potvrđenu promenu manifesta. Ponovna upotreba njegovog identifikatora mogla bi da se sudari sa izlazom preostalim iz prekinutog pokušaja, pa dodela prelazi iznad pronađenih identifikatora pre čišćenja.“ Pokaži orphan fajl i narednu granicu dodele.

**Granica dokaza.** Test namerno odbacuje ispravan fajl uz očuvanje svih logičkih podataka kroz staro merodavno stanje. Ne dozvoljava odbacivanje referenciranog SSTable fajla ili WAL-a koji je još potreban za zaštitu neobjavljenih mutacija.

- **Svrha/invarijante:** dokazati da je potpuno važeće konačno `.sst` ime i dalje samo orphan do prelaza manifesta iz I4.
- **Postavka:** potvrđen model koji nije prošao flush i zabeležen stari manifest `M`; aktivirati `flush.after-sstable-finalize.before-manifest` sa `CRASH`.
- **Postupak/otkaz:** pozvati ručni flush i sačekati završetak procesa. Dok je zaustavljen, zabeležiti važeći konačni SSTable ID/fajl i potvrditi da ga `M` ne referencira. Restartovati i sačekati čišćenje/spremnost.
- **Obavezni klijentski/logički oracle:** sve potvrđene vrednosti/tombstone zapisi oporavljaju se iz starog WAL-a i jednaki su modelu pre flush-a.
- **Obavezni fizički/statusni oracle:** oporavak bira `M`, klasifikuje finalizovanu tabelu kao orphan, uklanja je i nikada ne pomera high-water samo zbog njenog postojanja. Zaštitni WAL ostaje do kasnijeg stvarnog objavljivanja.
- **Dozvoljeni ishodi:** ID tabele trajno se preskače posle orphan čišćenja; kasniji flush sme proizvesti podatke ekvivalentne po bajtovima pod novim ID-jem.
- **Zabranjeni ishodi:** uključivanje orphan fajla u živo stanje skeniranjem direktorijuma, brisanje WAL-a zato što orphan „deluje kompletno“, izlaganje duplih živih izvora kao zasebnih ključeva ili gubitak logičkih zapisa orphan fajla.
- **Varijacije nastavnog osoblja:** mešavina ključeva/vrednosti, prethodne tabele, konačni ID tabele i pad posle različitog broja aktiviranja.
- **Pitanja za odbranu:** Koja je razlika između finalizacije i objavljivanja? Zašto je preskakanje orphan ID-ja bezbednije od ponovne upotrebe?

#### `CP1-FLS-004` — pad posle objavljivanja manifesta, pre brisanja WAL-a

**Šta se ovde uči.** Posle trajnog objavljivanja manifesta, preostali pokriveni WAL predstavlja suvišnu zaštitu. Gornja granica pokrivenosti opisuje ugrađene logičke efekte, a ne zahtev da se svaka istorijska verzija zadrži kao SSTable zapis. Oporavak može da proverava stare zapise dnevnika bez ponovne primene kao novog posla.

**Kako čitati dokaze.** Ispravna čitanja ne otkrivaju nepotrebnu ponovnu primenu ako je ponovna primena iste verzije slučajno bezopasna. Pregledaj brojače ponovne primene, novi manifest, pokrivenost i čišćenje segmenata. Segment koji sadrži nepokriven zapis mora da ostane.

**Na odbrani — primer obrazloženja.** „Za ispravan zapis, `sequence <= flushedThroughSequence` znači da je njegov efekat već ugrađen u objavljeno stanje. Preskačem njegovu ponovnu primenu, ali zadržavam WAL zaštitu iznad te granice. Čišćenje prati merodavnost; ne određuje je.“ Pokaži dokaze o pokrivenim i nepokrivenim zapisima kada postoje.

**Granica dokaza.** Samo logičko uklanjanje duplikata nije dovoljan dokaz. Ovaj test proverava i propisana pravila ponovne primene i životnog ciklusa, pa ispravna konačna vrednost ne opravdava ponovnu primenu pokrivenih zapisa ili brisanje nepokrivenog segmenta.

- **Svrha/invarijante:** dokazati bezbednu stranu predaje odgovornosti: suvišan pokriven WAL sme ostati, ali replay mora poštovati high-water.
- **Postavka:** potvrđeni podaci koji nisu prošli flush, stara generacija manifesta `G` i `flush.after-manifest-publish.before-wal-delete` aktiviran sa `CRASH`.
- **Postupak/otkaz:** pozvati ručni flush; izazvati pad na hook-u; restartovati isti volumen; pročitati/skenirati sve obuhvaćene ključeve; sačekati čišćenje; ponovo restartovati.
- **Obavezni klijentski/logički oracle:** stanje tačno odgovara modelu posle oba restarta, sa uređenim jedinstvenim rezultatima skeniranja i bez oživljene vrednosti.
- **Obavezni fizički/statusni oracle:** nova generacija manifesta `G+1` (ili kasnija kompletna generacija ponovo izračunata nad najnovijim stanjem) referencira tabelu nastalu flush-om, a njen high-water mark pokriva svaki redni broj mutacije u MemTable generaciji koja je prošla flush. Oporavak ne primenjuje pokrivene zapise kao nov posao, uklanja suvišan pokriven WAL i zadržava svaki WAL sa rednim brojevima iznad high-water granice.
- **Dozvoljeni ishodi:** suvišan WAL sme postojati neposredno posle klasifikacije pri restartu i nestati tokom vremenski ograničenog čišćenja; sme biti skeniran radi validacije, ali pokriveni zapisi ne ulaze u oporavljenu MemTable/brojač replay-a.
- **Zabranjeni ishodi:** izbor starog manifesta posle objavljivanja novog manifesta uz potpuno završenu sinhronizaciju direktorijuma, dvostruka primena pokrivenih zapisa, duplirani ključevi skeniranja, brisanje nepokrivenog aktivnog segmenta ili gubitak ključa zato što su obe kopije uklonjene.
- **Varijacije nastavnog osoblja:** mešavina pokrivenih/nepokrivenih segmenata, praznine u rednim brojevima, tombstone zapisi, prethodne tabele i ponovljen pad pre završetka čišćenja.
- **Pitanja za odbranu:** Zašto je zaostali WAL ovde bezbedan? Koji tačan uslov govori oporavku koje važeće zapise ne treba ponovo primeniti?

#### `CP1-FLS-005` — I/O greška pre preimenovanja manifesta

**Šta se ovde uči.** Pre preimenovanja manifesta, stari konačni manifest i dalje određuje merodavno stanje. Greška tokom pripreme njegove zamene može da ostavi napušten izlaz, ali ne opravdava promenu pogleda tekućeg procesa ili brisanje stare zaštite.

**Kako čitati dokaze.** Razdvoji neuspešan pokušaj objavljivanja od kasnijeg uspešnog ponavljanja. Zabeleži prvu grešku i nepromenjen manifest pre ponavljanja, inače bi konačno uspešno stanje moglo da sakrije prerano objavljivanje ili nebezbedno čišćenje tokom neuspešnog pokušaja.

**Na odbrani — primer obrazloženja.** „Zamena nije prešla granicu preimenovanja, pa je stari manifest i dalje merodavan. Zadržavam njegove ulaze i WAL koji štiti podatke. Kada se greška ukloni, direktno ponavljanje ili dokumentovani restart mogu bezbedno da objave stanje.“ Objasni dozvoljenu politiku spremnosti vaše implementacije.

**Granica dokaza.** Samo to što ponovljeni pokušaj na kraju uspe nije dovoljno. I međustanje posle neuspeha mora da poštuje pravila starog merodavnog stanja; ova granica razlikuje se od otkaza posle preimenovanja.

- **Svrha/invarijante:** dokazati da neuspeh promene merodavnog stanja ostavlja kompletan stari manifest i WAL/nepromenljive ulaze upotrebljivim.
- **Postavka:** potvrđen model koji nije prošao flush i preuzet manifest `M`; aktivirati `manifest.after-temp-sync.before-rename` sa `IO_ERROR` za jedno aktiviranje.
- **Postupak/otkaz:** pozvati ručni flush. Posmatrati njegovu grešku, status i logička čitanja. Deaktivirati pravilo; ako mehanizam ostaje spreman, neposredno pokušati ponovo, inače prvo restartovati nad nepromenjenim volumenom. Sačekati uspešno objavljivanje ponovnog pokušaja, pa još jednom restartovati.
- **Obavezni klijentski/logički oracle:** prvi poziv vraća neuspeh sa `STORAGE_IO`; nijedna mutacija podataka nije prijavljena niti izgubljena. Ako su čitanja omogućena, odgovaraju modelu. Ponovni pokušaj vraća `PUBLISHED`, a stanje posle restarta i dalje tačno odgovara.
- **Obavezni fizički/statusni oracle:** posle ubrizgane greške konačni merodavni manifest je i dalje `M`; svi ulazi M i zaštitni WAL ostaju. Privremeni kandidat manifesta i finalizovani izlaz bezbedni su za čišćenje i nikada nisu živi. Uspešan ponovni pokušaj objavljuje kompletnu kasniju generaciju, pa dozvoljava čišćenje.
- **Dozvoljeni ishodi:** mehanizam sme ostati `READY` za čitanja/upise posle ove greške održavanja pre preimenovanja ili konzervativno zahtevati restart ako je to dokumentovano; stara merodavnost mora ostati netaknuta u oba slučaja.
- **Zabranjeni ishodi:** merodavnost delimičnog/novog manifesta, pomeranje pogleda u memoriji bez trajnog preimenovanja/sinhronizacije direktorijuma, brisanje ulaza/WAL-a, vraćanje uspeha flush-a ili zahtev za logičkom rekonstrukcijom iz nereferenciranog izlaza.
- **Varijacije nastavnog osoblja:** greška u wrapper-u upisa/force-a/preimenovanja privremenog manifesta, prethodni skup tabela, veličina operacije i ponovni pokušaj pre ili posle restarta.
- **Pitanja za odbranu:** Zašto ova greška može bezbedno očuvati stari manifest? Koja bi kasnija granica umesto toga učinila merodavno stanje neizvesnim?

#### `CP1-FLS-006` — otkaz posle preimenovanja manifesta, pre sinhronizacije direktorijuma

**Šta se ovde uči.** Atomska zamena i trajna zamena nisu ista stvar. Preimenovanje sprečava mešavinu manifesta, dok force nad direktorijumom uspostavlja zahtevanu trajnost promene imena. Između njih oporavak može da pronađe bilo koju od potpunih generacija, pa obe još moraju da imaju fajlove koji ih štite.

**Kako čitati dokaze.** Najpre klasifikuj zatečeni potpuni manifest, pa izvedi njegove reference, WAL pokrivenost i orphan fajlove. Oba dozvoljena fizička rasporeda moraju da daju isti logički model. I/O grešku na ovoj granici treba razlikovati i od dozvoljene politike za grešku pre preimenovanja.

**Na odbrani — primer obrazloženja.** „Ne znam koji potpuni manifest će fajl-sistem zadržati, ali znam da nijedna alternativa ne sme da izgubi podatke. Čuvanje starih ulaza do force-a nad direktorijumom omogućava oporavak po starom izboru, dok finalizovani izlaz podržava novi izbor.“ Pokaži zaštitu za obe mogućnosti.

**Granica dokaza.** Dozvoljena neizvesnost odnosi se na potpune generacije metapodataka, a ne na proizvoljne kombinacije ili proizvoljne vrednosti ključeva. Delimičan manifest ili nedostajući obavezan ulaz nikada nisu dodatna prihvatljiva alternativa.

- **Svrha/invarijante:** testirati jedinu granicu manifesta na kojoj oporavak posle pada sme legitimno videti bilo koju od dve kompletne generacije, dok logičko stanje mora ostati isto.
- **Postavka:** potvrđen model koji nije prošao flush, stari manifest `M_old`, finalizovana nova SSTable i svi stari ulazi još prisutni. Koristiti nezavisne podslučajeve za `CRASH` i `IO_ERROR` na `manifest.after-rename.before-directory-sync`.
- **Postupak/otkaz:** pozvati ručni flush, aktivirati granicu, zabeležiti nedostajući/neuspešan odgovor ili stanje otkaza i restartovati isti volumen. Utvrditi koji kompletan manifest je prisutan i validirati sve fajlove koje referencira.
- **Obavezni logički oracle:** bez obzira da li oporavak vidi `M_old` ili kompletan `M_new`, GET/SCAN rezultati tačno odgovaraju modelu pre otkaza. Drugi restart daje isto logičko stanje.
- **Obavezni fizički/statusni oracle:** nijedan ulaz nije obrisan pre neuspelog force-a direktorijuma. `M_old` znači da WAL/stari ulazi ostaju merodavni, a novi izlaz je orphan; `M_new` znači da su nova SSTable/high-water merodavni, a pokriveni ulazi služe samo za čišćenje. Oporavak nikada ne pravi mešavinu niti nagađa iz sadržaja direktorijuma.
- **Dozvoljeni ishodi:** tačno kompletan stari ili kompletan novi manifest. `IO_ERROR` vodi u `FAILED` do restarta kako je određeno; `CRASH` ne daje odgovor.
- **Zabranjeni ishodi:** neispravan/delimičan manifest, odsustvo i stare zaštite i nove tabele, prerano brisanje WAL-a, treći sintetizovani skup tabela, različit logički sadržaj između dozvoljenih generacija ili spremnost sa nevažećom referencom.
- **Varijacije nastavnog osoblja:** akcija, broj tabela, veličina manifesta, stara/nova generacija, ishod zadržavanja na sistemu fajlova i ponovljeni restart tokom čišćenja.
- **Pitanja za odbranu:** Zašto su dozvoljena dva fizička ishoda, ali samo jedan logički? Zašto brisanje ulaza mora nastupiti posle sinhronizacije direktorijuma?

#### `CP1-FLS-007` — vidljiv backpressure dok je flush pauziran

**Šta se ovde uči.** Backpressure je kontrolisano čekanje kada održavanje još ne može da oslobodi kapacitet. Aktivna generacija već može da sadrži potvrđene upise, ali nova rotacija mora da sačeka dok je jedino mesto za immutable generaciju zauzeto. Pravljenje sve više immutable tabela zaobišlo bi predviđeno ograničenje memorije.

**Kako čitati dokaze.** Posmatraj zajedno aktiviranu pauzu, broj generacija, status upisivača koji čeka i vreme završetka zahteva. Sam spor odgovor malo toga dokazuje. Oslobađanje flush-a mora da omogući objavljivanje, probudi upisivača i očuva svaku potvrđenu vrednost posle restarta.

**Na odbrani — primer obrazloženja.** „Upisivač koji čeka oslobađa zaštitnu bravu mehanizma koja je potrebna za objavljivanje flush-a. Inače bi čekao posao čiji završetak sam sprečava. Čitanja mogu da koriste postojeće zaštićene izvore dok nova rotacija čeka.“ Pokaži put čekanja i signalizacije i objasni ponovno preuzimanje brave.

**Granica dokaza.** Scenario dokazuje vidljivo ograničeno čekanje i napredovanje posle oslobađanja, a ne ciljnu propusnost. Rok zahteva mora da ostavi vreme da se namerno pauzirano održavanje nastavi.

- **Svrha/invarijante:** dokazati granicu jedne nepromenljive generacije bez odbacivanja upisa ili pravljenja neograničenog reda MemTable.
- **Postavka:** konfigurisati mali `MEMTABLE_MAX_BYTES = S`; izabrati vrednosti čija je standardizovana logička veličina zapisa najmanje `S`. Aktivirati `sstable.after-write.before-sync` sa jednim `PAUSE` aktiviranjem i rokom pauze dužim od testa.
- **Postupak/otkaz:** (1) PUT `old=A` tako da aktivna generacija dostigne prag; (2) PUT `current=B`, koji prvo rotira staru generaciju i dozvoljava njenom flush-u da dostigne PAUSE, pa puni novu aktivnu generaciju do praga; (3) sačekati i uspeh PUT-a i failpoint `TRIGGERED`; (4) pozvati `PUT(waiting=C)` sa dugim rokom zahteva; (5) periodično proveravati dok status ne pokaže prisutnu nepromenljivu generaciju, potrebnu rotaciju aktivne, `writeBackpressure=true` i najmanje jednog pisca koji čeka; (6) osloboditi flush i sačekati treći PUT; na kraju sačekati mirovanje održavanja i restartovati.
- **Obavezni klijentski/logički oracle:** prva dva PUT-a uspevaju; treći se ne završava pre oslobađanja, a zatim uspeva unutar svog roka. Posle restarta prisutne su sve tri tačne vrednosti.
- **Obavezni fizički/statusni oracle:** tokom pauze postoji tačno jedna aktivna i jedna nepromenljiva MemTable, nikada druga nepromenljiva. Posle oslobađanja prvi flush objavljuje, rotacija koja čeka nastavlja, backpressure prestaje i piscima se signalizira. Brojači pokazuju uspešno flush objavljivanje umesto odbačene generacije.
- **Dozvoljeni ishodi:** implementacija sme rotirati/staviti drugu generaciju u red odmah posle oslobađanja ili pustiti pisca koji čeka da izvrši rotaciju; konkretna nit koja radi posao nije važna.
- **Zabranjeni ishodi:** potvrđivanje trećeg upisa pre nego što ima bezbedan aktivni WAL/MemTable, dodeljivanje neograničenog broja dodatnih nepromenljivih tabela, deadlock, neprimetan gubitak, trajan backpressure posle objavljivanja ili timeout uprkos oslobađanju znatno pre roka zahteva.
- **Varijacije nastavnog osoblja:** prag, veličine zapisa, broj pisaca koji čekaju, faza pauze, vremenska rezerva i to da li se čitanja/skeniranja uspešno izvršavaju tokom backpressure-a.
- **Pitanja za odbranu:** Koju bravu pisac koji čeka mora osloboditi? Zašto čitanja smeju nastaviti iako nova rotacija nije moguća?

### 29.4 SSTable, indeks, Bloom filter i skeniranje

| ID | Scenario | Obavezni oracle |
|---|---|---|
| `CP1-SST-001` | Čitanje prvog, srednjeg, poslednjeg i odsutnih ključeva | Tačni rezultati sa validiranim kandidatima za blokove. |
| `CP1-SST-002` | Provera determinističkog skupa odsutnih ključeva | Nema lažno negativnih rezultata; udeo lažno pozitivnih najviše 5%; negativne probe ne čitaju blok. |
| `CP1-SST-003` | Pretraga u jednoj velikoj SSTable | Koristi se retki indeks; čitaju se najviše dva kandidata za blok po pretrazi tabele. |
| `CP1-SST-004` | Skeniranje koje počinje unutar velike tabele | Iterator se pozicionira blizu početka opsega i emituje tačan uređen opseg bez čitanja prethodne oblasti podataka. |
| `CP1-SST-005` | Spajanje aktivne i nepromenljive MemTable i više SSTable | Najveći redni broj pobeđuje po ključu; tombstone potiskuje starije vrednosti; izlaz je uređen i jedinstven. |
| `CP1-SST-006` | Oštećenje objavljenih metapodataka skladišta ili referencirane SSTable | Pokretanje izričito ne uspeva; ne sintetizuje zdravu umanjenu bazu. |

#### `CP1-SST-001` — čitanje prvog, srednjeg, poslednjeg i odsutnih ključeva

**Šta se ovde uči.** Tačkasto čitanje sužava pretragu po fazama: opseg tabele, Bloom filter, retki indeks, pa provereni kandidatski blokovi i tačno poređenje ključa. Svaka faza ima drugačiju ulogu. Pozitivan rezultat filtera samo dozvoljava nastavak pretrage; ne dokazuje da ključ postoji.

**Kako čitati dokaze.** Odvojeno uporedi priraštaje brojača za prisutne ključeve, odsutne ključeve unutar opsega i ključeve izvan opsega. Isti odgovor o odsustvu može da nastane različitim ispravnim putevima. Prvi i poslednji ključ proveravaju i granične proračune koje bi čitanje srednjeg ključa moglo da propusti.

**Na odbrani — primer obrazloženja.** „Odbacivanje po opsegu može potpuno da preskoči filter. Negativan Bloom rezultat izbegava čitanje blokova podataka, dok pozitivan i dalje zahteva indeks, proveru bloka i tačno poređenje ključa. Ako provera bloka ne uspe, prijavljujem oštećenje podataka umesto odsustva.“ Prati jedan upit kroz ove odluke.

**Granica dokaza.** Ovi upiti proveravaju osnovnu ispravnost i ograničen broj čitanja za pripremljenu postavku. Ne mere odnos lažno pozitivnih rezultata niti iscrpno proveravaju pozicioniranje u velikoj tabeli; to rade naredni scenariji.

- **Svrha/invarijante:** dokazati osnovni lanac SSTable pretrage — opseg, Bloom, retki indeks, ograničeno čitanje bloka, kontrolna suma, tačno poređenje ključa — i semantiku greške iz I7.
- **Postavka:** upisati najmanje 300 uređenih logičkih ključeva `k0000..k0299` sa različitim binarnim vrednostima, ručno izvršiti flush u jednu SSTable, sačekati čišćenje i restartovati tako da aktivna MemTable bude prazna. Zabeležiti granice tabele i indeks blokova inspector-om.
- **Postupak:** nezavisno resetovati brojače i izvršiti GET za `k0000`, `k0150`, `k0299`, odsutan ključ unutar opsega kao `k0150x` i ključ van opsega. Zabeležiti odgovor i razliku brojača za svaki.
- **Obavezni klijentski/logički oracle:** tri prisutna ključa vraćaju tačne bajtove; oba odsutna ključa vraćaju `404 NOT_FOUND`.
- **Obavezni fizički/brojački oracle:** svaka pretraga prisutnog ključa unutar opsega konsultuje Bloom/indeks i učitava najviše dva validirana kandidata za blok. Odsutan ključ unutar opsega daje ili Bloom negativan rezultat i nula čitanja blokova ili dozvoljeni lažno pozitivan rezultat i najviše dva čitanja. Ključ van opsega ne čita blok i ne mora konsultovati Bloom.
- **Dozvoljeni ishodi:** odsutan ključ unutar opsega sme biti Bloom-negativan ili lažno pozitivan; odsustvo se utvrđuje samo posle dozvoljenog puta.
- **Zabranjeni ishodi:** skeniranje/učitavanje celog fajla posle resetovanja brojača, više od dva kandidata za blok po tabeli, vraćanje `NOT_FOUND` pri grešci kontrolne sume/kratkog čitanja, neuspeh za granični ključ ili približni/bajtovi izmenjeni string konverzijom.
- **Varijacije nastavnog osoblja:** veličina tabele, pakovanje blokova, prvi/poslednji ključevi, položaj odsutnog ključa, vrednosti uključujući praznu i fizički ključ sa tombstone zapisom.
- **Pitanja za odbranu:** Zašto Bloom prethodi I/O čitanju indeksiranog bloka? Zašto tačno poređenje i dalje mora slediti pozitivan Bloom rezultat?

#### `CP1-SST-002` — lažno negativni i lažno pozitivni rezultati Bloom filtera

**Šta se ovde uči.** Bloom filter prihvata povremena nepotrebna čitanja u zamenu za jeftino odbacivanje sigurno odsutnih ključeva. Lažno negativni rezultati sakrili bi stvarne zapise. I tombstone ključevi moraju da uđu u filter jer skriveno brisanje može da omogući starijoj vrednosti da pobedi pri pretrazi drugih izvora.

**Kako čitati dokaze.** Poznatim skupom fizičkih ključeva proveri da nijedan sačuvan zapis nije odbačen. Zasebno generisanim odsutnim skupom unutar granica tabele izmeri lažno pozitivne rezultate. Odbacivanje izvan opsega ne sme da se računa kao učinak filtera, a stalno vraćanje pozitivnog rezultata mora da obori test.

**Na odbrani — primer obrazloženja.** „Lažno pozitivan rezultat košta čitanje kandidatskog bloka i završava se tačnom proverom odsustva ključa. Lažno negativan preskače stvarnu verziju, možda tombstone, pa može da promeni odgovor. Naši brojači povezuju pozitivne upite sa stvarnim čitanjima blokova.“ Pokaži odnos i negativan put bez čitanja.

**Granica dokaza.** Izmereni odnos važi za ovaj deterministički uzorak i zadatu granicu. Prolazak ne znači da lažno pozitivnih rezultata nikada nema, a logičko odsustvo pri GET upitu samo po sebi ne dokazuje da su tombstone ključevi uključeni u filter.

- **Svrha/invarijante:** dokazati da je Bloom pravi ograničeni probabilistički filter, nikada merodavni izvor koji može sakriti sačuvanu vrednost/tombstone.
- **Postavka:** napraviti jednu SSTable sa najmanje `N=2,000` fizički sačuvanih različitih ključeva, uključujući PUT zapise, prazne vrednosti i tombstone zapise. Generisati najmanje `M=10,000` determinističkih odsutnih ključeva strogo unutar min/max opsega tabele. Generisani očekivani skupovi nezavisni su od produkcionog Bloom koda.
- **Postupak:** na nivou komponente proveriti produkcioni Bloom reader za svaki fizički sačuvan ključ poznatog pripremljenog skupa. Zatim resetovati brojače i poslati pojedinačne GET zahteve za svih `M` odsutnih ključeva normalnim putem mehanizma.
- **Obavezni klijentski/logički oracle:** svaki GET odsutnog ključa vraća `NOT_FOUND`; direktna proba filtera vraća „možda prisutan“ za svaki sačuvan ključ, uključujući tombstone zapise.
- **Obavezni brojački/statistički oracle:** `bloomNegativeSkips + bloomPositiveProbes = M` za jednu konsultovanu tabelu. `bloomPositiveProbes / M <= 0.05`. Negativne probe ne izazivaju učitavanje bloka, što se pokazuje sa `sstableDataBlocksRead <= 2 * bloomPositiveProbes`; filter koji uvek odgovara pozitivno pada na odnosu.
- **Dozvoljeni ishodi:** bilo koji deterministički lažno pozitivan podskup unutar granice od 5%; pozitivna proba odsutnog ključa sme pročitati jedan ili dokumentovani granični maksimum od dva bloka.
- **Zabranjeni ishodi:** bilo koji lažno negativan rezultat, izostavljanje tombstone zapisa pri izgradnji, nasumičan procesni seed koji menja rezultate između izvršavanja, čitanje blokova posle negativnog rezultata, zamenski filter koji uvek odgovara pozitivno ili brojanje odbacivanja van opsega kao Bloom negativnog rezultata.
- **Varijacije nastavnog osoblja:** seed, `N`, `M`, raspodela ključeva, udeo tombstone zapisa, metapodaci verzije heša i broj tabela uz očuvanje zasebno merljive ciljne tabele.
- **Pitanja za odbranu:** Zašto lažno negativan rezultat može izgubiti podatke, dok lažno pozitivan samo košta I/O? Zašto ključevi sa tombstone zapisima moraju ući u filter?

#### `CP1-SST-003` — ograničena pretraga retkim indeksom u velikoj tabeli

**Šta se ovde uči.** Retki indeks čuva podatke za pronalaženje blokova umesto potpune memorijske kopije svakog zapisa. Njegova svrha je da pronađe mali kandidatski region čak i kada se traženi ključ nalazi blizu kraja velike tabele.

**Kako čitati dokaze.** Posle resetovanja brojača poveži izabrani prethodnički unos indeksa sa njegovim pomerajem u fajlu i stvarno traženim blokovima. Validacija pri pokretanju je zaseban interval. Pogodak u kešu operativnog sistema ne uklanja logički zahtev mehanizma za čitanje bloka.

**Na odbrani — primer obrazloženja.** „Binarna pretraga bira najveći indeksni ključ koji nije veći od traženog, prema našem dokumentovanom graničnom pravilu. Pozicioniram se na njegov pomeraj i proveravam kandidatski blok umesto da prolazim kroz sve prethodne podatke.“ Prođi izabrani ključ koristeći stvarne unose indeksa.

**Granica dokaza.** Ovo je dokaz ograničenog obima rada pri čitanju, a ne merenje štopericom. Brz keš celog fajla ili izmišljeni nulti brojač ne bi dokazali zahtevani put pristupa kroz retki indeks.

- **Svrha/invarijante:** dokazati da retki indeks — a ne puno skeniranje ili potpuna kopija podataka u memoriji — bira ograničen kandidat za blok.
- **Postavka:** izgraditi i objaviti flush-om jednu SSTable sa najmanje 10 000 ključeva i dovoljno bajtova vrednosti da nastane najmanje 100 blokova podataka. Restartovati, pregledati broj blokova/stavki indeksa i proveriti da nijedan ključ nije ostao u aktivnoj/nepromenljivoj memoriji.
- **Postupak:** za prisutne ključeve blizu početka, sredine i kraja koje izabere nastavno osoblje, resetovati brojače pre svakog GET-a i zabeležiti razlike blokova/bajtova podataka. Ponoviti jednu pretragu prisutnog ključa posle još jednog restarta.
- **Obavezni klijentski/logički oracle:** svaka pretraga vraća tačne očekivane bajtove.
- **Obavezni fizički/brojački oracle:** svaka pretraga izvršava jedno čitanje kandidata za blok ili najviše dva za dokumentovan raspored granica; pročitani bajtovi ograničeni su tim uokvirenim blokovima, a ne veličinom tabele. Čitanja validacije pri pokretanju nastupaju pre resetovanja i ne mogu se koristiti za lažiranje pretrage.
- **Dozvoljeni ishodi:** jedno ili dva čitanja blokova prema dokumentovanom pravilu granica indeksa; ponašanje OS page cache-a nije važno jer brojači logičkih čitanja fajla i dalje beleže tražene blokove.
- **Zabranjeni ishodi:** početak od nultog bloka, skeniranje mnogo blokova, učitavanje/keširanje cele oblasti podataka kao strukture za pretragu, pun indeks svih ključeva u memoriji ili vraćanje podataka bez validacije kandidata za blok tokom rada.
- **Varijacije nastavnog osoblja:** ciljni ključ/blok, veličine zapisa, cilj bloka, veličina tabele, restart i ključ tačno jednak prvom indeksnom ključu bloka.
- **Pitanja za odbranu:** Pokažite računanje prethodnika binarnom pretragom za izabrani ključ. Koja stavka indeksa i offset fajla su korišćeni u tragu?

#### `CP1-SST-004` — pozicioniranje opsega blizu kraja velike tabele

**Šta se ovde uči.** Efikasno opsežno čitanje kombinuje početno pozicioniranje preko indeksa sa sekvencijalnim obilaskom potrebne oblasti. Početak blizu kraja velike tabele olakšava razlikovanje implementacije koja uvek kreće od početka od ispravnog pozicioniranja.

**Kako čitati dokaze.** Izračunaj potreban raspon blokova pomoću inspektora pre izvršavanja čitanja. Uporedi to predviđanje sa izmerenim priraštajima brojača opsežnog čitanja i tačnim prisutnim rezultatima. Tombstone zapisi mogu da zahtevaju prolazak kroz dodatne poznate blokove, ali ne smeju da troše limit prisutnih rezultata.

**Na odbrani — primer obrazloženja.** „Prethodnički unos indeksa dovodi iterator blizu donje granice. Unutar tog bloka preskačem ključeve ispod početka, pa nastavljam redom do limita prisutnih rezultata ili isključive gornje granice. Brojači pokazuju da prethodna oblast nije obilažena.“ Odredi prvi i poslednji potreban blok.

**Granica dokaza.** Granica zavisi od pripremljenog rasporeda i poznatih tombstone zapisa. To nije univerzalan fiksni broj blokova za svaki opseg, niti dozvola da se opsežno čitanje zameni ponovljenim tačkastim upitima.

- **Svrha/invarijante:** dokazati da se SCAN pozicionira kroz retki indeks, pa prolazi samo neophodan uzastopni interval blokova.
- **Postavka:** napraviti jednu SSTable sa najmanje 20 000 uređenih ključeva fiksne širine i najmanje 200 blokova podataka. Inspector-om utvrditi kandidat za blok početnog ključa u poslednjih 10% tabele i blokove koji obuhvataju sledećih 20 živih ključeva.
- **Postupak:** resetovati brojače; poslati ograničeno skeniranje koje počinje unutar tog kandidata za blok, završava se ubrzo posle dvadesetog očekivanog ključa i ima `limit=20`. Uporediti sa nezavisnim uređenim modelom i razlikama brojača.
- **Obavezni klijentski/logički oracle:** tačno 20 uređenih stavki ključ/vrednost, ispravan poluotvoren kraj, bez duplikata i sa ispravnim brojem.
- **Obavezni fizički/brojački oracle:** `rangeScanBlocksRead` nije veći od pregledom utvrđenog raspona blokova potrebnih za te rezultate plus jedan dokumentovan granični blok, uključen je i u ukupan broj čitanja blokova podataka i znatno je manji od broja blokova cele tabele. Čitanja ne prolaze kroz veliku prethodnu oblast.
- **Dozvoljeni ishodi:** jedan dodatni granični blok i dodatni blokovi potrebni zbog poznatih tombstone zapisa kada ih osoblje doda; ta očekivanja računaju se iz pripremljenog skupa pre izvršavanja.
- **Zabranjeni ishodi:** iteriranje od početka fajla, materijalizacija/sortiranje cele tabele, uračunavanje tombstone zapisa u limit, prekoračenje krajnje granice ili upotreba pojedinačnog GET-a za svaki vraćeni ključ.
- **Varijacije nastavnog osoblja:** procenat blizine kraja, početak unutar/na granici bloka, limit, tombstone zapisi, veličine vrednosti i interval preko više blokova.
- **Pitanja za odbranu:** Koji prethodnik u indeksu locira prvi blok? Kako brojači dokazuju da prethodni blokovi nisu čitani?

#### `CP1-SST-005` — spajanje aktivne i nepromenljive MemTable i više SSTable

**Šta se ovde uči.** Ključ može istovremeno da ima verzije u više memorijskih i fajl izvora. Logičku svežinu određuje redni broj mutacije, a ne položaj izvora ili identifikator fajla. Održavanje pomera zapise između izvora bez promene pobedničke verzije.

**Kako čitati dokaze.** Odvojeno prati `alpha`, `beta`, `delta` i `epsilon`: njihove pobedničke verzije proveravaju različite izvore i ponašanje brisanja. Poredi isti logički model dok je flush pauziran, posle objavljivanja i posle compaction operacije. Ova opažanja otkrivaju i prazninu tokom zamene izvora.

**Na odbrani — primer obrazloženja.** „Prikupljam kandidatske verzije ključa i poredim redne brojeve pre tumačenja pobednika. Ako je pobednik tombstone, završavam odsustvom umesto da nastavim do starije vrednosti. Premeštanje pobednika iz immutable memorije u tabelu ne može da promeni to pravilo.“ Pokaži jedan ceo lanac verzija.

**Granica dokaza.** Zadata kombinacija izvora daje ciljanu pokrivenost, a ne dokaz da je uvek dovoljno prvo pogledati aktivni izvor. Implementaciji su i dalje potrebna opšta pravila razrešavanja verzija i zaštićenog pogleda.

- **Svrha/invarijante:** neposredno proveriti I3/I8 kroz svaki lokalni izvor čitanja i dokazati da položaj izvora/ID tabele nikada ne zamenjuje poređenje rednih brojeva.
- **Postavka:** objaviti SSTable 1 iz `alpha=A1, beta=B1, epsilon=E1`; objaviti SSTable 2 iz kasnijih `alpha=A2, gamma=G2, delta=D2`. Zatim primeniti `DELETE(beta)` i `PUT(delta,D3)`. Aktivirati `sstable.after-write.before-sync` sa jednim `PAUSE`, asinhrono pokrenuti ručni flush i čekati dok ta dva zapisa ne budu u nepromenljivoj generaciji i izgradnja izlaza ne bude pauzirana. U novoj aktivnoj generaciji primeniti kasnije `PUT(alpha,A4)`, `DELETE(gamma)` i `PUT(zeta,Z4)`.
- **Postupak:** dok je flush pauziran, izvršiti GET za svaki imenovani ključ i skenirati `[alpha,zzzz)`. Osloboditi flush, sačekati objavljivanje, ponoviti. Zatim pokrenuti ručni compaction objavljenih tabela i ponoviti još jednom.
- **Obavezni klijentski/logički oracle u sve tri tačke:** tačno živo stanje je `[(alpha,A4),(delta,D3),(epsilon,E1),(zeta,Z4)]`; beta i gamma su `NOT_FOUND`.
- **Obavezni fizički oracle:** tokom pauze status pokazuje aktivnu i nepromenljivu MemTable i najmanje dve objavljene SSTable. Pobednici koriste najveći redni broj mutacije: aktivna za alpha/gamma, nepromenljiva za beta/delta, starija SSTable za epsilon. Posle flush-a/compaction-a fizički izvori se menjaju, ali logički rezultati ne.
- **Dozvoljeni ishodi:** ID-jevi/redosled objavljenih tabela i ID compaction izlaza razlikuju se; osnovni dizajn sme serijalizovati održavanje posle oslobađanja.
- **Zabranjeni ishodi:** A2/A1 prema redosledu tabela, oživljeni beta/gamma, duplirani ključevi skeniranja, izgubljen epsilon, D2 umesto D3 ili rupa u čitanju tokom objavljivanja nepromenljive generacije.
- **Varijacije nastavnog osoblja:** izvor svakog pobednika, preklopljeni opsezi, tombstone/prazne vrednosti, broj tabela i limit/granice skeniranja.
- **Pitanja za odbranu:** Pratite jedan ključ kroz sve izvore i objasnite izbor pobednika. Zašto se tombstone mora razmotriti pre odluke da se pretraga nastavi?

#### `CP1-SST-006` — oštećenje objavljenih metapodataka skladišta ili referencirane SSTable

**Šta se ovde uči.** Spremnost obećava da je celo objavljeno stanje upotrebljivo. Oštećen indeks, filter, oblast podataka ili referenca manifesta krše to obećanje čak i ako klijent nikada ne zatraži oštećeni ključ. Odsustvo ključa i nemogućnost da se veruje skladištu predstavljaju različite ishode.

**Kako čitati dokaze.** Koristi nezavisne zdrave kopije tako da svaka izmena ima jedan poznat uzrok. Poveži izmenjeni region ili polje sa dijagnostikom pri pokretanju i neuspehom inspektora. Drugi ispravan fajl negde u direktorijumu ne dokazuje da predstavlja nedostajuće merodavne podatke.

**Na odbrani — primer obrazloženja.** „Pri pokretanju plaćamo cenu provere svih referenciranih bajtova pre posluživanja baze. Proverene granice regiona ograničavaju pozicioniranje i alokacije; kontrolni zbirovi i slaganje metapodataka proveravaju sadržaj i identitet. Odbijam spremnost umesto da prećutno poslužujem samo zdrav podskup.“ Pokaži neuspešnu proveru i neizmenjene dokaze.

**Granica dokaza.** Ovaj scenario proverava detekciju, a ne automatsku popravku. Odbijanje rada uz zahtevanu dijagnostiku je ispravno; uspešno pokretanje manje baze sakrilo bi upravo gubitak koji test treba da otkrije.

- **Svrha/invarijante:** dokazati potpunu validaciju pri pokretanju i I4/I7/I9: neispravni merodavni metapodaci, nedostajući referencirani objekat i oštećenje unutar referenciranog objekta jesu otkazi baze — nisu odsutan ključ, orphan za uklanjanje niti poziv da se manifest rekonstruiše iz imena fajlova.
- **Postavka:** napraviti SSTable sa više blokova, objaviti je, zabeležiti metapodatke manifesta, zaustaviti proces i klonirati važeći pripremljeni volumen za nezavisne izmene.
- **Postupak/otkaz:** obavezni nezavisni podslučajevi: (a) promeniti bajt referenciranog sadržaja/kontrolne sume bloka podataka; (b) promeniti bajtove retkog indeksa; (c) promeniti Bloom metapodatke/bitove/kontrolnu sumu; (d) promeniti bajtove footer-a; (e) skratiti SSTable unutar referencirane oblasti; (f) ukloniti SSTable referenciranu manifestom; (g) učiniti `MANIFEST.json` neispravnim uz očuvanje putanje; i (h) zadržati važeći JSON, ali promeniti jedan identitet referencirane tabele, granicu rednih brojeva, broj zapisa ili polje veličine fajla tako da se ne slaže sa stvarnom važećom SSTable. Zabeležiti tačan fajl/offset/stari/novi bajt, uklanjanje, dužinu skraćivanja ili izmenjeno polje, pa pokrenuti svaku kopiju.
- **Obavezni klijentski/lifecycle oracle:** svaki podslučaj ostaje nespreman i prijavljuje `FAILED`; ne izlaže se delimično GET/SCAN opsluživanje.
- **Obavezni fizički oracle:** pokretanje identifikuje tačno polje manifesta, nedostajuću tabelu ili referenciranu tabelu/oblast i njen strukturni otkaz/otkaz kontrolne sume. Odgovarajući inspector manifesta/SSTable vraća kod različit od nule. Oporavak niti briše referencirani fajl kao orphan, niti uključuje drugi `.sst` fajl u zamenski skup nabrajanjem, niti pravi prazan/best-effort manifest.
- **Dozvoljeni ishodi:** stabilna dijagnostička kategorija razlikuje se po uzroku (`MANIFEST_INVALID`, `REFERENCED_FILE_MISSING`, `MANIFEST_TABLE_MISMATCH`, `DATA_BLOCK`, `INDEX`, `BLOOM`, `FOOTER` ili `TRUNCATED_REGION`), ali svaki uzrok je fatalan. Ekvivalentna dokumentovana imena kategorija prihvataju se ako mašinski čitljiv izveštaj razlikuje uzroke.
- **Zabranjeni ishodi:** uspešno pokretanje zato što oštećeni ključ nije tražen, Bloom lažno negativan rezultat koji skriva oštećenje, tretiranje referenciranog fajla kao orphan, listanje direktorijuma radi obnove merodavnog stanja, vraćanje `NOT_FOUND`, neprimetna obnova indeksa/filtera iz podataka ili opsluživanje neoštećenog podskupa.
- **Varijacije nastavnog osoblja:** polje manifesta, nedostajuća tabela, oblast, offset, bit, dužina skraćivanja, položaj/broj tabela i oštećenje posle urednog restarta.
- **Pitanja za odbranu:** Zašto Checkpoint 1 plaća O(ukupno SSTable bajtova) pri pokretanju? Zašto važeća nereferencirana tabela ne može zameniti nedostajuću referenciranu? Koje granice metapodataka sprečavaju da oštećen offset izazove proizvoljnu dodelu memorije/pozicioniranje?

### 29.5 Compaction

| ID | Scenario | Obavezni oracle |
|---|---|---|
| `CP1-CMP-001` | Sažimanje preklopljenih verzija | Logički sadržaj je nepromenjen; po ključu ostaje jedan zapis sa najvećim rednim brojem. |
| `CP1-CMP-002` | Sažimanje vrednosti i tombstone zapisa | Obrisani ključevi ostaju obrisani, a tombstone zapisi ostaju u izlazu. |
| `CP1-CMP-003` | Pad posle finalizacije izlaza, pre objavljivanja manifesta | Stari ulazi ostaju merodavni; izlaz se čisti kao orphan. |
| `CP1-CMP-004` | Pad posle manifesta, pre brisanja ulaza | Novi izlaz je merodavan; stari ulazi bezbedno se čiste. |
| `CP1-CMP-005` | Konkurentno pokretanje flush-a i compaction-a oko izbora compaction ulaza; implementacija sme serijalizovati, odbiti-pa-ponoviti ili dozvoliti preklapanje izgradnje | Kada obe operacije na kraju uspeju, konačni manifest referencira važeću logičku uniju: svaka nepovezana novoobjavljena flush tabela je očuvana, izabrani compaction ulazi zamenjeni su tačno jednom i nijedna tabela nije izgubljena. |

#### `CP1-CMP-001` — sažimanje preklopljenih verzija

**Šta se ovde uči.** Compaction uklanja zastarele fizičke verzije uz očuvanje odgovora baze. Spaja zapise po ključu i zadržava zapis sa najvećim rednim brojem, pa objavljuje zamenski skup fajlova. Smanjenje broja fajlova korisno je samo ako ova transformacija čuva logičko stanje.

**Kako čitati dokaze.** Uporedi čitanja pre objavljivanja, posle objavljivanja i posle restarta, pa pregledaj izlazne zapise i promenu manifesta. Samo podudaranje opsežnog čitanja ne bi pokazalo da li su zadržane zastarele verzije ili pogrešno uklonjeni nepovezani ulazi.

**Na odbrani — primer obrazloženja.** „Spajanje grupiše sve verzije ključa i zadržava zapis sa njegovim najvećim rednim brojem. Compaction reorganizuje već objavljene podatke, pa samostalno ne pomera `flushedThroughSequence`. Stari fajlovi mogu da se uklone tek posle objavljivanja i obezbeđivanja bezbednog završetka postojećih čitanja.“ Prođi jedan ključ sa preklapanjem i izabrani skup fajlova.

**Granica dokaza.** Scenario proverava očuvanje značenja podataka i zahtevanu fizičku zamenu. Ne dokazuje odnos kompresije, dobitak u propusnosti niti dozvolu za odbacivanje tombstone zapisa.

- **Svrha/invarijante:** dokazati da major compaction menja samo predstavu, bira najveće redne brojeve i atomski zamenjuje tačno izabrani skup.
- **Postavka:** napraviti tri objavljene SSTable: T1 iz `alpha=A1, beta=B1, delta=D1`; T2 iz kasnijih `alpha=A2, gamma=G2`; T3 iz kasnijih `beta=B3, delta=D3, epsilon=E3`. Aktivnu/nepromenljivu MemTable držati praznim. Preuzeti tačan GET/SCAN model pre compaction-a i izabrane ID-jeve tabela.
- **Postupak:** resetovati brojače, pozvati ručni compaction, sačekati `PUBLISHED` i mirovanje održavanja, ponoviti sva čitanja/skeniranja, pregledati manifest/izlaz, ubiti/restartovati i ponoviti.
- **Obavezni klijentski/logički oracle:** pre, neposredno posle i posle restarta tačno stanje je `alpha=A2, beta=B3, delta=D3, epsilon=E3, gamma=G2` u uređenim skeniranjima.
- **Obavezni fizički/statusni oracle:** odgovor navodi sve izabrane ulazne ID-jeve i jedan nov izlazni ID; manifest atomski uklanja tačno te ulaze i dodaje izlaz; high-water je nepromenjen; brojači pokušaja/objavljivanja compaction-a uvećavaju se po jednom. Inspector izlaza pokazuje jedan zapis sa najvećim rednim brojem po ključu, uređen, sa važećim novim indeksom/filterom.
- **Dozvoljeni ishodi:** stari fizički ulazi smeju kratko ostati dok se reference čitalaca ne oslobode, pa postaju namenjeni samo čišćenju; ID/blokovi izlazne tabele razlikuju se.
- **Zabranjeni ishodi:** logička promena, očuvanje zastarelih verzija u izlazu, poređenje ID-jeva tabela umesto rednih brojeva, pomeranje high-water granice, objavljivanje i izlaza i izabranih ulaza kao živih ili brisanje ulaza pre objavljivanja/bezbednosti čitalaca.
- **Varijacije nastavnog osoblja:** broj/opsezi tabela, izvor pobednika, prazne vrednosti, veličine blokova, aktivni nepovezani upisi i ponovljeni compaction sa manje od dve tabele (`NO_OP`).
- **Pitanja za odbranu:** Zašto compaction ne pomera `flushedThroughSequence`? Pokažite kako k-struko spajanje grupiše jedan preklopljeni ključ.

#### `CP1-CMP-002` — zadržavanje tombstone zapisa tokom compaction-a

**Šta se ovde uči.** Oznaka brisanja ostaje značajna i kada obična čitanja ne vraćaju vrednost. Uklanjanje oznake je zasebna odluka o prikupljanju suvišnih zapisa, odnosno garbage collection, koja zahteva dokaz da starija vrednost ne može da postane vidljiva iz bilo kog relevantnog izvora. Ova kontrolna tačka namerno ne daje takvo pravilo uklanjanja.

**Kako čitati dokaze.** Pregledaj fizičke zapise izlaza i filter, a ne samo rezultate odsustva pri GET upitima. U ovoj zatvorenoj postavci odbacivanje oznake moglo bi da ostavi vidljiv rezultat nepromenjenim, a da ipak prekrši izričit ugovor o zadržavanju.

**Na odbrani — primer obrazloženja.** „Pobednički tombstone zapisi ostaju uređeni zapisi u izlazu, a njihovi ključevi ostaju uključeni u Bloom filter. Da bih jedan bezbedno odbacio, bio bi mi potreban zaseban dokaz o pokrivenosti i vidljivosti koji isključuje svaki izvor starije vrednosti. Ta optimizacija je ovde zabranjena.“ Pokaži zadržane oznake.

**Granica dokaza.** Prolazak dokazuje zadržavanje za pripremljenu postavku. Ne dokazuje opšti algoritam uklanjanja tombstone zapisa, a bilo bi netačno tvrditi da odbacivanje svake oznake nužno odmah vraća vrednost u ovom konkretnom zatvorenom skupu ulaza.

- **Svrha/invarijante:** dokazati I8 i zabranu uklanjanja tombstone zapisa u Checkpoint 1.
- **Postavka:** objaviti T1 sa `alpha=A1, beta=B1`; objaviti kasniju T2 sa `DELETE(alpha)`, `DELETE(ghost)` i `PUT(beta,B2)`. Potvrditi da su pre compaction-a alpha/ghost odsutni, a beta je B2.
- **Postupak:** sažeti dve tabele, pregledati izlazne zapise/filter, čitati i skenirati, restartovati, pa ponovo čitati/skenirati.
- **Obavezni klijentski/logički oracle:** `alpha` i `ghost` ostaju `NOT_FOUND`; `beta=B2`; skeniranja sadrže samo beta u relevantnom opsegu.
- **Obavezni fizički oracle:** compaction izlaz fizički zadržava tombstone zapise sa najvećim rednim brojem za alpha i ghost i uključuje oba ključa u Bloom filter; za beta zadržava B2. Broj zapisa uključuje sva tri zapisa.
- **Dozvoljeni ishodi:** vreme čišćenja T1/T2 i tačan izlazni raspored se razlikuju.
- **Zabranjeni ishodi:** izbacivanje bilo kog tombstone zapisa, oživljavanje A1, tretiranje brisanja ghost kao nepotrebnog, predstavljanje tombstone zapisa kao praznog PUT-a ili izostavljanje tombstone ključeva iz Bloom filtera.
- **Varijacije nastavnog osoblja:** redosled brisanja/vrednosti, brisanje nepostojećeg ključa, dodatni neizabrani/povezani izvori u budućem izmenjenom scenariju i broj restarta.
- **Pitanja za odbranu:** Koji dokaz pokrivenosti bi bio neophodan za uklanjanje tombstone zapisa? Zašto taj dokaz ovde namerno ne postoji?

#### `CP1-CMP-003` — pad posle finalizacije izlaza, pre manifesta

**Šta se ovde uči.** Compaction može da završi zamenski fajl bez potvrđivanja zamene. Do objavljivanja manifesta, izabrane stare tabele i dalje štite bazu. Trajno konačno ime izlaza samo po sebi ne nalaže zamenu tih ulaza.

**Kako čitati dokaze.** Zabeleži stari skup referenci i završen izlaz pre restarta. Oporavak mora da zadrži izabrane ulaze kao merodavne i očisti izlaz kao orphan. Ovo prati pouku flush testa pre objavljivanja, ali ovde podatke štite objavljeni SSTable fajlovi.

**Na odbrani — primer obrazloženja.** „Sinhronizovanje izlaza i njegovog direktorijuma čini kandidatski fajl trajnim. Samo objavljeni manifest može da prenese merodavnost na njega. Ako bih na ovom hook-u obrisao izabrane ulaze, mogao bih da uništim fajlove koje preživeli manifest zahteva.“ Odredi upravo te reference.

**Granica dokaza.** Napušteni izlaz može da sadrži ispravne podatke, ali oporavak ne sme iz njega da zaključi da je operacija završena. Kasnije ponavljanje je novi pokušaj objavljivanja i može da koristi drugi identifikator.

- **Svrha/invarijante:** dokazati da je compaction izlaz orphan dok stari izabrani ulazi ostaju jedini merodavni izvor.
- **Postavka:** najmanje dve preklopljene objavljene SSTable i preuzet stari manifest `M`; aktivirati `compaction.after-output-finalize.before-manifest` sa `CRASH`.
- **Postupak/otkaz:** pokrenuti ručni compaction, izazvati pad na hook-u, dok je proces zaustavljen zabeležiti konačan nereferencirani izlaz i još prisutne ulaze, restartovati, sačekati čišćenje i uporediti kompletan logički model.
- **Obavezni logički oracle:** stanje tačno odgovara modelu pre compaction-a.
- **Obavezni fizički/statusni oracle:** oporavak bira nepromenjen `M`, zadržava svaki izabrani ulaz, klasifikuje/uklanja finalizovani izlaz kao orphan i ne uvećava/ne tvrdi uspešno compaction objavljivanje za operaciju prekinutu padom.
- **Dozvoljeni ishodi:** rezervisani izlazni ID se preskače; ponovni pokušaj sme kasnije proizvesti drugi izlaz.
- **Zabranjeni ishodi:** učitavanje orphan fajla kao živog, brisanje bilo kog izabranog ulaza, pravljenje hibridnog manifesta, logičko dupliranje/gubitak ili neuspeh pokretanja zbog postojanja važećeg nereferenciranog izlaza.
- **Varijacije nastavnog osoblja:** broj/opsezi ulaza, veličina izlaza, aktiviranje pada, prethodna nepovezana tabela i ponovni pokušaj posle oporavka.
- **Pitanja za odbranu:** Koji fajlovi štite logičko stanje na hook-u? Zašto uspešna sinhronizacija direktorijuma izlaza nije dovoljna za merodavnost?

#### `CP1-CMP-004` — pad posle manifesta, pre brisanja ulaza

**Šta se ovde uči.** Posle objavljivanja, stari compaction ulazi su suvišni za nova čitanja. Bezbedno je da ostanu na disku jer manifest, a ne nabrajanje direktorijuma, bira aktivne izvore. Postojećim čitaocima starog pogleda i dalje treba zaštita životnog veka fajlova do završetka.

**Kako čitati dokaze.** Pregledaj novi skup referenci i klasifikuj stare ulaze kao fajlove namenjene samo čišćenju. Ponovljen oporavak mora da nastavi da koristi izlaz bez vraćanja starih verzija. Samo postojanje fajla ne govori da li je tabela aktivna ili tek čeka bezbedno čišćenje.

**Na odbrani — primer obrazloženja.** „Novi manifest je potvrdio zamenu. Novi čitaoci koriste njegov izlaz, dok stari čitalac zadržava zaštićene handle objekte svojih uhvaćenih fajlova do završetka. Brisanje sledi i objavljivanje i to pravilo životnog veka.“ Pokaži mehanizam oslobađanja u svom rešenju.

**Granica dokaza.** Nagli pad procesa prekida čitaoce tog procesa. Opažanje pri restartu proverava merodavnost i čišćenje; objašnjenje bezbednosti čitalaca pre pada dodatno zahteva prikaz implementiranih brava ili mehanizma životnog veka handle objekata.

- **Svrha/invarijante:** dokazati da novi manifest ima prednost, a stari kompletni ulazi postaju bezopasni orphan fajlovi posle atomske zamene.
- **Postavka:** najmanje dve preklopljene tabele i aktiviran `compaction.after-manifest-publish.before-input-delete` sa `CRASH`.
- **Postupak/otkaz:** pokrenuti ručni compaction, izazvati pad na hook-u, restartovati, uporediti model, sačekati čišćenje i ponovo restartovati.
- **Obavezni logički oracle:** tačno stanje pre compaction-a posle oba restarta, sa jednom vidljivom verzijom po ključu i zadržanim tombstone zapisima.
- **Obavezni fizički/statusni oracle:** novi manifest referencira izlaz i nijedan izabrani ulaz. Oporavak validira izlaz, tretira stare ulaze kao orphan fajlove samo za čišćenje, uklanja ih tek kada je bezbedno za čitaoce i nikada ih ponovo ne dodaje nabrajanjem direktorijuma. High-water je nepromenjen.
- **Dozvoljeni ishodi:** stari ulazni fajlovi smeju kratko postojati posle spremnosti ako je čišćenje zbog životnog veka čitalaca odloženo; nikada nisu u merodavnom skupu.
- **Zabranjeni ishodi:** izbor starih ulaza posle potpuno objavljenog manifesta, brojanje oba skupa kao živih, brisanje izlaza, oživljavanje starih verzija ili zahtev za ručnom popravkom.
- **Varijacije nastavnog osoblja:** ponovljeni pad tokom čišćenja, aktivni čitaoci pre otkaza, broj ulaza, tombstone zapisi i ID izlazne tabele.
- **Pitanja za odbranu:** Zašto je ostavljanje starih nepromenljivih ulaza bezbedno? Kako čitalac koji je preuzeo stari pogled završava bez korišćenja obrisanog fajla?

#### `CP1-CMP-005` — trka flush-a i izbora ulaza za compaction

**Šta se ovde uči.** Operacija koja napravi manifest iz starog snapshot-a može slučajno da izbriše nepovezanu tabelu objavljenu u međuvremenu. Bezbedno objavljivanje ili serijalizuje održavanje ili uključuje promene nastale u međuvremenu uz zamenu samo izabranih ulaza.

**Kako čitati dokaze.** Zabeleži identitete izabranih ulaza i poslati flush zahtev, pa dozvoli da se obe operacije završe prema dopuštenoj politici raspoređivanja. Uporedi konačni skup referenci i vrednost novog ključa. Zahtev da flush završi dok je compaction pauziran pogrešno bi odbacio dozvoljeno serijalizovano rešenje.

**Na odbrani — primer obrazloženja.** „Compaction sme da ukloni samo ulaze koje je izabrao i ponovo proverio. Novija generacija manifesta i dalje može da bude upotrebljiva ako su ti ulazi nepromenjeni, a nepovezani dodaci sačuvani. Učitavam aktuelni pogled pod zaštitom objavljivanja umesto da ga prepišem spiskom iz trenutka izbora.“ Isprati tabelu sa novim ključem.

**Granica dokaza.** Ovaj scenario proverava očuvanje pri konstruisanoj trci. Ne zahteva preklopljenu izgradnju fajlova niti daje prednost konkurentnosti nad ispravnom serijalizacijom ili dokumentovanom politikom prijave konflikta i ponavljanja.

- **Svrha/invarijante:** dokazati bezbednost rebase-a/serijalizacije: objavljivač sme zameniti samo svoje izabrane ulaze i mora očuvati nepovezanu tabelu koju je stvorio flush.
- **Postavka:** objaviti dve SSTable sa starim logičkim modelom; zatim ostaviti `PUT(newcomer,N)` u aktivnoj MemTable bez flush-a. Aktivirati `compaction.after-selection.before-output` sa `PAUSE` za jedno aktiviranje.
- **Postupak/otkaz:** pokrenuti ručni compaction i sačekati `TRIGGERED`, uz beleženje izabranih ID-jeva ulaza. Asinhrono pozvati ručni flush dok je compaction pauziran i zabeležiti da je poziv poslat. Još ne zahtevati njegov završetak. Osloboditi compaction. Ako dozvoljena politika vrati `409 MAINTENANCE_CONFLICT`, ponoviti odbijenu operaciju kada se aktivni poziv održavanja završi; inače sačekati njen tekući/uspešan odgovor. Sačekati da obe logičke operacije uspeju i održavanje miruje, pa pregledati konačni manifest, pročitati/skenirati sve stare ključeve i newcomer i restartovati.
- **Obavezni logički oracle:** konačno stanje i stanje posle restarta jednaki su uniji logičkog stanja pre compaction-a i `newcomer=N`.
- **Obavezni fizički/statusni oracle:** izabrani stari ulazi zamenjuju se tačno jednom. U serijalizovanoj osnovi prvo objavljuje compaction, pa flush dodaje svoju tabelu. Pri preklopljenoj izgradnji flush sme objaviti prvi, a compaction radi rebase uz očuvanje nove nepovezane tabele. Konačni manifest je kompletan i referencira svaki potreban izlaz, bez izgubljene tabele.
- **Dozvoljeni ishodi:** flush ostaje blokiran do oslobađanja compaction-a, objavljuje dok je on pauziran ili vraća dokumentovani konflikt i uspeva pri obaveznom ponovnom pokušaju. Redosled generacija manifesta i ID-jevi izlaza se razlikuju.
- **Zabranjeni ishodi:** compaction objavljuje zastareo manifest koji uklanja flush tabelu, flush ponovo uvodi izabrane ulaze, deadlock, dupliran/izgubljen newcomer, zamena tabele van izabranog skupa ili korišćenje jednakosti generacije manifesta kao jedinog pravila ponovne validacije.
- **Varijacije nastavnog osoblja:** broj izabranih tabela, preklapanje opsega ključeva flush-a, operacija koja prva počinje, dodatno nepovezano objavljivanje i serijalizovan ili preklopljen dizajn tima.
- **Pitanja za odbranu:** Identifikujte tačno koje ID-jeve compaction sme ukloniti. Zašto viša generacija manifesta i dalje dozvoljava bezbedan rebase umesto automatskog prekida?

### 29.6 Provera sa stanjem i randomizovana provera

| ID | Scenario | Obavezni oracle |
|---|---|---|
| `CP1-MDL-001` | Najmanje 10 000 nasumičnih operacija sa zadatim seed-om, uz periodični flush, compaction i restart | Svaki `GET`/`SCAN` i konačno stanje odgovaraju referentnom modelu u memoriji. |
| `CP1-MDL-002` | Raspored padova sa zadatim seed-om nad obaveznim failpoint-ima | Svaka potvrđena operacija preživljava; dvosmislene operacije poštuju dozvoljeni skup; baza se uvek oporavlja ili izričito otkriva ubrizgano oštećenje. |

#### `CP1-MDL-001` — test modela mašine stanja sa zadatim seed-om

**Šta se ovde uči.** Duge generisane istorije kombinuju ponašanja koja izolovani primeri možda ne povezuju. Referentni model je jednostavniji opis očekivanog logičkog stanja, nezavisan od detalja skladištenja. Deljenje produkcione logike spajanja sa njim moglo bi da proizvede istu grešku na obe strane poređenja.

**Kako čitati dokaze.** Objasni ažuriranje modela za jednu generisanu mutaciju i očekivani rezultat jednog čitanja. Proveravaj svako opažanje, a ne samo konačno stanje, i pokaži stvarnu pokrivenost održavanja. Odbijeni neispravni zahtevi moraju da ostave nepromenjene i logičko stanje i propisane fizičke snimke.

**Na odbrani — primer obrazloženja.** „Seed ponavlja raspored operacija, dok trag određuje prvo razilaženje. Uspešna mutacija ažurira nezavisan model; održavanje menja samo fizički prikaz. Ako se međučitanje razlikuje, kasnije prepisivanje ne može da izbriše taj neuspeh testa.“ Pri demonstraciji greške pronađi indeks neuspeha i odgovarajući trag.

**Granica dokaza.** Ponovljiva nasumična istorija daje dokaz za tu istoriju, a ne za sve seed vrednosti. Pretežno sekvencijalni scenario takođe ne zamenjuje kontrolisane testove konkurentnosti niti opravdava produkcioni kod kao sopstveni oracle.

- **Svrha/invarijante:** spojiti običnu API semantiku i prelaze održavanja kroz dugu istoriju, koristeći oracle koji ne može deliti greške mehanizma skladištenja.
- **Postavka:** prihvatiti obavezni seed; napraviti čist volumen, deterministički prostor od najmanje 512 važećih ključeva i nezavisan uređen logički model. Konfigurisati manji MemTable prag da izvršavanje stvori mnogo generacija/tabela.
- **Postupak:** izvršiti najmanje 10 000 sekvencijalnih klijentskih operacija izabranih prema dokumentovanoj raspodeli sa seed-om, preporučeno 45% PUT, 20% DELETE, 20% GET i 15% SCAN. Vrednosti uključuju prazne, binarne, ponovljene i različite dužine. Raspored održavanja sa seed-om, ali ograničen zahtevima pokrivenosti, dodatno izvršava najmanje 20 ručnih flush operacija, 5 compaction operacija koje ispunjavaju uslove, 10 naglih prekida/restarta i najmanje jedan opažen automatski compaction izazvan pragom od četiri tabele. Odmah porediti svako čitanje; primeniti mutaciju na model samo posle uspešnog odgovora. U zasebnoj determinističkoj fazi validacije slati neispravan Base64, nevažeće/prevelike ključeve, vrednost jedan bajt iznad maksimuma, nevažeće granice/limite skeniranja i nevažeći timeout/zaglavlje. Snimiti redni broj, dužinu WAL-a, MemTable stanje i manifest pre i posle svakog odbijenog zahteva.
- **Obavezni konačni oracle:** posle svakog restarta i na kraju izvršavanja, tačni GET rezultati za ceo generisani prostor ključeva i skeniranja po delovima/čitavom opsegu jednaki su modelu. Održavanje nikada ne menja model. Svi odgovori/omotači, redosled, limiti i razlike prazno/nepostojeće su tačni. Svaki zahtev faze validacije vraća svoju propisanu `400` grešku i ne menja ni logički model ni bilo koji redni broj mutacije.
- **Obavezni fizički/statusni oracle:** svaki restart dostiže validirano kompletno stanje manifesta; redni brojevi i ID-jevi fajlova nikada se ne sudaraju; nijedan privremeni/orphan fajl ne postaje merodavan; održavanje se vraća u mirovanje; automatski prag zakazuje i objavljuje stvaran compaction koji ispunjava uslove; odbijeni validacioni saobraćaj ne dopisuje WAL bajt i ne menja MemTable/manifest; završni offline inspector-i prijavljuju sve merodavne fajlove kao važeće.
- **Zahtev ponovljivosti:** isti seed/konfiguracija proizvode isti generisani raspored operacija i održavanja. Pri neuspehu prijaviti seed, indeks operacije počev od nule, poslednjih 100 operacija, digest modela, stvarni odgovor, generaciju manifesta i putanje artefakata. Ponovno izvršavanje mora pasti na istom logičkom koraku pre pokušaja smanjivanja slučaja.
- **Dozvoljeni ishodi:** fizički ID-jevi, vreme čišćenja i nepotvrđena operacija prekinuta zakazanim ubijanjem procesa smeju se razlikovati samo kada je trag izričito klasifikuje modelom dva kandidata. Preporučeni sekvencijalni raspored ubija proces samo van mutacije u toku, pa u ovom scenariju nema dvosmislenosti.
- **Zabranjeni ishodi:** korišćenje produkcionog merge/WAL/SST koda kao oracle-a, ignorisanje međurezultata čitanja koji se ne poklapaju zato što se konačno stanje poklapa, nedeterministički izvori slučajnosti, preskočena pokrivenost ručnog ili automatskog održavanja, menjanje skladišta pre odbijanja nevažećeg ulaza, prihvatanje delimičnih prefiksa skeniranja ili neprimetno ponavljanje kojim se sakriva neuspešan trag.
- **Varijacije nastavnog osoblja:** seed, broj operacija, raspodela, prostor ključeva, raspodela veličina vrednosti, pragovi, minimumi održavanja i mesta restarta.
- **Pitanja za odbranu:** Pokažite jednu generisanu operaciju i nezavisni prelaz modela. Kako bi deljenje produkcionog spajanja skeniranja učinilo test nesposobnim da pronađe grešku?

#### `CP1-MDL-002` — kampanja padova/failpoint-a sa zadatim seed-om

**Šta se ovde uči.** Kampanja padova istražuje dozvoljene prelaze stanja, a ne samo koliko puta proces može da se pokrene ponovo. Svaka dostignuta granica određuje mali skup dopuštenih potpunih modela i merodavnih fajlova. Očekivani skup mora da se izvede pre nego što se vidi odgovor oporavka.

**Kako čitati dokaze.** Za jedan ciklus poveži hook, njegovo stvarno aktiviranje, klijentski ishod, poslednji trajni korak, skup kandidata i opaženi oporavak. Odvoji pokrivenost padova od I/O grešaka, namerno oštećenih kopija i zaštita pri pokretanju; veliki ukupan broj ciklusa ne nadoknađuje neispitanu kategoriju.

**Na odbrani — primer obrazloženja.** „Pre force-a, potpun upis bez odgovora dozvoljava kandidata sa odsutnom ili potpuno primenjenom mutacijom. Posle uspešnog force-a ostaje samo primenjeni kandidat. Preimenovanje manifesta bez force-a nad direktorijumom dopušta različite potpune skupove fajlova, ali isti logički sadržaj.“ Izaberi odgovarajući red matrice i odredi trajni objekat koji ga štiti.

**Granica dokaza.** Podudaranje konačnog modela ne opravdava nedostajuću pokrivenost hook-ova, lažno simulirane I/O greške ili pogrešno posluživanje oštećenog stanja. Dodatne operacije koje su istovremeno u toku zahtevaju propisanu strožu proveru istorije; neograničeno grananje kandidata pretvorilo bi oracle u prihvatanje bilo kog rezultata.

- **Svrha/invarijante:** višestruko proveriti kompletnu mašinu stanja pada i zajedno dokazati trajnost potvrđenih operacija, ograničenu dvosmislenost, otkrivanje oštećenja, idempotentnost oporavka i pravila merodavnih fajlova.
- **Postavka:** obavezni seed, čist volumen, nezavisan skup modela kandidata i mapa pokrivenosti sa svakim obaveznim failpoint-om za Checkpoint 1. Bootstrap aktiviranje dostupno je za recovery hook-ove. Držati najviše jednu mutaciju ili operaciju održavanja u prvom planu u toku pri padu, osim ako kampanja implementira pravi proverivač linearizabilnosti.
- **Postupak/raspored otkaza:** izvršiti najmanje 50 ciklusa pada/restarta. Raspored sa seed-om ograničen je zahtevima pokrivenosti tako da svaki obavezni failpoint bude aktiviran sa `CRASH` najmanje jednom u stanju gde je njegova granica dostižna; `wal.after-record-prefix` menja važeće preseke, recovery hook-ovi koriste bootstrap pravila, a maintenance hook-ovi najpre grade odgovarajuće stanje. Između padova slati mutacije/čitanja prema seed-u i povremeni uspešan flush/compaction. Uključiti najmanje jedan ponovljen pad na svakom recovery hook-u. U dodatnim iteracijama koje se ne računaju u 50 ciklusa pada, aktivirati svako obavezno `IO_ERROR` mapiranje iz odeljka 26.1 najmanje jednom. Izvršiti iteracije oštećenja kloniranog volumena za kompletan WAL zapis/zaglavlje segmenta, neispravan manifest, nedostajuću SSTable referenciranu manifestom i oštećenje referencirane SSTable oblasti; obnoviti zdrav izvorni snapshot tek posle opaženog obaveznog rezultata `FAILED`. Na kraju izvršiti podslučajeve zaštite pokretanja: drugi proces mora neuspešno pokušati da preuzme već posedovan direktorijum bez ometanja prvog; neprazan volumen sa nedostajućim/neodgovarajućim `node.json` mora odbiti pokretanje; neprazan volumen kome nedostaje manifest ne sme se inicijalizovati kao prazan.

**Obavezna oracle matrica pokrivenosti za `CRASH`.** „Isti model“ ispod znači tačan model kandidata izveden iz opažanja klijenta pre pada; nikada ne znači „šta god je oporavak vratio“. Izveštaj kampanje beleži red korišćen u svakom ciklusu.

| Crash hook | Obavezni logički ishod posle konačnog pokretanja bez otkaza | Obavezni fizički/lifecycle ishod |
|---|---|---|
| `wal.before-append` | Isti prethodni model; ciljna mutacija je odsutna. | Ne postoji nijedan bajt njenog okvira; raniji WAL ostaje važeći. |
| `wal.after-record-prefix` | Isti prethodni model; nepotpuni cilj je odsutan. | Oporavak skraćuje tačno do početka ciljnog okvira i izvršava force popravke; raniji kompletni okviri su nepromenjeni. |
| `wal.after-append.before-sync` | Tačno jedan od dva kompletna kandidata: cilj odsutan ili potpuno primenjen. | Nema delimične vrednosti ili izmišljenog oštećenja; sledeći redni broj premašuje svaki zadržani kompletan okvir. |
| `wal.after-sync.before-memtable` | Cilj je potpuno primenjen uprkos odsustvu odgovora. | Sinhronizovani okvir ponovo se primenjuje bez dopisivanja kopije oporavka. |
| `memtable.after-apply.before-response` | Cilj je potpuno primenjen uprkos odsustvu odgovora. | Postojeći sinhronizovani okvir ostaje njegov trajni merodavni izvor; restart ne sme da ga poništi. |
| `rotation.after-new-wal-sync.before-switch` | Isti potvrđeni model. | Stari aktivni WAL i dalje štiti svoju MemTable; kompletan prazan novi segment bezbedno se klasifikuje i njegov ID se nikada ne koristi ponovo. |
| `rotation.after-switch.before-flush` | Isti potvrđeni model preko obe generacije. | Oporavak ponovo primenjuje svaki nepokriven zapis stare generacije, bezbedno klasifikuje novi segment i stvara nov aktivni par. |
| `scan.after-snapshot.before-merge` | Model baze pre pada je nepromenjen; prekinuto čitanje ne stvara mutaciju. | Oporavak obavlja normalnu validaciju i dostiže spremnost; nijedan fajl ne postaje merodavan samo zato što ga je skeniranje držalo. |
| `sstable.after-write.before-sync` | Isti model zaštićen starim WAL-om ili compaction ulazima. | Nepotpun/nesinhronizovan privremeni izlaz nikada se ne referencira i uklanja se. |
| `sstable.after-sync.before-rename` | Isti model zaštićen starim merodavnim stanjem. | Sinhronizovan privremeni izlaz ostaje nemerodavan i uklanja se. |
| `sstable.after-rename.before-directory-sync` | Isti model zaštićen starim merodavnim stanjem. | Konačno ime izlaza sme biti prisutno ili odsutno; ako je prisutno, predstavlja nereferencirani orphan. Nijedan manifest ne sme zavisiti od njega. |
| `manifest.after-temp-sync.before-rename` | Isti model pod starim manifestom. | Stari `MANIFEST.json` ostaje merodavan; kompletan privremeni kandidat i nereferencirani izlaz služe samo za čišćenje. |
| `manifest.after-rename.before-directory-sync` | Isti logički model pod kompletnim starim ili kompletnim novim manifestom. | Nijedan ulaz nije obrisan; oporavak prihvata tačno jednu kompletnu generaciju i klasifikuje fajlove prema tom izboru. |
| `flush.after-sstable-finalize.before-manifest` | Isti model oporavljen kroz merodavnost starog WAL-a. | Finalizovana SSTable je orphan; stari manifest/high-water ostaju nepromenjeni. |
| `flush.after-manifest-publish.before-wal-delete` | Isti model kroz novoobjavljenu tabelu. | Novi manifest/high-water su merodavni; pokriveni zaostali WAL preskače se i kasnije čisti. |
| `compaction.after-selection.before-output` | Isti model kroz sve izabrane stare ulaze. | Nijedna zamena nije objavljena; rezervisani ID sme biti preskočen, ali izabrani ulazi ostaju referencirani. |
| `compaction.after-output-finalize.before-manifest` | Isti model kroz izabrane stare ulaze. | Konačni izlaz je orphan; stari manifest ostaje merodavan. |
| `compaction.after-manifest-publish.before-input-delete` | Isti model kroz novi izlaz. | Novi manifest je merodavan; stari izabrani ulazi su nereferencirani fajlovi samo za čišćenje. |
| `recovery.after-manifest-load` | Isti konačni model kao pri oporavku bez pada. | Čvor nikada ne prijavljuje spremnost tokom prekinutog pokretanja; sledeće pokretanje sme ponoviti klasifikaciju prema istom manifestu. |
| `recovery.after-wal-tail-truncate` | Isti konačni model kao pri oporavku bez pada; nepotpuna mutacija ostaje odsutna. | Popravljeni kraj već je trajan; sledeće pokretanje ne odseca još jedan kompletan okvir. |
| `recovery.after-wal-replay.before-ready` | Isti konačni model kao pri oporavku bez pada. | Ponovo primenjeni zapisi nisu dopisani kao novi WAL okviri; drugo pokretanje sme ih ponovo primeniti i samo kompletan oporavak prijavljuje spremnost. |

**Obavezna oracle matrica pokrivenosti za `IO_ERROR`.** Ove iteracije koriste stvarni produkcioni put greške izabran mapiranjem; direktna promena zastavice režima u memoriji nije ekvivalentna.

| Ubrizgani hook | Obavezni neposredni rezultat | Obavezni rezultat posle restarta/ponovnog pokušaja |
|---|---|---|
| `wal.before-append` | Mutacija ne dobija uspeh, ne dopisuje ciljni bajt i put upisa postaje `FAILED`. | Prethodni model je tačan; cilj je odsutan. |
| `wal.after-record-prefix` | Mutacija ne dobija uspeh, strogi prefiks ostaje i put upisa postaje `FAILED`. | Izvršava se popravka tačnog prefiksa; prethodni model je tačan i cilj je odsutan. |
| `wal.after-append.before-sync` | Mutacija ne dobija uspeh ni vidljivost i put upisa postaje `FAILED`. | Prihvata se tačno odsutan ili potpuno prisutan cilj; ranije potvrđene operacije ostaju. |
| `sstable.after-write.before-sync` | Održavanje vraća neuspeh i ne objavljuje manifest. | Stari merodavni izvor rekonstruiše tačan model; privremeni izlaz uklanja se i kasniji ponovni pokušaj može uspeti. |
| `sstable.after-sync.before-rename` | Održavanje vraća neuspeh i ne objavljuje manifest. | Sinhronizovan privremeni izlaz je nemerodavan; stari model ostaje tačan i ponovni pokušaj sme koristiti nov ID bez sudara. |
| `sstable.after-rename.before-directory-sync` | Održavanje vraća neuspeh, ne objavljuje manifest i ne briše nijedan zaštitni ulaz. | Stari model ostaje tačan; vidljiv konačni izlaz je orphan. Prihvata se dokumentovana politika ostanka u spremnom stanju ili restarta. |
| `manifest.after-temp-sync.before-rename` | Održavanje vraća neuspeh; stari konačni manifest i svaki zaštitni ulaz ostaju merodavni. | Privremeni kandidat/izlaz služi samo čišćenju; dokumentovan direktan ponovni pokušaj ili restart-pa-ponovni-pokušaj dostiže isti model. |
| `manifest.after-rename.before-directory-sync` | Održavanje vraća neuspeh, prelazi u `FAILED` i ne briše nijedan ulaz. | Restart vidi tačno kompletan stari ili kompletan novi manifest; oba daju isti logički model pre ponovnog pokušaja/čišćenja. |

- **Pravilo ažuriranja modela:** uspešan odgovor primenjuje kompletnu mutaciju na svaki kandidat; dokazano odbijanje pre dopisivanja ostavlja svaki kandidat nepromenjenim; kompletno dopisivanje pre force-a bez odgovora grana se na kompletne kandidate odsutan/prisutan; hook koji dokazuje force ili kasniji korak zadržava samo primenjeni kandidat. Održavanje/oporavak ne menjaju nijedan logički kandidat. Tačna opažanja posle oporavka eliminišu nekonzistentne kandidate.
- **Obavezni klijentski/logički oracle:** posle svakog oporavka koji treba da bude zdrav, stvarno GET/SCAN stanje odgovara najmanje jednom kompletnom kandidatu, a svaka potvrđena operacija prisutna je u svim kandidatima. Nikada se ne prihvata delimična vrednost ili nemoguća mešavina. Posle vremenski ograničenog restarta bez otkaza, skup kandidata je usaglašen i čvor dostiže spremnost.
- **Obavezni fizički/lifecycle oracle:** svaki ishod pada odgovara tabeli stare/nove merodavnosti hook-a; referencirani objekti prolaze validaciju, nereferencirani izlazi nikada ne postaju živi, replay poštuje high-water i ponovljeni oporavak ne uvećava WAL kopijama. Svaki namerno oštećen/nedostajući merodavni WAL, manifest, identitet ili SSTable daje izričit `FAILED`, nikada zdrav umanjen model. Isključivo vlasništvo odbija samo drugi proces i ostavlja prvobitnog vlasnika spremnim sa nepromenjenim fajlovima.
- **Zahtev pokrivenosti/ponovljivosti:** prijaviti seed, ciklus, izabrani hook/akciju/aktiviranje, klasifikaciju zahteva i odgovora, dozvoljene digest-e kandidata, opažene ID-jeve manifesta/WAL-a/SSTable i konačnu tabelu pokrivenosti razdvojenu na `CRASH`, `IO_ERROR`, uzrok oštećenja/nedostajućeg merodavnog izvora i zaštitu pokretanja. Nedostajući/nedostignut obavezni hook, I/O mapiranje ili obavezni podslučaj zaštite pokretanja jeste pad testa, a ne preskakanje.
- **Dozvoljeni ishodi:** samo izričito izvedeni skup kandidata za mutaciju bez odgovora pre force-a i par kompletnog starog/novog manifesta na granici preimenovanja pre sinhronizacije direktorijuma. Fizičko čišćenje/praznine ID-jeva smeju se razlikovati bez logičke razlike.
- **Zabranjeni ishodi:** „sve je dozvoljeno posle pada“, gubitak potvrđene mutacije, prihvatanje delimične vrednosti, neobjašnjeno grananje kandidata, oporavak koji zahteva ručnu popravku za podržani prekinuti završetak, neprimetno odbacivanje oštećenja, pokrivenost failpoint-a čekanjem/ubijanjem u približnom trenutku ili seed koji ne može ponoviti trag.
- **Varijacije nastavnog osoblja:** seed, broj ciklusa, permutacija hook-ova/broj pogodaka, mešavina operacija, ponavljanje pada, mesto prefiksa/oštećenja, topologija tabela/segmenata i to da li kampanja počinje stanjem samo u WAL-u ili mešovitim objavljenim stanjem.
- **Pitanja za odbranu:** Za izabrani ciklus klasifikujte rezultat klijenta i izvedite skup kandidata pre pokretanja oporavka. Koji tačan trajni objekat je merodavan na izabranom hook-u?

Referentni model mora biti nezavisan od implementacionog koda za WAL, MemTable, SSTable i compaction. Ponovna upotreba produkcionog merge koda kao oracle-a ne zadovoljava ovaj zahtev.

## 30. Šta nastavno osoblje sme da menja

Tokom automatske provere ili odbrane osoblje sme da menja:

- ključeve, uključujući granične prefikse;
- prazne vrednosti i vrednosti maksimalne veličine;
- MemTable prag;
- broj operacija i random seed;
- redno pojavljivanje na kome se failpoint aktivira;
- broj ponovljenih padova;
- broj i obrazac preklapanja SSTable;
- tačno mesto preseka unutar nepotvrđenog WAL završetka stvorenog failpoint-om, dužinu skraćivanja referencirane SSTable ili bajt promenjen u kompletnoj WAL/SSTable strukturi;
- redosled konkurentnih operacija;
- opsege i limite skeniranja.

Ugovor scenarija i invarijante se ne menjaju. Testovi ne smeju zavisiti od jednog unapred snimljenog testnog skupa ili hardkodovanog identifikatora.

## 31. Obavezni artefakti za predaju

Svaki tim predaje:

- izvorni kod i definicije zavisnosti sa fiksiranim verzijama;
- standalone Docker sliku i Compose profil;
- `dbctl` komande za build, životni ciklus, testiranje i pregled;
- sve obavezne testove sa stabilnim ID-jevima scenarija;
- `DESIGN.md`;
- `FORMAT.md`;
- `AI_USAGE.md`;
- generisani izveštaj testova kontrolne tačke;
- tag repozitorijuma ili commit hash prijavljen za odbranu.

### 31.1 `DESIGN.md` mora da objasni

- granice modula;
- linearizaciju mutacije i redosled WAL force-a;
- vlasništvo nad bravama i redosled brava;
- MemTable rotaciju i backpressure;
- algoritme čitanja i spajanja skeniranja;
- objavljivanje pri flush-u i compaction-u;
- oporavak i politiku oštećenja;
- svako namerno odstupanje od preporuke u ovom dokumentu.

### 31.2 `FORMAT.md` mora da objasni

- tačne WAL bajtove, šemu zaštićene dužine okvira/zaglavlja i pokrivenost kontrolne sume;
- tačne SSTable oblasti, zapise, blokove, indeks, filter i footer;
- redosled bajtova celih brojeva i granice dužina;
- polja manifesta;
- ponašanje verzija formata;
- obeležen heksadecimalni ili dekodirani primer jednog WAL zapisa i jedne male SSTable.

### 31.3 `AI_USAGE.md` mora da objasni

- koji alati su korišćeni;
- koje komponente ili testovi su nastali uz AI pomoć;
- kako je generisani kod pregledan i validiran;
- poznate slabosti ili nerešena pitanja.

AI pomoć je dozvoljena. Ne zamenjuje zahtev da svaki član ume da prati, testira, menja i brani predati kod.

## 32. Standardni skup komandi

Najmanje sledeće komande moraju raditi iz čistog checkout-a repozitorijuma:

```bash
./dbctl build
./dbctl up standalone
./dbctl status
./dbctl test checkpoint-1 --list
./dbctl test checkpoint-1 --seed 12345
./dbctl test checkpoint-1 --case CP1-WAL-005 --seed 12345
./dbctl inspect manifest
./dbctl inspect wal
./dbctl inspect sstable 1
./dbctl down
```

`./dbctl test checkpoint-1 --list` mora ispisati tačno 33 stabilna ID-ja iz odeljka 29. `./dbctl test checkpoint-1 --seed N` mora izvršiti sva 33 i emitovati mašinski čitljiv izveštaj koji zahteva File 01, odeljak 25.3, uključujući ID scenarija, rezultat, seed, proteklo vreme i putanje relevantnih artefakata.

## 33. Rubrika ocenjivanja — 25 poena

### 33.1 Ispravnost implementacije — 12 poena

| Oblast | Poeni |
|---|---:|
| API semantika, redosled rednih brojeva i konkurentnost | 2 |
| WAL trajnost, uokvirivanje, stanje greške i oporavak | 3 |
| SSTable format, retki indeks, Bloom filter i skeniranja | 3 |
| MemTable rotacija, flush, objavljivanje manifesta i čišćenje | 2 |
| Major compaction i zamena bezbedna pri padu | 2 |

### 33.2 Provera koju pišu studenti — 6 poena

| Oblast | Poeni |
|---|---:|
| Obavezni standardni scenariji i ispravni oracle-i | 4 |
| Ponovljivost, nezavisan model, dijagnostika i kvalitet testova | 2 |

### 33.3 Odbrana i razumevanje — 7 poena

| Oblast | Poeni |
|---|---:|
| Praćenje podataka i stanja fajlova kroz izabran otkaz | 3 |
| Predviđanje i obrazlaganje ishoda izmenjenog failpoint scenarija | 2 |
| Pronalaženje, objašnjavanje i menjanje relevantnog implementacionog ili testnog koda | 2 |

Tim mora osvojiti najmanje **4 od 7 poena na odbrani** da bi kontrolna tačka bila prihvaćena. U suprotnom nastavni tim može zahtevati ponovnu odbranu čak i ako automatski testovi prolaze.

## 34. Format odbrane

Odbrana se izvodi nad predatim commit-om i čistim trajnim volumenima, osim ako scenario oporavka zahteva pripremljen volumen.

Tipična odbrana sadrži:

1. osoblje bira i menja jedan standardni scenario;
2. jedan student predviđa ishod klijenta, fajlove, manifest i rezultat oporavka pre izvršavanja;
3. drugi student pronalazi relevantan kod i identifikuje tačku linearizacije ili objavljivanja;
4. osoblje menja jedan failpoint, pojavljivanje pada, opseg ključeva ili mesto oštećenja;
5. tim objašnjava da li je ishod obavezan, zabranjen ili namerno dvosmislen;
6. test se izvršava i odstupanja se dijagnostikuju.

Osoblje sme da se obrati bilo kom članu tima. „Član koji je pisao taj deo nije tu“ nije odbrana koda za koji je odgovoran ceo tim.

Pitanja će biti usmerena na uzročno razmišljanje, na primer:

- Zašto WAL force mora prethoditi vidljivosti u MemTable?
- Zašto mutacija bez odgovora sme da se pojavi posle restarta?
- Zašto se nepotpun završni WAL okvir razlikuje od kompletnog okvira sa lošom kontrolnom sumom?
- Koji trajni objekat štiti upis u svakom koraku flush-a?
- Zašto nereferencirana važeća SSTable ne pripada bazi?
- Kako brisanje tombstone zapisa može oživeti podatke?
- Šta sprečava compaction da obriše tabelu koju je objavio konkurentni flush?
- Koje tačno opažanje dokazuje upotrebu retkog indeksa ili Bloom filtera?

## 35. Preporučeni redosled implementacije

Ovaj redosled je savetodavan, ali svaka faza treba da se završi testovima pre početka sledeće.

### Faza A — model i ponašanje u memoriji

- interni zapis i alokator rednih brojeva;
- aktivna MemTable;
- lokalna API semantika;
- deterministički referentni model;
- testovi konkurentnosti bez trajnog skladištenja.

### Faza B — WAL i oporavak

- eksplicitan WAL format i inspector;
- dopisivanje svih bajtova i force pre vidljivosti;
- uredan restart i replay;
- obrada prekinutog završetka;
- testovi oštećenja i I/O grešaka.

### Faza C — put čitanja/upisa SSTable

- format blokova i kontrolne sume;
- retki indeks;
- Bloom filter;
- pretraga pojedinačnog ključa i iterator;
- spajanje skeniranja više izvora.

### Faza D — flush i manifest

- MemTable/WAL rotacija;
- izgradnja privremenog fajla;
- atomsko objavljivanje i force direktorijuma;
- high-water pravilo replay-a;
- testovi pada na svakoj granici.

### Faza E — compaction i testiranje sa stanjem

- stabilan izbor ulaza i k-struko spajanje;
- atomska zamena i orphan čišćenje;
- testiranje modela sa zadatim seed-om;
- ponovljeno testiranje pada/oporavka;
- vežbanje odbrane uz inspector-e.

## 36. Izričito van ciljeva za Checkpoint 1

Ne implementirajte sledeće dok sve obavezno ponašanje nije završeno:

- mrežnu komunikaciju;
- particionisanje ili replikaciju;
- Raft ili metapodatke upravljačkog sloja;
- transakcije nad više ključeva;
- SQL ili parser upita;
- sekundarne indekse;
- TTL isticanje;
- uklanjanje tombstone zapisa;
- leveled ili size-tiered compaction politike;
- kompresiju ili enkripciju;
- page cache ili block cache;
- zero-copy I/O;
- merenje propusne moći;
- deljeni pristup više procesa jednom direktorijumu baze.

Opcioni rad ne nadoknađuje narušenu invarijantu trajnosti ili oporavka.

## 37. Fiksirane odluke i odluke koje definiše tim

### Fiksirano ugovorom projekta

- WAL pre vidljivosti u MemTable;
- jedan uspešan storage force pre potvrde mutacije;
- redosled verzija određuju redni brojevi, a ne vremenske oznake;
- aktivna i najviše jedna nepromenljiva MemTable;
- nepromenljive SSTable sa kontrolnim sumama;
- retki indeks i Bloom filter;
- kompletan manifest sa atomskom zamenom;
- FIFO flush high-water mark;
- jednostavan major compaction;
- tombstone zapisi zadržavaju se kroz Checkpoint 1;
- izričit otkaz pri oštećenju;
- deterministički failpoint-i i standardni testovi;
- lokalni mehanizam ponovo koriste kasniji storage čvorovi.

### Definiše tim, uz dokumentovanje

- tačan raspored binarnih bajtova unutar obaveznih logičkih okvira;
- precizna implementacija brava i mehanizam životnog veka čitalaca;
- biblioteka uređenih mapa u memoriji;
- implementacija kontrolne sume kompatibilna sa ugovorom;
- izvođenje Bloom heševa;
- tačno pakovanje blokova oko ciljne veličine;
- da li oporavak izvršava flush prevelike ponovo primenjene MemTable pre ili neposredno posle spremnosti;
- da li bezbedna čitanja ostaju dostupna posle fatalne I/O greške puta upisa.

### Odloženo za kasnije kontrolne tačke

- vlasništvo nad particijama;
- konzistentnost replika i ponašanje kvoruma;
- hinted handoff, repair i oporavak replika;
- Raft stanje upravljačkog sloja;
- distribuirani scatter/gather pri skeniranju;
- distribuirani otkazi i mrežne particije.

---

# Dodatak A — obaveze dokazivanja bezbednosti pri padu

Za svaki crash failpoint tim treba da ume da popuni ovu tabelu tokom razvoja:

| Pitanje | Obavezni oblik odgovora |
|---|---|
| Koje klijentske operacije su potvrđene? | Tačni ID-jevi operacija ili redni brojevi. |
| Koji bajtovi su možda stigli do trajnog skladišta? | WAL/SSTable/manifest fajl i granica. |
| Koji manifest je merodavan? | Generacija i skup referenciranih tabela ili dozvoljeni par stari/novi na granici preimenovanja. |
| Koji WAL zapisi se ponovo primenjuju? | Tačan uslov nad rednim brojem. |
| Koji fajlovi su privremeni ili orphan? | Imena i razlog zašto nisu merodavni. |
| Šta sme biti dvosmisleno? | Samo operacije bez uspešnog odgovora i pre dokazane granice trajnosti. |
| Koja invarijanta uspostavlja bezbednost? | Jedna ili više od I1–I9. |

## A.1 Skica dokaza za mutaciju

- Pre WAL force-a: klijent nema uspeh; mutacija sme biti odsutna posle oporavka.
- Posle WAL force-a: kompletan zapis može ponovo da se primeni čak i ako primena na MemTable ili odgovor nikada ne nastupe.
- Posle uspeha: force je već završen, pa oporavak mora reprodukovati mutaciju.

## A.2 Skica dokaza za flush

- Pre objavljivanja manifesta stari WAL ostaje merodavan.
- Nova SSTable je nepromenljiva i force je potpuno izvršen pre nego što sme biti referencirana.
- Zamena manifesta atomski menja objavljeni skup i high-water mark.
- Brisanje starog WAL-a nastupa tek kada je novi manifest trajan.

## A.3 Skica dokaza za compaction

- Pre objavljivanja manifesta sve ulazne tabele ostaju referencirane.
- Izlaz je kompletan i force je izvršen pre nego što sme biti referenciran.
- Jedna zamena manifesta istovremeno dodaje izlaz i uklanja ulaze.
- Ulazni fajlovi brišu se tek kada je zamena trajna i bezbedna za čitaoce.

---

# Dodatak B — preporučeni inženjerski izvori

Ovi izvori objašnjavaju relevantne osnovne operacije i strukture; ne nadjačavaju ugovor ovog projekta.

- Patrick O'Neil i saradnici, *The Log-Structured Merge-Tree (LSM-Tree)*: <https://www.cs.umb.edu/~poneil/lsmtree.pdf>
- Java 21 `FileChannel.force`: <https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/nio/channels/FileChannel.html#force(boolean)>
- Java 21 atomsko premeštanje fajlova: <https://docs.oracle.com/en/java/javase/21/docs/api/java.base/java/nio/file/Files.html#move(java.nio.file.Path,java.nio.file.Path,java.nio.file.CopyOption...)>
- Pregled RocksDB MemTable: <https://github.com/facebook/rocksdb/wiki/MemTable>
- Pregled RocksDB formata tabele zasnovanog na blokovima: <https://github.com/facebook/rocksdb/wiki/Rocksdb-BlockBasedTable-Format>

---

**Kraj specifikacije Checkpoint 1.**
