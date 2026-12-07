// Paket metaclient je pogled skladišnog čvora na potvrđene metapodatke
// (CP2 §10.2): jedno linearizabilno čitanje cele mape pre spremnosti, najviše
// jedno praćenje preusmeravanja na lidera, potpuna validacija, nepromenljiv
// snimak u memoriji i najviše jedno ograničeno osvežavanje unutar originalnog
// roka zahteva. Kad metapodaci nisu dostupni, nikad ne pravi zamensku mapu
// iz formule rasporeda.
//
// Vlasnik: CP2 oblast A; dodela članova čeka dogovor tima.
package metaclient
