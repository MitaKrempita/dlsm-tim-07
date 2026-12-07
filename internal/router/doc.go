// Paket router implementira algoritam ulaznog čvora za javne operacije nad
// jednim ključem (CP2 §15.1): validacija, heš, jedan nepromenljiv pogled
// metapodataka, poziv lokalnog primarnog handler-a ili tačno jedno
// prosleđivanje sa routeHop=1, najviše jedno ograničeno osvežavanje mape na
// NOT_PRIMARY, STALE_EPOCH ili METADATA_REVISION_MISMATCH i pretvaranje
// rezultata u javni omotač (PI §18). Takođe proverava primljene omotače
// (heš, uloga, epoha, revizija, cilj, routeHop) pre bilo kakvog rada (D10).
//
// Vlasnik: Fića (CP2 oblast B).
package router
