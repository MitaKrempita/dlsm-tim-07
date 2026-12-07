// Paket dscan implementira distribuirani SCAN: podskeniranje particije na
// primarnoj replici sa barijerom čitanja i kanonskim digest-om rezultata
// (CP2 §24, §24.2) i scatter-gather koordinator ulaznog čvora (CP2 §25):
// tačno jedno logičko podskeniranje za svaku particiju 0..15 sa celim javnim
// limitom, potpuna provera svih 16 rezultata pre spajanja, k-struko spajanje
// po ključu, otkrivanje DUPLICATE_PARTITION_KEY, globalni limit i neuspeh
// cele operacije po pravilu „sve ili ništa“.
//
// Vlasnik: CP2 oblast E; dodela članova čeka dogovor tima.
package dscan
