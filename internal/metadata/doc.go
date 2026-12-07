// Paket metadata definiše potvrđenu mapu klastera (CP2 §8, §10.1): njene
// tipove, komandu BOOTSTRAP_CLUSTER (CP2 §9.1), potpunu validaciju mape
// (ID-jevi, brojevi, različitost, pripadnost primarne replike, pokrivenost,
// epohe, formula rasporeda; CP2 §9.2) i digest konfiguracije.
//
// Ne uvozi Raft biblioteku, pa skladišni čvorovi koriste ove tipove bez
// linkovanja upravljačkog sloja.
//
// Vlasnik: CP2 oblast A; dodela članova čeka dogovor tima.
package metadata
