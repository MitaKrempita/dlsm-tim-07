// Paket cluster je nezavisni distribuirani referentni model za CP2 scenarije
// (CP2 §31.3): 16 uređenih mapa po sopstvenom SHA-256 računanju particije u
// modelu i mali protokolski model po particiji (epoch,
// nextPartitionSequence, pripremljene operacije, commitIndex,
// appliedIndexByReplica).
//
// Ne sme uvoziti produkcioni kod usmeravanja, digest-a, replikacije, LSM
// spajanja ni spajanja skeniranja (internal/...); dozvoljena je samo
// zajednička Base64 pomoćna funkcija, kao u CP1 (CLAUDE.md §0 pravilo 9).
//
// Vlasnik: CP2 oblast D; dodela članova čeka dogovor tima.
package cluster
