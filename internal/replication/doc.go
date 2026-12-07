// Paket replication izvršava protokol sloja podataka za jednu repliku
// particije: protokol mutacije na primarnoj replici (CP2 §19), PREPARE i
// COMMIT handler-e pomoćne replike (CP2 §17, §18), endpoint napretka, mesto
// za mutaciju particije i redosled brava (CP2 §20), barijeru čitanja
// appliedIndex == commitIndex (CP2 §23.2), pozadinsku konvergenciju treće
// replike (CP2 §22), unakrsnu proveru dnevnika i mehanizma pri pokretanju
// (CP2 §13 koraci 5-9) i radna stanja particije (CP2 §30.1).
//
// Fajlovi imaju vlasnike po oblasti, kao internal/engine u CP1:
// primary, state, barrier, convergence -> oblast D;
// backup, recover -> oblast C. Dodela članova čeka dogovor tima.
package replication
