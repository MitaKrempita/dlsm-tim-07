// Paket replog implementira replikacioni dnevnik replike u koji se samo
// dopisuje (replication/replication.log; CP2 §16): zaglavlje fajla, uokvirene
// PREPARE, COMMIT i APPLIED zapise zaštićene kontrolnim zbirom, pisca koji
// radi force pre objave stanja, skener koji odseca samo strogo nepotpun
// završni okvir, oporavljenu tabelu operacija sa uzastopnim
// prepared/committed/applied indeksima i klasifikacije offline inspektora
// VALID, TORN_TAIL, CORRUPT i UNRESOLVED_PREPARE (CP2 §28.2).
//
// Ovo nije CP1 WAL korisničkih podataka niti Raft dnevnik. Svi trajni upisi
// idu kroz internal/fsio.
//
// Vlasnik: CP2 oblast C; dodela članova čeka dogovor tima.
package replog
