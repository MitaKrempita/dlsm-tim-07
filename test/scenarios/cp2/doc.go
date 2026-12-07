// Paket cp2 sadrži 30 CP2 acceptance scenarija (CP2 §32): META-001..004,
// RTE-001..006, REP-001..010, SCN-001..006, OBS-001..002, MDL-001..002.
// Svaki scenario radi nad svežim izolovanim klasterom (CP2 §31.2), pokreće se
// zasebno sa ./dbctl test checkpoint-2 --case <ID> i beleži osam delova testa
// iz CP2 §31.1.
//
// Vlasnik: za svaki scenario oblast kojoj pripada (CLAUDE.md §4); izvršavač i
// zajednički harness za klaster: CP2 oblast B.
package cp2
