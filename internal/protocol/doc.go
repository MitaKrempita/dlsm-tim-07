// Paket protocol sadrži CP2 ugovore poruka i identiteta koje dele sve
// komponente klastera: interni omotač poruke (PI §19), tipove poruka
// (CP2 §30), kodove distribuiranih grešaka (CP2 §26.2), identitet operacije
// (partitionId, epoch, partitionSequence) sa tekstualnim oblikom
// p<p>-e<e>-s<s> (CP2 §14.1) i kanonski digest mutacije (CP2 §14.2).
//
// Paket je list: uvozi samo standardnu biblioteku, pa od njega mogu da zavise
// mehanizam, replikacioni dnevnik, ruter i izvršavač testova. Referentni
// model (test/model/...) ga ne sme uvoziti (CP2 §31.3).
//
// Vlasnik: CP2 oblast C (identitet, digest) i oblast B (omotač, tipovi
// poruka, kodovi grešaka); dodela članova čeka dogovor tima.
package protocol
