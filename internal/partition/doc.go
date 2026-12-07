// Paket partition preslikava ispravan ključ u jednu od 16 logičkih particija
// (PI §16.2: prva 4 bajta SHA-256(ključ) kao big-endian uint32, mod 16),
// računa deterministički početni raspored (PI §16.3) koji služi samo za
// proveru bootstrap mape i računa replicaSetDigest (CP2 §11).
//
// Formula rasporeda nikad ne određuje nadležnost u radu: to radi potvrđena
// mapa metapodataka (CP2 §10, D2).
//
// Vlasnik: CP2 oblast A; dodela članova čeka dogovor tima.
package partition
