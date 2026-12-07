// Paket transport je adapter koji se može testirati, kroz koji prolazi svaki
// odlazni interni zahtev (PI §22, CP2 §30): ID-jevi poruka, rokovi i
// deterministička mrežna pravila (DROP_REQUEST, DROP_RESPONSE, DELAY_REQUEST,
// DELAY_RESPONSE, DUPLICATE_REQUEST, REJECT) koja se poklapaju po izvoru,
// cilju, particiji, epohi, ID-ju operacije, tipu poruke, ID-ju zahteva, broju
// pogodaka i smeru.
//
// Pravila deluju na stvarne poruke; nikad ne postavljaju očekivano stanje
// baze.
//
// Vlasnik: CP2 oblast B; dodela članova čeka dogovor tima.
package transport
