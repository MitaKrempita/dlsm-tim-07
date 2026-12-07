// Paket metaserver pokreće čvor metapodataka (meta-1..meta-3): HashiCorp
// Raft v1.7.3 grupu na portu 8083, determinističku mašinu stanja koja
// primenjuje BOOTSTRAP_CLUSTER i HTTP servis na portu 8081
// (POST /internal/v1/metadata/bootstrap,
// GET /internal/v1/metadata/map?consistency=linearizable; CP2 §9, §10.1).
//
// Raft replicira samo metapodatke, nikad korisničke vrednosti (D12, PI §8.2).
//
// Vlasnik: CP2 oblast A; dodela članova čeka dogovor tima.
package metaserver
