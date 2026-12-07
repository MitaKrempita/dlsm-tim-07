// Paket node je domaćin jednog skladišnog čvora (storage-1..storage-5) u
// klasterskom režimu: korenski identitet (node.json, LOCK), raspored
// partitions/p-NN sa partition.json, engine/ i replication/ (CP2 §11), jedan
// CP1 mehanizam i jedan replikacioni dnevnik po dodeljenoj replici, postupak
// pokretanja iz CP2 §13, otkrivanje UNASSIGNED_PARTITION_DATA i spremnost
// čvora koja nikad ne sakriva particiju u otkazu ili oporavku (CP2 §30.1).
//
// Vlasnik: CP2 oblast A; dodela članova čeka dogovor tima.
package node
