# tim-07
Big Data 2026/27 — projekat (tim-07)

## Pokretanje (`./dbctl`)

Na domaćinu su potrebni samo Git, POSIX `sh`, Docker Engine i Docker Compose v2.17 ili noviji; Go radi u kontejneru. Komande vraćaju 0 samo pri uspehu.

```sh
./dbctl build                       # gradi slike standalone i student-tests
./dbctl up standalone               # pokreće servis i čeka /health/ready (najviše 20 s)
./dbctl status                      # JSON iz docker compose ps (oblik: DESIGN.md)
./dbctl logs [-f] [standalone]      # logovi servisa
./dbctl inspect manifest | wal | sstable <fajl-ili-tableId>
./dbctl test checkpoint-1 --list | --seed N | --case ID --seed N
./dbctl down                        # zaustavlja kontejnere, volumen ostaje
./dbctl reset                       # down + briše volumene projekta i nepraćene fajlove u reports/
./dbctl check                       # gofmt, go vet, go test -race u Go slici iz Dockerfile-a
./dbctl smoke [--seed N] [--no-build]  # dimni test: up, PUT, kill, up, GET u sopstvenom Compose projektu
```

`smoke` pravi nov Compose projekat `dlsm-smoke-<id>` sa sopstvenim praznim volumenom i slobodnim portovima, upisuje ključ sa netekstualnom vrednošću, ruši kontejner sa `docker compose kill` (proverava da ostaje dole), ponovo ga pokreće i proverava da `GET` vraća iste bajtove; na kraju uvek briše samo resurse tog projekta. Projekat `dlsm` i njegov volumen se ne diraju.

`up` gradi sliku samo kad ne postoji; posle izmene koda prvo `./dbctl build`. `inspect` nad zaustavljenim servisom čita volumen montiran samo za čitanje; dok servis radi, kratko ga pauzira (`docker compose pause`), kopira volumen, odmah ga odpauzira i čita kopiju. Volumen se nikad ne menja i servis se ne restartuje. Detalji i izlazni kodovi su u `DESIGN.md` („`dbctl`, Docker i Compose“).
