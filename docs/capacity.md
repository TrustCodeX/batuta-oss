# Batuta P14/P15 · Capacidade medida / Measured capacity

[Dados das quatro rodadas / Four trial results](capacity-p15.json) · [Reprodução / Reproduction](../tests/transports/README.md#independent-starts-and-endurance) · [Configuração / Configuration](postgres-revision.md#independent-start-batches--inícios-em-lote)

## Português

As medições usam candidatos anteriores aos PRs #41 (dependências) e #42 (ambientes). O CI valida a build final separadamente.

**250 execuções por segundo durante 30 minutos**, com um milhão de execuções anteriores no PostgreSQL. O gerador enviou todos os 450 mil pedidos. O motor concluiu 449.992 na janela e os oito restantes durante a drenagem. Houve 450 mil IDs distintos e 450 mil chamadas ao worker. O teste não registrou duplicações, expirações ou retentativas de início nessa rodada.

| Cenário | Previstas | Enviadas | Na janela¹ | Concluídas² | Expiradas | Conclusões/s | p95 (ms) | Pico (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 250/s · falha | 450.000 | 450.000 | 449.992 | 450.000 | 0 | 250,0 | 35,4 | 75,7 |
| 500/s · isolado | 450.000 | 215.153 | 210.697 | 215.153 | 0 | 234,1 | 28.318,8 | 187,9 |
| 500/s · falha | 450.000 | 411.471 | 406.828 | 411.471 | 0 | 452,0 | 15.388,5 | 146,5 |
| 500/s · concorrente | 450.000 | 287.724 | 282.855 | 287.353 | 371 | 314,3 | 39.508,0 | 167,9 |

¹ Conclusões até o fim da janela de envio. A taxa divide esse valor pela duração da janela. ² Total após a drenagem. O p95 mede da criação no motor até a conclusão das execuções bem-sucedidas. Não inclui o tempo de espera do cliente antes da criação. O pico é a maior amostra de um único motor a intervalos de cerca de 30 segundos. Picos mais curtos podem passar despercebidos.

### O que muda sob falha e sobrecarga

- Aos 15 minutos da rodada de 250/s, o laboratório interrompeu o líder do stream. A eleição levou 7,38 s. Os 353 workers desconectados se reconectaram antes de o nó voltar. O conjunto voltou a ficar sincronizado 430 ms após o início da recuperação da réplica.
- A 500/s com falha, a fila já crescia antes da interrupção. O gerador deixou de enviar 38.529 pedidos. Os 411.471 enviados terminaram com sucesso, com p95 de 15,39 s. O teste de 500/s com falha da v0.39.0 tinha registrado 306,3 conclusões/s. O candidato P14/P15 registrou 452,0/s na mesma classe de teste. Há uma amostra por cenário e variação de I/O entre rodadas.
- Na rodada concorrente de 500/s, outras compilações e testes compartilhavam a máquina. O gerador deixou de enviar 162.276 pedidos e 371 execuções expiraram. A repetição isolada usou o diretório de dados do PostgreSQL no volume compartilhado com o Mac. Uma tentativa interrompida por falta de espaço na VM foi descartada. Não atribua a diferença a uma única causa.
- Na rodada de 250/s, **224.461 commits de início** atenderam 450 mil pedidos, 50,1% abaixo de um commit por início. Essa redução se refere apenas a essa etapa.
- Para dimensionar uma instalação, repita com as etapas, dependências externas e tamanhos de entrada reais. Observe a espera na fila, as sincronizações de WAL, as expirações e o p95. **500/s com falha não foi uma taxa sustentada** neste ambiente.

### Ambiente e método

Docker Linux ARM64 no mesmo Mac, 10 CPUs virtuais e cerca de 11,7 GiB de RAM disponíveis ao Docker. Dois motores limitados a 1 CPU e 768 MiB cada, GOMEMLIMIT de 340 MiB. PostgreSQL 17 com limite de 4 GiB e durabilidade padrão. Três nós JetStream 2.11 com 512 MiB cada, no mesmo host. Um contêiner separado para o gerador e o SDK Go com limite de 4 CPUs e 3 GiB. Os 1.000 workers compartilham um processo Go. Cada workflow usa uma etapa WORKER que espera 5 ms e retorna um resultado pequeno.

Uma base nova por rodada, com um milhão de execuções encerradas, 4.143 registros históricos de workers e 3.323 registros de agendamento. O cliente usa chaves de idempotência e agenda pedidos independentemente das respostas. Ao atingir o limite de 4.096 pendências, o gerador contabiliza os envios pulados. As rodadas de 500/s duraram 15 minutos. As falhas ocorreram na metade das respectivas janelas. O teste cobre perda de um processo do broker, não perda do host ou do PostgreSQL.

## English

Measurements used candidates built before PR #41 (dependencies) and PR #42 (environments). CI validates the final build separately.

**250 runs per second for 30 minutes** with one million historical runs in PostgreSQL. All 450,000 scheduled requests were sent. The engine finished 449,992 within the window and the remaining eight during drainage. The trial recorded 450,000 distinct IDs, 450,000 worker calls, no duplicate calls, no timeouts and no start retries.

| Scenario | Scheduled | Sent | In window¹ | Completed² | Timed out | Completions/s | p95 (ms) | Peak (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 250/s · failure | 450,000 | 450,000 | 449,992 | 450,000 | 0 | 250.0 | 35.4 | 75.7 |
| 500/s · isolated | 450,000 | 215,153 | 210,697 | 215,153 | 0 | 234.1 | 28,318.8 | 187.9 |
| 500/s · failure | 450,000 | 411,471 | 406,828 | 411,471 | 0 | 452.0 | 15,388.5 | 146.5 |
| 500/s · competing load | 450,000 | 287,724 | 282,855 | 287,353 | 371 | 314.3 | 39,508.0 | 167.9 |

¹ Completions within the submission window. Throughput divides that count by the duration of the window. ² Total after drainage. The p95 covers successful runs from engine creation to completion, excluding client wait before creation. Peak memory is the highest single-engine sample, collected roughly every 30 seconds. Shorter spikes can go undetected.

### Failure and overload

- The test stopped the stream leader halfway through the 250/s run. Election took 7.38 s. All 353 disconnected workers reconnected before the stopped node restarted. Replicas caught up 430 ms after restart began.
- At 500/s the queue was already growing before the fault. The generator skipped 38,529 arrivals. All 411,471 submitted runs completed, with a p95 of 15.39 s. The equivalent v0.39.0 fault trial recorded 306.3 completions/s. The P14/P15 trial recorded 452.0/s. There was one sample per scenario and I/O varied between runs.
- Other builds and tests shared the host in the competing-load trial. The generator skipped 162,276 arrivals and 371 runs timed out. The isolated repeat used a PostgreSQL data directory mounted from the Mac. An attempt interrupted by VM disk exhaustion was discarded. Multiple factors could explain the difference.
- At 250/s, **224,461 start commits** served 450,000 requests. This is 50.1% fewer than one commit per start. The reduction applies only to starts.
- Size your installation by repeating the trial with real steps, external dependencies and payload sizes. Track queue delay, WAL syncs, timeouts and p95 latency. **The fault trial did not sustain 500/s** on this host.

### Setup and method

Linux ARM64 Docker on one Mac with 10 virtual CPUs and about 11.7 GiB available to Docker. Two engines limited to 1 CPU and 768 MiB each with GOMEMLIMIT set to 340 MiB. PostgreSQL 17 limited to 4 GiB with default durability. Three JetStream 2.11 nodes limited to 512 MiB each on the same host. A separate container with 4 CPUs and 3 GiB for the generator and Go SDK. One Go process served 1,000 workers. Each workflow used one WORKER step with a 5 ms wait and small result.

Each trial started from a fresh database seeded with one million terminal runs, 4,143 historical worker records and 3,323 schedule records. Open-loop requests used idempotency keys. The generator counted skipped arrivals when the outstanding limit of 4,096 was reached. Each 500/s trial lasted 15 minutes. Failure trials stopped the leader halfway through the window. This exercises loss of one broker process. Host and database failures were outside the test.

### Reproducibility

The endurance and first two stress trials used the batching changes recorded in `e9d517d`, built before the independent archived deletion fix. The isolated stress repeat included the asynchronous deletion changes at `2b75ab7`. No deletion requests were part of the load profile. Use the ARM64 setup in the transport guide and a fresh output directory. For the isolated repeat, bind a fresh host directory at /var/lib/postgresql/data in the PostgreSQL container and run the following after building the candidate and worker binary.

```bash
P12_AUDIT=true P13_BATCHES=true P14_STARTS=true P10_SECONDS=900 P11_SCENARIO=500-0 bash tests/transports/p8.sh "$out" p10
```
