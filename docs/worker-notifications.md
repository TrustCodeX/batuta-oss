# JetStream worker notifications · unreleased

[Português](#português) · [Working example](../examples/jetstream/) · [Roadmap](worker-transports.md)

## English

**Draft changelog.** PostgreSQL installations can wake Go workers through a durable JetStream pull consumer. HTTP polling stays enabled. An idle notification worker waits on NATS. One notice triggers an authenticated HTTP claim with `notified:true` and zero wait. Only WORKER tasks are eligible, including on queues shared with AGENT. The broker receives the word `ready` and a queue subject. Payloads, credentials, leases, heartbeats, logs and results stay on the Batuta API.

1. Follow the [local example](../examples/jetstream/README.md). Configure PostgreSQL and set `BATUTA_WORKER_NATS_URL`, `BATUTA_WORKER_NATS_STREAM` and `BATUTA_WORKER_NATS_QUEUES=stock,orders@west` on each engine. These map to `batuta.work.stock` and `batuta.work.orders.west`. Provision a bounded stream and one durable explicit-ack pull consumer per exact subject. Share the same consumer among competing workers for that route.
2. Use TLS and separate NATS accounts per environment. The engine needs publish access to the configured subjects and its reply inbox. A worker needs consumer info, pull, its own reply inbox and ACK access for its durable. Keep provisioning privileges separate. Mount the publisher credentials at `BATUTA_WORKER_NATS_CREDS` and use `NATS_CREDS` in the example worker. Give each worker a dedicated Batuta credential scoped to its queue and domain.
3. Upgrade all engines first. Older APIs reject the new poll field. Test one queue before moving the fleet. Leave HTTP workers running during the transition. To revert, restart ordinary HTTP workers first, stop notification workers and remove the four engine settings during rolling restart. No table deletion is needed.
4. In the queue detail, inspect counters for the serving replica since startup. Scrape each engine separately using `BATUTA_METRICS_TOKEN` on `GET /metrics`. Sum rates across replicas. Idle JetStream consumers may be absent from the recently active HTTP worker count.

**Retries and storage.** For native starts, persist a unique Idempotency-Key per logical request and reuse it with identical input after a lost response. Independent WORKER-only workflows without failure workflows or admission policies can start without loading history. Other definitions keep the existing scheduler. PostgreSQL triggers maintain a separate active projection and audit count. Allow time for the initial backfill and index build before routing traffic. A first reminder becomes eligible after 25 ms, then every 15 s. A failed publish releases its batch for retry. A hint can arrive after another worker already claimed the task.

## Português

**Changelog preliminar.** Instalações com PostgreSQL podem avisar workers Go por um consumidor pull durável do JetStream. O polling HTTP permanece ativo. Enquanto está ocioso, o worker aguarda no NATS. Cada aviso dispara uma reserva HTTP autenticada com `notified:true` e espera zero. Apenas tarefas WORKER são elegíveis, inclusive em filas compartilhadas com AGENT. O broker recebe a palavra `ready` e o assunto da fila. Dados da tarefa, credenciais do Batuta, leases, heartbeats, logs e resultados passam pela API.

1. Siga o [exemplo local](../examples/jetstream/README.md). Configure PostgreSQL e defina `BATUTA_WORKER_NATS_URL`, `BATUTA_WORKER_NATS_STREAM` e `BATUTA_WORKER_NATS_QUEUES=stock,orders@west` em cada motor. Os assuntos são `batuta.work.stock` e `batuta.work.orders.west`. Crie um stream com retenção limitada e um consumidor pull durável com confirmação explícita por assunto exato. Os workers da mesma rota compartilham esse consumidor.
2. Use TLS e contas NATS separadas por ambiente. O motor publica nos assuntos configurados e recebe respostas em sua própria caixa. O worker consulta o consumidor, busca mensagens, recebe respostas e confirma entregas apenas para o consumidor autorizado. Reserve a criação de recursos ao provisionamento. Monte o arquivo de credenciais do publicador em `BATUTA_WORKER_NATS_CREDS` e use `NATS_CREDS` no worker de exemplo. Restrinja a credencial dedicada do Batuta à fila e ao domínio.
3. Atualize todos os motores antes dos workers. A API antiga rejeita o novo campo. Teste em uma fila mantendo workers HTTP ativos. Para voltar, inicie workers HTTP, pare os consumidores de avisos e remova as quatro configurações do motor reiniciando uma réplica por vez. Preserve as tabelas.
4. A página da fila mostra contadores locais desde a inicialização. Consulte cada motor em `GET /metrics` com `BATUTA_METRICS_TOKEN`. Some as taxas entre réplicas. Consumidores ociosos no JetStream podem ficar fora da contagem de workers com atividade HTTP recente.

**Retentativas e armazenamento.** Ao iniciar pela API nativa, guarde uma Idempotency-Key por solicitação e reutilize a chave com os mesmos dados se perder a resposta. Fluxos independentes apenas com nós WORKER, sem workflow de falha ou limite de admissão, podem começar sem carregar o histórico. As demais definições continuam usando o agendador existente. Gatilhos no PostgreSQL mantêm uma tabela de execuções ativas e o contador da auditoria. Antes de direcionar tráfego, aguarde a carga inicial e a criação dos índices. O primeiro lembrete fica elegível após 25 ms e os próximos a cada 15 s. Uma falha de publicação libera o lote para nova tentativa. O aviso pode chegar depois que outro worker já reservou a tarefa.

## Prometheus

| Metric | English | Português |
|---|---|---|
| batuta_worker_queue_oldest_ready_seconds | Oldest ready task age | Idade da tarefa pronta mais antiga |
| batuta_worker_notifications_total{event="published"} | Broker-confirmed notices | Avisos confirmados pelo broker |
| event="repeated" | Reminder reservations, even if publication fails | Avisos reagendados mesmo se a publicação falhar |
| event="errors" | Failed dispatch batches | Lotes com erro no despacho |
| event="claimed" | Successful notified claims | Reservas após aviso |
| event="empty" | Notified claims returning 204 | Reservas sem tarefa após aviso |
