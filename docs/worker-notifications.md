# JetStream worker notifications · unreleased

[Português](#português) · [Working example](../examples/jetstream/) · [Roadmap](worker-transports.md)

## Connection profiles · Perfis de conexão

`/run/secrets/batuta-worker-nats.json` · optional path override / caminho alternativo `BATUTA_WORKER_NATS_PROFILES`

```json
{
  "warehouse": {"url":"tls://nats.example.org:4222","creds":"/run/secrets/publisher.creds"}
}
```

## English

**Live routing (unreleased).** Upgrade all replicas first. Mount the same read-only directory on each engine. Add a profile like the example above or use only `BATUTA_WORKER_NATS_URL` and optional `BATUTA_WORKER_NATS_CREDS` for the connection named `default`. Environment settings for that name take precedence. The engine rereads the profile file every second. A change to a credential file alone does not reconnect an established session. Use a new credentials path when rotating. The API only returns profile names.

1. Provision a stream and a durable pull consumer for the exact subject on NATS. Allow the publisher to query `$JS.API.STREAM.NAMES` in addition to publishing notices and receiving replies. The console never provisions or deletes broker resources.
2. As an admin open **Workers → Configurar fila**, or select **Configurar transporte** on an existing queue. Enter the queue and optional domain. Select JetStream and a connection. Leave the stream blank and click **Testar conexão** to discover it. Enter a name to check it instead. This read-only check verifies the subject mapping. Test delivery with a compatible worker separately.
3. Save. Each replica reads the PostgreSQL settings every second. Existing leases remain valid. HTTP claims stay available. Start HTTP workers before switching back to HTTP. A saved choice overrides the environment until you restore the installation default. Each save is audited. Limits are 32 JetStream routes and 1,024 overrides.
4. A worker must already use the chosen client transport. Batuta cannot reconfigure external processes. The settings affect WORKER notifications only. NATS ingress, outbound publishing and AGENT queues keep their own behavior.

**Environment defaults**

PostgreSQL installations can wake Go workers through a durable JetStream pull consumer. HTTP polling stays enabled. An idle notification worker waits on NATS. One notice triggers an authenticated HTTP claim with `notified:true` and zero wait. Only WORKER tasks are eligible, including on queues shared with AGENT. The broker receives the word `ready` and a queue subject. Payloads, credentials, leases, heartbeats, logs and results stay on the Batuta API.

1. Follow the [local example](../examples/jetstream/README.md). Configure PostgreSQL and set `BATUTA_WORKER_NATS_URL`, `BATUTA_WORKER_NATS_STREAM` and `BATUTA_WORKER_NATS_QUEUES=stock,orders@west` on each engine. These map to `batuta.work.stock` and `batuta.work.orders.west`. Provision a bounded stream and one durable explicit-ack pull consumer per exact subject. Share the same consumer among competing workers for that route.
2. Use TLS and separate NATS accounts per environment. The engine needs publish access to the configured subjects and its reply inbox. A worker needs consumer info, pull, its own reply inbox and ACK access for its durable. Keep provisioning privileges separate. Mount the publisher credentials at `BATUTA_WORKER_NATS_CREDS` and use `NATS_CREDS` in the example worker. Give each worker a dedicated Batuta credential scoped to its queue and domain.
3. Upgrade all engines first. Older APIs reject the new poll field. Test one queue before moving the fleet. Leave HTTP workers running during the transition. To revert, start HTTP workers and select HTTP in the console. No table deletion is needed.
4. In the queue detail, inspect counters for the serving replica since activation. Scrape each engine separately using `BATUTA_METRICS_TOKEN` on `GET /metrics`. Sum rates across replicas. Idle JetStream consumers may be absent from the recently active HTTP worker count.

**Retries and storage.** For native starts, persist a unique Idempotency-Key per logical request and reuse it with identical input after a lost response. Independent WORKER-only workflows without failure workflows or admission policies can start without loading history. Other definitions keep the existing scheduler. PostgreSQL triggers maintain a separate active projection and audit count. Allow time for the initial backfill and index build before routing traffic. A first reminder becomes eligible after 25 ms, then every 15 s. A failed publish releases its batch for retry. A hint can arrive after another worker already claimed the task.

## Português

**Configuração dinâmica (próxima versão).** Atualize todas as réplicas. Monte o mesmo diretório somente para leitura em cada motor. Adicione um perfil como no exemplo acima ou use apenas `BATUTA_WORKER_NATS_URL` e, se necessário, `BATUTA_WORKER_NATS_CREDS` para a conexão `default`. As variáveis têm prioridade para esse nome. O motor relê o arquivo a cada segundo. Para trocar uma credencial, indique um novo caminho no perfil, pois substituir apenas o conteúdo da credencial mantém a sessão existente. A API expõe apenas os nomes dos perfis.

1. Crie no NATS um stream e um consumidor pull durável para o assunto exato. Além de publicar avisos e receber respostas, o motor precisa consultar `$JS.API.STREAM.NAMES`. O console preserva os recursos do broker.
2. Como administrador, abra **Workers → Configurar fila** ou **Configurar transporte** nos detalhes da fila. Informe fila e domínio opcional. Selecione JetStream e a conexão. Deixe o stream vazio e clique em **Testar conexão** para detectá-lo, ou informe um nome para validá-lo. O teste consulta a associação do assunto. Verifique a entrega com um worker compatível.
3. Salve. Cada réplica consulta o PostgreSQL a cada segundo. As reservas existentes permanecem válidas. A API continua aceitando polling. Inicie workers HTTP antes de voltar a HTTP. A escolha substitui o padrão do ambiente até você restaurá-lo. O motor audita as alterações e aceita até 32 rotas JetStream e 1.024 configurações explícitas.
4. Configure o cliente do worker para o transporte escolhido. A opção controla os avisos de etapas WORKER. Processos externos, entrada de eventos, publicação de saída e etapas AGENT mantêm suas próprias configurações.

**Padrões de ambiente**

Instalações com PostgreSQL podem avisar workers Go por um consumidor pull durável do JetStream. O polling HTTP permanece ativo. Enquanto está ocioso, o worker aguarda no NATS. Cada aviso dispara uma reserva HTTP autenticada com `notified:true` e espera zero. Apenas tarefas WORKER são elegíveis, inclusive em filas compartilhadas com AGENT. O broker recebe a palavra `ready` e o assunto da fila. Dados da tarefa, credenciais do Batuta, leases, heartbeats, logs e resultados passam pela API.

1. Siga o [exemplo local](../examples/jetstream/README.md). Configure PostgreSQL e defina `BATUTA_WORKER_NATS_URL`, `BATUTA_WORKER_NATS_STREAM` e `BATUTA_WORKER_NATS_QUEUES=stock,orders@west` em cada motor. Os assuntos são `batuta.work.stock` e `batuta.work.orders.west`. Crie um stream com retenção limitada e um consumidor pull durável com confirmação explícita por assunto exato. Os workers da mesma rota compartilham esse consumidor.
2. Use TLS e contas NATS separadas por ambiente. O motor publica nos assuntos configurados e recebe respostas em sua própria caixa. O worker consulta o consumidor, busca mensagens, recebe respostas e confirma entregas apenas para o consumidor autorizado. Reserve a criação de recursos ao provisionamento. Monte o arquivo de credenciais do publicador em `BATUTA_WORKER_NATS_CREDS` e use `NATS_CREDS` no worker de exemplo. Restrinja a credencial dedicada do Batuta à fila e ao domínio.
3. Atualize todos os motores antes dos workers. A API antiga rejeita o novo campo. Teste em uma fila mantendo workers HTTP ativos. Para voltar, inicie workers HTTP e selecione HTTP no console. Preserve as tabelas.
4. A página da fila mostra contadores locais desde a ativação. Consulte cada motor em `GET /metrics` com `BATUTA_METRICS_TOKEN`. Some as taxas entre réplicas. Consumidores ociosos no JetStream podem ficar fora da contagem de workers com atividade HTTP recente.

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

## API · Admin

- `GET /api/queues/orders/transport?domain=west` → `current`, `profiles`, `subject`, `applied` (local replica / réplica local).
- `POST /api/queues/orders/transport/test?domain=west` → `{"mode":"jetstream","profile":"warehouse"}` (discover / detectar).
- `PUT /api/queues/orders/transport?domain=west` → `{"mode":"jetstream","profile":"warehouse","stream":"WORK","revision":""}`.
- `PUT` → `{"mode":"http","revision":"…"}` or / ou `{"mode":"default","revision":"…"}`. Copy / copie `current.revision` from / do GET. HTTP 409 → reload / recarregue.

## Test · Teste

`BATUTA_TEST_TRANSPORT_UI=true python3 tests/jetstream-recovery.py` (Docker, Go, Node, Playwright + Chromium).
