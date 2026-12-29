# Batuta

[Capacidade medida / Measured capacity](docs/capacity.md) · [Exclusão de versões / Version deletion](docs/workflow-deletions.md)

[Extensões e configuração / Extensions and settings](docs/extensions.md) · [Observabilidade / Observability](docs/observability.md)

Motor de workflows e decisões de negócio. O motor é escrito em Go e o console web é empacotado em uma imagem independente. O Batuta usa a API do Conductor como referência e tem código, armazenamento e releases próprios.

Veja a [documentação em português](https://oss.trustcode.me/pt/batuta/) e [em inglês](https://oss.trustcode.me/en/batuta/). Para instalar as imagens oficiais, use o [pacote Docker Compose da versão publicada](https://github.com/TrustCodeX/batuta-oss/releases/latest). O guia abaixo compila o código localmente.

Em **Workers → Configurar fila**, administradores podem selecionar HTTP ou JetStream por fila e domínio sem reiniciar o motor. Consulte os [perfis de conexão e o passo a passo](docs/worker-notifications.md#português).

Acompanhe o [plano de transportes para workers](docs/worker-transports.md) e o [exemplo experimental com JetStream](examples/jetstream/).

## Início rápido

```sh
umask 077
{
  printf 'BATUTA_ADMIN_TOKEN=%s\n' "$(openssl rand -hex 32)"
  printf 'BATUTA_WORKER_TOKEN=%s\n' "$(openssl rand -hex 32)"
  printf 'BATUTA_METRICS_TOKEN=%s\n' "$(openssl rand -hex 32)"
} > .env
docker compose up --build -d
```

Abra [o console local](http://127.0.0.1:14914) e entre com `BATUTA_ADMIN_TOKEN`. Use **Novo workflow** para editar o grafo ou **Usar exemplo** para publicar um fluxo com worker e aprovação. O console inicia em **Desenvolvimento**. Em **Configuração → Credenciais de workers**, emita uma credencial de desenvolvimento para a fila `estoque` com domínio vazio. Inicie o exemplo com `{"pedido":"B42"}`. Em outro terminal, execute o comando abaixo e cole essa credencial quando o terminal aguardar a entrada.

```sh
read -r -s BATUTA_WORKER_TOKEN
export BATUTA_WORKER_TOKEN
BATUTA_URL=http://127.0.0.1:14914 python3 examples/worker.py
```

Acompanhe o grafo ao vivo. Quando **aprovar** estiver aguardando, abra o nó e registre a decisão. A página mostra o histórico de cada tentativa, as entradas e saídas e os logs do worker. O teste com mocks roda em estado descartável e não chama serviços HTTP, NATS ou workers externos.

## Definições e execução

Em um novo workflow, use **Escolher primeira etapa**. Para editar uma definição, abra **Editar no construtor**. Clique no **+** de uma ligação para inserir uma etapa conectada ou em **+ Adicionar** para criar uma etapa independente. Busque pela ação, pelo aplicativo ou pelo código do nó, como `SWITCH`. As setas percorrem a lista, **Enter** escolhe uma opção e **Esc** fecha o seletor sem alterar o fluxo.

Selecione um nó e use **Trocar tipo** para mudar sua ação. O editor sugere um ID para cada nova etapa. Em **Aguardar um tempo**, escolha a unidade da duração. Em **Chamar uma API**, defina o método e a URL. O painel também aceita parâmetros tipados, referências, listas e objetos. Use **Aplicar alterações** para atualizar o diagrama e **Publicar versão** para salvar o workflow.

Em **Entrada da etapa**, clique em **Mapear dados** e escolha um campo da entrada do workflow, de uma variável ou da saída de uma etapa anterior conectada. Para preencher um parâmetro existente, use **Vincular dado**. Você pode renomear a chave de destino. Em **Saída e variáveis**, mapeie o resultado final da mesma forma. Campos de retorno desconhecidos podem ser informados na origem, como `cliente.nome` ou `itens[0].preco`. O editor gera as referências sem consultar execuções anteriores. Uma referência ao valor inteiro conserva o tipo. Se a etapa não executar ou o campo não existir, o resultado pode ser nulo.

### Executar uma etapa no editor

1. Selecione o nó e clique em **Testar etapa**. Preencha os campos de teste, crie um em **+ Novo campo** ou abra **Editar JSON**, informe por exemplo `{"pedido":{"valor":42}}` e clique em **Aplicar dados**.
2. Em **Dados disponíveis**, clique em `pedido` ou arraste o campo para a entrada de um nó **Definir dados**. Clique em **Executar etapa** e confira a entrada resolvida e a saída.
3. Abra uma etapa conectada ou use **+ Próxima etapa**. Expanda a saída de origem e arraste `valor` para um parâmetro existente ou para a área de criação. Clicar no campo também cria o vínculo. O workflow guarda o caminho do dado. Os exemplos ficam na sessão do editor.

O motor executa só o nó selecionado. Teste as origens necessárias primeiro. As esperas de tempo avançam com relógio simulado. Para ações externas ou compostas, confira a entrada e escolha **Usar saída de exemplo** ou **Executar ação real**. A ação real exige confirmação, pode enviar mensagens, gravar dados e iniciar trabalhos ou fluxos associados. Ela fica registrada no histórico, mesmo se você fechar o editor. O teste real tem limite de 15 minutos no fluxo de teste e desativa as retentativas do nó selecionado.

O teste isolado tem identidade própria. Em chamadas HTTP com `credentialRef` vinculado ao workflow original, use uma saída de exemplo.

### Diagrama

O nó **Escolher um caminho** (`SWITCH`) mostra uma saída por caso e uma saída padrão. Use o **+** ao lado de uma saída vazia para começar esse ramo. O grafo da execução destaca a saída escolhida e dá acesso às tentativas e logs. O **JOIN** mostra suas entradas, o **DO_WHILE** mostra as etapas do corpo e o **FORK_JOIN_DYNAMIC** lista os ramos gerados e seus links durante a execução.

Use a alça do nó para arrastar ou mova-o com as setas do teclado. **Organizar automaticamente** recalcula a disposição. **Publicar versão** salva as posições dessa versão junto com a definição. O arquivo [triagem-visual.json](examples/triagem-visual.json) combina recorte por canal, fork/join e repetição. Cole o conteúdo em **Workflows → Publicar JSON** e inicie com `{"canal":"expresso"}`, `{"canal":"normal"}` ou outro valor para usar o padrão.

Em **Projetos**, cadastre um projeto e crie workflows a partir dele. Em definições existentes, use **Alterar projeto**. A associação é pelo nome do workflow e vale para todas as suas versões. As definições sem associação aparecem em **Sem projeto**. Projetos organizam a lista e são compartilhados entre os ambientes.

### Ambientes e promoção

**Desenvolvimento** e **Sandbox** executam workflows com integrações próprias. Para promover uma versão a **Produção**, um administrador confere as integrações de destino e confirma os testes, inclusive os realizados fora do Batuta. As versões de produção ficam protegidas contra sobrescrita, arquivamento e exclusão. Disparos sem versão continuam apontando para a produção atual quando uma nova versão de teste é publicada.

Consulte [Ambientes de workflow / Workflow environments](docs/workflow-environments.md) para configurar credenciais, adotar workflows existentes, promover e restaurar versões.

Os workflows nativos têm versões imutáveis. O console valida rascunhos sem publicar, lista o histórico e compara metadados, dependências e etapas entre versões. Dependências em `after` formam o grafo, `afterAny` atende a `EXCLUSIVE_JOIN`, e etapas independentes podem rodar em paralelo. Entradas e saídas podem referenciar `${workflow.input.pedido}`, `${workflow.variables.nome}`, `${reservar.output.reservado}` e índices como `${workflow.input.items[0].id}`. Um placeholder que ocupa todo o campo conserva seu tipo JSON.

| Tipos nativos | Comportamento |
| --- | --- |
| `WORKER`, `DYNAMIC` | Fila fixa ou resolvida em execução, domínios, prioridade, leases, timeouts e retentativas. |
| `SWITCH`, `DO_WHILE`, `FORK_JOIN_DYNAMIC` | Seleção de ramo, iteração durável com condição ou lista e fan-out. O console liga cada iteração e branch à sua execução. |
| `JOIN`, `EXCLUSIVE_JOIN` | Reúne as dependências ou libera a próxima etapa após a primeira dependência concluída. |
| [`AGENT`](docs/no-agente.md) | Delega uma decisão ou análise a um executor de IA com credencial dedicada. |
| [`DECISION_JOIN`](docs/no-agente.md#decisão-conjunta) | Espera os resultados do agente e de um humano e aplica uma política explícita de concordância ou precedência. |
| `WAIT`, `HUMAN`, `YIELD`, `WAIT_SIGNAL`, `EVENT` | Espera por duração, data, decisão, sinal da execução ou evento correlacionado. |
| `SUB_WORKFLOW`, `START_WORKFLOW`, `TERMINATE` | Chama workflows de forma síncrona ou assíncrona e finaliza antecipadamente. |
| `SET`, `SET_VARIABLE`, `NOOP` | Produz saída ou grava variáveis da execução. |
| `INLINE`, `JSON_JQ_TRANSFORM` | Avalia JavaScript em um runtime sem I/O ou transforma valores com jq. A avaliação tem limite de tempo e tamanho. |
| `JSON_LOGIC` | Avalia uma regra JSONLogic declarativa sobre dados do workflow. A saída fica em `output.result`. |
| `HTTP`, `NATS_PUBLISH`, `KAFKA_PUBLISH`, `PUBLISH_EVENT` | Executa HTTP, publica no JetStream ou Kafka, ou envia evento interno. HTTP, NATS e Kafka exigem configuração da instalação. |

Um nó `JSON_LOGIC` recebe `input.rule` e `input.data`. Use o resultado em
condições ou como entrada de outra etapa. Por exemplo, uma decisão sobre o
total de um pedido pode usar esta definição.

```json
{
  "id": "valor-minimo",
  "type": "JSON_LOGIC",
  "input": {
    "rule": {">=": [{"var": "total"}, 100]},
    "data": {"total": "${workflow.input.total}"}
  }
}
```

A referência `${valor-minimo.output.result}` preserva o booleano. A etapa aceita
regras de até 8 KiB e limita a profundidade, o tamanho da entrada e o custo
de avaliação. Operações de coleção podem ser usadas em um nível. `log` e
`reduce` ficam fora desta etapa.

Se um worker retorna uma lista em `output.items`, passe
`${coletar.output.items}` como `input.data`. Regras como `some` e `all`
podem escolher o próximo ramo no motor assim que o worker entrega a lista,
sem outra reserva de fila.

Tempos e leases usam o relógio. Pausar impede novos despachos, mas tarefas em execução podem responder. O retry reaproveita saídas de dependências elegíveis e pede novas decisões humanas quando elas fazem parte do percurso reexecutado. Reexecuções recebem um novo ID. A API aceita chaves de idempotência no início e torna o envio do mesmo resultado final pelo mesmo lease idempotente. Efeitos de workers são pelo menos uma vez e devem usar uma chave de negócio quando a duplicação importar.

O grafo de execução mostra estados, dependências, progresso e a última tentativa. A linha de duração mostra o tempo na fila e em andamento de cada tentativa. O botão **Expandir diagrama** amplia a área no editor e durante a execução. Use **Esc** para voltar. É possível ajustar o zoom e localizar uma etapa ativa. Abra **Logs dos workers** na execução para acompanhar mensagens em tempo real, com etapa, número da tentativa e worker. Clique na tentativa no log para abrir seus detalhes. Em loops e subworkflows, abra a execução filha para consultar os logs dela. Para buscar uma etapa pelo nome, use a lista paginada em **Tentativas e logs**. O console oferece editor visual, importação e exportação JSON, simulação, pesquisa por estado e data, operações em lote, cron com fuso IANA, políticas de filas, registro de JSON Schemas, gatilhos e webhooks. Schemas referenciados por nome são fixados na versão disponível na publicação. No modo cron com recuperação de disparos atrasados, o motor processa até 32 disparos por passada.

### Reiniciar uma execução

Em **Execuções**, abra a execução e use **Reiniciar**. Mantenha os parâmetros ou edite a entrada JSON, a correlação, a prioridade e os domínios por fila. Se a execução estiver ativa, **Cancelar e reiniciar** só a cancela depois de validar os parâmetros. A nova execução começa pela primeira etapa da mesma versão e mantém um link para a anterior. [Veja quando reiniciar e como usar a API](docs/restart.md).

### Concorrência de execuções

Na página da definição, **Concorrência de execuções** permite limitar disparos independentes do mesmo workflow. O limite é comum a todas as versões e as vagas são contadas separadamente por ambiente. Ao atingir o limite, os novos disparos ficam em **Na fila** e entram por ordem de chegada ao liberar vaga. Execuções pausadas ocupam uma vaga. A vaga de uma execução inclui as subexecuções iniciadas por ela. O timeout do workflow começa quando ele sai da fila. O valor zero libera os disparos.

A API `GET /api/workflows/{nome}/concurrency` retorna o limite e as contagens de ativas e em fila. Use `PUT` na mesma rota com `{"limit": 1}` para alterar, sem publicar uma versão nova. Quando há produção, inclua também `confirmProductionVersion` com a versão de produção atual. O limite e a fila são persistidos no armazenamento configurado. No PostgreSQL, as réplicas aplicam o limite na mesma transação que controla as execuções.

### Escala do grafo

Uma definição aceita até 2.000 etapas, contando os corpos de loops embutidos. A definição publicada pode ter até 4 MiB de JSON. Nos diagramas acima de 100 etapas, o console monta os cartões na área visível. A busca no diagrama leva ao nó pelo ID. A execução recebe a topologia e estados resumidos. O painel busca a entrada, a saída e os logs quando a tentativa é selecionada. O link **Definição** abre a versão registrada na própria execução.

Os testes locais compararam cadeias na ordem de execução, cadeias em ordem inversa e grafos paralelos. A medição com duas instâncias do motor e PostgreSQL 16 usou 12 amostras por cenário e um worker de outro workflow concorrendo pela mesma revisão do banco. Os tempos abaixo são faixas de p95 entre as três topologias.

| Etapas | Conclusão da execução | Reivindicação do worker concorrente |
| --- | --- | --- |
| 200 | 32–42 ms | 32–41 ms |
| 1.200 | 86–135 ms | 85–135 ms |
| 2.000 | 167–247 ms | 167–246 ms |

Para reproduzir, execute `go -C engine test -run '^$' -bench '^BenchmarkWorkflowScale$' -benchtime=5x` e `go -C engine test -run '^TestWorkflowScalePostgres$' -v -count=1` com `BATUTA_SCALE_DATABASE_URL` apontando para um banco de teste. A validação de navegador usa `node tests/scale-smoke.mjs` contra uma instância descartável, com `BATUTA_URL` e `BATUTA_ADMIN_TOKEN` definidos. Os cenários usam etapas `SET` e medem também a concorrência com um lease. Cargas intensivas de I/O ou muitas execuções simultâneas exigem medições próprias.

## Decisões de negócio

Uma decisão é uma regra JSONLogic com um contrato de entrada em JSON Schema.
O motor avalia a regra na própria chamada HTTP, sem criar uma execução ou
gravar o payload. A resposta informa a versão utilizada, o booleano
`decision` e o código de motivo `reason`. O chamador pode guardar esses
campos junto da operação de negócio.

Use [a regra de desconto](examples/eligibilidade-desconto.json) para
experimentar. Com o token administrativo, simule os casos desejados e
publique uma versão.

```sh
BASE=http://127.0.0.1:14914
ADMIN_TOKEN=$(sed -n 's/^BATUTA_ADMIN_TOKEN=//p' .env)

jq -n --slurpfile rule examples/eligibilidade-desconto.json \
  '{definition:$rule[0],input:{total:120,clienteAtivo:true}}' |
  curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" \
    -H 'Content-Type: application/json' --data-binary @- "$BASE/api/decisions/preview"

curl -fsS -X PUT -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' --data-binary @examples/eligibilidade-desconto.json \
  "$BASE/api/decisions/eligibilidade-desconto/1"
```

A simulação recebe a definição candidata diretamente. O PUT registra a
publicação na auditoria e fixa o contrato de entrada, inclusive quando o
schema é apontado por nome no registro. Uma versão publicada é imutável.
Use `GET /api/decisions` para listar versões e
`GET /api/decisions/{name}/{version}` para ler a regra publicada.

Para integrar uma aplicação, gere um token distinto com
`openssl rand -hex 32`, configure `BATUTA_DECISION_CLIENT_TOKEN` e informe
os nomes autorizados, separados por vírgulas, em
`BATUTA_DECISION_CLIENT_DECISIONS`. A credencial só permite avaliar os
nomes autorizados. O código abaixo assume um token carregado no ambiente
da aplicação.

```sh
curl -fsS -H "Authorization: Bearer $BATUTA_DECISION_CLIENT_TOKEN" \
  -H 'Content-Type: application/json' --data '{"total":120,"clienteAtivo":true}' \
  "$BASE/api/decisions/eligibilidade-desconto/1/evaluate"
```

```json
{"decision":true,"reason":"VALOR_MINIMO_ATINGIDO","name":"eligibilidade-desconto","version":1}
```

Uma resposta `decision: false` também retorna HTTP `200`. Entradas que
violam o schema ou regras que devolvem um resultado inválido retornam
`422`. O código de motivo aceita letras, números, hífen e sublinhado.

## Instalação e integrações

Por padrão, uma réplica persiste snapshots no volume Docker `data`. Preserve o volume em atualizações. Se `BATUTA_DATABASE_URL` for configurado, o Batuta usa PostgreSQL e pode compartilhar a execução entre réplicas. A aplicação cria as tabelas Batuta no schema da conexão. As decisões do scheduler e as reivindicações de leases são serializadas por uma revisão transacional. Essa arquitetura suporta réplicas para disponibilidade, com uma trava global por banco Batuta. A migração inicial de um snapshot para um banco vazio usa `BATUTA_IMPORT_SNAPSHOT`; remova essa variável depois da importação.

- **HTTP** usa `BATUTA_HTTP_ORIGINS`, uma lista de origens exatas separadas por vírgula. O motor não segue redirects. Há limite para tamanho da resposta e tempo de conexão. Corpos JSON retornam em `response.body`. O motor envia uma chave de idempotência estável em métodos que modificam estado quando a definição não fornece uma.
- **Credenciais HTTP** usam `credentialRef` na etapa. Configure `BATUTA_INFISICAL_URL`, `BATUTA_INFISICAL_TOKEN` com leitura na pasta do segredo e `BATUTA_HTTP_CREDENTIALS` no ambiente do motor. Cada alias associa `workflow`, `step`, `method` e `url` exata aos campos do Infisical `workspaceId`, `environment`, `secretPath` e `secretKey`. A URL do destino usa HTTPS ou HTTP em loopback e também precisa estar em uma origem permitida. O motor lê o segredo a cada tentativa, envia o valor via `Authorization: Bearer` e registra apenas `response.statusCode` na saída da etapa.
- **JetStream** usa `BATUTA_NATS_URL`. Para ingresso, preconfigure um stream com um consumer durável pull e ack explícito e informe `BATUTA_NATS_INGRESS_STREAM` e `BATUTA_NATS_DURABLE`. O envelope é `{"id":"pedido-42","name":"pedido.criado","correlationId":"42","payload":{}}`. O motor confirma o recebimento após a transação. Para saída, defina `BATUTA_NATS_PUBLISH_STREAM` e a lista exata `BATUTA_NATS_PUBLISH_SUBJECTS`. Se usar um arquivo de credenciais, monte-o somente para leitura e informe seu caminho em `BATUTA_NATS_CREDS`.
- **Kafka** usa `BATUTA_KAFKA_BROKERS` com endereços `host:porta` e `BATUTA_KAFKA_TOPICS` com nomes exatos separados por vírgula. A tarefa `KAFKA_PUBLISH` aceita `kafka_request` com `topic`, `value`, `key` e `headers`. `bootStrapServers`, quando fornecido, precisa usar endereços configurados. A lista inicial do cliente vem da instalação. As chaves aceitam os serializadores String, Integer e Long do Conductor. Use texto decimal para chaves numéricas fora da faixa inteira exata do JSON. TLS é o padrão. SASL aceita SCRAM-SHA-256, SCRAM-SHA-512 ou PLAIN com TLS. O header `batuta-execution-step` permite ao consumidor deduplicar novas tentativas da mesma etapa.
- **Entrada de eventos do Kafka** usa tópicos exatos em `BATUTA_KAFKA_INGRESS_TOPICS` e um grupo dedicado em `BATUTA_KAFKA_INGRESS_GROUP`. Envie `{"correlationId":"pedido-42","payload":{"pedido":42}}` ao tópico `pedidos.recebidos` e configure um gatilho ou handler para `kafka:pedidos.recebidos`. O Batuta persiste o evento antes de confirmar o offset e deduplica o replay por namespace, tópico, partição e offset. Mensagens inválidas aparecem em **Eventos**, nas execuções de handlers, com partição, offset e motivo. Um grupo novo começa no primeiro offset retido. Use um namespace diferente em `BATUTA_KAFKA_INGRESS_NAMESPACE` ao trocar de cluster ou recriar tópicos que reiniciem seus offsets.
- **Webhooks** recebem JSON em `POST /api/hooks/{nome}`. Envie o token exclusivo como Bearer e, para deduplicar, informe `Idempotency-Key`. O token administrativo e o de worker são separados do token de cada webhook. Em **Eventos → Webhooks → Como chamar**, o console mostra o cabeçalho e um comando curl.
- **gRPC** é habilitado com `BATUTA_GRPC_ADDR`. Em uma instalação com TLS, informe `BATUTA_GRPC_TLS_CERT` e `BATUTA_GRPC_TLS_KEY`. Sem TLS, use loopback ou habilite explicitamente `BATUTA_GRPC_ALLOW_PLAINTEXT` em rede isolada. O [protocolo nativo](engine/rpc/batuta.proto) oferece polling, heartbeat, logs, conclusão e acompanhamento de execuções. Envie `authorization: Bearer <token>` na metadata. Se rodar em Docker e precisar acessar a porta, configure uma publicação de porta para a interface desejada.
- **Payloads** podem ser enviados como JSON de até 16 MiB e referenciados por `{"$payload":"<id>"}`. A instalação com volume local usa o diretório `payloads` ao lado do snapshot. Para réplicas PostgreSQL, aponte `BATUTA_PAYLOAD_DIR` para um volume compartilhado se quiser habilitar blobs. Workers baixam apenas referências contidas na tarefa cujo lease possuem. Preserve esse diretório junto com o backup do estado.
- [Métricas de transações e travas do PostgreSQL / PostgreSQL transaction and lock metrics](docs/postgres-revision.md)
- **Observabilidade** expõe `GET /healthz` para liveness e `GET /readyz` para prontidão do armazenamento. `GET /api/health` inclui a versão e a revisão. Configure o Prometheus para coletar `GET /metrics` usando o Bearer dedicado `BATUTA_METRICS_TOKEN`. A rota anterior `/api/metrics` ainda aceita o token administrativo.
- **Identidade** pode usar um cliente confidencial de um provedor OIDC para autenticar o console. A sessão dá acesso de administrador, desenvolvedor ou consulta conforme os grupos e sujeitos configurados. Consulte o [guia de integração](https://oss.trustcode.me/pt/batuta/integration/).

### Iniciar e continuar um workflow por webhook

1. Em **Eventos → Webhooks**, crie `pedidos` para publicar `pedido.criado`. Em **Gatilhos**, crie um gatilho habilitado para `pedido.criado` e selecione o workflow. O JSON recebido fica disponível em `workflow.input`.
2. Crie o webhook `pagamentos` para publicar `pagamento.confirmado`. No editor, adicione uma etapa `EVENT` com o ID `aguardar_pagamento`. Em **Evento aguardado**, busque pelo evento ou pelo nome do webhook e selecione `pagamento.confirmado`. Para eventos de outras origens, digite o nome diretamente. As etapas seguintes podem referenciar `${aguardar_pagamento.output.status}`.
3. Chame `pedidos` com o cabeçalho `X-Correlation-ID: pedido-B42`. Quando a etapa aparecer em espera, chame `pagamentos` com a mesma correlação. Ao iniciar manualmente, preencha o campo **ID de correlação** com a mesma chave. Use uma correlação distinta por execução para evitar liberar outras execuções aguardando o mesmo evento.

```bash
curl --request POST 'http://127.0.0.1:14914/api/hooks/pagamentos' \
  --header "Authorization: Bearer $TOKEN_WEBHOOK_PAGAMENTOS" \
  --header 'Content-Type: application/json' \
  --header 'X-Correlation-ID: pedido-B42' \
  --header 'Idempotency-Key: pagamento-B42-confirmado' \
  --data '{"status":"confirmado"}'
```

Uma etapa `EVENT` considera eventos publicados a partir do momento em que começa a aguardar. O Batuta usa o nome do evento e o ID de correlação para encontrar a execução. Um evento publicado antes de a próxima iteração criar sua etapa `EVENT` permanece no histórico, mas essa etapa não o consome.

Use uma chave `Idempotency-Key` nova para cada evento lógico, inclusive a cada iteração. No mesmo webhook, repetir a chave com o mesmo corpo e a mesma correlação devolve o evento original sem publicá-lo de novo. Repetir a chave com outro corpo ou outra correlação retorna HTTP 409.

## API nativa e SDK

A aplicação oferece [OpenAPI](engine/openapi.json), também disponível autenticado em `GET /api/openapi.json`. A API usa tokens Bearer conforme o tipo de cliente. O console pode usar a sessão OIDC com papel de administrador, desenvolvedor ou consulta.

| Rota | Uso |
| --- | --- |
| `GET /api/workflow-catalog` | [Catálogo paginado por projeto, ambiente e busca](docs/workflow-environments.md). |
| `GET /api/project-summaries` | Lista projetos e contagens sem carregar os nomes de todos os membros. |
| `GET /api/projects` | Lista projetos com seus workflows. |
| `PUT /api/projects/{id}` | Cria ou atualiza um projeto. |
| `PUT /api/workflows/{nome}/project` | Associa todas as versões ao projeto informado. Uma string vazia remove a associação. |
| `POST /api/workflows/validate` | Valida dependências e schemas antes de publicar. |
| `GET /api/workflows/{nome}/versions` | Lista versões ativas e arquivadas. |
| `GET /api/workflows/{nome}/diff?from=1&to=2` | Compara metadados, etapas e ordem. |
| `PUT /api/workflows/{nome}/{versao}` | Publica uma definição Batuta. |
| `POST /api/workflows/{nome}/{versao}/promote` | Promove a versão com confirmação administrativa e registro dos testes. |
| `POST /api/workflows/{nome}/{versao}/start` | Inicia execução com entrada, correlação, prioridade e mapa de domínios. |
| `GET /api/runs/{id}` | Retorna execução, tentativas, logs e resultados. |
| `POST /api/runs/{id}/restart` | [Reinicia a execução](docs/restart.md) na mesma versão, com os parâmetros originais ou editados. |
| `GET /api/runs/{id}/graph` | Retorna nós, arestas, estados atuais, contagens e subexecuções. |
| `GET /api/runs/{id}/relations` | Localiza execuções filhas, ancestrais e reexecuções, com etapa e tentativa de origem. |
| `GET /api/runs/{id}/changes?after=…&wait=10` | Aguarda mudança. Reuse `updatedAt` da última resposta. Retorna `204` se nada mudar até o prazo. |
| `GET /api/runs/{id}/tasks` | Filtra tentativas por `ref`, `status` e `latest`. |
| `GET /api/human-tasks` | Lista pendências de aprovação e retomada de workflows em execução. |
| `GET /api/runs/{id}/signals` | Consulta sinais pendentes e consumidos. |
| `POST /api/runs/{id}/signals` | Entrega um sinal à execução pelo ID. Aceita `Idempotency-Key`. |
| `GET /api/events/search` | Busca eventos por nome, correlação e origem. |
| `GET /api/events/{id}/detail` | Retorna payload, execuções disparadas e ações. |
| `GET /api/events/executions/search` | Pagina ações por handler, evento e status. |
| `GET /api/audit` | Consulta operações administrativas por ator, ação, alvo e horário. |
| `GET /api/runs/{id}/history` | Pagina a linha do tempo da execução. |
| `POST /api/worker-credentials` | Emite uma credencial com ambiente, filas, domínios e prazo de validade. |
| `POST /api/worker-credentials/{id}/revoke` | Revoga uma credencial de worker. |
| `GET /api/runs/{id}/worker-logs` | Pagina os logs de todas as tentativas da execução, do mais recente ao mais antigo. |
| `GET /api/task-attempts/{id}/logs` | Pagina os logs de uma tentativa. |
| `GET /api/task-attempts/failures` | Busca tentativas finais com falha ou timeout por fila, domínio e status. |
| `PUT /api/queues/{fila}/pause` | Pausa ou retoma entregas no domínio indicado com `{"paused":true}` ou `{"paused":false}`. |
| `GET /api/queues/{fila}/tasks` | Lista tentativas pendentes e em execução por fila e domínio. |
| `POST /api/worker/poll/{fila}` | Reivindica uma tarefa. Aceita `workerId`, `domain` e `waitMs`. Retorna `204` quando não há tarefa. |
| `POST /api/worker/poll/{fila}/batch` | Reivindica até 100 tarefas de uma vez. |
| `POST /api/worker/tasks/{id}/{ação}` | Envia `lease` e executa `heartbeat`, `logs`, `complete` ou `fail`. |
| `GET /api/schedules/{nome}` | Consulta um agendamento e o próximo disparo. |
| `POST /api/schedules/preview` | Calcula próximos disparos no fuso e na janela informados, sem salvar. |
| `POST /api/schedules/{nome}/run` | Dispara manualmente um agendamento cadastrado. Aceita `Idempotency-Key`. |
| `POST /api/payloads` | Carrega um documento e retorna sua referência por hash. |
| `GET /api/worker/tasks/{id}/payload/{payloadId}` | Baixa um payload da tarefa. Usa `X-Batuta-Lease` com o lease do polling. |

Uma etapa `{"id":"aguardar-pagamento","type":"WAIT_SIGNAL","signal":"pagamento.confirmado"}` espera somente mensagens direcionadas àquela execução. Envie `{"name":"pagamento.confirmado","payload":{"pedido":"B42"}}` pelo console ou pela API. O primeiro sinal correspondente é consumido uma vez e seu payload vira a saída da etapa. Sinais recebidos antes da etapa, inclusive durante uma pausa, ficam persistidos na execução.

Ações de repetição, reinício, reexecução a partir de uma etapa e disparo manual de agendamento aceitam `Idempotency-Key`. Repetir o mesmo pedido devolve a execução já criada. Usar a mesma chave com outra entrada de reexecução devolve HTTP 409.

As listas de tentativas, logs, eventos, ações e linha do tempo aceitam `offset` e `limit` de até 200 itens. Em **Eventos**, selecione um evento para ver o payload, as execuções disparadas e o resultado das ações. A execução traz um atalho de volta ao evento de origem.

Para um orquestrador externo, configure `BATUTA_WORKFLOW_CLIENT_TOKEN` com um segredo próprio e `BATUTA_WORKFLOW_CLIENT_WORKFLOWS` com os nomes autorizados separados por vírgulas. O token permite iniciar workflows publicados, consultar definições e execuções, pesquisar o histórico, cancelar e retentar execuções apenas desses workflows pela API compatível. A publicação de versões, as agendas e o consumo das filas usam credenciais próprias.

Para enviar decisões humanas pela API compatível, configure uma credencial separada em `BATUTA_APPROVAL_CLIENT_TOKEN` e liste os workflows em `BATUTA_APPROVAL_CLIENT_WORKFLOWS`. Ela só acessa `POST /api/tasks` para tarefas HUMAN em espera de uma execução autorizada. Envie `COMPLETED` com `outputData.decision=approved` ou `FAILED` com `outputData.decision=rejected`. A rejeição é terminal para a tentativa e uma decisão repetida retorna 409. Preserve a autenticação e a trilha do operador na aplicação que decide.

As iterações de `DO_WHILE` e os ramos inline de `FORK_JOIN_DYNAMIC` herdam o escopo do workflow que contém essas etapas, inclusive em laços aninhados. O cliente de workflow pode localizar essas execuções na busca compatível e consultar seus detalhes e etapas. O cliente de aprovação pode decidir as tarefas `HUMAN` em espera nas iterações pelo mesmo `POST /api/tasks`. Subworkflows nomeados continuam exigindo uma autorização pelo próprio nome.

Para registrar progresso, envie `POST /api/worker/tasks/{id}/logs` com o token do worker e o corpo `{"lease":"<lease recebido no poll>","message":"Processamento iniciado"}`. O lease precisa estar válido. No SDK Go, use `client.Log(ctx, task, message)`. O motor guarda até 500 mensagens por tentativa, com até 16 KiB por mensagem. Registre o progresso sem incluir segredos ou dados desnecessários.

Em **Configuração → Credenciais de workers**, um administrador pode emitir e revogar tokens. Distribua cada token pelo cofre ao serviço correspondente. O token só é retornado na criação. Uma permissão sem domínio vale para a fila no domínio padrão. O mesmo token que reivindicou a tentativa autentica o heartbeat, os logs, os payloads e o resultado. Os clientes REST nativos, clientes compatíveis com Conductor e gRPC podem usar as credenciais dedicadas. O exemplo Python usa o valor em `BATUTA_WORKER_TOKEN`.

No PostgreSQL, o motor mantém um índice das tentativas elegíveis de workers. O poll reserva a linha da execução e grava o lease e o histórico na mesma transação. Filas com limite de concorrência ou taxa usam o agendador que coordena esses limites entre domínios. O contrato de polling e os tokens dos workers continuam os mesmos.

Na página da fila, o administrador pode pausar novas entregas e registrar um motivo. A pausa é persistida por fila e domínio. Os workers podem concluir as tarefas já recebidas e os prazos continuam contando.

Depois de migrar os workers, você pode configurar `BATUTA_DISABLE_SHARED_WORKER_TOKEN=true` no motor para exigir credenciais dedicadas. Durante uma rotação, emita o novo token com outro nome, troque-o no worker e deixe as tentativas antigas terminarem antes de revogar o anterior.

A guia **Configuração → API** permite buscar rotas, filtrar entre API nativa e compatibilidade com Conductor e exportar o OpenAPI 3.1. Em **Configuração → Auditoria**, os administradores consultam as 5.000 operações mais recentes, incluindo publicação e arquivamento de workflows, controle de execuções, decisões humanas, eventos, agendamentos e credenciais. O histórico identifica a conta OIDC ou o uso do token administrativo e registra o alvo de cada alteração. Entradas, saídas e segredos ficam fora do registro. O SDK Go está em [sdk/go](sdk/go). `RunWorker` controla polling, concorrência, heartbeats e novas tentativas de transporte na conclusão. A API de execução do SDK oferece `GetExecution`, `GetExecutionGraph`, `WaitExecutionChange` e `SendSignal`. O módulo público usa o caminho `github.com/TrustCodeX/batuta-oss/sdk/go`.

## Exclusão e retenção

Com PostgreSQL, a busca e a paginação consultam o banco, e o motor mantém o estado de despacho ativo em memória. Execuções encerradas continuam disponíveis no histórico.

Administradores podem excluir uma execução encerrada nos detalhes ou selecionar até 100 execuções na lista. A seleção deve incluir a família de execuções relacionadas. A última rodada da agenda ativa continua protegida. Para remover uma definição, arquive a versão e use **Excluir versão**. Cada execução salva conserva sua própria definição.

As remoções gravam primeiro um GZIP em `BATUTA_RETENTION_DIR` (no Compose, `/data/run-exports`). Na confirmação, marque **Baixar exportação** para salvar uma cópia no computador. Se a gravação da exportação falhar, o registro continua no Batuta. As referências a payloads continuam no backend de armazenamento configurado. Uma chave de início antiga não dispara outra execução depois da remoção.

`BATUTA_RETENTION_DAYS` controla o prazo das execuções encerradas. Com `0`, a remoção é manual. Guarde o volume ou sua cópia protegida junto com o backup PostgreSQL.

No PostgreSQL, cada réplica inicia a retenção após um minuto. Apenas uma por vez prepara um lote de até 100 execuções. Se o lote encher e a escrita durar menos de 250 ms, a réplica espera cinco segundos e tenta outro lote, até cinco por rodada. Depois aguarda uma hora. Famílias com mais de 100 integrantes permanecem no histórico.

A exportação ocorre antes do bloqueio de escrita. O motor confere novamente o conteúdo, os vínculos e as agendas sob o bloqueio. Se algo invalidar a seleção, a operação é cancelada. Os logs de cada lote mostram a duração, o tempo sob bloqueio e o atraso da execução mais antiga removida em relação ao prazo. A contagem de vencidas inclui as protegidas e indica `100+` acima de 100, com a data da atualização mais antiga. A primeira inicialização após a atualização pode demorar enquanto o PostgreSQL cria os índices de histórico de forma concorrente.

## Compatibilidade com Conductor

O [exemplo de prontidão HTTP](examples/http-readiness.json) mostra como resumir a resposta de um serviço e encerrar a execução quando ele retorna HTTP 503. Troque o endereço de exemplo pelo serviço da sua instalação.

A importação converte `SIMPLE`, `DYNAMIC`, `FORK_JOIN`, `JOIN`, `EXCLUSIVE_JOIN`, `SWITCH`, `DECISION`, `DO_WHILE`, `FORK_JOIN_DYNAMIC`, `SUB_WORKFLOW`, `START_WORKFLOW`, `SET_VARIABLE`, `WAIT`, `YIELD`, `HUMAN`, `TERMINATE`, `HTTP`, `EVENT`, `INLINE`, `NOOP` e `JSON_JQ_TRANSFORM`. A API REST compatível inclui metadados, início por nome ou definição inline, busca de workflows e tarefas, operações de execução, polling unitário e em lote, ACK, logs, callbacks, handlers de eventos e agendamentos. Cron compatível aceita listas de regras com fusos, janelas e recuperação de disparos. Extensões Quartz como `L`, `W` e `#` ficam fora deste recorte.

Para verificar um export JSON antes de migrar, use `python3 examples/check_conductor.py workflows.json` com `BATUTA_URL` e `BATUTA_ADMIN_TOKEN`. A ferramenta informa quais definições são convertidas e apresenta o erro das demais, sem publicar versões.

A importação também converte `KAFKA_PUBLISH` para a tarefa nativa da instalação. O polling compatível exige `workerid`. Na atualização, envie o mesmo `workerId` ou o lease retornado como `batutaLease` no cabeçalho `X-Batuta-Lease`. Para clientes antigos que omitem ambos, `BATUTA_LEGACY_TRUST_WORKER_TOKEN=true` permite concluir tarefas que foram reivindicadas pelo polling compatível. Use essa opção apenas quando o token de worker for compartilhado exclusivamente por clientes confiáveis. Há diferenças de semântica entre Batuta e Conductor, inclusive no histórico de reexecução, limites de polling, tarefas compostas e campos de configurações. Para migrar, use uma definição real com seus workers e valide a semântica desse fluxo. A Platform continua usando o Conductor existente.

Ainda há lacunas em armazenamento externo de payloads no formato e nos provedores do Conductor, isolamento e governança, protocolo gRPC legado, recuperação de histórico/indexação externa, brokers além de JetStream e Kafka, operações de IA, integrações proprietárias e compatibilidade integral dos SDKs Conductor.

## Verificação

```sh
go -C engine test -race ./...
go -C sdk/go test -race ./...
node --check console/app.js
```

As suítes reais de PostgreSQL, JetStream e Kafka usam `BATUTA_TEST_DATABASE_URL`, `BATUTA_TEST_NATS_URL` e `BATUTA_TEST_KAFKA_BROKER`. Use serviços de teste. Para o console, configure Playwright, `BATUTA_URL`, `BATUTA_ADMIN_TOKEN` e `BATUTA_WORKER_TOKEN` e execute `node tests/console-smoke.mjs`, `node tests/operations-smoke.mjs` e `node tests/recovery-smoke.mjs` contra uma instância descartável. `node tests/conductor-smoke.mjs` cobre o contrato compatível por HTTP.

### Diagramas fora do console

- `GET /api/workflows/{name}/{version}/graph/mermaid` exporta a definição em Mermaid.
- `GET /api/runs/{id}/graph/mermaid` exporta a versão registrada na execução e os estados atuais. Ambos retornam texto e aceitam `direction=TD` ou `direction=LR`.
- `GET /api/runs/{id}/diagram` retorna a topologia JSON, com IDs estáveis para selecionar nós. `GET /api/runs/{id}/steps/{ref}?attemptId=<id>` carrega a tentativa selecionada. O padrão é a mais recente.
- `POST /api/runs/{id}/steps/{ref}/skip` recebe `attemptId`, `reason` e a saída substituta opcional `taskOutput`. A ação só vale para tentativas em espera de passos opcionais `WAIT`, `WAIT_SIGNAL` ou `EVENT`. Para um cliente de workflow, habilite `BATUTA_WORKFLOW_CLIENT_ALLOW_STEP_SKIP=true`. O cliente permanece limitado aos workflows autorizados.

## Licença

O código do Batuta é publicado sob a [Apache License 2.0](LICENSE).
