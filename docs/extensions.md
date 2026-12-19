# Batuta Extensions — plano de implementação / Implementation plan

## Objetivo / Goal

Uma extensão roda em processo ou container independente. O autor escolhe gRPC com Protobuf binário ou HTTP com JSON, sem dependência do SDK Go. A distribuição do Slack é independente do binário do motor. O piloto registra ações WORKER e HUMAN com campos de texto declarativos.

An extension runs in a separate process or container. Authors choose binary Protobuf over gRPC or JSON over HTTP without a Go SDK requirement. Slack ships independently of the engine binary. The pilot registers WORKER and HUMAN actions with declarative text fields.

Instale a extensão com uma credencial de worker do ambiente do workflow. O console cria workflows em desenvolvimento por padrão. Ao promover, escolha uma instalação de produção compatível. Consulte [Ambientes de workflow](workflow-environments.md#português).

Install the extension with a worker credential issued for the workflow environment. The console defaults to development. Select a compatible production installation when promoting. See [Workflow environments](workflow-environments.md#english).

## Votação multicanal e e-work / Cross-channel voting and e-work

### Português

No editor, escolha uma ação de aprovação e adicione os demais canais na mesma etapa. O [exemplo com três canais](../examples/ework/workflow.json) envia uma tarefa e depois exige três aprovações. Substitua os IDs das credenciais, workspaces e contas. Configure os secrets de Slack e Telegram conforme as respectivas seções, para a mesma etapa `approve`.

- Uma etapa `HUMAN` com `extension.channels` tem pelo menos dois grupos, até 50 contas no total, um prazo e uma política. Para um só grupo, mantenha o formato original. `any` exige um sim, `all` exige todos e `majority` exige mais da metade do total. A votação termina quando atinge o mínimo ou quando ele fica impossível. O motor recusa votos tardios. Tarefas e mensagens já enviadas podem continuar visíveis.
- Cada combinação `extensão/workspace/conta` vota uma vez por tentativa. Para um voto por pessoa, inclua apenas uma conta dela. O Batuta não vincula identidades entre serviços. O painel e a auditoria mostram os votos. A saída `actor` identifica o voto decisivo.
- Qualquer extensão pode registrar uma ação `HUMAN` e usar `claim`, `delivered` e `vote` por HTTP ou gRPC. Cada entrega informa o total global e recebe seu próprio recibo. Todas as extensões veem a entrada comum, que precisa satisfazer os campos obrigatórios de todas as ações. Guarde dados privados nos secrets da credencial correspondente.

**API web do e-work**

Use uma conta emissora com endereço e-work e uma chave exclusiva com acesso completo para enviar e consultar tarefas. Siga a configuração abaixo substituindo `EWORK_GATEWAY_KEY` por `EWORK_API_KEY`, inclusive no comando Docker. Informe apenas uma chave. Use a origem HTTPS do site em `EWORK_URL` e os endereços dos destinatários em `EWORK_TO` e `EWORK_RECIPIENTS`. O primeiro contato pode chegar em Solicitações.

O conector valida a conta em `GET /v1/me` e envia tarefas por `POST /v1/tasks` com chave de idempotência. Aprovações exigem decisão humana. **Sim** aprova, **Não** ou recusar rejeita. Aceitar, cancelar ou concluir sem opção reconhecida não registra voto. Use um volume separado por instalação e finalize as votações antes de mudar de conta ou API.

**Gateway de organizações do e-work**

1. Ative `BATUTA_SETTINGS_KEY` no motor. Crie uma credencial exclusiva para a fila `ework-send` sem domínio. Exporte `BATUTA_EXTENSION_TOKEN` e a origem HTTPS do console em `BATUTA_URL`. Defina `EWORK_URL` com a origem HTTPS do host, `EWORK_GATEWAY_KEY` com o token do gateway da organização e `EWORK_WORKSPACE` com o identificador estável escolhido para essa organização. Use o mesmo identificador no workflow.
2. Obtenha consentimento para receber essas tarefas com visibilidade de marcos (`milestones`). Em **Configuração → Variáveis e secrets**, na credencial e-work do workflow, defina `EWORK_TO` com o endereço da relação para `notify` e `EWORK_RECIPIENTS` com um mapa JSON como `{"user1":"alias@example.org"}` para `approve`. Use endereços distintos. Verifique a cota da relação. A confirmação do gateway indica que aceitou a oferta, que ainda pode estar na fila.
3. Execute o container abaixo com um volume privado por instalação. Ele contém recibos sensíveis usados após reinícios. A perda do volume pode impedir votos pendentes. Publique o workflow e inicie com `{"input":{"text":"Autorizar esta entrega?"}}`.
4. **Concluir** aprova e **recusar** rejeita. Aceitar, iniciar, falhar ou ocultar o progresso deixa o voto pendente. O conector consulta o estado da oferta. A decisão representa a caixa, inclusive seus delegados e automações. Use apenas caixas com controle de acesso adequado.

### English

Choose an approval action in the editor and add channels to the same step. The [three-channel example](../examples/ework/workflow.json) sends a task and then requires three approvals. Replace credential, workspace and account IDs. Follow the Slack and Telegram sections to configure both providers' secrets for the same `approve` step.

- A `HUMAN` step with `extension.channels` has at least two groups, up to 50 accounts overall, one deadline and one policy. Keep the original format for a single group. `any` requires one yes, `all` requires everyone and `majority` requires more than half of all participants. Voting closes when the threshold is met or becomes unreachable. Late votes are refused. Existing messages and tasks may remain visible.
- Each `extension/workspace/account` gets one vote per attempt. For one vote per person, list only one account per person. Batuta does not link identities across services. The run panel and audit log show votes. The output `actor` identifies the decisive voter.
- Register a `HUMAN` action and implement `claim`, `delivered` and `vote` over HTTP or gRPC. Each delivery receives the global participant count and a separate receipt. All providers see the common input, which must satisfy every required field. Keep private values in credential-specific secrets.

**e-work Web API**

Use a sender with an e-work address and a dedicated full-access key for sending and reading tasks. Follow the setup below replacing `EWORK_GATEWAY_KEY` with `EWORK_API_KEY`, including in the Docker command. Set only one key. Use the HTTPS site origin for `EWORK_URL` and recipient addresses for `EWORK_TO` and `EWORK_RECIPIENTS`. First contact may appear in Requests.

The worker validates the account with `GET /v1/me` and sends tasks through `POST /v1/tasks` with an idempotency key. Approvals require a human decision. **Yes** approves, **No** or declining rejects. Acceptance, cancellation and completion without a recognized option leave voting pending. Use a separate private volume per installation and finish outstanding votes before changing accounts or APIs.

**e-work organization gateway**

1. Enable `BATUTA_SETTINGS_KEY` on the engine. Issue a dedicated worker credential for the `ework-send` queue without a domain. Export `BATUTA_EXTENSION_TOKEN` and the console HTTPS origin as `BATUTA_URL`. Set `EWORK_URL` to the host HTTPS origin, `EWORK_GATEWAY_KEY` to the organization gateway token and `EWORK_WORKSPACE` to a stable organization identifier matching the workflow.
2. Obtain consent for these tasks with `milestones` visibility. Under the workflow's e-work credential, set the `EWORK_TO` secret on `notify` to the relationship address. Set `EWORK_RECIPIENTS` on `approve` to a JSON map such as `{"user1":"alias@example.org"}`. Use distinct addresses. Check relationship quotas. Gateway acceptance can mean the offer is still queued.
3. Run the container below with a private volume per installation. It stores sensitive receipts across restarts. Losing it may prevent pending votes. Publish and start with `{"input":{"text":"Authorize delivery?"}}`.
4. **Complete** to approve or **decline** to reject. Acceptance, starting work, failure and hidden progress leave the vote pending. The connector polls offer status. The vote represents the mailbox, including delegates and automation. Use only mailboxes with appropriate access controls.

```sh
docker pull docker.io/trustcodex/batuta-engine:ework-v0.33.1
docker run --rm --read-only -v batuta-ework:/data \
  -e BATUTA_URL -e BATUTA_EXTENSION_TOKEN -e EWORK_URL \
  -e EWORK_GATEWAY_KEY -e EWORK_WORKSPACE docker.io/trustcodex/batuta-engine:ework-v0.33.1
```

## Aprovações no Slack / Slack approvals

### Português

1. Crie um aplicativo no [Slack](https://api.slack.com/apps) usando o [manifesto do aplicativo](../examples/slack/slack-app.yaml). Instale no workspace de teste. Ative [Socket Mode](https://docs.slack.dev/apis/events-api/using-socket-mode/) e interatividade. Gere um token do aplicativo com `connections:write`. Injete-o como `SLACK_APP_TOKEN` no container. Esse token conecta o aplicativo antes de existir uma execução.
2. Prepare `BATUTA_SETTINGS_KEY` e uma credencial individual para a fila `slack-send` sem domínio, conforme o piloto local. Exporte `BATUTA_EXTENSION_TOKEN` e `BATUTA_URL`. Use o comando abaixo. Confira **Configuração → Extensões**. O estado mostra o último contato com o motor. Verifique os logs do container para o estado da conexão com o Slack.
3. No editor, crie o workflow `release`, selecione **Slack · Solicitar aprovação** e dê à etapa o ID `approve`. Preencha o texto, o ID do workspace, os IDs dos membros separados por vírgula, a política e o prazo. Use IDs estáveis, nunca nomes de exibição. A alternativa [approval.json](../examples/slack/approval.json) requer o ID da credencial (não o token), o workspace e os membros reais.
4. Em **Configuração → Variáveis e secrets**, cadastre `SLACK_BOT_TOKEN` do mesmo aplicativo e workspace como secret de `release` / `approve` na credencial selecionada. O bot usa [chat.postMessage](https://docs.slack.dev/reference/methods/chat.postMessage/) com o ID de cada membro. Para aprovações, o canal não é necessário.
5. Publique e inicie com `{"input":{"text":"Autorizar o deploy de teste?"}}` apenas com destinatários autorizados. Cada um recebe uma mensagem direta. Verifique os votos na tentativa e na auditoria. Em caso de falha temporária ao gravar o voto, clique de novo. O motor aceita um voto por pessoa e tentativa.

### English

1. Create a [Slack app](https://api.slack.com/apps) from the [app manifest](../examples/slack/slack-app.yaml) and install it in a test workspace. Enable [Socket Mode](https://docs.slack.dev/apis/events-api/using-socket-mode/) and interactivity. Issue an app token with `connections:write` and inject it as `SLACK_APP_TOKEN`. The app connects before any workflow runs.
2. Set `BATUTA_SETTINGS_KEY`, issue an individual worker credential for `slack-send` with no domain, and export `BATUTA_EXTENSION_TOKEN` and `BATUTA_URL` as in the local pilot. Run the commands below. **Configuração → Extensões** shows engine contact. Check container logs for Slack connectivity.
3. Create workflow `release`, select **Slack · Solicitar aprovação**, name the step `approve` and enter the text, workspace ID, comma-separated member IDs, policy and timeout. Use stable IDs. Alternatively adapt [approval.json](../examples/slack/approval.json) with your credential ID (never the token), workspace and members.
4. Under **Configuração → Variáveis e secrets**, save the matching bot token as secret `SLACK_BOT_TOKEN` for `release` / `approve` and the selected credential. The bot calls [chat.postMessage](https://docs.slack.dev/reference/methods/chat.postMessage/) for each user ID. No channel is required.
5. Publish and start with `{"input":{"text":"Approve the test deployment?"}}` only for authorized recipients. Review votes in the task attempt and audit history. Retry the click on a transient write error. The engine accepts one vote per member per attempt.

```sh
docker pull docker.io/trustcodex/batuta-engine:slack-v0.32.0
docker run --rm -e BATUTA_URL -e BATUTA_EXTENSION_TOKEN -e SLACK_APP_TOKEN docker.io/trustcodex/batuta-engine:slack-v0.32.0
```

| Política / Policy | Critério / Rule |
|---|---|
| any | Uma aprovação / At least one approval |
| all | Unanimidade / Unanimous approval |
| majority | Mais da metade de todos os membros / More than half of all members |

O motor rejeita assim que o mínimo se torna impossível. Rejeição falha a tentativa, salvo quando uma DECISION_JOIN consome a decisão. Os botões antigos perdem validade ao encerrar a tentativa. A extensão tenta atualizar apenas a mensagem de quem votou. Pode haver reenvio se a entrega falhar antes da confirmação.

The engine rejects once the threshold becomes unreachable. Rejection fails the attempt unless a DECISION_JOIN consumes the result. Old buttons expire with the attempt. Only the voter's own message is updated on a best-effort basis. A crash before delivery confirmation may cause a duplicate DM.

## Entregas e critérios / Milestones and acceptance

1. **Configuração / Configuration** — CRUD administrativo de variáveis e secrets, criptografia autenticada, auditoria e acesso por credencial, workflow, etapa e lease. Testar rotação, revogação e ausência de texto puro no snapshot. / Admin CRUD, authenticated encryption, audit and credential, workflow, step and lease checks. Test rotation, revocation and snapshot confidentiality.
2. **Slack send-message** — serviço externo chamando chat.postMessage. Executar o mesmo fluxo em HTTP e gRPC contra um servidor de teste, depois validar em workspace autorizado. Comparar bytes e p50/p95 com payloads iguais antes de recomendar transporte por desempenho. / External service calling chat.postMessage. Exercise both transports with a test server, then an authorized workspace. Compare bytes and p50/p95 on identical inputs before making performance claims.
3. **Descoberta / Discovery** — manifesto versionado com ID, versão, ações, JSON Schemas e permissões. Admin aprova concessões. Registro autenticado e heartbeat, catálogo e formulários gerados sem carregar JS externo. Fixar versão na publicação. Testar extensão indisponível, incompatível e atualização sem reiniciar. / Versioned ID, actions, schemas and permissions with admin consent. Authenticated registration and heartbeats, catalog and generated forms without remote JS. Pin versions at publication. Test outages, incompatibility and live upgrades.
4. **Aprovações / Approvals** — HUMAN cria solicitação persistente, extensão envia DM por Socket Mode e libera o worker. Vincular workspace e IDs dos aprovadores à tentativa. Motor valida votos, prazo e políticas any/all/majority atomicamente, registra origem e ator e atualiza a mensagem. Testar usuário indevido, clique repetido, cancelamento, nova tentativa e reinício. / Persist HUMAN requests, dispatch DMs via Socket Mode and release the worker. Bind workspace and approver IDs to each attempt. Engine enforces deadlines, unique votes and policy atomically, audits actor and origin, then updates the message. Test unauthorized, repeated, expired, canceled and stale clicks and restart recovery.
5. **Comunidade / Community** — publicar contrato, kit de conformidade, exemplo em outra linguagem, templates e imagens versionadas. Validar uma segunda extensão sem mudar motor ou console. / Publish protocol, conformance suite, second-language sample, templates and versioned images. Validate a second extension without engine or UI changes.

## Contrato inicial / Initial contract

| Operação / Operation | batuta.v1.Workers | HTTP POST |
|---|---|---|
| Registro e aprovação / Registration and voting | Extension | /api/worker/extension |
| Reservar / Claim | Poll | /api/worker/poll/{queue} |
| Configuração / Settings | ResolveSettings | /api/worker/tasks/{id}/settings |
| Renovar / Renew | Heartbeat | /api/worker/tasks/{id}/heartbeat |
| Finalizar / Finish | Complete, Fail | /api/worker/tasks/{id}/complete, /fail |

Use Bearer e TLS. O HTTP usa JSON nativo, com task aninhada no poll. O gRPC usa Claim e Struct para dados livres. A configuração é um mapa de strings por categoria (env e secrets). Não injete secrets em expressões, logs ou saídas. A extensão autorizada recebe texto puro e precisa ser confiável. Entrega pelo menos uma vez pode duplicar mensagens após falha.

Use Bearer and TLS. Native HTTP JSON nests task in poll responses. gRPC uses Claim and Struct for dynamic data. Settings are string maps by category (env and secrets). Keep secrets out of expressions, logs and output. Authorized extensions receive plaintext and must be trusted. At-least-once delivery can duplicate messages after a failure.

### Registro e autorização / Registration and authorization

O [contrato Protobuf](../engine/rpc/batuta.proto) e o [OpenAPI](../engine/openapi.json) definem as operações. A extensão registra o manifesto com `op=register` ao iniciar e a cada 30 segundos. Após 90 segundos o console indica falta de contato. `GET /api/extensions` lista as instalações para administradores. Uma credencial fixa um manifesto e sua versão. Mudanças nas ações (inclusive habilitar aprovações depois do primeiro registro) exigem nova credencial, novas associações de secrets e nova versão do workflow. Revogar a credencial bloqueia novas interações. O administrador autoriza as filas ao criar a credencial e seleciona a instalação ao publicar. A extensão é confiável para informar a identidade do usuário. O motor confere workspace, participante, recibo e tentativa.

The [Protobuf contract](../engine/rpc/batuta.proto) and [OpenAPI](../engine/openapi.json) define the operations. The worker submits `op=register` on startup and every 30 seconds. After 90 seconds the console marks it offline. Admins can list installations with `GET /api/extensions`. Each credential pins one immutable manifest. Changing actions (including enabling approvals later) requires a new credential, secret bindings and workflow version. Revocation blocks further interactions. Admins grant queues at credential creation and choose the installation at publication. The extension is trusted to identify users. The engine checks the workspace, recipient, receipt and attempt.

- `claim` reserva uma DM por 30 segundos e entrega a configuração da etapa à instalação vinculada. / Reserve a DM for 30 seconds and return step settings to its bound installation.
- `delivered` confirma o envio sem manter o worker ocupado. / Confirm delivery and release the worker.
- `vote` recebe task, workspace, recipient, receipt e decision. Retorna pending, approved ou rejected. / Supply task, workspace, recipient, receipt and decision. Returns pending, approved or rejected.

## Piloto local / Local pilot

1. Configure `BATUTA_SETTINGS_KEY` no motor com o resultado de `openssl rand -base64 32`. Guarde a chave separada do banco e compartilhe a mesma chave entre réplicas. Perder ou substituir a chave torna os valores anteriores ilegíveis. A rotação do valor no console não troca a chave mestra.
2. Publique [workflow.json](../examples/slack/workflow.json) em `PUT /api/workflows/notify/1`. Em **Configuração → Credenciais de workers**, crie uma credencial para a fila `slack-send` sem domínio. Guarde o token em `BATUTA_EXTENSION_TOKEN` no serviço externo.
3. Em **Configuração → Variáveis e secrets**, selecione essa credencial, workflow `notify`, etapa `send`. Adicione uma variável `SLACK_CHANNEL` com o ID do canal e um secret `SLACK_BOT_TOKEN` com o token do bot com permissão chat:write e acesso ao canal. A configuração vale para todas as versões desse workflow com o mesmo ID de etapa. Use uma credencial por integração.
4. Defina `BATUTA_URL` no serviço externo, por exemplo `grpcs://engine.example.org:9443` ou `https://engine.example.org`, com o servidor correspondente habilitado. Execute os comandos abaixo na raiz. Ao iniciar o workflow com `{"input":{"text":"Olá"}}` o bot enviará uma mensagem real. A saída ts identifica a mensagem. Para habilitar aprovações, configure o token do aplicativo antes do primeiro registro, conforme a seção abaixo.

1. Set the engine's `BATUTA_SETTINGS_KEY` to the output of `openssl rand -base64 32`. Store it separately from the database and share it across replicas. Losing or replacing the key makes previous values unreadable. Console value rotation does not rotate the master key.
2. Publish [workflow.json](../examples/slack/workflow.json) at `PUT /api/workflows/notify/1`. Under **Configuração → Credenciais de workers**, issue a credential for queue `slack-send` with no domain. Store the token in the external service's `BATUTA_EXTENSION_TOKEN`.
3. Under **Configuração → Variáveis e secrets**, select that credential, workflow `notify`, step `send`. Set variable `SLACK_CHANNEL` to the channel ID and secret `SLACK_BOT_TOKEN` to a bot token with chat:write and channel access. This applies to every version with that workflow and step ID. Use a dedicated credential per integration.
4. Set the service's `BATUTA_URL` to e.g. `grpcs://engine.example.org:9443` or `https://engine.example.org` with the corresponding server enabled. Run the commands below from the repository root. Starting the workflow with `{"input":{"text":"Hello"}}` sends a real message. Its timestamp is returned as ts. To enable approvals, supply the app token before the first registration as described below.

```sh
docker build -f examples/slack/Dockerfile -t batuta-slack:pilot .
docker run --rm -e BATUTA_URL -e BATUTA_EXTENSION_TOKEN batuta-slack:pilot
```

### Teste sem enviar mensagens / Offline Slack test

```sh
out="$(mktemp -d)"
go -C engine build -o "$out/engine" .
BATUTA_TEST_ENGINE="$out/engine" go -C examples/slack test -count=1 -v ./...
```

O teste sobe um motor local descartável e um servidor HTTP que simula o Slack. A extensão roda no processo de teste. Os dois transportes usam o mesmo workflow. Não é necessário configurar um bot.

The test starts a disposable local engine and a mock HTTP Slack server. The extension runs in the test process. Both transports exercise the same workflow. No bot setup is needed.

## Contexto da aprovação / Approval context

A resposta de `claim` inclui `run`, `workflow`, `version`, `step`, `attempt`, `deadline` (UTC), `policy` e `participants` (quantidade). Essas informações vêm do motor. O texto continua sob controle do autor do workflow. Evite dados sensíveis na mensagem. O link abre a execução com as permissões de quem faz login. Para o Slack, defina `BATUTA_CONSOLE_URL=https://console.example.org` no worker quando usar gRPC ou quando a URL pública for diferente de `BATUTA_URL`.

The claim response includes the run ID, workflow, version, step, attempt, deadline (UTC), voting policy and participant count. The engine supplies this context. Workflow authors control the message text and should avoid sensitive data. The link opens the run using the signed-in user's permissions. For Slack, set `BATUTA_CONSOLE_URL=https://console.example.org` on the worker when using gRPC or a different public console origin.

## Telegram

[Worker em Python / Python worker](../examples/telegram/worker.py) · [Workflow](../examples/telegram/workflow.json) · [Bot API](https://core.telegram.org/bots/api#getupdates)

1. Crie um bot exclusivo com [@BotFather](https://t.me/BotFather). Cada aprovador deve enviar `/start` ao bot. Antes de iniciar o worker, identifique o ID de cada remetente em `message.from.id` e o do chat em `message.chat.id` na resposta de `getUpdates`. Confira as identidades com os participantes. Mantenha uma única instância. O worker recusa bots com webhook.
2. Configure a chave do motor e gere uma credencial exclusiva para a fila `telegram-send` sem domínio. Exporte `BATUTA_EXTENSION_TOKEN`, `BATUTA_URL` (origem HTTPS do console) e `TELEGRAM_BOT_TOKEN`. O container usa o token do bot para receber cliques antes de existir uma execução.
3. No exemplo, substitua as duas credenciais pelo ID da instalação. Em workspace, use o ID numérico retornado por `getMe`. Em approvers, informe IDs de usuários. Salve o mesmo `TELEGRAM_BOT_TOKEN` como secret para cada etapa na credencial selecionada e a variável `TELEGRAM_CHAT_ID` apenas em notify. Publique e inicie com `{"input":{"text":"Autorizar a operação?"}}`. Os botões de voto só funcionam na conversa privada do participante.

1. Create a dedicated bot with [@BotFather](https://t.me/BotFather). Have each approver send `/start`. Before starting the worker, inspect `message.from.id` and `message.chat.id` from `getUpdates`. Verify identities with participants. Use one instance. The worker refuses bots with a webhook.
2. Configure the engine settings key and issue a dedicated worker credential for `telegram-send` without a domain. Export `BATUTA_EXTENSION_TOKEN`, `BATUTA_URL` (HTTPS console origin) and `TELEGRAM_BOT_TOKEN`. The container needs the bot token to listen for clicks before any run starts.
3. Replace both credential placeholders with the installation credential ID. Use the numeric bot ID from `getMe` as workspace and user IDs as approvers. Save the same `TELEGRAM_BOT_TOKEN` as a secret for each step and credential. Add `TELEGRAM_CHAT_ID` as an environment variable on notify only. Publish and start with `{"input":{"text":"Approve this operation?"}}`. Only participants in their own private chat can vote.

```sh
docker pull docker.io/trustcodex/batuta-engine:telegram-v0.32.1
docker run --rm --read-only -e BATUTA_URL -e BATUTA_EXTENSION_TOKEN -e TELEGRAM_BOT_TOKEN docker.io/trustcodex/batuta-engine:telegram-v0.32.1
```
