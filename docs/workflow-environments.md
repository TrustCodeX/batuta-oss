# Ambientes de workflow · Workflow environments

## Português

Cada versão tem seu ambiente. **Desenvolvimento** e **Sandbox** executam de verdade. **Simular** continua isolado e usa resultados simulados. A versão atual de **Produção** é a de maior número entre as promovidas. Uma publicação de teste pode ter um número maior sem mudar o destino dos disparos sem versão.

### Catálogo

Em **Workflows**, pesquise um projeto na lateral ou escolha-o no seletor em telas estreitas. A busca principal aceita nome, descrição e projeto. Cada linha mostra a versão ativa mais recente de cada ambiente. Clique no número para abrir a versão exata. O cadeado identifica a produção atual. O filtro por ambiente mantém as outras colunas para comparação. **Voltar à lista** recupera a seleção, a busca e a página. **Visão geral** reúne indicadores e execuções recentes.

`GET /api/workflow-catalog?project=shop&environment=dev&q=pedido&limit=25&offset=0` retorna `items`, `total`, `limit` e `offset`. Cada item contém `name`, `project` e `versions` com os números disponíveis em `dev`, `sandbox`, `production` e `legacy` (sem classificação). Use `project=-` para filtrar os sem projeto e `archived=true` para obter uma linha por versão com `version` e `environment`. A paginação padrão é de 50 registros, com máximo de 200. O console usa 25. `GET /api/project-summaries?workflow=pedido` traz a contagem de nomes por projeto, incluindo arquivados, e marca o projeto do workflow. As rotas de listagem anteriores continuam disponíveis.

### Da primeira publicação à produção

1. Atualize **todas as réplicas do motor e o console** antes de classificar versões, cadastrar desenvolvedores ou emitir credenciais de teste. Versões antigas do motor desconhecem essas restrições. Evite voltar a uma versão antiga com esses dados já ativos.
2. Configure as integrações de cada ambiente. Em **Configuração → Credenciais de workers**, emita uma credencial por ambiente, mesmo quando fila e domínio são iguais. Instale as extensões separadamente. Associe variáveis e secrets à credencial do ambiente.
3. Atribua o papel **Desenvolvedor** a uma conta local ou configure `BATUTA_OIDC_DEVELOPER_GROUPS`. O papel inclui as leituras de Consulta, publicação, importação, simulação, testes de etapa, início e arquivamento em dev e sandbox. Apenas administradores promovem, excluem ou ajustam configurações globais. No OIDC a prioridade é administrador, desenvolvedor e consulta.
4. Em **Workflows**, escolha **Novo workflow** ou crie uma versão no construtor ou por JSON. O padrão do console é desenvolvimento. Inicie uma execução e verifique os resultados no ambiente escolhido. Para agendar uma versão de teste ou criar um gatilho para ela, indique seu número.
5. Após os testes, o administrador abre **Promover para produção**, confere as instalações de destino, digita o nome e confirma que testou a versão. Os testes podem ter ocorrido fora do Batuta. O motor registra a declaração em `workflow.promote`, com autor, origem, destino e versão de produção anterior. A operação não inicia uma execução.
6. Para voltar a uma versão de produção anterior, abra-a no histórico e escolha **Restaurar em produção**. O motor cria outra versão com aquela definição. As execuções em andamento conservam sua cópia e os disparos fixados em uma versão continuam nela.

### Proteção e compatibilidade

- Uma promoção copia a definição armazenada e os schemas já resolvidos para o próximo número disponível. A versão de origem continua no seu ambiente. As versões de produção, inclusive anteriores, ficam protegidas contra sobrescrita, arquivamento e exclusão. A API compatível também respeita a proteção. Mudanças de projeto e limite de concorrência exigem `confirmProductionVersion` com o número atual. O limite se aplica separadamente a cada ambiente.
- Versões preexistentes aparecem como **Sem classificação** e mantêm as integrações e o roteamento anteriores. Para proteger uma em uso, faça a primeira promoção diretamente nela. O número é mantido e ela passa a receber os disparos sem versão. Escolha com cuidado se houver mais de uma versão antiga.
- Enquanto um nome não usar ambientes, a API administrativa sem `environment` mantém o comportamento legado. Para adotar ambientes, envie `"environment":"dev"` ou `"environment":"sandbox"` na publicação. Depois da adoção, omitir o campo em uma nova versão publica em dev. O papel Desenvolvedor sempre precisa indicar o ambiente. A publicação direta em produção é recusada.
- Chamadas sem versão, agendamentos e gatilhos com versão zero usam a produção atual ou, antes da primeira promoção, a última versão ativa sem classificação. Se só houver dev ou sandbox, informe uma versão. Subworkflows e fluxos de falha procuram versões do ambiente da execução. Prefira versão zero para dependências que devem acompanhar a promoção. Uma referência fixa a uma versão de outro ambiente falha.
- O isolamento cobre execução e credenciais de integração. As permissões de leitura de Consulta abrangem todos os ambientes. A instalação ainda compartilha banco, nomes de projetos e filas, políticas e pausas de fila, notificações de disponibilidade e recursos de computação. Para separar também os dados visíveis aos usuários, use instalações distintas.

### Configuração das integrações

| Recurso | Desenvolvimento | Sandbox | Produção e legado |
| --- | --- | --- | --- |
| Campo `environment` | `dev` | `sandbox` | `production` ou ausente no legado |
| Origens HTTP | `BATUTA_DEV_HTTP_ORIGINS` | `BATUTA_SANDBOX_HTTP_ORIGINS` | `BATUTA_HTTP_ORIGINS` |
| Credenciais HTTP | `BATUTA_DEV_HTTP_CREDENTIALS` | `BATUTA_SANDBOX_HTTP_CREDENTIALS` | `BATUTA_HTTP_CREDENTIALS` |
| Infisical, NATS e Kafka | `BATUTA_DEV_…` | `BATUTA_SANDBOX_…` | `BATUTA_…` |

Use os sufixos existentes, por exemplo `NATS_URL`, `KAFKA_TOPICS` e `INFISICAL_TOKEN`. Configure as mesmas variáveis em todas as réplicas. Defina credenciais, origens, tópicos, streams e grupos de consumo distintos. Uma integração não configurada em dev ou sandbox fica indisponível ali. As URLs e os dados literais da definição são preservados. Use `${workflow.environment}` em campos de entrada, como `https://${workflow.environment}.example.test/pedidos`, e autorize a origem correta por ambiente. Nunca coloque tokens na definição.

Os tokens antigos de worker, o token compartilhado e os clientes de workflow e aprovação atendem produção e legado. Workers de teste precisam de uma credencial do ambiente. Extensões precisam de uma instalação compatível no destino. Confira também workspace, aprovadores e demais valores literais. Eventos internos, webhooks, handlers e esperas por evento respeitam o ambiente. O ambiente de um webhook é fixo. Para outro ambiente, crie outro webhook. Em NATS e Kafka, o conector de ingresso define o ambiente.

### Exemplo de API · API example

`GET /api/workflows/orders/versions` → `productionVersion`. Use `0` na primeira promoção. / Use `0` for the first promotion.

`POST /api/workflows/orders/7/promote`

```json
{
  "confirmName": "orders",
  "tested": true,
  "expectedProductionVersion": 4,
  "extensionCredentials": { "sourceInstallationId": "productionInstallationId" }
}
```

Omita `extensionCredentials` se não houver extensões. Se outra promoção ocorrer antes da confirmação, a API retorna 409. Releia as versões e confira o destino antes de repetir. / Omit `extensionCredentials` when there are no extensions. If another promotion wins the race, the API returns 409. Refresh the versions and review the destination before retrying.

## English

A workflow version belongs to one environment. Development and sandbox support real executions. Simulation still uses mocks. The highest promoted version is the production default, even when a newer test version exists.

### Catalog

In **Workflows**, search the project sidebar or use the project picker on narrow screens. Search by workflow name, description or project. Each row shows the latest active version per environment. Select a version number to open it. The lock marks current production. Environment filters keep the other columns visible for comparison. **Voltar à lista** restores the selection, search and page. **Visão geral** contains metrics and recent runs.

`GET /api/workflow-catalog?project=shop&environment=dev&q=order&limit=25&offset=0` returns `items`, `total`, `limit` and `offset`. Each item contains `name`, `project` and a `versions` map with available numbers for `dev`, `sandbox`, `production` and `legacy` (unclassified). Use `project=-` for unassigned workflows and `archived=true` to list archived versions individually with `version` and `environment`. Pages default to 50 items and allow up to 200. The console requests 25. `GET /api/project-summaries?workflow=order` counts workflow names per project, including archived ones, and marks the selected workflow's project. Existing list endpoints remain available.

### Publish, promote and restore

1. Upgrade **every engine replica and the console** before classifying versions, issuing test credentials or assigning the developer role. Older engines do not enforce these rules. Avoid downgrading with these records in use.
2. Configure each environment separately using the table above. Issue a dedicated worker credential per environment, even for identical queue and domain names. Install extensions separately and bind variables and secrets to the corresponding credential.
3. Assign the local `developer` role or set `BATUTA_OIDC_DEVELOPER_GROUPS`. Developers have viewer read access and can publish, import, simulate, test steps, start and archive development and sandbox versions. Promotion, deletion and global configuration require an administrator. OIDC checks admin, developer and viewer in that order.
4. Create or edit a workflow. The console defaults to development. Publish with `environment` set to `dev` or `sandbox`, start a run and check the result. Pin a test schedule or trigger to its exact version.
5. After testing, an administrator selects **Promover para produção**, reviews destination installations, types the name and confirms testing. External testing is sufficient. The `workflow.promote` audit entry records the attestation, actor, source, destination and previous production version. Promotion does not start a run.
6. To roll back, open a previous production version and choose **Restaurar em produção**. This creates another protected version. In-flight runs keep their snapshot and pinned callers keep their original version.

### Migration and isolation

Promotion copies the stored definition and pinned schemas into the next available version, preserving the original environment. All production versions are protected against overwrite, archive and deletion, including through Conductor compatibility routes. Project and concurrency changes require the current `confirmProductionVersion`. The same concurrency limit applies independently in each environment.

Existing unclassified versions keep their original integrations. The first promotion of an unclassified version protects it in place and makes it the default. Review which version to select before adopting. Admin publishers that omit `environment` retain legacy behavior until the workflow uses environments. Subsequent omissions default to dev. Developers must specify dev or sandbox. Direct production publication is rejected.

Versionless starts and version-zero schedules and triggers use the current production version or the latest active unclassified version before adoption. They never select dev or sandbox. Child and failure workflows resolve inside the parent environment. Prefer version zero for dependencies that should follow promotions. Pinned references to a different environment fail.

Use the existing connector suffixes with the prefixes in the table above on every replica. Supply distinct HTTP origins, credentials, broker topics, streams and consumer groups. Missing test configuration never falls back to production. Literal URLs, workspaces and approvers are preserved. Review them before promoting. Use `${workflow.environment}` in step inputs for environment-specific targets. Keep tokens out of workflow JSON.

Existing and shared worker tokens, workflow clients and approval clients serve production and legacy versions. Test workers need credentials in their own environment. Select compatible production installations for extensions during promotion. Internal events, event waits, webhooks and handlers respect the environment. Webhook environments are fixed. Broker ingress derives the environment from its connector.

Viewer access spans all environments. The database, project and queue names, queue policies and pauses, availability notifications and computing resources remain shared. Use separate installations when users must also have separate data visibility.
