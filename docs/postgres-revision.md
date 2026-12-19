# PostgreSQL revision locks · Travas da revisão

## English

The engine exposes revision timing through its existing Prometheus endpoint.
Each engine reports its own observations. The labels identify a code operation,
a data scope and the requested row lock. Handler names may change across releases.
A shared claim can delay an exclusive writer. A shared transaction can also wait
to publish its revision while another publisher commits.

- `batuta_revision_transactions_total` counts attempts by outcome. When an independent
  loader defers to a broader transaction, a successful rollback is labeled
  `fallback`. The second attempt reports its own outcome. Earlier versions
  grouped both fallbacks and no-op replays under `rolled_back`. A failed commit can have an
  unknown outcome. An already closed transaction may have timed out.
- `batuta_revision_reloads_total` counts reloads after a competing revision change.
- `batuta_revision_phase_seconds` measures the phases below. Failed snapshot preparation uses
  `mode="none"` and `outcome="prepare_error"` without a wait or hold sample.
  Empty retention sweeps are excluded.

The engine logs the operation, scope, mode, PostgreSQL backend PID, outcome and
phase durations after finalization when preparation, wait or hold individually
reaches 100 ms. Correlate the PID and timestamp with a live database sample.
The PID can be reused and is zero when the lock query fails before returning it.
Logs omit payloads, credentials and resource identifiers.

## Português

Cada motor expõe as medições no endpoint Prometheus existente. Os rótulos
identificam a operação no código, o conjunto de dados e a trava solicitada.
Nomes de funções podem mudar entre versões. Uma transação compartilhada pode
atrasar uma escrita exclusiva ou aguardar outra publicação da revisão.

- `batuta_revision_transactions_total` conta tentativas por resultado. Quando o motor precisa
  ampliar o escopo, a reversão bem-sucedida da tentativa independente recebe
  `fallback`. A segunda tentativa registra o próprio resultado. Versões anteriores
  agrupavam esses casos e repetições sem alterações em `rolled_back`. Uma falha no commit
  pode ter resultado desconhecido. O encerramento antecipado pode indicar timeout.
- `batuta_revision_reloads_total` conta releituras após alteração concorrente da revisão.
- `batuta_revision_phase_seconds` mede as fases abaixo. Falhas na preparação
  do estado usam `mode="none"` e `outcome="prepare_error"`, sem amostra de espera
  ou posse da trava. Retenções sem candidatos ficam fora da contagem.

Quando a preparação, a espera ou a posse da trava atinge 100 ms individualmente,
o log após a finalização inclui operação, escopo, modo, PID do PostgreSQL,
resultado e durações. Cruze horário e PID com uma amostra do banco. O PID pode
ser reutilizado e vale zero se a consulta de aquisição falhar antes de retorná-lo.
Os logs omitem dados da requisição, credenciais e identificadores de recursos.

## Phases · Fases

| Phase | English | Português |
| --- | --- | --- |
| prepare | After BEGIN until the lock request | Após BEGIN até solicitar a trava |
| wait | Lock query including the round trip, even on failure | Consulta de aquisição com ida e volta, inclusive em falhas |
| hold | Successful lock response through finalization | Da resposta de aquisição até o fim da transação |
| reload | Rebuild a stale snapshot under lock | Releitura sob trava após conflito |
| work | Mutation and storage work | Mutação e persistência |
| callback | Snapshot mutation within work | Mutação do estado dentro de work |
| persist | Remaining snapshot work including encoding and diff | Restante de work, incluindo serialização e comparação |
| publish | Revision update, including audit for independent writes | Atualização da revisão, incluindo auditoria nas escritas independentes |
| finalize | Commit or rollback call | Chamada de commit ou rollback |

Client timings approximate database lock duration. For successful acquisition,
hold includes reload, work, publish and finalize. Callback and persist subdivide
work only on snapshot mutations. Pool and local mutex waits precede prepare.

Os tempos no cliente aproximam a duração da trava no banco. Após a aquisição,
hold inclui reload, work, publish e finalize. Callback e persist subdividem
work apenas nas mutações por snapshot. A espera pelo pool e pelo mutex local
antecede prepare.

## PromQL

Exclusive hold seconds per second by operation · Segundos sob trava exclusiva por segundo e operação

```promql
topk(10, sum by (operation, scope) (
  rate(batuta_revision_phase_seconds_sum{phase="hold",mode="update"}[5m])
))
```

P95 acquisition latency in seconds · P95 da aquisição em segundos

```promql
histogram_quantile(0.95, sum by (le, operation, mode) (
  rate(batuta_revision_phase_seconds_bucket{phase="wait"}[5m])
))
```

## Task writes · Escritas de tarefas

Conductor logs use `conductor_log` and task updates use `conductor_update`.
Both lock the canonical run row. Independent root workflows can advance under
`key_share`. An update requiring other workflows first releases the shared lock,
then reevaluates the task against the execution snapshot under `update`. This
fallback can produce two observations for one request. The callback runs once.
Extension registration refreshes use `extension_register` and lock the installation
row. The first registration still requires the exclusive revision lock.

PostgreSQL builds the GIN index `batuta_task_ids_v1` concurrently during startup.
Allow time and disk space for this build before the upgraded replica becomes
ready. This index covers historical attempts as well as current tasks.

Os logs do Conductor usam o escopo `conductor_log` e as atualizações de tarefas
usam `conductor_update`. Ambos travam a linha da execução. Workflows raiz
independentes podem avançar com `key_share`. Se houver dependências, o motor
libera a trava compartilhada e reavalia a tarefa no conjunto de execuções sob
`update`. Assim, uma requisição pode gerar duas observações e executar a
alteração uma única vez. A renovação de uma extensão usa `extension_register`
e trava a linha da instalação. O primeiro registro ainda exige a trava exclusiva.

O PostgreSQL cria o índice GIN `batuta_task_ids_v1` de forma concorrente na
inicialização. Reserve tempo e espaço antes de colocar a réplica em serviço.
O índice cobre as tentativas históricas e as tarefas atuais.

## Worker presence · Presença de workers

PostgreSQL stores the last poll in the existing `workers` records. Every
queue, domain and worker combination has its own ten-second renewal window.
A presence write no longer locks or increments `batuta_revision`. For scoped
tokens the write checks the credential validated by the poll against the
current row, locking that row against revocation. A lease still requires a
separate authorized claim. A recent poll does not imply a successful claim.

Worker and queue views, the overview, Conductor poll data and Prometheus
refresh presence even on a revision cache hit. During a rolling upgrade,
older replicas may show stale presence until the next revision. No schema
migration or data copy is required. Use `batuta_worker_presence_seconds` for
renewal attempts, including errors and concurrent attempts suppressed by
the ten-second window. Older replicas report `worker_renew` under revision
metrics. Neither series counts unique workers.

O PostgreSQL mantém o último poll nos registros existentes de `workers`.
Cada combinação de fila, domínio e worker tem sua própria janela de dez
segundos. A renovação deixa de travar ou incrementar `batuta_revision`.
Para tokens restritos, a gravação confere a credencial validada no poll
e bloqueia sua linha contra revogação concorrente. A reserva de uma tarefa
continua exigindo autorização separada. Um poll recente pode ter retornado vazio.

As consultas de workers e filas, a visão geral, os dados de poll do Conductor
e o Prometheus atualizam a presença mesmo quando a revisão está em cache.
Durante a troca de versões, réplicas antigas podem mostrar a presença anterior
até a próxima revisão. A atualização dispensa migração e cópia de dados.
O histograma `batuta_worker_presence_seconds` mede tentativas, incluindo
erros e concorrentes que a janela de dez segundos impediu de gravar.
Réplicas antigas registram `worker_renew` nas métricas de revisão.
Nenhuma das duas séries conta workers únicos.

## Bursts · Rajadas

Each engine can reuse all eight PostgreSQL connections for up to five idle
minutes. The pool still opens them on demand. Budget up to eight connections
per replica even after a burst. A fresh independent start inserts the run and
optional idempotency key directly. The audit, cache invalidation and queue projection
remain in the same transaction. Replays keep the existing lookup and conflict
checks. Workflows with admission policies still use the scheduler.

Cada motor pode reutilizar suas oito conexões PostgreSQL por até cinco minutos
de ociosidade. As conexões são abertas sob demanda. Reserve até oito por
réplica mesmo após uma rajada. Um início independente novo grava a execução
e a chave opcional de idempotência diretamente. A auditoria, a invalidação do cache e a
projeção da fila integram a mesma transação. Repetições preservam a consulta
e a verificação de conflito. Workflows com políticas de admissão continuam
usando o agendador.

## Granular run invalidation · Invalidação granular de execuções

Every upgraded PostgreSQL engine reads the global revision and 64 transactional
run generations in one snapshot. A global change still reloads the projection.
When only generations change, the engine replaces the active runs in those
partitions and preserves the others. A completion can remove a run from the
cache even when the reader missed intermediate claims. Queue watchers compare
the old and new projections. No notification delivery or wall clock is required
for correctness.

Set `BATUTA_GRANULAR_RUNS=true` **only after every reader and writer has been
upgraded**. The default continues publishing global revisions. During enablement,
upgraded replicas can use either write mode. Before downgrading any engine,
disable granular writes everywhere and drain in-flight requests. Older engines
cannot detect changes to run generations.

In granular mode the queue claim and independent native and Conductor settlement
paths increment the affected partitions in the same transaction as the lease,
queue projection and run. Batch claims lock partitions in order. Metrics report
`mode="run_shard"`. These transactions take a mutually compatible ROW EXCLUSIVE
table lock on batuta_run_epoch before touching a run. A full snapshot writer or
retention operation uses SHARE on that table after taking the global writer
lock. A prepared writer rechecks the generations before applying its callback.
Independent starts publish a run generation. Their audit entries lock the
audit size row before eviction and insertion, with a fresh snapshot after
waiting. The counter remains serialized to enforce the 5,000 entry limit.
The scheduler can advance up to 64 due independent roots per pass. It locks
the canonical rows with SKIP LOCKED and rechecks eligibility. Due schedules,
admissions, dependent transitions and fallback paths use the global revision.
Upgrade every engine before enabling this behavior. Older schema installers
can replace the audit function. Disable granular writes before a downgrade.

Cada motor PostgreSQL atualizado lê a revisão global e 64 contadores de versão
na mesma consulta. Uma mudança global recarrega a projeção. Quando mudam
apenas os contadores, o motor substitui as execuções ativas das partições
alteradas e mantém as demais. A conclusão pode retirar a execução do cache
mesmo se o leitor não viu a reserva. Os observadores de fila comparam as duas
projeções. A consistência independe da entrega de notificações e do relógio.

Ative `BATUTA_GRANULAR_RUNS=true` **depois de atualizar todos os leitores e
escritores**. Por padrão, as escritas continuam publicando a revisão global.
Motores atualizados podem usar modos diferentes durante a ativação. Antes de
voltar qualquer motor à versão anterior, desative a escrita granular em todos
e aguarde o fim das requisições em curso. Motores antigos não leem os contadores.

As reservas e as conclusões independentes nativas e do Conductor incrementam
as partições afetadas na transação da tarefa, da fila e da execução. Lotes
travam as partições em ordem. As métricas usam `mode="run_shard"`. Essas
escritas usam ROW EXCLUSIVE na tabela batuta_run_epoch, compatível com outras
escritas desse tipo. Operações de retenção e de estado completo usam SHARE
nessa tabela depois da trava global. Escritas preparadas conferem os contadores
novamente antes de aplicar a alteração. Inícios independentes incrementam
a versão da partição da execução. A auditoria trava a linha do contador antes
de descartar entradas antigas e inserir novas, com uma leitura atualizada após
a espera. O contador continua serializado para garantir o limite de 5.000.
O agendador pode avançar até 64 raízes independentes vencidas por ciclo.
Ele trava as linhas com SKIP LOCKED e confere a elegibilidade novamente.
Agendamentos vencidos, admissões e transições dependentes continuam usando
a revisão global. Atualize todos os motores antes de ativar esse comportamento.
Instaladores antigos podem substituir a função de auditoria. Desative as
escritas granulares antes de voltar a uma versão anterior.

## Batched audit retention · Retenção da auditoria em lotes

Upgrade **all** engines before setting both `BATUTA_GRANULAR_RUNS=true` and
`BATUTA_BATCHED_AUDIT=true`. The latter defaults to false. Independent starts
insert their audit row in the same transaction as the run. They neither take
the eviction lock nor modify the synchronous audit counter. The counter
tracks only rows written by the synchronous path. Once batching has been
enabled, synchronous eviction considers both kinds of rows.

API and snapshot readers select the latest 5,000 entries by UTC timestamp and
ID before applying filters. Each enabled replica attempts cleanup every second.
A nonblocking advisory lock permits one cleaner at a time. Each transaction
deletes up to 2,048 surplus entries. Physical storage can exceed 5,000 rows
between passes or during overload. Check cleanup errors and physical counts.
Keep a cleaner running until surplus rows have drained. For a rollback, keep
the upgraded schema and binaries, disable batched writes after drainage and
verify the physical count. Older installers replace the trigger and cannot
maintain the mixed counter. Do not downgrade binaries against mixed data.

The authenticated `/metrics?scope=transactions` endpoint skips history scans.
The `commit` phase of `batuta_revision_phase_seconds` measures successful
client-side commits, including network and scheduling time. It overlaps
`finalize`. Do not add the two phases.

Atualize **todos** os motores antes de ativar `BATUTA_GRANULAR_RUNS=true` e
`BATUTA_BATCHED_AUDIT=true`. A segunda opção vem desativada. Inícios
independentes gravam a auditoria na mesma transação da execução, sem disputar
a trava de remoção ou atualizar o contador do caminho síncrono. O contador
abrange apenas as linhas síncronas. Após a primeira ativação, a remoção
síncrona considera os dois tipos de registro.

A API e os snapshots selecionam as 5.000 entradas mais recentes por horário
UTC e ID antes dos filtros. Cada réplica habilitada tenta limpar o excedente a
cada segundo. Uma trava consultiva sem espera permite um limpador por vez.
Cada transação exclui até 2.048 entradas excedentes. A quantidade física pode
ultrapassar 5.000 entre ciclos ou sob sobrecarga. Monitore os erros de limpeza
e a contagem física. Para reverter, mantenha os motores e o esquema atualizados,
aguarde a drenagem do excedente, desative a escrita em lotes e confira a
contagem física. Instaladores antigos substituem o gatilho e não mantêm o
contador misto. Evite voltar a binários antigos com dados mistos.

A rota autenticada `/metrics?scope=transactions` dispensa consultas ao
histórico. A fase `commit` de `batuta_revision_phase_seconds` mede commits
bem-sucedidos vistos pelo cliente, incluindo rede e escalonamento. Seu tempo já
está incluído em `finalize`.

## Worker batches · Lotes de workers

After upgrading all replicas, set `BATUTA_GRANULAR_RUNS=true` and
`BATUTA_WORKER_BATCHES=true` to combine compatible requests per engine.
Batching defaults to off and is independent of batched audit cleanup.
A collector admits at most 20 requests over a 3 ms collection window.
The total response time also includes database and connection waits.

Nonblocking, single-task native polls share a claim only within the same
queue, domain, notification mode and authorization. Each worker retains
its own presence, assignment and lease. Polls with queue limits use the
scheduler. Long polling, legacy polls and explicit multi-task requests
keep their existing behavior.

Native completion and failure requests for independent worker tasks can
share a transaction. The engine locks canonical runs in key order and
checks each attempt separately. Invalid leases return individual errors.
Additional attempts on the same run, historical receipts and dependent
runs follow the individual path. A storage failure aborts the whole
transaction. Workers should retry the same result after an ambiguous
response. Neither transport nor payload format changes.

Após atualizar todas as réplicas, ative `BATUTA_GRANULAR_RUNS=true` e
`BATUTA_WORKER_BATCHES=true` para agrupar requisições compatíveis em cada
motor. Os lotes vêm desativados e independem da limpeza da auditoria.
Cada grupo reúne até 20 pedidos em uma janela de 3 ms. O tempo de resposta
também inclui a espera por conexão e banco de dados.

Reservas nativas individuais sem espera compartilham uma transação se
tiverem a mesma fila, domínio, modo de notificação e autorização. Cada
worker mantém sua presença, atribuição e lease. Filas com limites usam
o agendador. Consultas com espera, legadas e pedidos explícitos de várias
tarefas mantêm o comportamento anterior.

Conclusões e falhas nativas de tarefas independentes podem compartilhar
uma transação. O motor trava as execuções na ordem das chaves e valida
cada tentativa separadamente. Leases inválidas recebem erros individuais.
Outras tentativas da mesma execução, recibos históricos e execuções com
dependências seguem o caminho individual. Uma falha de armazenamento
cancela toda a transação. Após uma resposta ambígua, o worker deve repetir
o mesmo resultado. O transporte e o formato das mensagens são preservados.

## Independent start batches · Inícios em lote

With PostgreSQL, set `BATUTA_START_BATCHES=true`, `BATUTA_GRANULAR_RUNS=true`
and `BATUTA_BATCHED_AUDIT=true` on upgraded engines. The first switch defaults
to off. Each replica collects up to 20 independent starts of the same workflow
and requested version over 12 ms. With `BATUTA_WORKER_BATCHES=true`, claim and
settlement windows become 8 ms. Ready notifications can have up to four
acknowledgements in flight per route. These windows add latency at low traffic.
Keep the default if individual response time matters more than throughput.

Each request retains its input validation, identity and audit policy. The
transaction locks idempotency keys in advisory ID order, checks for replays in
a fresh snapshot, writes new runs, keys and audit records together, and advances
the affected cache generations before commit. Duplicate keys, replays and
unsupported workflows take the existing individual path. A commit error can
have an unknown outcome. Retry with the original key and input. Set
`BATUTA_START_BATCHES=false` to revert this optimization without schema changes.

No PostgreSQL, habilite `BATUTA_START_BATCHES=true`, `BATUTA_GRANULAR_RUNS=true`
e `BATUTA_BATCHED_AUDIT=true` nos motores atualizados. A primeira opção vem
desligada. Cada réplica reúne até 20 inícios independentes do mesmo workflow
e versão solicitada por até 12 ms. Com `BATUTA_WORKER_BATCHES=true`, as janelas
de reserva e conclusão passam a 8 ms. Cada rota pode aguardar até quatro
confirmações simultâneas de avisos. Em baixo volume, essas janelas acrescentam
latência. Mantenha o padrão quando o tempo de resposta individual for prioritário.

Cada pedido mantém a validação da entrada, a identidade e a política de
auditoria. A transação bloqueia as chaves em ordem de identificador de trava,
consulta novamente o banco após a espera, grava execuções, chaves e auditoria
juntas e invalida o cache afetado antes do commit. Chaves repetidas, reenvios
e fluxos incompatíveis seguem o caminho individual. Se o resultado do commit
for incerto, repita com a mesma chave e entrada. Para desfazer a otimização,
use `BATUTA_START_BATCHES=false`. A estrutura do banco permanece igual.
