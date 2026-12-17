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
