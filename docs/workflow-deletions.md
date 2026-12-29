# Exclusão de versões · Workflow version deletion

## Português

Versões promovidas para produção são protegidas contra exclusão.

Na página **Workflows**, ative **Arquivadas**, filtre por projeto, nome ou ambiente e
marque as versões desejadas. Escolha **Excluir selecionadas**. Confira os nomes e números no diálogo antes
de confirmar. **Selecionar arquivadas visíveis** seleciona as versões
elegíveis da página atual. Mudar a página ou o filtro limpa a seleção. Para excluir uma só versão, use também **Mais ações → Excluir versão**
nos detalhes. A operação exige acesso administrativo.

O status passa a **Excluindo**. Você pode fechar a aba. Em **Exportações
recentes**, baixe o JSON compactado de cada versão concluída. O histórico
mostra as últimas 200 conclusões. Cada execução existente preserva a própria
definição e o número da versão removida continua reservado. Uma falha na
exportação preserva a versão arquivada e permite nova tentativa. Confira
agendamentos e gatilhos antes de reenviar pedidos protegidos.

## English

Versions promoted to production are protected against deletion.

On **Workflows**, enable **Arquivadas**, filter by project, name or environment, select versions and choose
**Excluir selecionadas**. Check the names and versions before confirming.
Select all applies to eligible archived versions on this page. Changing the
filter or page clears the selection. For one archived version you can also
use **Mais ações → Excluir versão** on the detail page. Admin access is required.

The status changes to **Excluindo**. You can close the tab. **Exportações
recentes** lists gzip JSON downloads for the latest 200 successes. Existing
runs preserve their definition snapshots and deleted version numbers stay
reserved. Export failures leave versions archived and retryable. Check
schedules and triggers before retrying protected versions.

## API

```http
POST /api/workflow-deletions
Content-Type: application/json

{"items":[{"name":"orders","version":1},{"name":"orders","version":2}]}
```

**PT** — O HTTP 202 confirma o registro durável. Consulte
`GET /api/workflow-deletions` pelo ID de cada item. O motor revalida as
dependências antes da remoção. Um lote aceito pode ter resultados distintos.
A cada segundo, cada réplica reserva até 20 itens por até um minuto. Arquivos
são gravados fora da transação. Uma interrupção pode deixar uma cópia extra
da exportação. Use armazenamento persistente compartilhado para
`BATUTA_RETENTION_DIR` entre réplicas. A remoção dos recibos antigos não
apaga os arquivos. A rota DELETE original permanece síncrona.

**EN** — HTTP 202 confirms durable enqueueing. Match each returned ID in
`GET /api/workflow-deletions`. The engine rechecks dependencies before
removal. An accepted batch can have mixed outcomes. Every second, each
replica can claim up to 20 items for up to one minute. Files are written
outside the transaction. Interruption may leave an extra export. Share
persistent storage for `BATUTA_RETENTION_DIR` across replicas. Expiring
receipts leaves the files intact. The original DELETE route stays synchronous.

| Status | PT | EN |
| --- | --- | --- |
| DELETING | Pedido em andamento | Pending or processing |
| FAILED | Consulte o campo `error` | Inspect `error` |
| COMPLETED | Baixe o arquivo pelo campo `archive` | Use `archive` to download the file |

`GET /api/exports/deletions/{archive}`
