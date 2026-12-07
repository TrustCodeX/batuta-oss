# Nó AGENT

Use `AGENT` quando um executor de IA deve analisar uma entrada e entregar uma decisão estruturada. Use `HUMAN` para uma decisão que exige uma pessoa. O Batuta despacha pela fila e registra o resultado. O executor externo escolhe o modelo, as ferramentas e as políticas de acesso e custo.

```json
{
  "id": "avaliacao",
  "type": "AGENT",
  "queue": "avaliar-com-ia",
  "timeoutSeconds": 120,
  "input": {"pedido": "${workflow.input.pedido}"}
}
```

Em **Configuração → Credenciais de workers**, emita uma credencial dedicada com acesso à fila e ao domínio do nó. Configure o executor para reivindicar a tarefa pela API nativa de workers, REST ou gRPC. O lease, o heartbeat, os limites de fila e as retentativas funcionam como nas tarefas de worker. O token compartilhado e o polling compatível com Conductor não reivindicam tarefas `AGENT`.

Ao concluir, envie um objeto de saída como `{"decision":"rejected","reason":"Dados insuficientes"}`. Os valores de `decision` são `approved`, `rejected` e `other`. Os três representam uma entrega concluída, e a próxima etapa pode escolher o ramo com `${tasks.avaliacao.decision.outcome}`. Para uma falha técnica do executor, use a operação de falha da tentativa. Se precisar de um contrato para os detalhes, adicione `outputSchema` à etapa.

O motor registra `decision.kind` como `agent` e `decision.actor` com o nome da credencial usada. Para novas decisões em `HUMAN`, registra `human` e a identidade da sessão ou o papel do token. O campo `decision` aparece nos detalhes da tentativa e na API. Uma etapa humana obrigatória continua sendo cumprida pelo fluxo de `HUMAN`.
