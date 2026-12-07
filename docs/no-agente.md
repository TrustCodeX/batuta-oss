# Proposta de nó de agente

O nó `AGENT` representa trabalho delegado a um executor de agentes. Um caso inicial é ler o resultado do QA, identificar os pontos pendentes e devolver uma proposta estruturada para o próximo nó.

## Contrato

- A definição escolhe um perfil de agente cadastrado na instalação e passa somente os dados exigidos pela tarefa. O perfil define a fila, o executor, as ferramentas permitidas e o teto de tempo e custo.
- O motor despacha a tarefa pela fila existente. O executor usa uma credencial de worker dedicada à fila, recebe um lease e envia heartbeat enquanto trabalha. O Batuta persiste o estado e recebe a saída ou o motivo da falha.
- A saída é JSON e passa por `outputSchema` antes de habilitar etapas seguintes. O executor devolve um artefato ou resultado de negócio, com referências verificáveis quando disponíveis.
- A tentativa tem timeout, cancelamento e retentativas. O executor recebe uma chave estável para deduplicar efeitos de negócio e respeita o lease ao atualizar a tarefa. O histórico registra perfil, tentativa, duração e referências de execução.
- O agente recebe dados selecionados, credenciais próprias e acesso restrito às ferramentas do perfil. Uma confirmação humana obrigatória permanece em uma etapa `HUMAN` separada. A resposta do agente não concede aprovação nem aumenta suas permissões.

## Primeiro corte

Use um worker externo com a API atual para testar o contrato em uma fila de agente. Comece com uma tarefa de análise e JSON validado, por exemplo `{"status":"needs_changes","findings":[{"ref":"qa-14","summary":"Falta cobrir o caso sem dados"}]}`. A próxima etapa pode usar `JSON_LOGIC` para escolher a continuação. A implementação nativa pode então reutilizar a mesma fila, os leases, os timeouts e a interface de tentativas do console.
