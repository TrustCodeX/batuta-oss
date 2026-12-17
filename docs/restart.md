# Reiniciar uma execução / Restart a run

## Português

Em **Execuções**, abra a execução e clique em **Reiniciar**. Administradores podem usar essa opção quando a versão permite reinícios. Escolha **Usar os mesmos parâmetros** ou **Editar parâmetros**. O formulário começa com a entrada JSON e a correlação originais. Em **Opções de despacho**, confira a prioridade e os domínios por fila.

- Se a execução estiver em andamento, pausada ou na fila, **Cancelar e reiniciar** valida os parâmetros antes de cancelar a execução atual e criar a próxima em uma única transação. **Manter execução** ou **Esc** fecha o diálogo.
- Se já estiver encerrada, clique em **Reiniciar execução**. O histórico original permanece disponível em **Execução anterior**.

O workflow começa pela primeira etapa na versão original, com novo ID e sujeito à fila de concorrência. Uma nova execução de um subworkflow é independente do pai. Ações externas já realizadas podem se repetir. Para aproveitar resultados anteriores elegíveis, use **Repetir tarefas** depois de uma falha ou **Reexecutar daqui** em uma etapa.

Use `POST /api/runs/{id}/restart` com `Idempotency-Key` e repita a mesma chave e o mesmo corpo em caso de falha de comunicação. Para execuções encerradas, o corpo é opcional. Os campos omitidos mantêm os valores anteriores. Os objetos `input` e `taskToDomain` substituem o conteúdo inteiro de cada campo. Para reiniciar uma execução ativa com outra entrada, envie o exemplo abaixo. Se a execução já tiver terminado, o motor responde com HTTP 409. Consulte o estado atual antes de decidir se ainda quer reiniciar.

```json
{"cancelCurrent": true, "input": {"pedido": "BX43"}, "correlationId": "BX43", "priority": 3, "taskToDomain": {"estoque": "sul"}}
```

## English

In **Execuções** (Runs), open a run and select **Reiniciar** (Restart). Administrators can restart runs whose workflow version allows it. Keep the original parameters or choose **Editar parâmetros** to edit the JSON input and correlation ID. Expand **Opções de despacho** to review priority and queue domains.

- For a running, paused or queued run, **Cancelar e reiniciar** validates the parameters before canceling the current run and creating its replacement in one transaction. **Manter execução** or **Esc** closes the dialog.
- For a finished run, choose **Reiniciar execução**. Follow **Execução anterior** to see the original history.

The new run starts at the first step of the original version with a new ID and follows the workflow's concurrency policy. Restarting a child creates an independent run. External effects may repeat. To reuse eligible results, select **Repetir tarefas** after a failure or **Reexecutar daqui** on a step.

Send `POST /api/runs/{id}/restart` with an `Idempotency-Key`. Retry with the same key and body after a communication failure. Finished runs accept an empty request body. Omitted fields retain their original values. Supplying `input` or `taskToDomain` replaces that entire object. The JSON example above replaces an active run with new parameters. If it has already ended, the engine returns HTTP 409. Check its current state before deciding whether to restart.
