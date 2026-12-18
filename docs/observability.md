# Observabilidade / Observability

## Português

O envio ao Sentry vem desativado. Para habilitar, configure `BATUTA_SENTRY_ENVIRONMENT` e os DSNs de ingestão por componente em `BATUTA_ENGINE_SENTRY_DSN` e `BATUTA_CONSOLE_SENTRY_DSN`. No contêiner as variáveis se chamam `SENTRY_ENVIRONMENT` e `SENTRY_DSN`. A release vem de `BATUTA_VERSION` no build da imagem. O console aceita apenas o DSN público HTTPS de ingestão do Sentry SaaS, que fica visível no navegador. Nunca use token administrativo. Configuração inválida desativa o envio.

A API relata panics HTTP e erros 5xx com o padrão da rota, exceto as respostas de saúde. O console relata exceções não tratadas com posições de código dos módulos publicados. A coleta exclui conteúdo do workflow, credenciais, mensagens originais, dados do usuário, sessões e tracing. O transporte até o provedor revela o IP de origem da conexão. Configure o descarte de IP no projeto antes de ativar a coleta.

Para verificar o progresso dos canais, monte um tmpfs gravável pelo UID 10001 e defina `BATUTA_HEALTH_FILE` como um arquivo nesse diretório. Use `/slack healthcheck` no Slack e `python -IB /app/worker.py healthcheck` em Telegram e e-work. O marcador expira em 120 segundos. Ele registra o último poll bem-sucedido do Slack, mesmo vazio, ou o último registro bem-sucedido dos outros canais. A sonda não envia mensagens e não comprova a entrega no provedor.

## English

Sentry reporting is off by default. Set `BATUTA_SENTRY_ENVIRONMENT` and the component ingest DSNs in `BATUTA_ENGINE_SENTRY_DSN` and `BATUTA_CONSOLE_SENTRY_DSN`. Inside each container these are `SENTRY_ENVIRONMENT` and `SENTRY_DSN`. Images use the build's `BATUTA_VERSION` as their release. The console accepts a public HTTPS Sentry SaaS ingest DSN only. It is visible to browsers. Never supply an administrative token. Invalid settings disable reporting.

The API reports HTTP panics and 5xx responses using route templates, excluding health responses. The browser reports unhandled exceptions with code positions from deployed modules. Reports omit workflow data, credentials, original messages, user details, sessions and tracing. The provider can see the connection's source IP. Configure project IP removal before enabling collection.

To monitor channel progress, mount a tmpfs writable by UID 10001 and point `BATUTA_HEALTH_FILE` at a file inside it. Use `/slack healthcheck` on Slack and `python -IB /app/worker.py healthcheck` on Telegram and e-work. The marker expires in 120 seconds. It records the last successful Slack poll, including an empty queue, or successful registration for the other channels. Probes send no messages. Provider delivery is a separate check.
