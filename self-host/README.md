# Instalar o Batuta com Docker Compose

Você precisa de Docker com o plugin Compose e OpenSSL. O pacote da release contém
o Compose, o gerador de configuração e um worker de exemplo. As imagens públicas
do motor e do console estão no namespace `trustcodex` do Docker Hub, para Linux
AMD64 e ARM64. O Compose inclui a versão e o digest de cada imagem.

Extraia o pacote `batuta-self-host-vX.Y.Z.tar.gz` da release e rode na pasta extraída:

```sh
./init.sh
docker compose pull
docker compose up -d --wait
```

Abra <http://127.0.0.1:14914> e entre como `admin`, com a senha inicial
`BATUTA_LOCAL_ADMIN_PASSWORD` que o instalador gravou no `.env`. Em
**Configuração → Usuários locais**, o administrador cria contas de consulta ou
administrativas, altera o papel, redefine senhas e desativa contas adicionais.
A conta inicial `admin` permanece ativa e administradora. A senha inicial é usada apenas para criar
a conta. Depois de trocar a senha no console, você pode remover
`BATUTA_LOCAL_ADMIN_PASSWORD` do `.env`. Guarde o token administrativo
separadamente para automação ou recuperação. Para mudar a porta local, defina
`BATUTA_PORT` no `.env`.

Em **Novo workflow → Usar exemplo**, publique a definição e inicie uma execução com
`{"pedido":"B42"}`. Em outro terminal, rode o worker de demonstração com Python 3:

```sh
set -a
. ./.env
set +a
BATUTA_URL=http://127.0.0.1:${BATUTA_PORT:-14914} python3 worker.py --once
```

Quando a etapa **aprovar** estiver aguardando, abra o nó no console e registre sua
decisão. O histórico da execução fica no volume Docker `data` do projeto `batuta`.

Em um servidor remoto, use um túnel SSH para acessar o console localmente ou
configure um proxy HTTPS em frente a ele. Ao usar HTTPS, configure
`BATUTA_PUBLIC_URL` com a origem exata do console, por exemplo
`https://batuta.exemplo.org`. Mantenha o motor na rede do Compose e proteja
o arquivo `.env` como uma credencial de administração.

Para atualizar, faça backup do volume e do `.env`, substitua o
`docker-compose.yml` pelo arquivo da nova release na mesma pasta e repita
`docker compose pull` e `docker compose up -d --wait`. Use `docker compose down`
para parar a instalação preservando o volume.
