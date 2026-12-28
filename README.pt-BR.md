# streamerz-relay

Retransmissor de webhooks da Kick para o [Streamerz](https://github.com/PedroZamecki/streamerz), escrito em Rust.

A Kick envia avisos de novos seguidores, inscrições, presentes e outros eventos por webhooks assinados. Eles precisam de um endereço HTTPS público. O retransmissor recebe cada webhook nesse endereço, confere a assinatura, guarda o evento por um dia e o envia ao aplicativo pelo WebSocket. O aplicativo verifica novamente a assinatura da Kick para impedir que o retransmissor invente eventos.

O protocolo e a pasta de dados são os mesmos da versão em Node em `streamerz-web/vps-relay`. Você pode substituir um pelo outro sem mudar a configuração do Streamerz.

- Um único binário estático com menos de 4 MB, sem precisar instalar um ambiente de execução.
- Consome 2,5 MB de RAM em repouso, cerca de 3,5 MB com 100 clientes conectados e 9 MB com 1.000.
- Usa menos de 6% de um núcleo com 100 webhooks por segundo. Processa mais de 4.000 por segundo em uma única thread, sem perdas.
- Reinicia em uma fração de segundo. Cada cliente volta a receber os eventos armazenados a partir de onde parou.

## Como usar um servidor gratuito

O retransmissor precisa de poucos recursos. Estas opções permitem executá-lo de graça.

| Onde está | O que você ganha de graça | Observações |
| --- | --- | --- |
| [Oracle Cloud Always Free](https://docs.oracle.com/en-us/iaas/Content/FreeTier/resourceref.htm) | Máquinas virtuais A1 (Arm) e AMD micro, 10 TB de tráfego por mês | É a opção mais indicada. A Oracle pode recolher máquinas gratuitas ociosas por 7 dias (percentil 95 de CPU abaixo de 20%). O retransmissor costuma ficar ocioso. Uma saída é mudar a conta para Pay As You Go. Os recursos gratuitos continuam gratuitos e um alerta de orçamento de US$ 1 avisa sobre cobranças. Confira a cota atual do A1 no console, pois há relatos de que [caiu pela metade](https://linuxiac.com/?p=214114). |
| [Google Cloud gratuito](https://docs.cloud.google.com/free) | Uma e2-micro em us-west1, us-central1 ou us-east1 | 1 GB de tráfego de saída por mês. Basta para enviar webhooks a poucos clientes. |
| Seu computador ou um Raspberry Pi | Sem custo se você já tiver o equipamento | Use o Cloudflare Tunnel, descrito abaixo, para não abrir portas na sua rede. |

Use o plano gratuito da **Cloudflare** para DNS, TLS e proteção contra DDoS. O [Cloudflare Tunnel](https://developers.cloudflare.com/cloudflare-one/faq/cloudflare-tunnels-faq/) aceita WebSockets sem abrir portas. Escolha uma das opções da etapa 3.

### 1. Criar o servidor (Oracle)

1. Inscreva-se em cloud.oracle.com (um cartão é solicitado para verificação, nada é cobrado), em seguida, atualize para Pay As You Go (veja a nota acima) e defina um alerta de orçamento.
2. Computa, Instâncias, Criar instância: imagem **Ubuntu 24.04**, forma **VM.Standard.A1.Flex** (1 OCPU e 6 GB é suficiente) ou **VM.Standard.E2.1.Micro**. Adicione sua chave pública SSH.
3. Opcional: em Avançado, script de inicialização, cole [`deploy/cloud-init.yaml`](deploy/cloud-init.yaml) com seu domínio e o passo 3 é executado sozinho na primeira inicialização.
4. Com o Caddy (passo 3a), abra as portas em Networking, Rede de nuvem virtual, Lista de segurança: entrada TCP 80 e 443 da `0.0.0.0/0`. O instalador também abre as próprias regras de iptables da Oracle.

### 2. Aponte o domínio para o servidor

Cloudflare, DNS: um registro `A` para `acc` (para `acc.streamerz.app`) com o IP público do servidor. Com o Caddy, deixe **Apenas DNS** (nuvem cinzenta) até que o primeiro certificado seja emitido, então você pode ativar o proxy. Com um túnel, ignore isto: o túnel adiciona o registro.

### 3. Instalar

Conecte-se por SSH e escolha uma das opções abaixo.

**a. Caddy, HTTPS automático nas portas 80 e 443**

```sh
curl -fsSL https://raw.githubusercontent.com/PedroZamecki/streamerz-relay/main/deploy/install.sh \
  | sudo RELAY_DOMAIN=acc.streamerz.app EXPOSE=caddy bash
```

**b. Túnel Cloudflare, sem porta aberta**

Cloudflare Zero Trust, Networks, Tunnels: crie um túnel, adicione o nome de host público `acc.streamerz.app` com o serviço `http://127.0.0.1:8787`, e copie seu token. Então:

```sh
curl -fsSL https://raw.githubusercontent.com/PedroZamecki/streamerz-relay/main/deploy/install.sh \
  | sudo RELAY_DOMAIN=acc.streamerz.app EXPOSE=tunnel CLOUDFLARE_TUNNEL_TOKEN=<token> bash
```

O instalador baixa o binário certo da versão mais recente, verifica seu SHA-256, instala um serviço systemd bloqueado, escreve `/etc/streamerz-relay.env` com um segredo de retransmissão aleatório e, no Debian e Ubuntu, ativa atualizações de segurança automáticas. Execute-o novamente para atualizar; ele mantém suas configurações.

### 4. Conectar Kick e Streamerz

1. No kick.com, Configurações, Desenvolvedor, crie um aplicativo para o retransmissor e ative os webhooks com a URL `https://acc.streamerz.app/api/v1/kick/events`. Cada aplicativo Kick tem um URL de webhook.
2. Coloque seu ID de cliente e segredo em `/etc/streamerz-relay.env`, depois execute `sudo systemctl restart streamerz-relay`.
3. Verifique: `curl https://acc.streamerz.app/healthz`.
4. No Streamerz, em Contas > Kick, escolha **Retransmissor em VPS própria**, informe `https://acc.streamerz.app` e o segredo (`sudo grep RELAY_SHARED_SECRET /etc/streamerz-relay.env`) e clique em **Testar retransmissor e assinaturas**.

Para servir contas Streamerz em vez de um proprietário, defina `AUTH_MODE=streamerz`, `STREAMERZ_VERIFY_URL=https://streamerz.streamerz-web.workers.dev/api/v1/desktop/account` e `STREAMERZ_REQUIRED_FEATURE=kick_follows`: cada desktop prova sua conta e que possui o canal Kick que ouve.

Logs: `journalctl -u streamerz-relay -f`. Nada de secreto é registrado: nenhum token, nenhum corpo de webhook.

## Rotas

| Rota | Quem | O quê |
| --- | --- | --- |
| `POST /api/v1/kick/events` | Kick | Webhooks assinados |
| `GET /api/v1/desktop/kick/events/<broadcaster id>?after=<id>&events=<list>` | Área de trabalho, WebSocket | Os eventos listados |
| `GET /api/v1/desktop/kick/follows/<broadcaster id>?after=<id>` | Área de trabalho, WebSocket | Apenas seguidores |
| `GET /healthz` | Qualquer pessoa | Modo de funcionamento, uptime, conexões |
| `GET /api/v1/relay/status` | Área de trabalho | Assinaturas, eventos em fila, último webhook, assinatura de chave |
| `POST /api/v1/relay/test` | Área de trabalho | Verifica o aplicativo Kick, a chave de assinatura e a API de assinatura |

Cada mensagem WebSocket é um evento, o byte de corpo de Kick para byte:

```json
{"id": "<message id>", "time": "<time>", "signature": "<base64>", "eventType": "channel.followed",
 "eventVersion": "1", "body": "<Kick's JSON>"}
```

### O que é verificado

- Webhooks: um tipo e versão suportados, um ID de mensagem ULID, um tempo dentro de cinco minutos, uma assinatura bem formada, no máximo 64 KB, depois a assinatura RSA do Kick sobre o `id.time.body` (a chave do Kick é armazenada em cache por uma hora, obtida novamente no máximo uma vez por minuto quando uma assinatura falha). O corpo deve nomear exatamente um canal, e um seguidor deve nomear seu seguidor. Repetições são descartadas.
- Os eventos são mantidos apenas para canais que um desktop pediu: 24 horas, no máximo 5.000 por canal, o chat caiu primeiro. Dez minutos após as últimas folhas de desktop, as assinaturas feitas pelo retransmissor são removidas (`IDLE_UNSUBSCRIBE_MS`, 0 para mantê-las).
- Desktops: o segredo compartilhado em tempo constante, ou no modo streamerz a conta e o proprietário do canal Kick, checavam novamente a cada 15 minutos. Os navegadores são recusados (qualquer cabeçalho `Origin`). No máximo 8 desktops por canal. Um desktop que cai 4.096 eventos atrás ou leva 10 segundos para levar um é descartado, então um lento nunca segura o resto; ele retoma seu último evento.
- O servidor: 10 segundos de tempo limite de cabeçalho, 10.000 conexões HTTP no máximo (`MAX_CONNECTIONS`, sem contar desktops já ouvindo) e em `SIGTERM` conexões ociosas fechar de uma só vez, enquanto os pedidos no voo terminar.

## Teste de carga

`relay-bench` executa o binário de liberação contra um Kick falso com sua própria chave de assinatura, em seguida, mede o reconhecimento e os tempos de entrega, eventos perdidos e repetidos, memória e CPU. Tem três fases: uma taxa constante, uma explosão com um desktop que pára de ler e um reinício no meio de um fluxo.

```sh
cargo build --release --features bench
target/release/relay-bench --relay target/release/streamerz-relay --rate 100 --seconds 60 \
  --broadcasters 200 --desktops 2 --burst-seconds 10 --concurrency 128 --workers 1
```

Execute-o no servidor também, para ver os números dessa máquina. Resultados do binário estático em um desktop (12 threads, ocupado com outro trabalho), com o banco na mesma máquina:

200 emissoras x 2 desktops, 1 linhas de trabalho. Ocioso RSS 2.4 MB, 5.2 MB com cada desktop conectado (conectado em 434 ms).

| Fase | Enviado | Taxa/s | 204 | Falhou | Ack p50 / p95 / p99 / max ms | Entregue | Repete | Entrega p50 / p95 / p99 ms | pico RSS / pico MB | CPU % |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Steady | 6001 | 100 | 6001 | 0 | 0.56 / 1.45 / 3.15 / 16.3 | 12002 de 12002 | 0 | 0.57 / 1.51 / 3.06 | 6.5 / 6.5 | 3.2 |
| Burst, um desktop preso | 42936 | 4289 | 42936 | 0 | 21.14 / 78.49 / 228.43 / 527.7 | 85872 de 85872 | 0 | 36.51 / 81.25 / 223.64 | 15.0 / 15.4 | 60.9 |

Reinicialização: parou e serviu novamente em 139 ms; o desktop de retomada tem 50 dos 50 eventos enviados antes da parada (repetições: 0).

A explosão correu 42 vezes os 100 webhooks por segundo planejados, sem falha, perda ou repetição. O p99 vem do banco e do retransmissor compartilhando a CPU.

## Desenvolver

```sh
cargo test --features bench     # the Node relay's tests, ported, plus unit tests
cargo clippy --all-targets --features bench -- -D warnings
```

As liberações são automáticas: cada push para `main` com um `feat`, `fix`, `perf` ou commit de quebra publica binários estáticos x86_64 e aarch64 com suas somas de verificação.

## Licença

MIT, ver [LICENSE](LICENSE).
