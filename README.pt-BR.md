# streamerz-relay

O retransmissor de webhooks da Kick para o [Streamerz](https://github.com/PedroZamecki/streamerz), em Rust.

A Kick envia seguidores, inscrições, presentes e o resto como webhooks assinados, que precisam de um
endereço HTTPS público. Este retransmissor é esse endereço. Ele confere cada webhook, guarda por um dia e
o passa para o seu computador por um WebSocket. O app confere a assinatura da Kick de novo, então o
retransmissor não consegue inventar eventos.

Ele fala o mesmo protocolo do retransmissor em Node que está em `streamerz-web/vps-relay` e lê a mesma pasta
de dados, então o Streamerz não precisa de mudança nenhuma e um retransmissor em funcionamento pode ser
trocado no mesmo lugar.

- Um único binário estático de menos de 4 MB, sem nenhum ambiente de execução para instalar.
- 2,5 MB de RAM parado, cerca de 3,5 MB com 100 computadores conectados e 9 MB com 1.000.
- Menos de 6% de um núcleo a 100 webhooks por segundo, e mais de 4.000 por segundo numa única thread sem
  perder nada.
- Reinicia numa fração de segundo. Os eventos guardados antes de reiniciar são reenviados a partir de onde
  cada computador parou.

## Rodar num servidor gratuito

Ele precisa de muito pouco. Qualquer uma destas opções serve, sem custo:

| Onde | O que vem de graça | Observações |
| --- | --- | --- |
| [Oracle Cloud Always Free](https://docs.oracle.com/en-us/iaas/Content/FreeTier/resourceref.htm) | Micro VMs Ampere A1 (Arm) e AMD, 10 TB de tráfego por mês | A melhor escolha. A Oracle recolhe VMs Always Free que ficam ociosas por 7 dias (CPU no percentil 95 abaixo de 20%), e um retransmissor é ocioso por natureza. Passar a conta para Pay As You Go é o jeito comum de evitar isso: os recursos Always Free continuam gratuitos, e um alerta de orçamento de US$ 1 avisa de qualquer cobrança. Confira no console a cota atual de A1: há [relatos de que caiu pela metade](https://linuxiac.com/?p=214114). |
| [Nível gratuito do Google Cloud](https://docs.cloud.google.com/free) | Uma e2-micro em us-west1, us-central1 ou us-east1 | 1 GB de tráfego de saída por mês. Basta para webhooks de poucos computadores, não de muitos. |
| Sua própria máquina ou um Raspberry Pi | De graça se você já tem | Use o Cloudflare Tunnel (abaixo), para não abrir nenhuma porta em casa. |

Na frente do retransmissor, use a **Cloudflare** (plano gratuito): o DNS do domínio, TLS e proteção contra DDoS.
O [Cloudflare Tunnel](https://developers.cloudflare.com/cloudflare-one/faq/cloudflare-tunnels-faq/)
aceita WebSockets e não precisa de nenhuma porta aberta. Use um dos dois jeitos do passo 3.

### 1. Criar o servidor (Oracle)

1. Cadastre-se em cloud.oracle.com (um cartão é pedido para verificação, nada é cobrado), depois mude para
   Pay As You Go (veja a observação acima) e defina um alerta de orçamento.
2. Compute, Instances, Create instance: imagem **Ubuntu 24.04**, shape **VM.Standard.A1.Flex**
   (1 OCPU e 6 GB sobram) ou **VM.Standard.E2.1.Micro**. Adicione sua chave pública SSH.
3. Opcional: em Advanced, Initialization script, cole [`deploy/cloud-init.yaml`](deploy/cloud-init.yaml)
   com o seu domínio, e o passo 3 roda sozinho na primeira inicialização.
4. Com o Caddy (passo 3a), abra as portas em Networking, Virtual cloud network, Security list:
   entrada TCP 80 e 443 a partir de `0.0.0.0/0`. O instalador também abre as regras de iptables da própria Oracle.

### 2. Apontar o nome para ele

Na Cloudflare, DNS: um registro `A` para `acc` (para `acc.streamerz.app`) com o IP público do servidor.
Com o Caddy, deixe como **DNS only** (nuvem cinza) até o primeiro certificado ser emitido, depois pode ligar
o proxy. Com um túnel, pule isto: o túnel cria o registro.

### 3. Instalar

Entre por SSH e então:

**a. Caddy, HTTPS automático nas portas 80 e 443**

```sh
curl -fsSL https://raw.githubusercontent.com/PedroZamecki/streamerz-relay/main/deploy/install.sh \
  | sudo RELAY_DOMAIN=acc.streamerz.app EXPOSE=caddy bash
```

**b. Cloudflare Tunnel, sem porta aberta**

No Cloudflare Zero Trust, Networks, Tunnels: crie um túnel, adicione o hostname público
`acc.streamerz.app` com o serviço `http://127.0.0.1:8787` e copie o token dele. Depois:

```sh
curl -fsSL https://raw.githubusercontent.com/PedroZamecki/streamerz-relay/main/deploy/install.sh \
  | sudo RELAY_DOMAIN=acc.streamerz.app EXPOSE=tunnel CLOUDFLARE_TUNNEL_TOKEN=<token> bash
```

O instalador baixa o binário certo do último lançamento, confere o SHA-256, instala um serviço systemd
restrito, grava `/etc/streamerz-relay.env` com um segredo de retransmissão aleatório e, no Debian e no
Ubuntu, liga as atualizações de segurança automáticas. Execute de novo para atualizar; ele mantém suas
configurações.

### 4. Conectar a Kick e o Streamerz

1. No kick.com, Settings, Developer, crie um app para o retransmissor e ligue os webhooks com a URL
   `https://acc.streamerz.app/api/v1/kick/events`. Cada app da Kick tem uma única URL de webhook.
2. Coloque o ID de cliente e o segredo dele em `/etc/streamerz-relay.env`, depois
   `sudo systemctl restart streamerz-relay`.
3. Confira: `curl https://acc.streamerz.app/healthz`.
4. No Streamerz, em Contas, Kick: escolha **Retransmissor em VPS própria**, informe
   `https://acc.streamerz.app` e o segredo (`sudo grep RELAY_SHARED_SECRET /etc/streamerz-relay.env`), e
   clique em **Testar retransmissor e assinaturas**.

Para atender contas Streamerz em vez de um único dono, defina `AUTH_MODE=streamerz`,
`STREAMERZ_VERIFY_URL=https://streamerz.streamerz-web.workers.dev/api/v1/desktop/account` e
`STREAMERZ_REQUIRED_FEATURE=kick_follows`: cada computador então prova sua conta e que é dono do canal da
Kick que escuta.

Registros: `journalctl -u streamerz-relay -f`. Nada secreto é registrado: nenhum token, nenhum corpo de webhook.

## Rotas

| Rota | Quem | O quê |
| --- | --- | --- |
| `POST /api/v1/kick/events` | Kick | Webhooks assinados |
| `GET /api/v1/desktop/kick/events/<broadcaster id>?after=<id>&events=<list>` | App, WebSocket | Os eventos listados |
| `GET /api/v1/desktop/kick/follows/<broadcaster id>?after=<id>` | App, WebSocket | Só seguidores |
| `GET /healthz` | Qualquer pessoa | Modo, tempo no ar, conexões |
| `GET /api/v1/relay/status` | App | Inscrições, eventos na fila, último webhook, chave de assinatura |
| `POST /api/v1/relay/test` | App | Confere o app da Kick, a chave de assinatura e a API de inscrições |

Cada mensagem WebSocket é um evento, com o corpo da Kick byte por byte:

```json
{"id": "<message id>", "time": "<time>", "signature": "<base64>", "eventType": "channel.followed",
 "eventVersion": "1", "body": "<Kick's JSON>"}
```

### O que é conferido

- Webhooks: um tipo e uma versão aceitos, um ID de mensagem ULID, um horário com até cinco minutos de
  diferença, uma assinatura bem formada, no máximo 64 KB, e então a assinatura RSA da Kick sobre
  `id.time.body` (a chave da Kick fica em cache por uma hora e é buscada de novo no máximo uma vez por
  minuto quando uma assinatura falha). O corpo precisa citar exatamente um canal, e um seguidor precisa
  citar quem seguiu. Repetições são descartadas.
- Os eventos só são guardados para canais que um computador pediu: 24 horas, no máximo 5.000 por canal, com
  o chat descartado primeiro. Dez minutos depois que o último computador sai, as inscrições que o
  retransmissor fez são removidas (`IDLE_UNSUBSCRIBE_MS`, 0 para mantê-las).
- Computadores: o segredo compartilhado, comparado em tempo constante, ou, no modo streamerz, a conta e o
  dono do canal da Kick, conferidos de novo a cada 15 minutos. Navegadores são recusados (qualquer cabeçalho
  `Origin`). No máximo 8 computadores por canal. Um computador que fica 4.096 eventos para trás ou leva 10
  segundos para receber um é desconectado, para que um lento nunca segure os outros; ele continua a partir
  do último evento que recebeu.
- O servidor: tempo limite de 10 segundos para os cabeçalhos, no máximo 10.000 conexões HTTP
  (`MAX_CONNECTIONS`, sem contar os computadores já escutando), e no `SIGTERM` as conexões ociosas fecham na
  hora enquanto os pedidos em andamento terminam.

## Teste de carga

O `relay-bench` roda o binário de lançamento contra uma Kick falsa com chave de assinatura própria e mede os
tempos de confirmação e de entrega, eventos perdidos e repetidos, memória e CPU. Ele tem três fases: uma taxa
constante, uma rajada com um computador que para de ler e um reinício no meio de um fluxo.

```sh
cargo build --release --features bench
target/release/relay-bench --relay target/release/streamerz-relay --rate 100 --seconds 60 \
  --broadcasters 200 --desktops 2 --burst-seconds 10 --concurrency 128 --workers 1
```

Rode no servidor também, para ver os números daquela máquina. Resultados do binário estático num computador
de mesa (12 threads, ocupado com outras coisas), com o teste na mesma máquina:

200 canais x 2 computadores, 1 thread de trabalho. RSS parado 2,4 MB, 5,2 MB com todos os computadores conectados (conectados em 434 ms).

| Fase | Enviados | Taxa/s | 204 | Falhas | Confirmação p50 / p95 / p99 / máx ms | Entregues | Repetidos | Entrega p50 / p95 / p99 ms | RSS / pico MB | CPU % |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Constante | 6001 | 100 | 6001 | 0 | 0.56 / 1.45 / 3.15 / 16.3 | 12002 de 12002 | 0 | 0.57 / 1.51 / 3.06 | 6.5 / 6.5 | 3.2 |
| Rajada, um computador travado | 42936 | 4289 | 42936 | 0 | 21.14 / 78.49 / 228.43 / 527.7 | 85872 de 85872 | 0 | 36.51 / 81.25 / 223.64 | 15.0 / 15.4 | 60.9 |

Reinício: parou e voltou a atender em 139 ms; o computador que retomou recebeu 50 dos 50 eventos enviados antes da parada (repetidos: 0).

A rajada chegou a 42 vezes os 100 webhooks por segundo planejados, sem nenhuma falha, perda ou repetição. O p99 ali vem do
teste e do retransmissor dividindo a CPU.

## Desenvolver

```sh
cargo test --features bench     # the Node relay's tests, ported, plus unit tests
cargo clippy --all-targets --features bench -- -D warnings
```

Os lançamentos são automáticos: cada push na `main` com um commit `feat`, `fix`, `perf` ou incompatível
publica binários estáticos x86_64 e aarch64 com suas somas de verificação.

## Licença

MIT, veja [LICENSE](LICENSE).
