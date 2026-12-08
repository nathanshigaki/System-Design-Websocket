# PulseWS — Sala WebSocket Escalável em Sistemas Distribuídos

Arquitetura distribuída para comunicação em tempo real com **WebSockets stateful em escala horizontal**, combinando balanceamento Layer 4 (`HAProxy`), **Gateway Pattern** (*Dumb Gateways* + *Single-Writer Worker*), backplane em **Redis 7** (Streams, Ring Buffer, Pub/Sub e Session Manager) e persistência durável idempotente em **PostgreSQL 16**.

A interface web inclui chat multiusuário em tempo real, painel comparativo de **Short Polling** (evidenciando requisições vazias) e mapa SVG animado exibindo ao vivo o trajeto percorrido por cada evento no cluster.

---

## Arquitetura e Componentes

![Arquitetura Distribuída](./docs/system-design-architecture.jpg)

A especificação completa das rotas, fluxos de sequência e diagramas está em [docs/plano-arquitetura.md](./docs/plano-arquitetura.md).

| Serviço | Tecnologia | Porta | Responsabilidade |
| :--- | :--- | :--- | :--- |
| `web` | Node.js 24 (`node:http`, `ws`, `ioredis`, `pg`) | `3000` | UI com mapa SVG animado, proxy TCP `/ws -> haproxy:8080`, stream `/ws-trace`, `/api/cluster` e Short Polling (`/api/notifications`) |
| `haproxy` | HAProxy 2.9 (`mode tcp`, `leastconn`) | `8080` / `8404` | Load Balancer L4 (TCP passthrough), health check HTTP `/health`, `retries 3` + `option redispatch` (`timeout connect 400ms`) e painel Stats na `:8404` |
| `gateway-1` | Node.js 24 (`ws`, `ioredis`, `pg`) | `4001` (interna) | Dumb Gateway 1: gestão de conexões WS, `gw:alive`, `maxPayload` (4 KB), validação e rate limit, `XADD` no Redis Streams e replay via Ring Buffer / SQL paginado |
| `gateway-2` | Node.js 24 (`ws`, `ioredis`, `pg`) | `4002` (interna) | Dumb Gateway 2: escala horizontal e failover automático de conexões |
| `worker-1` | Node.js 24 (`ioredis`, `pg`) | interna | Smart Worker (*Single-Writer*): consome `stream:jobs` (`XREADGROUP`/`XAUTOCLAIM`), gera `seqId`, persiste no PostgreSQL com idempotência, atualiza Ring Buffer, publica no Pub/Sub e confirma `XACK` |
| `redis` | Redis 7 Alpine (AOF habilitado) | `6379` (interna) | Session Manager, fila durável (`stream:jobs`), contador monotônico `seq:room:main`, Ring Buffer (50 mensagens) e Pub/Sub (`room:main`, `trace:events`) |
| `postgres` | PostgreSQL 16 Alpine | `5432` (interna) | Persistência durável (`messages` com `seq_id UNIQUE` e `client_msg_id UNIQUE`, `notifications` e `room_meta` com `epoch`) |

---

## Decisões Arquiteturais e Trade-offs

### 1. Persistência Políglota: NoSQL (Redis) vs. RDBMS (PostgreSQL)

| Dimensão | Redis 7 (NoSQL em Memória + AOF) | PostgreSQL 16 (RDBMS Transacional) |
| :--- | :--- | :--- |
| **Papel no sistema** | Camada de baixa latência: sessões ativas, liveness de gateways (`gw:alive`), fila `Redis Streams`, Ring Buffer de reconexão e fan-out `Pub/Sub`. | Fonte da verdade durável: histórico completo de mensagens, notificações de presença e metadados da sala (`room_meta.epoch`). |
| **Garantias exploradas** | Operações atômicas em submilissegundo, TTL automático de liveness e entrega *at-least-once* via `XREADGROUP` + `XAUTOCLAIM`. | Integridade referencial/unicidade (`seq_id UNIQUE` e `client_msg_id UNIQUE`) garantindo idempotência em reenvios e fallback paginado (`sync_more`) para clientes offline há muito tempo. |
| **Trade-off assumido** | Capacidade limitada à RAM (Ring Buffer retém apenas as últimas 50 mensagens) e exige realinhamento de `seq:room:main` com `MAX(seq_id)` após restart. | Maior latência por leitura; por isso o replay rápido em reconexões curtas bate primeiro no Ring Buffer do Redis, evitando *thundering herd* no banco. |

### 2. Gateway Pattern e Balanceamento Layer 4
- **Dumb Gateways vs. Smart Worker:** separar o término de conexões WebSocket da regra de negócio permite reiniciar o `worker-1` sem derrubar nenhum cliente conectado, enquanto o modelo *Single-Writer* garante ordenação global simples (`seqId`) sem contenção distribuída.
- **HAProxy em `mode tcp` com `leastconn`:** conexões WebSocket são de longa duração; `leastconn` distribui novos clientes para o gateway menos carregado, e o `timeout connect` reduzido para `400ms` com `redispatch` assegura reconexão sub-segundo quando um gateway cai com `SIGKILL`.

---

## Testes Automatizados e Injeção de Falhas

Na raiz do repositório (com o cluster ativo via Docker Compose):

```bash
npm install
npm test            # suíte funcional ponta a ponta (scripts/load-test.mjs)
npm run test:fault  # injeção de falhas B1-B8 + regressão (scripts/fault-test.mjs)
```

### Suíte Funcional (`npm test`)
Valida em cluster real: distribuição L4 (`leastconn`) de 6 clientes entre `gateway-1` e `gateway-2`, broadcast cross-gateway com `seqId` ordenado, simulação de queda com recuperação exata via Ring Buffer (zero queries no PostgreSQL), isolamento do Short Polling (`/api/notifications`) apenas para eventos de presença e rastreamento em `/ws-trace`.

### Suíte de Resiliência e Injeção de Falhas (`npm run test:fault`)

| Cenário | Falha Injetada | Comportamento Validado |
| :--- | :--- | :--- |
| **B1 & B2** | `docker compose restart redis` + reconexão com `lastSeenSeqId` antigo ou futuro divergente | `seqId` segue monotônico via AOF/reconciliação com PostgreSQL, sessões são recriadas, clientes atrasados recebem mensagens perdidas e clientes divergentes recebem `resetRequired: true` com paginação SQL (`sync_more`). |
| **B3** | `docker compose restart worker-1` (`SIGTERM`) durante envio | Shutdown gracioso conclui o job em voo (`inFlightJobPromise`): 5/5 mensagens persistidas e entregues. |
| **B4** | `docker compose kill -s SIGKILL worker-1` durante rajada de 300 mensagens | Recuperação via Redis Streams (`XAUTOCLAIM`) + `client_msg_id UNIQUE`: **300/300 mensagens preservadas**, zero perdidas e zero duplicadas. |
| **B5** | `docker compose restart postgres` | `worker-1` e `web` mantêm o mesmo PID sem crashar; envio e entrega voltam a operar assim que o banco retorna. |
| **B6 & B7** | `docker compose kill -s SIGKILL gateway-1` | Failover e reconexão em **< 2 s** via HAProxy `redispatch`; sessão fantasma removida de `/api/cluster` em **< 8 s** (via `gw:alive`, sem esperar TTL de 45 s). |
| **B8** | Payload de 5 MB, texto > 500 caracteres e rajada de 430 mensagens | Socket fechado com código `1009` sem inflar RAM do Redis, rejeição `INVALID_PAYLOAD` e bloqueio `RATE_LIMITED` direto no gateway. |
| **Regressão** | Indisponibilidade breve do Redis (`stop`/`start`) durante envio | Mensagem enviada durante a janela de falha é recuperada e persistida no PostgreSQL após o retorno. |

---

## Execução e Evidências Visuais

| Chat em Tempo Real e Estado do Cluster | Mapa Animado de Rotas (SVG) |
| :---: | :---: |
| ![Chat e Cluster](./docs/prints/02-ui-chat-cluster.png) | ![Mapa de Rotas](./docs/prints/03-ui-mapa-rotas.png) |

| Painel HAProxy Stats (`leastconn`) | Execução das Suítes de Teste |
| :---: | :---: |
| ![HAProxy Stats](./docs/prints/04-haproxy-stats.png) | ![Testes no Terminal](./docs/prints/05-testes-terminal.png) |

---

## Como Executar Localmente

### Pré-requisitos
- **Docker** e **Docker Compose** em execução
- **Node.js 24+** (apenas para executar `npm test` e `npm run test:fault`)

### Passos
1. Subir os 7 containers:
   ```bash
   docker compose up -d --build
   ```
2. Conferir a saúde dos serviços:
   ```bash
   docker compose ps
   ```
3. Acessar no navegador:
   - Interface principal (Chat + Mapa Animado + Short Polling): `http://localhost:3000`
   - Painel HAProxy Stats: `http://localhost:8404`

### Testes Manuais de Failover

- **Reiniciar o Smart Worker sem derrubar conexões WebSocket (*Gateway Pattern*):**
  ```bash
  docker compose restart worker-1
  ```
- **Simular parada limpa de um Gateway (failover + Ring Buffer):**
  ```bash
  docker compose stop gateway-1
  ```
- **Simular queda abrupta de um Gateway (`SIGKILL`) e observar reconexão automática:**
  ```bash
  docker compose kill -s SIGKILL gateway-1
  ```
- *(Opcional)* **Expor o ambiente local para testes externos com Cloudflare Tunnel:**
  ```bash
  cloudflared tunnel --url http://localhost:3000
  ```

---

## Contexto

Projeto desenvolvido originalmente como estudo prático de Sistemas Distribuídos (UFMT) e endurecido com suíte automatizada de injeção de falhas (`B1–B8`).
