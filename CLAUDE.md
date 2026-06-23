# ez-call-agent-events

> Agendador interno do EzCall — programa notificações `LATE` e `LOCKED` para agentes em pausa, usando Bull v4 com **delay** + **repeat**. Não fala WS direto; comunica resultado via Redis pub/sub.

## O que faz

Para cada agente em pausa ABERTA, calcula:

- **`lateDelay`** = (pause.limit - pause.eventTime) → quando deve virar LATE
- **`lockDelay`** = (pause.tolerance - pause.eventTime) → quando deve virar LOCKED

E agenda esses 2 momentos via `notificacaoQueue.add(..., { delay, jobId })`. Quando o delay expira, o worker dispara `enviarNotificacao(extension, status)` que publica em `event-status` no Redis — outros serviços (`agent-ws`, `api`) consomem.

Para LOCKED, há também `agendarNotificacaoLockedRepetitiva()` que cria job **repeat a cada 30s** enquanto o LOCKED persiste — mantém pressão no operador.

## Como subir

Container `ez-call-agent-events`. **NÃO está no `docker-compose-dev.yaml`** — só no de produção. Em dev local esse serviço fica offline; consequência: pausas abertas não viram LATE/LOCKED automaticamente.

```bash
# Para subir manualmente em dev (se precisar):
cd v2
docker compose --env-file .env-dev \
  -f ez-call-install/docker-compose/docker-compose.yaml \
  --project-directory . up -d ez-call-agent-events
```

## Arquitetura

```
[ez-call-api (PHP)]
        │
        │ publish 'agent-event' (subject: agent-pause/agent-login)
        ▼
   ┌──────────────────────────────────────────────────┐
   │            REDIS pub/sub                          │
   └────────────────┬─────────────────────────────────┘
                    │ subscribe
                    ▼
   ┌──────────────────────────────────────────────────┐
   │           ez-call-agent-events                    │
   │                                                    │
   │  Server.startAgentEvent(pause):                  │
   │    notificacaoQueue.add({ext,status:'LATE'},     │
   │                          {delay: lateDelay})      │
   │    notificacaoQueue.add({ext,status:'LOCKED'},   │
   │                          {delay: lockDelay})      │
   │                                                    │
   │  Bull worker (concurrency=1, sem retry):          │
   │    job.data → enviarNotificacao(ext, status)     │
   │              → publishEventStatus(event)          │
   │              → redis.publish('event-status', ...)│
   │                                                    │
   │  Para LOCKED: agenda repeat a cada 30s           │
   └──────────────────────────────────────────────────┘
                    │
                    │ publish 'event-status'
                    ▼
   [ez-call-agent-ws, ez-call-api, ez-call-server-ws]
```

## A queue `notificacaoQueue` (Bull v4)

**Sistema fechado:** este projeto é **único produtor E consumidor** da queue `notificacaoQueue`. Ninguém de fora interage. A queue é usada como **timer/scheduler interno** (delay + repeat), não como canal de comunicação cross-serviço.

### Setup importante

`setupQueueProcessor()` chama **`await this.notificacaoQueue.empty()` na inicialização** (linha 124). Isso **descarta todos os jobs pendentes** ao reiniciar. Motivo: o serviço recria os agendamentos a partir do estado do Redis (`getLoggedEventsFromCache` + `getPausedEventsFromCache`) no boot, então não há duplicidade. Mas implica: **notificações em voo são perdidas em restart**.

### JobId determinístico

- `late_<extension>` — disparo único de LATE
- `lock_<extension>` — disparo único de LOCKED
- `locked_repeat_<extension>` — repeat a cada 30s

Quando o agente sai da pausa, `removerNotificacaoLate/Locked()` chama `notificacaoQueue.removeJobs(jobId)`.

## Canais Redis

| Direção | Canal | Para que |
|---|---|---|
| SUB | `agent-event` | Recebe eventos de pausa/login da API, agenda jobs |
| PUB | `event-status` | Publica resultado da notificação programada |

## Compartilhamento de código com server-ws

Note que `ez-call-server-ws` tem código **muito parecido** (mesmas deps, mesmas funções helper como `getLoggedEventsFromCache`). Provável fork histórico. **Cuidado ao mexer:** mudança aqui pode precisar replicar lá.

## Dependências externas

- `bull@^4.16.4` (mesma versão usada em [`stats`](../ez-call-stats/CLAUDE.md) e [`server-ws`](../ez-call-server-ws/CLAUDE.md))
- `redis@4.7.0` (não `ioredis`)
- `asterisk-manager` — presente nas deps mas **não utilizado neste serviço** (vestígio do fork do server-ws). Removível.

## Quando mexer aqui

- Mudar tempos de LATE/LOCKED → procurar `lateDelay`/`lockDelay` em `src/index.js`. Os tempos vêm do `pause.limit` e `pause.tolerance` (do EzCall DB).
- Mudar repeat de LOCKED (atual 30s) → `agendarNotificacaoLockedRepetitiva` linha 408 `repeat.every: 30000`.
- Adicionar status novo (além de LATE/LOCKED) → procurar `switch(status)` no `process` da queue.
- Debug "notificação não disparou em prod" → (1) confirmar container ativo, (2) ver `getRepeatableJobs()` no Redis, (3) checar `notificacaoQueue.getJob(<jobId>)`.

## Validação rápida

```bash
docker logs ez-call-agent-events --tail 100 | grep -E "LATE|LOCKED|Agendando"
# Deve ver "Agendando notificação de [LATE] para extension X em Yms"

# Ver jobs pendentes no Redis
docker exec ez-call-redis redis-cli -a "$PASS" KEYS "bull:notificacaoQueue:*" | head
```

## Em dev local

Como o serviço **não roda em dev**, em testes manuais:
- Agente vai entrar em pausa, mas **não vai virar LATE automaticamente**.
- Para simular: editar manualmente `cdr.calldate` no banco para forçar o backend a recalcular `event.status`, ou aguardar que o cron `agent-events` rode em prod.

Relacionado: [v2/CLAUDE.md](../CLAUDE.md) (mapa + diagrama), [ez-call-server-ws/CLAUDE.md](../ez-call-server-ws/CLAUDE.md) (código irmão).
