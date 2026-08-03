# byz-chat

Conversation orchestrator for the Byzantine platform. Owns persisted conversations/turns/contexts in Postgres, calls the org chat provider (xAI Grok), and emits `turn.created` events to Kafka. Compaction is handled by **byz-compact** (writes `chat.contexts`; chat reads `active_context_id` when building the window).

| Setting | Default |
|---------|---------|
| HTTP | `8102` |
| DB | `postgres://db:db@127.0.0.1:5439/chat` |
| Kafka topics | `byz.chat.turn`, `byz.chat.conversation` |
| Model (settings / env default) | `grok-4.5` |

## Endpoints

| Method | Path | Auth | Notes |
|--------|------|------|--------|
| `POST` | `/api/v1/conversations` | JWT | Create conversation |
| `GET` | `/api/v1/conversations` | JWT | List caller's conversations |
| `GET` | `/api/v1/conversations/{id}` | JWT | Conversation + turns |
| `POST` | `/api/v1/conversations/{id}/turns` | JWT | `{ "content" }` → user + assistant turns |
| `GET`/`POST` | `/api/v1/chat/ping` | JWT | Tiny Grok smoke test |
| `GET`/`POST` | `/api/v1/admin/chat-config` | JWT | List / upsert provider configs |
| `DELETE` | `/api/v1/admin/chat-config/{id}` | JWT | Delete config |
| `GET` | `/api/v1/admin/db/tables` | JWT | List `chat` schema tables |
| `GET` | `/api/v1/admin/db/tables/{table}` | JWT | Page table rows (`page`, `size`) |
| `GET` | `/api/v1/admin/logs` | JWT | In-memory log tail |
| `GET` | `/actuator/health` | public | UP when DB reachable |
| `GET` | `/healthz` | public | Process up |

## Config

| Env | Default |
|-----|---------|
| `PORT` | `8102` |
| `DB_URL` | `postgres://db:db@127.0.0.1:5439/chat?sslmode=disable` |
| `ENCRYPTION_KEY` | zeroed local default (set a real key in prod) |
| `XAI_API_KEY` | *(optional fallback)* |
| `GROK_MODEL` | `grok-4.5` |
| `GROK_API_BASE` | `https://api.x.ai/v1` |
| `IAM_JWKS_URL` | `https://iam.byzantineapp.dev/.well-known/jwks.json` |
| `KAFKA_BOOTSTRAP` | `localhost:9092` |
| `KAFKA_ENABLED` | `true` |
| `KAFKA_TOPIC_TURNS` | `byz.chat.turn` |
| `KAFKA_TOPIC_CONVERSATIONS` | `byz.chat.conversation` |

Local DB: `projects/db` compose service `byz-rag-db` on host port **5439** (DB name `chat`).

## Local verify

```bash
# 1) Postgres + Kafka from projects/db
# 2) Bootstrap platform topics (includes byz.chat.turn)
#    POST /api/v1/topics/bootstrap on byz-events

cd projects/byz-chat
go run .

curl -s http://127.0.0.1:8102/actuator/health

# With JWT:
# curl -s -X POST http://127.0.0.1:8102/api/v1/conversations \
#   -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" -d '{}'
# curl -s -X POST http://127.0.0.1:8102/api/v1/conversations/$ID/turns \
#   -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
#   -d '{"content":"hello"}'
```

Check:

1. Adminer `http://127.0.0.1:8097` → DB `chat` → schemas `chat.conversations`, `chat.turns`
2. Kafka UI / events peek → topic `byz.chat.turn` (`type=turn.created`, key=`conversationId`)
3. Admin → Chat → New conversation → a few back-and-forth messages

Gateway: `api.byzantineapp.dev/chat/**` → this service (`BYZ_CHAT_URI`, StripPrefix=1).
