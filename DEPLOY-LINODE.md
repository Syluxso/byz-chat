# Deploy byz-chat on Linode

Conversation + LLM owner. Port **8102**.

## Prerequisites

1. Postgres DB `chat` (shared with prior byz-rag provider configs)
2. Real `ENCRYPTION_KEY` (Base64 AES-256) — do not use the zeroed default in prod
3. Kafka reachable; topic `byz.chat.turn` bootstrapped via byz-events

## Env

```bash
export PORT=8102
export BIND=127.0.0.1
export IAM_JWKS_URL=https://iam.byzantineapp.dev/.well-known/jwks.json
export DB_URL=postgres://chat:CHAT_PASS@127.0.0.1:5432/chat?sslmode=disable
export ENCRYPTION_KEY=...base64...
export KAFKA_BOOTSTRAP=127.0.0.1:9092
export KAFKA_ENABLED=true
export KAFKA_TOPIC_TURNS=byz.chat.turn
# optional fallback only:
# export XAI_API_KEY=xai-...
export GROK_MODEL=grok-4.5
export GROK_API_BASE=https://api.x.ai/v1
```

| Item | Value |
|------|--------|
| Deploy dir | `/opt/services/byz-chat` |
| Binary | `byz-chat` |
| Supervisor | `byz-chat` |

## Gateway

Ensure `BYZ_CHAT_URI=http://127.0.0.1:8102` on byz-api-gateway, then restart gateway.

## Verify

```bash
curl -s http://127.0.0.1:8102/actuator/health
# Admin → Config → Chat Providers
# Admin → Chat → New conversation → send a few turns
# Check chat.conversations / chat.turns and Kafka topic byz.chat.turn
```
