# byz-chat

Thin conversation control plane for the Byzantine platform.

- Owns Postgres (`chat` schema): conversations, turns, contexts, runs, provider configs
- Accepts user turns, enqueues `run.requested`, returns **202 pending**
- Serves history + **SSE** progress (`GET /api/v1/conversations/{id}/events`)
- **Does not** call Grok for chat replies (byz-agent does)

| Setting | Default |
|---------|---------|
| HTTP | `8102` |
| DB | `postgres://db:db@127.0.0.1:5439/chat` |
| Produce | `byz.chat.turn`, `byz.chat.conversation`, `byz.chat.run` |

## Key APIs

| Method | Path | Notes |
|--------|------|-------|
| `POST` | `/api/v1/conversations/{id}/turns` | Persist user turn + create run → `202 { userTurn, run, status: pending }` |
| `POST` | `/api/v1/conversations/{id}/runs/{runId}/cancel` | Mark run cancelled |
| `GET` | `/api/v1/conversations/{id}/events` | SSE: `turn.created`, `run.updated` |

Intelligence / compaction / titles: **byz-agent**.
