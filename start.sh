#!/bin/bash
set -euo pipefail
export PORT="${PORT:-8102}"
export BIND="${BIND:-127.0.0.1}"
export IAM_JWKS_URL="${IAM_JWKS_URL:-https://iam.byzantineapp.dev/.well-known/jwks.json}"
export DB_URL="${DB_URL:-postgres://db:db@127.0.0.1:5439/chat?sslmode=disable}"
export ENCRYPTION_KEY="${ENCRYPTION_KEY:-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=}"
export GROK_API_BASE="${GROK_API_BASE:-https://api.x.ai/v1}"
export GROK_MODEL="${GROK_MODEL:-grok-4.5}"
export KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-127.0.0.1:9092}"
export KAFKA_ENABLED="${KAFKA_ENABLED:-true}"
export KAFKA_TOPIC_TURNS="${KAFKA_TOPIC_TURNS:-byz.chat.turn}"
# Prefer Config → Chat Providers. Optional env fallback: XAI_API_KEY

exec /opt/services/byz-chat/byz-chat
