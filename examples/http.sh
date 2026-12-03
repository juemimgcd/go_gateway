#!/bin/sh
set -eu
: "${GATEWAY_ORIGIN:?set the gateway origin}" "${DEMO_GATEWAY_KEY:?set the application key}"
post() {
  # Model aliases use the gateway's identifier alphabet, so they fit directly in a JSON string.
  case "$2" in
    ''|*[!a-zA-Z0-9._/-]*) echo "Invalid gateway model alias" >&2; exit 1 ;;
  esac
  curl --silent --show-error --fail-with-body -H "Authorization: Bearer $DEMO_GATEWAY_KEY" \
    -H 'Content-Type: application/json' -H 'anthropic-version: 2023-06-01' \
    -d "{\"model\":\"$2\",$3}" "$GATEWAY_ORIGIN/v1/$1"
  echo
}
post chat/completions "${CHAT_MODEL:-general-chat}" '"messages":[{"role":"user","content":"Hello"}]'
post responses "${RESPONSES_MODEL:-general-response}" '"input":"Hello"'
post messages "${MESSAGES_MODEL:-claude-text}" '"messages":[{"role":"user","content":"Hello"}],"max_tokens":32'
