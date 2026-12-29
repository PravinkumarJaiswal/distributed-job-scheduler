#!/usr/bin/env sh
set -eu
curl -sS -X POST http://localhost:8080/jobs \
  -H 'Content-Type: application/json' \
  -d '{"type":"echo","payload":{"message":"hello"},"priority":"high","max_attempts":3}'
