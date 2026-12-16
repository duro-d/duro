#!/usr/bin/env bash
# Запускать на отдельной машине со свободными портами 5601–5603 и 5801–5803.
set -euo pipefail
cd "$(dirname "$0")/.."
export DURO_STORAGE_TEST_PATRONI_PROJECT=duro-storage-ha-ci-$$
export DURO_STORAGE_DATABASE_URL='postgres://postgres:duro-local@127.0.0.1:5601/postgres?sslmode=disable'
export DURO_STORAGE_PATRONI_NODES='http://127.0.0.1:5801|127.0.0.1:5601,http://127.0.0.1:5802|127.0.0.1:5602,http://127.0.0.1:5803|127.0.0.1:5603'
docker build -t duro-storage-patroni:4.1.6-pg18 patroni
lab=(docker compose -p "$DURO_STORAGE_TEST_PATRONI_PROJECT" -f compose.patroni.yaml)
trap '"${lab[@]}" down -v' EXIT
"${lab[@]}" up -d pg1 pg2 pg3
for i in {1..50}; do
  if go run ./cmd/storage -migrate; then break; fi
  if [ "$i" = 50 ]; then exit 1; fi
  sleep 2
done
go test ./internal/database -run '^TestPatroni(Durability|CanceledVerificationKeepsPoolGeneration|RecoveryUnderLoad)$' -count=1 -timeout=8m -v
