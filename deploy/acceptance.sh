#!/usr/bin/env bash
# Сохраняем журнал каждого этапа даже при остановке на первой ошибке.
set -euo pipefail
out=$(mktemp -d "${TMPDIR:-/tmp}/duro-acceptance.XXXXXXXX")
echo "Результаты: $out"
cd "$(dirname "$0")/.."
cargo build --manifest-path execution/Cargo.toml --locked --bin duro-worker
python3 storage/e2e/run.py --artifacts "$out/gateway" 2>&1 | tee "$out/gateway.log"
python3 storage/e2e/check.py --worker execution/target/debug/duro-worker 2>&1 | tee "$out/storage.log"
bash storage/e2e/patroni.sh 2>&1 | tee "$out/patroni.log"
python3 deploy/check.py 2>&1 | tee "$out/compose.log"
