#!/bin/bash
# Runs the tests in a Bitcart checkout with its web, otel and test dependencies.
# Needs Postgres and Redis, configured with Bitcart's DB_* and REDIS_URL variables.
#   tests/run.sh PATH_TO_BITCART [pytest arguments]
set -euo pipefail
plugin=$(cd "$(dirname "$0")/.." && pwd)
bitcart=$(cd "$1" && pwd)
shift
mkdir -p "$bitcart/modules/tronergy"
touch "$bitcart/modules/tronergy/__init__.py"
ln -sfn "$plugin/src/backend/tron_energy" "$bitcart/modules/tronergy/tron_energy"
ln -sf "$plugin/tests/test_tron_energy.py" "$bitcart/tests/test_tron_energy.py"
cd "$bitcart"
# One process: the pause is shared through Redis
exec .venv/bin/python -m pytest tests/test_tron_energy.py --no-cov -n 0 "$@"
