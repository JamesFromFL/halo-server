#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
if [[ "${1:-}" != "--inside" ]]; then
  exec unshare --user --map-root-user --net --fork bash "$0" --inside "$@"
fi
shift
# A fail-closed network boundary. /sys/class/net can reflect the host mount;
# /proc/net/dev describes this process's actual network namespace.
python - <<'PY'
from pathlib import Path
names = [line.split(':')[0].strip() for line in Path('/proc/net/dev').read_text().splitlines() if ':' in line]
if names != ['lo']:
    raise SystemExit('REFUSED: offline tests require a private loopback-only network namespace')
PY
ip link set lo up
export PATH="$PWD/.runtime/node-v24.22.3-linux-x64/bin:$PATH"
export HALO_PROTOTYPE_OFFLINE=1
export NO_COLOR=1
if [[ $# -eq 0 ]]; then
  exec node --test --test-isolation=none --test-concurrency=1 test/*.test.ts
fi
exec "$@"
