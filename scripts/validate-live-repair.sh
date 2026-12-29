#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
if [[ "${1:-}" != "--inside" ]]; then
  exec bash scripts/offline.sh bash scripts/validate-live-repair.sh --inside
fi
python - <<'PY'
from pathlib import Path
interfaces=[line.split(':')[0].strip() for line in Path('/proc/net/dev').read_text().splitlines() if ':' in line]
assert interfaces==['lo'], 'Private loopback-only namespace required'
PY

# Deliberately excludes motion, recording, HDS and HKSV execution. Preserve the
# historical complete-suite receipt; this phase qualifies only Live View repair.
out=evidence/live-repair-2026-11-19
mkdir -p "$out"
rm -f -- "$out/tests.xml" "$out/tests.log"
status=0
node node_modules/typescript/bin/tsc --noEmit >"$out/typecheck.log" 2>&1 || status=1
printf '%s\n' "$status" >"$out/typecheck.status"
node --test --test-isolation=none --test-concurrency=1 \
  --test-reporter=spec --test-reporter-destination="$out/tests.log" \
  --test-reporter=junit --test-reporter-destination="$out/tests.xml" \
  test/capture-process.test.ts test/guarded-live-failure.test.ts \
  test/homekit-live.test.ts test/homekit-live-failure.test.ts test/homekit-live-lifecycle.test.ts \
  test/live.test.ts test/live-srtp.test.ts test/live-selection-metrics.test.ts test/live-availability.test.ts \
  test/media-failure.test.ts test/media-input-pump.test.ts \
  test/media-input-backpressure.test.ts test/media-relay.test.ts test/media-legacy-opus-clock.test.ts \
  test/media-live-source-clock.test.ts test/media-audio-field-clock.test.ts test/media-live-clock-failure.test.ts \
  test/media-live.test.ts test/media-live-cancellation.test.ts test/media-live-owner-failure.test.ts \
  test/media-live-clock.test.ts test/media-live-opus.test.ts \
  test/media-opus-stereo-startup.test.ts \
  test/metrics.test.ts test/physical-run-claim.test.ts test/source-analysis.test.ts \
  test/qualification-stop.test.ts test/safety.test.ts \
  test/worker-rpc.test.ts test/worker-supervisor.test.ts || status=1

# Run the unchanged nine-case decoder regression in a separate evidence folder.
python - <<'PY' >"$out/audio-matrix.log" 2>&1 || status=1
import sys
from pathlib import Path
sys.path.insert(0, str(Path('scripts').resolve()))
import audio_matrix
audio_matrix.OUT = Path('evidence/live-repair-2026-11-19/audio-matrix').resolve()
audio_matrix.main()
PY

HALO_LIVE_VALIDATION_EXIT="$status" python - <<'PY'
import hashlib,json,os,subprocess,xml.etree.ElementTree as ET
from datetime import datetime,timezone
from pathlib import Path
out=Path('evidence/live-repair-2026-11-19')
interfaces=[line.split(':')[0].strip() for line in Path('/proc/net/dev').read_text().splitlines() if ':' in line]
assert interfaces==['lo'], 'Private loopback-only namespace required'
cases=list(ET.parse(out/'tests.xml').getroot().iter('testcase')) if (out/'tests.xml').exists() else []
failures=[c.attrib.get('name') for c in cases if c.find('failure') is not None or c.find('error') is not None]
skips=[c.attrib.get('name') for c in cases if c.find('skipped') is not None]
files=[p for folder in ['src','test','scripts','docs'] for p in Path(folder).rglob('*') if p.is_file() and p.suffix in ['.ts','.py','.sh','.md']]
files += [Path(p) for p in ['README.md','RESULTS.md','package.json','package-lock.json','tsconfig.json']]
manifest={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(files)}
(out/'source-hashes.json').write_text(json.dumps(manifest,indent=2))
report=dict(created_at=datetime.now(timezone.utc).isoformat(),
    scope='Offline generated Live View, audio, ownership and safety tests only; no hardware or account access; motion/HKSV testing paused',
    behavioral_cases=len(cases), failures=failures, skips=skips,
    typecheck_passed=(out/'typecheck.status').read_text().strip()=='0',
    commands_passed=os.environ['HALO_LIVE_VALIDATION_EXIT']=='0' and bool(cases),
    network_interfaces=interfaces,
    node=subprocess.check_output(['node','--version'],text=True).strip(),
    typescript=subprocess.check_output(['node','node_modules/typescript/bin/tsc','--version'],text=True).strip(),
    ffmpeg=subprocess.check_output(['/usr/bin/ffmpeg','-version'],text=True).splitlines()[0],
    ffmpeg_sha256=hashlib.sha256(Path('/usr/bin/ffmpeg').read_bytes()).hexdigest(),
    audio_matrix='evidence/live-repair-2026-11-19/audio-matrix/results.json',
    source_manifest='evidence/live-repair-2026-11-19/source-hashes.json',
    prior_full_suite='evidence/test-summary.json')
(out/'test-summary.json').write_text(json.dumps(report,indent=2))
print(json.dumps({k:report[k] for k in ['behavioral_cases','failures','skips','typecheck_passed','commands_passed']}))
PY
exit "$status"
