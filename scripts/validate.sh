#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")/.."
if [[ "${1:-}" != "--inside" ]]; then
  exec bash scripts/offline.sh bash scripts/validate.sh --inside
fi
python - <<'PY'
from pathlib import Path
names=[line.split(':')[0].strip() for line in Path('/proc/net/dev').read_text().splitlines() if ':' in line]
if names != ['lo'] or not __debug__:
    raise SystemExit('Private offline namespace with Python assertions enabled required')
PY
mkdir -p evidence
export OPENBLAS_NUM_THREADS=1
# Rebuild generated inputs on every run. Never reuse an old media comparison.
python scripts/media_probe.py --ffmpeg-only >evidence/media-probe.log 2>&1
status=0
node node_modules/typescript/bin/tsc --noEmit >evidence/typecheck.log 2>&1 || status=1
printf '%s\n' "$status" >evidence/typecheck.status
node --test --test-isolation=none --test-concurrency=1 --test-reporter=spec --test-reporter-destination=evidence/tests.log --test-reporter=junit --test-reporter-destination=evidence/tests.xml test/*.test.ts || status=1
python -m unittest discover -s test -p media_metrics_test.py -v >evidence/measurement-tests.log 2>&1 || status=1
python scripts/media_validate.py --ffmpeg-only >evidence/fragment-validation.log 2>&1 || status=1
python scripts/audio_matrix.py >evidence/audio-matrix.log 2>&1 || status=1
HALO_VALIDATION_EXIT="$status" python - <<'PY'
import hashlib,json,os,platform,subprocess,xml.etree.ElementTree as ET
from datetime import datetime,timezone
from pathlib import Path
root=Path.cwd(); cases=[]
if Path('evidence/tests.xml').exists():
    cases=list(ET.parse('evidence/tests.xml').getroot().iter('testcase'))
failures=[c.attrib.get('name') for c in cases if c.find('failure') is not None or c.find('error') is not None]
skips=[c.attrib.get('name') for c in cases if c.find('skipped') is not None]
ffmpeg_version=subprocess.check_output(['/usr/bin/ffmpeg','-version'],text=True).splitlines()
report=dict(created_at=datetime.now(timezone.utc).isoformat(),scope='Offline synthetic tests only; zero authorized or accessed physical cameras',
    node=subprocess.check_output(['node','--version'],text=True).strip(),python=platform.python_version(),
    typescript=subprocess.check_output(['node','node_modules/typescript/bin/tsc','--version'],text=True).strip(),
    media_engine=dict(version=ffmpeg_version[0],libraries=[line.strip() for line in ffmpeg_version if line.startswith(('libav','libsw'))],
      executable_sha256=hashlib.sha256(Path('/usr/bin/ffmpeg').read_bytes()).hexdigest()),
    behavioral_cases=len(cases),failures=failures,skips=skips,typecheck_passed=Path('evidence/typecheck.status').read_text().strip()=='0',
    commands_passed=os.environ['HALO_VALIDATION_EXIT']=='0' and bool(cases) and not failures and not skips,network_interfaces=['lo'],
    measurement_log=Path('evidence/measurement-tests.log').read_text(),
    fragment_receipt='evidence/media/validation.json',media_comparison='evidence/media/results.json',
    audio_matrix='evidence/audio-matrix/results.json',pipeline='evidence/pipeline.json')
Path('evidence/test-summary.json').write_text(json.dumps(report,indent=2))
files=[p for folder in ['src','test','scripts','docs'] for p in Path(folder).rglob('*') if p.is_file() and p.suffix in ['.ts','.py','.sh','.md']]
files += [Path(x) for x in ['package.json','package-lock.json','tsconfig.json','README.md']]
manifest={str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(files)}
Path('evidence/source-hashes.json').write_text(json.dumps(manifest,indent=2))
print(json.dumps({k:report[k] for k in ['behavioral_cases','failures','skips','typecheck_passed','commands_passed']}))
if not report['commands_passed']:
    raise SystemExit(1)
PY
