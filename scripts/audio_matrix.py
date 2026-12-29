#!/usr/bin/env python3
"""Generated Opus only. Exposes decoder mode differences; not a Ring-audio test."""
import hashlib
import json
from pathlib import Path
import subprocess
import numpy as np
from media_probe import audio_metrics

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'evidence/audio-matrix'
FF = ['ffmpeg', '-v', 'error', '-nostdin', '-y', '-threads', '2', '-filter_threads', '2']

def run(args):
    return subprocess.run(args, capture_output=True, timeout=15, check=True).stdout

def modes(path):
    data = path.read_bytes(); offset = 0; pending = bytearray(); counts = {}
    while offset < len(data):
        assert data[offset:offset+4] == b'OggS'
        n = data[offset+26]; segments = data[offset+27:offset+27+n]; pos = offset+27+n
        for length in segments:
            pending.extend(data[pos:pos+length]); pos += length
            if length < 255:
                if not pending.startswith((b'OpusHead', b'OpusTags')):
                    configuration = pending[0] >> 3
                    mode = 'SILK' if configuration < 12 else 'HYBRID' if configuration < 16 else 'CELT'
                    counts[mode] = counts.get(mode, 0) + 1
                pending.clear()
        offset = pos
    return counts

def main():
    interfaces = [x.split(':')[0].strip() for x in Path('/proc/net/dev').read_text().splitlines() if ':' in x]
    assert interfaces == ['lo'], 'Private offline network namespace required'
    OUT.mkdir(parents=True, exist_ok=True)
    source = ROOT / 'fixtures/media/audio-reference.wav'
    raw = run(FF + ['-i', str(source), '-f', 's16le', '-ac', '1', '-ar', '48000', 'pipe:1'])
    reference = np.frombuffer(raw, dtype='<i2').astype(float) / 32768
    results = []
    cases = [(16000, 1, 16, 20), (16000, 1, 16, 40), (16000, 1, 16, 60),
             (24000, 1, 24, 20), (24000, 1, 24, 40), (48000, 1, 64, 10),
             (48000, 1, 64, 20), (48000, 2, 64, 20), (48000, 1, 96, 2.5)]
    for rate, channels, kbps, frame_ms in cases:
        stem = f'{rate}-{channels}-{kbps}-{frame_ms}'
        path = OUT / f'{stem}.opus'
        command = FF + ['-i', str(source), '-ac', str(channels), '-ar', str(rate), '-c:a', 'libopus',
            '-b:a', f'{kbps}k', '-application', 'voip', '-frame_duration', str(frame_ms),
            '-fec', '1', '-packet_loss', '10', '-dtx', '0', str(path)]
        run(command)
        decoded = {}
        for codec in ['libopus', 'opus']:
            output = run(FF + ['-c:a', codec, '-i', str(path), '-ac', '1', '-ar', '48000', '-f', 's16le', 'pipe:1'])
            decoded[codec] = np.frombuffer(output, dtype='<i2').astype(float) / 32768
        results.append(dict(input_rate=rate, channels=channels, bitrate_kbps=kbps, frame_ms=frame_ms,
            opus_modes=modes(path), fec_requested=True, packet_loss_simulated=False,
            reference_decoder='libopus', natural_reference=audio_metrics(reference, decoded['libopus']),
            native_ffmpeg_vs_libopus=audio_metrics(decoded['libopus'], decoded['opus']),
            exact_pcm=np.array_equal(decoded['libopus'], decoded['opus']),
            encoded_sha256=hashlib.sha256(path.read_bytes()).hexdigest(), command=command))
    report = dict(scope='Generated codec matrix, not Ring firmware or listening quality. FEC encoding requested; LBRR bits not independently parsed; no packets dropped.',
        cases=results, all_reference_decode_completed=True)
    for case in results:
        assert case['natural_reference']['clipping_samples'] == 0
        assert case['natural_reference']['decoded_samples'] == 192000
    # Preserve the known-bad encoded bytes as a regression fixture. An update
    # fixing the native decoder is allowed; do not require it to remain broken.
    report['known_bad_native_case'] = '24000-1-24-40.opus'
    report['decision'] = 'Use explicit libopus for Opus decode; automatic codec choice is not qualified.'
    (OUT/'results.json').write_text(json.dumps(report, indent=2))
    assert any('SILK' in r['opus_modes'] for r in results)
    print(json.dumps({'cases':len(results), 'modes':[r['opus_modes'] for r in results],
        'native_exact_matches':sum(r['exact_pcm'] for r in results), 'report':str(OUT/'results.json')}))

if __name__ == '__main__': main()
