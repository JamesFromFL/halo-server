#!/usr/bin/env python3
"""Bounded, synthetic-only media qualification. Run inside an isolated namespace.

There are no external inputs or arbitrary command/pipeline arguments. Artifacts
are generated under fixtures/media and evidence/media. Requires NumPy and local
FFmpeg/FFprobe. Only the comparative run needs GStreamer.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import struct
import subprocess
import threading
import time
import wave

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
FIX = ROOT / "fixtures/media"
OUT = ROOT / "evidence/media"
FF = ["/usr/bin/ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin", "-y", "-threads", "2", "-filter_threads", "2", "-filter_complex_threads", "2"]
RATE, SECONDS, FPS = 48000, 4, 30
COMMANDS = []
FAILURES = []


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def run(args, label, output=None, timeout=45):
    """Measure one child with wait4, not cumulative RUSAGE_CHILDREN maxima."""
    started = time.monotonic()
    env = {**os.environ, "OMP_NUM_THREADS": "2", "OPENBLAS_NUM_THREADS": "2", "GST_DEBUG": "0"}
    cpus = sorted(os.sched_getaffinity(0))[:2]
    proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            env=env, preexec_fn=lambda: (os.setsid(), os.sched_setaffinity(0, cpus)))
    stdout, stderr = bytearray(), bytearray()
    stamps = {"first_output_seconds": None, "first_mdat_seconds": None}
    overflow = [False]

    def read_stdout():
        offset = 0
        while data := os.read(proc.stdout.fileno(), 65536):
            now = time.monotonic() - started
            if stamps["first_output_seconds"] is None:
                stamps["first_output_seconds"] = now
            stdout.extend(data)
            if len(stdout) > 64 * 1024 * 1024:
                overflow[0] = True
                os.killpg(proc.pid, signal.SIGKILL)
                break
            # First payload from a structurally framed MP4 mdat, not merely its init.
            while offset + 8 <= len(stdout):
                size, kind = struct.unpack_from(">I4s", stdout, offset)
                header = 8
                if size == 1:
                    if offset + 16 > len(stdout):
                        break
                    size = struct.unpack_from(">Q", stdout, offset + 8)[0]
                    header = 16
                if size < header:
                    break
                if kind == b"mdat" and offset + header < len(stdout) and stamps["first_mdat_seconds"] is None:
                    stamps["first_mdat_seconds"] = now
                if offset + size > len(stdout):
                    break
                offset += size

    def read_stderr():
        while data := os.read(proc.stderr.fileno(), 65536):
            if len(stderr) < 1024 * 1024:
                stderr.extend(data)

    threads = [threading.Thread(target=read_stdout), threading.Thread(target=read_stderr)]
    for thread in threads:
        thread.start()
    timed_out = False
    while True:
        pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
        if pid:
            break
        if time.monotonic() - started > timeout:
            timed_out = True
            os.killpg(proc.pid, signal.SIGKILL)
            _, status, usage = os.wait4(proc.pid, 0)
            break
        time.sleep(.002)
    proc.returncode = os.waitstatus_to_exitcode(status)
    for thread in threads:
        thread.join(timeout=2)
    proc.stdout.close()
    proc.stderr.close()
    wall = time.monotonic() - started
    result = dict(label=label, args=args, returncode=proc.returncode,
                  wall_seconds=wall, cpu_seconds=usage.ru_utime + usage.ru_stime,
                  peak_rss_kib=usage.ru_maxrss, cpu_affinity=cpus,
                  timed_out=timed_out, output_limit_exceeded=overflow[0],
                  output_bytes=len(stdout), stderr=stderr.decode(errors="replace"), **stamps)
    COMMANDS.append(result)
    if output is not None:
        Path(output).write_bytes(stdout)
    if proc.returncode or timed_out or overflow[0]:
        FAILURES.append(result)
        (OUT / "commands.json").write_text(json.dumps(COMMANDS, indent=2))
        raise RuntimeError(f"{label}: exit={proc.returncode} {result['stderr'][-2000:]}")
    return bytes(stdout), result


def audio_reference():
    t = np.arange(RATE * SECONDS, dtype=np.float64) / RATE
    rng = np.random.default_rng(20261117)
    # Quiet continuous ambience, changing tones/chirp, and two sync pulses.
    x = .10 * np.sin(2 * np.pi * 173 * t) + .08 * np.sin(2 * np.pi * 997 * t)
    x += .06 * np.sin(2 * np.pi * (420 * t + 310 * t * t))
    x += .014 * np.convolve(rng.normal(size=len(t) + 8), np.ones(9) / 3, "valid")
    for position in (RATE, 3 * RATE):
        x[position:position + 96] += .52 * np.hanning(96)
    x *= np.minimum(1, np.arange(len(x)) / 240)
    x *= np.minimum(1, np.arange(len(x))[::-1] / 240)
    assert np.max(np.abs(x)) < .95
    with wave.open(str(FIX / "audio-reference.wav"), "wb") as wav:
        wav.setparams((1, 2, RATE, 0, "NONE", "not compressed"))
        wav.writeframes(np.round(x * 32767).astype("<i2").tobytes())


def mp4_boxes(data):
    boxes, pos = [], 0
    while pos < len(data):
        if len(data) - pos < 8:
            raise ValueError("truncated MP4 box")
        size, kind = struct.unpack_from(">I4s", data, pos)
        header = 8
        if size == 1:
            size = struct.unpack_from(">Q", data, pos + 8)[0]
            header = 16
        if size == 0:
            size = len(data) - pos
        if size < header or pos + size > len(data):
            raise ValueError("invalid MP4 size")
        boxes.append((kind.decode("ascii"), pos, size))
        pos += size
    return boxes


def split_fragments(path):
    data = path.read_bytes()
    boxes = mp4_boxes(data)
    first = next(pos for kind, pos, _ in boxes if kind == "moof")
    folder = FIX / path.stem
    folder.mkdir(exist_ok=True)
    init = folder / "init.mp4"
    init.write_bytes(data[:first])
    fragments = []
    for index, (kind, pos, size) in enumerate(boxes):
        if kind != "moof":
            continue
        assert index + 1 < len(boxes) and boxes[index + 1][0] == "mdat"
        _, mpos, msize = boxes[index + 1]
        part = folder / f"fragment-{len(fragments) + 1:04d}.m4s"
        part.write_bytes(data[pos:mpos + msize])
        fragments.append(dict(path=str(part.relative_to(ROOT)), bytes=part.stat().st_size,
                              sha256=digest(part), isLast=False))
    assert fragments
    fragments[-1]["isLast"] = True
    return dict(path=str(path.relative_to(ROOT)), sha256=digest(path), boxes=boxes,
                init=dict(path=str(init.relative_to(ROOT)), bytes=init.stat().st_size, sha256=digest(init)), fragments=fragments)


def generate():
    audio_reference()
    run(FF + ["-f", "lavfi", "-i", f"testsrc2=size=1280x720:rate={FPS}:duration={SECONDS}",
              "-i", str(FIX / "audio-reference.wav"),
              "-vf", "drawbox=x=0:y=0:w=iw:h=ih:color=white:t=fill:enable='eq(n,30)+eq(n,90)'",
              "-map", "0:v", "-map", "1:a", "-c:v", "libx264", "-threads:v", "2",
              "-preset", "veryfast", "-tune", "zerolatency", "-profile:v", "baseline", "-pix_fmt", "yuv420p",
              "-b:v", "2500k", "-maxrate", "2500k", "-bufsize", "1250k", "-g", "30", "-keyint_min", "30", "-sc_threshold", "0",
              "-c:a", "aac", "-threads:a", "2", "-b:a", "96k", "-movflags", "+faststart", str(FIX / "source.mp4")], "fixture-source")
    run(FF + ["-i", str(FIX / "audio-reference.wav"), "-c:a", "libopus", "-threads:a", "2", "-application", "audio", "-b:a", "96k", "-frame_duration", "20", str(FIX / "source.opus")], "fixture-opus")
    run(FF + ["-i", str(FIX / "source.mp4"), "-map", "0:v", "-c:v", "copy", "-bsf:v", "h264_mp4toannexb", "-f", "h264", str(FIX / "video-source.h264")], "fixture-annexb")
    for audio, filename in ((True, "fragmented.mp4"), (False, "fragmented-video-only.mp4")):
        args = FF + ["-i", str(FIX / "source.mp4"), "-map", "0:v"]
        if audio:
            args += ["-map", "0:a"]
        args += ["-c", "copy", "-movflags", "frag_keyframe+empty_moov+default_base_moof", "-f", "mp4", str(FIX / filename)]
        run(args, "fixture-" + filename)
    manifest = [split_fragments(FIX / name) for name in ("fragmented.mp4", "fragmented-video-only.mp4")]
    (FIX / "fragments.json").write_text(json.dumps(manifest, indent=2))
    print(json.dumps({"fixtures_ready": str(FIX), "manifest": str(FIX / "fragments.json")}), flush=True)


def ff_command(convert):
    args = FF + ["-i", str(FIX / "source.mp4"), "-map", "0:v", "-map", "0:a"]
    if convert:
        args += ["-vf", "scale=640:360", "-c:v", "libx264", "-threads:v", "2", "-preset", "veryfast", "-tune", "zerolatency",
                 "-profile:v", "baseline", "-pix_fmt", "yuv420p", "-b:v", "800k", "-maxrate", "800k", "-bufsize", "400k",
                 "-g", "30", "-keyint_min", "30", "-sc_threshold", "0", "-c:a", "aac", "-threads:a", "2", "-b:a", "96k"]
    else:
        args += ["-c", "copy"]
    return args + ["-movflags", "frag_keyframe+empty_moov+default_base_moof", "-frag_duration", "1000000", "-flush_packets", "1", "-f", "mp4", "pipe:1"]


def gst_command(convert):
    args = ["/usr/bin/gst-launch-1.0", "-q", "-e", "filesrc", f"location={FIX / 'source.mp4'}", "!", "qtdemux", "name=d",
            "mp4mux", "name=m", "fragment-duration=1000", "streamable=true", "!", "fdsink", "fd=1", "sync=false",
            "d.video_0", "!", "queue", "max-size-time=0", "max-size-buffers=0", "max-size-bytes=16777216", "!", "h264parse", "!"]
    if convert:
        args += ["avdec_h264", "max-threads=2", "!", "videoscale", "!", "video/x-raw,width=640,height=360", "!",
                 "x264enc", "threads=2", "speed-preset=veryfast", "tune=zerolatency", "bitrate=800", "vbv-buf-capacity=500",
                 "key-int-max=30", "bframes=0", "option-string=scenecut=0:min-keyint=30", "!", "video/x-h264,profile=baseline", "!", "h264parse", "!"]
    args += ["m.video_0", "d.audio_0", "!", "queue", "max-size-time=0", "max-size-buffers=0", "max-size-bytes=16777216", "!", "aacparse", "!"]
    if convert:
        args += ["avdec_aac", "!", "audioconvert", "!", "avenc_aac", "threads=1", "bitrate=96000", "!", "aacparse", "!"]
    return args + ["m.audio_0"]


def probe(path):
    raw, _ = run(["/usr/bin/ffprobe", "-v", "error", "-count_frames", "-show_streams", "-show_packets", "-show_frames", "-of", "json", str(path)], "probe-" + path.name)
    return json.loads(raw)


def nals(path):
    data, _ = run(FF + ["-i", str(path), "-map", "0:v", "-c", "copy", "-bsf:v", "h264_mp4toannexb", "-f", "h264", "pipe:1"], "extract-nals-" + path.name)
    import re
    chunks = [x for x in re.split(b"\x00\x00\x00?\x01", data) if x]
    # AUD and SPS/PPS insertion may change transport packaging; VCL encodes picture.
    vcl = [x for x in chunks if x[0] & 31 in (1, 2, 3, 4, 5)]
    config = sorted(set(x for x in chunks if x[0] & 31 in (7, 8)))
    return vcl, config, data


def pcm(path, opus=False):
    raw, _ = run(FF + (["-c:a", "libopus"] if opus else []) + ["-i", str(path), "-map", "0:a", "-c:a", "pcm_s16le", "-ar", str(RATE), "-ac", "1", "-f", "s16le", "pipe:1"], "pcm-" + path.name)
    return np.frombuffer(raw, dtype="<i2").astype(np.float64) / 32768


def audio_metrics(reference, decoded):
    # Linear FFT correlation for a bounded lag; no gain compensation hides errors.
    size = 1 << (len(reference) + len(decoded) - 2).bit_length()
    correlation = np.fft.irfft(np.fft.rfft(decoded, size) * np.conj(np.fft.rfft(reference, size)), size)
    lags = np.arange(-RATE // 5, RATE // 5 + 1)
    lag = int(lags[np.argmax(correlation[lags % size])])
    a, b = (reference[:len(decoded) - lag], decoded[lag:]) if lag >= 0 else (reference[-lag:], decoded[:len(reference) + lag])
    length = min(len(a), len(b))
    a, b = a[:length], b[:length]
    mse = float(np.mean((a - b) ** 2))
    power = float(np.mean(a ** 2))
    return dict(reference_samples=len(reference), decoded_samples=len(decoded), aligned_samples=length,
                lag_samples=lag, lag_ms=1000 * lag / RATE, snr_db=10 * math.log10(power / max(mse, 1e-30)),
                gain_ratio=float(np.dot(a, b) / np.dot(a, a)), clipping_samples=int(np.sum(np.abs(decoded) >= 32767 / 32768)),
                peak=float(np.max(np.abs(decoded))), mse=mse)


def analyze(path, source_vcl, source_config, reference):
    p = probe(path)
    streams = p["streams"]
    frames = p.get("frames", [x for x in p.get("packets_and_frames", []) if x.get("type") == "frame"])
    packets = p.get("packets", [x for x in p.get("packets_and_frames", []) if x.get("type") == "packet"])
    video = [x for x in frames if x.get("media_type") == "video"]
    pts = [float(x["best_effort_timestamp_time"]) for x in video]
    steps = np.diff(pts)
    vcl, config, _ = nals(path)
    decoded = pcm(path)
    am = audio_metrics(reference, decoded)
    raw, _ = run(FF + ["-i", str(path), "-map", "0:v", "-vf", "scale=64:36,format=gray", "-fps_mode", "passthrough", "-f", "rawvideo", "pipe:1"], "sync-" + path.name)
    means = np.frombuffer(raw, dtype=np.uint8).reshape(-1, 36 * 64).mean(axis=1)
    flashes = [i for i, x in enumerate(means) if x > 230]
    audio_stream = next(x for x in streams if x["codec_type"] == "audio")
    # Decode alignment measures media pulse offset; add reported presentation start.
    audio_start = float(audio_stream.get("start_time", 0))
    sync = [dict(video_frame=i, video_pts=pts[i], reference_pulse_seconds=t,
                 estimated_audio_pts=audio_start + t + am["lag_samples"] / RATE,
                 audio_minus_video_ms=1000 * (audio_start + t + am["lag_samples"] / RATE - pts[i]))
            for i, t in zip(flashes, (1., 3.))]
    stream_summaries = [{k: s.get(k) for k in ("index", "codec_name", "profile", "codec_type", "width", "height", "pix_fmt", "r_frame_rate", "avg_frame_rate", "sample_rate", "channels", "start_time", "duration", "bit_rate", "nb_read_frames")} for s in streams]
    duration = pts[-1] - pts[0] + 1 / FPS
    vbytes = sum(int(x["size"]) for x in packets if x.get("stream_index") == 0)
    return dict(path=str(path.relative_to(ROOT)), sha256=digest(path), streams=stream_summaries,
                video_frames=len(video), expected_video_frames=FPS * SECONDS,
                missing_video_frames=FPS * SECONDS - len(video), duplicate_or_backward_pts=int(sum(steps <= 0)),
                video_pts_first=pts[0], video_pts_last=pts[-1], min_video_step=float(min(steps)), max_video_step=float(max(steps)),
                measured_video_bitrate_bps=vbytes * 8 / duration,
                encoded_h264_vcl_bitexact=(vcl == source_vcl), sps_pps_equal=(config == source_config),
                vcl_nal_count=len(vcl), audio=am, flash_frames=flashes, sync_markers=sync)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--ffmpeg-only", action="store_true",
                        help="Use only the selected FFmpeg backend for qualification")
    selected_only = parser.parse_args().ffmpeg_only
    FIX.mkdir(parents=True, exist_ok=True)
    OUT.mkdir(parents=True, exist_ok=True)
    interfaces = [x.split(":")[0].strip() for x in Path("/proc/net/dev").read_text().splitlines()[2:]]
    if interfaces != ["lo"]:
        raise RuntimeError(f"Run only in a network namespace with loopback, saw {interfaces}")
    version = {}
    for name, command in (("ffmpeg", ["/usr/bin/ffmpeg", "-version"]), ("gstreamer", ["/usr/bin/gst-launch-1.0", "--version"])):
        if selected_only and name != "ffmpeg":
            continue
        raw, _ = run(command, "version-" + name)
        version[name] = raw.decode()
    generate()
    reference = pcm(FIX / "audio-reference.wav")
    source_vcl, source_config, _ = nals(FIX / "source.mp4")
    analyses = [analyze(FIX / "source.mp4", source_vcl, source_config, reference)]
    trials = {}
    for engine, factory in (("ffmpeg", ff_command), ("gstreamer", gst_command)):
        if engine not in version:
            continue
        for convert in (False, True):
            label = engine + ("-transcode" if convert else "-copy")
            trials[label] = []
            for i in range(10):
                target = OUT / f"{label}.mp4" if i == 0 else None
                _, result = run(factory(convert), f"{label}-{i + 1:02d}", output=target)
                trials[label].append({k: result[k] for k in ("wall_seconds", "cpu_seconds", "peak_rss_kib", "first_output_seconds", "first_mdat_seconds", "output_bytes")})
            analyses.append(analyze(OUT / f"{label}.mp4", source_vcl, source_config, reference))
            print(json.dumps({"completed": label, "trials": 10}), flush=True)
    opus_reference = pcm(FIX / "source.opus", opus=True)
    opus = dict(ffmpeg_vs_input=audio_metrics(reference, opus_reference))
    if not selected_only:
        run(["/usr/bin/gst-launch-1.0", "-q", "filesrc", f"location={FIX / 'source.opus'}", "!", "oggdemux", "!", "opusdec", "apply-gain=false", "!", "audioconvert", "!", "audio/x-raw,format=S16LE,rate=48000,channels=1", "!", "wavenc", "!", "filesink", f"location={OUT / 'gstreamer-opus.wav'}"], "gstreamer-opus-decode")
        opus_gst = pcm(OUT / "gstreamer-opus.wav")
        opus.update(gstreamer_vs_input=audio_metrics(reference, opus_gst),
                    gstreamer_vs_ffmpeg_libopus=audio_metrics(opus_reference, opus_gst),
                    bitexact_pcm=bool(np.array_equal(opus_reference, opus_gst)))
    summaries = {}
    for label, data in trials.items():
        summaries[label] = {key: dict(median=float(np.median([x[key] for x in data])), p95=float(np.percentile([x[key] for x in data], 95)), minimum=min(x[key] for x in data), maximum=max(x[key] for x in data)) for key in data[0]}
    report = dict(scope="Synthetic offline file-fed media proof, not Ring/WebRTC/SRTP/HomeKit interoperability or live latency", network_interfaces=interfaces,
                  fixture=dict(seed=20261117, duration_seconds=SECONDS, video_fps=FPS, audio_rate=RATE), versions=version,
                  source_sha256=digest(__file__), analysis=analyses, trial_count=10, trials=trials, summaries=summaries,
                  opus=opus,
                  failures=FAILURES)
    (OUT / "results.json").write_text(json.dumps(report, indent=2))
    (OUT / "commands.json").write_text(json.dumps(COMMANDS, indent=2))
    # Assertions are material acceptance checks, not just successful exit codes.
    for a in analyses:
        assert a["video_frames"] == 120 and a["duplicate_or_backward_pts"] == 0, a
        assert a["flash_frames"] == [30, 90], a
        assert a["audio"]["clipping_samples"] == 0 and a["audio"]["snr_db"] > 20, a
        if "-copy" in a["path"]:
            assert a["encoded_h264_vcl_bitexact"] and a["sps_pps_equal"], a
    print(json.dumps({"finished": str(OUT / 'results.json'), "failures": len(FAILURES)}), flush=True)


if __name__ == "__main__":
    main()
