#!/usr/bin/env python3
"""Further offline validation of fixed synthetic artifacts; no fixture regeneration."""
import argparse
import json
from pathlib import Path
import numpy as np
import media_probe as m


def packets(path):
    raw, _ = m.run(["/usr/bin/ffprobe", "-v", "error", "-show_packets", "-show_data_hash", "sha256", "-of", "json", str(path)], "packet-hashes-" + path.name)
    return [x for x in json.loads(raw)["packets"] if x["codec_type"] == "audio"]


def main():
    interfaces = [x.split(":")[0].strip() for x in Path("/proc/net/dev").read_text().splitlines()[2:]]
    assert interfaces == ["lo"], interfaces
    manifest = json.loads((m.FIX / "fragments.json").read_text())
    if len(manifest) != 2 or sum("video-only" in entry["path"] for entry in manifest) != 1:
        raise ValueError("Expected both audio/video and video-only fragment fixtures")
    proof = m.OUT / "fragment-probes"
    proof.mkdir(parents=True, exist_ok=True)
    for entry in manifest:
        init = (m.ROOT / entry["init"]["path"]).read_bytes()
        count = 0
        for fragment in entry["fragments"]:
            path = proof / (Path(entry["path"]).stem + "-" + Path(fragment["path"]).name + ".mp4")
            path.write_bytes(init + (m.ROOT / fragment["path"]).read_bytes())
            info = m.probe(path)
            frames = info.get("frames", [x for x in info.get("packets_and_frames", []) if x.get("type") == "frame"])
            by_track = {}
            for kind in ("video", "audio"):
                track = [x for x in frames if x.get("media_type") == kind]
                if not track:
                    continue
                pts = [float(x["best_effort_timestamp_time"]) for x in track]
                by_track[kind] = dict(frames=len(track), first_pts=pts[0], last_pts=pts[-1],
                                      last_duration=float(track[-1].get("duration_time", 0)),
                                      first_keyframe=bool(track[0]["key_frame"]),
                                      strictly_increasing=all(b > a for a, b in zip(pts, pts[1:])))
            assert by_track["video"]["first_keyframe"] and by_track["video"]["frames"] == 30
            assert all(x["strictly_increasing"] for x in by_track.values())
            assert ("audio" in by_track) == ("video-only" not in entry["path"])
            count += by_track["video"]["frames"]
            fragment["validation"] = by_track
        assert count == 120
        entry["validated_video_frames"] = count
    # Remove only our obsolete generated fifth fragment, never a manifest member.
    obsolete = m.FIX / "fragmented/fragment-0005.m4s"
    if obsolete.exists() and not any(x["path"] == str(obsolete.relative_to(m.ROOT)) for x in manifest[0]["fragments"]):
        obsolete.unlink()
    (m.FIX / "fragments.json").write_text(json.dumps(manifest, indent=2))
    source_packets = packets(m.FIX / "source.mp4")
    source_hashes = [x["data_hash"] for x in source_packets]
    copies = {}
    source_audio = m.pcm(m.FIX / "source.mp4")
    parser = argparse.ArgumentParser()
    parser.add_argument("--ffmpeg-only", action="store_true")
    engines = ("ffmpeg",) if parser.parse_args().ffmpeg_only else ("ffmpeg", "gstreamer")
    for engine in engines:
        path = m.OUT / f"{engine}-copy.mp4"
        output_packets = packets(path)
        hashes = [x["data_hash"] for x in output_packets]
        audio = m.pcm(path)
        metric = m.audio_metrics(source_audio, audio)
        lag = metric["lag_samples"]
        aligned = audio[lag:] if lag >= 0 else audio
        source = source_audio if lag >= 0 else source_audio[-lag:]
        n = min(len(source), len(aligned))
        interior = m.audio_metrics(source[2048:n - 2048], aligned[2048:n - 2048])
        copies[engine] = dict(source_packet_count=len(source_packets), output_packet_count=len(output_packets),
                             all_packet_hashes_equal=hashes == source_hashes,
                             equals_source_after_first_packet=hashes == source_hashes[1:],
                             source_first_packet_pts=source_packets[0]["pts_time"],
                             output_first_packet_pts=output_packets[0]["pts_time"],
                             decode_vs_source=metric, interior_vs_source=interior,
                             interior_pcm_bitexact=bool(np.array_equal(source[2048:n - 2048], aligned[2048:n - 2048])))
    report = dict(scope="Synthetic per-fragment independent decode plus AAC packet/PCM accounting", network_interfaces=interfaces,
                  fragments=manifest, aac_copy=copies, script_sha256=m.digest(__file__))
    (m.OUT / "validation.json").write_text(json.dumps(report, indent=2))
    (m.OUT / "validation-commands.json").write_text(json.dumps(m.COMMANDS, indent=2))
    if not source_hashes or not copies["ffmpeg"]["all_packet_hashes_equal"]:
        raise ValueError("FFmpeg copy changed or dropped AAC packets")
    print(json.dumps({"fragment_cases": sum(len(e["fragments"]) for e in manifest),
                      "video_frames": sum(e["validated_video_frames"] for e in manifest),
                      "aac_copy": copies}), flush=True)


if __name__ == "__main__":
    main()
