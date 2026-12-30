"""Check the numeric gates used by the two-minute offline live video validation."""

import runpy
from pathlib import Path

tool = runpy.run_path(str(Path(__file__).resolve().parents[1] / "tools/validate_live_video.py"))


def steady_trial():
    trial = tool["Trial"](960, 960, 299)
    trial.sizes = [1000] * 72
    trial.idrs = [0]
    trial.times = [12] * 72
    trial.encode_times = [8] * 72
    trial.detail = [90] * 72
    trial.output_contrast = [200] * 72
    trial.psnr = [38] * 72
    return trial


def test_source_refresh_alone_is_not_an_output_dip():
    trial = steady_trial()
    trial.detail[50] = 65  # Higher input contrast at the second source IDR.
    report = trial.summary("static")
    assert report["source_idrs"] == 2
    assert report["worst_output_dip_percent"] == 0
    assert report["peak_one_second_bytes"] == 24000
    assert report["failures"] == []

    trial.idrs.append(48)
    trial.output_contrast[48] = 140
    trial.sizes[47] += 7000
    trial.sizes[48] += 7000
    report = trial.summary("static")
    assert report["worst_output_dip_percent"] == 30
    assert report["worst_dip_frame"] == 48
    assert report["peak_one_second_bytes"] == 38000  # Crosses a fixed second boundary.
    assert set(report["failures"]) == {"only_start_idr", "worst_dip", "rolling_bitrate"}

    trial.idrs = [0]
    trial.output_contrast = [140] * 72
    trial.sizes = [1000] * 72
    trial.times = [45] * 72
    trial.detail = [44] * 72
    trial.psnr = [25] * 72
    assert set(trial.summary("static")["failures"]) == {
        "mean_detail",
        "mean_psnr",
        "realtime_p95",
    }


def test_dark_startup_has_an_absolute_floor_but_still_reports_small_dips():
    trial = steady_trial()
    trial.output_contrast = [24] * 72
    trial.output_contrast[3] = 20
    report = trial.summary("night")
    assert report["worst_output_dip_percent"] == 16.67
    assert report["worst_dip_luma"] == 0.04
    assert report["worst_dip_frame"] == 3
    assert report["worst_steady_dip_percent"] == 0
    assert report["failures"] == []

    trial.output_contrast[3] = 19
    assert trial.summary("night")["failures"] == ["worst_dip"]
    trial.output_contrast[3] = 20
    trial.output_contrast[24] = 20
    report = trial.summary("night")
    assert report["worst_steady_dip_percent"] == 16.67
    assert report["failures"] == ["worst_dip"]


def test_offline_stream_crosses_source_gop_and_old_encoder_keyframe_bound():
    trial = tool["Trial"](480, 480, 132)
    for index, packet in enumerate(tool["source"]("static", 66)):
        trial.measure(index, packet)
    report = trial.summary("static")
    assert report["frames"] == 66
    assert report["source_idrs"] == 2
    assert report["output_idr_frames"] == [0]
    assert 0 < report["peak_one_second_bytes"] <= 132000 // 8
