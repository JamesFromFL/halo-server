"""Offline unit checks ensure measurement alignment cannot hide dropped frames."""
import importlib.util
from pathlib import Path
import unittest
import numpy as np

script = Path(__file__).resolve().parents[1] / "scripts/media_probe.py"
spec = importlib.util.spec_from_file_location("media_probe", script)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


class MediaMetricsTests(unittest.TestCase):
    def test_positive_delay_is_reported_not_discarded(self):
        x = np.random.default_rng(17).normal(size=20000) * .05
        y = np.concatenate([np.zeros(1024), x])
        result = m.audio_metrics(x, y)
        self.assertEqual(result["lag_samples"], 1024)
        self.assertEqual(result["aligned_samples"], len(x))
        self.assertEqual(result["mse"], 0)

    def test_missing_beginning_and_tail_are_reported(self):
        x = np.random.default_rng(19).normal(size=20000) * .05
        result = m.audio_metrics(x, x[512:-1024])
        self.assertEqual(result["lag_samples"], -512)
        self.assertEqual(result["aligned_samples"], len(x) - 1536)

    def test_gain_change_is_not_normalized_away(self):
        x = np.random.default_rng(23).normal(size=20000) * .05
        result = m.audio_metrics(x, x * .5)
        self.assertAlmostEqual(result["gain_ratio"], .5)
        self.assertAlmostEqual(result["snr_db"], 6.020599913, places=5)

    def test_invalid_fragment_box_is_rejected(self):
        with self.assertRaises(ValueError):
            m.mp4_boxes(b"\x00\x00\x00\x20mdatshort")


if __name__ == "__main__":
    unittest.main()
