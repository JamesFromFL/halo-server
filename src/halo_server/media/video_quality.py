"""In-memory comparison of one scaled picture and its immediate H.264 output."""

import math
import re

import av
import numpy as np

_IDR = re.compile(rb"\x00\x00\x01[\x05\x25\x45\x65]")
# FFmpeg may label full-range H.264 output yuvj420p even when the
# corresponding encoder input is yuv420p with explicit full-range metadata.
# Both have a planar eight-bit luma plane. Keep its actual sample values.
_LUMA_FORMATS = {"yuv420p", "yuvj420p"}


class PictureComparison:
    """Own an independent decoder and two previous scalar contrast readings.

    No media leaves the comparison. The decoder keeps its own H.264 references.
    Each call discards the views of both pictures after computing the numbers.
    """

    __slots__ = ("_decoder", "_previous", "_size")

    def __init__(self):
        self._reset()

    def _reset(self):
        self._decoder = None
        self._previous = None
        self._size = None

    @staticmethod
    def _luma(frame):
        plane = frame.planes[0]
        return np.ndarray(
            (frame.height, frame.width), dtype=np.uint8, buffer=plane, strides=(plane.line_size, 1)
        )

    @staticmethod
    def _contrast(luma):
        # A stride coprime to 8 samples different positions in adjacent blocks.
        # Compare the block edge with two internal edges in each direction.
        def edge(lines, offset):
            delta = np.subtract(lines[:, offset::8], lines[:, offset - 1 : -1 : 8], dtype=np.int16)
            return float(np.abs(delta).mean())

        inside = boundary = 0.0
        for lines in (luma[::5], luma.T[::5]):
            inside += (edge(lines, 2) + edge(lines, 6)) / 4
            boundary += edge(lines, 8) / 2
        return round(100 * inside), round(100 * (boundary - inside))

    def compare(self, reference, payload: bytes) -> tuple[int, int, int, int, int, int, int] | None:
        """Return sampled PSNR in 0.01 dB (99.99 maximum), then three pairs.

        Each pair is source then output in 0.01 luma units. They measure fine
        detail, signed excess contrast on the 8-pixel grid, and signed change
        in detail since the last comparison. The first change is zero.
        """
        if (
            not isinstance(reference, av.VideoFrame)
            or reference.format.name not in _LUMA_FORMATS
            or reference.is_corrupt
            or not 16 <= reference.width <= 1920
            or not 16 <= reference.height <= 1080
            or not isinstance(payload, bytes)
            or not 0 < len(payload) <= 2 * 1024 * 1024
        ):
            self._reset()
            return None
        size = reference.width, reference.height
        if self._size != size:
            self._reset()
        try:
            if self._decoder is None:
                if not _IDR.search(payload):
                    return None
                self._decoder = av.CodecContext.create("h264", "r")
                self._decoder.thread_count = 1
                self._size = size
            frames = self._decoder.decode(av.Packet(payload))
            if len(frames) != 1 or self._decoder.has_b_frames:
                self._reset()
                return None
            frame = frames[0]
            if (
                frame.is_corrupt
                or frame.format.name not in _LUMA_FORMATS
                or (frame.width, frame.height) != size
            ):
                self._reset()
                return None
            source, output = self._luma(reference), self._luma(frame)
            delta = np.subtract(source[::5, ::5], output[::5, ::5], dtype=np.int32)
            mse = float(np.mean(delta * delta))
            psnr = 9999 if mse == 0 else min(9999, round(1000 * math.log10(255**2 / mse)))
            before, source_block = self._contrast(source)
            after, output_block = self._contrast(output)
            last_before, last_after = self._previous or (before, after)
            self._previous = before, after
            return (
                psnr,
                before,
                after,
                source_block,
                output_block,
                before - last_before,
                after - last_after,
            )
        except (av.error.FFmpegError, ValueError, OverflowError):
            self._reset()
            return None
