import shutil
import subprocess
import time
from fractions import Fraction
from threading import Event, Thread
from types import SimpleNamespace
from urllib.parse import urlsplit

import av
import numpy as np
import pytest

from halo_server.media import rtsp
from halo_server.media.audio import NormalizedOpusEncoder
from halo_server.media.buffer import EncodedMediaBuffer, h264_nal_types
from halo_server.media.rtsp import (
    BufferedMediaConsumer,
    RtspMediaGateway,
    _mount_path,
    _passthrough_launch,
)


def test_rtsp_launch_is_h264_passthrough_with_normalized_mono_opus():
    launch = _passthrough_launch()

    assert "video/x-h264,stream-format=byte-stream,alignment=au" in launch
    assert "audio/x-opus,channel-mapping-family=0,channels=1,rate=48000" in launch
    assert "h264parse" in launch
    assert "rtph264pay" in launch
    assert "rtpopuspay" in launch
    assert "x264enc" not in launch
    assert "opusenc" not in launch


def test_rtsp_launch_parses_with_installed_gstreamer():
    from halo_server.media.rtsp import Gst

    Gst.init(None)
    pipeline = Gst.parse_launch(_passthrough_launch())
    pipeline.set_state(Gst.State.NULL)


@pytest.mark.parametrize("stall", ["paused", "slow-video", "slow-audio", "shutdown"])
def test_appsrc_pressure_bounds_both_tracks_and_rejoins_at_a_fresh_idr(monkeypatch, stall):
    gst = rtsp.Gst
    gst.init(None)
    # Stall real appsrc streaming threads at the parser/payloader inputs.
    sink = " ! fakesink sync=false async=false "
    launch = _passthrough_launch()[1:-1].replace("  appsrc name=asrc", sink + "appsrc name=asrc")
    pipeline = gst.parse_launch(launch + sink)
    sources = {"video": pipeline.get_by_name("vsrc"), "audio": pipeline.get_by_name("asrc")}
    paused = stall in ("paused", "shutdown")
    release, stopped, closed = Event(), Event(), Event()
    throttled, recovering, renewed = Event(), Event(), Event()
    observed = {track: [] for track in sources}
    arrived = {track: Event() for track in sources}

    def observe(_pad, info, track):
        if release.is_set():
            buf = info.get_buffer()
            observed[track].append(
                (buf.extract_dup(0, buf.get_size()), buf.has_flags(gst.BufferFlags.DISCONT))
            )
            arrived[track].set()
        elif stall == "slow-" + track:
            release.wait(3)
        return gst.PadProbeReturn.DROP

    for track, source in sources.items():
        source.get_static_pad("src").get_peer().add_probe(gst.PadProbeType.BUFFER, observe, track)
    now = 10.0
    history = EncodedMediaBuffer(clock=lambda: now, max_duration=60)
    old, delta, fresh = _h264_packets(frame_count=3, keyframe_interval=2)
    history.append_video(old, 0)
    for index in range(1, 451):
        history.append_video(delta.ljust(8192, b"\0"), index * 3000)
        last = history.append_audio(b"old", index * 960)
    read = history.read

    def track_read(**kwargs):
        if kwargs["after_sequence"] == last.sequence:
            throttled.set()
        if kwargs.get("maximum_age") is not None:
            recovering.set()
        return read(**kwargs)

    monkeypatch.setattr(history, "read", track_read)
    monkeypatch.setattr(rtsp, "LEASE_RENEW_INTERVAL", 0.01)
    monkeypatch.setattr(rtsp, "BUFFER_READ_TIMEOUT", 0.1)
    consumer = BufferedMediaConsumer(
        buffer=history,
        renew_callback=lambda: renewed.set() or True,
        close_callback=closed.set,
    )
    factory = rtsp._BufferedCameraFactory("42", lambda _: consumer)
    worker = Thread(
        target=factory._prepare_and_stream, args=(sources["video"], sources["audio"], stopped)
    )
    try:
        state = gst.State.PAUSED if paused else gst.State.PLAYING
        pipeline.set_state(state)
        assert pipeline.get_state(gst.SECOND)[1] == state
        worker.start()
        assert throttled.wait(1) and renewed.wait(1)
        for track, source in sources.items():
            level = source.get_property("current-level-bytes")
            assert level <= source.get_property("max-bytes")
            assert source.get_property("current-level-buffers") <= source.get_property(
                "max-buffers"
            )
            if paused:
                assert level == 0
            elif stall == "slow-" + track:
                assert level > 0
        now += 30
        if stall == "shutdown":
            stopped.set()
            assert closed.wait(0.5)
            return
        release.set()
        pipeline.set_state(gst.State.PLAYING)
        assert recovering.wait(1)
        history.append_audio(b"before-idr", 500 * 960, received_at=now - 0.5)
        history.append_video(delta, 500 * 3000, received_at=now - 0.5)
        boundary = history.append_video(fresh, 501 * 3000, received_at=now - 0.25)
        assert arrived["video"].wait(1)
        assert now - boundary.received_at <= rtsp.RESUME_MAXIMUM_AGE
        assert {5, 7, 8} <= h264_nal_types(fresh)
        assert observed["video"] == [(fresh, True)]
        # First audio arrives in a later read and still needs DISCONT.
        history.append_audio(b"after-idr", 501 * 960)
        assert arrived["audio"].wait(1)
        assert observed["audio"] == [(b"after-idr", True)]
    finally:
        stopped.set()
        release.set()
        if worker.ident is not None:
            worker.join(2)
        pipeline.set_state(gst.State.NULL)
    assert closed.is_set() and not worker.is_alive()


def test_rtsp_factory_requires_interleaved_tcp_transport():
    factory = rtsp._BufferedCameraFactory("42", lambda _camera_id: None)

    assert factory.get_protocols() == rtsp.GstRtsp.RTSPLowerTrans.TCP


def test_rtsp_gateway_requires_loopback_and_valid_port():
    with pytest.raises(ValueError, match="loopback"):
        RtspMediaGateway(host="0.0.0.0", port=18554, open_consumer=lambda _id: None)
    with pytest.raises(ValueError, match="port"):
        RtspMediaGateway(host="127.0.0.1", port=65536, open_consumer=lambda _id: None)


def test_rtsp_gateway_fails_fast_when_required_gstreamer_element_is_missing(monkeypatch):
    gateway = RtspMediaGateway(
        host="127.0.0.1",
        port=0,
        open_consumer=lambda _id: None,
    )
    monkeypatch.setattr(rtsp, "_missing_rtsp_elements", lambda: ("h264parse",))

    with pytest.raises(rtsp.RtspGatewayError, match="h264parse"):
        gateway.start()

    assert gateway.bound_port is None


def test_rtsp_rejects_appsrc_without_queue_limits_before_binding(monkeypatch):
    gateway = RtspMediaGateway(host="127.0.0.1", port=0, open_consumer=lambda _id: None)

    class OlderSource:
        def find_property(self, name):
            return None if name == "max-buffers" else object()

    monkeypatch.setattr(rtsp.Gst.ElementFactory, "make", lambda name: OlderSource())
    with pytest.raises(rtsp.RtspGatewayError, match="appsrc 1.20"):
        gateway.start()
    assert gateway.bound_port is None


def test_rtsp_mount_does_not_expose_ring_camera_id():
    path = _mount_path("sensitive-ring-device-id")

    assert path.startswith("/halo/")
    assert "sensitive" not in path
    assert len(path) == len("/halo/") + 24


def test_media_configure_does_not_wait_for_consumer_acquisition():
    rtsp.Gst.init(None)
    open_started = Event()
    allow_open = Event()
    consumer_closed = Event()
    callback_returned = Event()

    class FakeSource:
        def __init__(self):
            self.signals = []

        def emit(self, signal, *_args):
            self.signals.append(signal)
            return rtsp.Gst.FlowReturn.OK

    video_source = FakeSource()
    audio_source = FakeSource()

    class FakeElement:
        def get_by_name(self, name):
            return video_source if name == "vsrc" else audio_source

    class FakeMedia:
        def __init__(self):
            self.handlers = {}

        def get_element(self):
            return FakeElement()

        def connect(self, signal, callback):
            self.handlers[signal] = callback

    media = FakeMedia()

    def open_consumer(_camera_id):
        open_started.set()
        assert allow_open.wait(1)
        return BufferedMediaConsumer(
            buffer=object(),
            renew_callback=lambda: True,
            close_callback=consumer_closed.set,
        )

    factory = rtsp._BufferedCameraFactory("42", open_consumer)

    def configure():
        factory._on_media_configure(None, media)
        callback_returned.set()

    context_thread = Thread(target=configure)
    context_thread.start()
    try:
        assert open_started.wait(0.5)
        assert callback_returned.wait(0.2)
        media.handlers["unprepared"](media)
    finally:
        allow_open.set()
        context_thread.join(timeout=1)
        factory.stop_workers()

    assert not context_thread.is_alive()
    assert consumer_closed.wait(0.5)
    assert video_source.signals == ["end-of-stream"]
    assert audio_source.signals == ["end-of-stream"]


def _media():
    source = SimpleNamespace(emit=lambda *args: rtsp.Gst.FlowReturn.OK)
    element = SimpleNamespace(get_by_name=lambda _name: source)
    return SimpleNamespace(get_element=lambda: element, connect=lambda *args: None)


def test_rtsp_worker_registration_is_atomic_with_shutdown(monkeypatch):
    rtsp.Gst.init(None)
    factory = rtsp._BufferedCameraFactory("42", lambda _: None)
    starting, resume, retired = Event(), Event(), Event()
    errors = []
    start = Thread.start

    def hold(thread):
        if thread.name.startswith("halo-rtsp-"):
            starting.set()
            assert resume.wait(2)
        start(thread)

    def stop():
        try:
            factory.stop_workers()
        except Exception as error:
            errors.append(error)
        finally:
            retired.set()

    monkeypatch.setattr(Thread, "start", hold)
    configure = Thread(target=factory._on_media_configure, args=(None, _media()))
    configure.start()
    assert starting.wait(1)
    stopper = Thread(target=stop)
    stopper.start()
    try:
        assert not retired.wait(0.05)
    finally:
        resume.set()
        configure.join(2)
        stopper.join(2)
    assert retired.is_set() and not errors and not factory._workers
    starting.clear()
    factory._on_media_configure(None, _media())
    assert not starting.is_set()


def test_rtsp_failed_worker_start_cannot_leave_an_unjoinable_worker(monkeypatch):
    rtsp.Gst.init(None)
    factory = rtsp._BufferedCameraFactory("42", lambda _: None)

    def fail(_thread):
        raise RuntimeError("thread creation failed")

    monkeypatch.setattr(Thread, "start", fail)
    factory._on_media_configure(None, _media())
    assert not factory._workers
    factory.stop_workers()


@pytest.mark.parametrize("operation", ["remove", "rotate", "stop"])
def test_rtsp_descriptor_does_not_wait_for_consumer_release(operation):
    release, closing, opened, observed = Event(), Event(), Event(), Event()
    receipts = []

    def close():
        closing.set()
        release.wait(3)

    def open_consumer(_):
        opened.set()
        return BufferedMediaConsumer(
            buffer=SimpleNamespace(wait_until_ready=lambda seconds: release.wait(seconds)),
            renew_callback=lambda: True,
            close_callback=close,
        )

    gateway = RtspMediaGateway(host="127.0.0.1", port=0, open_consumer=open_consumer)
    gateway.start(["42", "43"])
    factory = gateway._factories["42"]
    factory._on_media_configure(None, _media())
    assert opened.wait(1)
    action = {
        "remove": lambda: gateway.sync_cameras(["43"]),
        "rotate": gateway.rotate_credentials,
        "stop": gateway.stop,
    }[operation]
    updating = Thread(target=action)

    def inspect():
        receipts.append(gateway.stream_descriptor("43"))
        observed.set()

    reading = Thread(target=inspect)
    try:
        updating.start()
        assert closing.wait(1)
        reading.start()
        assert observed.wait(0.5)
        assert (receipts[0] is None) == (operation == "stop")
        assert updating.is_alive()
    finally:
        release.set()
        updating.join(2)
        if reading.ident is not None:
            reading.join(2)
        gateway.stop()
    assert not updating.is_alive() and not factory._workers
    opened.clear()
    factory._on_media_configure(None, _media())
    assert not opened.is_set()


@pytest.mark.parametrize("operation", ["remove", "rotate", "stop"])
@pytest.mark.parametrize("phase", ["open", "renew", "close"])
def test_rtsp_retries_timed_out_workers_before_reporting_shutdown(monkeypatch, operation, phase):
    entered, resume = Event(), Event()
    closed = []
    monkeypatch.setattr(rtsp, "WORKER_STOP_TIMEOUT", 0.08)
    monkeypatch.setattr(rtsp, "LEASE_RENEW_INTERVAL", 0)

    def hold(stage):
        if stage == phase:
            entered.set()
            assert resume.wait(3)
        return True

    def close():
        hold("close")
        closed.append(True)

    def open_consumer(_):
        hold("open")
        return BufferedMediaConsumer(
            buffer=SimpleNamespace(
                wait_until_ready=lambda seconds: True,
                snapshot=lambda: SimpleNamespace(packets=(), payload_bytes=0),
                read=lambda **kwargs: SimpleNamespace(packets=(), resynchronized=False),
            ),
            renew_callback=lambda: hold("renew") and phase != "close",
            close_callback=close,
        )

    gateway = RtspMediaGateway(host="127.0.0.1", port=0, open_consumer=open_consumer)
    gateway.start(["42"])
    factory = gateway._factories["42"]
    factory._on_media_configure(None, _media())
    action = {
        "remove": lambda: gateway.sync_cameras([]),
        "rotate": gateway.rotate_credentials,
        "stop": gateway.stop,
    }[operation]
    try:
        assert entered.wait(1)
        worker = next(iter(factory._workers))
        with pytest.raises(rtsp.RtspGatewayError, match="worker cleanup is incomplete"):
            action()
        assert factory in gateway._retiring
        assert (gateway.stream_descriptor("42") is not None) == (operation == "rotate")
        with pytest.raises(rtsp.RtspGatewayError, match="worker cleanup is incomplete"):
            gateway.stop()
        assert factory in gateway._retiring and worker.is_alive() and not closed
        assert gateway.stream_descriptor("42") is None
        with pytest.raises(rtsp.RtspGatewayError, match="shutdown is incomplete"):
            gateway.start(["42"])
    finally:
        resume.set()
        gateway.stop()
    assert not gateway._retiring and not gateway._factories
    assert not worker.is_alive() and closed == [True]
    gateway.stop()


@pytest.mark.parametrize("callback_args", [(), (None,)], ids=["no-data", "null-data"])
def test_rtsp_stop_accepts_both_glib_idle_callback_signatures(monkeypatch, callback_args):
    gateway = RtspMediaGateway(host="127.0.0.1", port=0, open_consumer=lambda _: None)
    set_callback = rtsp.GLib.Source.set_callback
    results = []

    def register(source, callback):
        # Keep native dispatch on the gateway thread, varying only the arguments
        # that PyGObject supplies to the registered callback.
        def dispatch(*_args):
            result = callback(*callback_args)
            results.append(result)
            return result

        set_callback(source, dispatch)

    gateway.start()
    thread = gateway._thread
    try:
        with monkeypatch.context() as patch:
            patch.setattr(rtsp.GLib.Source, "set_callback", register)
            gateway.stop()
        assert results == [rtsp.GLib.SOURCE_REMOVE]
        assert not thread.is_alive()
    finally:
        if thread.is_alive():
            gateway._loop.quit()
            gateway.stop()


def test_rtsp_stop_reaches_gateway_thread_even_before_loop_run(monkeypatch):
    entered, resume = Event(), Event()
    gateway = RtspMediaGateway(host="127.0.0.1", port=0, open_consumer=lambda _: None)
    run = gateway._run_loop

    def delayed_start():
        entered.set()
        assert resume.wait(2)
        run()

    monkeypatch.setattr(rtsp, "WORKER_STOP_TIMEOUT", 0.1)
    monkeypatch.setattr(gateway, "_run_loop", delayed_start)
    gateway.start()
    thread = gateway._thread
    try:
        assert entered.wait(1)
        with pytest.raises(rtsp.RtspGatewayError, match="did not stop"):
            gateway.stop()
        resume.set()
        thread.join(1)
        assert not thread.is_alive()
    finally:
        resume.set()
        gateway.stop()


def test_rtsp_gateway_starts_syncs_and_returns_ephemeral_digest_url():
    gateway = RtspMediaGateway(
        host="127.0.0.1",
        port=0,
        open_consumer=lambda _id: None,
        password="temporary-secret",
    )
    try:
        gateway.start(["42"])

        descriptor = gateway.stream_descriptor("42")
        parsed = urlsplit(descriptor["url"])

        assert gateway.bound_port
        assert descriptor["prebuffer"] == 10_000
        assert descriptor["video"] == {"codec": "h264"}
        assert descriptor["audio"] == {"codec": "opus"}
        assert parsed.hostname == "127.0.0.1"
        assert parsed.port == gateway.bound_port
        assert parsed.username == "halo"
        assert parsed.password == "temporary-secret"
        assert parsed.path == _mount_path("42")

        previous_password = parsed.password
        gateway.rotate_credentials()
        rotated = urlsplit(gateway.stream_descriptor("42")["url"])
        assert rotated.password != previous_password

        gateway.sync_cameras(["43"])
        assert gateway.stream_descriptor("42") is None
        assert gateway.stream_descriptor("43") is not None
    finally:
        gateway.stop()


def test_rtsp_gateway_is_consumable_as_h264_and_opus():
    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg is None:
        pytest.skip("ffmpeg is unavailable")
    buffer = EncodedMediaBuffer()
    try:
        video_packets = _h264_packets()
    except Exception as exc:
        pytest.skip(f"test H.264 encoder is unavailable: {exc}")
    audio_encoder = NormalizedOpusEncoder()
    audio_packets = []
    silence = np.zeros(960, dtype="<i2").tobytes()
    for _index in range(150):
        audio_packets.extend(audio_encoder.encode(silence, 1, 48_000))
    for index, payload in enumerate(video_packets):
        buffer.append_video(payload, index * 3_000)
    for packet in audio_packets:
        buffer.append_audio(packet.payload, packet.rtp_timestamp)
    assert buffer.ready

    closed = Event()
    gateway = RtspMediaGateway(
        host="127.0.0.1",
        port=0,
        password="temporary-secret",
        open_consumer=lambda _camera_id: BufferedMediaConsumer(
            buffer=buffer,
            renew_callback=lambda: True,
            close_callback=closed.set,
        ),
    )
    try:
        gateway.start(["42"])
        descriptor = gateway.stream_descriptor("42")
        command = [
            ffmpeg,
            "-v",
            "info",
            "-i",
            descriptor["url"],
            "-t",
            "1",
            "-map",
            "0:v:0",
            "-map",
            "0:a:0",
            "-c",
            "copy",
            "-f",
            "null",
            "-",
        ]
        try:
            result = subprocess.run(
                command,
                capture_output=True,
                check=False,
                text=True,
                timeout=10,
            )
        except subprocess.TimeoutExpired as exc:
            pytest.fail(f"ffmpeg timed out:\n{exc.stderr or ''}")
    finally:
        gateway.stop()

    assert result.returncode == 0, result.stderr
    assert closed.wait(2)


def test_rtsp_gateway_waits_for_cold_camera_keyframe():
    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg is None:
        pytest.skip("ffmpeg is unavailable")
    buffer = EncodedMediaBuffer()
    try:
        video_packets = _h264_packets()
    except Exception as exc:
        pytest.skip(f"test H.264 encoder is unavailable: {exc}")
    audio_encoder = NormalizedOpusEncoder()
    audio_packets = []
    silence = np.zeros(960, dtype="<i2").tobytes()
    for _index in range(150):
        audio_packets.extend(audio_encoder.encode(silence, 1, 48_000))
    closed = Event()
    gateway = RtspMediaGateway(
        host="127.0.0.1",
        port=0,
        password="temporary-secret",
        open_consumer=lambda _camera_id: BufferedMediaConsumer(
            buffer=buffer,
            renew_callback=lambda: True,
            close_callback=closed.set,
        ),
    )
    try:
        gateway.start(["42"])
        descriptor = gateway.stream_descriptor("42")
        process = subprocess.Popen(
            [
                ffmpeg,
                "-v",
                "error",
                "-rtsp_transport",
                "tcp",
                "-i",
                descriptor["url"],
                "-t",
                "1",
                "-map",
                "0:v:0",
                "-map",
                "0:a:0",
                "-c",
                "copy",
                "-f",
                "null",
                "-",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        time.sleep(3)
        for index, payload in enumerate(video_packets):
            buffer.append_video(payload, index * 3_000)
        for packet in audio_packets:
            buffer.append_audio(packet.payload, packet.rtp_timestamp)
        _stdout, stderr = process.communicate(timeout=10)
    finally:
        gateway.stop()

    assert process.returncode == 0, stderr
    assert closed.wait(2)


def test_rtsp_gateway_replays_decoder_boundary_for_late_client():
    ffmpeg = shutil.which("ffmpeg")
    if ffmpeg is None:
        pytest.skip("ffmpeg is unavailable")
    try:
        video_packets = _h264_packets(frame_count=180, keyframe_interval=300)
    except Exception as exc:
        pytest.skip(f"test H.264 encoder is unavailable: {exc}")

    buffer = EncodedMediaBuffer()
    opened_consumers = []

    def open_consumer(_camera_id):
        consumer = BufferedMediaConsumer(
            buffer=buffer,
            renew_callback=lambda: True,
            close_callback=lambda: None,
        )
        opened_consumers.append(consumer)
        return consumer

    gateway = RtspMediaGateway(
        host="127.0.0.1",
        port=0,
        password="temporary-secret",
        open_consumer=open_consumer,
    )
    producer_stop = Event()
    first_client = None
    producer = None
    try:
        gateway.start(["42"])
        descriptor = gateway.stream_descriptor("42")
        first_client = subprocess.Popen(
            [
                ffmpeg,
                "-v",
                "error",
                "-rtsp_transport",
                "tcp",
                "-i",
                descriptor["url"],
                "-t",
                "5",
                "-map",
                "0:v:0",
                "-map",
                "0:a:0",
                "-c",
                "copy",
                "-f",
                "null",
                "-",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        def feed_media():
            audio_encoder = NormalizedOpusEncoder()
            silence = np.zeros(960, dtype="<i2").tobytes()
            started = time.monotonic()
            for index, payload in enumerate(video_packets):
                delay = started + index / 30 - time.monotonic()
                if producer_stop.wait(max(0.0, delay)):
                    return
                buffer.append_video(payload, index * 3_000)
                for _audio_frame in range(2):
                    for packet in audio_encoder.encode(silence, 1, 48_000):
                        buffer.append_audio(packet.payload, packet.rtp_timestamp)

        producer = Thread(target=feed_media, daemon=True)
        producer.start()

        deadline = time.monotonic() + 5
        while len(opened_consumers) < 1 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(opened_consumers) == 1
        time.sleep(1.5)

        late_client = subprocess.run(
            [
                ffmpeg,
                "-v",
                "error",
                "-rtsp_transport",
                "tcp",
                "-i",
                descriptor["url"],
                "-t",
                "0.5",
                "-map",
                "0:v:0",
                "-an",
                "-c:v",
                "copy",
                "-f",
                "h264",
                "-",
            ],
            capture_output=True,
            check=False,
            timeout=8,
        )
    finally:
        producer_stop.set()
        if producer is not None:
            producer.join(timeout=2)
        if first_client is not None:
            first_client.terminate()
            try:
                first_client.wait(timeout=3)
            except subprocess.TimeoutExpired:
                first_client.kill()
                first_client.wait(timeout=3)
        gateway.stop()

    assert late_client.returncode == 0, late_client.stderr.decode(errors="replace")
    assert len(opened_consumers) == 2
    assert 5 in h264_nal_types(late_client.stdout)


def _h264_packets(
    *,
    frame_count: int = 90,
    keyframe_interval: int = 30,
) -> list[bytes]:
    encoder = av.CodecContext.create("libx264", "w")
    encoder.width = 320
    encoder.height = 240
    encoder.pix_fmt = "yuv420p"
    encoder.time_base = Fraction(1, 30)
    encoder.framerate = Fraction(30, 1)
    encoder.options = {
        "preset": "ultrafast",
        "tune": "zerolatency",
        "x264-params": (f"keyint={keyframe_interval}:min-keyint={keyframe_interval}:scenecut=0"),
    }
    encoder.open()
    packets = []
    for index in range(frame_count):
        pixels = np.full((240, 320, 3), index % 255, dtype=np.uint8)
        frame = av.VideoFrame.from_ndarray(pixels, format="rgb24")
        frame.pts = index
        packets.extend(bytes(packet) for packet in encoder.encode(frame))
    packets.extend(bytes(packet) for packet in encoder.encode(None))
    return [packet for packet in packets if packet]
