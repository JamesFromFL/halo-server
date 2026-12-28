from halo_server.ring.devices import summarize_cameras, summarize_device, summarize_push_enrollment


class FakeCamera:
    id = 42
    name = "Front Door"
    family = "doorbots"
    kind = "lpd_v4"
    model = "Doorbell Pro"
    subscribed = True
    connection_status = "online"
    battery_life = "89"
    motion_detection = True

    def has_capability(self, capability):
        return capability in {"battery", "siren", "video"}

    async def generate_async_webrtc_stream(self):
        return None

    async def on_webrtc_candidate(self):
        return None

    async def close_webrtc_stream(self):
        return None

    def get_ice_servers(self):
        return []


def test_device_summary_is_an_allowlisted_camera_contract():
    summary = summarize_device(FakeCamera())

    assert summary.as_dict() == {
        "id": "42",
        "name": "Front Door",
        "family": "doorbots",
        "kind": "lpd_v4",
        "model": "Doorbell Pro",
        "online": True,
        "battery_percent": 89,
        "motion_detection": True,
        "has_light": False,
        "light_on": None,
        "has_siren": True,
        "siren_on": None,
        "has_intercom": True,
    }


def test_device_summary_ignores_non_camera_and_missing_identity():
    class Light:
        family = "lights"
        id = 1

    class MissingIdentity:
        family = "stickup_cams"
        id = None

    assert summarize_device(Light()) is None
    assert summarize_device(MissingIdentity()) is None


def test_online_requires_an_explicit_connection_status_independent_of_subscription():
    camera = FakeCamera()
    for subscription in (True, False):
        camera.subscribed = subscription
        for state, expected in (
            ("online", True),
            ("offline", False),
            ("unknown", None),
            (None, None),
        ):
            camera.connection_status = state
            assert summarize_device(camera).online is expected


def test_notification_counts_use_only_literal_fields_from_distinct_camera_inventory():
    camera = FakeCamera()
    camera._attrs = {"subscribed": False, "subscribed_motions": True, "token": "private"}
    other = FakeCamera()
    other.id = 43
    other._attrs = {"subscribed": "private", "subscribed_motions": 1}
    unavailable = FakeCamera()
    unavailable.id = 44
    light = FakeCamera()
    light.id = 45
    light.family = "lights"
    assert summarize_push_enrollment([camera, camera, other, unavailable, light]) == {
        "subscribed": {"true": 0, "false": 1, "unknown": 2},
        "subscribed_motions": {"true": 1, "false": 0, "unknown": 2},
    }


def test_device_summary_contains_attribute_failures():
    class FaultyCamera(FakeCamera):
        @property
        def battery_life(self):
            raise RuntimeError("not available")

        @property
        def motion_detection(self):
            raise RuntimeError("not available")

        def has_capability(self, _capability):
            raise RuntimeError("not available")

    summary = summarize_device(FaultyCamera())

    assert summary.battery_percent is None
    assert summary.motion_detection is None
    assert summary.has_light is False
    assert summary.light_on is None
    assert summary.has_siren is False
    assert summary.siren_on is None
    assert summary.has_intercom is False


def test_device_summary_ignores_stray_battery_value_without_sdk_capability():
    class WiredCamera(FakeCamera):
        battery_life = "100"

        def has_capability(self, capability):
            return capability in {"siren", "video"}

    summary = summarize_device(WiredCamera())

    assert summary.battery_percent is None


def test_device_summary_uses_quiet_fallback_for_sdk_unknown_model():
    model_accesses = []

    class NewCamera(FakeCamera):
        kind = "stickup_cam_mini_v3"

        @property
        def model(self):
            model_accesses.append(True)
            raise AssertionError("noisy SDK model accessor must not run")

    summary = summarize_device(NewCamera())

    assert summary.kind == "stickup_cam_mini_v3"
    assert summary.model == "Unknown Stickup Cam"
    assert model_accesses == []


def test_unknown_future_kind_does_not_infer_controls_from_raw_status_fields():
    class FutureCamera(FakeCamera):
        kind = "future_camera_kind"
        led_status = "on"
        siren_status = {"seconds_remaining": 30}

        def has_capability(self, _capability):
            return False

    summary = summarize_device(FutureCamera())

    assert summary.battery_percent is None
    assert summary.has_light is False
    assert summary.light_on is None
    assert summary.has_siren is False
    assert summary.siren_on is None


def test_device_summary_publishes_supported_light_and_siren_state():
    camera = FakeCamera()
    camera.light = True
    camera.siren = 30

    def capabilities(capability):
        return capability in {"battery", "light", "siren", "video"}

    camera.has_capability = capabilities

    summary = summarize_device(camera)

    assert summary.has_light is True
    assert summary.light_on is True
    assert summary.has_siren is True
    assert summary.siren_on is True

    camera.light = False
    camera.siren = 0
    summary = summarize_device(camera)

    assert summary.light_on is False
    assert summary.siren_on is False


def test_device_summary_contains_invalid_supported_control_state():
    camera = FakeCamera()
    camera.light = "on"
    camera.siren = float("nan")

    def capabilities(capability):
        return capability in {"battery", "light", "siren", "video"}

    camera.has_capability = capabilities

    summary = summarize_device(camera)

    assert summary.light_on is None
    assert summary.siren_on is None


def test_camera_summaries_are_sorted_and_plain_json_data():
    second = FakeCamera()
    second.id = 2
    second.name = "Back Yard"
    first = FakeCamera()
    first.id = 1
    first.name = "Front Door"

    summaries = summarize_cameras([first, second])

    assert [camera["name"] for camera in summaries] == ["Back Yard", "Front Door"]


def test_device_summary_bounds_strings_to_the_plugin_contract():
    camera = FakeCamera()
    camera.name = "\U0001f4f7" * 300
    camera.kind = "k" * 200
    camera.model = "m" * 200

    summary = summarize_device(camera)

    assert len(summary.name.encode("utf-16-le")) // 2 <= 256
    assert len(summary.kind.encode("utf-16-le")) // 2 <= 128
    assert len(summary.model.encode("utf-16-le")) // 2 <= 128


def test_device_summary_omits_identity_outside_the_plugin_contract():
    camera = FakeCamera()
    camera.id = "x" * 129

    assert summarize_device(camera) is None

    camera.id = "camera-\ud800"
    assert summarize_device(camera) is None


def test_camera_summaries_ignore_duplicate_ring_ids():
    first = FakeCamera()
    duplicate = FakeCamera()
    duplicate.name = "Duplicate Front Door"

    summaries = summarize_cameras([first, duplicate])

    assert len(summaries) == 1
    assert summaries[0]["id"] == "42"
