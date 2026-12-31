"""One private live-view preference, independent of the legacy mode file."""

from dataclasses import dataclass
from pathlib import Path

from halo_server.configuration import ConfigurationConflictError, ConfigurationError
from halo_server.private_json import MAX_REVISION, PrivateJsonStore


@dataclass(frozen=True)
class LiveSmoothing:
    revision: int = 0
    enabled: bool = True

    def __post_init__(self):
        if type(self.revision) is not int or not 0 <= self.revision <= MAX_REVISION:
            raise ConfigurationError("Invalid live smoothing revision")
        if type(self.enabled) is not bool:
            raise ConfigurationError("Live smoothing must be on or off")

    def as_dict(self):
        return {"revision": self.revision, "enabled": self.enabled}


def _decode(payload):
    if set(payload) != {"revision", "enabled"}:
        raise ConfigurationError("Invalid live smoothing settings")
    return LiveSmoothing(**payload)


class LiveSmoothingStore(PrivateJsonStore[LiveSmoothing]):
    def __init__(self, state_directory: Path):
        super().__init__(
            state_directory / "live-smoothing.json",
            snapshot_type=LiveSmoothing,
            decode=_decode,
            default=LiveSmoothing,
            max_bytes=4096,
            label="Live smoothing",
            noun="live smoothing",
            error_type=ConfigurationError,
            conflict_type=ConfigurationConflictError,
        )

    def load(self) -> LiveSmoothing:
        # A first read must not create state or a lock file. Existing entries
        # (including symlinks) still go through the store's pinned, no-follow read.
        try:
            self.path.lstat()
        except FileNotFoundError:
            return LiveSmoothing()
        except OSError as error:
            raise ConfigurationError("Cannot inspect live smoothing settings") from error
        return super().load()
