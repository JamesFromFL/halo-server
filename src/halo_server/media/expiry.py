"""Bound synchronous lease expiry separately from the daemon's cleanup executor."""

from __future__ import annotations

import threading
from collections import deque
from collections.abc import Callable
from concurrent.futures import Future

from halo_server.media.formats import MAX_NATIVE_CAMERAS

EXPIRY_WORKERS = 4


class ExpiryWorkers:
    """One daemon-owned queue. A stalled native call cannot hold process exit."""

    def __init__(self):
        self._condition = threading.Condition()
        self._queue: deque[tuple[Future, Callable[[], None]]] = deque()
        self._workers = 0
        self._closed = False

    def submit(self, expire: Callable[[], None]) -> Future:
        with self._condition:
            if self._closed or len(self._queue) >= MAX_NATIVE_CAMERAS:
                raise RuntimeError("Camera expiry queue unavailable")
            if self._workers < EXPIRY_WORKERS:
                threading.Thread(target=self._run, daemon=True, name="halo-expiry").start()
                self._workers += 1
            future = Future()
            self._queue.append((future, expire))
            self._condition.notify()
            return future

    def close(self) -> None:
        with self._condition:
            self._closed = True
            while self._queue:
                future, _ = self._queue.popleft()
                future.cancel()
            self._condition.notify_all()

    def _run(self):
        while True:
            with self._condition:
                self._condition.wait_for(lambda: self._closed or self._queue)
                if self._closed:
                    return
                future, expire = self._queue.popleft()
                if not future.set_running_or_notify_cancel():
                    del future, expire
                    continue
            try:
                expire()
            except BaseException as error:
                # Only a category crosses threads. Do not retain camera tracebacks.
                future.set_result(type(error).__name__)
            else:
                future.set_result(None)
            finally:
                del future, expire
