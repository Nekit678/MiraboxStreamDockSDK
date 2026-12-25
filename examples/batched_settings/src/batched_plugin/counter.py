"""One counter per settings owner, shared by all its input callbacks."""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection
from threading import RLock
from time import monotonic

from mirabox_sdk import (
    ActionSettingsBusyError,
    ApplicationContext,
    CommandFuture,
    GlobalSettingsBusyError,
    JsonObject,
    OutboundCommandBusError,
    SetTitleCommand,
)

logger = logging.getLogger("mirabox_sdk.examples.batched")
COMMAND_TIMEOUT = 1.0


def count(settings: JsonObject) -> int:
    value = settings.get("count")
    return value if type(value) is int else 0


def observe_title(completion: CommandFuture) -> None:
    error = completion.exception(timeout=0)
    if error is not None:
        logger.error("Title failed; exception_type=%s", type(error).__name__)


class BatchedCounter:
    """Keep only the net change since the last submission, even during long bursts."""

    def __init__(
        self,
        app: ApplicationContext,
        read: Callable[[], int | None],
        submit: Callable[[int, float], CommandFuture | None],
    ) -> None:
        self._app = app
        self._read = read
        self._submit = submit
        # A future can already be done and call _finished inline during registration.
        self.lock = RLock()
        self._contexts: set[str] = set()
        self._active: CommandFuture | None = None
        self._pending = 0
        self._closed = False

    def attach(self, context: str) -> None:
        with self.lock:
            self._contexts.add(context)
            self._render((context,))

    def detach(self, context: str) -> None:
        with self.lock:
            self._contexts.discard(context)

    def add(self, delta: int) -> None:
        with self.lock:
            if self._stopping() or not delta:
                return
            self._pending += delta
            self._flush()

    def refresh(self) -> None:
        """The runtime has replaced its settings, possibly for the first time."""
        with self.lock:
            self._render(self._contexts)
            self._flush()

    def _stopping(self) -> bool:
        return self._closed or self._app.stop_signal.requested

    def _flush(self) -> None:
        if self._active is not None or not self._pending or self._stopping():
            return
        try:
            completion = self._submit(self._pending, monotonic() + COMMAND_TIMEOUT)
        except (ActionSettingsBusyError, GlobalSettingsBusyError) as error:
            # Another writer owns the transaction. Retry only on fresh input or refresh.
            logger.warning("Change deferred; exception_type=%s", type(error).__name__)
            return
        except (OutboundCommandBusError, ValueError) as error:
            self._pending = 0
            logger.error("Change rejected; exception_type=%s", type(error).__name__)
            return

        if completion is None:
            # Keep early input until the first global settings response.
            return
        self._pending = 0
        self._active = completion
        completion.add_done_callback(self._finished)

    def _finished(self, completion: CommandFuture) -> None:
        error = completion.exception(timeout=0)
        with self.lock:
            self._active = None
            if error is not None and not (self._closed and completion.cancelled()):
                logger.error("Change rolled back; exception_type=%s", type(error).__name__)
            # SDK commit or rollback precedes this callback. Only newer input remains.
            self._render(self._contexts)
            self._flush()

    def _render(self, contexts: Collection[str]) -> None:
        if self._stopping() or not contexts:
            return
        value = self._read()
        title = "..." if value is None else str(value)
        for context in contexts:
            try:
                completion = self._app.stream_dock.send_async(
                    SetTitleCommand(context, title), deadline=monotonic() + COMMAND_TIMEOUT
                )
            except OutboundCommandBusError as error:
                logger.error("Title rejected; exception_type=%s", type(error).__name__)
            else:
                completion.add_done_callback(observe_title)

    def close(self) -> None:
        with self.lock:
            if self._closed:
                return
            self._closed = True
            self._contexts.clear()
            if self._pending:
                logger.warning("Discarding unsent counter changes during cleanup")
                self._pending = 0
            active = self._active
        # Cancellation may invoke _finished immediately. A send already in progress
        # keeps its deadline and observer, but can no longer trigger another command.
        if active is not None:
            active.cancel()
