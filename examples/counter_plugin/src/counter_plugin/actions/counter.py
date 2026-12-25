"""Persisted counter action used by the SDK example plugin."""

from __future__ import annotations

import logging
from time import monotonic

from mirabox_sdk import (
    Action,
    CommandFuture,
    JsonObject,
    KeyDownEvent,
    SendToPluginEvent,
    WillAppearEvent,
)

from ..action_registry import register_action
from ..contracts import ActionDependencies

ACTION_UUID = "com.example.counter.increment"
logger = logging.getLogger("mirabox_sdk.examples.counter")


def observe_display(completion: CommandFuture) -> None:
    error = completion.exception(timeout=0)
    if error is not None:
        logger.error("Display command failed; exception_type=%s", type(error).__name__)


@register_action(ACTION_UUID)
class CounterAction(Action[JsonObject, ActionDependencies]):
    """Increment a persisted counter and show it as the key title."""

    def _count(self) -> int:
        value = self.settings.get("count", 0)
        return value if type(value) is int and value >= 0 else 0

    def _render(self) -> None:
        completion = self.set_title_async(str(self._count()), deadline=monotonic() + 1.0)
        completion.add_done_callback(observe_display)

    def _save_count(self, count: int) -> None:
        # The next press must see the committed count. Only the title can lag behind.
        self.set_settings({"count": count}, deadline=monotonic() + 1.0)
        self._render()

    def on_will_appear(self, _event: WillAppearEvent) -> None:
        self._render()

    def on_key_down(self, _event: KeyDownEvent) -> None:
        self._save_count(self._count() + 1)

    def on_send_to_plugin(self, event: SendToPluginEvent) -> None:
        if event.message.name == "reset":
            self._save_count(0)
