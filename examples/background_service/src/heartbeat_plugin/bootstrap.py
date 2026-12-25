"""Composition shared by source runs, the executable and harness tests."""

from __future__ import annotations

import logging
from time import monotonic

from mirabox_sdk import (
    Action,
    ActionRegistry,
    ApplicationContext,
    CommandFuture,
    JsonObject,
    KeyDownEvent,
    PluginLaunchArguments,
    RuntimeDispatcherConfig,
    SdkDiagnostic,
    StreamDockApplication,
    WillAppearEvent,
    create_stream_dock_application,
)

from .service import HeartbeatService

PLUGIN_UUID = "com.example.heartbeat"
ACTION_UUID = f"{PLUGIN_UUID}.status"
ACTION_REGISTRY = ActionRegistry[ApplicationContext]()
logger = logging.getLogger("mirabox_sdk.examples.heartbeat")


def observe_display(completion: CommandFuture) -> None:
    error = completion.exception(timeout=0)
    if error is not None:
        logger.error("Display command failed; exception_type=%s", type(error).__name__)


@ACTION_REGISTRY.register(ACTION_UUID)
class StatusAction(Action[JsonObject, ApplicationContext]):
    def _render(self, title: str) -> None:
        completion = self.set_title_async(title, deadline=monotonic() + 1.0)
        completion.add_done_callback(observe_display)

    def on_will_appear(self, event: WillAppearEvent) -> None:
        self._render("Heartbeat")

    def on_key_down(self, event: KeyDownEvent) -> None:
        self._render("Pressed")


def observe_error(diagnostic: SdkDiagnostic) -> None:
    # Managed SDK logging queues these metadata-only records. Never log diagnostic.error.
    logger.error(
        "Observed SDK error; category=%s callback=%s exception_type=%s",
        diagnostic.category,
        diagnostic.callback,
        diagnostic.exception_type,
    )


def build_application(arguments: PluginLaunchArguments) -> StreamDockApplication:
    return create_stream_dock_application(
        arguments,
        action_factory=ACTION_REGISTRY,
        action_dependencies_factory=lambda context: context,
        service_factories=(HeartbeatService,),
        error_observer=observe_error,
        runtime_config=RuntimeDispatcherConfig(
            callback_drain_timeout=1.0,
            shutdown_timeout=5.0,
        ),
    )
