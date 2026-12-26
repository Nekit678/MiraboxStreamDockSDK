"""Consumer integration tests using only supported SDK imports."""

from __future__ import annotations

import unittest
from dataclasses import dataclass
from threading import Event, Thread
from threading import enumerate as enumerate_threads
from time import monotonic, sleep
from unittest.mock import patch

from mirabox_sdk import (
    Action,
    ActionRegistry,
    DialRotateEvent,
    InboundOverflowPolicy,
    JsonObject,
    KeyDownEvent,
    LogMessageCommand,
    OutboundCommandReentrancyError,
    Plugin,
    PluginLaunchArguments,
    RuntimeDispatcherConfig,
    SendToPropertyInspectorCommand,
    SetTitleCommand,
    StreamDockCommand,
    StreamDockQueueConfig,
    StreamDockSender,
    UnknownStreamDockEvent,
    WillAppearEvent,
    parse_plugin_launch_arguments,
)
from mirabox_sdk.testing import FakeStreamDockSender, StreamDockHarness


def _launch_arguments() -> PluginLaunchArguments:
    return parse_plugin_launch_arguments(
        port=12345,
        plugin_uuid="plugin-uuid",
        register_event="registerPlugin",
        info={
            "application": {
                "language": "en",
                "platform": "windows",
                "platformVersion": "11",
                "version": "2.10",
            },
            "colors": {},
            "devicePixelRatio": 1,
            "devices": [],
            "plugin": {"uuid": "plugin-uuid", "version": "0.1.0"},
        },
    )


@dataclass(frozen=True)
class Dependencies:
    stream_dock: StreamDockSender


class FakeSenderTests(unittest.TestCase):
    def test_late_completion_callback_rejects_sync_send_and_allows_async_send(self) -> None:
        sender = FakeStreamDockSender()
        action = Action("action", "button", {}, Dependencies(sender))
        errors = []
        follow_ups = []

        def observe(completion):
            completion.result()
            for send in (action.show_ok, lambda: sender.send(LogMessageCommand("sync"))):
                try:
                    send()
                except Exception as exc:
                    errors.append(exc)
            follow_ups.append(action.set_title_async("next"))

        action.set_title_async("first").add_done_callback(observe)
        self.assertEqual(len(errors), 2)
        self.assertTrue(all(isinstance(error, OutboundCommandReentrancyError) for error in errors))
        follow_ups[0].result(timeout=0)
        sender.send(LogMessageCommand("outside callback"))
        self.assertEqual(
            [message["event"] for message in sender.messages],
            ["setTitle", "setTitle", "logMessage"],
        )

    def test_callback_guard_is_thread_local_and_restored_after_nested_failure(self) -> None:
        sender = FakeStreamDockSender()
        completion = sender.send_async(LogMessageCommand("first"))
        entered = Event()
        release = Event()
        errors = []

        def fail(_completion):
            raise ValueError("observer failed")

        def observe(_completion):
            entered.set()
            if not release.wait(1):
                raise AssertionError("callback was not released")
            completion.add_done_callback(fail)
            try:
                sender.send(LogMessageCommand("nested sync"))
            except Exception as exc:
                errors.append(exc)

        def run():
            completion.add_done_callback(observe)
            sender.send(LogMessageCommand("after callback"))

        thread = Thread(target=run)
        with self.assertLogs("mirabox_sdk.completion", level="ERROR") as records:
            thread.start()
            try:
                self.assertTrue(entered.wait(1))
                sender.send(LogMessageCommand("other thread"))
            finally:
                release.set()
                thread.join(1)
        self.assertIn("ValueError", str(records.output))
        self.assertNotIn("observer failed", str(records.output))
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], OutboundCommandReentrancyError)
        self.assertEqual(
            [message["payload"]["message"] for message in sender.messages],
            ["first", "other thread", "after callback"],
        )

    def test_sync_and_async_commands_record_isolated_messages(self) -> None:
        sender = FakeStreamDockSender()
        sender.send(LogMessageCommand("sync"))
        completion = sender.send_async(LogMessageCommand("async"))
        self.assertTrue(completion.done())
        self.assertIsNone(completion.result(0))
        self.assertEqual(
            [message["payload"] for message in sender.messages],
            [{"message": "sync"}, {"message": "async"}],
        )
        sender.messages[0]["payload"] = {}
        self.assertEqual(sender.messages[0]["payload"], {"message": "sync"})

    def test_serialization_failure_is_preserved_in_async_completion(self) -> None:
        class InvalidCommand(StreamDockCommand):
            def to_wire(self) -> JsonObject:
                raise RuntimeError("invalid command")

        sender = FakeStreamDockSender()
        completion = sender.send_async(InvalidCommand())
        self.assertTrue(completion.done())
        with self.assertRaisesRegex(RuntimeError, "invalid command"):
            completion.result(0)
        with self.assertRaisesRegex(RuntimeError, "invalid command"):
            sender.send(InvalidCommand())
        self.assertEqual(sender.messages, ())


class HarnessTests(unittest.TestCase):
    def test_public_metrics_identify_handler_blocking_a_global_barrier(self) -> None:
        registry = ActionRegistry[Dependencies]()
        entered, release, cold_entered = Event(), Event(), Event()

        @registry.register("com.example.action")
        class SlowAction(Action[JsonObject, Dependencies]):
            def on_key_down(self, event: KeyDownEvent) -> None:
                if self.context == "hot":
                    entered.set()
                    release.wait()
                else:
                    cold_entered.set()

        harness = StreamDockHarness(
            _launch_arguments(),
            action_factory=registry,
            action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
            runtime_config=RuntimeDispatcherConfig(slow_callback_threshold=0.001),
        )
        payload: JsonObject = {
            "settings": {"private": "secret-value"},
            "coordinates": {"column": 0, "row": 0},
            "isInMultiAction": False,
        }
        with self.assertLogs("mirabox_sdk", level="WARNING") as logs:
            with harness:
                try:
                    for context in ("hot", "cold"):
                        harness.send_event(
                            "willAppear",
                            action="com.example.action",
                            context=context,
                            device="device",
                            payload={**payload, "controller": "Keypad"},
                        )
                    harness.wait_for_events(2)
                    harness.send_event(
                        "keyDown",
                        action="com.example.action",
                        context="hot",
                        device="device",
                        payload=payload,
                    )
                    self.assertTrue(entered.wait(1))
                    harness.send_event("futureBarrier", payload={})
                    harness.send_event(
                        "keyDown",
                        action="com.example.action",
                        context="cold",
                        device="device",
                        payload=payload,
                    )
                    self.assertFalse(cold_entered.wait(0.02))
                    deadline = monotonic() + 1
                    while True:
                        snapshot = harness.application.metrics()
                        if snapshot.scheduler.pending_barrier_event_name == "futureBarrier":
                            break
                        self.assertLess(monotonic(), deadline, "barrier was not admitted")
                        sleep(0.001)
                    active = snapshot.routing.active_callbacks
                    self.assertEqual(len(active), 1)
                    self.assertEqual(active[0].callback, "on_key_down")
                    self.assertEqual(active[0].context, "hot")
                    self.assertGreater(active[0].elapsed_seconds, 0)
                    self.assertGreater(snapshot.scheduler.current_barrier_wait_seconds, 0)
                    self.assertEqual(snapshot.scheduler.callback_timeouts, 0)
                    self.assertNotIn("secret-value", repr(snapshot))
                finally:
                    release.set()
                harness.wait_for_events(5)
        self.assertTrue(cold_entered.is_set())
        snapshot = harness.application.metrics()
        self.assertEqual(snapshot.routing.active_callbacks, ())
        self.assertGreater(snapshot.routing.slow_callbacks, 0)
        self.assertEqual(snapshot.scheduler.current_barrier_wait_seconds, 0)
        self.assertEqual(snapshot.scheduler.callback_timeouts, 0)
        self.assertTrue(any("callback=on_key_down context=hot" in line for line in logs.output))
        self.assertNotIn("secret-value", "\n".join(logs.output))

    def make_harness(self, *, plugin: Plugin | None = None) -> StreamDockHarness:
        return StreamDockHarness(
            _launch_arguments(),
            action_factory=ActionRegistry[Dependencies](),
            action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
            plugin=plugin,
        )

    def test_inbound_coalescing_and_overflow_options_use_the_production_queue(self) -> None:
        registry = ActionRegistry[Dependencies]()
        observed: list[int] = []

        @registry.register("com.example.dial")
        class DialAction(Action[JsonObject, Dependencies]):
            def on_dial_rotate(self, event: DialRotateEvent) -> None:
                observed.append(event.ticks)

        cases = (
            ({}, [1, 2], 0, 1, 0),
            (
                {
                    "coalesce_dial_rotations": False,
                    "inbound_overflow_policy": InboundOverflowPolicy.DROP_NEWEST,
                },
                [1, 2],
                0,
                1,
                0,
            ),
            (
                {
                    "coalesce_dial_rotations": False,
                    "inbound_overflow_policy": InboundOverflowPolicy.DROP_OLDEST,
                },
                [2, 3],
                0,
                0,
                1,
            ),
            (
                {
                    "coalesce_dial_rotations": True,
                    "inbound_overflow_policy": InboundOverflowPolicy.DROP_NEWEST,
                },
                [6],
                2,
                0,
                0,
            ),
            (
                {
                    "coalesce_dial_rotations": True,
                    "inbound_overflow_policy": InboundOverflowPolicy.DROP_OLDEST,
                },
                [6],
                2,
                0,
                0,
            ),
        )
        for options, expected_ticks, coalesced, dropped_newest, dropped_oldest in cases:
            with self.subTest(options=options):
                observed.clear()
                harness = StreamDockHarness(
                    _launch_arguments(),
                    action_factory=registry,
                    action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
                    queue_config=StreamDockQueueConfig(8, 3, 8, 8, 8),
                    **options,
                )
                try:
                    harness.start(connect=False)
                    harness.send_event(
                        "willAppear",
                        action="com.example.dial",
                        context="dial",
                        device="device",
                        payload={
                            "settings": {},
                            "coordinates": {"column": 0, "row": 0},
                            "isInMultiAction": False,
                            "controller": "Encoder",
                        },
                    )
                    for ticks in (1, 2, 3):
                        harness.send_event(
                            "dialRotate",
                            action="com.example.dial",
                            context="dial",
                            device="device",
                            payload={
                                "settings": {},
                                "coordinates": {"column": 0, "row": 0},
                                "ticks": ticks,
                                "pressed": False,
                            },
                        )
                    deadline = monotonic() + 2
                    while True:
                        reader = harness.application.metrics().boundary.event_reader
                        if reader.submitted + reader.rejected == 4:
                            break
                        self.assertLess(monotonic(), deadline, "reader did not finish the frames")
                        sleep(0.001)
                    metrics = harness.application.metrics().boundary.inbound_events
                    self.assertEqual(metrics.current_depth, 1 + len(expected_ticks))
                    self.assertEqual(metrics.coalesced, coalesced)
                    self.assertEqual(metrics.dropped_newest, dropped_newest)
                    self.assertEqual(metrics.dropped_oldest, dropped_oldest)
                    harness.connect()
                    harness.wait_ready()
                    harness.wait_for_events(1 + len(expected_ticks))
                    self.assertEqual(observed, expected_ticks)
                finally:
                    harness.stop()

    def test_command_coalescing_option_controls_wire_messages_and_completes_senders(self) -> None:
        class BlockingCommand(StreamDockCommand):
            def __init__(self) -> None:
                self.started = Event()
                self.release = Event()

            def to_wire(self) -> JsonObject:
                self.started.set()
                if not self.release.wait(2):
                    raise TimeoutError("test did not release command serialization")
                return LogMessageCommand("barrier").to_wire()

        for options, expected_titles in (
            ({}, ["old", "new"]),
            ({"coalesce_commands": False}, ["old", "new"]),
            ({"coalesce_commands": True}, ["new"]),
        ):
            with self.subTest(options=options):
                with StreamDockHarness(
                    _launch_arguments(),
                    action_factory=ActionRegistry[Dependencies](),
                    action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
                    **options,
                ) as harness:
                    sender = harness.context.stream_dock
                    command = BlockingCommand()
                    barrier = sender.send_async(command)
                    try:
                        self.assertTrue(command.started.wait(1))
                        completions = [
                            sender.send_async(SetTitleCommand("button", title))
                            for title in ("old", "new")
                        ]
                        self.assertEqual(
                            harness.application.metrics().boundary.outbound_commands.coalesced,
                            2 - len(expected_titles),
                        )
                    finally:
                        command.release.set()
                    for completion in (barrier, *completions):
                        completion.result(timeout=1)
                    self.assertEqual(
                        [
                            message["payload"]["title"]
                            for message in harness.messages
                            if message["event"] == "setTitle"
                        ],
                        expected_titles,
                    )

    def test_queue_options_preserve_production_validation(self) -> None:
        for options, message in (
            ({"coalesce_dial_rotations": 1}, "coalesce_dial_rotations must be a boolean"),
            ({"coalesce_commands": 1}, "coalesce_commands must be a boolean"),
            ({"inbound_overflow_policy": "drop_oldest"}, "InboundOverflowPolicy"),
        ):
            with self.subTest(options=options), self.assertRaisesRegex(ValueError, message):
                StreamDockHarness(
                    _launch_arguments(),
                    action_factory=ActionRegistry[Dependencies](),
                    **options,
                )

    def test_async_global_settings_commit_through_the_production_command_pipeline(self) -> None:
        with self.make_harness() as harness:
            settings = harness.application.global_settings
            settings.update_async(lambda draft: draft.update(count=1)).result(timeout=1)
            self.assertEqual(settings.snapshot(), {"count": 1})
            self.assertTrue(settings.loaded)
            self.assertEqual(
                harness.messages[-1],
                {
                    "event": "setGlobalSettings",
                    "context": "plugin-uuid",
                    "payload": {"count": 1},
                },
            )
            self.assertEqual(harness.application.metrics().actions.global_settings_updates, 1)

    def test_construction_is_idle_and_context_exit_joins_workers_without_websocket(self) -> None:
        before = {thread.ident for thread in enumerate_threads()}
        harness = self.make_harness()
        self.assertEqual(before, {thread.ident for thread in enumerate_threads()})
        self.assertFalse(harness.context.session_readiness.ready)
        with patch("websocket.WebSocketApp", side_effect=AssertionError("socket opened")):
            with harness:
                harness.assert_registration()
                self.assertEqual(
                    harness.receive(), {"event": "registerPlugin", "uuid": "plugin-uuid"}
                )
                self.assertEqual(
                    harness.receive(), {"event": "getGlobalSettings", "context": "plugin-uuid"}
                )
                self.assertTrue(harness.context.session_readiness.ready)
                harness.messages[0]["uuid"] = "mutated"
                harness.assert_registration()
        self.assertTrue(harness.context.session_readiness.terminal)
        self.assertEqual(before, {thread.ident for thread in enumerate_threads()})
        harness.stop()

    def test_inbound_waits_for_readiness_then_runs_real_action_and_command_pipeline(self) -> None:
        registry = ActionRegistry[Dependencies]()
        seen = Event()

        @registry.register("com.example.action")
        class ExampleAction(Action[JsonObject, Dependencies]):
            def on_will_appear(self, event: WillAppearEvent) -> None:
                self.set_title("ready")
                seen.set()

        harness = StreamDockHarness(
            _launch_arguments(),
            action_factory=registry,
            action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
        )
        try:
            harness.start(connect=False)
            harness.send_event(
                "willAppear",
                action="com.example.action",
                context="button",
                device="device",
                payload={
                    "settings": {},
                    "coordinates": {"column": 0, "row": 0},
                    "isInMultiAction": False,
                    "controller": "Keypad",
                },
            )
            with self.assertRaises(TimeoutError):
                harness.wait_for_events(1, timeout=0.01)
            self.assertFalse(seen.is_set())
            harness.connect()
            harness.wait_ready()
            harness.wait_for_events(1)
            self.assertTrue(seen.is_set())
            harness.assert_registration()
            harness.assert_command(
                "setTitle", context="button", payload={"title": "ready", "target": 0}
            )
            with self.assertRaises(AssertionError):
                harness.assert_command("setTitle", context="wrong")
            with self.assertRaises(RuntimeError):
                harness.connect()
        finally:
            harness.stop()

    def test_malformed_json_is_rejected_and_next_valid_event_is_delivered(self) -> None:
        observed: list[str] = []

        class Observer(Plugin):
            def on_unhandled_event(self, event: UnknownStreamDockEvent) -> None:
                observed.append(event.event)

        with self.make_harness(plugin=Observer()) as harness:
            harness.send_json("{broken")
            harness.send_event("futureEvent", payload={"value": 1})
            harness.wait_for_events(1)
            self.assertEqual(observed, ["futureEvent"])
            self.assertEqual(
                harness.application.metrics().boundary.event_reader.protocol_failures, 1
            )

    def test_waits_are_bounded_and_validate_inputs(self) -> None:
        harness = self.make_harness()
        try:
            harness.start(connect=False)
            with self.assertRaises(TimeoutError):
                harness.wait_ready(timeout=0.01)
            with self.assertRaises(TimeoutError):
                harness.receive(timeout=0.01)
            with self.assertRaises(ValueError):
                harness.wait_for_events(-1)
            with self.assertRaises(ValueError):
                harness.wait_ready(timeout=float("inf"))
            with self.assertRaises(ValueError):
                harness.send_event("")
        finally:
            harness.stop()

    def test_command_assertion_checks_action_uuid_and_payload(self) -> None:
        with self.make_harness() as harness:
            harness.context.stream_dock.send(
                SendToPropertyInspectorCommand("com.example.action", "button", {"value": 1})
            )
            harness.assert_command(
                "sendToPropertyInspector",
                action="com.example.action",
                context="button",
                payload={"value": 1},
            )
            with self.assertRaises(AssertionError):
                harness.assert_command("sendToPropertyInspector", action="com.example.wrong")

    def test_stop_reports_timeout_and_can_be_joined_after_service_unblocks(self) -> None:
        release = Event()

        class SlowService:
            def start(self) -> None:
                pass

            def stop(self) -> None:
                release.wait(2)

        harness = StreamDockHarness(
            _launch_arguments(),
            action_factory=ActionRegistry[Dependencies](),
            action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
            services=(SlowService(),),
        )
        harness.start()
        try:
            with self.assertRaises(TimeoutError):
                harness.stop(timeout=0.01)
        finally:
            release.set()
            harness.stop()

    def test_stop_before_start_is_terminal_and_start_cannot_be_repeated(self) -> None:
        harness = self.make_harness()
        harness.stop()
        harness.stop()
        with self.assertRaises(RuntimeError):
            harness.start()
        with self.assertRaises(RuntimeError):
            harness.send_event("futureEvent")
        with self.make_harness() as running:
            with self.assertRaises(RuntimeError):
                running.start()

    def test_ready_callback_failure_keeps_runtime_failure_isolation_and_cleanup(self) -> None:
        stopped = Event()
        failure = ValueError("ready failed")

        class BrokenPlugin(Plugin):
            def on_ready(self) -> None:
                raise failure

            def on_stop(self) -> None:
                stopped.set()

        harness = self.make_harness(plugin=BrokenPlugin())
        with harness:
            harness.send_event("futureEvent")
            harness.wait_for_events(1)
            self.assertTrue(harness.context.session_readiness.ready)
        self.assertTrue(stopped.is_set())

    def test_service_start_failure_is_propagated_without_waiting_for_transport(self) -> None:
        failure = ValueError("service failed")

        class BrokenService:
            def start(self) -> None:
                raise failure

            def stop(self) -> None:
                raise AssertionError("failed service must roll back its own startup")

        harness = StreamDockHarness(
            _launch_arguments(),
            action_factory=ActionRegistry[Dependencies](),
            action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
            services=(BrokenService(),),
        )
        with self.assertRaises(ValueError) as raised:
            harness.start()
        self.assertIs(raised.exception, failure)
        self.assertTrue(harness.context.session_readiness.terminal)

    def test_context_exit_preserves_body_error_and_cleans_up_plugin(self) -> None:
        stopped = Event()

        class BrokenCleanupService:
            def start(self) -> None:
                pass

            def stop(self) -> None:
                stopped.set()
                raise ValueError("cleanup failed")

        harness = StreamDockHarness(
            _launch_arguments(),
            action_factory=ActionRegistry[Dependencies](),
            action_dependencies_factory=lambda ctx: Dependencies(ctx.stream_dock),
            services=(BrokenCleanupService(),),
        )
        failure = LookupError("test body failed")
        with self.assertRaises(LookupError) as raised:
            with harness:
                raise failure
        self.assertIs(raised.exception, failure)
        self.assertTrue(stopped.is_set())
        self.assertTrue(any("cleanup failed" in note for note in failure.__notes__))

    def test_shutdown_finishes_accepted_commands(self) -> None:
        harness = self.make_harness()
        harness.start()
        completions = [
            harness.context.stream_dock.send_async(LogMessageCommand(str(i))) for i in range(10)
        ]
        harness.stop()
        self.assertTrue(all(completion.done() for completion in completions))
        for completion in completions:
            completion.result(0)
        self.assertEqual(len(harness.messages), 12)
