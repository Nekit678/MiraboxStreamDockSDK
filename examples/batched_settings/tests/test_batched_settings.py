"""Drive real SDK persistence with deterministic transport completions."""

from __future__ import annotations

import shutil
import tempfile
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path
from threading import Event
from time import monotonic
from unittest.mock import Mock, patch

from batched_plugin import bootstrap
from batched_plugin.bootstrap import (
    LOCAL_UUID,
    PLUGIN_UUID,
    SHARED_UUID,
    CounterAction,
    CounterPlugin,
)

from mirabox_sdk import (
    ApplicationContext,
    CommandFuture,
    JsonObject,
    OutboundQueueFullError,
    PluginLaunchArguments,
    SetGlobalSettingsCommand,
    SetSettingsCommand,
    SetTitleCommand,
    parse_registration_info,
    validate_plugin,
)
from mirabox_sdk.testing import FakeStreamDockSender, StreamDockHarness

LOGGER = "mirabox_sdk.examples.batched"


def harness() -> StreamDockHarness:
    info = parse_registration_info(
        {
            "application": {
                "language": "en",
                "platform": "windows",
                "platformVersion": "11",
                "version": "2.10.179.426",
            },
            "colors": {},
            "devicePixelRatio": 1,
            "devices": [],
            "plugin": {"uuid": PLUGIN_UUID, "version": "0.1.0"},
        }
    )
    arguments = PluginLaunchArguments(
        port=12345, plugin_uuid=PLUGIN_UUID, register_event="registerPlugin", info=info
    )
    with patch.object(bootstrap, "create_stream_dock_application", StreamDockHarness):
        return bootstrap.build_application(arguments)


class LocalCounterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.sender = FakeStreamDockSender()
        self.writes: list[JsonObject] = []
        self.pending: list[Future[None]] = []
        app = ApplicationContext(Mock(send_async=Mock(side_effect=self.send)), Mock(), Mock())
        deps = CounterPlugin().build_dependencies(app)
        self.action = CounterAction(LOCAL_UUID, "key", {"count": 10, "other": [1]}, deps)
        self.action.on_will_appear(Mock())
        self.addCleanup(self.action.on_will_disappear)

    def send(self, command, *, deadline):
        self.assertGreater(deadline, monotonic())
        self.assertLessEqual(deadline, monotonic() + 1.0)
        if isinstance(command, SetSettingsCommand):
            self.writes.append(command.settings)
            # A running transport future supports the same completion callbacks
            # and refuses cancellation once the send has begun.
            sent = Future[None]()
            sent.set_running_or_notify_cancel()
            self.pending.append(sent)
            return sent
        return self.sender.send_async(command, deadline=deadline)

    def test_burst_merges_only_new_input_and_preserves_unrelated_fields(self) -> None:
        self.action.on_key_down(Mock())
        for _ in range(100):
            self.action.on_key_down(Mock())
        self.action.on_dial_down(Mock())
        self.action.on_dial_rotate(Mock(ticks=-9))
        self.assertEqual(self.action.settings["count"], 10)
        self.assertEqual(self.writes, [{"count": 11, "other": [1]}])
        self.pending[0].set_result(None)
        self.assertEqual(self.action.settings["count"], 11)
        self.assertEqual(self.writes[1], {"count": 103, "other": [1]})
        self.action.on_dial_rotate(Mock(ticks=3))
        self.action.on_dial_rotate(Mock(ticks=-3))
        self.pending[1].set_result(None)
        self.assertEqual(len(self.writes), 2)
        self.assertEqual(self.action.settings["count"], 103)
        self.assertEqual([m["payload"]["title"] for m in self.sender.messages], ["10", "11", "103"])

    def test_wire_replacement_cannot_split_a_follow_up_read_and_submit(self) -> None:
        self.action.on_key_down(Mock())
        self.action.on_key_down(Mock())
        submitting = Event()
        resume = Event()
        receiving = Event()
        replaced = Event()
        submit = self.action.set_settings_async

        def paused_submit(settings, *, deadline):
            submitting.set()
            if not resume.wait(1):
                raise TimeoutError("test did not release submission")
            return submit(settings, deadline=deadline)

        def receive() -> None:
            receiving.set()
            self.action.update_settings_from_wire({"count": 40, "other": [2]})
            replaced.set()
            self.action.on_did_receive_settings(Mock())

        with (
            patch.object(self.action, "set_settings_async", side_effect=paused_submit),
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            finished = pool.submit(self.pending[0].set_result, None)
            self.assertTrue(submitting.wait(1))
            incoming = pool.submit(receive)
            self.assertTrue(receiving.wait(1))
            premature = replaced.wait(0.05)
            resume.set()
            finished.result(timeout=1)
            self.pending[1].set_result(None)
            incoming.result(timeout=1)
        self.assertFalse(premature)
        self.assertEqual(self.action.settings, {"count": 40, "other": [2]})
        self.assertEqual(self.sender.messages[-1]["payload"]["title"], "40")

    def test_transport_failure_rolls_back_only_the_failed_batch(self) -> None:
        self.action.on_dial_rotate(Mock(ticks=5))
        self.action.on_dial_rotate(Mock(ticks=-3))
        with self.assertLogs(LOGGER, "ERROR") as records:
            self.pending[0].set_exception(TimeoutError("private data"))
        self.assertNotIn("private data", str(records.output))
        self.assertEqual(self.action.settings["count"], 10)
        self.assertEqual([w["count"] for w in self.writes], [15, 7])
        self.pending[1].set_result(None)
        self.assertEqual(self.action.settings["count"], 7)
        self.assertEqual(self.sender.messages[-1]["payload"]["title"], "7")

    def test_busy_retains_delta_until_new_input_and_uses_latest_commit(self) -> None:
        self.action.set_settings_async({"count": 30}, deadline=monotonic() + 1)
        with self.assertLogs(LOGGER, "WARNING") as records:
            self.action.on_key_down(Mock())
        self.assertIn("ActionSettingsBusyError", str(records.output))
        self.pending[0].set_result(None)
        self.assertEqual(len(self.writes), 1)
        self.action.on_key_down(Mock())
        self.pending[1].set_result(None)
        self.assertEqual(self.action.settings, {"count": 32})

    def test_immediate_rejection_and_inline_success(self) -> None:
        send = self.action.dependencies.stream_dock.send_async
        send.side_effect = OutboundQueueFullError("private data")
        with self.assertLogs(LOGGER, "ERROR") as records:
            self.action.on_key_down(Mock())
        self.assertNotIn("private data", str(records.output))
        self.assertEqual(self.action.settings["count"], 10)
        send.side_effect = self.sender.send_async
        self.action.on_key_down(Mock())
        self.action.on_key_down(Mock())
        self.assertEqual(self.action.settings["count"], 12)

    def test_disappearance_cancels_queued_send_and_discards_tail(self) -> None:
        queued = CommandFuture()
        send = self.action.dependencies.stream_dock.send_async
        send.side_effect = None
        send.return_value = queued
        self.action.on_key_down(Mock())
        self.action.on_key_down(Mock())
        with self.assertLogs(LOGGER, "WARNING"):
            self.action.on_will_disappear()
        self.assertTrue(queued.cancelled())
        self.assertEqual(self.action.settings["count"], 10)
        self.assertEqual(send.call_count, 2)  # Initial title and one save.

    def test_late_commit_after_disappearance_has_no_side_effects(self) -> None:
        self.action.on_key_down(Mock())
        self.action.on_key_down(Mock())
        with self.assertLogs(LOGGER, "WARNING"):
            self.action.on_will_disappear()
        self.pending[0].set_result(None)
        self.assertEqual(self.action.settings["count"], 11)
        self.assertEqual(len(self.writes), 1)
        self.assertEqual(len(self.sender.messages), 1)


class PluginTests(unittest.TestCase):
    def test_real_wire_events_wait_for_global_settings_and_update_both_displays(self) -> None:
        with harness() as dock:
            dock.assert_registration()
            payload = {"settings": {}, "coordinates": {"column": 0, "row": 0}}
            for context, controller in (("button", "Keypad"), ("dial", "Knob")):
                dock.send_event(
                    "willAppear",
                    action=SHARED_UUID,
                    context=context,
                    device="device",
                    payload={**payload, "controller": controller, "isInMultiAction": False},
                )
            dock.send_event(
                "keyDown",
                action=SHARED_UUID,
                context="button",
                device="device",
                payload={**payload, "isInMultiAction": False},
            )
            dock.send_event(
                "dialDown",
                action=SHARED_UUID,
                context="dial",
                device="device",
                payload={**payload, "controller": "Knob"},
            )
            dock.send_event(
                "dialRotate",
                action=SHARED_UUID,
                context="dial",
                device="device",
                payload={**payload, "ticks": -6, "pressed": False},
            )
            dock.wait_for_events(5)
            self.assertFalse(dock.application.global_settings.loaded)
            dock.send_event(
                "didReceiveGlobalSettings", payload={"settings": {"count": 12, "other": True}}
            )
            # Wait for the actual async titles, not just inbound acknowledgement.
            updated = set()
            while len(updated) < 2:
                message = dock.receive()
                if message["event"] == "setTitle" and message["payload"]["title"] == "8":
                    updated.add(message["context"])
            self.assertEqual(updated, {"button", "dial"})
            dock.assert_command("setGlobalSettings", payload={"count": 8, "other": True})
            self.assertEqual(dock.application.global_settings.snapshot()["count"], 8)
        self.assertTrue(dock.application.shutdown_outcome.successful)

    def test_shared_pending_write_rolls_back_and_rebases_across_contexts(self) -> None:
        with harness() as dock:
            dock.send_event("didReceiveGlobalSettings", payload={"settings": {"count": 2}})
            dock.wait_for_events(1)
            plugin = CounterPlugin()
            deps = plugin.build_dependencies(dock.context)
            key, dial = [CounterAction(SHARED_UUID, name, {}, deps) for name in ("key", "dial")]
            writes = []
            pending = []
            titles = []

            def send(command, *, deadline):
                if isinstance(command, SetTitleCommand):
                    titles.append((command.context, command.title))
                    return FakeStreamDockSender().send_async(command, deadline=deadline)
                self.assertIsInstance(command, SetGlobalSettingsCommand)
                writes.append(command.settings["count"])
                pending.append(Future())
                return pending[-1]

            with patch.object(dock.context.stream_dock, "send_async", side_effect=send):
                key.on_will_appear(Mock())
                dial.on_will_appear(Mock())
                key.on_key_down(Mock())
                with ThreadPoolExecutor(max_workers=2) as pool:
                    rotation = pool.submit(dial.on_dial_rotate, Mock(ticks=4))
                    press = pool.submit(key.on_key_down, Mock())
                    rotation.result(timeout=1)
                    press.result(timeout=1)
                key.on_will_disappear()
                self.assertEqual(writes, [3])
                with self.assertLogs(LOGGER, "ERROR"):
                    pending[0].set_exception(OSError())
                self.assertEqual(writes, [3, 7])
                self.assertEqual(dock.application.global_settings.snapshot(), {"count": 2})
                pending[1].set_result(None)
                self.assertEqual(dock.application.global_settings.snapshot(), {"count": 7})
                self.assertEqual(titles[-2:], [("dial", "2"), ("dial", "7")])
                plugin.on_stop()

    def test_busy_global_writer_holds_changes_until_refresh(self) -> None:
        with harness() as dock:
            settings = dock.application.global_settings
            settings.set({"count": 1}, deadline=monotonic() + 1)
            plugin = CounterPlugin()
            shared = plugin.build_dependencies(dock.context).shared
            pending = Future[None]()
            with patch.object(dock.context.stream_dock, "send_async", return_value=pending) as send:
                settings.set_async({"count": 9}, deadline=monotonic() + 1)
                with self.assertLogs(LOGGER, "WARNING") as records:
                    shared.add(5)
                self.assertIn("GlobalSettingsBusyError", str(records.output))
                send.assert_called_once()
                pending.set_result(None)
                send.side_effect = FakeStreamDockSender().send_async
                plugin.on_did_receive_global_settings(Mock())
            self.assertEqual(settings.snapshot(), {"count": 14})
            plugin.on_stop()

    def test_application_shutdown_cancels_pending_shared_write(self) -> None:
        dock = harness()
        queued = CommandFuture()
        with dock:
            dock.send_event("didReceiveGlobalSettings", payload={"settings": {"count": 1}})
            identity = {"action": SHARED_UUID, "context": "key", "device": "device"}
            payload = {
                "settings": {},
                "coordinates": {"column": 0, "row": 0},
                "isInMultiAction": False,
            }
            dock.send_event("willAppear", **identity, payload={**payload, "controller": "Keypad"})
            dock.wait_for_events(2)
            with patch.object(dock.context.stream_dock, "send_async", return_value=queued) as send:
                dock.send_event("keyDown", **identity, payload=payload)
                dock.send_event("keyDown", **identity, payload=payload)
                dock.wait_for_events(4)
                with self.assertLogs(LOGGER, "WARNING"):
                    dock.stop()
                send.assert_called_once()
                self.assertIsInstance(send.call_args.args[0], SetGlobalSettingsCommand)
        self.assertTrue(queued.cancelled())
        self.assertEqual(dock.application.global_settings.snapshot(), {"count": 1})
        self.assertTrue(dock.application.shutdown_outcome.successful)

    def test_manifest_matches_registry(self) -> None:
        source = Path(__file__).resolve().parents[1] / "com.example.batched.sdPlugin"
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory) / source.name
            shutil.copytree(source, bundle, ignore=shutil.ignore_patterns("BatchedPlugin.exe"))
            issues = validate_plugin(bundle, action_uuids=bootstrap.ACTION_REGISTRY.action_uuids)
            self.assertEqual(len(issues), 1, issues)
            self.assertIn("BatchedPlugin.exe", str(issues[0]))
