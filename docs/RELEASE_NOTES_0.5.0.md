# MiraBox Stream Dock SDK 0.5.0

**Breaking changes for 0.4.x plugins.** This release moves plugin startup
to `create_stream_dock_application()`. Keep your action UUIDs and wire messages.
Update the bootstrap, dependencies, settings access and bundled JavaScript
before rebuilding your plugin.

```bash
python -m pip install mirabox-stream-dock-sdk==0.5.0
```

## Highlights

- Use one application context for actions, background services and plugin-wide
  callbacks. Inspect active callbacks, queue usage and shutdown failures.
- Register typed settings per UUID, submit asynchronous writes, observe
  completion and apply deadlines. The Batched Settings example shows how
  to retain rapid key and dial input while a previous write finishes.
- Generate a project with `mirabox-sdk init-plugin`, replay events with
  `StreamDockHarness` and check the assembled Windows bundle against its
  registry using `mirabox-sdk validate-plugin`.

## Upgrading from 0.4.x

1. Read the [migration guide](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/v0.5.0/docs/MIGRATION_0.5.0.md)
   or [руководство на русском](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/v0.5.0/docs/MIGRATION_0.5.0.ru.md).
   Python 3.11+ and `websocket-client>=1.8,<2` remain the requirements.
2. Replace `StreamDockPlugin` and explicit connection construction. Supply
   `action_factory` and `action_dependencies_factory`. Read global settings
   with `snapshot()` and persist through the shared facade.
3. Refresh the Property Inspector client, run your tests and rebuild on
   Windows. Test the final bundle on your host and device.

Use finite deadlines. A successful send confirms transport completion only.
An expired socket write can close the session with delivery uncertain.
Check `sendError` in the inspector and observe each command future.

## Device compatibility

On one device running Stream Dock 3.10.205.0918, the SDK recorded dial presses
and rotation but no `dialUp` events. If your plugin depends on dial release,
verify it on your target device and host version.

[PyPI](https://pypi.org/project/mirabox-stream-dock-sdk/0.5.0/)
· [Changelog](https://github.com/Nekit678/MiraboxStreamDockSDK/blob/v0.5.0/CHANGELOG.md)
· [Examples](https://github.com/Nekit678/MiraboxStreamDockSDK/tree/v0.5.0/examples)
