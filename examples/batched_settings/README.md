# Batched settings plugin

Place **Examples → Local counter** on a key or dial for an independent count.
Place **Examples → Shared counter** on two controls to change the same count
from either one. A key press or dial press adds one. A rotation adds the signed
`ticks` value, including multi-tick events. Titles show the last locally
committed value. A shared control shows `...` until global settings arrive.

## Run without a device

From the repository root in an activated virtual environment, run

```bash
python -m pip install -e ".[dev]"
PYTHONPATH=examples/batched_settings/src \
  python -m unittest discover -s examples/batched_settings/tests -v
```

The [tests](tests/test_batched_settings.py) replay wire events with
`StreamDockHarness` and hold individual sends open to make bursts and failures
reproducible. No socket or artificial delay is needed.

## How writes are serialized

[bootstrap.py](src/batched_plugin/bootstrap.py) creates a separate
[BatchedCounter](src/batched_plugin/counter.py) for each local action and one
per application for **all** shared controls. Route every edit for the same
settings object through that owner. The local action builds a replacement
from its current settings and calls `set_settings_async()`. The shared counter
uses `global_settings.update_async()` to edit only `count` in the latest draft.
It accumulates input before the initial `didReceiveGlobalSettings` response so
an empty startup snapshot cannot overwrite the user's settings.

The first input starts a write immediately. While its future is active, later
events only change a signed sum. No per-event queue grows behind a slow send.
The completion observer reads the SDK's committed value, refreshes the visible
titles and submits the sum if it is nonzero. A reentrant lock protects these
steps because different controls can run concurrently and an already completed
future can call its observer during registration. Key and dial handlers never wait for transport completion.

For example, start at 10 and turn by +5. While the write of 15 is pending,
press once and turn by −4. The pending sum is now −3.

| First write | SDK value at completion | Next write |
|---|---:|---:|
| Success | 15 | 12 |
| Failure | 10 | 7 |

The local action takes the same lock in `update_settings_from_wire()` so a host
replacement cannot land between reading the previous settings and submitting
a follow-up write. The SDK waits for an accepted write before applying the
replacement, which then becomes the new base. The plugin never edits the
SDK's settings dictionary in place. Successful sending commits the
local snapshot. Device persistence has no separate acknowledgement here.

## Failure and shutdown policy

- `ActionSettingsBusyError` or `GlobalSettingsBusyError` means a different
  writer holds the settings object. Keep the sum for the next input or
  settings notification. There is no timer or retry loop. If no such event
  arrives, the sum stays pending until cleanup.
- Validation or queue rejection drops that batch and logs the exception type.
  An accepted write gets a one-second monotonic deadline. On failure the SDK
  rolls back locally. The plugin keeps subsequent input separate because
  delivery of the failed batch may be uncertain. Title failures are reported
  independently and cannot roll back a successful save.
- `on_will_disappear` closes a local counter. A shared control only detaches its
  display, so other controls can continue. `Plugin.on_stop` closes the shared
  counter. The stop signal prevents further submissions during shutdown.
- Closing logs and discards any unsent sum and calls `cancel()` on the active
  write. A queued command can still be cancelled. A send already in progress
  keeps its deadline and completion observer and may still commit. Late
  completion cannot start a new write or update a detached display. This
  policy can lose unsaved changes. The transport is closed by plugin cleanup,
  so a final save must be initiated earlier if the application requires it.

## Build and install on Windows

Run these PowerShell commands from the repository root with the SDK installed.

```powershell
python -m pip install "pyinstaller>=6,<7"
python -m PyInstaller --clean --noconfirm examples/batched_settings/build.spec
Copy-Item dist/BatchedPlugin.exe examples/batched_settings/com.example.batched.sdPlugin/
$env:PYTHONPATH = "examples/batched_settings/src"
mirabox-sdk validate-plugin examples/batched_settings/com.example.batched.sdPlugin --registry batched_plugin.bootstrap:ACTION_REGISTRY
```

Copy the assembled `com.example.batched.sdPlugin` folder into
`%APPDATA%\HotSpot\StreamDock\plugins\` and restart Stream Dock. The source
bundle needs the executable before validation. Windowed runs log to
`~/.mirabox/com.example.batched/plugin.log`. For a source run, use
`python -m batched_plugin` with the same `PYTHONPATH` and the host's
`-port`, `-pluginUUID`, `-registerEvent` and `-info` arguments.
