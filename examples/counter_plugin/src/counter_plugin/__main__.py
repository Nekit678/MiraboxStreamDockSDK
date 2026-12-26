"""Executable entry point for the counter example plugin."""

from __future__ import annotations

import sys
from pathlib import Path

from counter_plugin.bootstrap import build_application
from mirabox_sdk import configure_logging, run_plugin_cli


def main(argv: list[str] | None = None) -> int:
    log_file = None
    if getattr(sys, "frozen", False) or sys.stderr is None:
        log_file = Path.home() / ".mirabox" / "com.example.counter" / "plugin.log"
    configure_logging(log_file=log_file)
    try:
        return run_plugin_cli(
            build_application,
            argv,
            description="Counter example plugin for MiraBox Stream Dock",
        )
    finally:
        configure_logging(enabled=False)


if __name__ == "__main__":
    raise SystemExit(main())
