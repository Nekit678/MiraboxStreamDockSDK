"""Executable entry point with managed logging and shutdown outcome checking."""

from __future__ import annotations

import logging
import sys
from pathlib import Path

from heartbeat_plugin.bootstrap import PLUGIN_UUID, build_application
from mirabox_sdk import configure_logging, run_plugin_cli


def main(argv: list[str] | None = None) -> int:
    log_file = None
    if getattr(sys, "frozen", False) or sys.stderr is None:
        log_file = Path.home() / ".mirabox" / PLUGIN_UUID / "plugin.log"
    configure_logging(log_file=log_file)
    logger = logging.getLogger("mirabox_sdk.examples.heartbeat.lifecycle")
    try:
        return run_plugin_cli(build_application, argv, application_logger=logger)
    finally:
        configure_logging(enabled=False)


if __name__ == "__main__":
    raise SystemExit(main())
