"""Common command-line parsing for Stream Dock plugin executables."""

from __future__ import annotations

import argparse
import json
import logging
from collections.abc import Callable

from .errors import InvalidPluginLaunchArgumentsError, InvalidRegistrationInfoError
from .protocols import PluginApplication
from .registration import PluginLaunchArguments, parse_plugin_launch_arguments
from .runtime.shutdown import ShutdownOutcome

logger = logging.getLogger(__name__)


def build_plugin_argument_parser(
    *,
    description: str | None = None,
) -> argparse.ArgumentParser:
    """Build a parser for the standard Stream Dock launch arguments.

    Args:
        description: Optional description displayed in command-line help.

    Returns:
        A parser accepting ``-port``, ``-pluginUUID``, ``-registerEvent``, and
        the JSON-encoded ``-info`` value supplied by Stream Dock.

    Note:
        This function only configures ``argparse``. Use
        :func:`parse_plugin_cli_arguments` to parse and validate protocol-level
        constraints as well.
    """

    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("-port", type=int, required=True, help="Stream Dock WebSocket port")
    parser.add_argument("-pluginUUID", dest="plugin_uuid", required=True)
    parser.add_argument("-registerEvent", dest="register_event", required=True)
    parser.add_argument("-info", required=True, help="Stream Dock information as JSON")
    return parser


def parse_plugin_cli_arguments(
    argv: list[str] | None = None,
    *,
    description: str | None = None,
) -> PluginLaunchArguments:
    """Parse and validate the standard Stream Dock executable arguments.

    Args:
        argv: Argument list without the executable name. ``None`` makes
            ``argparse`` read :data:`sys.argv`.
        description: Optional description displayed in command-line help.

    Returns:
        Immutable, typed launch arguments including parsed registration info.

    Raises:
        SystemExit: If required CLI options are missing or syntactically invalid.
        InvalidPluginLaunchArgumentsError: If ``-info`` is not valid JSON or a
            launch value is outside the protocol's accepted range.
        InvalidRegistrationInfoError: If decoded ``-info`` data does not match
            the registration schema.
    """

    args = build_plugin_argument_parser(description=description).parse_args(argv)
    try:
        info = json.loads(args.info)
    except json.JSONDecodeError as exc:
        raise InvalidPluginLaunchArgumentsError(
            f"invalid JSON: {exc.msg}",
            path=("info",),
        ) from exc
    except (RecursionError, ValueError) as exc:
        raise InvalidPluginLaunchArgumentsError(
            "invalid JSON: nesting or integer limit exceeded", path=("info",)
        ) from exc
    return parse_plugin_launch_arguments(
        port=args.port,
        plugin_uuid=args.plugin_uuid,
        register_event=args.register_event,
        info=info,
    )


def run_plugin_cli(
    build_application: Callable[[PluginLaunchArguments], PluginApplication],
    argv: list[str] | None = None,
    *,
    description: str | None = None,
    application_logger: logging.Logger | None = None,
) -> int:
    """Run a plugin application with consistent startup and shutdown handling.

    Args:
        build_application: Factory called once with validated launch arguments.
            The returned object must implement ``run()`` and ``stop()``.
        argv: Optional argument list passed to
            :func:`parse_plugin_cli_arguments`. ``None`` reads :data:`sys.argv`.
        description: Optional command-line help description.
        application_logger: Logger used for lifecycle diagnostics. The module
            logger is used when omitted.

    Returns:
        ``0`` after normal completion or keyboard interruption, ``2`` for
        invalid Stream Dock launch data, and ``1`` when construction, execution,
        or shutdown raises an unexpected exception. Applications exposing a
        ``ShutdownOutcome`` also return ``1`` for incomplete or failed shutdown.

    Note:
        ``stop()`` is attempted exactly once after a successfully constructed
        application, even when ``run()`` fails.
    """

    active_logger = application_logger or logger
    try:
        launch_arguments = parse_plugin_cli_arguments(argv, description=description)
    except (InvalidPluginLaunchArgumentsError, InvalidRegistrationInfoError) as exc:
        active_logger.error("Stream Dock supplied invalid launch arguments: %s", exc)
        return 2

    try:
        application = build_application(launch_arguments)
    except Exception as exc:
        active_logger.error(
            "Failed to build Stream Dock plugin; exception_type=%s", type(exc).__name__
        )
        return 1

    exit_code = 0
    try:
        application.run()
    except KeyboardInterrupt:
        active_logger.info("Plugin interrupted")
    except Exception as exc:
        active_logger.error(
            "Plugin stopped because of an unexpected error; exception_type=%s", type(exc).__name__
        )
        exit_code = 1
    finally:
        try:
            application.stop()
        except Exception as exc:
            active_logger.error(
                "Failed to stop Stream Dock plugin; exception_type=%s", type(exc).__name__
            )
            exit_code = 1
    outcome = getattr(application, "shutdown_outcome", None)
    if isinstance(outcome, ShutdownOutcome) and not outcome.successful:
        active_logger.error("Plugin shutdown was incomplete or reported cleanup failures")
        exit_code = 1
    return exit_code
