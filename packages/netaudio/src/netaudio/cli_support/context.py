from __future__ import annotations

import click
from typer.core import TyperGroup

from netaudio.icons import icon

HELP_CONTEXT_SETTINGS = {"help_option_names": ["-h", "--help"]}


def _normalize_no_args_exit_code(command: click.Command) -> None:
    """Make no-argument help exit with Click's standard usage-error status."""
    if hasattr(click.exceptions, "NoArgsIsHelpError") or getattr(command, "_netaudio_normalized_no_args_exit", False):
        return

    original_parse_args = command.parse_args

    def parse_args(ctx: click.Context, args: list[str]) -> list[str]:
        if not args and command.no_args_is_help and not ctx.resilient_parsing:
            click.echo(ctx.get_help(), color=ctx.color)
            ctx.exit(2)
        return original_parse_args(ctx, args)

    command.parse_args = parse_args
    setattr(command, "_netaudio_normalized_no_args_exit", True)


def subcommands(command) -> dict:
    return getattr(command, "commands", None) or {}


def enable_required_parameter_help(command) -> None:
    """Make bare parameterized leaf commands display their full help."""
    children = subcommands(command)
    if children:
        for child in children.values():
            enable_required_parameter_help(child)
    elif any(parameter.required for parameter in command.params):
        command.no_args_is_help = True
    if command.no_args_is_help:
        _normalize_no_args_exit_code(command)


class NetaudioGroup(TyperGroup):
    def resolve_command(
        self,
        ctx: click.Context,
        args: list[str],
    ) -> tuple[str | None, click.Command | None, list[str]]:
        name, command, remaining = super().resolve_command(ctx, args)
        if command is not None:
            enable_required_parameter_help(command)
        return name, command, remaining


HEADER_ICONS = {
    "Name": "name",
    "IP Address": "ip",
    "IP": "ip",
    "MAC Address": "mac",
    "Clock MAC": "mac",
    "Model": "model",
    "TX": "tx",
    "RX": "rx",
    "Last Seen": "last_seen",
    "Server Name": "server",
    "Manufacturer": "manufacturer",
    "Product Version": "version",
    "Board": "board",
    "Firmware": "firmware",
    "Software": "software",
    "Sample Rate": "sample_rate",
    "Encoding": "encoding",
    "Bit Depth": "bit_depth",
    "Latency": "latency",
    "Flows": "flow",
    "Bluetooth": "bluetooth",
    "Status": "status",
    "Label": "label",
    "Summary": "summary",
    "Reported": "reported",
    "Updated": "updated",
    "Sessions": "session",
    "Tags": "tag",
    "Context": "context",
    "RX Channel": "rx",
    "RX Device": "device",
    "TX Channel": "tx",
    "TX Device": "device",
    "#": "number",
    "Friendly Name": "friendly_name",
    "Role": "role",
    "Grandmaster": "grandmaster",
    "Direction": "direction",
    "Channel": "channel",
    "Channel Name": "channel",
    "Level": "level",
    "Timestamp": "wall_time",
    "Online": "online",
    "Receiving": "receiving",
}


def _iconize_headers(headers: list[str]) -> list[str]:
    return [f"{icon(HEADER_ICONS[header])}{header}" if header in HEADER_ICONS else header for header in headers]


def _get_state():
    from netaudio.cli import state

    return state
