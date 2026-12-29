"""Refuses a value that a shell command could run.

Quoting keeps a value in one piece where its placeholder stands. Bash can still run a command inside the value
later on: it expands the subscript in ``a[$(cmd)]`` when it takes the text for arithmetic or for the name of a
variable. ``refuse_commands`` reads the command as the shell does and follows its texts to the places where the shell
evaluates them. A value that can become a command there is refused. In a command that the task cannot read, only a
plain value is passed on.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import TYPE_CHECKING

from stabilize.tasks.shell_flow import Flow
from stabilize.tasks.shell_held import SHORT, is_plain, may_become_a_command, risky_names
from stabilize.tasks.shell_parts import UnreadableError
from stabilize.tasks.shell_syntax import Reader

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

_SUBSTITUTION = re.compile(r"\$[({\[]|`|[<>=]\(")
_BASH = re.compile(r"r?bash[-.\d]*")
_BASH_LIKE = re.compile(r"(?:r?bash|sh|dash|ash|busybox|toybox)[-.\d]*")
_QUOTES_ALIKE = re.compile(r"(?:zsh|ksh|m?ksh\d*|pdksh|oksh|yash|posh|hush)[-.\d]*")


class PlaceholderError(ValueError):
    """The value has no literal form at the place of its placeholder."""


def shell_name(shell: bool | str) -> str:
    """The name of the program that ``shell`` starts, with every symbolic link followed."""
    return Path(shell if isinstance(shell, str) else "/bin/sh").resolve().name


def quotes_like_sh(shell: str) -> bool:
    return bool(_BASH_LIKE.fullmatch(shell) or _QUOTES_ALIKE.fullmatch(shell))


def refuse_commands(
    command: str,
    placeholder: re.Pattern[str],
    values: Mapping[str, str],
    places: Sequence[str] | None,
    env: Mapping[str, str],
    shell: str,
) -> None:
    """Refuse the *values* that *shell* could run in *command*.

    *places* names the kind of quotes around each placeholder, or is None when the task could not determine it, and
    *env* holds the variables that the stage gives to the command.

    Raises:
        PlaceholderError: The command evaluates what its texts hold, and one of the values can hold a command
    """
    foreign = _BASH_LIKE.fullmatch(shell) is None
    if foreign:
        found = [key for key, value in values.items() if _SUBSTITUTION.search(value)]
        _refuse(
            found, "a value with one is passed on only to sh, bash and dash, because other shells evaluate more texts"
        )
    environment = {name: str(text) for name, text in env.items()}
    risky = risky_names(environment)
    if not risky and all(value.isdecimal() for value in values.values()) and sum(map(len, values.values())) <= SHORT:
        return
    sh = _BASH.fullmatch(shell) is None and not foreign
    try:
        reader = Reader(command, placeholder, dict(values), sh=sh, foreign=foreign)
        script = reader.whole()
        if places is None or reader.places != list(places):
            raise UnreadableError("the quotes around a placeholder")
        exposed = Flow(values, environment, sh=sh, foreign=foreign).exposures(script)
    except (UnreadableError, RecursionError) as error:
        found = [key for key, value in values.items() if not is_plain(value, command, risky)]
        reason = str(error) if isinstance(error, UnreadableError) else "nested too deeply"
        _refuse(
            found, f"the task could not follow the texts of the command ({reason}) to see that no shell evaluates it"
        )
        return
    found = may_become_a_command(values, exposed, risky)
    _refuse(found, "the command evaluates a text that the value can reach, as arithmetic or as the name of a variable")


def _refuse(keys: Sequence[str], reason: str) -> None:
    if keys:
        names = ", ".join(f"{{{key}}}" for key in sorted(keys))
        raise PlaceholderError(
            f"the value of {names} can hold a command substitution, and {reason}; "
            "a command that tests the value itself can take it from the 'env' of the stage"
        )
