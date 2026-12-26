"""
Provides the argument parser that docs/running/cliOptions.rst is generated from.

This is used by the ``autoprogram`` directive when building the documentation,
and is not part of Toil itself.
"""

import re
from argparse import SUPPRESS, ArgumentParser

from configargparse import ArgParser
from sphinx.ext.autodoc.mock import mock  # type: ignore[attr-defined]


def help_to_rst(text: str, options: set[str]) -> str:
    """
    Turn plain help text into reStructuredText that renders the same way.

    Mentions of command line options become links if they are in options, and
    literals otherwise.

    >>> help_to_rst("Like --stats, but for *_total and --mem=0.", {"--stats"})
    'Like :option:`--stats`, but for \\\\*\\\\_total and ``--mem``\\\\ =0.'
    """

    def convert(match: re.Match[str]) -> str:
        option = match.group("option")
        if option is None:
            return "\\" + match.group()
        markup = f":option:`{option}`" if option in options else f"``{option}``"
        # Inline markup has to be followed by a space or punctuation.
        return markup + ("\\ " if match.group("joined") is not None else "")

    return re.sub(
        r"(?<![\w-])(?P<option>--[A-Za-z][\w-]*)(?P<joined>(?==))?|[\\*`|_]",
        convert,
        " ".join(text.split()),
    )


def get_parser() -> ArgumentParser:
    """
    Get a parser with all the options that a Toil Python workflow accepts.

    The help text of the options is reStructuredText. Does not read or create
    the user's Toil configuration file.

    :raises: ImportError if a batch system can't be imported because the Toil
             extra that it needs is not installed.
    """
    # These can't be installed everywhere, and are only needed to run jobs.
    with mock(["htcondor", "pymesos"]):
        from toil.batchSystems.registry import get_batch_system, get_batch_systems

        for name in get_batch_systems():
            # Toil leaves out the options of batch systems that it can't
            # import, so make sure that the documentation has them all.
            get_batch_system(name)

        from toil.options.common import add_base_toil_options

        parser = ArgParser(
            prog="workflow.py",
            usage="%(prog)s [options] jobStore",
            add_help=False,
        )
        add_base_toil_options(parser)

    options = {name for action in parser._actions for name in action.option_strings}
    for action in parser._actions:
        if action.help is not None and action.help is not SUPPRESS:
            action.help = help_to_rst(action.help, options)
    return parser
