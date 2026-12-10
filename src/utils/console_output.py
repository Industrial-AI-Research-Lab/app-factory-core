import io
import sys


def configure_console_output() -> None:
    # Redirected Windows stdout can use a code page without banner or emoji glyphs.
    if isinstance(sys.stdout, io.TextIOWrapper):
        sys.stdout.reconfigure(errors="backslashreplace")
