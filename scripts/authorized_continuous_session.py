"""Deprecated read-only-only runner.

Use the continuous operator session entrypoint instead:

  python -m optionsbeta.operator session --authorize-read-only

That path keeps models/causal context across paper handoff, serves the dashboard
from STARTING, and does not exit when a separate paper authorization appears.
This script only delegates — it never starts paper itself and never monkey-patches.
"""

from __future__ import annotations

import os
import sys


def main() -> int:
    print(
        '{"status":"DELEGATED","reason":"use python -m optionsbeta.operator session --authorize-read-only",'
        '"live_routing":false,"orders":false}',
        flush=True,
    )
    # Replace this process with the official continuous operator session.
    os.execvp(
        sys.executable,
        [sys.executable, "-m", "optionsbeta.operator", "session", "--authorize-read-only", *sys.argv[1:]],
    )
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
