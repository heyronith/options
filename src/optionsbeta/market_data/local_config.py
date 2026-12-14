"""Read only the two local Webull values. Never source shell code or interpolate."""

import os
import stat
from pathlib import Path

from .sdk import Failure, ProviderError

NAMES = ("WEBULL_APP_KEY", "WEBULL_APP_SECRET")


def local_values(path: Path) -> dict[str, str]:
    try:
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as file:
            info = os.fstat(file.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
                or info.st_nlink != 1
                or info.st_size > 16384
            ):
                raise ValueError
            lines = file.read(16385).decode("utf-8").splitlines()
        values = {}
        for line in lines:
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            name, sep, value = line.partition("=")
            name, value = name.strip(), value.strip()
            if name not in NAMES:
                continue
            if value and value[0] in ('"', "'") and value[-1] == value[0]:
                value = value[1:-1]
            if (
                not sep
                or name in values
                or not value
                or not value.isascii()
                or not value.isprintable()
                or " " in value
            ):
                raise ValueError
            values[name] = value
        if set(values) != set(NAMES):
            raise ValueError
        return values
    except (OSError, ValueError):
        pass
    raise ProviderError(Failure.DENIED)
