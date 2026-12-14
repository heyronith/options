"""Helpers for Webull SDK 3.1.3 stream timestamps."""


def timestamp_ns(raw: str | int) -> int:
    """Convert the SDK Basic.timestamp epoch milliseconds without floats."""
    if isinstance(raw, bool) or not isinstance(raw, (str, int)):
        raise ValueError("invalid timestamp")
    text = str(raw)
    if not text.isascii() or not text.isdigit():
        raise ValueError("invalid timestamp")
    value = int(text)
    if value <= 0:
        raise ValueError("invalid timestamp")
    return value * 1_000_000
