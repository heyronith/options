import pytest

from optionsbeta.market_data.stream_lifecycle import StreamLifecycle, StreamStatus


def test_reconnect_keeps_gap_open_until_recovery() -> None:
    stream = StreamLifecycle()
    stream.connected()
    stream.recovered(10)
    stream.disconnected(20)
    stream.connected()
    assert stream.status is StreamStatus.SUBSCRIBING
    assert stream.gap is not None and stream.gap.end_ns is None
    with pytest.raises(ValueError):
        stream.recovered(19)
    stream.recovered(30)
    assert stream.status is StreamStatus.READY
    assert stream.gap is not None and stream.gap.end_ns == 30
