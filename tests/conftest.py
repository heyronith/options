"""Exclusively synthetic contract and quote builders."""

from optionsbeta.core.schemas import OptionContract, OptionQuote, UnderlyingQuote


def contract(symbol="SIM-OPT", key="id", stock="SIM", **changes):
    fields = dict(
        instrument_id=key,
        option_symbol=symbol,
        underlying=stock,
        strike="100",
        expiration_timestamp_ns=1_798_000_000_000_000_000,
        right="CALL",
        exercise_style="AMERICAN",
        settlement_type="PHYSICAL",
        contract_multiplier=100,
        deliverable=f"100 shares {stock}",
        tick_size="0.01",
        tradable=True,
    )
    return OptionContract(**(fields | changes))


def synthetic(symbol="SIM", timestamp_ns=100, key=None, **changes):
    values = (
        dict(
            symbol=symbol,
            timestamp_ns=timestamp_ns,
            bid="1",
            ask="2",
            bid_size=1,
            ask_size=1,
            data_quality="synthetic",
        )
        | changes
    )
    return UnderlyingQuote(**values) if key is None else OptionQuote(instrument_id=key, **values)
