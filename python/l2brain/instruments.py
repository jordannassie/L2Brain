from __future__ import annotations


def instrument_root(instrument: str) -> str:
    token = (instrument or "").split()[0].upper()
    if token.startswith("MNQ"):
        return "MNQ"
    if token.startswith("NQ"):
        return "NQ"
    return token


def tick_size_for_instrument(instrument: str) -> float:
    root = instrument_root(instrument)
    if root in ("NQ", "MNQ"):
        return 0.25
    return 0.25