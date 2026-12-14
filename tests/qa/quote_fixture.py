"""Deterministic OHLCV fixture for complete-run integration tests."""

from dataclasses import dataclass
from datetime import date, timedelta


@dataclass(frozen=True, slots=True)
class FixtureQuote:
    isin: str
    code: str
    trade_date: date
    open: float
    high: float
    low: float
    close: float
    adjusted_close: float
    volume: int


def make_fixture(days: int = 65) -> tuple[FixtureQuote, ...]:
    start = date(2026, 1, 2)
    rows: list[FixtureQuote] = []
    for code, isin, base, slope, volume_base in (
        ("AAA", "DE0000000001", 100.0, 0.55, 1000),
        ("BBB", "DE0000000002", 80.0, 0.73, 1400),
    ):
        for index in range(days):
            adjusted = base + slope * index + (index % 5) * 0.17
            open_value = adjusted - 1.2 + (index % 3) * 0.11
            close_value = adjusted + 0.8 - (index % 4) * 0.09
            rows.append(FixtureQuote(
                isin=isin, code=code, trade_date=start + timedelta(days=index),
                open=open_value, high=max(open_value, close_value) + 1.1,
                low=min(open_value, close_value) - 0.9, close=close_value,
                adjusted_close=adjusted, volume=volume_base + index * 13 + (index % 4) * 7,
            ))
    return tuple(rows)
