from dataclasses import dataclass
from decimal import Decimal


@dataclass
class TickerPrice:
    exchange: str
    product_type: str
    product_id: str
    open_time: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
