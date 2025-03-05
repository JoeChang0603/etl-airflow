from dataclasses import dataclass
from decimal import Decimal


@dataclass
class FundingRate:
    exchange: str
    product_type: str
    product_id: str
    funding_rate: Decimal
    funding_time: int
    next_funding_time: int
