from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal


@dataclass
class PositionInfo:
    portfolio: str
    exchange: str
    position_id: str
    product_id: str
    product_type: str
    side: str
    size: Decimal
    position_currency: str
    quote_currency: str
    leverage: int
    notional: Decimal
    unrealized_pnl: Decimal
    unrealized_pnl_ratio: Decimal
    liquidation_price: Decimal
    liability: Decimal
    liability_currency: str
    interest: Decimal
    funding_fee: Decimal
    current_time: datetime
    tw_time: datetime
