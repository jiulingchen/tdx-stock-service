from __future__ import annotations

from datetime import datetime
from typing import Optional
from dataclasses import dataclass


@dataclass
class Stock:
    """股票实体"""
    symbol: str
    market: str
    name: Optional[str] = None
    last_price: float = 0.0
    open_price: float = 0.0
    high_price: float = 0.0
    low_price: float = 0.0
    pre_close_price: float = 0.0
    volume: int = 0
    amount: float = 0.0
    timestamp: Optional[datetime] = None

    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now()


@dataclass
class StockBar:
    """股票K线数据实体"""
    symbol: str
    market: str
    category: str  # 'day', '60m', etc
    time: datetime
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: int
    amount: float


@dataclass
class StockInfo:
    """股票基本信息实体"""
    symbol: str
    market: str
    name: Optional[str] = None
    industry: Optional[str] = None
    sector: Optional[str] = None
    listing_date: Optional[datetime] = None
    total_shares: Optional[int] = None
    circulating_shares: Optional[int] = None