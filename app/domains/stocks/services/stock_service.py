from __future__ import annotations

from typing import List, Optional, Dict, Any
from app.domains.stocks.entities.stock import Stock, StockBar, StockInfo
from app.domains.stocks.repositories.stock_repository import StockRepository


class StockService:
    """股票应用服务"""

    def __init__(self, repository: StockRepository):
        self.repository = repository

    async def get_dragon_tiger_list(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取龙虎榜信息"""
        return await self.repository.get_dragon_tiger_list(symbol, market, limit)

    async def get_research_reports(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取研究报告"""
        return await self.repository.get_research_reports(symbol, market, limit)

    async def get_related_stocks(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取关联股票信息"""
        return await self.repository.get_related_stocks(symbol, market, limit)

    async def get_executive_governance(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取高管治理信息"""
        return await self.repository.get_executive_governance(symbol, market, limit)

    async def get_dividends_splits(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取分红送配信息"""
        return await self.repository.get_dividends_splits(symbol, market, limit)

    async def get_main_funds_tracking(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取主力资金追踪"""
        return await self.repository.get_main_funds_tracking(symbol, market, limit)

    async def get_company_profile(self, symbol: str, market: str) -> Dict[str, Any]:
        """获取公司概况信息"""
        return await self.repository.get_company_profile(symbol, market)

    async def get_company_events(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取公司重大事件"""
        return await self.repository.get_company_events(symbol, market, limit)

    async def get_latest_tips(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取股票最新提示信息"""
        return await self.repository.get_latest_tips(symbol, market, limit)

    async def get_stock_quote(self, symbol: str, market: str) -> Optional[Stock]:
        """获取股票实时报价"""
        return await self.repository.get_stock_quote(symbol, market)

    async def get_stock_bars(self, symbol: str, market: str, category: str, limit: int) -> List[StockBar]:
        """获取股票K线数据"""
        return await self.repository.get_stock_bars(symbol, market, category, limit)

    async def get_stock_info(self, symbol: str, market: str) -> Optional[StockInfo]:
        """获取股票基本信息"""
        return await self.repository.get_stock_info(symbol, market)

    async def list_stocks(self, market: str, limit: Optional[int] = None) -> List[StockInfo]:
        """获取股票列表"""
        return await self.repository.list_stocks(market, limit)

    async def list_stocks_paged(self, market: str, page: int, size: int) -> Dict[str, Any]:
        """分页获取股票列表"""
        return await self.repository.list_stocks_paged(market, page, size)

    async def get_financials(self, symbol: str, market: str) -> Dict[str, Any]:
        """获取财务数据"""
        return await self.repository.get_financials(symbol, market)

    async def get_shareholders(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取股东研究 / 股东信息"""
        return await self.repository.get_shareholders(symbol, market, limit)

    async def get_capital_structure(self, symbol: str, market: str, limit: int = 5) -> List[Dict[str, Any]]:
        """获取股本结构信息"""
        return await self.repository.get_capital_structure(symbol, market, limit)

    async def get_capital_operations(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取资本运作信息"""
        return await self.repository.get_capital_operations(symbol, market, limit)

    async def get_industry_comments(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取行业点评 / 行业评论信息"""
        return await self.repository.get_industry_comments(symbol, market, limit)

    async def get_industry_analysis(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取行业分析信息"""
        return await self.repository.get_industry_analysis(symbol, market, limit)

    async def get_business_analysis(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取业务分析信息"""
        return await self.repository.get_business_analysis(symbol, market, limit)