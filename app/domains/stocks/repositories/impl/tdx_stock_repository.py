from __future__ import annotations

from datetime import datetime
from typing import List, Optional, Dict, Any
from app.domains.stocks.entities.stock import Stock, StockBar, StockInfo
from app.domains.stocks.repositories.stock_repository import StockRepository
from app.infrastructure.provider_protocols import MarketDataProviderProtocol


class TdxStockRepository(StockRepository):
    """基于TDX的股票仓储实现"""

    def __init__(self, provider: MarketDataProviderProtocol):
        self.provider = provider

    async def get_dragon_tiger_list(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取龙虎榜信息"""
        try:
            return await self.provider.get_dragon_tiger_list(symbol, market, limit)
        except Exception:
            return []

    async def get_research_reports(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取研究报告"""
        try:
            return await self.provider.get_research_reports(symbol, market, limit)
        except Exception:
            return []

    async def get_related_stocks(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取关联股票信息"""
        try:
            return await self.provider.get_related_stocks(symbol, market, limit)
        except Exception:
            return []

    async def get_executive_governance(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取高管治理信息"""
        try:
            return await self.provider.get_executive_governance(symbol, market, limit)
        except Exception:
            return []

    async def get_dividends_splits(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取分红送配信息"""
        try:
            return await self.provider.get_dividends_splits(symbol, market, limit)
        except Exception:
            return []

    async def get_main_funds_tracking(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取主力资金追踪"""
        try:
            return await self.provider.get_main_funds_tracking(symbol, market, limit)
        except Exception:
            return []

    async def get_company_profile(self, symbol: str, market: str) -> Dict[str, Any]:
        """获取公司概况信息"""
        try:
            return await self.provider.get_company_profile(symbol, market)
        except Exception:
            return {}

    async def get_company_events(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取公司重大事件"""
        try:
            return await self.provider.get_company_events(symbol, market, limit)
        except Exception:
            return []

    async def get_latest_tips(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取股票最新提示信息"""
        try:
            return await self.provider.get_latest_tips(symbol, market, limit)
        except Exception:
            return []

    async def get_stock_quote(self, symbol: str, market: str) -> Optional[Stock]:
        """获取股票实时报价"""
        try:
            data = await self.provider.get_quote(symbol, market)
            if not data:
                return None
            
            return Stock(
                symbol=data.get("code", symbol),
                market=market,
                name=data.get("name"),
                last_price=float(data.get("price", 0)),
                open_price=float(data.get("open", 0)),
                high_price=float(data.get("high", 0)),
                low_price=float(data.get("low", 0)),
                pre_close_price=float(data.get("last_close", data.get("pre_close", 0))),
                volume=int(data.get("vol", 0)),
                amount=float(data.get("amount", 0)),
            )
        except Exception:
            return None

    async def get_stock_bars(self, symbol: str, market: str, category: str, limit: int) -> List[StockBar]:
        """获取股票K线数据"""
        try:
            data = await self.provider.get_k_data(symbol, market, category, limit)
            if not data:
                return []
            
            bars = []
            for item in data:
                # 解析 datetime 字段
                dt_value = item.get("datetime")
                if dt_value is None:
                    # 如果 datetime 为 None，跳过这条记录
                    continue
                
                # 如果是字符串，解析为 datetime 对象
                if isinstance(dt_value, str):
                    try:
                        # 尝试多种常见的日期时间格式
                        if len(dt_value) == 16:  # YYYY-MM-DD HH:MM
                            dt = datetime.strptime(dt_value, "%Y-%m-%d %H:%M")
                        elif len(dt_value) == 19:  # YYYY-MM-DD HH:MM:SS
                            dt = datetime.strptime(dt_value, "%Y-%m-%d %H:%M:%S")
                        elif len(dt_value) == 10:  # YYYY-MM-DD
                            dt = datetime.strptime(dt_value, "%Y-%m-%d")
                        else:
                            # 尝试 ISO 格式
                            dt = datetime.fromisoformat(dt_value.replace("Z", "+00:00"))
                    except (ValueError, AttributeError):
                        # 如果解析失败，跳过这条记录
                        continue
                elif isinstance(dt_value, datetime):
                    dt = dt_value
                else:
                    # 其他类型，跳过这条记录
                    continue
                
                bars.append(StockBar(
                    symbol=symbol,
                    market=market,
                    category=category,
                    time=dt,
                    open_price=float(item.get("open", 0)),
                    high_price=float(item.get("high", 0)),
                    low_price=float(item.get("low", 0)),
                    close_price=float(item.get("close", 0)),
                    volume=int(item.get("vol", 0)),
                    amount=float(item.get("amount", 0)),
                ))
            return bars
        except Exception:
            return []

    async def get_stock_info(self, symbol: str, market: str) -> Optional[StockInfo]:
        """获取股票基本信息"""
        try:
            data = await self.provider.get_stock_info(symbol, market)
            if not data:
                return None
            
            return StockInfo(
                symbol=symbol,
                market=market,
                name=data.get("name"),
                industry=data.get("industry"),
                sector=data.get("sector"),
                listing_date=data.get("listing_date"),
                total_shares=data.get("total_shares"),
                circulating_shares=data.get("circulating_shares"),
            )
        except Exception:
            return None

    async def list_stocks(self, market: str, limit: Optional[int] = None) -> List[StockInfo]:
        """
        获取股票列表
        
        业务逻辑：
        1. 使用分页方式循环获取所有股票（当 limit=None 时获取完整列表）
        2. 如果指定了 limit，获取到足够数量后立即停止
        3. 每页获取 1000 条，减少网络请求次数
        4. 支持完整列表和限制数量两种场景
        
        Args:
            market: 市场代码 (SH/SZ)
            limit: 限制返回数量，None 表示获取全部
            
        Returns:
            股票信息列表
        """
        import logging
        logger = logging.getLogger(__name__)
        
        try:
            # 使用分页方式获取股票列表
            # 业务场景1：需要完整列表（limit=None）- 循环获取所有页
            # 业务场景2：只需要部分数据（limit有值）- 获取到足够数量后停止
            page = 1
            page_size = 1000  # 每页1000条，平衡性能和网络请求次数
            all_stocks = []
            max_pages = 100  # 防止无限循环，最多获取100页（10万条）
            
            logger.debug(f"开始获取股票列表: market={market}, limit={limit}")
            
            while page <= max_pages:
                # 调用 provider 的分页接口
                data = await self.provider.list_stocks_paged(market, page, page_size)
                
                # 处理返回格式：provider 返回 {"data": [...], "total": ..., ...}
                if isinstance(data, dict):
                    stocks = data.get("data", [])
                elif isinstance(data, list):
                    stocks = data
                else:
                    stocks = []
                
                # 如果没有数据，说明已经是最后一页
                if not stocks:
                    logger.debug(f"第 {page} 页无数据，停止获取")
                    break
                
                # 转换为 StockInfo 对象并添加到结果列表
                for item in stocks:
                    if isinstance(item, dict):
                        all_stocks.append(StockInfo(
                            symbol=item.get("symbol", "") or item.get("code", ""),
                            market=item.get("market", market),
                            name=item.get("name"),
                        ))
                
                logger.debug(f"已获取第 {page} 页，当前总数: {len(all_stocks)}")
                
                # 业务逻辑：如果指定了 limit，达到数量后立即停止
                if limit and len(all_stocks) >= limit:
                    all_stocks = all_stocks[:limit]
                    logger.debug(f"达到限制数量 {limit}，停止获取")
                    break
                
                # 如果当前页数据少于页面大小，说明已经是最后一页
                if len(stocks) < page_size:
                    logger.debug(f"第 {page} 页数据少于 {page_size}，已到最后一页")
                    break
                
                page += 1
            
            logger.info(f"股票列表获取完成: market={market}, limit={limit}, 实际获取={len(all_stocks)}")
            return all_stocks
            
        except Exception as e:
            # 记录详细错误信息，便于排查问题
            logger.error(f"获取股票列表失败 (market={market}, limit={limit}): {e}", exc_info=True)
            return []

    async def list_stocks_paged(self, market: str, page: int, size: int) -> Dict[str, Any]:
        """分页获取股票列表"""
        try:
            data = await self.provider.list_stocks_paged(market, page, size)
            # 如果 provider 返回的是字典格式的分页数据，直接返回
            if isinstance(data, dict) and "total" in data:
                # 转换 data 中的股票信息为字典格式
                stock_data = data.get("data", [])
                converted_data = []
                for item in stock_data:
                    if isinstance(item, dict):
                        converted_data.append(item)
                    elif isinstance(item, StockInfo):
                        # 如果是 StockInfo 对象，转换为字典
                        converted_data.append({
                            "symbol": item.symbol,
                            "market": item.market,
                            "name": item.name,
                            "industry": item.industry,
                            "sector": item.sector,
                            "listing_date": item.listing_date,
                            "total_shares": item.total_shares,
                            "circulating_shares": item.circulating_shares,
                        })
                    elif hasattr(item, '__dict__'):
                        # 如果是 dataclass 或普通对象，转换为字典
                        converted_data.append(item.__dict__)
                    else:
                        # 其他情况，转换为字符串
                        converted_data.append(str(item))
                # 返回包含所有分页信息的字典
                return {
                    "data": converted_data,
                    "total": data.get("total", 0),
                    "page": data.get("page", page),
                    "size": data.get("size", size),
                    "pages": data.get("pages", 0)
                }
            
            # 如果是列表格式，转换为字典格式
            stocks = data.get("data", []) if isinstance(data, dict) else data
            
            converted_data = []
            for item in stocks:
                if isinstance(item, dict):
                    converted_data.append(item)
                elif isinstance(item, StockInfo):
                    # 如果是 StockInfo 对象，转换为字典
                    converted_data.append({
                        "symbol": item.symbol,
                        "market": item.market,
                        "name": item.name,
                        "industry": item.industry,
                        "sector": item.sector,
                        "listing_date": item.listing_date,
                        "total_shares": item.total_shares,
                        "circulating_shares": item.circulating_shares,
                    })
                elif hasattr(item, '__dict__'):
                    # 如果是 dataclass 或普通对象，转换为字典
                    converted_data.append(item.__dict__)
                else:
                    # 其他情况，转换为字符串
                    converted_data.append(str(item))
            
            # 返回字典格式，包含分页信息
            return {
                "data": converted_data,
                "total": len(converted_data),
                "page": page,
                "size": size,
                "pages": (len(converted_data) + size - 1) // size if size > 0 else 0
            }
        except Exception:
            return {
                "data": [],
                "total": 0,
                "page": page,
                "size": size,
                "pages": 0
            }

    async def get_financials(self, symbol: str, market: str) -> Dict[str, Any]:
        """获取财务数据"""
        try:
            # 只有在底层 provider 实现了该方法时才调用
            if hasattr(self.provider, "get_financials"):
                return await self.provider.get_financials(symbol, market)  # type: ignore[attr-defined]
            return {}
        except Exception:
            return {}

    async def get_shareholders(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取股东研究 / 股东信息"""
        try:
            if hasattr(self.provider, "get_shareholder_research"):
                return await self.provider.get_shareholder_research(symbol, market, limit)  # type: ignore[attr-defined]
            return []
        except Exception:
            return []

    async def get_capital_structure(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取股本结构信息"""
        try:
            if hasattr(self.provider, "get_capital_structure"):
                return await self.provider.get_capital_structure(symbol, market, limit)  # type: ignore[attr-defined]
            return []
        except Exception:
            return []

    async def get_capital_operations(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取资本运作信息"""
        try:
            if hasattr(self.provider, "get_capital_operations"):
                return await self.provider.get_capital_operations(symbol, market, limit)  # type: ignore[attr-defined]
            return []
        except Exception:
            return []

    async def get_industry_comments(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取行业点评 / 行业评论信息"""
        try:
            if hasattr(self.provider, "get_industry_comments"):
                return await self.provider.get_industry_comments(symbol, market, limit)  # type: ignore[attr-defined]
            return []
        except Exception:
            return []

    async def get_industry_analysis(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取行业分析信息"""
        try:
            if hasattr(self.provider, "get_industry_analysis"):
                return await self.provider.get_industry_analysis(symbol, market, limit)  # type: ignore[attr-defined]
            return []
        except Exception:
            return []

    async def get_business_analysis(self, symbol: str, market: str, limit: int) -> List[Dict[str, Any]]:
        """获取业务分析信息"""
        try:
            if hasattr(self.provider, "get_business_analysis"):
                return await self.provider.get_business_analysis(symbol, market, limit)  # type: ignore[attr-defined]
            return []
        except Exception:
            return []