from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime
from typing import List, Dict, Any, Optional

from app.core.cache.base import CacheBackend
from app.domains.stocks.services.stock_service import StockService
from app.domains.stocks.entities.stock import Stock, StockBar
from app.domains.stocks.repositories.impl.tdx_stock_repository import TdxStockRepository

logger = logging.getLogger(__name__)


class StockViewModel:
    """股票视图模型，基于DDD架构"""

    def __init__(self, cache: CacheBackend, service: StockService, akshare_provider: Optional[Any] = None) -> None:
        self.cache = cache
        self.service = service
        # 可选的 AkShare 数据源，用于 TDX 失败时的兜底
        self.akshare_provider = akshare_provider

    async def get_dragon_tiger_list(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取龙虎榜信息"""
        try:
            return await self.service.get_dragon_tiger_list(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取龙虎榜信息失败: {e}")
            return []

    async def get_research_reports(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取研究报告"""
        try:
            return await self.service.get_research_reports(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取研究报告失败: {e}")
            return []

    async def get_related_stocks(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取关联股票信息"""
        try:
            return await self.service.get_related_stocks(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取关联股票信息失败: {e}")
            return []

    async def get_executive_governance(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取高管治理信息"""
        try:
            return await self.service.get_executive_governance(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取高管治理信息失败: {e}")
            return []

    async def get_dividends_splits(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取分红送配信息"""
        try:
            return await self.service.get_dividends_splits(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取分红送配信息失败: {e}")
            return []

    async def get_main_funds_tracking(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取主力资金追踪"""
        try:
            return await self.service.get_main_funds_tracking(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取主力资金追踪失败: {e}")
            return []

    async def get_company_profile(self, symbol: str, market: str) -> Dict[str, Any]:
        """获取公司概况信息"""
        try:
            return await self.service.get_company_profile(symbol, market)
        except Exception as e:
            logger.error(f"获取公司概况信息失败: {e}")
            return {}

    async def get_company_events(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取公司重大事件"""
        try:
            return await self.service.get_company_events(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取公司重大事件失败: {e}")
            return []

    async def get_latest_tips(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取股票最新提示信息"""
        try:
            return await self.service.get_latest_tips(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取股票最新提示信息失败: {e}")
            return []

    async def get_quote(self, symbol: str, market: str) -> Optional[Stock]:
        """
        获取股票实时报价（带缓存优化）
        
        缓存策略：
        - 实时报价数据变化频繁，缓存时间较短（5秒）
        - 使用缓存降级策略，确保服务可用性
        """
        cache_key = f"stock:quote:{market}:{symbol}"
        
        try:
            # 尝试从缓存获取（短缓存时间，保证数据相对实时）
            cached_data = await self.cache.get(cache_key)
            if cached_data is not None:
                logger.debug(f"报价缓存命中: {market}:{symbol}")
                # 将缓存数据转换回 Stock 对象
                from app.domains.stocks.entities.stock import Stock
                return Stock(
                    symbol=cached_data.get("symbol"),
                    market=cached_data.get("market"),
                    name=cached_data.get("name"),
                    last_price=cached_data.get("last_price"),
                    open_price=cached_data.get("open_price"),
                    high_price=cached_data.get("high_price"),
                    low_price=cached_data.get("low_price"),
                    pre_close_price=cached_data.get("pre_close_price"),
                    volume=cached_data.get("volume"),
                    amount=cached_data.get("amount"),
                )
        except Exception as cache_err:
            logger.warning(f"读取报价缓存失败: {cache_err}")
        
        try:
            # 缓存未命中，从服务层获取
            stock = await self.service.get_stock_quote(symbol, market)
            if stock:
                # 转换为字典并缓存（5秒，保证相对实时）
                stock_dict = {
                    "symbol": stock.symbol,
                    "market": stock.market,
                    "name": stock.name,
                    "last_price": stock.last_price,
                    "open_price": stock.open_price,
                    "high_price": stock.high_price,
                    "low_price": stock.low_price,
                    "pre_close_price": stock.pre_close_price,
                    "volume": stock.volume,
                    "amount": stock.amount,
                }
                await self.cache.set(cache_key, stock_dict, ttl_seconds=5)
            
            return stock
        except Exception as e:
            logger.error(f"获取股票报价失败: {market}:{symbol}, error={e}", exc_info=True)
            # 降级策略：返回缓存数据
            try:
                cached_data = await self.cache.get(cache_key)
                if cached_data:
                    from app.domains.stocks.entities.stock import Stock
                    return Stock(
                        symbol=cached_data.get("symbol"),
                        market=cached_data.get("market"),
                        name=cached_data.get("name"),
                        last_price=cached_data.get("last_price"),
                        open_price=cached_data.get("open_price"),
                        high_price=cached_data.get("high_price"),
                        low_price=cached_data.get("low_price"),
                        pre_close_price=cached_data.get("pre_close_price"),
                        volume=cached_data.get("volume"),
                        amount=cached_data.get("amount"),
                    )
            except Exception:
                pass
            return None

    async def get_realtime_bars(self, symbol: str, market: str, category: str, limit: int) -> List[StockBar]:
        """
        获取股票实时K线数据（get_bars的别名，用于向后兼容）
        """
        return await self.get_bars(symbol, market, category, limit)

    async def get_bars(self, symbol: str, market: str, category: str, limit: int) -> List[StockBar]:
        """
        获取股票K线数据（带缓存优化）
        
        缓存策略：
        - K线数据根据周期设置不同的缓存时间
        - 分钟级K线：30秒缓存（相对实时）
        - 日线及以上：5分钟缓存（变化较慢）
        """
        cache_key = f"stock:bars:{market}:{symbol}:{category}:{limit}"
        
        # 根据K线周期设置缓存时间
        if category in ("1m", "5m", "15m", "30m", "60m"):
            cache_ttl = 30  # 分钟级K线：30秒
        elif category in ("day", "week", "month", "quarter", "year"):
            cache_ttl = 300  # 日线及以上：5分钟
        else:
            cache_ttl = 60  # 默认：1分钟
        
        try:
            # 尝试从缓存获取
            cached_data = await self.cache.get(cache_key)
            if cached_data is not None:
                logger.debug(f"K线缓存命中: {market}:{symbol}:{category}")
                # 将缓存数据转换回 StockBar 列表
                from app.domains.stocks.entities.stock import StockBar
                return [
                    StockBar(
                        symbol=bar.get("symbol"),
                        market=bar.get("market"),
                        category=bar.get("category"),
                        time=bar.get("time"),
                        open_price=bar.get("open_price"),
                        high_price=bar.get("high_price"),
                        low_price=bar.get("low_price"),
                        close_price=bar.get("close_price"),
                        volume=bar.get("volume"),
                        amount=bar.get("amount"),
                    )
                    for bar in cached_data
                ]
        except Exception as cache_err:
            logger.warning(f"读取K线缓存失败: {cache_err}")
        
        try:
            # 缓存未命中，从服务层获取
            bars = await self.service.get_stock_bars(symbol, market, category, limit)
            if bars:
                # 转换为字典列表并缓存
                bars_list = [
                    {
                        "symbol": bar.symbol,
                        "market": bar.market,
                        "category": bar.category,
                        "time": bar.time.isoformat() if hasattr(bar.time, "isoformat") else str(bar.time),
                        "open_price": bar.open_price,
                        "high_price": bar.high_price,
                        "low_price": bar.low_price,
                        "close_price": bar.close_price,
                        "volume": bar.volume,
                        "amount": bar.amount,
                    }
                    for bar in bars
                ]
                await self.cache.set(cache_key, bars_list, ttl_seconds=cache_ttl)
            
            return bars
        except Exception as e:
            logger.error(f"获取K线数据失败: {market}:{symbol}:{category}, error={e}", exc_info=True)
            # 降级策略：返回缓存数据
            try:
                cached_data = await self.cache.get(cache_key)
                if cached_data:
                    from app.domains.stocks.entities.stock import StockBar
                    from datetime import datetime
                    return [
                        StockBar(
                            symbol=bar.get("symbol"),
                            market=bar.get("market"),
                            category=bar.get("category"),
                            time=datetime.fromisoformat(bar.get("time")) if isinstance(bar.get("time"), str) else bar.get("time"),
                            open_price=bar.get("open_price"),
                            high_price=bar.get("high_price"),
                            low_price=bar.get("low_price"),
                            close_price=bar.get("close_price"),
                            volume=bar.get("volume"),
                            amount=bar.get("amount"),
                        )
                        for bar in cached_data
                    ]
            except Exception:
                pass
            return []

    async def list_stocks(self, market: str, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        获取股票列表（带缓存优化）
        
        业务场景缓存策略：
        1. 完整列表（limit=None）：缓存时间较长（1小时），因为完整列表变化不频繁
        2. 限制数量（limit有值）：缓存时间较短（30分钟），因为可能是特定查询场景
        3. 缓存降级：服务异常时返回缓存数据，保证系统可用性
        
        Args:
            market: 市场代码 (SH/SZ)
            limit: 限制返回数量，None 表示获取全部
            
        Returns:
            股票列表字典数组
        """
        # 生成缓存键，区分完整列表和限制数量场景
        cache_key = f"stock:list:{market}:{limit or 'all'}"
        
        try:
            # 尝试从缓存获取；HTTP 接口只读缓存，不再直接访问行情源
            cached_data = await self.cache.get(cache_key)
            if cached_data is not None:
                logger.debug(f"缓存命中: market={market}, limit={limit}, count={len(cached_data)}")
                return cached_data
            
            logger.warning(f"股票列表缓存未命中，直接返回空结果以避免阻塞: market={market}, limit={limit}")
            return []

        except Exception as e:
            logger.error(f"从缓存获取股票列表失败: market={market}, limit={limit}, error={e}", exc_info=True)
            return []

    async def refresh_stock_cache(self, market: str, limit: Optional[int] = None) -> None:
        """
        后台任务使用：主动刷新股票列表缓存（允许访问行情源，内部带超时和降级）。
        """
        cache_key = f"stock:list:{market}:{limit or 'all'}"
        try:
            logger.info(f"[sync] 刷新股票列表缓存: market={market}, limit={limit}")
            result: List[Dict[str, Any]] = []

            # 1) 首选：通过 TDX 服务层获取
            try:
                stocks = await asyncio.wait_for(self.service.list_stocks(market, limit), timeout=10.0)
            except asyncio.TimeoutError:
                logger.error(f"[sync] 刷新股票列表缓存超时: market={market}, limit={limit}, timeout=10s")
                stocks = []

            if stocks:
                result = [
                    {
                        "symbol": stock.symbol,
                        "name": stock.name,
                        "market": market,
                    }
                    for stock in stocks
                ]
            
            # 2) 其次：如果 TDX 结果为空，尝试使用 AkShare 获取全量列表
            if not result and self.akshare_provider is not None:
                try:
                    logger.info(f"[sync] TDX 列表为空，尝试使用 AkShare 获取股票列表: market={market}, limit={limit}")
                    ak_list = await self.akshare_provider.get_stock_list(market=market)
                    if ak_list:
                        result = [
                            {
                                "symbol": item.get("symbol"),
                                "name": item.get("name"),
                                "market": item.get("market", market),
                            }
                            for item in ak_list
                        ]
                except Exception as ak_err:
                    logger.error(f"[sync] AkShare 获取股票列表失败: market={market}, error={ak_err}", exc_info=True)

            # 3) 如果配置了 limit，则在已有结果上裁剪
            if result and limit is not None and limit > 0:
                result = result[: limit]

            # 4) 最后兜底：如果仍然为空，使用内置的静态后备列表，确保前端至少有少量标的可用
            if not result:
                logger.warning(f"[sync] 数据源返回为空，使用静态后备股票列表: market={market}, limit={limit}")
                if market.upper() == "SH":
                    result = [
                        {"symbol": "600000", "name": "浦发银行", "market": "SH"},
                        {"symbol": "600036", "name": "招商银行", "market": "SH"},
                        {"symbol": "600519", "name": "贵州茅台", "market": "SH"},
                        {"symbol": "601318", "name": "中国平安", "market": "SH"},
                        {"symbol": "688001", "name": "华兴源创", "market": "SH"},
                        {"symbol": "600031", "name": "三一重工", "market": "SH"},
                        {"symbol": "600104", "name": "上汽集团", "market": "SH"},
                        {"symbol": "600276", "name": "恒瑞医药", "market": "SH"},
                        {"symbol": "600309", "name": "万华化学", "market": "SH"},
                        {"symbol": "600436", "name": "片仔癀", "market": "SH"},
                    ]
                elif market.upper() == "SZ":
                    result = [
                        {"symbol": "000001", "name": "平安银行", "market": "SZ"},
                        {"symbol": "000002", "name": "万科A", "market": "SZ"},
                        {"symbol": "000333", "name": "美的集团", "market": "SZ"},
                        {"symbol": "000651", "name": "格力电器", "market": "SZ"},
                        {"symbol": "000858", "name": "五粮液", "market": "SZ"},
                        {"symbol": "002415", "name": "海康威视", "market": "SZ"},
                        {"symbol": "002475", "name": "立讯精密", "market": "SZ"},
                        {"symbol": "300750", "name": "宁德时代", "market": "SZ"},
                        {"symbol": "300059", "name": "东方财富", "market": "SZ"},
                        {"symbol": "300274", "name": "阳光电源", "market": "SZ"},
                    ]

            cache_ttl = 3600 if limit is None else 1800
            await self.cache.set(cache_key, result, ttl_seconds=cache_ttl)
            logger.info(f"[sync] 股票列表缓存更新完成: market={market}, limit={limit}, count={len(result)}, ttl={cache_ttl}s")
            
        except Exception as e:
            logger.error(f"[sync] 刷新股票列表缓存失败: market={market}, limit={limit}, error={e}", exc_info=True)

    async def list_stocks_paged(self, market: str, page: int, size: int) -> Dict[str, Any]:
        """
        分页获取股票列表

        优先从全量缓存切片返回，避免每次分页都访问行情源；
        仅在缓存缺失时，短超时访问 service 作为兜底。
        """
        try:
            # 优先使用全量缓存
            cache_key_all = f"stock:list:{market}:all"
            all_cached = await self.cache.get(cache_key_all)
            if isinstance(all_cached, list) and all_cached:
                total = len(all_cached)
                if size <= 0:
                    size = 20
                if page < 1:
                    page = 1
                start_idx = (page - 1) * size
                end_idx = start_idx + size
                page_items = all_cached[start_idx:end_idx] if start_idx < total else []
                pages = (total + size - 1) // size
                return {
                    "data": page_items,
                    "total": total,
                    "page": page,
                    "size": size,
                    "pages": pages,
                }

            # 缓存缺失时，短超时兜底访问 service（避免长时间阻塞）
            logger.warning(f"分页列表缓存未命中，尝试短超时访问 service: market={market}, page={page}, size={size}")
            try:
                result = await asyncio.wait_for(self.service.list_stocks_paged(market, page, size), timeout=8.0)
            except asyncio.TimeoutError:
                logger.error(f"分页获取股票列表超时: market={market}, page={page}, size={size}, timeout=8s")
                return {
                    "data": [],
                    "total": 0,
                    "page": page,
                    "size": size,
                    "pages": 0,
                }

            # 如果 result 是一个字典并且包含分页信息，则直接返回
            if isinstance(result, dict) and "total" in result:
                raw_data = result.get("data", [])
                serialized_data = []
                for item in raw_data:
                    if isinstance(item, dict):
                        serialized_data.append(item)
                    elif hasattr(item, "__dict__"):
                        serialized_data.append(item.__dict__)
                    else:
                        serialized_data.append(str(item))
                return {
                    "data": serialized_data,
                    "total": result.get("total", 0),
                    "page": result.get("page", page),
                    "size": result.get("size", size),
                    "pages": result.get("pages", 0),
                }

            # 否则按照列表处理（兼容处理）
            stocks = result if isinstance(result, list) else []
            serialized_data = []
            for item in stocks:
                if isinstance(item, dict):
                    # 如果是字典，直接使用，确保包含必要的字段
                    serialized_data.append({
                        "symbol": item.get("symbol", ""),
                        "name": item.get("name", ""),
                        "market": item.get("market", market),
                    })
                elif hasattr(item, "symbol") and hasattr(item, "name"):
                    # 如果是对象（如 StockInfo），提取属性
                    serialized_data.append({
                        "symbol": getattr(item, "symbol", ""),
                        "name": getattr(item, "name", ""),
                        "market": getattr(item, "market", market),
                    })
                else:
                    # 其他情况跳过
                    continue
            
            return {
                "data": serialized_data,
                "total": len(serialized_data),
                "page": page,
                "size": size,
                "pages": (len(serialized_data) + size - 1) // size if size > 0 else 0,
            }
        except Exception as e:
            logger.error(f"分页获取股票列表失败: {e}", exc_info=True)
            return {
                "data": [],
                "total": 0,
                "page": page,
                "size": size,
                "pages": 0,
            }

    async def get_financials(self, symbol: str, market: str) -> Dict[str, Any]:
        """获取财务数据"""
        try:
            return await self.service.get_financials(symbol, market)
        except Exception as e:
            logger.error(f"获取财务数据失败: {e}")
            return {}

    async def get_shareholders(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取股东研究 / 股东信息"""
        try:
            return await self.service.get_shareholders(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取股东信息失败: {e}")
            return []

    async def get_capital_structure(self, symbol: str, market: str, limit: int = 5) -> List[Dict[str, Any]]:
        """获取股本结构信息"""
        try:
            return await self.service.get_capital_structure(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取股本结构信息失败: {e}")
            return []

    async def get_capital_operations(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取资本运作信息"""
        try:
            return await self.service.get_capital_operations(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取资本运作信息失败: {e}")
            return []

    async def get_industry_comments(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取行业点评 / 行业评论信息"""
        try:
            return await self.service.get_industry_comments(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取行业点评信息失败: {e}")
            return []

    async def get_industry_analysis(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取行业分析信息"""
        try:
            return await self.service.get_industry_analysis(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取行业分析信息失败: {e}")
            return []

    async def get_business_analysis(self, symbol: str, market: str, limit: int = 1) -> List[Dict[str, Any]]:
        """获取业务分析信息"""
        try:
            return await self.service.get_business_analysis(symbol, market, limit)
        except Exception as e:
            logger.error(f"获取业务分析信息失败: {e}")
            return []