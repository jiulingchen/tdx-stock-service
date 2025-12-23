"""
数据发布服务 - 定期获取数据并发布到Redis Pub/Sub

功能：
- 定期从数据源获取股票报价和K线数据
- 将数据发布到Redis通道
- 支持订阅者列表管理
- 自动调整发布频率
"""
import asyncio
import logging
from typing import Dict, Set, List, Tuple, Optional
from datetime import datetime, timedelta
from collections import defaultdict

from app.core.pubsub_publisher import PubSubPublisher
from app.infrastructure.provider_protocols import MarketDataProviderProtocol
from app.domains.stocks.services.stock_service import StockService

logger = logging.getLogger(__name__)


class DataPublisherService:
    """
    数据发布服务
    
    功能：
    - 跟踪活跃的订阅者（通过Redis通道订阅数）
    - 只为有订阅者的标的发布数据
    - 动态调整发布频率
    - 批量获取和发布数据
    """
    
    def __init__(
        self,
        publisher: PubSubPublisher,
        provider: MarketDataProviderProtocol,
        stock_service: Optional[StockService] = None,
        base_interval_seconds: float = 0.3,  # 实时性优化：基础间隔0.3秒
        min_interval_seconds: float = 0.1,   # 实时性优化：最小间隔0.1秒
        max_interval_seconds: float = 2.0,   # 最大间隔2秒（无订阅者时）
    ):
        self.publisher = publisher
        self.provider = provider
        self.stock_service = stock_service  # 用于获取K线数据
        self.base_interval = base_interval_seconds
        self.min_interval = min_interval_seconds
        self.max_interval = max_interval_seconds
        
        # 跟踪订阅的标的
        # {channel: (market, symbol, category, last_publish_time)}
        self.subscribed_symbols: Dict[str, Tuple[str, str, Optional[str], datetime]] = {}
        self._lock = asyncio.Lock()
        
        # 运行状态
        self.running = False
        self._publish_task: Optional[asyncio.Task] = None
    
    async def start(self):
        """启动数据发布服务"""
        if self.running:
            logger.warning("[DataPublisherService] 服务已在运行")
            return
        
        self.running = True
        await self.publisher.connect()
        
        # 启动发布任务
        self._publish_task = asyncio.create_task(self._publish_loop())
        logger.info("[DataPublisherService] 数据发布服务已启动")
    
    async def stop(self):
        """停止数据发布服务"""
        self.running = False
        
        if self._publish_task:
            self._publish_task.cancel()
            try:
                await self._publish_task
            except asyncio.CancelledError:
                pass
        
        await self.publisher.disconnect()
        logger.info("[DataPublisherService] 数据发布服务已停止")
    
    async def register_subscription(
        self,
        channel: str,
        market: str,
        symbol: str,
        category: Optional[str] = None,
    ):
        """注册订阅（当有SSE连接订阅某个通道时调用）"""
        async with self._lock:
            self.subscribed_symbols[channel] = (
                market,
                symbol,
                category,
                datetime.now(),
            )
            logger.debug(
                f"[DataPublisherService] 注册订阅: channel={channel}, "
                f"market={market}, symbol={symbol}, category={category}"
            )
    
    async def unregister_subscription(self, channel: str):
        """注销订阅（当SSE连接断开时调用）"""
        async with self._lock:
            if channel in self.subscribed_symbols:
                del self.subscribed_symbols[channel]
                logger.debug(f"[DataPublisherService] 注销订阅: channel={channel}")
    
    async def _publish_loop(self):
        """主发布循环 - 实时性优化版本"""
        while self.running:
            try:
                # 获取当前订阅的标的
                async with self._lock:
                    active_subscriptions = self.subscribed_symbols.copy()
                
                if not active_subscriptions:
                    # 没有订阅者，等待一段时间
                    await asyncio.sleep(self.max_interval)
                    continue
                
                # 按类型分组订阅
                quote_subscriptions: List[Tuple[str, str]] = []
                bars_subscriptions: Dict[Tuple[str, str, str], Set[str]] = defaultdict(set)
                
                for channel, (market, symbol, category, _) in active_subscriptions.items():
                    if category:
                        # K线订阅
                        bars_subscriptions[(market, symbol, category)].add(channel)
                    else:
                        # 报价订阅
                        quote_subscriptions.append((market, symbol))
                
                # 实时性优化：并行发布报价和K线数据，减少总耗时
                # 使用asyncio.wait_for确保整个发布过程不会超过合理时间
                try:
                    tasks = []
                    if quote_subscriptions:
                        tasks.append(self._publish_quotes(quote_subscriptions))
                    if bars_subscriptions:
                        tasks.append(self._publish_bars(bars_subscriptions))
                    
                    # 并行执行所有发布任务，设置总超时时间
                    if tasks:
                        await asyncio.wait_for(
                            asyncio.gather(*tasks, return_exceptions=True),
                            timeout=5.0  # 整个发布过程最多5秒
                        )
                except asyncio.TimeoutError:
                    logger.warning(
                        f"[DataPublisherService] 发布循环超时: "
                        f"quotes={len(quote_subscriptions)}, bars={len(bars_subscriptions)}, timeout=3s"
                    )
                
                # 动态调整发布间隔（实时性优化：更激进的间隔计算）
                interval = self._calculate_interval(len(active_subscriptions))
                await asyncio.sleep(interval)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(
                    f"[DataPublisherService] 发布循环出错: {e}",
                    exc_info=True
                )
                await asyncio.sleep(self.base_interval)
    
    async def _publish_quotes(self, subscriptions: List[Tuple[str, str]]):
        """发布报价数据（实时性优化版本）"""
        if not subscriptions:
            return
        
        try:
            # 去重
            unique_pairs = list(set(subscriptions))
            
            # 实时性优化：使用asyncio.wait_for设置超时，避免阻塞
            # 批量获取报价（超时时间2秒，确保及时返回）
            try:
                quotes = await asyncio.wait_for(
                    self.provider.get_quotes_batch(unique_pairs),
                    timeout=2.0
                )
            except asyncio.TimeoutError:
                logger.warning(
                    f"[DataPublisherService] 获取报价超时: pairs={len(unique_pairs)}, timeout=2s"
                )
                return
            
            if not quotes:
                return
            
            # 准备发布数据（实时性优化：快速处理）
            publish_data = []
            for quote in quotes:
                market = quote.get("market", "")
                symbol = quote.get("symbol", "")
                if market and symbol:
                    publish_data.append({
                        "market": market,
                        "symbol": symbol,
                        "data": quote,
                    })
            
            # 批量发布（实时性优化：同步等待，但设置超时）
            if publish_data:
                try:
                    # 设置超时，确保不会无限等待
                    success_count = await asyncio.wait_for(
                        self.publisher.publish_quotes_batch(publish_data),
                        timeout=1.0
                    )
                    logger.debug(
                        f"[DataPublisherService] 发布报价: pairs={len(unique_pairs)}, "
                        f"quotes={len(quotes)}, success={success_count}"
                    )
                except asyncio.TimeoutError:
                    logger.warning(
                        f"[DataPublisherService] 发布报价超时: pairs={len(unique_pairs)}, "
                        f"quotes={len(quotes)}, timeout=1s"
                    )
        except Exception as e:
            logger.error(
                f"[DataPublisherService] 发布报价失败: {e}",
                exc_info=True
            )
    
    async def _publish_bars(
        self,
        subscriptions: Dict[Tuple[str, str, str], Set[str]],
    ):
        """发布K线数据"""
        if not subscriptions:
            return
        
        try:
            # 实时性优化：并行获取所有K线数据，减少总耗时
            async def get_bars_for_symbol(market: str, symbol: str, category: str):
                """获取单个标的的K线数据"""
                try:
                    # 实时性优化：使用asyncio.wait_for设置超时
                    if self.stock_service:
                        bars = await asyncio.wait_for(
                            self.stock_service.get_stock_bars(
                                symbol=symbol,
                                market=market,
                                category=category,
                                limit=100,
                            ),
                            timeout=2.0
                        )
                    elif hasattr(self.provider, "get_realtime_bars"):
                        bars_raw = await asyncio.wait_for(
                            self.provider.get_realtime_bars(
                                symbol=symbol,
                                market=market,
                                category=category,
                                limit=100,
                            ),
                            timeout=3.0
                        )
                        bars = bars_raw
                    else:
                        return None, market, symbol, category
                    return bars, market, symbol, category
                except asyncio.TimeoutError:
                    logger.warning(
                        f"[DataPublisherService] 获取K线超时: {market}:{symbol}:{category}, timeout=2s"
                    )
                    return None, market, symbol, category
                except Exception as e:
                    logger.error(
                        f"[DataPublisherService] 获取K线失败: {market}:{symbol}:{category}, error={e}",
                        exc_info=True
                    )
                    return None, market, symbol, category
            
            # 并行获取所有K线数据
            tasks = [
                get_bars_for_symbol(market, symbol, category)
                for (market, symbol, category), _ in subscriptions.items()
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # 处理获取到的K线数据
            for result in results:
                if isinstance(result, BaseException):
                    logger.error(f"[DataPublisherService] 获取K线异常: {result}", exc_info=True)
                    continue
                
                bars, market, symbol, category = result
                if bars is None:
                    continue
                
                channels = subscriptions.get((market, symbol, category), set())
                
                try:
                    if not bars:
                        continue
                    
                    # 转换为字典格式
                    bars_data = []
                    for bar in bars:
                        try:
                            # 处理实体对象或字典
                            if isinstance(bar, dict):
                                # 处理时间字段：可能是字符串或datetime对象
                                time_value = bar.get("time")
                                if time_value is None:
                                    time_str = datetime.now().isoformat()
                                elif isinstance(time_value, datetime):
                                    time_str = time_value.isoformat()
                                elif isinstance(time_value, str):
                                    time_str = time_value
                                else:
                                    time_str = str(time_value)
                                
                                # 安全地转换数值字段
                                def safe_float(value, default=0.0):
                                    """安全地将值转换为float"""
                                    if value is None:
                                        return default
                                    if isinstance(value, (int, float)):
                                        return float(value)
                                    if isinstance(value, str):
                                        try:
                                            return float(value)
                                        except (ValueError, TypeError):
                                            return default
                                    return default
                                
                                def safe_int(value, default=0):
                                    """安全地将值转换为int"""
                                    if value is None:
                                        return default
                                    if isinstance(value, int):
                                        return value
                                    if isinstance(value, float):
                                        return int(value)
                                    if isinstance(value, str):
                                        try:
                                            return int(float(value))
                                        except (ValueError, TypeError):
                                            return default
                                    return default
                                
                                bars_data.append({
                                    "symbol": bar.get("symbol", symbol),
                                    "market": market,
                                    "category": category,
                                    "time": time_str,
                                    "open": safe_float(bar.get("open") or bar.get("open_price"), 0.0),
                                    "high": safe_float(bar.get("high") or bar.get("high_price"), 0.0),
                                    "low": safe_float(bar.get("low") or bar.get("low_price"), 0.0),
                                    "close": safe_float(bar.get("close") or bar.get("close_price"), 0.0),
                                    "volume": safe_int(bar.get("volume"), 0),
                                    "amount": safe_float(bar.get("amount"), 0.0),
                                })
                            else:
                                # 实体对象
                                time_attr = getattr(bar, "time", None)
                                if time_attr is None:
                                    time_str = datetime.now().isoformat()
                                elif isinstance(time_attr, datetime):
                                    time_str = time_attr.isoformat()
                                elif isinstance(time_attr, str):
                                    time_str = time_attr
                                else:
                                    time_str = str(time_attr)
                                
                                # 安全地获取数值属性
                                def safe_get_float(obj, attr_name, default=0.0):
                                    """安全地获取float属性"""
                                    value = getattr(obj, attr_name, None)
                                    if value is None:
                                        return default
                                    if isinstance(value, (int, float)):
                                        return float(value)
                                    if isinstance(value, str):
                                        try:
                                            return float(value)
                                        except (ValueError, TypeError):
                                            return default
                                    return default
                                
                                def safe_get_int(obj, attr_name, default=0):
                                    """安全地获取int属性"""
                                    value = getattr(obj, attr_name, None)
                                    if value is None:
                                        return default
                                    if isinstance(value, int):
                                        return value
                                    if isinstance(value, float):
                                        return int(value)
                                    if isinstance(value, str):
                                        try:
                                            return int(float(value))
                                        except (ValueError, TypeError):
                                            return default
                                    return default
                                
                                bars_data.append({
                                    "symbol": getattr(bar, "symbol", symbol),
                                    "market": market,
                                    "category": category,
                                    "time": time_str,
                                    "open": safe_get_float(bar, "open_price", 0.0),
                                    "high": safe_get_float(bar, "high_price", 0.0),
                                    "low": safe_get_float(bar, "low_price", 0.0),
                                    "close": safe_get_float(bar, "close_price", 0.0),
                                    "volume": safe_get_int(bar, "volume", 0),
                                    "amount": safe_get_float(bar, "amount", 0.0),
                                })
                        except Exception as e:
                            logger.error(
                                f"[DataPublisherService] 转换K线数据失败: {market}:{symbol}:{category}, "
                                f"bar={bar}, error={e}",
                                exc_info=True
                            )
                            continue  # 跳过这条数据，继续处理下一条
                    
                    # 发布到Redis（实时性优化：同步等待，但设置超时）
                    if bars_data:
                        try:
                            # 设置超时，确保不会无限等待
                            success = await asyncio.wait_for(
                                self.publisher.publish_bars(
                                    market=market,
                                    symbol=symbol,
                                    category=category,
                                    bars_data=bars_data,
                                ),
                                timeout=1.0
                            )
                            logger.debug(
                                f"[DataPublisherService] 发布K线: {market}:{symbol}:{category}, "
                                f"bars={len(bars_data)}, channels={len(channels)}, success={success}"
                            )
                        except asyncio.TimeoutError:
                            logger.warning(
                                f"[DataPublisherService] 发布K线超时: {market}:{symbol}:{category}, "
                                f"bars={len(bars_data)}, timeout=1s"
                            )
                except Exception as e:
                    logger.error(
                        f"[DataPublisherService] 发布K线失败: {market}:{symbol}:{category}, "
                        f"error={e}",
                        exc_info=True
                    )
        except Exception as e:
            logger.error(
                f"[DataPublisherService] 批量发布K线失败: {e}",
                exc_info=True
            )
    
    def _calculate_interval(self, subscription_count: int) -> float:
        """
        根据订阅数量动态计算发布间隔（实时性优化版本）
        
        订阅越多，发布频率越高（间隔越短）
        优化：更激进的间隔计算，确保数据及时推送
        """
        if subscription_count == 0:
            return self.max_interval
        
        # 实时性优化：更激进的间隔计算
        # 1-5个订阅：0.3秒间隔
        # 6-10个订阅：0.2秒间隔
        # 11-20个订阅：0.15秒间隔
        # 21+个订阅：0.1秒间隔（最小间隔）
        if subscription_count <= 5:
            target_interval = self.base_interval
        elif subscription_count <= 10:
            target_interval = self.base_interval * 0.67  # 约0.2秒
        elif subscription_count <= 20:
            target_interval = self.base_interval * 0.5   # 约0.15秒
        else:
            target_interval = self.min_interval  # 0.1秒
        
        # 确保在最小和最大间隔之间
        interval = max(
            self.min_interval,
            min(self.max_interval, target_interval)
        )
        
        return interval
