"""
Redis Pub/Sub 数据发布服务

功能：
- 定期从数据源获取股票报价和K线数据
- 将数据发布到Redis通道供SSE订阅者消费
- 支持批量发布和单条发布
- 提供发布统计和监控
"""
import asyncio
import json
import logging
from typing import Dict, List, Set, Optional, Tuple, Any
from datetime import datetime, timedelta
import redis.asyncio as aioredis

logger = logging.getLogger(__name__)


class PubSubPublisher:
    """
    Redis Pub/Sub 发布器
    
    特性：
    - 连接池复用，高性能
    - 批量发布，减少网络开销
    - 发布统计和监控
    - 自动重连机制
    """
    
    def __init__(
        self,
        redis_url: str,
        max_connections: int = 10,
        reconnect_interval: float = 5.0,
    ):
        self.redis_url = redis_url
        self.max_connections = max_connections
        self.reconnect_interval = reconnect_interval
        self.redis: Optional[aioredis.Redis] = None
        self._lock = asyncio.Lock()
        
        # 发布统计
        self.publish_stats: Dict[str, Dict[str, int]] = {
            "quotes": {"total": 0, "success": 0, "failed": 0},
            "bars": {"total": 0, "success": 0, "failed": 0},
        }
        self.last_publish_time: Dict[str, datetime] = {}
    
    async def connect(self):
        """连接到Redis"""
        async with self._lock:
            if self.redis is None:
                try:
                    self.redis = aioredis.from_url(
                        self.redis_url,
                        encoding="utf-8",
                        decode_responses=True,
                        max_connections=self.max_connections,
                        socket_connect_timeout=2.0,  # 实时性优化：减少连接超时
                        socket_timeout=2.0,  # 实时性优化：减少socket超时
                        retry_on_timeout=True,
                        health_check_interval=10,  # 实时性优化：更频繁的健康检查
                    )
                    # 测试连接
                    await self.redis.ping()
                    logger.info("[PubSubPublisher] Redis连接成功")
                except Exception as e:
                    logger.error(f"[PubSubPublisher] Redis连接失败: {e}", exc_info=True)
                    self.redis = None
                    raise
    
    async def disconnect(self):
        """断开Redis连接"""
        async with self._lock:
            if self.redis:
                try:
                    await self.redis.close()
                    logger.info("[PubSubPublisher] Redis连接已关闭")
                except Exception as e:
                    logger.warning(f"[PubSubPublisher] 关闭Redis连接时出错: {e}")
                finally:
                    self.redis = None
    
    async def _ensure_connected(self):
        """确保Redis连接可用"""
        if self.redis is None:
            await self.connect()
        # 再次检查，确保连接成功
        if self.redis is None:
            raise RuntimeError("[PubSubPublisher] 无法建立Redis连接")
        try:
            await self.redis.ping()
        except Exception:
            logger.warning("[PubSubPublisher] Redis连接断开，尝试重连...")
            await self.disconnect()
            await self.connect()
            # 重连后再次检查
            if self.redis is None:
                raise RuntimeError("[PubSubPublisher] 重连Redis失败")
    
    async def publish_quote(
        self,
        market: str,
        symbol: str,
        quote_data: Dict[str, Any],
    ) -> bool:
        """
        发布股票报价到Redis通道（实时性优化版本）
        
        Args:
            market: 市场代码 (SH/SZ)
            symbol: 股票代码
            quote_data: 报价数据字典
        
        Returns:
            bool: 发布是否成功
        """
        channel = f"quotes:{market}{symbol}"
        try:
            await self._ensure_connected()
            
            # 确保连接已建立
            if self.redis is None:
                raise RuntimeError("[PubSubPublisher] Redis连接不可用")
            
            # 序列化数据（实时性优化：使用orjson如果可用，否则使用json）
            try:
                import orjson  # type: ignore
                message = orjson.dumps(quote_data).decode('utf-8')
            except ImportError:
                message = json.dumps(quote_data, ensure_ascii=False)
            
            # 发布到Redis（实时性优化：设置超时）
            try:
                subscribers = await asyncio.wait_for(
                    self.redis.publish(channel, message),
                    timeout=0.5  # 发布操作最多0.5秒
                )
            except asyncio.TimeoutError:
                logger.warning(f"[PubSubPublisher] 发布报价超时: {channel}")
                return False
            
            # 更新统计
            self.publish_stats["quotes"]["total"] += 1
            self.publish_stats["quotes"]["success"] += 1
            self.last_publish_time[f"quote:{market}:{symbol}"] = datetime.now()
            
            if subscribers > 0:
                logger.debug(
                    f"[PubSubPublisher] 发布报价成功: {channel}, "
                    f"subscribers={subscribers}"
                )
            
            return True
        except Exception as e:
            self.publish_stats["quotes"]["failed"] += 1
            logger.error(
                f"[PubSubPublisher] 发布报价失败: {channel}, error={e}",
                exc_info=True
            )
            return False
    
    async def publish_quotes_batch(
        self,
        quotes: List[Dict[str, Any]],
    ) -> int:
        """
        批量发布股票报价
        
        Args:
            quotes: 报价列表，每个元素包含 market, symbol, data
        
        Returns:
            int: 成功发布的数量
        """
        if not quotes:
            return 0
        
        success_count = 0
        try:
            await self._ensure_connected()
            
            # 确保连接已建立
            if self.redis is None:
                raise RuntimeError("[PubSubPublisher] Redis连接不可用")
            
            # 实时性优化：使用pipeline批量发布，减少网络往返
            # 设置pipeline不等待响应，提高性能
            pipe = self.redis.pipeline()
            channels = []
            
            for quote in quotes:
                market = quote.get("market", "")
                symbol = quote.get("symbol", "")
                data = quote.get("data", quote)
                channel = f"quotes:{market}{symbol}"
                # 实时性优化：使用orjson如果可用
                try:
                    import orjson  # type: ignore
                    message = orjson.dumps(data).decode('utf-8')
                except ImportError:
                    message = json.dumps(data, ensure_ascii=False)
                pipe.publish(channel, message)
                channels.append(channel)
            
            # 执行批量发布（实时性优化：不等待所有结果，立即返回）
            # 使用asyncio.wait_for确保不会无限等待
            try:
                results = await asyncio.wait_for(pipe.execute(), timeout=1.0)
            except asyncio.TimeoutError:
                logger.warning(f"[PubSubPublisher] 批量发布超时: channels={len(channels)}")
                # 超时后仍然尝试获取部分结果
                results = [0] * len(channels)  # 假设失败，后续会重试
            
            # 更新统计
            for i, result in enumerate(results):
                self.publish_stats["quotes"]["total"] += 1
                if isinstance(result, int) and result >= 0:
                    self.publish_stats["quotes"]["success"] += 1
                    success_count += 1
                    if result > 0:
                        logger.debug(
                            f"[PubSubPublisher] 批量发布报价成功: {channels[i]}, "
                            f"subscribers={result}"
                        )
                else:
                    self.publish_stats["quotes"]["failed"] += 1
            
            return success_count
        except Exception as e:
            logger.error(
                f"[PubSubPublisher] 批量发布报价失败: error={e}",
                exc_info=True
            )
            self.publish_stats["quotes"]["failed"] += len(quotes) - success_count
            return success_count
    
    async def publish_bars(
        self,
        market: str,
        symbol: str,
        category: str,
        bars_data: List[Dict[str, Any]],
    ) -> bool:
        """
        发布股票K线数据到Redis通道（实时性优化版本）
        
        Args:
            market: 市场代码 (SH/SZ)
            symbol: 股票代码
            category: K线周期 (day/1m/5m/60m等)
            bars_data: K线数据列表
        
        Returns:
            bool: 发布是否成功
        """
        channel = f"bars:{market}{symbol}:{category}"
        try:
            await self._ensure_connected()
            
            # 确保连接已建立
            if self.redis is None:
                raise RuntimeError("[PubSubPublisher] Redis连接不可用")
            
            # 构建消息内容
            content = {
                "symbol": symbol,
                "market": market,
                "category": category,
                "count": len(bars_data),
                "bars": bars_data,
            }
            # 实时性优化：使用orjson如果可用，否则使用json
            try:
                import orjson  # type: ignore
                message = orjson.dumps(content).decode('utf-8')
            except ImportError:
                message = json.dumps(content, ensure_ascii=False)
            
            # 发布到Redis（实时性优化：设置超时）
            try:
                subscribers = await asyncio.wait_for(
                    self.redis.publish(channel, message),
                    timeout=0.5  # 发布操作最多0.5秒
                )
            except asyncio.TimeoutError:
                logger.warning(f"[PubSubPublisher] 发布K线超时: {channel}")
                return False
            
            # 更新统计
            self.publish_stats["bars"]["total"] += 1
            self.publish_stats["bars"]["success"] += 1
            self.last_publish_time[f"bars:{market}:{symbol}:{category}"] = datetime.now()
            
            if subscribers > 0:
                logger.debug(
                    f"[PubSubPublisher] 发布K线成功: {channel}, "
                    f"subscribers={subscribers}, count={len(bars_data)}"
                )
            
            return True
        except Exception as e:
            self.publish_stats["bars"]["failed"] += 1
            logger.error(
                f"[PubSubPublisher] 发布K线失败: {channel}, error={e}",
                exc_info=True
            )
            return False
    
    def get_stats(self) -> Dict[str, Any]:
        """获取发布统计信息"""
        return {
            "stats": self.publish_stats.copy(),
            "last_publish_times": {
                k: v.isoformat() if isinstance(v, datetime) else str(v)
                for k, v in self.last_publish_time.items()
            },
        }
    
    def reset_stats(self):
        """重置统计信息"""
        self.publish_stats = {
            "quotes": {"total": 0, "success": 0, "failed": 0},
            "bars": {"total": 0, "success": 0, "failed": 0},
        }
        self.last_publish_time.clear()
