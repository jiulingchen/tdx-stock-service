"""
WebSocket 连接管理器

功能：
- 管理WebSocket连接
- 跟踪订阅状态
- 限制连接数
- 处理连接生命周期
"""
import asyncio
import logging
import time
import uuid
from typing import Dict, Set, Optional, Any
from collections import defaultdict
from datetime import datetime

logger = logging.getLogger(__name__)


class WebSocketConnection:
    """WebSocket连接封装"""
    
    def __init__(self, websocket: Any, connection_id: str, client_ip: str):
        self.websocket = websocket
        self.connection_id = connection_id
        self.client_ip = client_ip
        self.created_at = datetime.utcnow()
        self.last_activity = time.time()
        self.subscriptions: Set[str] = set()  # 订阅的通道集合
        self.protocol_version: Optional[int] = None
    
    def add_subscription(self, channel: str):
        """添加订阅"""
        self.subscriptions.add(channel)
        self.last_activity = time.time()
    
    def remove_subscription(self, channel: str):
        """移除订阅"""
        self.subscriptions.discard(channel)
        self.last_activity = time.time()
    
    def update_activity(self):
        """更新活动时间"""
        self.last_activity = time.time()
    
    def is_active(self, timeout: float = 300.0) -> bool:
        """检查连接是否活跃"""
        return time.time() - self.last_activity < timeout


class WebSocketManager:
    """WebSocket连接管理器"""
    
    def __init__(
        self,
        max_connections_per_ip: int = 10,
        max_total_connections: int = 1000,
        connection_timeout: float = 300.0,
    ):
        """
        初始化WebSocket管理器
        
        Args:
            max_connections_per_ip: 每个IP最大连接数
            max_total_connections: 总最大连接数
            connection_timeout: 连接超时时间（秒）
        """
        self.max_connections_per_ip = max_connections_per_ip
        self.max_total_connections = max_total_connections
        self.connection_timeout = connection_timeout
        
        # 连接存储
        self.connections: Dict[str, WebSocketConnection] = {}
        self.connections_by_ip: Dict[str, Set[str]] = defaultdict(set)
        self.subscriptions: Dict[str, Set[str]] = defaultdict(set)  # channel -> connection_ids
        
        # 锁
        self._lock = asyncio.Lock()
        
        # 统计
        self.total_connections = 0
        self.total_disconnections = 0
    
    async def register_connection(
        self,
        websocket: Any,
        client_ip: str,
    ) -> Optional[str]:
        """
        注册WebSocket连接
        
        Returns:
            连接ID（如果成功），None（如果失败）
        """
        async with self._lock:
            # 检查总连接数
            if self.total_connections >= self.max_total_connections:
                logger.warning(
                    f"[WebSocketManager] 总连接数已达上限: {self.total_connections}/{self.max_total_connections}"
                )
                return None
            
            # 检查IP连接数
            ip_connections = len(self.connections_by_ip[client_ip])
            if ip_connections >= self.max_connections_per_ip:
                logger.warning(
                    f"[WebSocketManager] IP连接数已达上限: {client_ip}, {ip_connections}/{self.max_connections_per_ip}"
                )
                return None
            
            # 创建连接
            connection_id = str(uuid.uuid4())
            connection = WebSocketConnection(websocket, connection_id, client_ip)
            
            self.connections[connection_id] = connection
            self.connections_by_ip[client_ip].add(connection_id)
            self.total_connections += 1
            
            logger.info(
                f"[WebSocketManager] 新连接注册: connection_id={connection_id}, "
                f"ip={client_ip}, total={self.total_connections}"
            )
            
            return connection_id
    
    async def unregister_connection(self, connection_id: str):
        """注销WebSocket连接"""
        async with self._lock:
            if connection_id not in self.connections:
                return
            
            connection = self.connections[connection_id]
            client_ip = connection.client_ip
            
            # 移除所有订阅
            for channel in list(connection.subscriptions):
                await self._unsubscribe_internal(connection_id, channel)
            
            # 移除连接
            del self.connections[connection_id]
            self.connections_by_ip[client_ip].discard(connection_id)
            if not self.connections_by_ip[client_ip]:
                del self.connections_by_ip[client_ip]
            
            self.total_connections -= 1
            self.total_disconnections += 1
            
            logger.info(
                f"[WebSocketManager] 连接注销: connection_id={connection_id}, "
                f"ip={client_ip}, total={self.total_connections}"
            )
    
    async def subscribe(self, connection_id: str, channel: str) -> bool:
        """
        订阅通道
        
        Returns:
            是否成功
        """
        async with self._lock:
            if connection_id not in self.connections:
                return False
            
            connection = self.connections[connection_id]
            connection.add_subscription(channel)
            self.subscriptions[channel].add(connection_id)
            
            logger.debug(
                f"[WebSocketManager] 订阅: connection_id={connection_id}, "
                f"channel={channel}, total_subscriptions={len(connection.subscriptions)}"
            )
            
            return True
    
    async def unsubscribe(self, connection_id: str, channel: str) -> bool:
        """
        取消订阅通道
        
        Returns:
            是否成功
        """
        async with self._lock:
            return await self._unsubscribe_internal(connection_id, channel)
    
    async def _unsubscribe_internal(self, connection_id: str, channel: str) -> bool:
        """内部取消订阅方法（需要持有锁）"""
        if connection_id not in self.connections:
            return False
        
        connection = self.connections[connection_id]
        connection.remove_subscription(channel)
        self.subscriptions[channel].discard(connection_id)
        
        # 如果没有订阅者了，清理通道
        if not self.subscriptions[channel]:
            del self.subscriptions[channel]
        
        return True
    
    async def get_subscribers(self, channel: str) -> Set[str]:
        """获取通道的所有订阅者连接ID"""
        async with self._lock:
            return self.subscriptions.get(channel, set()).copy()
    
    async def send_to_connection(
        self,
        connection_id: str,
        data: bytes,
    ) -> bool:
        """
        向指定连接发送数据
        
        Returns:
            是否成功
        """
        async with self._lock:
            if connection_id not in self.connections:
                return False
            
            connection = self.connections[connection_id]
            connection.update_activity()
        
        # 在锁外发送数据，避免阻塞
        try:
            await connection.websocket.send_bytes(data)
            return True
        except Exception as e:
            logger.warning(
                f"[WebSocketManager] 发送数据失败: connection_id={connection_id}, error={e}"
            )
            # 连接可能已断开，注销它
            await self.unregister_connection(connection_id)
            return False
    
    async def broadcast_to_channel(
        self,
        channel: str,
        data: bytes,
    ) -> int:
        """
        向通道的所有订阅者广播数据
        
        Returns:
            成功发送的连接数
        """
        subscriber_ids = await self.get_subscribers(channel)
        if not subscriber_ids:
            return 0
        
        # 并行发送
        tasks = [
            self.send_to_connection(conn_id, data)
            for conn_id in subscriber_ids
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        success_count = sum(1 for r in results if r is True)
        
        logger.debug(
            f"[WebSocketManager] 广播: channel={channel}, "
            f"subscribers={len(subscriber_ids)}, success={success_count}"
        )
        
        return success_count
    
    async def cleanup_inactive_connections(self):
        """清理非活跃连接"""
        async with self._lock:
            inactive_connections = [
                conn_id
                for conn_id, conn in self.connections.items()
                if not conn.is_active(self.connection_timeout)
            ]
        
        for conn_id in inactive_connections:
            logger.info(f"[WebSocketManager] 清理非活跃连接: connection_id={conn_id}")
            await self.unregister_connection(conn_id)
    
    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        return {
            "total_connections": self.total_connections,
            "total_disconnections": self.total_disconnections,
            "unique_ips": len(self.connections_by_ip),
            "total_subscriptions": sum(len(subs) for subs in self.subscriptions.values()),
            "max_connections_per_ip": self.max_connections_per_ip,
            "max_total_connections": self.max_total_connections,
            "connection_timeout": self.connection_timeout,
        }
    
    def get_connection_info(self, connection_id: str) -> Optional[Dict[str, Any]]:
        """获取连接信息"""
        if connection_id not in self.connections:
            return None
        
        conn = self.connections[connection_id]
        return {
            "connection_id": conn.connection_id,
            "client_ip": conn.client_ip,
            "created_at": conn.created_at.isoformat(),
            "last_activity": conn.last_activity,
            "subscriptions": list(conn.subscriptions),
            "subscription_count": len(conn.subscriptions),
        }


# 全局WebSocket管理器实例
websocket_manager = WebSocketManager()
