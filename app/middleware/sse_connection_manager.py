"""
SSE连接管理器 - 管理SSE连接的生命周期和资源限制
"""
import asyncio
import logging
from typing import Dict, Set
from collections import defaultdict

logger = logging.getLogger(__name__)


class SSEConnectionManager:
    """
    SSE连接管理器
    
    功能：
    - 跟踪活跃的SSE连接
    - 限制每个IP的连接数
    - 管理连接清理
    """
    
    def __init__(self, max_connections_per_ip: int = 10, max_total_connections: int = 1000):
        self.max_connections_per_ip = max_connections_per_ip
        self.max_total_connections = max_total_connections
        # {ip: set(connection_id, ...)}
        self.connections_by_ip: Dict[str, Set[str]] = defaultdict(set)
        # {connection_id: ip}
        self.connection_to_ip: Dict[str, str] = {}
        self.total_connections = 0
        self._lock = asyncio.Lock()
    
    async def register_connection(self, connection_id: str, client_ip: str) -> bool:
        """
        注册SSE连接
        
        返回：
        - True: 注册成功
        - False: 超过限制，注册失败
        """
        async with self._lock:
            # 检查总连接数
            if self.total_connections >= self.max_total_connections:
                logger.warning(
                    f"[SSE] 总连接数已达上限: {self.total_connections}/{self.max_total_connections}"
                )
                return False
            
            # 检查IP连接数
            ip_connections = len(self.connections_by_ip[client_ip])
            if ip_connections >= self.max_connections_per_ip:
                logger.warning(
                    f"[SSE] IP连接数已达上限: IP={client_ip}, "
                    f"connections={ip_connections}/{self.max_connections_per_ip}"
                )
                return False
            
            # 注册连接
            self.connections_by_ip[client_ip].add(connection_id)
            self.connection_to_ip[connection_id] = client_ip
            self.total_connections += 1
            
            logger.debug(
                f"[SSE] 连接已注册: connection_id={connection_id}, "
                f"IP={client_ip}, total={self.total_connections}"
            )
            return True
    
    async def unregister_connection(self, connection_id: str):
        """注销SSE连接"""
        async with self._lock:
            if connection_id not in self.connection_to_ip:
                return
            
            client_ip = self.connection_to_ip[connection_id]
            self.connections_by_ip[client_ip].discard(connection_id)
            del self.connection_to_ip[connection_id]
            self.total_connections -= 1
            
            # 清理空的IP记录
            if not self.connections_by_ip[client_ip]:
                del self.connections_by_ip[client_ip]
            
            logger.debug(
                f"[SSE] 连接已注销: connection_id={connection_id}, "
                f"IP={client_ip}, total={self.total_connections}"
            )
    
    def get_stats(self) -> Dict[str, int]:
        """获取连接统计信息"""
        return {
            "total_connections": self.total_connections,
            "unique_ips": len(self.connections_by_ip),
            "max_total": self.max_total_connections,
            "max_per_ip": self.max_connections_per_ip
        }


# 全局SSE连接管理器实例
sse_connection_manager = SSEConnectionManager()
