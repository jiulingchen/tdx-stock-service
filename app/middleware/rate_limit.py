"""
请求限流中间件
"""
import time
from collections import defaultdict
from typing import Dict, Tuple
from fastapi import Request, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
import logging

logger = logging.getLogger(__name__)


class RateLimitMiddleware(BaseHTTPMiddleware):
    """
    基于滑动窗口的请求限流中间件
    
    特性：
    - 按IP和路径限流
    - 滑动窗口算法
    - 可配置的限流规则
    """
    
    def __init__(self, app, requests_per_minute: int = 100, requests_per_second: int = 10):
        super().__init__(app)
        self.requests_per_minute = requests_per_minute
        self.requests_per_second = requests_per_second
        # 存储请求记录: {ip: [(timestamp, path), ...]}
        self.request_history: Dict[str, list] = defaultdict(list)
        self._cleanup_interval = 60  # 清理过期记录的间隔（秒）
        self._last_cleanup = time.time()
    
    async def dispatch(self, request: Request, call_next):
        # 跳过健康检查和文档接口
        if request.url.path in ["/health", "/", "/docs", "/redoc", "/openapi.json"]:
            return await call_next(request)
        
        # 跳过 SSE 端点（长连接，不应该限流）
        if request.url.path.startswith("/api/stock/sse/") or request.url.path.startswith("/api/stock/ws/"):
            return await call_next(request)
        
        # 获取客户端IP
        client_ip = request.client.host if request.client else "unknown"
        path = request.url.path
        
        # 清理过期记录
        current_time = time.time()
        if current_time - self._last_cleanup > self._cleanup_interval:
            self._cleanup_old_records(current_time)
            self._last_cleanup = current_time
        
        # 跳过 WebSocket 握手请求（WebSocket 由专门的中间件处理）
        if request.headers.get("upgrade", "").lower() == "websocket":
            return await call_next(request)
        
        # 检查限流
        if not self._check_rate_limit(client_ip, path, current_time):
            logger.warning(f"[RateLimit] 请求被限流: IP={client_ip}, path={path}")
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content={
                    "detail": "请求过于频繁，请稍后再试",
                    "error": {
                        "code": "TOO_MANY_REQUESTS",
                        "message": "请求过于频繁，请稍后再试"
                    }
                }
            )
        
        # 记录请求
        self.request_history[client_ip].append((current_time, path))
        
        # 执行请求
        response = await call_next(request)
        return response
    
    def _check_rate_limit(self, ip: str, path: str, current_time: float) -> bool:
        """检查是否超过限流阈值"""
        history = self.request_history[ip]
        
        # 清理1分钟前的记录
        one_minute_ago = current_time - 60
        recent_requests = [(ts, p) for ts, p in history if ts > one_minute_ago]
        self.request_history[ip] = recent_requests
        
        # 检查每分钟限流
        if len(recent_requests) >= self.requests_per_minute:
            return False
        
        # 检查每秒限流（只检查最近1秒的请求）
        one_second_ago = current_time - 1
        second_requests = [ts for ts, p in recent_requests if ts > one_second_ago]
        if len(second_requests) >= self.requests_per_second:
            return False
        
        return True
    
    def _cleanup_old_records(self, current_time: float):
        """清理过期记录"""
        cutoff_time = current_time - 120  # 保留2分钟内的记录
        for ip in list(self.request_history.keys()):
            self.request_history[ip] = [
                (ts, path) for ts, path in self.request_history[ip] if ts > cutoff_time
            ]
            if not self.request_history[ip]:
                del self.request_history[ip]
