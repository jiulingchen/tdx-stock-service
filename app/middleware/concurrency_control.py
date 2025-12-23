"""
并发控制中间件
"""
import asyncio
import logging
from typing import Callable
from fastapi import Request, HTTPException, status
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse, Response

logger = logging.getLogger(__name__)


class ConcurrencyControlMiddleware(BaseHTTPMiddleware):
    """
    并发控制中间件
    
    功能：
    - 限制同时处理的请求数量
    - 防止服务器过载
    - 超过限制时返回503错误
    """
    
    def __init__(self, app, max_concurrent_requests: int = 100):
        super().__init__(app)
        self.max_concurrent_requests = max_concurrent_requests
        self.semaphore = asyncio.Semaphore(max_concurrent_requests)
        self.current_requests = 0
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        # 跳过健康检查和文档接口
        if request.url.path in ["/health", "/", "/docs", "/redoc", "/openapi.json"]:
            return await call_next(request)
        
        # SSE端点不限制并发（它们是长连接，需要保持）
        if request.url.path.startswith("/api/stock/sse/") or request.url.path.startswith("/api/quotes/sse/"):
            return await call_next(request)
        
        # 尝试获取信号量（非阻塞方式，使用超时实现）
        # 如果无法立即获取，返回503错误
        try:
            # 使用很短的超时时间（0.001秒）实现非阻塞获取
            await asyncio.wait_for(self.semaphore.acquire(), timeout=0.001)
            self.current_requests += 1
            try:
                response = await call_next(request)
                return response
            finally:
                self.current_requests -= 1
                self.semaphore.release()
        except asyncio.TimeoutError:
            # 无法立即获取信号量，返回503错误
            request_id = getattr(request.state, "request_id", "unknown")
            current = self.max_concurrent_requests - self.semaphore._value if hasattr(self.semaphore, '_value') else self.current_requests
            logger.warning(
                f"[ConcurrencyControl] 并发限制: {request.method} {request.url.path} "
                f"current={current} max={self.max_concurrent_requests} request_id={request_id}"
            )
            return JSONResponse(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                content={
                    "success": False,
                    "error": "服务器繁忙，请稍后重试",
                    "status_code": 503,
                    "request_id": request_id
                }
            )
