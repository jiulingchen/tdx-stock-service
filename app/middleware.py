"""
高性能、高可用中间件集合
包括限流、超时、请求日志等
"""
import asyncio
import time
import logging
from typing import Callable, Dict, Optional
from collections import defaultdict
from datetime import datetime, timedelta

from fastapi import Request, Response, HTTPException, status
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp

logger = logging.getLogger(__name__)


class RateLimitMiddleware(BaseHTTPMiddleware):
    """限流中间件 - 防止高并发时系统过载"""
    
    def __init__(
        self,
        app: ASGIApp,
        calls_per_second: float = 100.0,
        burst_size: int = 200,
        per_route: bool = False
    ):
        super().__init__(app)
        self.calls_per_second = calls_per_second
        self.burst_size = burst_size
        self.per_route = per_route
        
        # 令牌桶算法实现
        self.buckets: Dict[str, Dict] = defaultdict(lambda: {
            'tokens': burst_size,
            'last_refill': time.time()
        })
        self.lock = asyncio.Lock()
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        # 健康检查接口不限流
        if request.url.path in ['/health', '/', '/docs', '/redoc', '/openapi.json']:
            return await call_next(request)
        
        # 生成限流键
        if self.per_route:
            key = f"{request.method}:{request.url.path}"
        else:
            # 使用客户端IP作为限流键
            client_ip = request.client.host if request.client else "unknown"
            key = client_ip
        
        async with self.lock:
            bucket = self.buckets[key]
            now = time.time()
            
            # 计算应该补充的令牌数
            elapsed = now - bucket['last_refill']
            tokens_to_add = elapsed * self.calls_per_second
            
            # 补充令牌，但不超过burst_size
            bucket['tokens'] = min(
                self.burst_size,
                bucket['tokens'] + tokens_to_add
            )
            bucket['last_refill'] = now
            
            # 检查是否有足够的令牌
            if bucket['tokens'] < 1:
                logger.warning(f"Rate limit exceeded for {key}")
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail=f"请求过于频繁，请稍后再试"
                )
            
            # 消耗一个令牌
            bucket['tokens'] -= 1
        
        return await call_next(request)


class TimeoutMiddleware(BaseHTTPMiddleware):
    """请求超时中间件 - 防止长时间运行的任务阻塞系统"""
    
    def __init__(self, app: ASGIApp, timeout_seconds: float = 30.0):
        super().__init__(app)
        self.timeout_seconds = timeout_seconds
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        # 对于SSE等长连接，使用更长的超时时间
        if '/sse/' in request.url.path or '/ws' in request.url.path:
            timeout = self.timeout_seconds * 10  # SSE允许10倍超时时间
        else:
            timeout = self.timeout_seconds
        
        try:
            return await asyncio.wait_for(
                call_next(request),
                timeout=timeout
            )
        except asyncio.TimeoutError:
            logger.error(f"Request timeout: {request.method} {request.url.path}")
            raise HTTPException(
                status_code=status.HTTP_504_GATEWAY_TIMEOUT,
                detail=f"请求超时（超过{timeout}秒）"
            )


class RequestLoggingMiddleware(BaseHTTPMiddleware):
    """请求日志中间件 - 记录请求性能指标"""
    
    def __init__(self, app: ASGIApp, log_slow_requests: bool = True, slow_threshold: float = 1.0):
        super().__init__(app)
        self.log_slow_requests = log_slow_requests
        self.slow_threshold = slow_threshold
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        start_time = time.time()
        
        # 记录请求开始
        logger.debug(f"Request started: {request.method} {request.url.path}")
        
        try:
            response = await call_next(request)
            process_time = time.time() - start_time
            
            # 记录慢请求
            if self.log_slow_requests and process_time > self.slow_threshold:
                logger.warning(
                    f"Slow request: {request.method} {request.url.path} "
                    f"took {process_time:.3f}s"
                )
            
            # 添加性能头
            response.headers["X-Process-Time"] = str(process_time)
            
            return response
        except Exception as exc:
            process_time = time.time() - start_time
            logger.error(
                f"Request failed: {request.method} {request.url.path} "
                f"took {process_time:.3f}s, error: {exc}"
            )
            raise


class ConcurrencyControlMiddleware(BaseHTTPMiddleware):
    """并发控制中间件 - 限制同时处理的请求数"""
    
    def __init__(self, app: ASGIApp, max_concurrent: int = 100):
        super().__init__(app)
        self.max_concurrent = max_concurrent
        self.semaphore = asyncio.Semaphore(max_concurrent)
        self.current_requests = 0
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        # 健康检查接口不受并发限制
        if request.url.path in ['/health', '/']:
            return await call_next(request)
        
        async with self.semaphore:
            self.current_requests += 1
            try:
                return await call_next(request)
            finally:
                self.current_requests -= 1

