"""
超时中间件
"""
import asyncio
import logging
from fastapi import Request, HTTPException, status
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse

logger = logging.getLogger(__name__)


class TimeoutMiddleware(BaseHTTPMiddleware):
    """
    请求超时中间件
    
    功能：
    - 为每个请求设置超时时间
    - 超时后返回504错误
    - 防止长时间运行的请求阻塞服务器
    """
    
    def __init__(self, app, timeout_seconds: float = 60.0):
        super().__init__(app)
        self.timeout_seconds = timeout_seconds
    
    async def dispatch(self, request: Request, call_next):
        # 跳过健康检查和文档接口
        if request.url.path in ["/health", "/", "/docs", "/redoc", "/openapi.json"]:
            return await call_next(request)
        
        # SSE端点不设置超时（它们是长连接）
        if request.url.path.startswith("/api/stock/sse/") or request.url.path.startswith("/api/quotes/sse/"):
            return await call_next(request)
        
        try:
            # 使用asyncio.wait_for设置超时
            response = await asyncio.wait_for(
                call_next(request),
                timeout=self.timeout_seconds
            )
            return response
        except asyncio.TimeoutError:
            request_id = getattr(request.state, "request_id", "unknown")
            logger.warning(
                f"[Timeout] 请求超时: {request.method} {request.url.path} "
                f"timeout={self.timeout_seconds}s request_id={request_id}"
            )
            return JSONResponse(
                status_code=status.HTTP_504_GATEWAY_TIMEOUT,
                content={
                    "success": False,
                    "error": f"请求超时（超过{self.timeout_seconds}秒）",
                    "status_code": 504,
                    "request_id": request_id
                }
            )
        except Exception as e:
            # 其他异常继续向上抛出
            raise
