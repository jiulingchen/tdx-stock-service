"""
请求日志中间件
"""
import time
import uuid
from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response
import logging

logger = logging.getLogger(__name__)


class RequestLoggingMiddleware(BaseHTTPMiddleware):
    """
    请求日志中间件
    
    功能：
    - 为每个请求生成唯一ID
    - 记录请求处理时间
    - 记录慢请求和错误请求
    """
    
    def __init__(self, app, log_slow_requests: bool = True, slow_threshold: float = 1.0):
        super().__init__(app)
        self.log_slow_requests = log_slow_requests
        self.slow_threshold = slow_threshold
        self.request_count = 0
        self.error_count = 0
    
    async def dispatch(self, request: Request, call_next):
        # 生成请求ID
        request_id = str(uuid.uuid4())[:8]
        request.state.request_id = request_id
        
        # 记录开始时间
        start_time = time.time()
        
        # 添加请求ID到响应头
        try:
            response = await call_next(request)
            if isinstance(response, Response):
                response.headers["X-Request-ID"] = request_id
            
            # 计算处理时间
            process_time = time.time() - start_time
            
            # 记录请求信息
            self.request_count += 1
            status_code = getattr(response, "status_code", 200)
            
            if status_code >= 400:
                self.error_count += 1
            
            # 记录慢请求或错误请求
            if self.log_slow_requests and (process_time > self.slow_threshold or status_code >= 400):
                logger.info(
                    f"[RequestLogging] {request.method} {request.url.path} "
                    f"status={status_code} time={process_time:.3f}s request_id={request_id}"
                )
            
            return response
        except Exception as e:
            process_time = time.time() - start_time
            self.error_count += 1
            logger.error(
                f"[RequestLogging] {request.method} {request.url.path} "
                f"error={str(e)} time={process_time:.3f}s request_id={request_id}",
                exc_info=True
            )
            raise
