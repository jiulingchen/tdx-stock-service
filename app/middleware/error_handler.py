"""
错误处理中间件 - 统一错误处理和响应格式
"""
import logging
from typing import Callable
from fastapi import Request, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.responses import Response

logger = logging.getLogger(__name__)


class ErrorHandlerMiddleware(BaseHTTPMiddleware):
    """
    统一错误处理中间件
    
    功能：
    - 捕获所有未处理的异常
    - 返回统一的错误响应格式
    - 记录错误日志
    """
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        try:
            response = await call_next(request)
            return response
        except StarletteHTTPException as exc:
            # FastAPI HTTPException 已经处理，直接返回
            return JSONResponse(
                status_code=exc.status_code,
                content={
                    "success": False,
                    "error": exc.detail,
                    "status_code": exc.status_code,
                    "request_id": getattr(request.state, "request_id", "unknown")
                }
            )
        except Exception as exc:
            # 捕获所有其他异常
            request_id = getattr(request.state, "request_id", "unknown")
            logger.error(
                f"[ErrorHandler] 未处理的异常: {request.method} {request.url.path} "
                f"error={str(exc)} request_id={request_id}",
                exc_info=True
            )
            
            return JSONResponse(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                content={
                    "success": False,
                    "error": "服务器内部错误",
                    "status_code": 500,
                    "request_id": request_id
                }
            )
