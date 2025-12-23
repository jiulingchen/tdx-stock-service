"""
股票服务 - 独立启动模块
"""
import sys
import os
from pathlib import Path

# 添加 common-infra 到 Python 路径（必须在所有导入之前）
common_infra_path = Path(__file__).parent.parent / "tdx-common-infra"
common_infra_str = str(common_infra_path.absolute())

# 确保路径存在
if not common_infra_path.exists():
    raise ImportError(f"找不到共享基础设施模块: {common_infra_str}")

# 先添加 common-infra 到 Python 路径（用于 app.core.config, app.core.logging 等共享模块）
# 必须放在前面，因为这些共享模块在 common-infra 中
if common_infra_str not in sys.path:
    sys.path.insert(0, common_infra_str)

# 再添加当前服务模块的路径到 Python 路径（用于 app.domains 和 app.core.middleware）
# 放在 common-infra 之后，这样 Python 会先从 common-infra 查找 app.core.*，
# 如果找不到（如 middleware），再从当前服务查找
current_service_path = str(Path(__file__).parent.absolute())
if current_service_path not in sys.path:
    sys.path.insert(0, current_service_path)

# 也设置环境变量，确保子进程也能访问（服务模块在前）
combined_path = os.pathsep.join([current_service_path, common_infra_str])
os.environ["PYTHONPATH"] = combined_path + os.pathsep + os.environ.get("PYTHONPATH", "")

import asyncio
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import ORJSONResponse

# 从 common-infra 导入（config, logging, service_locator 在 common-infra 中）
from app.core.config import get_settings
from app.core.logging import configure_logging
from app.core.service_locator import ServiceLocator

# 从当前服务导入（middleware 在当前服务中，不冲突 app.core）
from app.middleware import (
    RateLimitMiddleware,
    TimeoutMiddleware,
    RequestLoggingMiddleware,
    ConcurrencyControlMiddleware,
)

# 导入性能监控和后台任务管理
from app.core.performance_monitor import performance_monitor
from app.core.background_tasks import background_task_manager

# 导入Pub/Sub发布服务
from app.core.pubsub_publisher import PubSubPublisher
from app.core.data_publisher_service import DataPublisherService

# 导入SSE连接管理
from app.middleware.sse_connection_manager import sse_connection_manager

# 导入股票路由
from app.domains.stocks.routes.stock_router import router as stock_router
# 导入实时行情SSE路由
from app.views.quote_ws_router import router as quote_ws_router
# 导入WebSocket二进制协议路由
from app.domains.stocks.routes.websocket_router import router as websocket_router


def create_app() -> FastAPI:
    """创建 FastAPI 应用"""
    settings = get_settings()
    configure_logging(settings.LOG_LEVEL)

    api_description = (
        "# TDX 股票服务 API\n\n"
        "提供股票市场数据服务，包括实时行情、K线数据、分时数据等。\n\n"
    )

    # 创建缓存和提供者（高性能优化：使用连接池配置）
    cache = ServiceLocator.create_cache(
        cache_type=settings.CACHE_BACKEND.lower(),
        redis_url=settings.REDIS_URL,
        key_prefix=settings.REDIS_PREFIX,
        default_ttl_seconds=settings.DEFAULT_CACHE_TTL_SECONDS,
        # Redis 连接池优化配置（增加到100以提高并发性能）
        max_connections=getattr(settings, "REDIS_MAX_CONNECTIONS", 100),
        socket_connect_timeout=getattr(settings, "REDIS_SOCKET_CONNECT_TIMEOUT", 5.0),
        socket_timeout=getattr(settings, "REDIS_SOCKET_TIMEOUT", 5.0),
        retry_on_timeout=getattr(settings, "REDIS_RETRY_ON_TIMEOUT", True),
        health_check_interval=15,
    )

    provider = ServiceLocator.create_market_provider(
        provider_type="pytdx",
        max_workers=settings.PYTDX_MAX_WORKERS,
        timeout_seconds=int(settings.PYTDX_TIMEOUT_SECONDS),
    )
    akshare_provider = ServiceLocator.create_alt_provider(provider_type="akshare")

    app = FastAPI(
        default_response_class=ORJSONResponse,
        title="TDX 股票服务",
        description=api_description,
        version="0.1.0",
        docs_url="/docs",
        redoc_url="/redoc",
    )

    # 预先创建单例服务实例（高性能优化：避免每次请求创建新实例）
    from app.domains.stocks.repositories.impl.tdx_stock_repository import TdxStockRepository
    from app.domains.stocks.services.stock_service import StockService
    from app.domains.stocks.viewmodels.stock_viewmodel import StockViewModel
    
    # 创建单例仓储、服务和视图模型实例
    repository = TdxStockRepository(provider)
    service = StockService(repository)
    stock_viewmodel = StockViewModel(cache=cache, service=service, akshare_provider=akshare_provider)
    
    # 创建Pub/Sub发布器
    pubsub_publisher = PubSubPublisher(
        redis_url=settings.REDIS_URL,
        max_connections=20,  # 发布服务专用连接池
        reconnect_interval=5.0,
    )
    
    # 创建数据发布服务（传入stock_service用于获取K线数据）
    # 实时性优化：减少发布间隔，确保数据及时推送
    data_publisher_service = DataPublisherService(
        publisher=pubsub_publisher,
        provider=provider,
        stock_service=service,  # 用于获取K线数据
        base_interval_seconds=0.3,  # 基础发布间隔0.3秒（实时性优化）
        min_interval_seconds=0.1,   # 最小间隔0.1秒（高并发时保持高频发布）
        max_interval_seconds=2.0,  # 最大间隔2秒（无订阅者时）
    )
    
    # 附加依赖到 app state
    app.state.settings = settings
    app.state.cache = cache
    app.state.provider = provider
    app.state.akshare_provider = akshare_provider
    # 高性能优化：预创建的单例实例
    app.state.repository = repository
    app.state.service = service
    app.state.stock_viewmodel = stock_viewmodel
    app.state.pubsub_publisher = pubsub_publisher
    app.state.data_publisher_service = data_publisher_service
    
    # WebSocket管理器
    from app.core.websocket_manager import websocket_manager
    app.state.websocket_manager = websocket_manager

    # 添加高性能中间件（按顺序执行，从外到内）
    # 1. 请求日志中间件（最外层，最先执行）
    app.add_middleware(
        RequestLoggingMiddleware,
        log_slow_requests=True,
        slow_threshold=1.0,  # 超过1秒的请求记录为慢请求
    )
    
    # 2. 超时中间件
    app.add_middleware(
        TimeoutMiddleware,
        timeout_seconds=float(getattr(settings, "TIMEOUT", 60)),  # 使用配置的超时时间
    )
    
    # 3. 并发控制中间件
    max_concurrent = getattr(settings, "MAX_CONCURRENT_REQUESTS", 0)
    if max_concurrent > 0:
        app.add_middleware(
            ConcurrencyControlMiddleware,
            max_concurrent_requests=max_concurrent,
        )
    
    # 4. 限流中间件
    # 开发环境使用更宽松的限流配置，生产环境使用更严格的配置
    is_dev = settings.APP_ENV.lower() == "development"
    default_requests_per_minute = 300 if is_dev else 100
    default_requests_per_second = 30 if is_dev else 10
    
    app.add_middleware(
        RateLimitMiddleware,
        requests_per_minute=int(getattr(settings, "RATE_LIMIT_REQUESTS_PER_MINUTE", default_requests_per_minute)),
        requests_per_second=int(getattr(settings, "RATE_LIMIT_REQUESTS_PER_SECOND", default_requests_per_second)),
    )
    
    # 5. CORS 中间件（最内层，最后执行）
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[
            "http://127.0.0.1:5173",
            "http://localhost:5173",
            "http://127.0.0.1:3000",
            "http://localhost:3000",
        ],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # 注册路由
    # 注意：WebSocket 路由应该在 HTTP 路由之前注册，确保 WebSocket 握手请求被正确路由
    app.include_router(websocket_router, prefix="/api/stock", tags=["stock-websocket"])
    app.include_router(stock_router, prefix="/api/stock", tags=["stock"])
    app.include_router(quote_ws_router, prefix="/api/market", tags=["market"])

    # 应用启动预热（高性能优化：预加载常用数据）
    @app.on_event("startup")
    async def startup_warmup():
        """应用启动时预热，提高首次请求响应速度"""
        import logging
        import asyncio as _asyncio
        logger = logging.getLogger(__name__)
        
        try:
            logger.info("开始应用预热...")
            
            # 预热缓存连接（如果是 Redis）
            if hasattr(cache, 'redis'):
                try:
                    await cache.get("__warmup__")
                    logger.info("✅ 缓存连接预热成功")
                except Exception as e:
                    logger.warning(f"缓存预热失败: {e}")
            
            # 预热数据提供者连接（使用 getattr 避免协议类型检查报错）
            connect_func = getattr(provider, "_connect", None)
            if callable(connect_func):
                try:
                    connect_func()
                    logger.info("✅ 数据提供者连接预热成功")
                except Exception as e:
                    logger.warning(f"数据提供者预热失败: {e}")
            
            # 可选：预热常用数据（如股票列表）
            # 注意：这会增加启动时间，但会提高首次请求速度
            # 可以根据需要启用
            # try:
            #     await stock_viewmodel.list_stocks(market="SH", limit=10)
            #     await stock_viewmodel.list_stocks(market="SZ", limit=10)
            #     logger.info("✅ 常用数据预热成功")
            # except Exception as e:
            #     logger.warning(f"数据预热失败: {e}")
            
            # 启动阶段：同步刷新一次股票列表缓存，确保启动后即有可用数据
            try:
                logger.info("开始同步刷新股票列表缓存（启动阶段）...")
                await stock_viewmodel.refresh_stock_cache(market="SH", limit=None)
                await stock_viewmodel.refresh_stock_cache(market="SZ", limit=None)
                logger.info("启动阶段股票列表缓存刷新完成")
            except Exception as e:
                logger.warning(f"启动阶段股票列表缓存刷新失败: {e}")
            
            logger.info("应用预热完成")

            # 启动后台任务管理器
            await background_task_manager.start()

            # 注册后台任务：周期性刷新股票列表缓存（使用新的任务管理器）
            async def _sync_stock_lists():
                markets = ["SH", "SZ"]
                for m in markets:
                    try:
                        await stock_viewmodel.refresh_stock_cache(market=m, limit=None)
                    except Exception as e:
                        logger.warning(f"刷新股票列表缓存失败: market={m}, error={e}")

            background_task_manager.register_periodic_task(
                name="sync_stock_lists",
                func=_sync_stock_lists,
                interval_seconds=300,  # 每5分钟
                max_retries=3,
                retry_delay_seconds=10.0,
                initial_delay_seconds=0.0,
            )

            # 启动所有后台任务
            await background_task_manager.start_all_tasks()
            logger.info("已启动股票列表缓存同步后台任务（使用任务管理器）")

            # 启动数据发布服务（Pub/Sub）
            try:
                await data_publisher_service.start()
                logger.info("✅ 数据发布服务已启动（Redis Pub/Sub）")
            except Exception as e:
                logger.warning(f"数据发布服务启动失败: {e}")
        except Exception as e:
            logger.error(f"应用预热过程中出错: {e}", exc_info=True)
            # 不要让预热失败阻止应用启动
    
    @app.on_event("shutdown")
    async def shutdown_cleanup():
        """应用关闭时清理资源"""
        import logging
        logger = logging.getLogger(__name__)
        try:
            logger.info("开始应用关闭清理...")
            
            # 停止数据发布服务
            try:
                await data_publisher_service.stop()
                logger.info("数据发布服务已停止")
            except Exception as e:
                logger.warning(f"停止数据发布服务时出错: {e}")
            
            # 停止后台任务管理器
            await background_task_manager.stop()
            logger.info("应用关闭清理完成")
        except Exception as e:
            logger.error(f"应用关闭清理过程中出错: {e}", exc_info=True)

    # 健康检查（高性能优化版本）
    @app.get("/health", tags=["system"])
    async def health_check():
        """健康检查接口，包含依赖服务状态"""
        import time
        import logging
        logger = logging.getLogger(__name__)
        start_time = time.time()
        
        health_status = {
            "status": "healthy",
            "service": "stock-service",
            "version": "0.1.0",
            "timestamp": time.time(),
            "checks": {}
        }
        
        # 检查缓存服务状态
        try:
            await cache.get("__health_check__")
            health_status["checks"]["cache"] = "ok"
        except Exception as e:
            health_status["checks"]["cache"] = f"error: {str(e)}"
            health_status["status"] = "degraded"
        
        # 检查数据提供者状态（非阻塞，快速检查）
        try:
            # 简单检查 provider 是否存在且可用（使用 getattr 避免协议类型检查报错）
            if provider:
                connected_flag = getattr(provider, "_connected", None)
                if connected_flag is None:
                    health_status["checks"]["provider"] = "ok"
                else:
                    health_status["checks"]["provider"] = "ok" if bool(connected_flag) else "not_connected"
            else:
                health_status["checks"]["provider"] = "ok"
        except Exception as e:
            health_status["checks"]["provider"] = f"error: {str(e)}"
            health_status["status"] = "degraded"
        
        # 检查SSE连接状态
        try:
            sse_stats = sse_connection_manager.get_stats()
            health_status["checks"]["sse_connections"] = sse_stats
        except Exception as e:
            health_status["checks"]["sse_connections"] = f"error: {str(e)}"
        
        # 检查WebSocket连接状态
        try:
            ws_manager = getattr(app.state, "websocket_manager", None)
            if ws_manager:
                ws_stats = ws_manager.get_stats()
                health_status["checks"]["websocket"] = ws_stats
            else:
                health_status["checks"]["websocket"] = "not_initialized"
        except Exception as e:
            health_status["checks"]["websocket"] = f"error: {str(e)}"
        
        # 检查后台任务状态
        try:
            task_status = background_task_manager.get_task_status()
            health_status["checks"]["background_tasks"] = task_status
        except Exception as e:
            health_status["checks"]["background_tasks"] = f"error: {str(e)}"
        
        # 检查数据发布服务状态
        try:
            pub_stats = pubsub_publisher.get_stats()
            async with data_publisher_service._lock:
                subscription_count = len(data_publisher_service.subscribed_symbols)
            health_status["checks"]["pubsub_publisher"] = {
                "stats": pub_stats["stats"],
                "subscriptions": subscription_count,
                "running": data_publisher_service.running,
            }
        except Exception as e:
            health_status["checks"]["pubsub_publisher"] = f"error: {str(e)}"
        
        # 性能指标
        try:
            perf_stats = performance_monitor.get_global_stats()
            health_status["performance"] = perf_stats
        except Exception as e:
            logger.warning(f"[HealthCheck] 获取性能指标失败: {e}")
        
        health_status["response_time_ms"] = round((time.time() - start_time) * 1000, 2)
        
        # 如果核心服务异常，返回 503
        status_code = 200 if health_status["status"] == "healthy" else 503
        
        return health_status
    
    # 性能指标端点
    @app.get("/metrics", tags=["system"])
    async def get_metrics():
        """获取性能指标"""
        return performance_monitor.get_all_stats()
    
    # SSE连接统计端点
    @app.get("/sse/stats", tags=["system"])
    async def get_sse_stats():
        """获取SSE连接统计"""
        return sse_connection_manager.get_stats()
    
    @app.get("/websocket/stats", tags=["system"])
    async def websocket_stats():
        """WebSocket连接统计"""
        from app.core.websocket_manager import websocket_manager
        return {
            "websocket": websocket_manager.get_stats(),
        }
    
    # Pub/Sub发布统计端点
    @app.get("/pubsub/stats", tags=["system"])
    async def get_pubsub_stats():
        """获取Pub/Sub发布统计"""
        return {
            "publisher": pubsub_publisher.get_stats(),
            "service": {
                "running": data_publisher_service.running,
                "subscriptions": len(data_publisher_service.subscribed_symbols),
            },
        }

    @app.get("/", tags=["system"])
    async def root():
        return {
            "message": "TDX 股票服务 API",
            "version": "0.1.0",
            "docs": "/docs"
        }

    return app


# 创建应用实例
app = create_app()


if __name__ == "__main__":
    import uvicorn
    settings = get_settings()
    
    # 高性能优化：优化 uvicorn 启动配置
    uvicorn_config = {
        "app": "main:app",
        "host": settings.UVICORN_HOST,
        "port": settings.UVICORN_PORT,
        "reload": settings.APP_ENV == "development",
        "log_level": settings.LOG_LEVEL.lower(),
        # 高性能配置
        "loop": "auto",  # 自动选择最佳事件循环（uvloop > asyncio）
        "http": "auto",  # 自动选择最佳 HTTP 实现（httptools > h11）
        "access_log": settings.APP_ENV != "production",  # 生产环境关闭访问日志以提高性能
        "use_colors": settings.APP_ENV == "development",
    }
    
    # 生产环境性能优化配置
    if settings.APP_ENV == "production":
        workers = getattr(settings, "WORKER_PROCESSES", 1)
        if workers > 1:
            # 多进程模式（需要确保应用是无状态的）
            uvicorn_config["workers"] = workers
            uvicorn_config["reload"] = False
        
        # 限制并发连接数（避免资源耗尽）
        max_connections = getattr(settings, "MAX_CONNECTIONS", 1000)
        if max_connections > 0:
            # uvicorn 没有直接的 max_connections 参数，这通常由系统层面控制
            pass
    
    uvicorn.run(**uvicorn_config)

