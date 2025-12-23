"""
依赖注入函数
提供FastAPI路由的依赖注入
"""

from fastapi import Request

from app.core.cache.base import CacheBackend
from app.infrastructure.provider_protocols import (
    MarketDataProviderProtocol,
    AltDataProviderProtocol,
)
from app.domains.stocks.viewmodels.stock_viewmodel import StockViewModel
from app.domains.stocks.services.stock_service import StockService


async def get_stock_vm(request: Request) -> StockViewModel:
    """获取 StockViewModel 实例（股票行情视图模型）- 高性能优化：使用预创建的单例实例"""
    # 优先使用预创建的单例实例（如果存在）
    if hasattr(request.app.state, "stock_viewmodel"):
        return request.app.state.stock_viewmodel
    
    # 降级方案：如果单例不存在，则创建新实例（向后兼容）
    cache: CacheBackend = request.app.state.cache
    akshare_provider: AltDataProviderProtocol = request.app.state.akshare_provider
    
    # 优先使用预创建的 service（如果存在）
    if hasattr(request.app.state, "service"):
        service: StockService = request.app.state.service
    else:
        # 如果 service 也不存在，需要创建 repository 和 service
        from app.domains.stocks.repositories.impl.tdx_stock_repository import TdxStockRepository
        provider: MarketDataProviderProtocol = request.app.state.provider
        repository = TdxStockRepository(provider)
        service = StockService(repository)
    
    return StockViewModel(cache=cache, service=service, akshare_provider=akshare_provider)


# 为了兼容旧代码，提供 get_market_vm 别名
# 一些路由（如 /api/market/sse/realtime-bars）依赖 get_market_vm，
# 如果只定义了 get_stock_vm 会导致依赖解析失败，从而返回 500。
async def get_market_vm(request: Request) -> StockViewModel:
    """兼容旧命名的依赖函数，内部复用 get_stock_vm 逻辑"""
    return await get_stock_vm(request)


async def get_cache(request: Request) -> CacheBackend:
    """获取缓存实例"""
    return request.app.state.cache


async def get_provider(request: Request) -> MarketDataProviderProtocol:
    """获取数据提供者实例"""
    return request.app.state.provider


async def get_akshare_provider(request: Request) -> AltDataProviderProtocol:
    """获取AkShare提供者实例"""
    return request.app.state.akshare_provider