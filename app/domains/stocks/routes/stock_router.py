from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Optional, Dict, Any, List, Tuple
from datetime import datetime, timedelta
from fastapi import APIRouter, Depends, HTTPException, Query, status, Request
from fastapi.responses import JSONResponse, StreamingResponse
import redis.asyncio as aioredis

logger = logging.getLogger(__name__)

from app.domains.stocks.viewmodels.stock_viewmodel import StockViewModel
from app.domains.stocks.services.stock_service import StockService
from app.domains.stocks.repositories.impl.tdx_stock_repository import TdxStockRepository
from app.domain.models import MarketLiteral, BarsResponse, Quote
from app.middleware.sse_connection_manager import sse_connection_manager
from app.core.performance_monitor import performance_monitor

# 修复路由前缀问题
router = APIRouter(tags=["stock"])


def get_vm(request: Request) -> StockViewModel:
    """获取StockViewModel实例 - 高性能优化：使用预创建的单例实例"""
    # 优先使用预创建的单例实例（如果存在）
    if hasattr(request.app.state, "stock_viewmodel"):
        return request.app.state.stock_viewmodel
    
    # 降级方案：如果单例不存在，则创建新实例（向后兼容）
    repository = TdxStockRepository(request.app.state.provider)
    service = StockService(repository)
    return StockViewModel(
        cache=request.app.state.cache,
        service=service
    )


@router.get(
    "/sse/quotes",
    tags=["stock"],
    summary="SSE批量实时报价",
    description="通过SSE实时推送多个证券的批量报价，建立连接后先推送一次当前报价，之后每3秒推送最新报价。",
)
async def sse_quotes(
    request: Request,
    symbols: str = Query(..., description="逗号分隔的证券列表，如 SH600519,SZ000001 或 600519,000001（自动识别市场）"),
):
    """
    SSE批量实时报价接口
    - 自动识别股票/ETF/可转债常见代码前缀推断市场
    - 连接建立后立即推送一次当前报价，之后每3秒推送最新报价
    """
    provider = request.app.state.provider

    pairs: List[Tuple[str, str]] = []
    for token in [x.strip() for x in symbols.split(",") if x.strip()]:
        upper = token.upper()
        mkt: str = ""
        sym: str = ""
        if len(upper) >= 8 and upper[:2] in ("SH", "SZ"):
            mkt = upper[:2]
            sym = upper[2:]
        elif len(upper) == 6 and upper.isdigit():
            prefix = upper[:3]
            if prefix in ("510", "511", "512", "513", "515", "516", "517", "518", "588"):
                mkt = "SH"
                sym = upper
            elif prefix == "159":
                mkt = "SZ"
                sym = upper
            elif prefix in ("110", "113", "118"):
                mkt = "SH"
                sym = upper
            elif prefix in ("123", "127", "128"):
                mkt = "SZ"
                sym = upper
            elif upper[0] == "6":
                mkt = "SH"
                sym = upper
            elif upper[0] in ("0", "2", "3"):
                mkt = "SZ"
                sym = upper
        if mkt and sym:
            pairs.append((mkt, sym))

    if not pairs:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="symbols 参数格式不正确或无法识别市场",
        )

    # 创建 market+symbol 到 market 的映射，用于后续添加 market 字段
    symbol_to_market = {f"{mkt}{sym}": mkt for mkt, sym in pairs}
    symbol_to_market.update({sym: mkt for mkt, sym in pairs})  # 也支持只有 symbol 的情况

    # SSE连接管理
    client_ip = request.client.host if request.client else "unknown"
    connection_id = f"{client_ip}_quotes_{hash(symbols)}"
    
    # 注册SSE连接
    if not await sse_connection_manager.register_connection(connection_id, client_ip):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="SSE连接数已达上限，请稍后再试"
        )
    
    # 注册订阅到数据发布服务
    data_publisher_service = getattr(request.app.state, "data_publisher_service", None)
    if data_publisher_service:
        for mkt, sym in pairs:
            channel = f"quotes:{mkt}{sym}"
            await data_publisher_service.register_subscription(
                channel=channel,
                market=mkt,
                symbol=sym,
                category=None,  # 报价没有category
            )

    async def event_generator():
        redis = None
        pubsub = None
        start_time = time.time()
        settings = getattr(request.app.state, "settings", None)
        redis_url = getattr(settings, "REDIS_URL", "redis://localhost:6379/0")
        
        try:
            logger.info(f"[SSE] 开始批量报价推送，pairs: {pairs}, connection_id={connection_id}")
            
            # 立即发送一次当前报价
            try:
                quotes = await provider.get_quotes_batch(pairs)
                # 为每个 quote 添加 market 字段
                enriched_quotes = []
                for quote in quotes:
                    if isinstance(quote, dict):
                        quote_copy = quote.copy()
                        if "market" not in quote_copy:
                            symbol = quote_copy.get("symbol") or quote_copy.get("code", "")
                            if symbol in symbol_to_market:
                                quote_copy["market"] = symbol_to_market[symbol]
                            elif len(symbol) >= 8 and symbol[:2] in ("SH", "SZ"):
                                quote_copy["market"] = symbol[:2]
                                quote_copy["symbol"] = symbol[2:] if len(symbol) > 2 else symbol
                        enriched_quotes.append(quote_copy)
                    else:
                        enriched_quotes.append(quote)
                
                content = {"count": len(enriched_quotes), "items": enriched_quotes}
                data = json.dumps(content, ensure_ascii=False)
                yield f"data: {data}\n\n"
            except Exception as exc:
                logger.error(f"[SSE] 获取初始报价失败: {exc}", exc_info=True)
                err = json.dumps({"error": str(exc)}, ensure_ascii=False)
                yield f"data: {err}\n\n"
                return

            # 准备 Redis 订阅（每个标的对应一个 channel，例如 quotes:SH600519）
            channels = [f"quotes:{mkt}{sym}" for mkt, sym in pairs]
            try:
                redis = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
                pubsub = redis.pubsub()
                if channels:
                    await pubsub.subscribe(*channels)
            except Exception as e:
                logger.error(f"[SSE] Redis subscribe failed, fallback to HTTP polling: {e}")
                redis = None
                pubsub = None

            last_push = datetime.utcnow()
            fallback_interval = timedelta(seconds=0.5)  # 实时性优化：减少fallback间隔到0.5秒

            # 定时推送最新报价（优先使用 Redis Pub/Sub，若无消息则短周期 HTTP 轮询作为兜底）
            while True:
                if await request.is_disconnected():
                    break

                message_pushed = False

                # Redis 通道消息（实时性优化：减少超时时间）
                if pubsub:
                    try:
                        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.1)  # 从0.5秒降到0.1秒
                        if message and "data" in message:
                            raw = message["data"]
                            try:
                                payload = json.loads(raw) if isinstance(raw, str) else raw
                            except Exception:
                                payload = {"items": raw}

                            # 兼容批量和单条
                            if isinstance(payload, dict) and "items" in payload:
                                content = payload
                            else:
                                content = {"count": 1, "items": [payload]}

                            data = json.dumps(content, ensure_ascii=False)
                            yield f"data: {data}\n\n"
                            last_push = datetime.utcnow()
                            message_pushed = True
                    except Exception as e:
                        logger.error(f"[SSE] Redis pubsub error, fallback to HTTP: {e}")
                        pubsub = None

                # HTTP 兜底：若近期无推送，则主动抓取一次
                if not message_pushed and datetime.utcnow() - last_push > fallback_interval:
                    try:
                        quotes = await provider.get_quotes_batch(pairs)
                        if await request.is_disconnected():
                            break
                        # 为每个 quote 添加 market 字段
                        enriched_quotes = []
                        for quote in quotes:
                            if isinstance(quote, dict):
                                quote_copy = quote.copy()
                                if "market" not in quote_copy:
                                    symbol = quote_copy.get("symbol") or quote_copy.get("code", "")
                                    if symbol in symbol_to_market:
                                        quote_copy["market"] = symbol_to_market[symbol]
                                    elif len(symbol) >= 8 and symbol[:2] in ("SH", "SZ"):
                                        quote_copy["market"] = symbol[:2]
                                        quote_copy["symbol"] = symbol[2:] if len(symbol) > 2 else symbol
                                enriched_quotes.append(quote_copy)
                            else:
                                enriched_quotes.append(quote)
                        content = {"count": len(enriched_quotes), "items": enriched_quotes}
                        data = json.dumps(content, ensure_ascii=False)
                        yield f"data: {data}\n\n"
                        last_push = datetime.utcnow()
                    except Exception as exc:
                        logger.error(f"[SSE] 获取报价数据失败 (fallback): {exc}", exc_info=True)
                        await asyncio.sleep(0.2)

                # 实时性优化：减少轮询间隔，确保及时接收数据
                await asyncio.sleep(0.01)  # 从0.05秒降到0.01秒
        except Exception as exc:
            logger.error(f"[SSE] 事件生成器异常: {exc}", exc_info=True)
            err = json.dumps({"error": str(exc)}, ensure_ascii=False)
            yield f"data: {err}\n\n"
            performance_monitor.record("sse_quotes", time.time() - start_time, success=False)
        finally:
            # 注销订阅
            if data_publisher_service:
                for mkt, sym in pairs:
                    channel = f"quotes:{mkt}{sym}"
                    await data_publisher_service.unregister_subscription(channel)
            
            # 注销SSE连接
            await sse_connection_manager.unregister_connection(connection_id)
            
            # 记录性能指标
            response_time = time.time() - start_time
            performance_monitor.record("sse_quotes", response_time, success=True)
            
            try:
                if pubsub:
                    await pubsub.close()
                if redis:
                    await redis.close()
            except Exception:
                pass

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate, max-age=0",
            "Pragma": "no-cache",
            "Expires": "0",
            "X-Accel-Buffering": "no",
        },
    )


@router.get(
    "/dragon-tiger-list",
    summary="获取龙虎榜信息",
    description="根据 `symbol` 和 `market` 获取股票的龙虎榜信息。",
)
async def get_dragon_tiger_list(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的龙虎榜条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        dragon_tiger = await vm.get_dragon_tiger_list(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(dragon_tiger),
            "items": dragon_tiger,
            "message": "数据获取成功" if dragon_tiger else "暂无龙虎榜信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取龙虎榜信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/research-reports",
    summary="获取研究报告",
    description="根据 `symbol` 和 `market` 获取股票的研究报告信息。",
)
async def get_research_reports(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的研究报告条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        reports = await vm.get_research_reports(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(reports),
            "items": reports,
            "message": "数据获取成功" if reports else "暂无研究报告信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取研究报告信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/related-stocks",
    summary="获取关联股票信息",
    description="根据 `symbol` 和 `market` 获取与该股票相关的其他股票信息。",
)
async def get_related_stocks(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的关联股票条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        related = await vm.get_related_stocks(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(related),
            "items": related,
            "message": "数据获取成功" if related else "暂无关联股票信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取关联股票信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/executive-governance",
    summary="获取高管治理信息",
    description="根据 `symbol` 和 `market` 获取公司高管人员及治理结构信息。",
)
async def get_executive_governance(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的治理信息条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        governance = await vm.get_executive_governance(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(governance),
            "items": governance,
            "message": "数据获取成功" if governance else "暂无高管治理信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取高管治理信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/industry-comments",
    summary="获取行业点评信息",
    description="根据 `symbol` 和 `market` 获取行业点评 / 行业评论相关信息。",
)
async def get_industry_comments(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的行业点评条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        items = await vm.get_industry_comments(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(items),
            "items": items,
            "message": "数据获取成功" if items else "暂无行业点评信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取行业点评信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/industry-analysis",
    summary="获取行业分析信息",
    description="根据 `symbol` 和 `market` 获取行业分析相关信息。",
)
async def get_industry_analysis(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的行业分析条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        items = await vm.get_industry_analysis(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(items),
            "items": items,
            "message": "数据获取成功" if items else "暂无行业分析信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取行业分析信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/business-analysis",
    summary="获取业务分析信息",
    description="根据 `symbol` 和 `market` 获取业务分析相关信息。",
)
async def get_business_analysis(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的业务分析条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        items = await vm.get_business_analysis(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(items),
            "items": items,
            "message": "数据获取成功" if items else "暂无业务分析信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取业务分析信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/dividends-splits",
    summary="获取分红送配信息",
    description="根据 `symbol` 和 `market` 获取股票的分红送配历史信息。",
)
async def get_dividends_splits(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的分红送配条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        dividends = await vm.get_dividends_splits(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(dividends),
            "items": dividends,
            "message": "数据获取成功" if dividends else "暂无分红送配信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取分红送配信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/capital-structure",
    summary="获取股本结构信息",
    description="根据 `symbol` 和 `market` 获取股本结构相关信息，如股本结构、股权结构等。",
)
async def get_capital_structure(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(5, description="返回的股本结构条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        items = await vm.get_capital_structure(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(items),
            "items": items,
            "message": "数据获取成功" if items else "暂无股本结构信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取股本结构信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/capital-operations",
    summary="获取资本运作信息",
    description="根据 `symbol` 和 `market` 获取资本运作相关信息，如增发、配股、回购等。",
)
async def get_capital_operations(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的资本运作条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        items = await vm.get_capital_operations(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(items),
            "items": items,
            "message": "数据获取成功" if items else "暂无资本运作信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取资本运作信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/main-funds-tracking",
    summary="获取主力资金追踪",
    description="根据 `symbol` 和 `market` 获取主力资金流向信息。",
)
async def get_main_funds_tracking(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的资金流向条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        funds = await vm.get_main_funds_tracking(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(funds),
            "items": funds,
            "message": "数据获取成功" if funds else "暂无主力资金追踪信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取主力资金追踪信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/company-profile",
    summary="获取公司概况信息",
    description="根据 `symbol` 和 `market` 获取公司的基本情况介绍。",
)
async def get_company_profile(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        profile = await vm.get_company_profile(symbol=symbol, market=market)
        content = {
            "symbol": symbol,
            "market": market,
            "data": profile,
            "message": "数据获取成功" if profile else "暂无公司概况信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "data": {},
            "message": f"获取公司概况信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/company-events",
    summary="获取公司重大事件",
    description="根据 `symbol` 和 `market` 获取公司重大事件信息。",
)
async def get_company_events(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的事件条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        events = await vm.get_company_events(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(events),
            "items": events,
            "message": "数据获取成功" if events else "暂无公司重大事件信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取公司重大事件信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/shareholders",
    summary="获取股东研究 / 股东信息",
    description="根据 `symbol` 和 `market` 获取股东研究相关信息，如前十大股东、股本结构等。",
)
async def get_shareholders(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的股东研究条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        items = await vm.get_shareholders(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(items),
            "items": items,
            "message": "数据获取成功" if items else "暂无股东研究信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取股东研究信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/financials",
    summary="获取财务数据",
    description="根据 `symbol` 和 `market` 获取股票的财务指标数据。",
)
async def get_financials(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        data = await vm.get_financials(symbol=symbol, market=market)
        content = {
            "symbol": symbol,
            "market": market,
            "data": data,
            "message": "数据获取成功" if data else "暂无财务数据"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "data": {},
            "message": f"获取财务数据失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/latest-tips",
    summary="获取股票最新提示信息",
    description="根据 `symbol` 和 `market` 获取股票最新的提示信息。",
)
async def get_latest_tips(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: int = Query(1, description="返回的提示信息条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        tips = await vm.get_latest_tips(symbol=symbol, market=market, limit=limit)
        content = {
            "symbol": symbol,
            "market": market,
            "count": len(tips),
            "items": tips,
            "message": "数据获取成功" if tips else "暂无最新提示信息"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "symbol": symbol,
            "market": market,
            "count": 0,
            "items": [],
            "message": f"获取最新提示信息失败: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/quote",
    summary="获取股票实时报价",
    description="根据 `symbol` 和 `market` 获取股票最新实时报价。",
)
async def get_quote(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        stock = await vm.get_quote(symbol=symbol, market=market)
        if not stock:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"无法获取 {symbol} 的报价数据"
            )
        
        content = {
            "symbol": stock.symbol,
            "market": market,
            "name": stock.name,
            "last_price": stock.last_price,
            "open": stock.open_price,
            "high": stock.high_price,
            "low": stock.low_price,
            "pre_close": stock.pre_close_price,
            "volume": stock.volume,
            "amount": stock.amount,
            "timestamp": stock.timestamp.isoformat() if stock.timestamp else None,
        }
        
        return JSONResponse(content=content)
    except Exception as exc:
        # 如果是数据未找到的情况，返回404；否则返回503
        if "无法获取" in str(exc):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        else:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=f"获取股票报价失败: {exc}")


@router.get(
    "/bars",
    summary="获取股票K线数据",
    description="根据 `symbol`、`market` 和 `category` 获取股票历史K线数据。",
    response_model=BarsResponse,
)
async def get_bars(
    symbol: str = Query(description="股票代码，如 `000001`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    category: str = Query("day", description="K线周期：`1m` `5m` `15m` `30m` `60m` `day` `week` `month`"),
    limit: int = Query(240, description="数据条数"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        bars = await vm.get_bars(symbol=symbol, market=market, category=category, limit=limit)
        if not bars:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"无法获取 {symbol} 的K线数据"
            )
        
        bar_items = []
        for bar in bars:
            bar_items.append({
                "symbol": bar.symbol,
                "market": market,
                "category": category,
                "time": bar.time,
                "open": bar.open_price,
                "high": bar.high_price,
                "low": bar.low_price,
                "close": bar.close_price,
                "volume": bar.volume,
                "amount": bar.amount
            })
        
        response = BarsResponse(
            symbol=symbol,
            market=market,
            category=category,
            count=len(bars),
            bars=bar_items
        )
        
        return JSONResponse(content=response.model_dump(mode="json"))
    except Exception as exc:
        # 如果是数据未找到的情况，返回404；否则返回503
        if "无法获取" in str(exc):
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
        else:
            raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=f"获取股票K线数据失败: {exc}")


@router.get(
    "/list",
    summary="股票列表",
    description="按市场返回股票列表。",
)
async def list_stocks(
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: Optional[int] = Query(None, description="限制数量"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        data = await vm.list_stocks(market=market, limit=limit)
        content = {
            "market": market, 
            "total": len(data), 
            "count": len(data), 
            "items": data,
            "message": "数据获取成功" if data else "无法从数据源获取股票列表，请检查网络连接或稍后重试"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "market": market,
            "total": 0,
            "count": 0,
            "items": [],
            "message": f"数据源暂时不可用: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/list-paged",
    summary="分页获取股票列表",
    description="按市场分页返回股票列表。",
)
async def list_stocks_paged(
    market: MarketLiteral = Query(description="市场：`SH` / `SZ` / `ALL`"),
    page: int = Query(1, ge=1, description="页码，从1开始"),
    size: int = Query(20, ge=1, le=100, description="每页数量"),
    vm: StockViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        result = await vm.list_stocks_paged(market=market, page=page, size=size)
        # 确保 data 字段中的 StockInfo 对象被正确转换为字典格式
        raw_data = result.get("data", [])
        serialized_data = []
        for item in raw_data:
            if hasattr(item, '__dict__'):
                # 如果是 dataclass 或普通对象，转换为字典
                serialized_data.append(item.__dict__)
            elif isinstance(item, dict):
                # 如果已经是字典格式，直接添加
                serialized_data.append(item)
            else:
                # 其他情况，转换为字符串
                serialized_data.append(str(item))
        
        content = {
            "market": market,
            "data": serialized_data,
            "total": result.get("total", 0),
            "page": result.get("page", page),
            "size": result.get("size", size),
            "pages": result.get("pages", 0),
            "message": "数据获取成功"
        }
        return JSONResponse(content=content)
    except Exception as exc:
        content = {
            "market": market,
            "data": [],
            "total": 0,
            "page": page,
            "size": size,
            "pages": 0,
            "message": f"数据源暂时不可用: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


# 管理端：手动刷新股票列表缓存，便于排查行情源可用性
@router.post(
    "/admin/refresh-cache",
    summary="刷新股票列表缓存（管理用途）",
    description="手动触发后台缓存刷新，返回刷新结果和缓存数据量。仅用于排查。",
)
async def refresh_stock_cache(
    market: str = Query("ALL", description="市场：SH / SZ / ALL"),
    limit: Optional[int] = Query(None, description="限制数量，默认全量"),
    vm: StockViewModel = Depends(get_vm),
):
    markets = ["SH", "SZ"] if market.upper() == "ALL" else [market.upper()]
    refreshed = []
    errors = []

    for m in markets:
        try:
            await vm.refresh_stock_cache(market=m, limit=limit)
            refreshed.append(m)
        except Exception as exc:
            errors.append(f"{m}:{exc}")

    # 读取缓存统计
    counts = {}
    for m in markets:
        try:
            cache_key = f"stock:list:{m}:{limit or 'all'}"
            cached = await vm.cache.get(cache_key)
            counts[m] = len(cached) if cached else 0
        except Exception as exc:
            counts[m] = f"cache_error:{exc}"

    content = {
        "markets": markets,
        "refreshed": refreshed,
        "errors": errors,
        "cache_counts": counts,
        "message": "刷新完成" if not errors else "刷新部分失败",
    }
    status_code = 200 if not errors else status.HTTP_503_SERVICE_UNAVAILABLE
    return JSONResponse(content=content, status_code=status_code)


@router.get("/sse/quote", include_in_schema=False)
async def redirect_sse_quote(
    request: Request,
    symbol: str = Query(..., description="证券代码，如 `000001`"),
    market: MarketLiteral = Query(..., description="市场：`SH` 上交所，`SZ` 深交所"),
):
    """
    兼容旧路径：
    - 以 /api/stock/sse/quote 作为新的规范主路由
    - 旧的 /api/market/sse/quote 应当在网关或旧服务中重定向到这里

    这里不再把 stock 重定向到 market，避免前端看到 /api/market/...。
    为了保持语义清晰，当前路由暂时仍然返回 307 到自身规范路径，
    后续可以直接在此处实现真正的 SSE 逻辑。
    """
    from fastapi.responses import RedirectResponse
    redirect_url = f"/api/stock/sse/quote?symbol={symbol}&market={market}"
    return RedirectResponse(url=redirect_url, status_code=307)


@router.get(
    "/sse/realtime-bars",
    summary="SSE 实时K线推送",
    description=(
        "通过 SSE 持续推送某支股票的实时 K 线数据；"
        "建立连接后先返回一批当前 K 线，然后在价格或成交量等关键字段变化时推送更新，"
        "期间会定期发送心跳，避免连接超时。"
    ),
)
async def sse_realtime_bars(
    request: Request,
    symbol: str = Query(..., description="证券代码，如 `000001`"),
    market: MarketLiteral = Query(..., description="市场：`SH` 上交所，`SZ` 深交所"),
    category: str = Query(
        "1m",
        description="K线周期：分钟级别 `1m` `5m` `15m` `30m` `60m`，日线级别 `day` `week` `month` `quarter` `year`",
    ),
    limit: int = Query(100, ge=1, le=200, description="返回的K线条数，建议 1-200"),
    vm: StockViewModel = Depends(get_vm),
):
    """
    `/api/stock/sse/realtime-bars` 真正实现：

    - 前端使用 `EventSource` 连接本接口即可持续接收实时 K 线。
    - 首次建立连接立即推送一批当前 K 线；
    - 后续每秒检查一次是否有新 K 线或最后一根 K 线有变化，有变化才推送，减少无效流量；
    - 即便数据无变化，也会每 30 秒推送一次心跳包，避免连接被中间件关闭。
    """

    # 复用旧实现中的缓存结构，用于比较是否有变化
    # key: f"{market}:{symbol}:{category}" -> {"bars": [...], ...}
    from app.views.quote_ws_router import has_data_changed, getattr_safe  # type: ignore

    async def event_generator():
        from datetime import datetime

        last_check = datetime.now()

        async def fetch_bars() -> Dict[str, Any]:
            """
            从领域层获取最新 K 线，并转换为统一的响应结构：
            {
              "symbol": str,
              "market": str,
              "category": str,
              "count": int,
              "bars": [{...}, ...]
            }
            """
            try:
                bars = await vm.get_bars(symbol=symbol, market=market, category=category, limit=limit)
            except Exception as exc:  # pragma: no cover - 防御性日志
                logger.error(f"[SSE] 获取K线数据失败: {exc}", exc_info=True)
                return {
                    "symbol": symbol,
                    "market": market,
                    "category": category,
                    "count": 0,
                    "bars": [],
                    "error": str(exc),
                }

            bar_items: List[Dict[str, Any]] = []
            if bars:
                for bar in bars:
                    try:
                        bar_item = {
                            "symbol": getattr_safe(bar, "symbol", symbol),
                            "market": market,
                            "category": category,
                            "time": getattr_safe(bar, "time", datetime.now()).isoformat()
                            if isinstance(getattr_safe(bar, "time", None), datetime)
                            else str(getattr_safe(bar, "time", datetime.now())),
                            "open": float(getattr_safe(bar, "open_price", 0)),
                            "high": float(getattr_safe(bar, "high_price", 0)),
                            "low": float(getattr_safe(bar, "low_price", 0)),
                            "close": float(getattr_safe(bar, "close_price", 0)),
                            "volume": int(getattr_safe(bar, "volume", 0)),
                            "amount": float(getattr_safe(bar, "amount", 0)),
                        }
                        bar_items.append(bar_item)
                    except Exception as bar_err:  # pragma: no cover - 防御性日志
                        logger.warning(f"[SSE] 处理K线数据项失败: {bar_err}, bar={bar}")
                        continue

            return {
                "symbol": symbol,
                "market": market,
                "category": category,
                "count": len(bar_items),
                "bars": bar_items,
            }

        try:
            # 首次推送当前 K 线
            initial_content = await fetch_bars()
            yield f"data: {json.dumps(initial_content, ensure_ascii=False)}\n\n"

            # 持续推送增量更新与心跳
            while True:
                if await request.is_disconnected():
                    break

                await asyncio.sleep(1)

                content = await fetch_bars()

                # 有数据变化才推送
                if has_data_changed(symbol, market, category, content):
                    if await request.is_disconnected():
                        break
                    yield f"data: {json.dumps(content, ensure_ascii=False)}\n\n"
                    last_check = datetime.now()
                    logger.info(
                        "[SSE] 推送新的K线数据: symbol=%s, market=%s, category=%s, count=%s",
                        symbol,
                        market,
                        category,
                        content.get("count"),
                    )
                else:
                    # 无变化时每 30 秒推送一次心跳，保持连接
                    if (datetime.now() - last_check).seconds > 30:
                        if await request.is_disconnected():
                            break
                        yield f"data: {json.dumps(content, ensure_ascii=False)}\n\n"
                        last_check = datetime.now()
                        logger.info(
                            "[SSE] 发送K线心跳: symbol=%s, market=%s, category=%s", symbol, market, category
                        )
        except Exception as exc:  # pragma: no cover - 防御性日志
            logger.error(f"[SSE] 实时K线推送异常: {exc}", exc_info=True)
            error_payload = {"error": str(exc), "symbol": symbol, "market": market, "category": category}
            yield f"data: {json.dumps(error_payload, ensure_ascii=False)}\n\n"

    return StreamingResponse(event_generator(), media_type="text/event-stream")
