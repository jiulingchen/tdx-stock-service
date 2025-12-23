import asyncio
import json
import logging
import time
from datetime import datetime, timedelta
from typing import Any, Dict

from fastapi import APIRouter, Query, Request, HTTPException, status, Depends
from fastapi.responses import StreamingResponse
import redis.asyncio as aioredis

from app.core.dependencies import get_market_vm
from app.domains.stocks.viewmodels.stock_viewmodel import StockViewModel
from app.middleware.sse_connection_manager import sse_connection_manager
from app.core.performance_monitor import performance_monitor

router = APIRouter()

# 设置日志记录
logger = logging.getLogger(__name__)

# 存储上次推送的数据，用于比较是否有更新（用于SSE）
last_data_cache: dict = {}


def has_data_changed(symbol: str, market: str, category: str, new_data: dict) -> bool:
    """检查数据是否有变化"""
    if not isinstance(new_data, dict):
        new_data = {}
    
    key = f"{market}:{symbol}:{category}"
    last_data = last_data_cache.get(key, {})
    
    # 如果没有上次数据，认为有变化
    if not last_data:
        last_data_cache[key] = new_data
        return True
        
    # 比较bars数据是否有变化
    last_bars = last_data.get("bars", [])
    new_bars = new_data.get("bars", [])
    
    # 如果长度不同，认为有变化
    if len(last_bars) != len(new_bars):
        last_data_cache[key] = new_data
        return True
        
    # 如果长度相同，比较最后一条数据是否有变化
    if last_bars and new_bars:
        last_bar = last_bars[-1]
        new_bar = new_bars[-1]
        # 比较关键字段
        if (last_bar.get("close") != new_bar.get("close") or
            last_bar.get("volume") != new_bar.get("volume") or
            last_bar.get("amount") != new_bar.get("amount")):
            last_data_cache[key] = new_data
            return True
    
    return False


def getattr_safe(obj: Any, attr: str, default: Any = None) -> Any:
    """安全地获取对象属性"""
    try:
        return getattr(obj, attr, default)
    except:
        return default


@router.get("/sse/realtime-bars")
async def sse_realtime_bars(
    request: Request,
    symbol: str = Query(..., description="证券代码，如 `000001`"),
    market: str = Query(..., description="市场：`SH` 上交所，`SZ` 深交所"),
    category: str = Query("1m", description="K线周期：分钟级别 `1m` `5m` `15m` `30m` `60m`， 日线级别 `day` `week` `month` `quarter` `year`"),
    limit: int = Query(100, ge=1, le=200, description="返回的K线条数，建议 1-200"),
    vm: StockViewModel = Depends(get_market_vm)
):
    """
    SSE实时K线数据推送接口
    
    通过Server-Sent Events (SSE)协议持续推送实时K线数据
    客户端通过EventSource API连接此端点即可接收实时更新
    """
    try:
        # 验证市场参数
        if market not in ["SH", "SZ"]:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="无效的市场参数")
    except Exception as e:
        logger.error(f"初始化SSE实时K线接口失败: {e}", exc_info=True)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=f"服务初始化失败: {str(e)}")
    
    # SSE连接管理
    client_ip = request.client.host if request.client else "unknown"
    connection_id = f"{client_ip}_{symbol}_{market}_{category}"
    
    # 注册SSE连接
    if not await sse_connection_manager.register_connection(connection_id, client_ip):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="SSE连接数已达上限，请稍后再试"
        )
    
    # 注册订阅到数据发布服务
    data_publisher_service = getattr(request.app.state, "data_publisher_service", None)
    if data_publisher_service:
        channel = f"bars:{market}{symbol}:{category}"
        await data_publisher_service.register_subscription(
            channel=channel,
            market=market,
            symbol=symbol,
            category=category,
        )
    
    async def event_generator():
        redis = None
        pubsub = None
        start_time = time.time()
        settings = getattr(request.app.state, "settings", None)
        redis_url = getattr(settings, "REDIS_URL", "redis://localhost:6379/0")
        
        try:
            # 立即发送一次当前K线数据
            try:
                bars = await vm.get_realtime_bars(symbol=symbol, market=market, category=category, limit=limit)
                # 将bars转换为字典格式
                bar_items = []
                if bars and isinstance(bars, list):
                    for bar in bars:
                        try:
                            # 安全地访问bar属性，处理可能的None值
                            bar_item = {
                                "symbol": getattr_safe(bar, 'symbol', symbol),
                                "market": getattr_safe(bar, 'market', market),
                                "category": getattr_safe(bar, 'category', category),
                                "time": getattr_safe(bar, 'time', datetime.now()).isoformat() 
                                    if isinstance(getattr_safe(bar, 'time', None), datetime) 
                                    else str(getattr_safe(bar, 'time', datetime.now())),
                                "open": float(getattr_safe(bar, 'open_price', 0)),
                                "high": float(getattr_safe(bar, 'high_price', 0)),
                                "low": float(getattr_safe(bar, 'low_price', 0)),
                                "close": float(getattr_safe(bar, 'close_price', 0)),
                                "volume": int(getattr_safe(bar, 'volume', 0)),
                                "amount": float(getattr_safe(bar, 'amount', 0))
                            }
                            bar_items.append(bar_item)
                        except Exception as bar_error:
                            logger.warning(f"处理K线数据项失败: {bar_error}, bar={bar}")
                            continue
                    
                    if bar_items:
                        content = {
                            "symbol": symbol,
                            "market": market,
                            "category": category,
                            "count": len(bar_items),
                            "bars": bar_items
                        }
                        
                        key = f"{market}:{symbol}:{category}"
                        last_data_cache[key] = content
                        
                        data = json.dumps(content, ensure_ascii=False)
                        yield f"data: {data}\n\n"
                    else:
                        # 如果没有数据，发送空结果
                        content = {
                            "symbol": symbol,
                            "market": market,
                            "category": category,
                            "count": 0,
                            "bars": [],
                            "message": "暂无K线数据"
                        }
                        data = json.dumps(content, ensure_ascii=False)
                        yield f"data: {data}\n\n"
                else:
                    # bars为空或不是列表
                    logger.warning(f"获取的K线数据为空或格式不正确: bars={bars}, type={type(bars)}")
                    content = {
                        "symbol": symbol,
                        "market": market,
                        "category": category,
                        "count": 0,
                        "bars": [],
                        "message": "无法获取K线数据"
                    }
                    data = json.dumps(content, ensure_ascii=False)
                    yield f"data: {data}\n\n"
            except Exception as e:
                logger.error(f"Failed to get initial bars data: {e}", exc_info=True)
                error_data = json.dumps({
                    "error": str(e), 
                    "symbol": symbol, 
                    "market": market, 
                    "category": category
                }, ensure_ascii=False)
                yield f"data: {error_data}\n\n"
                return
            
            # Redis Pub/Sub 订阅当前标的的 K 线通道，格式 bars:{market}{symbol}:{category}
            channel = f"bars:{market}{symbol}:{category}"
            try:
                redis = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
                pubsub = redis.pubsub()
                await pubsub.subscribe(channel)
            except Exception as e:
                logger.error(f"[SSE] Redis subscribe failed for bars, fallback to HTTP polling: {e}")
                redis = None
                pubsub = None

            last_push = datetime.utcnow()
            fallback_interval = timedelta(seconds=0.5)  # 实时性优化：减少fallback间隔到0.5秒

            # 持续监控并推送更新的K线数据（优先使用 Redis Pub/Sub，若无消息则短周期 HTTP 轮询作为兜底）
            while True:
                # 检查客户端是否断开连接
                if await request.is_disconnected():
                    break

                pushed = False

                # 优先从 Redis 通道读取（实时性优化：减少超时时间）
                if pubsub:
                    try:
                        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.1)  # 从0.5秒降到0.1秒
                        if message and "data" in message:
                            raw = message["data"]
                            try:
                                payload = json.loads(raw) if isinstance(raw, str) else raw
                            except Exception:
                                payload = raw

                            # 兼容直接 bars 数组或完整 content 对象
                            if isinstance(payload, dict) and "bars" in payload:
                                content = payload
                            elif isinstance(payload, list):
                                content = {
                                    "symbol": symbol,
                                    "market": market,
                                    "category": category,
                                    "count": len(payload),
                                    "bars": payload,
                                }
                            else:
                                content = {
                                    "symbol": symbol,
                                    "market": market,
                                    "category": category,
                                    "count": 0,
                                    "bars": [],
                                }

                            data = json.dumps(content, ensure_ascii=False)
                            yield f"data: {data}\n\n"
                            last_push = datetime.utcnow()
                            pushed = True
                    except Exception as e:
                        logger.error(f"[SSE] Redis pubsub error for bars, fallback to HTTP: {e}")
                        pubsub = None

                # 如果近期没有推送，则用 HTTP 兜底抓取一次
                if not pushed and datetime.utcnow() - last_push > fallback_interval:
                    try:
                        bars = await vm.get_realtime_bars(symbol=symbol, market=market, category=category, limit=limit)
                        # 将bars转换为字典格式
                        bar_items = []
                        if bars and isinstance(bars, list):
                            for bar in bars:
                                try:
                                    bar_item = {
                                        "symbol": getattr_safe(bar, 'symbol', symbol),
                                        "market": getattr_safe(bar, 'market', market),
                                        "category": getattr_safe(bar, 'category', category),
                                        "time": getattr_safe(bar, 'time', datetime.now()).isoformat() 
                                            if isinstance(getattr_safe(bar, 'time', None), datetime) 
                                            else str(getattr_safe(bar, 'time', datetime.now())),
                                        "open": float(getattr_safe(bar, 'open_price', 0)),
                                        "high": float(getattr_safe(bar, 'high_price', 0)),
                                        "low": float(getattr_safe(bar, 'low_price', 0)),
                                        "close": float(getattr_safe(bar, 'close_price', 0)),
                                        "volume": int(getattr_safe(bar, 'volume', 0)),
                                        "amount": float(getattr_safe(bar, 'amount', 0))
                                    }
                                    bar_items.append(bar_item)
                                except Exception as bar_error:
                                    logger.warning(f"处理K线数据项失败: {bar_error}, bar={bar}")
                                    continue

                        content = {
                            "symbol": symbol,
                            "market": market,
                            "category": category,
                            "count": len(bar_items),
                            "bars": bar_items
                        }

                        if await request.is_disconnected():
                            break
                        data = json.dumps(content, ensure_ascii=False)
                        yield f"data: {data}\n\n"
                        last_push = datetime.utcnow()
                    except Exception as e:
                        logger.error(f"[SSE] Error getting realtime bars (fallback): {e}")
                        await asyncio.sleep(0.2)

                # 实时性优化：减少轮询间隔，确保及时接收数据
                await asyncio.sleep(0.01)  # 从0.05秒降到0.01秒
        except Exception as e:
            logger.error(f"[SSE] 事件生成器异常: {e}", exc_info=True)
            error_data = json.dumps({"error": str(e)}, ensure_ascii=False)
            yield f"data: {error_data}\n\n"
            performance_monitor.record("sse_realtime_bars", time.time() - start_time, success=False)
        finally:
            # 注销订阅
            if data_publisher_service:
                channel = f"bars:{market}{symbol}:{category}"
                await data_publisher_service.unregister_subscription(channel)
            
            # 注销SSE连接
            await sse_connection_manager.unregister_connection(connection_id)
            
            # 记录性能指标
            response_time = time.time() - start_time
            performance_monitor.record("sse_realtime_bars", response_time, success=True)
            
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