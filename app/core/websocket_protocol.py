"""
WebSocket 私有二进制协议

协议格式：
+--------+--------+--------+--------+--------+--------+
| Header | Length | Type   | Flags  | Data   | CRC32  |
+--------+--------+--------+--------+--------+--------+
| 1 byte | 4 bytes| 1 byte | 1 byte | N bytes| 4 bytes|
+--------+--------+--------+--------+--------+--------+

Header: 协议版本和保留位 (0x01 = version 1)
Length: 数据长度（不包括Header和Length本身）
Type: 消息类型
  - 0x01: QUOTE (报价)
  - 0x02: BARS (K线)
  - 0x03: HEARTBEAT (心跳)
  - 0x04: SUBSCRIBE (订阅)
  - 0x05: UNSUBSCRIBE (取消订阅)
  - 0x06: ERROR (错误)
Flags: 标志位
  - bit 0: 是否压缩 (1=压缩, 0=未压缩)
  - bit 1: 是否增量更新 (1=增量, 0=全量)
  - bit 2-7: 保留
Data: 实际数据（可能压缩）
CRC32: 数据校验和（可选，用于验证数据完整性）

压缩算法优先级：zstd > gzip > 未压缩
"""
import struct
import json
import logging
from typing import Dict, Any, Optional, Tuple, List
from enum import IntEnum

logger = logging.getLogger(__name__)

# 尝试导入压缩库
HAS_ZSTD = False
zstd = None
try:
    import zstandard as zstd_module  # type: ignore
    zstd = zstd_module
    HAS_ZSTD = True
except ImportError:
    try:
        import zstd as zstd_module  # type: ignore
        zstd = zstd_module
        HAS_ZSTD = True
    except ImportError:
        HAS_ZSTD = False
        zstd = None

gzip = None
try:
    import gzip as gzip_module
    gzip = gzip_module
    HAS_GZIP = True
except ImportError:
    HAS_GZIP = False
    gzip = None


class MessageType(IntEnum):
    """消息类型"""
    QUOTE = 0x01
    BARS = 0x02
    HEARTBEAT = 0x03
    SUBSCRIBE = 0x04
    UNSUBSCRIBE = 0x05
    ERROR = 0x06


class MessageFlags:
    """消息标志位"""
    COMPRESSED = 0x01  # 是否压缩
    INCREMENTAL = 0x02  # 是否增量更新
    # 其他位保留


class WebSocketProtocol:
    """WebSocket 私有二进制协议编解码器"""
    
    PROTOCOL_VERSION = 0x01
    HEADER_SIZE = 1
    LENGTH_SIZE = 4
    TYPE_SIZE = 1
    FLAGS_SIZE = 1
    CRC_SIZE = 4
    MIN_PACKET_SIZE = HEADER_SIZE + LENGTH_SIZE + TYPE_SIZE + FLAGS_SIZE + CRC_SIZE
    
    def __init__(self, enable_compression: bool = True, enable_incremental: bool = True):
        """
        初始化协议编解码器
        
        Args:
            enable_compression: 是否启用压缩
            enable_incremental: 是否启用增量更新
        """
        self.enable_compression = enable_compression and (HAS_ZSTD or HAS_GZIP)
        self.enable_incremental = enable_incremental
        self.compression_algorithm = "zstd" if HAS_ZSTD else ("gzip" if HAS_GZIP else None)
        
        # 增量更新缓存：存储每个订阅的上一份完整数据
        self._last_data_cache: Dict[str, Dict[str, Any]] = {}
    
    def _compress(self, data: bytes) -> Tuple[bytes, bool]:
        """
        压缩数据
        
        Returns:
            (压缩后的数据, 是否成功压缩)
        """
        if not self.enable_compression or not data:
            return data, False
        
        try:
            if HAS_ZSTD and zstd is not None:
                # zstd压缩（性能最好）
                if hasattr(zstd, 'compress'):
                    compressed = zstd.compress(data, level=3)  # type: ignore
                elif hasattr(zstd, 'ZstdCompressor'):
                    # 某些 zstd 库使用不同的 API
                    compressor = zstd.ZstdCompressor(level=3)  # type: ignore
                    compressed = compressor.compress(data)
                else:
                    return data, False
                if len(compressed) < len(data):
                    return compressed, True
            elif HAS_GZIP and gzip is not None:
                # gzip压缩（兼容性好）
                compressed = gzip.compress(data, compresslevel=6)  # level 6 平衡速度和压缩率
                if len(compressed) < len(data):
                    return compressed, True
        except Exception as e:
            logger.warning(f"[Protocol] 压缩失败: {e}")
        
        return data, False
    
    def _decompress(self, data: bytes, compressed: bool) -> bytes:
        """解压数据"""
        if not compressed or not data:
            return data
        
        try:
            if HAS_ZSTD and zstd is not None:
                if hasattr(zstd, 'decompress'):
                    return zstd.decompress(data)  # type: ignore
                elif hasattr(zstd, 'ZstdDecompressor'):
                    decompressor = zstd.ZstdDecompressor()  # type: ignore
                    return decompressor.decompress(data)
                else:
                    return data
            elif HAS_GZIP and gzip is not None:
                return gzip.decompress(data)
        except Exception as e:
            logger.error(f"[Protocol] 解压失败: {e}", exc_info=True)
            raise ValueError(f"解压失败: {e}")
        
        return data
    
    def _calculate_crc32(self, data: bytes) -> int:
        """计算CRC32校验和"""
        import zlib
        return zlib.crc32(data) & 0xffffffff
    
    def _compute_diff(self, cache_key: str, new_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        计算增量更新差异
        
        Args:
            cache_key: 缓存键（用于标识订阅）
            new_data: 新数据
        
        Returns:
            增量更新数据（如果启用增量更新且存在差异），否则返回全量数据
        """
        if not self.enable_incremental:
            return new_data
        
        last_data = self._last_data_cache.get(cache_key)
        if last_data is None:
            # 首次发送，保存完整数据
            self._last_data_cache[cache_key] = new_data.copy()
            return new_data
        
        # 计算差异
        diff = {}
        has_diff = False
        
        if isinstance(new_data, dict) and isinstance(last_data, dict):
            # 对于报价数据，只发送变化的字段
            if "items" in new_data and "items" in last_data:
                # 批量报价：比较每个标的的变化
                new_items = {item.get("symbol"): item for item in new_data.get("items", [])}
                last_items = {item.get("symbol"): item for item in last_data.get("items", [])}
                
                changed_items = []
                for symbol, new_item in new_items.items():
                    last_item = last_items.get(symbol)
                    if last_item != new_item:
                        changed_items.append(new_item)
                        has_diff = True
                
                if has_diff:
                    diff = new_data.copy()
                    diff["items"] = changed_items
                    diff["_incremental"] = True
                    diff["_total_count"] = len(new_items)
            else:
                # 单个报价或K线：比较所有字段
                for key, value in new_data.items():
                    if key not in last_data or last_data[key] != value:
                        diff[key] = value
                        has_diff = True
        
        if has_diff:
            # 更新缓存
            self._last_data_cache[cache_key] = new_data.copy()
            return diff
        else:
            # 没有变化，返回空字典（客户端可以忽略）
            return {}
    
    def encode(
        self,
        message_type: MessageType,
        data: Dict[str, Any],
        cache_key: Optional[str] = None,
        force_full: bool = False,
    ) -> bytes:
        """
        编码消息为二进制格式
        
        Args:
            message_type: 消息类型
            data: 数据字典
            cache_key: 缓存键（用于增量更新）
            force_full: 强制发送全量数据（忽略增量更新）
        
        Returns:
            编码后的二进制数据
        """
        # 计算增量更新
        incremental = False
        if cache_key and not force_full and self.enable_incremental:
            diff_data = self._compute_diff(cache_key, data)
            if not diff_data:  # 没有变化，返回最小数据包（仅包含类型和标志）
                # 返回最小数据包，客户端可以忽略
                data = {}
                incremental = False
            else:
                data = diff_data
                incremental = data.pop("_incremental", False)  # 移除内部标志
        
        # 如果数据为空（增量更新无变化），返回最小数据包
        if not data:
            # 返回最小数据包：Header + Length(0) + Type + Flags + CRC32
            flags = 0
            if incremental:
                flags |= MessageFlags.INCREMENTAL
            data_part = struct.pack('!B', message_type.value) + struct.pack('!B', flags)
            crc32 = self._calculate_crc32(data_part)
            packet = struct.pack('!B', self.PROTOCOL_VERSION)
            packet += struct.pack('!I', self.TYPE_SIZE + self.FLAGS_SIZE + self.CRC_SIZE)
            packet += data_part
            packet += struct.pack('!I', crc32)
            return packet
        
        # 序列化数据
        try:
            import orjson  # type: ignore
            json_data = orjson.dumps(data)
        except ImportError:
            json_data = json.dumps(data, ensure_ascii=False).encode('utf-8')
        
        # 压缩数据
        compressed_data, is_compressed = self._compress(json_data)
        
        # 构建数据包
        flags = 0
        if is_compressed:
            flags |= MessageFlags.COMPRESSED
        if incremental:
            flags |= MessageFlags.INCREMENTAL
        
        # 计算长度（不包括Header和Length本身）
        data_length = len(compressed_data) + self.TYPE_SIZE + self.FLAGS_SIZE + self.CRC_SIZE
        
        # 构建数据部分（Type + Flags + Data）
        data_part = struct.pack('!B', message_type.value)  # Type
        data_part += struct.pack('!B', flags)  # Flags
        data_part += compressed_data  # Data
        
        # 计算CRC32
        crc32 = self._calculate_crc32(data_part)
        
        # 构建完整数据包
        packet = struct.pack('!B', self.PROTOCOL_VERSION)  # Header
        packet += struct.pack('!I', data_length)  # Length
        packet += data_part  # Type + Flags + Data
        packet += struct.pack('!I', crc32)  # CRC32
        
        return packet
    
    def decode(self, data: bytes) -> Tuple[MessageType, Dict[str, Any], bool, bool]:
        """
        解码二进制消息
        
        Args:
            data: 二进制数据
        
        Returns:
            (消息类型, 数据字典, 是否压缩, 是否增量更新)
        """
        if len(data) < self.MIN_PACKET_SIZE:
            raise ValueError(f"数据包太小: {len(data)} < {self.MIN_PACKET_SIZE}")
        
        offset = 0
        
        # 解析Header
        version = struct.unpack('!B', data[offset:offset+self.HEADER_SIZE])[0]
        offset += self.HEADER_SIZE
        if version != self.PROTOCOL_VERSION:
            raise ValueError(f"不支持的协议版本: {version}")
        
        # 解析Length
        length = struct.unpack('!I', data[offset:offset+self.LENGTH_SIZE])[0]
        offset += self.LENGTH_SIZE
        
        # 验证长度
        expected_size = self.HEADER_SIZE + self.LENGTH_SIZE + length
        if len(data) < expected_size:
            raise ValueError(f"数据包不完整: {len(data)} < {expected_size}")
        
        # 解析Type
        message_type = MessageType(struct.unpack('!B', data[offset:offset+self.TYPE_SIZE])[0])
        offset += self.TYPE_SIZE
        
        # 解析Flags
        flags = struct.unpack('!B', data[offset:offset+self.FLAGS_SIZE])[0]
        offset += self.FLAGS_SIZE
        is_compressed = bool(flags & MessageFlags.COMPRESSED)
        is_incremental = bool(flags & MessageFlags.INCREMENTAL)
        
        # 解析Data
        data_size = length - self.TYPE_SIZE - self.FLAGS_SIZE - self.CRC_SIZE
        compressed_data = data[offset:offset+data_size]
        offset += data_size
        
        # 解析CRC32
        crc32 = struct.unpack('!I', data[offset:offset+self.CRC_SIZE])[0]
        offset += self.CRC_SIZE
        
        # 验证CRC32
        data_part = data[self.HEADER_SIZE + self.LENGTH_SIZE:offset - self.CRC_SIZE]
        expected_crc32 = self._calculate_crc32(data_part)
        if crc32 != expected_crc32:
            raise ValueError(f"CRC32校验失败: {crc32} != {expected_crc32}")
        
        # 解压数据
        json_data = self._decompress(compressed_data, is_compressed)
        
        # 反序列化
        try:
            import orjson  # type: ignore
            data_dict = orjson.loads(json_data)
        except ImportError:
            data_dict = json.loads(json_data.decode('utf-8'))
        
        return message_type, data_dict, is_compressed, is_incremental
    
    def clear_cache(self, cache_key: Optional[str] = None):
        """清除增量更新缓存"""
        if cache_key:
            self._last_data_cache.pop(cache_key, None)
        else:
            self._last_data_cache.clear()
    
    def get_cache_stats(self) -> Dict[str, Any]:
        """获取缓存统计信息"""
        return {
            "cache_size": len(self._last_data_cache),
            "compression_enabled": self.enable_compression,
            "compression_algorithm": self.compression_algorithm,
            "incremental_enabled": self.enable_incremental,
        }
