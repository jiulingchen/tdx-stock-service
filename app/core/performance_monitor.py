"""
性能监控模块 - 收集和统计性能指标
"""
import time
from collections import defaultdict
from typing import Any, Dict, List
from dataclasses import dataclass, field
import logging

logger = logging.getLogger(__name__)


@dataclass
class PerformanceMetrics:
    """性能指标"""
    total_requests: int = 0
    successful_requests: int = 0
    failed_requests: int = 0
    total_response_time: float = 0.0
    min_response_time: float = float('inf')
    max_response_time: float = 0.0
    response_times: List[float] = field(default_factory=list)
    
    def record_request(self, response_time: float, success: bool = True):
        """记录一次请求"""
        self.total_requests += 1
        self.total_response_time += response_time
        self.min_response_time = min(self.min_response_time, response_time)
        self.max_response_time = max(self.max_response_time, response_time)
        
        # 只保留最近1000次请求的响应时间
        self.response_times.append(response_time)
        if len(self.response_times) > 1000:
            self.response_times.pop(0)
        
        if success:
            self.successful_requests += 1
        else:
            self.failed_requests += 1
    
    def get_stats(self) -> Dict[str, Any]:
        """获取统计信息"""
        avg_response_time = (
            self.total_response_time / self.total_requests
            if self.total_requests > 0 else 0.0
        )
        
        # 计算P50, P95, P99
        sorted_times = sorted(self.response_times)
        p50 = sorted_times[len(sorted_times) // 2] if sorted_times else 0.0
        p95 = sorted_times[int(len(sorted_times) * 0.95)] if sorted_times else 0.0
        p99 = sorted_times[int(len(sorted_times) * 0.99)] if sorted_times else 0.0
        
        success_rate = (
            self.successful_requests / self.total_requests * 100
            if self.total_requests > 0 else 0.0
        )
        
        return {
            "total_requests": self.total_requests,
            "successful_requests": self.successful_requests,
            "failed_requests": self.failed_requests,
            "success_rate": round(success_rate, 2),
            "avg_response_time_ms": round(avg_response_time * 1000, 2),
            "min_response_time_ms": round(self.min_response_time * 1000, 2) if self.min_response_time != float('inf') else 0.0,
            "max_response_time_ms": round(self.max_response_time * 1000, 2),
            "p50_response_time_ms": round(p50 * 1000, 2),
            "p95_response_time_ms": round(p95 * 1000, 2),
            "p99_response_time_ms": round(p99 * 1000, 2),
        }


class PerformanceMonitor:
    """性能监控器"""
    
    def __init__(self):
        # {endpoint: PerformanceMetrics}
        self.metrics_by_endpoint: Dict[str, PerformanceMetrics] = defaultdict(PerformanceMetrics)
        self.global_metrics = PerformanceMetrics()
    
    def record(self, endpoint: str, response_time: float, success: bool = True):
        """记录一次请求的性能指标"""
        self.metrics_by_endpoint[endpoint].record_request(response_time, success)
        self.global_metrics.record_request(response_time, success)
    
    def get_endpoint_stats(self, endpoint: str) -> Dict[str, Any]:
        """获取特定端点的统计信息"""
        return self.metrics_by_endpoint[endpoint].get_stats()
    
    def get_global_stats(self) -> Dict[str, Any]:
        """获取全局统计信息"""
        return self.global_metrics.get_stats()
    
    def get_all_stats(self) -> Dict[str, Any]:
        """获取所有统计信息"""
        return {
            "global": self.get_global_stats(),
            "endpoints": {
                endpoint: metrics.get_stats()
                for endpoint, metrics in self.metrics_by_endpoint.items()
            }
        }
    
    def reset(self):
        """重置所有指标"""
        self.metrics_by_endpoint.clear()
        self.global_metrics = PerformanceMetrics()


# 全局性能监控器实例
performance_monitor = PerformanceMonitor()
