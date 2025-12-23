"""
后台任务管理模块 - 更健壮的任务调度和错误恢复
"""
import asyncio
import logging
from typing import Callable, Optional, Dict
from datetime import datetime, timedelta

logger = logging.getLogger(__name__)


class BackgroundTaskManager:
    """
    后台任务管理器
    
    功能：
    - 管理周期性任务
    - 任务失败重试
    - 任务执行时间监控
    - 任务状态追踪
    """
    
    def __init__(self):
        self.tasks: Dict[str, asyncio.Task] = {}
        self.task_configs: Dict[str, Dict] = {}
        self.running = False
    
    async def start(self):
        """启动任务管理器"""
        self.running = True
        logger.info("[BackgroundTasks] 任务管理器已启动")
    
    async def stop(self):
        """停止所有任务"""
        self.running = False
        for task_name, task in self.tasks.items():
            if not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self.tasks.clear()
        logger.info("[BackgroundTasks] 所有任务已停止")
    
    def register_periodic_task(
        self,
        name: str,
        func: Callable,
        interval_seconds: float,
        max_retries: int = 3,
        retry_delay_seconds: float = 5.0,
        initial_delay_seconds: float = 0.0
    ):
        """
        注册周期性任务
        
        Args:
            name: 任务名称
            func: 异步函数
            interval_seconds: 执行间隔（秒）
            max_retries: 最大重试次数
            retry_delay_seconds: 重试延迟（秒）
            initial_delay_seconds: 初始延迟（秒）
        """
        self.task_configs[name] = {
            "func": func,
            "interval": interval_seconds,
            "max_retries": max_retries,
            "retry_delay": retry_delay_seconds,
            "initial_delay": initial_delay_seconds,
            "last_run": None,
            "last_error": None,
            "consecutive_failures": 0,
        }
        logger.info(
            f"[BackgroundTasks] 已注册周期性任务: {name}, "
            f"interval={interval_seconds}s, max_retries={max_retries}"
        )
    
    async def _run_periodic_task(self, name: str, config: Dict):
        """执行周期性任务"""
        # 初始延迟
        if config["initial_delay"] > 0:
            await asyncio.sleep(config["initial_delay"])
        
        while self.running:
            try:
                start_time = datetime.now()
                logger.debug(f"[BackgroundTasks] 开始执行任务: {name}")
                
                # 执行任务
                await config["func"]()
                
                # 记录成功
                config["last_run"] = datetime.now()
                config["consecutive_failures"] = 0
                config["last_error"] = None
                
                execution_time = (datetime.now() - start_time).total_seconds()
                logger.debug(
                    f"[BackgroundTasks] 任务执行成功: {name}, "
                    f"耗时={execution_time:.2f}s"
                )
                
            except Exception as e:
                config["consecutive_failures"] += 1
                config["last_error"] = str(e)
                
                logger.error(
                    f"[BackgroundTasks] 任务执行失败: {name}, "
                    f"error={str(e)}, failures={config['consecutive_failures']}",
                    exc_info=True
                )
                
                # 如果连续失败次数超过阈值，增加延迟
                if config["consecutive_failures"] >= config["max_retries"]:
                    backoff_delay = config["retry_delay"] * (2 ** min(config["consecutive_failures"] - config["max_retries"], 5))
                    logger.warning(
                        f"[BackgroundTasks] 任务连续失败{config['consecutive_failures']}次，"
                        f"延迟{backoff_delay:.1f}s后重试: {name}"
                    )
                    await asyncio.sleep(backoff_delay)
                else:
                    await asyncio.sleep(config["retry_delay"])
            
            # 等待下一个执行周期
            if self.running:
                await asyncio.sleep(config["interval"])
    
    async def start_all_tasks(self):
        """启动所有已注册的任务"""
        for name, config in self.task_configs.items():
            if name not in self.tasks or self.tasks[name].done():
                task = asyncio.create_task(self._run_periodic_task(name, config))
                self.tasks[name] = task
                logger.info(f"[BackgroundTasks] 已启动任务: {name}")
    
    def get_task_status(self) -> Dict[str, Dict]:
        """获取所有任务的状态"""
        status = {}
        for name, config in self.task_configs.items():
            task = self.tasks.get(name)
            status[name] = {
                "running": task is not None and not task.done(),
                "last_run": config["last_run"].isoformat() if config["last_run"] else None,
                "last_error": config["last_error"],
                "consecutive_failures": config["consecutive_failures"],
                "interval": config["interval"],
            }
        return status


# 全局后台任务管理器实例
background_task_manager = BackgroundTaskManager()
