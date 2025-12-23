"""
本服务的 `app.core` 包。

说明：
- 这里主要作为占位符，让静态分析器（如 Pyright / Pylance）明确识别 `app.core` 为包。
- 具体的通用实现（如 `config`、`logging`、`service_locator`）实际来自上级目录中的
  `tdx-common-infra/app/core`，对应模块会在各自文件中通过动态加载方式引入。
- 本服务特有的模块（如 `performance_monitor`、`background_tasks`、`pubsub_publisher`）直接在此包中定义。
"""

# 使用命名空间包机制，允许从多个路径导入 app.core 模块
import pkgutil
__path__ = pkgutil.extend_path(__path__, __name__)
