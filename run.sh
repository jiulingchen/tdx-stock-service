#!/bin/bash
# 股票服务启动脚本

# 设置工作目录
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

# 检查并激活虚拟环境
VENV_DIR="$SCRIPT_DIR/venv"
if [ -d "$VENV_DIR" ]; then
    echo "激活虚拟环境: $VENV_DIR"
    source "$VENV_DIR/bin/activate"
else
    echo "警告: 未找到虚拟环境 $VENV_DIR"
    echo "建议先运行: ./setup_venv.sh"
    echo ""
fi

# 检查 common-infra 是否存在（使用绝对路径）
COMMON_INFRA="$(cd "$SCRIPT_DIR/../tdx-common-infra" && pwd)"
if [ ! -d "$COMMON_INFRA" ]; then
    echo "错误: 找不到共享基础设施模块 $COMMON_INFRA"
    exit 1
fi

# 添加当前服务和 common-infra 到 Python 路径（服务在前，以便优先找到 app.domains）
export PYTHONPATH="$SCRIPT_DIR:$COMMON_INFRA:$PYTHONPATH"

# 启动服务
python3 -m uvicorn main:app --host 0.0.0.0 --port 8001 --reload

