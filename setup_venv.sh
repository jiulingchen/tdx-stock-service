#!/bin/bash
# 虚拟环境设置脚本

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

VENV_DIR="venv"

echo "=== 设置 Python 虚拟环境 ==="

# 检查虚拟环境是否完整
if [ -d "$VENV_DIR" ] && [ -f "$VENV_DIR/bin/activate" ]; then
    echo "虚拟环境已存在: $VENV_DIR"
    echo "将使用现有虚拟环境并更新依赖..."
else
    if [ -d "$VENV_DIR" ]; then
        echo "虚拟环境目录存在但不完整，将重新创建..."
        rm -rf "$VENV_DIR"
    fi
    # 创建虚拟环境
    echo "创建虚拟环境: $VENV_DIR"
    python3 -m venv "$VENV_DIR"
fi

# 激活虚拟环境
echo "激活虚拟环境..."
source "$VENV_DIR/bin/activate"

# 升级 pip
echo "升级 pip..."
pip install --upgrade pip

# 安装构建工具（setuptools 和 wheel）
echo "安装构建工具..."
# 使用官方 PyPI 源安装构建工具（某些镜像源可能不完整）
pip install --upgrade setuptools wheel -i https://pypi.org/simple/ || pip install --upgrade setuptools wheel

# 先安装服务依赖（这些依赖可能在镜像源中可用）
echo "安装服务依赖..."
pip install -r requirements.txt || pip install -r requirements.txt -i https://pypi.org/simple/

# 检查 common-infra
COMMON_INFRA="$(cd "$SCRIPT_DIR/../tdx-common-infra" && pwd)"
if [ -d "$COMMON_INFRA" ]; then
    echo "安装共享基础设施模块: $COMMON_INFRA"
    # 使用 --no-build-isolation 避免构建依赖问题（使用已安装的 setuptools）
    # 如果镜像源失败，使用官方 PyPI 源
    pip install -e "$COMMON_INFRA" --no-build-isolation || pip install -e "$COMMON_INFRA" --no-build-isolation -i https://pypi.org/simple/
else
    echo "警告: 找不到共享基础设施模块 $COMMON_INFRA"
    echo "请确保 tdx-common-infra 目录存在"
fi

echo ""
echo "=== 虚拟环境设置完成 ==="
echo ""
echo "要激活虚拟环境，请运行："
echo "  source $VENV_DIR/bin/activate"
echo ""
echo "要启动服务，请运行："
echo "  ./run.sh"
echo "  或"
echo "  python3 main.py"
echo ""

