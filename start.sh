#!/usr/bin/env bash
# 兼容入口：强制走 bootstrap.sh 预装与数据一致性校验后再启动
set -euo pipefail
cd "$(dirname "$0")"
# 密钥由环境变量注入，绝不写入仓库：export LLM_INFO_KEY="..."
# 统一 LLM 网关：https://www.ygxnhzy.cn/v1（engine/ai_forecast.py ENDPOINT）
exec bash bootstrap.sh "$@"
