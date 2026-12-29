#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
# 密钥由环境变量注入，绝不写入仓库：export LLM_INFO_KEY="..."
# 统一 LLM 网关：https://www.ygxnhzy.cn/v1（engine/ai_forecast.py ENDPOINT）
if [ -f "/workspace/.env.llm" ]; then
  set -a
  . /workspace/.env.llm
  set +a
fi
exec python server.py
