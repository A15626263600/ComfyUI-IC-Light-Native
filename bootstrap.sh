#!/usr/bin/env bash
# 新沙箱 / 云端电脑强制预装与数据一致性校验入口
# 用法：bash bootstrap.sh            # 校验并启动服务
#       bash bootstrap.sh --check    # 只做预装与一致性校验，不启动服务
set -euo pipefail
cd "$(dirname "$0")"

CHECK_ONLY=0
[ "${1:-}" = "--check" ] && CHECK_ONLY=1
log(){ printf '[bootstrap] %s\n' "$*"; }
die(){ printf '[bootstrap][ERROR] %s\n' "$*" >&2; exit 1; }

# 1) 系统软件强制检查（缺失则自动安装）
for tool in python3 pip3 git curl; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    log "缺少 $tool，尝试 apt-get 安装..."
    if command -v apt-get >/dev/null 2>&1; then
      apt-get update -qq && apt-get install -y -qq "$tool"
    else
      die "无 apt-get，无法自动安装 $tool，请先手动安装"
    fi
  fi
done
command -v python3 >/dev/null 2>&1 || die "python3 不可用"

# 2) 第三方 Python 包强制安装 + 导入校验（防止概念富化/行情/服务缺包导致数据不同步）
log "安装第三方依赖: $(tr '\n' ' ' < requirements.txt)"
pip3 install --quiet -r requirements.txt
python3 - <<'PY'
import importlib, sys
for m in ('flask', 'requests', 'easy_tdx'):
    try:
        importlib.import_module(m)
    except Exception as e:
        sys.exit('[bootstrap][ERROR] 依赖导入失败 %s: %s' % (m, e))
print('[bootstrap] 第三方依赖导入校验通过: flask, requests, easy_tdx')
PY

# 3) 数据镜像一致性校验（42 份镜像逐份 SHA256 + 关键数据文件齐全）
python3 - <<'PY'
import hashlib, json, os, sys
mf = 'snapshot/mirror/MANIFEST.json'
if not os.path.isfile(mf):
    sys.exit('[bootstrap][ERROR] 缺少镜像清单 ' + mf)
m = json.load(open(mf, encoding='utf-8'))
files = m.get('files') or {}
bad = []
for rel, meta in files.items():
    fp = os.path.join('snapshot/mirror', rel)
    if not os.path.isfile(fp):
        bad.append('MISSING ' + rel); continue
    b = open(fp, 'rb').read()
    if hashlib.sha256(b).hexdigest() != meta['sha256'] or len(b) != meta['size']:
        bad.append('CHANGED ' + rel)
if bad:
    sys.exit('[bootstrap][ERROR] 镜像数据不同步(%d项): %s' % (len(bad), ', '.join(bad[:10])))
required = [
    'data/concept_enrich.json', 'data/event_risk.json', 'data/ai_forecast.json',
    'snapshot/data/top5_log.json', 'snapshot/data/prediction_recalced.json',
    'snapshot/data/validation_history.json', 'snapshot/api/enhance_comp.json',
]
miss = [p for p in required if not os.path.isfile(p)]
if miss:
    sys.exit('[bootstrap][ERROR] 缺少关键数据: ' + ', '.join(miss))
print('[bootstrap] 镜像一致性校验通过: %d 份文件 SHA256 全匹配，关键数据齐全' % len(files))
PY

# 4) 密钥环境检查（不输出密钥值；绝不写入仓库）
if [ -z "${LLM_INFO_KEY:-}" ] && [ -z "${LLM_API_KEY:-}" ] && [ -f "/workspace/.env.llm" ]; then
  set -a; . /workspace/.env.llm; set +a
fi
if [ -z "${LLM_INFO_KEY:-}" ] && [ -z "${LLM_API_KEY:-}" ]; then
  log "警告：未检测到 LLM_INFO_KEY / LLM_API_KEY，AI 研判将降级（请 export LLM_INFO_KEY='<key>' 后重启）"
else
  log "密钥环境已就绪（统一网关 https://www.ygxnhzy.cn/v1，密钥值不输出）"
fi

if [ "$CHECK_ONLY" = "1" ]; then
  log "--check 预装与一致性校验完成"
  exit 0
fi
log "启动本地服务：http://localhost:3000"
exec python3 server.py
