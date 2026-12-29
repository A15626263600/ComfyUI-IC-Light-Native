#!/usr/bin/env bash
# GitHub 本地 ↔ 云端电脑同步脚本
# 用法：
#   export GITHUB_REPO="https://github.com/<用户>/<仓库>.git"
#   export GITHUB_TOKEN="<GitHub 个人访问令牌>"   # 可选项；也可提前配置 SSH/credential
#   bash sync_github.sh push     # 本地提交并推送到 GitHub
#   bash sync_github.sh pull     # 云端电脑拉取最新并强制预装启动
#   bash sync_github.sh status   # 查看同步状态
#   bash sync_github.sh watch    # 本地监听变更，自动提交并推送（需 GITHUB_TOKEN）
set -euo pipefail
cd "$(dirname "$0")"
ACTION="${1:-status}"
REPO_URL="${GITHUB_REPO:-$(git config --get remote.origin.url || true)}"
# 脱敏：禁止把带令牌的 remote 地址写回 .git/config 或打印到日志
case "$REPO_URL" in
  https://*@github.com/*) REPO_URL="https://github.com/${REPO_URL#https://*@github.com/}" ;;
esac
BRANCH="${GITHUB_BRANCH:-workbuddy-v39}"

do_push(){
  (
  flock -n 9 || { echo "[sync] 已有推送进行中，跳过本次"; return 0; }
  PUSH_URL="$REPO_URL"
  if [ -n "${GITHUB_TOKEN:-}" ]; then
    case "$REPO_URL" in
      https://*) PUSH_URL="https://x-access-token:${GITHUB_TOKEN}@${REPO_URL#https://}" ;;
    esac
  fi
  git remote set-url origin "$PUSH_URL" 2>/dev/null || git remote add origin "$PUSH_URL"
  bash bootstrap.sh --check
  git add -A
  if ! git diff --cached --quiet; then
    git -c user.name=WorkBuddy -c user.email=workbuddy@local commit -q -m "sync: $(date '+%F %T %Z') 本地→GitHub"
  fi
  git push -u origin "HEAD:${BRANCH}"
  # 推送后还原 remote 为不含 token 的干净地址
  if [ "$PUSH_URL" != "$REPO_URL" ]; then git remote set-url origin "$REPO_URL"; fi
  echo "[sync] 推送完成：${REPO_URL} (${BRANCH})"
  ) 9>/tmp/workbuddy-github-sync.lock
}

case "$ACTION" in
  status)
    echo "remote: ${REPO_URL:-<未设置>}"
    echo "branch: $(git branch --show-current)"
    echo "commit: $(git log --oneline -1)"
    echo "dirty : $(git status --porcelain | wc -l) 个未提交变更"
    python3 - <<'PY'
import re, subprocess
pat = re.compile('xlh-' + '[0-9a-f]{40}')
files = subprocess.check_output(['git', 'ls-files', '-z']).decode('utf-8', 'ignore').split('\0')
hits = []
for f in files:
    if not f: continue
    try:
        if pat.search(open(f, encoding='utf-8', errors='ignore').read()): hits.append(f)
    except Exception:
        pass
print('keys  : %d 个含真实密钥文件（必须为 0）' % len(hits))
PY
    ;;
  push|watch)
    [ -n "$REPO_URL" ] || { echo "[sync] 缺少 GITHUB_REPO 或 remote origin" >&2; exit 2; }
    if [ "$ACTION" = "push" ]; then
      do_push
    else
      echo "[sync] 本地自动同步已启动，每 15 秒检查变更（Ctrl+C 退出）"
      while true; do
        if [ -n "$(git status --porcelain 2>/dev/null || true)" ]; then
          sleep 20   # 防抖：等待连续写入结束
          do_push
        fi
        sleep 15
      done
    fi
    ;;
  pull)
    if [ ! -d .git ]; then
      [ -n "$REPO_URL" ] || { echo "[sync] 缺少 GITHUB_REPO" >&2; exit 2; }
      git clone "$REPO_URL" .
    else
      git fetch origin
      git reset --hard "origin/${BRANCH}"
    fi
    bash bootstrap.sh
    ;;
  *)
    echo "用法: bash sync_github.sh {push|pull|status|watch}" >&2; exit 2
    ;;
esac
