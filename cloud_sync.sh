#!/usr/bin/env bash
# 云端电脑自动同步：公开仓库拉取 workbuddy-v39 分支 → 强制预装校验 → 平滑重启服务
# 无需任何 GitHub 令牌（仓库公开），因此不会因 PAT 过期而失效。
# 定时由 systemd timer 或 crontab 调用；也可手动执行 bash cloud_sync.sh
set -euo pipefail
cd "$(dirname "$0")"

APP_DIR="$(pwd)"
BRANCH="${GITHUB_BRANCH:-workbuddy-v39}"
REMOTE_URL="${GITHUB_REPO:-https://github.com/A15626263600/ComfyUI-IC-Light-Native.git}"
LOG_DIR="${APP_DIR}/logs"
LOG_FILE="${LOG_DIR}/cloud_sync.log"
STATUS_FILE="${APP_DIR}/data/cloud_sync_status.json"
mkdir -p "$LOG_DIR" "${APP_DIR}/data"

log(){ printf '[cloud-sync %s] %s\n' "$(date '+%F %T %Z')" "$*" | tee -a "$LOG_FILE"; }
now_iso(){ date -Iseconds; }
write_status(){
  python3 - "$1" "$2" "$3" "$4" <<'PY'
import datetime, json, os, sys
st, commit, msg, note = sys.argv[1:5]
p = 'data/cloud_sync_status.json'
try:
    d = json.load(open(p, encoding='utf-8')) if os.path.isfile(p) else {}
except Exception:
    d = {}
d.update({'status': st, 'commit': commit, 'branch': 'workbuddy-v39',
          'checked_at': datetime.datetime.now().astimezone().isoformat(timespec='seconds'),
          'message': msg, 'note': note, 'mode': 'public_repo_no_token'})
with open(p, 'w', encoding='utf-8') as f:
    json.dump(d, f, ensure_ascii=False, indent=2)
PY
}

# 单实例锁，避免 timer 与手动执行重叠
LOCK="/tmp/workbuddy-cloud-sync.lock"
exec 9>"$LOCK"
if ! flock -n 9; then
  log "已有同步任务在运行，跳过本次"
  exit 0
fi

# 确保 remote 为干净公开地址（不含任何令牌）
git remote set-url origin "$REMOTE_URL" 2>/dev/null || git remote add origin "$REMOTE_URL"

OLD="$(git rev-parse HEAD 2>/dev/null || echo '')"
REMOTE="$(git ls-remote --heads origin "refs/heads/${BRANCH}" | awk '{print $1}' | head -1)"
if [ -z "$REMOTE" ]; then
  log "ERROR 远端分支 ${BRANCH} 不可达"
  write_status "error" "$OLD" "远端不可达" "检查网络或仓库可见性"
  exit 1
fi
if [ "$OLD" = "$REMOTE" ] && [ -z "${FORCE_SYNC:-}" ]; then
  log "已是最新 ${REMOTE:0:8}，无需重启"
  write_status "up_to_date" "$OLD" "已是最新" ""
  exit 0
fi

log "发现新版本 ${OLD:0:8} -> ${REMOTE:0:8}，开始同步"
git fetch --quiet origin "refs/heads/${BRANCH}"
git reset --hard FETCH_HEAD >/dev/null

# 校验依赖、42 份镜像哈希与关键数据；失败自动回滚，绝不中断线上服务
if ! bash bootstrap.sh --check >>"$LOG_FILE" 2>&1; then
  log "ERROR 校验失败，回滚到 ${OLD:0:8}"
  [ -n "$OLD" ] && git reset --hard "$OLD" >/dev/null
  write_status "rolled_back" "$OLD" "校验失败已回滚" "详见 logs/cloud_sync.log"
  exit 1
fi

# 平滑重启服务
restart_service(){
  if command -v systemctl >/dev/null 2>&1 && systemctl list-unit-files workbuddy-stock.service >/dev/null 2>&1; then
    systemctl restart workbuddy-stock.service
    log "已通过 systemd 重启 workbuddy-stock.service"
  elif [ -f "${APP_DIR}/cloud_daemon.sh" ]; then
    pkill -f 'python3 server.py' 2>/dev/null || true
    log "已停止旧进程，等待守护脚本拉起新服务"
  else
    pkill -f 'python3 server.py' 2>/dev/null || true
    ( cd "$APP_DIR" && nohup bash start.sh >>"${LOG_DIR}/server.log" 2>&1 & )
    log "已重启服务进程"
  fi
}
restart_service

log "同步完成 ${REMOTE:0:8}"
write_status "synced" "$REMOTE" "已同步并重启" ""
