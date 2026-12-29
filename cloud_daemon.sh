#!/usr/bin/env bash
# 无 systemd 环境下的常驻守护：确保 server.py 退出后 10 秒内自动拉起
set -euo pipefail
cd "$(dirname "$0")"
APP_DIR="$(pwd)"
LOG_DIR="${APP_DIR}/logs"
mkdir -p "$LOG_DIR"

# 密钥由 /etc/workbuddy-stock.env（0600）注入，不写入仓库
if [ -f /etc/workbuddy-stock.env ]; then
  set -a; . /etc/workbuddy-stock.env; set +a
fi

log(){ printf '[cloud-daemon %s] %s\n' "$(date '+%F %T %Z')" "$*" >>"${LOG_DIR}/cloud_daemon.log"; }
exec 9>/tmp/workbuddy-cloud-daemon.lock
if ! flock -n 9; then
  log "已有守护进程，退出"
  exit 0
fi

log "守护启动: ${APP_DIR}"
while true; do
  if ! pgrep -f 'python3 server.py' >/dev/null 2>&1; then
    log "server.py 未运行，拉起服务"
    nohup bash start.sh >>"${LOG_DIR}/server.log" 2>&1 &
  fi
  sleep 10
done
