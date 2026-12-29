#!/usr/bin/env bash
# 云端电脑一次性安装：常驻服务（崩溃自启/开机自启/防休眠）+ 每 2 分钟自动同步 GitHub
# 用法：
#   export LLM_INFO_KEY="<你的密钥>"        # 不写入仓库
#   sudo bash cloud_setup.sh                # 推荐 root（安装系统服务与防休眠）
#   bash cloud_setup.sh                     # 非 root 时自动退化为用户级 systemd / crontab
set -euo pipefail
cd "$(dirname "$0")"
APP_DIR="$(pwd)"
BRANCH="${GITHUB_BRANCH:-workbuddy-v39}"
REMOTE_URL="${GITHUB_REPO:-https://github.com/A15626263600/ComfyUI-IC-Light-Native.git}"
log(){ printf '[cloud-setup] %s\n' "$*"; }
die(){ printf '[cloud-setup][ERROR] %s\n' "$*" >&2; exit 1; }

log "工作目录: ${APP_DIR}"
for tool in python3 pip3 git curl flock; do
  command -v "$tool" >/dev/null 2>&1 || die "缺少系统工具 ${tool}，请先安装（apt-get install -y util-linux）"
done

# 1) 密钥环境：绝不写入仓库，单独落 0600 环境文件供服务读取
if [ "$(id -u)" = "0" ]; then
  ENV_FILE="/etc/workbuddy-stock.env"
else
  ENV_FILE="${HOME}/.workbuddy-stock.env"
fi
KEY="${LLM_INFO_KEY:-${LLM_API_KEY:-}}"
if [ -z "$KEY" ] && [ -f /workspace/.llm_info_key ]; then
  KEY="$(tr -d '\r\n' < /workspace/.llm_info_key)"
fi
if [ -n "$KEY" ]; then
  umask 077
  printf 'LLM_INFO_KEY=%s\nLLM_API_KEY=%s\n' "$KEY" "$KEY" > "$ENV_FILE"
  chmod 600 "$ENV_FILE"
  log "密钥环境已写入 ${ENV_FILE}（0600，不入库）"
else
  [ -f "$ENV_FILE" ] || log "警告：未提供 LLM_INFO_KEY，AI 研判将降级；可稍后写入 ${ENV_FILE}（0600）并重启服务"
fi

# 2) remote 固定为公开干净地址，无需 PAT，永不过期
git remote set-url origin "$REMOTE_URL" 2>/dev/null || git remote add origin "$REMOTE_URL"
log "同步源: ${REMOTE_URL} (${BRANCH})，公开仓库无需令牌"

# 3) 强制预装与镜像一致性校验
bash bootstrap.sh --check

# 4) 安装常驻服务与定时同步
SYSTEMD_OK=0
if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
  SYSTEMD_OK=1
fi

if [ "$SYSTEMD_OK" = "1" ]; then
  if [ "$(id -u)" = "0" ]; then
    UNIT_DIR="/etc/systemd/system"
    WANTED_BY="multi-user.target"
  else
    UNIT_DIR="${HOME}/.config/systemd/user"
    mkdir -p "$UNIT_DIR"
    WANTED_BY="default.target"
  fi

  cat > "${UNIT_DIR}/workbuddy-stock.service" <<EOF
[Unit]
Description=WorkBuddy Local Stock Mirror Service
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=${APP_DIR}
EnvironmentFile=${ENV_FILE}
ExecStart=/usr/bin/env bash ${APP_DIR}/start.sh
Restart=always
RestartSec=5
TimeoutStopSec=15
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=${WANTED_BY}
EOF

  cat > "${UNIT_DIR}/workbuddy-cloud-sync.service" <<EOF
[Unit]
Description=WorkBuddy Cloud Auto Sync (GitHub -> local)
After=network-online.target

[Service]
Type=oneshot
WorkingDirectory=${APP_DIR}
EnvironmentFile=-${ENV_FILE}
ExecStart=/usr/bin/env bash ${APP_DIR}/cloud_sync.sh
EOF

  cat > "${UNIT_DIR}/workbuddy-cloud-sync.timer" <<EOF
[Unit]
Description=Check GitHub ${BRANCH} every 2 minutes

[Timer]
OnBootSec=90s
OnUnitActiveSec=120s
Unit=workbuddy-cloud-sync.service
Persistent=true

[Install]
WantedBy=timers.target
EOF

  if [ "$(id -u)" = "0" ]; then
    systemctl daemon-reload
    systemctl enable --now workbuddy-stock.service workbuddy-cloud-sync.timer
    # 防止云端电脑休眠/挂起导致服务中断
    systemctl mask sleep.target suspend.target hibernate.target hybrid-sleep.target 2>/dev/null || true
    if command -v gsettings >/dev/null 2>&1 && [ -n "${DISPLAY:-}" ]; then
      gsettings set org.gnome.settings-daemon.plugins.power sleep-inactive-ac-type 'nothing' 2>/dev/null || true
    fi
  else
    systemctl --user daemon-reload
    systemctl --user enable --now workbuddy-stock.service workbuddy-cloud-sync.timer
  fi
  log "systemd 常驻服务与每 2 分钟自动同步已启用（崩溃 5 秒自启、开机自启、防休眠）"
else
  # 无 systemd：crontab + 常驻守护脚本兜底
  command -v crontab >/dev/null 2>&1 || die "既无 systemd 也无 crontab，无法设置常驻"
  CRON_REBOOT="@reboot cd ${APP_DIR} && nohup bash cloud_daemon.sh >>${APP_DIR}/logs/cloud_daemon.log 2>&1 &"
  CRON_SYNC="*/2 * * * * cd ${APP_DIR} && bash cloud_sync.sh >>${APP_DIR}/logs/cloud_sync_cron.log 2>&1"
  ( crontab -l 2>/dev/null || true ) | grep -Fv 'workbuddy-cloud' | grep -Fv "${APP_DIR}/cloud_daemon.sh" | grep -Fv "${APP_DIR}/cloud_sync.sh" > /tmp/workbuddy_cron.new || true
  printf '%s\n%s\n' "$CRON_REBOOT" "$CRON_SYNC" >> /tmp/workbuddy_cron.new
  crontab /tmp/workbuddy_cron.new
  rm -f /tmp/workbuddy_cron.new
  nohup bash "${APP_DIR}/cloud_daemon.sh" >>"${APP_DIR}/logs/cloud_daemon.log" 2>&1 &
  log "crontab 常驻守护与每 2 分钟自动同步已启用"
fi

# 5) 离线研究层每日落盘（仅交易日 21:30，低优先级；只读现有缓存与预测，写独立忽略目录，不影响线上服务）
if command -v crontab >/dev/null 2>&1; then
  CRON_RESEARCH="30 21 * * 1-5 cd ${APP_DIR} && nice -n 19 python3 -m engine.quant_research >>${APP_DIR}/logs/quant_research.log 2>&1"
  ( crontab -l 2>/dev/null || true ) | grep -Fv 'engine.quant_research' > /tmp/workbuddy_cron_research.new || true
  printf '%s\n' "$CRON_RESEARCH" >> /tmp/workbuddy_cron_research.new
  crontab /tmp/workbuddy_cron_research.new
  rm -f /tmp/workbuddy_cron_research.new
  log "离线研究层每日落盘已启用（交易日 21:30，nice 19，写 data/quant_research/）"
fi

log "完成。访问 http://localhost:3000；同步日志 logs/cloud_sync.log；状态 data/cloud_sync_status.json"
