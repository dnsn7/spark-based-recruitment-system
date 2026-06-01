#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
RUN_DIR="$ROOT_DIR/.run"
LOG_DIR="$ROOT_DIR/logs"
PID_FILE="$RUN_DIR/frontend.pid"
LOG_FILE="$LOG_DIR/frontend.log"
PORT="${FRONTEND_PORT:-5500}"

mkdir -p "$RUN_DIR" "$LOG_DIR"

is_pid_running() {
  if [[ ! -f "$PID_FILE" ]]; then
    return 1
  fi
  local pid
  pid="$(cat "$PID_FILE")"
  [[ -n "$pid" ]] && kill -0 "$pid" >/dev/null 2>&1
}

if ! command -v python3 >/dev/null 2>&1; then
  echo "[ERROR] 找不到 python3"
  exit 1
fi

if is_pid_running; then
  echo "[INFO] 前端静态服务已在运行，PID=$(cat "$PID_FILE")"
  echo "[INFO] 访问地址: http://localhost:$PORT/bankweb.html"
  exit 0
fi

echo "[INFO] 启动前端静态服务，端口 $PORT"
cd "$ROOT_DIR"
nohup python3 -m http.server "$PORT" >"$LOG_FILE" 2>&1 &
echo $! > "$PID_FILE"

sleep 2

if ! kill -0 "$(cat "$PID_FILE")" >/dev/null 2>&1; then
  echo "[ERROR] 前端静态服务启动失败，日志如下:"
  sed -n '1,80p' "$LOG_FILE"
  exit 1
fi

echo "[INFO] 前端静态服务已启动"
echo "[INFO] 页面地址: http://localhost:$PORT/bankweb.html"
echo "[INFO] 登录页: http://localhost:$PORT/login.html"
echo "[INFO] 停止命令: $ROOT_DIR/stop-frontend.sh"
