#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
PID_FILE="$ROOT_DIR/.run/frontend.pid"

if [[ ! -f "$PID_FILE" ]]; then
  echo "[INFO] 前端静态服务未运行"
  exit 0
fi

PID="$(cat "$PID_FILE")"

if [[ -n "$PID" ]] && kill -0 "$PID" >/dev/null 2>&1; then
  echo "[INFO] 停止前端静态服务 ($PID)"
  kill "$PID" >/dev/null 2>&1 || true
  sleep 1
  if kill -0 "$PID" >/dev/null 2>&1; then
    kill -9 "$PID" >/dev/null 2>&1 || true
  fi
fi

rm -f "$PID_FILE"
echo "[INFO] 前端静态服务已停止"
