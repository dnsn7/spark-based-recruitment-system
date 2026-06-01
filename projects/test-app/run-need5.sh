#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
RUN_DIR="$ROOT_DIR/.run"
LOG_DIR="$ROOT_DIR/logs"
CLASSPATH_FILE="$RUN_DIR/classpath.txt"
PID_FILE="$RUN_DIR/sparktest_need5.pid"
LOG_FILE="$LOG_DIR/sparktest_need5.log"
KAFKA_GROUP="sparkStreaming-need5"

mkdir -p "$RUN_DIR" "$LOG_DIR"

is_pid_running() {
  if [[ ! -f "$PID_FILE" ]]; then
    return 1
  fi
  local pid
  pid="$(cat "$PID_FILE")"
  [[ -n "$pid" ]] && kill -0 "$pid" >/dev/null 2>&1
}

if is_pid_running; then
  echo "[INFO] need5 已在运行，PID=$(cat "$PID_FILE")"
  exit 0
fi

if [[ -x "/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home/bin/java" ]] && [[ -x "/opt/homebrew/opt/kafka/bin/kafka-consumer-groups" ]]; then
  echo "[INFO] 重置 $KAFKA_GROUP 的 Kafka offset 到最早位置"
  env JAVA_HOME="/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home" \
    PATH="/opt/homebrew/opt/openjdk/bin:$PATH" \
    /opt/homebrew/opt/kafka/bin/kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --group "$KAFKA_GROUP" \
    --topic spark \
    --reset-offsets \
    --to-earliest \
    --execute >/dev/null 2>&1 || true
fi

echo "[INFO] 编译项目并生成运行时 classpath"
(
  cd "$ROOT_DIR"
  mvn -q -DskipTests compile dependency:build-classpath -Dmdep.outputFile="$CLASSPATH_FILE"
)

APP_CLASSPATH="target/classes:$(cat "$CLASSPATH_FILE")"

echo "[INFO] 启动 sparktest.need5"
nohup java -cp "$APP_CLASSPATH" sparktest.need5 >"$LOG_FILE" 2>&1 &
echo $! > "$PID_FILE"

sleep 3

if ! kill -0 "$(cat "$PID_FILE")" >/dev/null 2>&1; then
  echo "[ERROR] need5 启动失败，日志如下:"
  sed -n '1,120p' "$LOG_FILE"
  exit 1
fi

echo "[INFO] need5 已启动"
echo "[INFO] PID: $(cat "$PID_FILE")"
echo "[INFO] 日志: $LOG_FILE"
echo "[INFO] 停止命令: $ROOT_DIR/stop-need5.sh"
