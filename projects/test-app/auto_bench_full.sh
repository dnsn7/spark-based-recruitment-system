#!/usr/bin/env bash
set -euo pipefail

ROOT="/spark代码查看/projects/test-app"
KAFKA_SRC="$ROOT/src/main/java/Kafka.java"
LOG_DIR="$ROOT/logs"
KAFKA_LOG="$LOG_DIR/kafka-producer.log"
AUTO_LOG="$LOG_DIR/auto-bench-full.log"

if [[ $# -lt 1 ]]; then
  echo "用法: $0 <W> [TIMEOUT_MINUTES]"
  echo "示例: $0 20   # 20w"
  echo "示例: $0 50   # 50w"
  echo "示例: $0 100  # 100w"
  echo "示例: $0 100 45   # 100w，超时45分钟"
  echo "示例: $0 100 0    # 100w，不设超时（一直等）"
  exit 1
fi

W="$1"
if ! [[ "$W" =~ ^[0-9]+$ ]]; then
  echo "[ERROR] W 必须是数字，例如 20 / 50 / 100"
  exit 1
fi

EXPECTED=$((W * 10000))
TIMEOUT_MINUTES="${2:-0}"
if ! [[ "$TIMEOUT_MINUTES" =~ ^[0-9]+$ ]]; then
  echo "[ERROR] TIMEOUT_MINUTES 必须是数字，例如 0 / 30 / 45"
  exit 1
fi

mkdir -p "$LOG_DIR"
: > "$AUTO_LOG"

declare -A URLS
declare -A LABELS
declare -A DONE
declare -A COST
declare -A LOGS

URLS[age]="http://127.0.0.1:8081/api/agegood"
URLS[income]="http://127.0.0.1:8081/api/incomegood"
URLS[sex]="http://127.0.0.1:8081/api/sexgood"
URLS[province]="http://127.0.0.1:8081/api/province"
URLS[channel]="http://127.0.0.1:8081/api/channel"

LABELS[age]="各年龄使用产品情况"
LABELS[income]="各收入使用产品情况"
LABELS[sex]="性别使用产品情况"
LABELS[province]="各月各省活跃度"
LABELS[channel]="各月各渠道新增用户"

LOGS[age]="$LOG_DIR/sparktest_need1_1.log"
LOGS[income]="$LOG_DIR/sparktest_need1_2.log"
LOGS[sex]="$LOG_DIR/sparktest_need1_3.log"
LOGS[province]="$LOG_DIR/sparktest_need2.log"
LOGS[channel]="$LOG_DIR/sparktest_need3.log"

now_ms() {
  date +%s%3N
}

is_ready() {
  local body="$1"
  local s
  s="$(printf '%s' "$body" | tr -d '\r\n\t ')"
  [[ -n "$s" && "$s" != "[]" && "$s" != "{}" ]]
}

echo "[FULL] 目标数据量: ${W}w (${EXPECTED})" | tee -a "$AUTO_LOG"
echo "[FULL] 修改 Kafka.java INPUT_DATA_W=${W}" | tee -a "$AUTO_LOG"
sed -i "s/private static final int INPUT_DATA_W = [0-9]\+;/private static final int INPUT_DATA_W = ${W};/" "$KAFKA_SRC"

echo "[FULL] 重启服务..." | tee -a "$AUTO_LOG"
cd "$ROOT"
./stop-frontend.sh >/dev/null 2>&1 || true
./stop-all.sh >/dev/null 2>&1 || true
: > "$KAFKA_LOG"
for f in "${LOGS[age]}" "${LOGS[income]}" "${LOGS[sex]}" "${LOGS[province]}" "${LOGS[channel]}"; do
  : > "$f"
done
./start-all.sh
./start-frontend.sh

START_MS="$(now_ms)"
if (( TIMEOUT_MINUTES == 0 )); then
  TIMEOUT_MS=0
  echo "[FULL] 超时策略: 不设超时，直到全部完成" | tee -a "$AUTO_LOG"
else
  TIMEOUT_MS=$((TIMEOUT_MINUTES * 60 * 1000))
  echo "[FULL] 超时策略: ${TIMEOUT_MINUTES} 分钟" | tee -a "$AUTO_LOG"
fi

echo "[FULL] 等待 Kafka producer 完成发送..." | tee -a "$AUTO_LOG"
while true; do
  now="$(now_ms)"
  elapsed=$((now - START_MS))
  if (( TIMEOUT_MS > 0 && elapsed > TIMEOUT_MS )); then
    echo "[FULL][ERROR] 等待 Kafka 完成超时" | tee -a "$AUTO_LOG"
    exit 1
  fi
  if grep -F "[BENCH] Kafka producer finished, sentRecords=${EXPECTED}" "$KAFKA_LOG" >/dev/null 2>&1; then
    echo "[FULL] Kafka 完成发送: sentRecords=${EXPECTED}" | tee -a "$AUTO_LOG"
    break
  fi
  sleep 1
done

POLL_SEC=2

for k in age income sex province channel; do
  DONE[$k]=0
  COST[$k]=-1
done

module_log_ready() {
  local key="$1"
  local f="${LOGS[$key]}"
  if [[ ! -f "$f" ]]; then
    return 1
  fi
  grep -E "所有 Kafka 数据已消费完毕|接收完 Kafka 所有数据的总时间" "$f" >/dev/null 2>&1
}

echo "[FULL] 开始按模块检测“任务完成标记 + 接口可用”..." | tee -a "$AUTO_LOG"
while true; do
  now="$(now_ms)"
  elapsed=$((now - START_MS))
  if (( TIMEOUT_MS > 0 && elapsed > TIMEOUT_MS )); then
    echo "[FULL][WARN] 模块检测超时" | tee -a "$AUTO_LOG"
    break
  fi

  all_done=1
  for k in age income sex province channel; do
    if (( DONE[$k] == 1 )); then
      continue
    fi
    all_done=0
    if ! module_log_ready "$k"; then
      continue
    fi
    body="$(curl -s --max-time 3 "${URLS[$k]}" 2>/dev/null || true)"
    if is_ready "$body"; then
      DONE[$k]=1
      COST[$k]=$elapsed
      echo "[AUTO_PERF_FULL] module=${LABELS[$k]}, elapsedMs=$elapsed, source=module_log+api_ready" | tee -a "$AUTO_LOG"
    fi
  done

  if (( all_done == 1 )); then
    break
  fi
  sleep "$POLL_SEC"
done

echo "================= AUTO FULL SUMMARY =================" | tee -a "$AUTO_LOG"
grep -F "[BENCH] INPUT_DATA_W=${W}, MAX_RECORDS=${EXPECTED}" "$KAFKA_LOG" | tail -n 1 | tee -a "$AUTO_LOG" || true
grep -F "[BENCH] Kafka producer finished, sentRecords=${EXPECTED}" "$KAFKA_LOG" | tail -n 1 | tee -a "$AUTO_LOG" || true
for k in age income sex province channel; do
  if (( COST[$k] >= 0 )); then
    sec=$(awk -v ms="${COST[$k]}" 'BEGIN{printf "%.3f", ms/1000.0}')
    echo "${LABELS[$k]} | ${COST[$k]} ms | ${sec} s" | tee -a "$AUTO_LOG"
  else
    echo "${LABELS[$k]} | (未在超时前就绪)" | tee -a "$AUTO_LOG"
  fi
done
echo "====================================================" | tee -a "$AUTO_LOG"

echo "[FULL] 完成，结果文件: $AUTO_LOG"
