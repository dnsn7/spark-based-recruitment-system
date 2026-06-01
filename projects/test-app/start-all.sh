#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
RUN_DIR="$ROOT_DIR/.run"
LOG_DIR="$ROOT_DIR/logs"
CLASSPATH_FILE="$RUN_DIR/classpath.txt"
APP_PROPS="$ROOT_DIR/src/main/resources/app.properties"
INIT_SQL="$ROOT_DIR/src/main/resources/init.sql"

mkdir -p "$RUN_DIR" "$LOG_DIR"

read_prop() {
  local key="$1"
  local default_value="${2:-}"
  if [[ -f "$APP_PROPS" ]]; then
    local value
    value="$(awk -F= -v target="$key" '$1 == target {sub(/^[ \t]+/, "", $2); print $2}' "$APP_PROPS" | tail -n 1)"
    if [[ -n "${value:-}" ]]; then
      printf '%s\n' "$value"
      return 0
    fi
  fi
  printf '%s\n' "$default_value"
}

get_config() {
  local env_name="$1"
  local prop_key="$2"
  local default_value="${3:-}"
  local env_value="${!env_name:-}"
  if [[ -n "$env_value" ]]; then
    printf '%s\n' "$env_value"
    return 0
  fi
  read_prop "$prop_key" "$default_value"
}

is_port_listening() {
  local port="$1"
  if command -v lsof >/dev/null 2>&1; then
    lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1
  elif command -v ss >/dev/null 2>&1; then
    ss -nl | grep -q ":$port "
  elif command -v netstat >/dev/null 2>&1; then
    netstat -nl | grep -q ":$port "
  else
    # 最后的兜底方案：尝试通过读取 /proc/net/tcp 确认
    local port_hex
    port_hex=$(printf "%04X" "$port")
    grep -q ":$port_hex" /proc/net/tcp
  fi
}

start_brew_service_if_needed() {
  local port="$1"
  local service_name="$2"
  if is_port_listening "$port"; then
    echo "[INFO] $service_name 已在监听 $port，无需额外启动"
    return 0
  fi

  if command -v brew >/dev/null 2>&1; then
    echo "[INFO] $service_name 未监听 $port，尝试通过 Homebrew 启动"
    brew services start "$service_name" >/dev/null 2>&1 || true
    sleep 3
  fi

  if ! is_port_listening "$port"; then
    echo "[ERROR] $service_name 未监听端口 $port。"
    echo "[HINT] 请确保 $service_name 服务已手动启动并在 $port 端口运行。"
    echo "[HINT] 在 Linux 下，您可以使用 'ps -ef | grep $service_name' 检查进程，或 'ss -nltp' 检查端口。"
    exit 1
  fi
}

check_hadoop_env() {
  echo "[INFO] 检查 Hadoop 环境"
  echo "HADOOP_HOME=${HADOOP_HOME:-}"
  if command -v hadoop >/dev/null 2>&1; then
    hadoop version 2>/dev/null | sed -n '1,3p'
  else
    echo "[WARN] 未找到 hadoop 命令，当前主链路仍可运行，但 HDFS/Hadoop 相关功能不可用"
  fi
}

detect_kafka_java_home() {
  if [[ -n "${KAFKA_JAVA_HOME:-}" ]]; then
    printf '%s\n' "$KAFKA_JAVA_HOME"
    return 0
  fi
  if [[ -x "/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home/bin/java" ]]; then
    printf '%s\n' "/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home"
    return 0
  fi
  if [[ -n "${JAVA_HOME:-}" ]]; then
    printf '%s\n' "$JAVA_HOME"
    return 0
  fi
  return 1
}

ensure_kafka_topic() {
  local kafka_java_home
  kafka_java_home="$(detect_kafka_java_home)"
  local kafka_bin=""

  if [[ -n "${KAFKA_HOME:-}" && -x "${KAFKA_HOME}/bin/kafka-topics.sh" ]]; then
    kafka_bin="${KAFKA_HOME}/bin/kafka-topics.sh"
  elif [[ -x "/export/server/kafka/bin/kafka-topics.sh" ]]; then
    kafka_bin="/export/server/kafka/bin/kafka-topics.sh"
  elif command -v kafka-topics.sh >/dev/null 2>&1; then
    kafka_bin="$(command -v kafka-topics.sh)"
  elif command -v kafka-topics >/dev/null 2>&1; then
    kafka_bin="$(command -v kafka-topics)"
  fi

  if [[ -z "$kafka_bin" || ! -x "$kafka_bin" ]]; then
    echo "[ERROR] 找不到 kafka-topics 命令"
    exit 1
  fi

  echo "[INFO] 使用 kafka-topics 工具: $kafka_bin"
  echo "[INFO] 检查 Kafka topic 是否存在: $KAFKA_TOPIC"
  if env JAVA_HOME="$kafka_java_home" PATH="${kafka_java_home}/bin:$PATH" \
     "$kafka_bin" --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --list | grep -Fxq "$KAFKA_TOPIC"; then
    echo "[INFO] Kafka topic 已存在: $KAFKA_TOPIC"
    return 0
  fi

  echo "[INFO] 创建 Kafka topic: $KAFKA_TOPIC"
  if env JAVA_HOME="$kafka_java_home" PATH="${kafka_java_home}/bin:$PATH" \
     "$kafka_bin" --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
     --create --topic "$KAFKA_TOPIC" --partitions 1 --replication-factor 1 >/dev/null 2>&1; then
    echo "[INFO] 已创建 Kafka topic: $KAFKA_TOPIC"
  else
    echo "[WARN] 创建 Kafka topic 时出现告警，验证是否已创建"
    if env JAVA_HOME="$kafka_java_home" PATH="${kafka_java_home}/bin:$PATH" \
       "$kafka_bin" --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --list | grep -Fxq "$KAFKA_TOPIC"; then
      echo "[INFO] Kafka topic 已存在: $KAFKA_TOPIC"
    else
      echo "[ERROR] 无法创建 Kafka topic: $KAFKA_TOPIC"
      exit 1
    fi
  fi
}

parse_mysql_url() {
  local no_prefix="${MYSQL_URL#jdbc:mysql://}"
  MYSQL_HOSTPORT="${no_prefix%%/*}"
  MYSQL_DATABASE="${no_prefix#*/}"
  MYSQL_DATABASE="${MYSQL_DATABASE%%\?*}"
  MYSQL_HOST="${MYSQL_HOSTPORT%%:*}"
  MYSQL_PORT="${MYSQL_HOSTPORT##*:}"
  if [[ "$MYSQL_HOST" == "$MYSQL_PORT" ]]; then
    MYSQL_PORT="3306"
  fi
}

init_database() {
  parse_mysql_url
  if ! command -v mysql >/dev/null 2>&1; then
    echo "[ERROR] 找不到 mysql 命令"
    exit 1
  fi

  echo "[INFO] 初始化数据库: $MYSQL_DATABASE"
  MYSQL_PWD="$MYSQL_PASSWORD" mysql \
    --force \
    --host="$MYSQL_HOST" \
    --port="$MYSQL_PORT" \
    --user="$MYSQL_USER" \
    < "$INIT_SQL"
}

build_runtime_classpath() {
  echo "[INFO] 编译项目并生成运行时 classpath"
  if ! command -v mvn >/dev/null 2>&1; then
    echo "[ERROR] 未找到 mvn 命令 (Maven 未安装或 PATH 未配置)"
    echo "[HINT] 请安装或配置 Maven，例如："
    echo "       yum install -y maven   或   apt-get install -y maven"
    echo "       或将已有 Maven 加入 PATH，例如："
    echo "       export MAVEN_HOME=/export/server/maven"
    echo "       export PATH=\$MAVEN_HOME/bin:\$PATH"
    exit 1
  fi
  (
    cd "$ROOT_DIR"
    mvn -q -DskipTests compile dependency:build-classpath -Dmdep.outputFile="$CLASSPATH_FILE"
  )
  APP_CLASSPATH="target/classes:$(cat "$CLASSPATH_FILE")"
}

is_pid_running() {
  local pid_file="$1"
  if [[ ! -f "$pid_file" ]]; then
    return 1
  fi
  local pid
  pid="$(cat "$pid_file")"
  [[ -n "$pid" ]] && kill -0 "$pid" >/dev/null 2>&1
}

start_java_process() {
  local name="$1"
  local main_class="$2"
  local pid_file="$RUN_DIR/${name}.pid"
  local log_file="$LOG_DIR/${name}.log"

  if is_pid_running "$pid_file"; then
    echo "[INFO] $name 已在运行，跳过"
    return 0
  fi

  echo "[INFO] 启动 $name -> $main_class"
  nohup java -cp "$APP_CLASSPATH" "$main_class" >"$log_file" 2>&1 &
  echo $! > "$pid_file"
  sleep 2
  if ! kill -0 "$(cat "$pid_file")" >/dev/null 2>&1; then
    echo "[ERROR] $name 启动后立即退出，日志如下:"
    sed -n '1,120p' "$log_file"
    exit 1
  fi
}

verify_http_service() {
  local port="$1"
  local name="$2"
  if ! is_port_listening "$port"; then
    echo "[ERROR] $name 未监听端口 $port"
    exit 1
  fi
}

KAFKA_BOOTSTRAP_SERVERS="$(get_config KAFKA_BOOTSTRAP_SERVERS kafka.bootstrap.servers localhost:9092)"
KAFKA_TOPIC="$(get_config KAFKA_TOPIC kafka.topic spark)"
MYSQL_URL="$(get_config MYSQL_URL mysql.url jdbc:mysql://localhost:3306/spark)"
MYSQL_USER="$(get_config MYSQL_USER mysql.user root)"
MYSQL_PASSWORD="$(get_config MYSQL_PASSWORD mysql.password '')"
APP_JOBS="${APP_JOBS:-sparktest.need1_1 sparktest.need1_2 sparktest.need1_3 sparktest.need2 sparktest.need3 sparktest.need4}"

check_hadoop_env
start_brew_service_if_needed 3306 mysql
start_brew_service_if_needed 9092 kafka
ensure_kafka_topic
init_database
build_runtime_classpath

start_java_process "hive-http-server" "LinkDataBase.HiveHttpServer"
start_java_process "mysql-http-server" "LinkDataBase.MySQLHttpServer"
verify_http_service 8081 "HiveHttpServer"
verify_http_service 8082 "MySQLHttpServer"

for job in $APP_JOBS; do
  start_java_process "$(basename "${job//./_}")" "$job"
done

echo "[INFO] 等待 Spark Streaming 消费者完成初始化"
sleep 8

start_java_process "kafka-producer" "Kafka"

echo "[INFO] 全部任务已启动"
echo "[INFO] 日志目录: $LOG_DIR"
echo "[INFO] 停止命令: $ROOT_DIR/stop-all.sh"

