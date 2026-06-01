# 银行客户数据分析与可视化项目

## 项目概览

这个仓库当前保留的是一条清晰的主链路：

1. 从 `data/bank-csv` 读取银行客户 CSV 数据
2. 用 Kafka 生产者把数据写入 Kafka 主题
3. Spark Streaming 消费 Kafka 并计算统计指标
4. 将结果写入 MySQL
5. 通过 Java 内置 HTTP Server 提供查询接口
6. 用静态 HTML + ECharts 展示结果

为了保持目录整洁，仓库里原有的大量实验类、测试入口和辅助源码已经清理掉。目前建议只围绕 `projects/test-app` 使用和部署。

## 当前目录结构

```text
spark代码查看/
├── data/
│   └── bank-csv/                  # 银行客户 CSV 数据集
├── projects/
│   └── test-app/                  # 主工程
├── DEPLOYMENT_GUIDE.md            # 旧部署说明，部分内容已过时
└── README.md                      # 当前主说明文档
```

## 主工程结构

`projects/test-app` 是当前唯一保留的主工程，关键组成如下：

- 数据生产
  - `src/main/java/Kafka.java`
  - 从本地 CSV 读取数据并发送到 Kafka

- 流式分析
  - `src/main/java/sparktest/need1_1.java`
  - `src/main/java/sparktest/need1_2.java`
  - `src/main/java/sparktest/need1_3.java`
  - `src/main/java/sparktest/need2.java`
  - `src/main/java/sparktest/need3.java`
  - `src/main/java/sparktest/need4.java`
  - `src/main/java/sparktest/need5.java`

- 数据访问与接口
  - `src/main/java/sparktest/MySQLDBUtils.java`
  - `src/main/java/LinkDataBase/HiveQuery.java`
  - `src/main/java/LinkDataBase/MySqlQuery.java`
  - `src/main/java/LinkDataBase/HiveHttpServer.java`
  - `src/main/java/LinkDataBase/HiveHttpServerScheduler.java`
  - `src/main/java/LinkDataBase/MySQLHttpServer.java`

- 中心配置
  - `src/main/java/config/AppConfig.java`
  - `src/main/resources/app.properties`

- 页面
  - `login.html`
  - `bankweb.html`
  - `bankgood.html`
  - `region.html`

## 中心配置

主工程已经统一接入中心配置。

配置文件位置：

- `projects/test-app/src/main/resources/app.properties`
- `projects/test-app/src/main/resources/app.properties.example`
- `projects/test-app/src/main/resources/init.sql`

配置读取类：

- `projects/test-app/src/main/java/config/AppConfig.java`

公开仓库中提交的是脱敏模板文件：

- `projects/test-app/src/main/resources/app.properties.example`

本地运行前，请自行复制一份：

```bash
cp projects/test-app/src/main/resources/app.properties.example \
   projects/test-app/src/main/resources/app.properties
```

然后把你自己的数据库、Hive 和其他本地参数填入 `app.properties`。

模板配置项：

```properties
# Kafka
kafka.bootstrap.servers=localhost:9092
kafka.topic=spark

# Spark / Hive / MySQL
spark.master=local[*]
hive.jdbc.url=jdbc:hive2://localhost:10000/test
hive.user=your_hive_user
hive.password=your_hive_password
mysql.url=jdbc:mysql://localhost:3306/spark
mysql.user=your_mysql_user
mysql.password=your_mysql_password

# Data
data.csv.dir=../../data/bank-csv
data.csv.encoding=GBK

# HTTP
server.hive.port=8081
server.mysql.port=8082
```

配置优先级：

1. 环境变量
2. `app.properties`
3. `AppConfig` 默认值

可覆盖的环境变量：

- `KAFKA_BOOTSTRAP_SERVERS`
- `KAFKA_TOPIC`
- `SPARK_MASTER`
- `HIVE_JDBC_URL`
- `HIVE_USER`
- `HIVE_PASSWORD`
- `MYSQL_URL`
- `MYSQL_USER`
- `MYSQL_PASSWORD`
- `CSV_DATA_DIR`
- `CSV_ENCODING`
- `SERVER_HIVE_PORT`
- `SERVER_MYSQL_PORT`

## 环境要求

推荐按“本地最小可运行方案”部署。

必需组件：

- Java 11
- Maven 3.9+
- Kafka
- MySQL
- Spark

可选组件：

- HiveServer2
  - 仅在你要运行 Hive JDBC 相关代码时需要

- Hadoop / HDFS
  - 当前主链路不依赖

## macOS 本地建议

### Kafka

安装：

```bash
brew install kafka
```

启动：

```bash
brew services start kafka
```

检查端口：

```bash
lsof -nP -iTCP -sTCP:LISTEN | grep 9092
lsof -nP -iTCP -sTCP:LISTEN | grep 9093
```

创建项目所需 topic：

```bash
env JAVA_HOME=/opt/homebrew/opt/openjdk/libexec/openjdk.jdk/Contents/Home \
PATH=/opt/homebrew/opt/openjdk/bin:$PATH \
/opt/homebrew/opt/kafka/bin/kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic spark \
  --partitions 1 \
  --replication-factor 1
```

说明：

- Kafka 4.2 的命令工具需要更高版本 JDK
- 如果你终端默认还是 JDK 11，执行 Kafka CLI 时要临时指定新 JDK

### MySQL

启动：

```bash
brew services start mysql
```

创建数据库：

```sql
CREATE DATABASE IF NOT EXISTS spark DEFAULT CHARACTER SET utf8mb4;
```

也可以直接执行项目自带初始化脚本：

```bash
mysql -u你的用户名 -p < projects/test-app/src/main/resources/init.sql
```

然后修改你本地的：

- `projects/test-app/src/main/resources/app.properties`

至少确认：

- `mysql.url`
- `mysql.user`
- `mysql.password`

### Spark

当前默认配置是：

```properties
spark.master=local[*]
```

这适合本地调试。要迁移到集群时，只需要改这一项。

## 推荐启动顺序

1. 启动 MySQL
2. 启动 Kafka
3. 创建 Kafka 主题 `spark`
4. 修改 `app.properties`
5. 运行 `Kafka.java`，把 CSV 写入 Kafka
6. 运行一个或多个 `sparktest/need*.java`
7. 启动 `HiveHttpServer` 和 `MySQLHttpServer`
8. 打开 `login.html` 或 `bankweb.html`

如果你希望一键启动整条主链路，可以直接使用：

```bash
cd projects/test-app
./start-all.sh
```

停止命令：

```bash
cd projects/test-app
./stop-all.sh
```

`start-all.sh` 会自动完成：

- 检查 Hadoop 环境是否存在
- 确认 MySQL 和 Kafka 服务是否启动
- 确认 Kafka topic `spark` 存在
- 执行 `init.sql`
- 编译项目并构建运行时 classpath
- 启动两个 HTTP 服务
- 启动默认分析任务
- 最后启动 Kafka 数据生产者

默认会启动这些分析任务：

- `sparktest.need1_1`
- `sparktest.need1_2`
- `sparktest.need1_3`
- `sparktest.need2`
- `sparktest.need3`
- `sparktest.need4`

如果你只想启动部分任务，可以通过环境变量覆盖：

```bash
cd projects/test-app
APP_JOBS="sparktest.need1_1 sparktest.need2" ./start-all.sh
```

## 主要入口说明

### Kafka 生产者

文件：

- `projects/test-app/src/main/java/Kafka.java`

职责：

- 扫描 `data.csv.dir` 指定目录下的 `bank*.csv`
- 按 `data.csv.encoding` 读取
- 发往 `kafka.topic`

### Spark Streaming 任务

- `need1_1`
  - 年龄段 + 月份产品统计

- `need1_2`
  - 收入段 + 月份产品统计

- `need1_3`
  - 性别 + 月份产品统计

- `need2`
  - 省份活跃客户统计

- `need3`
  - 渠道活跃度与收入统计

- `need4`
  - 客户偏好 / 推荐相关数据

- `need5`
  - 偏集群和吞吐实验，通常不作为本地首选入口

### HTTP 服务

- `LinkDataBase.HiveHttpServer`
  - 图表数据接口

- `LinkDataBase.MySQLHttpServer`
  - 查询类接口

### 页面入口

- `projects/test-app/login.html`
- `projects/test-app/bankweb.html`

如果你希望用浏览器通过网址访问页面，而不是直接双击本地文件，可以启动静态页面服务：

```bash
cd projects/test-app
./start-frontend.sh
```

默认访问地址：

- `http://localhost:5500/bankweb.html`
- `http://localhost:5500/login.html`

停止命令：

```bash
cd projects/test-app
./stop-frontend.sh
```

## 迁移到其他电脑时怎么改

现在迁移部署时，优先只改这一份文件：

- `projects/test-app/src/main/resources/app.properties`

通常只需要改：

- Kafka 地址
- Spark master
- Hive JDBC 地址
- MySQL 地址和账号密码
- CSV 数据目录
- HTTP 端口

如果你不想改文件，也可以直接用环境变量覆盖。

## 编译

主工程编译命令：

```bash
cd projects/test-app
mvn -DskipTests compile
```

当前主工程已验证可以编译通过。

## 数据库初始化

项目自带一份主链路表结构初始化脚本：

- `projects/test-app/src/main/resources/init.sql`

该脚本会创建以下表：

- `risk`
- `agegood`
- `incomegood`
- `sexgood`
- `province`
- `channel`
- `need4`

这些表已经与当前保留的主链路代码对应：

- Spark 统计结果写入这些表
- HTTP 查询接口从这些表读取数据

## 已清理内容

以下内容已经从源码层移除：

- `projects/test-app` 下的实验类、测试入口、`study` 包
- `sparktest/test1` 到 `test7`
- `MainThreadRunner`
- 旧的 `projects/spark-app` 辅助实验工程源码

## 当前限制

- 这仍然不是标准 Spring Boot 架构
- HTTP 层仍是 JDK 自带 `HttpServer`
- `HiveQuery` 名称保留了历史命名，但当前主链路主要查 MySQL
- `need5` 仍偏实验性质
- `DEPLOYMENT_GUIDE.md` 有部分内容已经不再准确，应以本 README 为准
