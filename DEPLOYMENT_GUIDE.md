# 安装运行部署指南

本文基于当前仓库中的现有代码整理，目标是帮助你把项目跑起来，并说明它在本地模式和完整集群模式下分别应该怎么部署。

## 1. 项目说明

这个是一个“银行客户数据实时分析与可视化”实验项目，核心链路如下：

1. 从 CSV 数据文件读取银行客户数据
2. 将数据写入 Kafka 主题
3. 由 Spark Streaming 消费 Kafka 数据并计算分析指标
4. 将结果写入 MySQL
5. 通过 Java 内置 HTTP Server 暴露查询接口
6. 用 HTML + ECharts 页面展示结果

当前最主要的项目在：

- `projects/test-app`

辅助/早期实验项目在：

- `projects/spark-app`

数据目录在：

- `data/bank-csv`

## 2. 代码中已经写死的依赖关系

从代码来看，项目依赖以下组件：

- Java 8 或 11
- Maven 3.9+
- MySQL 8.x
- Kafka 3.x
- Spark 3.5.3
- Hadoop / HDFS
- 可选 HiveServer2

仓库当前代码里出现了以下固定地址，需要按你的环境修改：

- Spark Master: `spark://192.168.134.110:7077`
- HDFS: `hdfs://192.168.134.110:9000`
- Hive: `jdbc:hive2://192.168.134.110:10000/test`
- Kafka: `192.168.134.111:9092,192.168.134.112:9092,192.168.134.113:9092`
- MySQL:
  - 有的类写的是 `jdbc:mysql://192.168.134.1:3306/spark`

这意味着：

- 如果你不改代码，必须准备和作者原环境非常接近的集群
- 如果你在自己电脑上运行，建议优先改成 `localhost` 或你的实际 IP

## 3. 推荐的两种部署方式

### 方案 A：本地最小可运行方案

适合先验证页面、接口、MySQL 落库逻辑。

需要准备：

- 本机 MySQL
- 本机 Kafka
- 本机 Java 和 Maven

这套方案里可以先不启 Hive 和 HDFS，也可以先不启远程 Spark 集群，先运行使用 `local[*]` 的类。

### 方案 B：完整实验环境方案

适合完全按原作者思路部署。

需要准备：

- 一台 Spark Master / Driver 节点
- HDFS
- Kafka 集群
- MySQL
- 可选 HiveServer2

这套方案需要你把代码中的 IP 地址全部改成你的集群地址。

## 4. 当前已确认的启动入口

### 4.1 分析任务入口

主要在 `projects/test-app/src/main/java/sparktest/`：

- `need1_1`：按年龄段和月份统计产品使用情况
- `need1_2`：按收入段统计产品情况
- `need1_3`：按性别统计产品情况
- `need2`：按省份统计活跃客户
- `need3`：按渠道统计活跃度与收入
- `need4`：生成个体推荐或客户-产品关联数据
- `need5`：部分集群模式实验

说明：

- 这些类大多都会从 Kafka 消费 `spark` 主题
- 其中多处使用 `local[*]`，因此可以先在本机验证

### 4.2 Kafka 数据生产入口

- `projects/test-app/src/main/java/Kafka.java`

作用：

- 读取一批 `bank*.csv`
- 逐行写入 Kafka 主题 `spark`

### 4.3 后端接口入口

- `projects/test-app/src/main/java/LinkDataBase/HiveHttpServer.java`
  - 监听 `8081`
  - 提供 `/api/data`、`/api/channel`、`/api/agegood`、`/api/province`、`/api/sexgood`、`/api/incomegood`

- `projects/test-app/src/main/java/LinkDataBase/MySQLHttpServer.java`
  - 监听 `8082`
  - 提供 `/api/queryById`、`/api/queryByAge`

### 4.4 前端页面

主要入口：

- `projects/test-app/login.html`
- `projects/test-app/bankweb.html`

访问流程：

1. 打开 `login.html`
2. 点击登录后跳转到 `bankweb.html`
3. 页面再调用本地 `8081` 和 `8082` 接口加载图表和查询结果

## 5. 本地环境准备

## 5.1 安装 Java

建议使用：

- JDK 8
- 或 JDK 11

项目当前 `pom.xml` 使用的是 Java 8 编译参数，但我本机查看到 Java 11 也能用于 Maven 构建环境检查。

验证命令：

```bash
java -version
```

## 5.2 安装 Maven

验证命令：

```bash
mvn -version
```

## 5.3 安装 MySQL

建议版本：

- MySQL 8.x

创建数据库：

```sql
CREATE DATABASE IF NOT EXISTS spark DEFAULT CHARACTER SET utf8mb4;
```

## 5.4 安装 Kafka

建议本地先用单机 Kafka。

至少确保：

- Kafka broker 已启动
- 能创建主题 `spark`

示例：

```bash
kafka-topics.sh --create \
  --topic spark \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

## 5.5 可选安装 Spark / Hadoop / Hive

如果你只是想先把页面和本地分析跑通：

- Spark 可以先只依赖项目中的本地模式
- HDFS / Hive 可以暂时不启

如果你要跑 `spark://...`、`hdfs://...`、`jdbc:hive2://...` 这些类，则必须部署对应服务。

## 6. 必须先改的配置

这是当前仓库最关键的一步。

### 6.1 修改 Kafka 地址

需要把下列代码里的 Kafka 地址改成你自己的：

- `projects/test-app/src/main/java/Kafka.java`
- `projects/test-app/src/main/java/sparktest/*.java`
- `projects/test-app/src/main/java/study/*.java`

把：

```java
192.168.134.111:9092,192.168.134.112:9092,192.168.134.113:9092
```

改成例如：

```java
localhost:9092
```

### 6.2 修改 MySQL 地址

需要统一以下几类文件中的数据库连接：

- `projects/test-app/src/main/java/sparktest/MySQLDBUtils.java`
- `projects/test-app/src/main/java/LinkDataBase/HiveQuery.java`
- `projects/test-app/src/main/java/LinkDataBase/MySqlQuery.java`
- `projects/test-app/src/main/java/study/insert.java`

建议统一改成：

```java
jdbc:mysql://localhost:3306/spark
```

并确认用户名密码与你本地 MySQL 一致。

### 6.3 修改 CSV 路径

`projects/test-app/src/main/java/Kafka.java` 目前写的是 Windows 绝对路径。

建议改成当前仓库里的相对路径，例如：

```java
data/bank-csv/bank1.csv
```

更稳妥的做法是：

- 用 `Paths.get(...)`
- 或通过程序读取 `data/bank-csv` 目录下全部 `bank*.csv`

### 6.4 按需修改 Spark / HDFS / Hive 地址

如果你要跑以下类，就需要改集群地址：

- `projects/test-app/src/main/java/brief.java`
- `projects/test-app/src/main/java/test.java`
- `projects/test-app/src/main/java/demotest.java`
- `projects/spark-app/src/main/java/*.java` 中的大部分实验类

## 7. 数据库初始化

仓库里没有完整的 SQL 初始化脚本，但根据现有代码，至少需要以下表。

你可以先执行下面这份“最小可运行建表 SQL”：

```sql
USE spark;

CREATE TABLE IF NOT EXISTS risk (
  customer_id VARCHAR(64) PRIMARY KEY,
  age INT,
  income DOUBLE,
  activity INT,
  has_loan_service BOOLEAN,
  has_credit_card BOOLEAN,
  risk_level VARCHAR(32)
);

CREATE TABLE IF NOT EXISTS agegood (
  age VARCHAR(32),
  mouth INT,
  savingsCount INT,
  loansCount INT,
  investmentsCount INT,
  paymentsCount INT,
  othersCount INT,
  PRIMARY KEY (age, mouth)
);

CREATE TABLE IF NOT EXISTS incomegood (
  income VARCHAR(32),
  mouth INT,
  savingsCount INT,
  loansCount INT,
  investmentsCount INT,
  paymentsCount INT,
  othersCount INT,
  PRIMARY KEY (income, mouth)
);

CREATE TABLE IF NOT EXISTS sexgood (
  sex VARCHAR(16),
  mouth INT,
  savingsCount INT,
  loansCount INT,
  investmentsCount INT,
  paymentsCount INT,
  othersCount INT,
  PRIMARY KEY (sex, mouth)
);

CREATE TABLE IF NOT EXISTS province (
  province VARCHAR(64),
  mouth INT,
  activeCount INT,
  PRIMARY KEY (province, mouth)
);

CREATE TABLE IF NOT EXISTS channel (
  channel VARCHAR(64),
  mouth INT,
  activity INT,
  income DOUBLE,
  PRIMARY KEY (channel, mouth)
);

CREATE TABLE IF NOT EXISTS need4 (
  customer_id VARCHAR(64) PRIMARY KEY,
  sale TEXT
);

CREATE TABLE IF NOT EXISTS test (
  column1 VARCHAR(64),
  column2 VARCHAR(64)
);
```

说明：

- 这里的 `mouth` 是代码中的原始字段名，实际语义应为 `month`
- 为了兼容现有代码，建表时保持 `mouth`

## 8. 编译项目

进入主项目目录：

```bash
cd /Users/zhaoruizhe/Desktop/project/T/spark代码查看/projects/test-app
```

编译：

```bash
mvn clean package -DskipTests
```

如果你只想快速编译不打包：

```bash
mvn clean compile
```

## 9. 本地最小运行步骤

这是最推荐的首次启动顺序。

### 第一步：启动 MySQL

确认数据库 `spark` 已创建，并执行了第 7 节的建表 SQL。

### 第二步：启动 Kafka

确保本地 `localhost:9092` 可用，并创建主题 `spark`。

### 第三步：修改代码中的连接信息

至少改这些：

- Kafka 地址
- MySQL 地址
- `Kafka.java` 里的 CSV 文件路径

### 第四步：编译

```bash
cd /Users/zhaoruizhe/Desktop/project/T/spark代码查看/projects/test-app
mvn clean compile
```

### 第五步：先运行分析任务

推荐至少运行下面这几类：

- `sparktest.need1_1`
- `sparktest.need1_2`
- `sparktest.need1_3`
- `sparktest.need2`
- `sparktest.need3`
- `sparktest.need4`

如果你使用 IDE：

- 直接右键运行这些 `main` 方法

如果你用 Maven + `exec` 插件方式，需要你自己再补运行配置；当前 `pom.xml` 没有现成的 `exec-maven-plugin`。

### 第六步：运行 Kafka 数据写入程序

运行：

- `Kafka.java`

作用：

- 把 CSV 数据逐行写入 `spark` 主题
- Spark Streaming 任务会开始消费并向 MySQL 写入分析结果

### 第七步：启动接口服务

分别启动：

- `LinkDataBase.HiveHttpServer`
- `LinkDataBase.MySQLHttpServer`

启动后端口应该是：

- `8081`
- `8082`

### 第八步：打开前端页面

直接在浏览器打开：

- `projects/test-app/login.html`

点击登录后会进入：

- `projects/test-app/bankweb.html`

页面将访问：

- `http://localhost:8081/api/data`
- `http://localhost:8081/api/channel`
- `http://localhost:8081/api/agegood`
- `http://localhost:8081/api/province`
- `http://localhost:8081/api/sexgood`
- `http://localhost:8081/api/incomegood`
- `http://localhost:8082/api/queryById`
- `http://localhost:8082/api/queryByAge`

## 10. 完整集群部署步骤

如果你想按作者原思路部署到完整实验环境，可以按下面顺序：

### 10.1 部署 Hadoop / HDFS

至少保证：

- NameNode 正常
- DataNode 正常
- `hdfs://你的地址:9000` 可访问

### 10.2 部署 Spark

至少保证：

- Spark Master 正常
- Worker 正常
- `spark://你的地址:7077` 可访问

### 10.3 部署 Kafka

至少保证：

- broker 正常
- topic `spark` 已创建

### 10.4 部署 MySQL

至少保证：

- 数据库 `spark` 已建好
- 所有业务表已创建

### 10.5 可选部署 HiveServer2

如果你要运行使用 `jdbc:hive2://...` 的类，需要：

- Hive Metastore
- HiveServer2
- 对应的库 `test`

### 10.6 修改代码中的所有固定地址

包括：

- Spark 地址
- HDFS 地址
- Hive 地址
- Kafka 地址
- MySQL 地址

### 10.7 打包

```bash
cd /Users/zhaoruizhe/Desktop/project/T/spark代码查看/projects/test-app
mvn clean package -DskipTests
```

### 10.8 提交 Spark 作业

当前项目没有统一的提交脚本，所以建议：

- 在 IDE 中直接运行主类验证逻辑
- 或自行使用 `spark-submit` 指定主类

示例结构如下：

```bash
spark-submit \
  --class sparktest.need1_1 \
  target/Test-1.0-SNAPSHOT-jar-with-dependencies.jar
```

注意：

- 是否能直接这样提交，取决于你的打包产物里是否已经包含所需依赖
- 你可能需要根据实际产物文件名调整

## 11. 接口与页面对应关系

前端页面 `bankweb.html` 对应后端接口关系如下：

- 风险数据图表：`/api/data`
- 渠道图表：`/api/channel`
- 年龄段产品图表：`/api/agegood`
- 地区活跃图表：`/api/province`
- 性别产品图表：`/api/sexgood`
- 收入段产品图表：`/api/incomegood`
- 根据客户 ID 推荐产品：`/api/queryById`
- 根据年龄推荐产品：`/api/queryByAge`

## 12. 常见问题

### 12.1 页面打开了但没有数据

优先检查：

1. `8081` 和 `8082` 服务是否启动
2. MySQL 表里是否已经有数据
3. Spark Streaming 分析任务是否真的在消费 Kafka
4. Kafka 主题 `spark` 是否有消息

### 12.2 Kafka 程序读不到 CSV

原因通常是：

- `Kafka.java` 里还是旧的 Windows 路径

解决：

- 改成当前仓库里的真实路径

### 12.3 MySQL 连接失败

原因通常是：

- 有的类写 `localhost`
- 有的类写 `192.168.134.1`
- 用户名密码不一致

解决：

- 把所有数据库连接字符串统一

### 12.4 Spark 作业启动后一直没结果

优先检查：

1. 运行的类是否使用 `local[*]`
2. 如果不是本地模式，Spark Master 是否可达
3. Kafka 地址是否正确
4. 消费的主题是否为 `spark`
5. 代码里是否因为字段索引与 CSV 不匹配而抛异常

### 12.5 前端 `region.html` 无法正常工作

这是代码现状问题。

原因：

- 页面调用的是 `/api/queryByName`
- 但当前后端 `MySQLHttpServer` 没有这个接口

所以：

- `region.html` 目前不能直接正常使用
- 主页面还是以 `login.html -> bankweb.html` 为准

## 13. 建议的实际运行顺序

如果你要最快看到效果，建议按这个顺序：

1. 启动 MySQL
2. 创建数据库和表
3. 启动 Kafka
4. 把代码里的 Kafka / MySQL / CSV 路径改成你自己的
5. 编译 `projects/test-app`
6. 运行 `sparktest.need1_1` 到 `need4` 中你需要的分析任务
7. 运行 `Kafka.java` 推数据
8. 启动 `LinkDataBase.HiveHttpServer`
9. 启动 `LinkDataBase.MySQLHttpServer`
10. 浏览器打开 `projects/test-app/login.html`

## 14. 当前仓库的已知缺陷

这些不是部署步骤，但你需要提前知道：

- 没有完整初始化 SQL
- 大量连接地址写死在源码里
- `Kafka.java` 使用旧的 Windows 绝对路径
- 不同类里 MySQL 地址不统一
- `region.html` 调用了不存在的接口
- 有些类依赖 Hive / HDFS / Spark 集群，有些类是本地模式，运行前需要分清
- 项目缺少统一的一键启动脚本

## 15. 我建议你下一步怎么做

如果你想真正把它稳定跑起来，建议按这个节奏继续：

1. 先统一所有连接配置
2. 给项目补一个标准 `init.sql`
3. 把 `Kafka.java` 改成读取 `data/bank-csv`
4. 增加一个统一的启动说明或脚本
5. 再去处理集群部署

如果需要，我下一步可以继续直接帮你做这几件事中的任意一项：

- 补一份可直接执行的 `init.sql`
- 把所有硬编码地址统一改成配置文件
- 把 `Kafka.java` 改成读取现在整理后的数据目录
- 写一个“一键本地启动”脚本
