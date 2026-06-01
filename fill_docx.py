import docx

doc = docx.Document(r'd:\LYB\spark代码查看\大数据分析-4-23.docx')

replacements = {
    44: '本项目需求来自于金融/银行业机构。\n系统主要实现以下功能：\n1. 通过Kafka实时获取业务系统的用户行为数据；\n2. 使用Spark Streaming和Spark Core对数据进行实时预处理和分析（如统计各年龄段在各月份的使用产品数量）；\n3. 将分析结果存储到MySQL和Hive中；\n4. 通过Web前端展示数据分析结果。',
    45: '',
    
    49: '计算机硬件：\n- 内存：[请在此处填写，例如：16GB]\n- 核数：[请在此处填写，例如：8核]\n- 硬盘：[请在此处填写，例如：500GB]\n- 网卡：[请在此处填写，例如：千兆网卡]\n- 显卡：[请在此处填写，例如：集成显卡]',
    50: '操作系统型号：[请在此处填写，例如：CentOS 7 或 Ubuntu 20.04] （虚拟机 IP: 192.168.88.161）',
    
    52: '本项目搭建了基于Hadoop、Spark的大数据集群。\n1. 数据获取：使用Kafka作为消息队列，实时接收产生的数据；\n2. 数据处理与分析：使用Spark Streaming流处理组件实时消费Kafka中的数据，进行数据清洗（如过滤表头等）后，通过Spark RDD算子进行业务逻辑计算；\n3. 数据存储：将计算结果通过JDBC等方式存入MySQL数据库，部分离线数据可存入HDFS并由Hive进行管理；\n4. 数据展示：搭建后端HttpServer（如基于Java原生的HttpServer），提供API接口给前端（HTML/JS）调用并渲染。',
    53: '',
    
    55: '[请在此处插入系统功能结构图的截图]',
    
    57: '3.1集群架构图\n[请在此处插入集群架构图截图]',
    
    59: 'VMware: [请在此处填写版本，如 16.0]\n虚拟机操作系统: [请在此处填写版本，如 CentOS 7]\nJava: JDK 1.8\nScala: 2.12.20\nHadoop: 3.3.6\nSpark: 3.5.3\nKafka: 3.6.1\nHive: 3.1.2\nMySQL: 8.0.26',
    60: '', 61: '', 62: '', 63: '', 64: '', 65: '',
    
    67: '涉及节点及基本配置见下表（请根据您的虚拟机实际情况填写或修改）：',
    
    69: 'Hadoop：分布式系统基础架构，提供高可靠的底层存储（HDFS）和资源调度（YARN）。\nHDFS：分布式文件系统，用于存储海量数据，具有高容错性。\nSpark：基于内存的快速通用的大数据分析引擎，本项目中主要使用Spark Streaming进行实时流处理和计算。\nKafka：分布式流处理平台，本项目用作高吞吐量、低延迟的消息队列。\nHive：基于Hadoop的数据仓库工具，用于处理结构化数据。',
    70: '', 71: '', 72: '',
    
    75: '数据来源：模拟银行业务系统产生的用户产品使用记录。\n数据获取方式：通过编写Java Kafka Producer程序，将数据发送至Kafka集群，Spark Streaming通过订阅指定的Topic实时获取数据。\n数据集名称：[请在此处填写，例如：bank_data.csv]\n数据集大小/条数：[请在此处填写数据条数，例如：100万条]',
    76: '', 77: '', 78: '', 79: '',
    
    81: '数据文件类型：csv 格式。\n数据格式示例：[请在此处插入一条CSV数据示例，例如：2015-01-28,1375586,N,ES,H,41,1,……]\n数据中字段说明：\n- [请在此处列出字段含义，例如：第6列为年龄，第7列为日期，后面的列为各项产品标识（1为使用，0为未使用）]\n数据获取后的加工与处理：通过Spark RDD的 filter 算子过滤掉 CSV 的表头（如 line.startsWith("fecha_dato")），然后通过 split(",") 按照逗号切分字段，提取年龄、月份及各产品使用标识进行进一步统计。',
    82: '', 83: '', 84: '', 85: '',
    
    87: '存储位置：最终统计结果存储在 MySQL 数据库中（表名由业务决定），原始文件或离线分析结果可存储在 HDFS 中。\n数据存储后的文件类型：结构化数据存储于关系型数据库（MySQL）或 Hive 表中。',
    88: '', 89: '',
    
    91: '获取分布式数据集：使用 KafkaUtils.createDirectStream 从 Kafka Topic 中直接创建 DStream。\n数据表示：流式数据表示为 JavaInputDStream<ConsumerRecord<String, String>>。\n数据预处理：代码中通过 map 和 filter 进行处理，如过滤表头等。\n[请在此处插入RDD转换过程图]\n数据分析：将每行数据映射为 Tuple2<Tuple2<String, Integer>, Tuple7<...>>，其中 Key 为 (年龄段, 月份)，Value 为各产品统计数量。然后通过 reduceByKey 进行聚合统计。\n结果存储：通过 foreachRDD 遍历结果，调用 MySQLDBUtils.insertAgeGoodData 方法将数据持久化至 MySQL 数据库。',
    92: '', 93: '', 94: '', 95: '', 96: '',
    
    98: '结果展示：项目提供了 bankgood.html、region.html 等前端页面，通过异步请求后端 API 获取 MySQL/Hive 中的数据，并使用 ECharts 等图表库进行渲染展示。\n[请在此处插入前端页面的展示截图]\n结果说明：页面展示了不同年龄段在各个月份对储蓄、贷款、投资等产品的使用分布情况，有助于业务人员进行精准营销分析。',
    99: '', 100: '',
    
    103: 'Hadoop环境配置：hadoop-env.sh 中配置 export JAVA_HOME=/usr/local/jdk1.8.0（具体路径根据实际情况填写）。\n核心参数：core-site.xml 配置了 fs.defaultFS，hdfs-site.xml 配置了副本数等。\nSpark环境配置：spark-env.sh 配置了 JAVA_HOME 和 SPARK_MASTER_HOST 等。\n项目配置：项目中 app.properties 记录了 Kafka 地址 (192.168.88.161:9092)、Spark Master 地址 (local[*]) 等核心参数。',
    104: '', 105: '', 106: '',
    
    108: '代码较多，请见附录。主要包括 need1_1.java (Spark分析逻辑)、MySQLHttpServer.java (后端服务)、Kafka.java (消息发送) 等。',
    
    110: '[请在此处分别插入：1. 终端启动Spark任务运行截图；2. MySQL数据库数据入库截图；3. 前端页面可视化展示截图]',
    
    114: '[请在此处填写您学习本课程的收获、遇到的问题及解决思路、团队协作情况以及知识应用体会，不少于200字]',
    115: '', 116: '', 117: '', 118: '',
    
    120: '[请在此处粘贴项目的核心源代码，如 need1_1.java 等，并确保带有注释]',
    121: ''
}

for i, p in enumerate(doc.paragraphs):
    if i in replacements:
        p.text = replacements[i]

doc.save(r'd:\LYB\spark代码查看\projects\大数据分析-4-23-已填补.docx')
print('Done!')
