# 流式处理系统使用说明

## 功能概述

`streaming_processor.py` 是一个完整的实时流式数据处理和预测系统，支持：

1. **实时预测**：从流式数据中提取特征，使用训练好的模型进行实时预测
2. **实时处理**：对流式数据进行窗口聚合和统计分析
3. **数据库写入**：将预测结果和统计数据写入MySQL数据库
4. **数据生成**：生成模拟流式数据用于测试

## 快速开始

### 1. 生成模拟数据

```bash
# 生成100条数据，每1秒一条，循环生成
python streaming_processor.py --generate \
    --generate-path /home/spark/pyspark_code/final_hw/streaming_data \
    --generate-count 100 \
    --generate-interval 1.0 \
    --generate-loop
```

### 2. 启动实时预测（不写入数据库）

```bash
python streaming_processor.py \
    --mode prediction \
    --data-source file \
    --file-path hdfs://spark01:9000/home/spark/pyspark_code/final_hw/streaming_data \
    --model-path file:///home/spark/pyspark_code/final_hw/models/rf_classifier
```

### 3. 启动实时预测（写入数据库）

```bash
python streaming_processor.py \
    --mode prediction \
    --data-source file \
    --file-path hdfs://spark01:9000/home/spark/pyspark_code/final_hw/streaming_data \
    --model-path file:///home/spark/pyspark_code/final_hw/models/rf_classifier \
    --db-enabled \
    --db-url "jdbc:mysql://localhost:3306/user_behavior?useSSL=false&characterEncoding=utf8" \
    --db-user root \
    --db-password your_password \
    --db-prediction-table user_predictions \
    --db-high-prob-table high_prob_users
```

### 4. 从Kafka读取数据（生产环境）

```bash
python streaming_processor.py \
    --mode prediction \
    --data-source kafka \
    --kafka-servers kafka01:9092,kafka02:9092 \
    --kafka-topic user_behavior \
    --model-path hdfs://spark01:9000/models/rf_classifier \
    --db-enabled \
    --db-url "jdbc:mysql://localhost:3306/user_behavior?useSSL=false&characterEncoding=utf8" \
    --db-user root \
    --db-password your_password
```

## 数据库配置

### 使用环境变量（推荐）

创建 `.env` 文件：

```bash
mysqlUser=root
mysqlPassword=your_password
```

然后使用 `--db-enabled` 启用数据库写入，用户名和密码会自动从环境变量读取。

### 使用命令行参数

```bash
--db-enabled                    # 启用数据库写入
--db-url "jdbc:mysql://..."     # 数据库连接URL
--db-user root                  # 数据库用户名
--db-password your_password     # 数据库密码
--db-driver com.mysql.cj.jdbc.Driver  # 数据库驱动
--db-prediction-table user_predictions  # 预测结果表名
--db-high-prob-table high_prob_users   # 高概率用户表名
--db-statistics-table behavior_statistics  # 统计结果表名
```

## 数据库表结构

### 1. user_predictions（预测结果表）

```sql
CREATE TABLE user_predictions (
    user_id BIGINT,
    prediction INT,
    prob_1 DOUBLE,
    prediction_time TIMESTAMP,
    PRIMARY KEY (user_id, prediction_time)
);
```

### 2. high_prob_users（高概率用户表）

```sql
CREATE TABLE high_prob_users (
    user_id BIGINT,
    prob_1 DOUBLE,
    prediction_time TIMESTAMP,
    PRIMARY KEY (user_id, prediction_time)
);
```

### 3. behavior_statistics（行为统计表）

```sql
CREATE TABLE behavior_statistics (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    behavior_type VARCHAR(10),
    count BIGINT,
    unique_users BIGINT,
    unique_items BIGINT,
    process_time TIMESTAMP,
    PRIMARY KEY (window_start, window_end, behavior_type)
);
```

## 完整参数列表

### 基本参数

- `--mode`: 运行模式 (`prediction` 或 `processing`)
- `--data-source`: 数据源类型 (`kafka` 或 `file`)
- `--model-path`: 模型保存路径
- `--spark-master`: Spark Master地址

### 数据源参数

- `--kafka-servers`: Kafka服务器地址
- `--kafka-topic`: Kafka主题
- `--file-path`: 文件路径（如果使用文件系统）

### Spark配置参数

- `--executor-cores`: Executor核心数（默认：2）
- `--executor-memory`: Executor内存（默认：1g）
- `--driver-memory`: Driver内存（默认：512m）
- `--cores-max`: 最大核心数（默认：6）
- `--shuffle-partitions`: Shuffle分区数（默认：48）

### 数据库参数

- `--db-enabled`: 启用数据库写入
- `--db-url`: 数据库连接URL
- `--db-user`: 数据库用户名
- `--db-password`: 数据库密码
- `--db-driver`: 数据库驱动
- `--db-prediction-table`: 预测结果表名
- `--db-high-prob-table`: 高概率用户表名
- `--db-statistics-table`: 统计结果表名

### 数据生成参数

- `--generate`: 生成模拟数据（不启动流式处理）
- `--generate-path`: 数据生成路径
- `--generate-count`: 生成记录数
- `--generate-interval`: 生成间隔（秒）
- `--generate-loop`: 循环生成数据

## 使用场景

### 场景1：测试环境（文件系统 + 控制台输出）

```bash
# 1. 生成测试数据
python streaming_processor.py --generate --generate-count 100

# 2. 启动预测（只输出到控制台）
python streaming_processor.py --mode prediction --data-source file
```

### 场景2：开发环境（文件系统 + 数据库）

```bash
# 启动预测并写入数据库
python streaming_processor.py \
    --mode prediction \
    --data-source file \
    --db-enabled \
    --db-user root \
    --db-password dev_password
```

### 场景3：生产环境（Kafka + 数据库）

```bash
# 从Kafka读取，预测并写入数据库
python streaming_processor.py \
    --mode prediction \
    --data-source kafka \
    --kafka-servers prod-kafka:9092 \
    --kafka-topic user_behavior \
    --model-path hdfs://spark01:9000/models/rf_classifier \
    --db-enabled \
    --db-url "jdbc:mysql://prod-db:3306/user_behavior" \
    --db-user prod_user \
    --db-password prod_password
```

## 注意事项

1. **模型路径**：确保模型文件已训练并保存，路径正确
2. **数据库驱动**：需要确保MySQL JDBC驱动在Spark classpath中
3. **Checkpoint路径**：必须使用HDFS路径（集群模式）
4. **数据格式**：流式数据必须是JSON格式，包含所需字段
5. **独立运行**：不需要执行notebook，只要模型文件存在即可运行

## 故障排查

1. **模型加载失败**：检查模型路径是否正确，模型文件是否存在
2. **数据库连接失败**：检查数据库配置、网络连接、JDBC驱动
3. **数据读取失败**：检查数据源配置、文件路径、Kafka连接
4. **特征构建失败**：检查数据格式是否符合要求

## 性能优化

1. 根据数据量调整 `--shuffle-partitions`
2. 根据资源情况调整 `--executor-memory` 和 `--executor-cores`
3. 使用合适的触发间隔（默认10秒）
4. 监控数据库写入性能，必要时批量写入

