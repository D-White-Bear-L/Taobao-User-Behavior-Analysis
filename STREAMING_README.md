# 实时流式数据处理和预测系统

## 功能说明

这是一个基于Spark Structured Streaming的实时数据处理和预测系统，支持：

1. **实时预测模式**：从流式数据中提取特征，使用训练好的模型进行实时预测
2. **实时处理模式**：对流式数据进行特征工程和窗口聚合统计

## 数据源支持

- **Kafka**：从Kafka消息队列读取数据（生产环境推荐）
- **文件系统**：从HDFS或本地文件系统读取JSON文件（测试用）

## 快速开始

### 1. 基本使用

```bash
# 实时预测模式（从文件系统读取）
python streaming_processor.py \
    --mode prediction \
    --data-source file \
    --file-path hdfs://spark01:9000/home/spark/pyspark_code/final_hw/streaming_data \
    --model-path file:///home/spark/pyspark_code/final_hw/models/rf_classifier

# 实时预测模式（从Kafka读取）
python streaming_processor.py \
    --mode prediction \
    --data-source kafka \
    --kafka-servers localhost:9092 \
    --kafka-topic user_behavior \
    --model-path file:///home/spark/pyspark_code/final_hw/models/rf_classifier

# 实时处理模式（窗口聚合统计）
python streaming_processor.py \
    --mode processing \
    --data-source kafka \
    --kafka-servers localhost:9092 \
    --kafka-topic user_behavior
```

### 2. 参数说明

| 参数 | 说明 | 默认值 |
|------|------|--------|
| `--mode` | 运行模式: `prediction`(预测) 或 `processing`(处理) | `prediction` |
| `--data-source` | 数据源类型: `kafka` 或 `file` | `file` |
| `--kafka-servers` | Kafka服务器地址 | `localhost:9092` |
| `--kafka-topic` | Kafka主题 | `user_behavior` |
| `--file-path` | 文件路径（如果使用文件系统） | HDFS路径 |
| `--model-path` | 模型保存路径 | `file:///home/spark/.../rf_classifier` |
| `--spark-master` | Spark Master地址 | `spark://spark01:7077` |
| `--checkpoint-path` | Checkpoint路径 | HDFS路径 |

### 3. 数据格式要求

流式数据需要是JSON格式，包含以下字段：

```json
{
    "user_id": 123456,
    "item_id": 789012,
    "category_id": 345,
    "behavior_type": "pv",
    "timestamp": 1511544070
}
```

- `user_id`: 用户ID (Long)
- `item_id`: 商品ID (Long)
- `category_id`: 类别ID (Long)
- `behavior_type`: 行为类型 (String: "pv", "cart", "fav", "buy")
- `timestamp`: 时间戳 (Long, Unix时间戳)

### 4. Kafka数据格式

如果使用Kafka，消息的value应该是JSON字符串，格式同上。

## 生产环境部署

### 1. 使用systemd服务（推荐）

创建服务文件 `/etc/systemd/system/streaming-processor.service`:

```ini
[Unit]
Description=Spark Streaming Processor
After=network.target

[Service]
Type=simple
User=spark
WorkingDirectory=/home/spark/pyspark_code/final_hw
ExecStart=/usr/bin/python3 /home/spark/pyspark_code/final_hw/streaming_processor.py \
    --mode prediction \
    --data-source kafka \
    --kafka-servers kafka01:9092,kafka02:9092 \
    --kafka-topic user_behavior \
    --model-path hdfs://spark01:9000/models/rf_classifier \
    --checkpoint-path hdfs://spark01:9000/checkpoints/prediction
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

启动服务：
```bash
sudo systemctl daemon-reload
sudo systemctl enable streaming-processor
sudo systemctl start streaming-processor
sudo systemctl status streaming-processor
```

### 2. 使用nohup后台运行

```bash
nohup python3 streaming_processor.py \
    --mode prediction \
    --data-source kafka \
    --kafka-servers localhost:9092 \
    --kafka-topic user_behavior \
    > streaming.log 2>&1 &
```

### 3. 使用supervisor管理

创建配置文件 `/etc/supervisor/conf.d/streaming-processor.conf`:

```ini
[program:streaming-processor]
command=/usr/bin/python3 /home/spark/pyspark_code/final_hw/streaming_processor.py --mode prediction --data-source kafka
directory=/home/spark/pyspark_code/final_hw
user=spark
autostart=true
autorestart=true
stderr_logfile=/var/log/streaming-processor.err.log
stdout_logfile=/var/log/streaming-processor.out.log
```

## 监控和日志

- 日志级别：INFO
- 日志格式：时间戳 - 模块名 - 级别 - 消息
- 日志输出：标准输出（可以重定向到文件）

## 注意事项

1. **Checkpoint路径**：必须使用HDFS路径，确保所有节点都能访问
2. **模型路径**：确保模型文件在所有节点上可访问（使用HDFS或共享存储）
3. **Kafka依赖**：使用Kafka时需要确保Spark集群包含Kafka依赖包
4. **资源分配**：根据数据量调整Spark资源配置
5. **容错性**：系统支持自动恢复，通过checkpoint机制保证数据不丢失

## 故障排查

1. **无法连接Kafka**：检查Kafka服务器地址和网络连接
2. **模型加载失败**：检查模型路径是否正确，模型文件是否存在
3. **Checkpoint错误**：确保checkpoint路径在HDFS上，且有写入权限
4. **内存不足**：调整Spark executor内存配置

## 性能优化建议

1. 根据数据量调整 `maxFilesPerTrigger` 和触发间隔
2. 合理设置watermark和窗口大小
3. 使用合适的checkpoint间隔
4. 监控Spark UI了解任务执行情况

