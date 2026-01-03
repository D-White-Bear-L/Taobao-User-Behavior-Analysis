# -*- coding: utf-8 -*-
"""
流式处理配置文件示例
复制此文件为 streaming_config.py 并修改配置
"""

# Spark配置
SPARK_MASTER = "spark://spark01:7077"

# 模型路径
MODEL_PATH = "file:///home/spark/pyspark_code/final_hw/models/rf_classifier"

# 数据源配置
DATA_SOURCE = "file"  # 可选: "kafka" 或 "file"

# Kafka配置（如果使用Kafka）
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "user_behavior"
KAFKA_STARTING_OFFSETS = "latest"  # 可选: "earliest" 或 "latest"

# 文件系统配置（如果使用文件系统）
FILE_PATH = "hdfs://spark01:9000/home/spark/pyspark_code/final_hw/streaming_data"

# Checkpoint路径
CHECKPOINT_PATH = "hdfs://spark01:9000/checkpoints/streaming"

# 处理模式
MODE = "prediction"  # 可选: "prediction" 或 "processing"

# 触发间隔（秒）
TRIGGER_INTERVAL = "10 seconds"

