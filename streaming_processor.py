"""
实时流式数据处理和预测系统
支持从Kafka或文件系统读取数据，进行实时特征工程和模型预测
"""

import os
import sys
import argparse
import logging
from datetime import datetime
import glob
import warnings
import json
import time
import random
warnings.filterwarnings('ignore')

# 加载环境变量
from dotenv import load_dotenv
load_dotenv()

# 如果本地安装了Spark，设置Spark Python路径（可选）
spark_home = os.environ.get('SPARK_HOME', '/usr/local/spark')
if os.path.exists(spark_home):
    sys.path.insert(0, os.path.join(spark_home, 'python'))
    py4j_path = os.path.join(spark_home, 'python', 'lib', 'py4j-*-src.zip')
    py4j_files = glob.glob(py4j_path)
    if py4j_files:
        sys.path.insert(0, py4j_files[0])

# Spark相关导入
from pyspark import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.ml import PipelineModel
from pyspark.ml.feature import VectorAssembler, StandardScaler

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class StreamingProcessor:
    """流式数据处理和预测类"""
    
    def __init__(self, config):
        """
        初始化流式处理器
        
        Args:
            config: 配置字典，包含：
                - spark_master: Spark Master地址
                - model_path: 模型保存路径
                - data_source: 数据源类型 ('kafka' 或 'file')
                - kafka_bootstrap_servers: Kafka服务器地址（如果使用Kafka）
                - kafka_topic: Kafka主题（如果使用Kafka）
                - file_path: 文件路径（如果使用文件系统）
        """
        self.config = config
        self.spark = self._create_spark_session()
        self.model = self._load_model()
        self.feature_cols = [
            'pv_count', 'cart_count', 'fav_count',
            'browsed_items', 'browsed_categories',
            'avg_active_hour', 'max_active_hour', 'weekend_ratio'
        ]
        
    def _create_spark_session(self):
        """创建SparkSession"""
        # 尝试关闭已存在的SparkContext（如果有）
        try:
            existing_sc = SparkContext._active_spark_context
            if existing_sc is not None:
                logger.info("检测到已存在的SparkContext，正在关闭...")
                existing_sc.stop()
        except:
            pass
        
        # 获取配置参数
        spark_master = self.config.get('spark_master', 'spark://spark01:7077')
        executor_cores = self.config.get('executor_cores', '2')
        executor_memory = self.config.get('executor_memory', '1g')
        driver_memory = self.config.get('driver_memory', '512m')
        cores_max = self.config.get('cores_max', '6')
        shuffle_partitions = self.config.get('shuffle_partitions', '48')
        
        # 创建SparkSession Builder
        spark_builder = SparkSession.builder \
            .appName("RealTimeStreamingProcessor") \
            .master(spark_master) \
            .config("spark.executor.cores", executor_cores) \
            .config("spark.executor.memory", executor_memory) \
            .config("spark.cores.max", cores_max) \
            .config("spark.driver.memory", driver_memory) \
            .config("spark.sql.shuffle.partitions", shuffle_partitions)
        
        # 如果使用Kafka，添加Kafka依赖
        if self.config.get('data_source') == 'kafka':
            spark_builder = spark_builder \
                .config("spark.jars.packages", 
                       "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
        
        spark = spark_builder.getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        
        logger.info("SparkSession创建成功")
        logger.info(f"Spark Version: {spark.version}")
        logger.info(f"Master: {spark.sparkContext.master}")
        logger.info(f"Application ID: {spark.sparkContext.applicationId}")
        
        return spark
    
    def _load_model(self):
        """加载训练好的模型"""
        model_path = self.config.get('model_path', 
                                     'file:///home/spark/pyspark_code/final_hw/models/rf_classifier')
        try:
            model = PipelineModel.load(model_path)
            logger.info(f"模型加载成功: {model_path}")
            return model
        except Exception as e:
            logger.error(f"模型加载失败: {e}")
            raise
    
    def _get_streaming_source(self):
        """获取流式数据源"""
        data_source = self.config.get('data_source', 'file')
        
        # 定义数据Schema
        streaming_schema = StructType([
            StructField("user_id", LongType(), True),
            StructField("item_id", LongType(), True),
            StructField("category_id", LongType(), True),
            StructField("behavior_type", StringType(), True),
            StructField("timestamp", LongType(), True)
        ])
        
        if data_source == 'kafka':
            # 从Kafka读取
            kafka_servers = self.config.get('kafka_bootstrap_servers', 'localhost:9092')
            kafka_topic = self.config.get('kafka_topic', 'user_behavior')
            
            logger.info(f"从Kafka读取数据: {kafka_servers}, topic: {kafka_topic}")
            
            streaming_df = self.spark.readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", kafka_servers) \
                .option("subscribe", kafka_topic) \
                .option("startingOffsets", "latest") \
                .load()
            
            # 解析Kafka消息（假设消息是JSON格式）
            streaming_df = streaming_df.select(
                from_json(col("value").cast("string"), streaming_schema).alias("data")
            ).select("data.*")
            
        else:
            # 从文件系统读取（用于测试）
            file_path = self.config.get('file_path', 
                                      'hdfs://spark01:9000/home/spark/pyspark_code/final_hw/streaming_data')
            
            logger.info(f"从文件系统读取数据: {file_path}")
            
            # 检查路径类型
            if file_path.startswith("hdfs://"):
                logger.info("使用HDFS路径")
            elif file_path.startswith("file://"):
                local_path = file_path.replace("file://", "")
                logger.info(f"使用本地文件系统路径: {local_path}")
                # 检查本地路径是否存在
                if os.path.exists(local_path):
                    file_count = len([f for f in os.listdir(local_path) if f.endswith('.json')])
                    logger.info(f"找到 {file_count} 个JSON文件")
                else:
                    logger.warning(f"⚠️  本地路径不存在: {local_path}")
            else:
                # 假设是本地路径
                if os.path.exists(file_path):
                    file_count = len([f for f in os.listdir(file_path) if f.endswith('.json')])
                    logger.info(f"找到 {file_count} 个JSON文件")
                else:
                    logger.warning(f"⚠️  路径不存在: {file_path}")
            
            logger.info("提示: Structured Streaming只会处理新文件")
            logger.info("     如果文件已经处理过（checkpoint记录），不会重复处理")
            logger.info("     需要持续生成新文件才能触发处理")
            
            streaming_df = self.spark.readStream \
                .schema(streaming_schema) \
                .option("maxFilesPerTrigger", 1) \
                .json(file_path)
        
        return streaming_df
    
    def _build_features(self, batch_df):
        """
        从流式数据构建特征
        
        注意：在实时场景中，这里使用窗口聚合来统计用户行为特征
        实际生产环境中，可能需要结合用户历史数据（从数据库或缓存中查询）
        
        Args:
            batch_df: 批次数据DataFrame
            
        Returns:
            包含特征的DataFrame
        """
        # 添加时间特征
        processed = batch_df.withColumn(
            "datetime", from_unixtime(col("timestamp")).cast("timestamp")
        ).withColumn(
            "hour", hour(col("datetime"))
        ).withColumn(
            "day_of_week", dayofweek(col("datetime"))
        ).withColumn(
            "is_weekend", when((dayofweek(col("datetime")) == 1) | 
                              (dayofweek(col("datetime")) == 7), 1.0).otherwise(0.0)
        )
        
        # 按用户聚合统计特征（使用窗口聚合）
        # 使用1小时滑动窗口，每10分钟滑动一次，统计用户行为
        user_features = processed \
            .withWatermark("datetime", "10 minutes") \
            .groupBy(
                col("user_id"),
                window(col("datetime"), "1 hour", "10 minutes")
            ).agg(
                count("*").alias("total_behaviors"),
                countDistinct("item_id").alias("browsed_items"),
                countDistinct("category_id").alias("browsed_categories"),
                sum(when(col("behavior_type") == "pv", 1).otherwise(0)).alias("pv_count"),
                sum(when(col("behavior_type") == "cart", 1).otherwise(0)).alias("cart_count"),
                sum(when(col("behavior_type") == "fav", 1).otherwise(0)).alias("fav_count"),
                avg("hour").alias("avg_active_hour"),
                max("hour").alias("max_active_hour"),
                avg("is_weekend").alias("weekend_ratio")
            ).select(
                col("user_id"),
                col("pv_count"),
                col("cart_count"),
                col("fav_count"),
                col("browsed_items"),
                col("browsed_categories"),
                col("avg_active_hour"),
                col("max_active_hour"),
                col("weekend_ratio")
            )
        
        # 填充缺失值
        user_features = user_features.fillna(0, subset=self.feature_cols)
        
        return user_features
    
    def _write_to_database(self, df, table_name):
        """
        将DataFrame写入数据库
        
        Args:
            df: 要写入的DataFrame
            table_name: 数据库表名
        """
        db_config = self.config.get('database', {})
        if not db_config or not db_config.get('enabled', False):
            return
        
        try:
            db_url = db_config.get('url')
            db_user = db_config.get('user')
            db_password = db_config.get('password')
            db_driver = db_config.get('driver', 'com.mysql.cj.jdbc.Driver')
            
            if not all([db_url, db_user, db_password]):
                logger.warning("数据库配置不完整，跳过写入")
                return
            
            count = df.count()
            if count > 0:
                df.write.format("jdbc") \
                    .option("url", db_url) \
                    .option("driver", db_driver) \
                    .option("dbtable", table_name) \
                    .option("user", db_user) \
                    .option("password", db_password) \
                    .mode("append") \
                    .save()
                logger.info(f"✓ 数据库写入成功: {table_name}, {count} 行")
            else:
                logger.debug(f"数据为空，跳过数据库写入: {table_name}")
        except Exception as e:
            logger.error(f"✗ 数据库写入失败: {table_name}, 错误: {e}", exc_info=True)
    
    def _predict_batch(self, batch_df, batch_id):
        """
        对批次数据进行预测
        
        Args:
            batch_df: 批次数据DataFrame
            batch_id: 批次ID
        """
        try:
            data_count = batch_df.count()
            logger.info("")
            logger.info("🔔 收到新批次数据!")
            logger.info(f"   批次ID: {batch_id}")
            logger.info(f"   数据量: {data_count}")
            
            if data_count == 0:
                logger.warning("⚠️  批次数据为空，跳过处理")
                return
            
            # 显示前几条原始数据
            logger.info("   原始数据预览:")
            batch_df.select("user_id", "item_id", "behavior_type", "timestamp").show(5, truncate=False)
            
            # 构建特征
            features_df = self._build_features(batch_df)
            
            if features_df.count() == 0:
                logger.warning(f"批次 {batch_id} 没有有效数据")
                return
            
            # 使用模型进行预测
            predictions = self.model.transform(features_df)
            
            # 提取预测结果
            from pyspark.ml.functions import vector_to_array
            predictions_with_prob = predictions.select(
                "user_id",
                "prediction",
                vector_to_array("probability")[1].alias("prob_1"),
                current_timestamp().alias("prediction_time")
            )
            
            # 统计预测结果
            total_count = predictions_with_prob.count()
            buy_predicted = predictions_with_prob.filter(col("prediction") == 1.0)
            buy_count = buy_predicted.count()
            no_buy_count = total_count - buy_count
            
            # 按预测结果和概率排序：优先显示预测为购买的用户，然后按概率降序
            sorted_predictions = predictions_with_prob.orderBy(
                col("prediction").desc(),  # 先按prediction降序（1在前，0在后）
                col("prob_1").desc()       # 再按概率降序
            )
            
            # 输出统计摘要
            logger.info("=" * 60)
            logger.info(f"批次 {batch_id} 预测统计:")
            logger.info(f"  总用户数: {total_count}")
            if total_count > 0:
                logger.info(f"  🟢 预测会购买: {buy_count} 人 ({buy_count/total_count*100:.1f}%)")
                logger.info(f"  ⚪ 预测不购买: {no_buy_count} 人 ({no_buy_count/total_count*100:.1f}%)")
            else:
                logger.info("  ⚠️  没有数据")
            logger.info("=" * 60)
            
            # 优先显示预测为购买的用户
            if buy_count > 0:
                logger.info("")
                logger.info("🎯 【重要】预测会购买的用户（按概率排序）:")
                buy_predicted_sorted = buy_predicted.orderBy(col("prob_1").desc())
                buy_predicted_sorted.select(
                    "user_id",
                    col("prediction").cast("int").alias("预测"),
                    col("prob_1").alias("购买概率")
                ).show(buy_count, truncate=False)
            
            # 显示高概率用户（即使预测为0，但概率较高）
            high_prob_users = predictions_with_prob.filter(col("prob_1") > 0.6)
            high_prob_count = high_prob_users.count()
            if high_prob_count > 0:
                logger.info("")
                logger.info(f"⚠️  高概率用户（概率 > 0.6）: {high_prob_count} 人")
                high_prob_sorted = high_prob_users.orderBy(col("prob_1").desc())
                high_prob_sorted.select(
                    "user_id",
                    col("prediction").cast("int").alias("预测"),
                    col("prob_1").alias("购买概率")
                ).show(min(high_prob_count, 10), truncate=False)
            
            # 显示完整结果（按重要性排序，最多20条）
            logger.info("")
            logger.info("完整预测结果（按重要性排序，前20条）:")
            sorted_predictions.select(
                "user_id",
                col("prediction").cast("int").alias("预测"),
                col("prob_1").alias("购买概率"),
                "prediction_time"
            ).show(20, truncate=False)
            
            # 写入数据库（如果配置了数据库）
            self._write_to_database(
                predictions_with_prob.select(
                    "user_id",
                    "prediction",
                    "prob_1",
                    "prediction_time"
                ),
                self.config.get('database', {}).get('prediction_table', 'user_predictions')
            )
            
            # 写入高概率用户到数据库（概率 > 0.7）
            very_high_prob_users = predictions_with_prob.filter(col("prob_1") > 0.7)
            if very_high_prob_users.count() > 0:
                logger.info(f"💾 保存 {very_high_prob_users.count()} 个高概率用户到数据库")
                self._write_to_database(
                    very_high_prob_users.select(
                        "user_id",
                        "prob_1",
                        "prediction_time"
                    ),
                    self.config.get('database', {}).get('high_prob_table', 'high_prob_users')
                )
            
        except Exception as e:
            logger.error(f"批次 {batch_id} 处理失败: {e}", exc_info=True)
    
    def _process_streaming_data(self, batch_df, batch_id):
        """
        处理流式数据（包含特征工程和窗口聚合）
        
        Args:
            batch_df: 批次数据DataFrame
            batch_id: 批次ID
        """
        try:
            logger.info(f"处理批次 {batch_id}")
            
            # 添加时间特征
            processed = batch_df.withColumn(
                "datetime", from_unixtime(col("timestamp")).cast("timestamp")
            ).withColumn(
                "hour", hour(col("datetime"))
            )
            
            # 实时统计（窗口聚合）
            windowed = processed \
                .withWatermark("datetime", "10 minutes") \
                .groupBy(
                    window(col("datetime"), "5 minutes"),
                    col("behavior_type")
                ).agg(
                    count("*").alias("count"),
                    countDistinct("user_id").alias("unique_users"),
                    countDistinct("item_id").alias("unique_items"),
                    current_timestamp().alias("process_time")
                )
            
            # 输出结果到控制台
            logger.info(f"批次 {batch_id} 窗口统计:")
            windowed.show(truncate=False)
            
            # 写入数据库（如果配置了数据库）
            self._write_to_database(
                windowed.select(
                    col("window.start").alias("window_start"),
                    col("window.end").alias("window_end"),
                    "behavior_type",
                    "count",
                    "unique_users",
                    "unique_items",
                    "process_time"
                ),
                self.config.get('database', {}).get('statistics_table', 'behavior_statistics')
            )
            
        except Exception as e:
            logger.error(f"批次 {batch_id} 处理失败: {e}", exc_info=True)
    
    def start_prediction_stream(self):
        """启动实时预测流"""
        logger.info("启动实时预测流...")
        
        streaming_df = self._get_streaming_source()
        
        # 添加调试：检查数据源是否可用
        logger.info("正在验证数据源...")
        try:
            # 尝试获取数据源的schema（不触发实际读取）
            schema = streaming_df.schema
            logger.info(f"数据源Schema验证成功: {schema}")
        except Exception as e:
            logger.warning(f"数据源Schema验证警告: {e}")
        
        checkpoint_path = self.config.get('checkpoint_path', 
                                         'hdfs://spark01:9000/checkpoints/prediction')
        logger.info(f"Checkpoint路径: {checkpoint_path}")
        logger.info("注意: 如果checkpoint已存在，将从上一次停止的地方继续")
        logger.info("如果需要重新处理所有数据，请删除checkpoint目录")
        
        query = streaming_df.writeStream \
            .foreachBatch(self._predict_batch) \
            .outputMode("update") \
            .option("checkpointLocation", checkpoint_path) \
            .trigger(processingTime='10 seconds') \
            .start()
        
        logger.info("=" * 60)
        logger.info("✅ 实时预测流已启动")
        logger.info(f"   Stream ID: {query.id}")
        logger.info(f"   Checkpoint: {checkpoint_path}")
        logger.info("   等待新数据... (每10秒检查一次)")
        logger.info("   提示: 如果数据源是文件系统，需要持续生成新文件")
        logger.info("=" * 60)
        return query
    
    def start_processing_stream(self):
        """启动实时处理流（特征工程和窗口聚合）"""
        logger.info("启动实时处理流...")
        
        streaming_df = self._get_streaming_source()
        
        query = streaming_df.writeStream \
            .foreachBatch(self._process_streaming_data) \
            .outputMode("update") \
            .option("checkpointLocation", 
                   self.config.get('checkpoint_path', 
                                  'hdfs://spark01:9000/checkpoints/processing')) \
            .trigger(processingTime='10 seconds') \
            .start()
        
        logger.info("实时处理流已启动")
        return query
    
    def stop(self):
        """停止SparkSession"""
        if self.spark:
            self.spark.stop()
            logger.info("SparkSession已停止")


def generate_streaming_data(output_path, num_records=1000, interval=1.0, loop=True):
    """
    生成模拟实时数据流（类似momo_feeder.py的逻辑）
    
    Args:
        output_path: 输出文件路径
        num_records: 生成记录数
        interval: 每条记录间隔（秒）
        loop: 是否循环生成
    """
    import signal
    
    STOP = False
    def _sig(sig, frame):
        nonlocal STOP
        logger.info("收到中断信号，准备退出...")
        STOP = True
    
    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)
    
    # 确保输出目录存在
    os.makedirs(output_path, exist_ok=True)
    
    # 生成模拟数据
    behaviors = ['pv', 'cart', 'fav', 'buy']
    user_ids = list(range(1000000, 1001000))  # 模拟用户ID范围
    item_ids = list(range(2000000, 2001000))  # 模拟商品ID范围
    category_ids = list(range(1, 1000))  # 模拟类别ID范围
    
    logger.info(f"开始生成流式数据: {output_path} (每 {interval}s 一条, 共 {num_records} 条, loop={loop})")
    
    i = 0
    file_counter = 0
    
    while not STOP:
        record = {
            'user_id': random.choice(user_ids),
            'item_id': random.choice(item_ids),
            'category_id': random.choice(category_ids),
            'behavior_type': random.choice(behaviors),
            'timestamp': int(time.time())
        }
        
        # 写入JSON文件（模拟实时数据追加）
        file_path = os.path.join(output_path, f"data_{file_counter}.json")
        with open(file_path, 'w', encoding='utf-8') as f:
            f.write(json.dumps(record) + '\n')
        
        logger.info(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] 写入 idx={i} -> {file_path}")
        print(record)

        i += 1
        file_counter += 1
        
        if i >= num_records:
            if loop:
                i = 0
            else:
                break
        
        time.sleep(interval)
    
    logger.info("数据生成完成")


def main():
    """主函数"""
    parser = argparse.ArgumentParser(description='实时流式数据处理和预测系统')
    
    # 添加生成器模式
    parser.add_argument('--generate', action='store_true',
                       help='生成模拟流式数据（不启动流式处理）')
    parser.add_argument('--generate-path', type=str,
                       default='/home/spark/pyspark_code/final_hw/streaming_data',
                       help='数据生成路径')
    parser.add_argument('--generate-count', type=int, default=100,
                       help='生成记录数')
    parser.add_argument('--generate-interval', type=float, default=1.0,
                       help='生成间隔（秒）')
    parser.add_argument('--generate-loop', action='store_true',
                       help='循环生成数据')
    
    parser.add_argument('--mode', type=str, default='prediction',
                       choices=['prediction', 'processing'],
                       help='运行模式: prediction(预测) 或 processing(处理)')
    parser.add_argument('--data-source', type=str, default='file',
                       choices=['kafka', 'file'],
                       help='数据源类型: kafka 或 file')
    parser.add_argument('--kafka-servers', type=str, default='localhost:9092',
                       help='Kafka服务器地址')
    parser.add_argument('--kafka-topic', type=str, default='user_behavior',
                       help='Kafka主题')
    parser.add_argument('--file-path', type=str,
                       default='hdfs://spark01:9000/home/spark/pyspark_code/final_hw/streaming_data',
                       help='文件路径（如果使用文件系统）')
    parser.add_argument('--model-path', type=str,
                       default='file:///home/spark/pyspark_code/final_hw/models/rf_classifier',
                       help='模型路径')
    parser.add_argument('--spark-master', type=str, default='spark://spark01:7077',
                       help='Spark Master地址')
    parser.add_argument('--executor-cores', type=str, default='2',
                       help='Executor核心数')
    parser.add_argument('--executor-memory', type=str, default='1g',
                       help='Executor内存')
    parser.add_argument('--driver-memory', type=str, default='512m',
                       help='Driver内存')
    parser.add_argument('--cores-max', type=str, default='6',
                       help='最大核心数')
    parser.add_argument('--shuffle-partitions', type=str, default='48',
                       help='Shuffle分区数')
    parser.add_argument('--checkpoint-path', type=str,
                       default='hdfs://spark01:9000/checkpoints/streaming',
                       help='Checkpoint路径')
    
    # 数据库配置参数
    parser.add_argument('--db-enabled', action='store_true',
                       help='启用数据库写入')
    parser.add_argument('--db-url', type=str,
                       default='jdbc:mysql://localhost:3306/user_behavior?useSSL=false&characterEncoding=utf8',
                       help='数据库连接URL')
    parser.add_argument('--db-user', type=str,
                       default=os.getenv('mysqlUser', 'root'),
                       help='数据库用户名（也可通过环境变量mysqlUser设置）')
    parser.add_argument('--db-password', type=str,
                       default=os.getenv('mysqlPassword', ''),
                       help='数据库密码（也可通过环境变量mysqlPassword设置）')
    parser.add_argument('--db-driver', type=str, default='com.mysql.cj.jdbc.Driver',
                       help='数据库驱动')
    parser.add_argument('--db-prediction-table', type=str, default='user_predictions',
                       help='预测结果表名')
    parser.add_argument('--db-high-prob-table', type=str, default='high_prob_users',
                       help='高概率用户表名')
    parser.add_argument('--db-statistics-table', type=str, default='behavior_statistics',
                       help='统计结果表名')
    
    args = parser.parse_args()
    
    # 如果是生成器模式，直接生成数据并退出
    if args.generate:
        generate_streaming_data(
            args.generate_path,
            num_records=args.generate_count,
            interval=args.generate_interval,
            loop=args.generate_loop
        )
        return
    
    # 构建配置
    config = {
        'mode': args.mode,
        'data_source': args.data_source,
        'kafka_bootstrap_servers': args.kafka_servers,
        'kafka_topic': args.kafka_topic,
        'file_path': args.file_path,
        'model_path': args.model_path,
        'spark_master': args.spark_master,
        'executor_cores': args.executor_cores,
        'executor_memory': args.executor_memory,
        'driver_memory': args.driver_memory,
        'cores_max': args.cores_max,
        'shuffle_partitions': args.shuffle_partitions,
        'checkpoint_path': args.checkpoint_path,
        'database': {
            'enabled': args.db_enabled,
            'url': args.db_url,
            'user': args.db_user,
            'password': args.db_password,
            'driver': args.db_driver,
            'prediction_table': args.db_prediction_table,
            'high_prob_table': args.db_high_prob_table,
            'statistics_table': args.db_statistics_table
        }
    }
    
    # 创建处理器
    processor = StreamingProcessor(config)
    
    try:
        if args.mode == 'prediction':
            query = processor.start_prediction_stream()
        else:
            query = processor.start_processing_stream()
        
        # 等待流式处理
        logger.info("")
        logger.info("=" * 60)
        logger.info("🚀 流式处理运行中...")
        logger.info("   按 Ctrl+C 停止")
        logger.info("")
        logger.info("💡 如果程序看起来静止，可能的原因：")
        logger.info("   1. 数据源中没有新文件（Structured Streaming只处理新文件）")
        logger.info("   2. 所有文件已被处理过（checkpoint记录了已处理的文件）")
        logger.info("   3. 解决方案：在另一个终端持续生成新数据")
        logger.info("      python streaming_processor.py --generate --generate-loop")
        logger.info("=" * 60)
        logger.info("")
        
        query.awaitTermination()
        
    except KeyboardInterrupt:
        logger.info("收到停止信号，正在关闭...")
        if 'query' in locals():
            query.stop()
        processor.stop()
    except Exception as e:
        logger.error(f"运行错误: {e}", exc_info=True)
        processor.stop()
        sys.exit(1)


if __name__ == "__main__":
    main()

