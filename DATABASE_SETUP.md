# 数据库配置和使用指南

## 1. 创建数据库和表

### 方法1：使用SQL脚本（推荐）

```bash
# 创建数据库和表
mysql -u root -p < create_tables.sql
```

### 方法2：手动创建

```sql
-- 登录MySQL
mysql -u root -p

-- 创建数据库
CREATE DATABASE IF NOT EXISTS user_behavior DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE user_behavior;

-- 然后执行 create_tables.sql 中的表创建语句
```

## 2. 配置数据库连接

### 方法1：使用环境变量（推荐）

创建 `.env` 文件：

```bash
cd /home/spark/pyspark_code/final_hw
cat > .env << EOF
mysqlUser=root
mysqlPassword=your_password
EOF
```

### 方法2：使用命令行参数

直接在命令中指定数据库参数。

## 3. 运行带数据库的预测

### 基本命令（使用环境变量）

```bash
python streaming_processor.py \
    --mode prediction \
    --data-source file \
    --file-path hdfs://spark01:9000/home/spark/pyspark_code/final_hw/streaming_data \
    --model-path file:///home/spark/pyspark_code/final_hw/models/rf_classifier \
    --db-enabled
```

### 完整命令（指定所有参数）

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
    --db-high-prob-table high_prob_users \
    --db-statistics-table behavior_statistics
```

## 4. 数据库表说明

### user_predictions（预测结果表）
- 存储所有用户的预测结果
- 包含：user_id, prediction, prob_1, prediction_time

### high_prob_users（高概率用户表）
- 存储概率 > 0.7 的用户
- 用于重点关注高价值用户

### behavior_statistics（行为统计表）
- 存储窗口聚合统计结果
- 包含：时间窗口、行为类型、数量统计

## 5. 查询数据库

### 查看预测结果

```sql
USE user_behavior;

-- 查看最近的预测结果
SELECT * FROM user_predictions 
ORDER BY prediction_time DESC 
LIMIT 20;

-- 查看预测为购买的用户
SELECT * FROM user_predictions 
WHERE prediction = 1 
ORDER BY prob_1 DESC 
LIMIT 20;

-- 统计预测结果
SELECT 
    prediction,
    COUNT(*) as count,
    AVG(prob_1) as avg_prob,
    MAX(prob_1) as max_prob,
    MIN(prob_1) as min_prob
FROM user_predictions
GROUP BY prediction;
```

### 查看高概率用户

```sql
-- 查看高概率用户
SELECT * FROM high_prob_users 
ORDER BY prob_1 DESC 
LIMIT 20;

-- 统计高概率用户数
SELECT COUNT(*) as high_prob_count 
FROM high_prob_users;
```

### 查看行为统计

```sql
-- 查看最近的行为统计
SELECT * FROM behavior_statistics 
ORDER BY window_start DESC 
LIMIT 20;

-- 按行为类型统计
SELECT 
    behavior_type,
    SUM(count) as total_count,
    SUM(unique_users) as total_users,
    SUM(unique_items) as total_items
FROM behavior_statistics
GROUP BY behavior_type;
```

## 6. 注意事项

1. **MySQL JDBC驱动**：确保Spark集群包含MySQL JDBC驱动
   - 如果缺少，需要添加到Spark classpath
   - 或使用 `--jars` 参数指定驱动路径

2. **数据库权限**：确保数据库用户有INSERT权限

3. **连接池**：大量写入时可能需要配置连接池参数

4. **性能优化**：
   - 定期清理历史数据
   - 为常用查询字段添加索引
   - 考虑分区表（如果数据量很大）

## 7. 故障排查

### 连接失败
```bash
# 测试MySQL连接
mysql -u root -p -h localhost -e "SELECT 1"
```

### 驱动问题
```bash
# 检查Spark是否包含MySQL驱动
# 如果没有，需要下载并添加到Spark jars目录
```

### 权限问题
```sql
-- 确保用户有INSERT权限
GRANT INSERT, SELECT ON user_behavior.* TO 'root'@'localhost';
FLUSH PRIVILEGES;
```

