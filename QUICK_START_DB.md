# 快速启动数据库功能

## 步骤1：创建数据库表

```bash
# 创建数据库和表
mysql -u root -p < create_tables.sql
```

## 步骤2：配置数据库连接

### 选项A：使用 .env 文件（推荐）

```bash
cd /home/spark/pyspark_code/final_hw

# 创建 .env 文件
cat > .env << EOF
mysqlUser=root
mysqlPassword=你的密码
EOF
```

### 选项B：直接在命令中指定

不需要创建 .env 文件，直接在命令中使用 `--db-user` 和 `--db-password` 参数。

## 步骤3：确保MySQL JDBC驱动可用

### 检查驱动是否存在

```bash
# 检查Spark jars目录
ls /usr/local/spark/jars/ | grep mysql
```

### 如果没有驱动，下载并安装

```bash
# 下载MySQL JDBC驱动
cd /usr/local/spark/jars
sudo wget https://repo1.maven.org/maven2/mysql/mysql-connector-java/8.0.33/mysql-connector-java-8.0.33.jar

# 或者使用已有的驱动（如果有）
# 检查系统中是否有MySQL驱动
find /usr -name "mysql-connector*.jar" 2>/dev/null
```

## 步骤4：运行预测（带数据库）

### 使用环境变量（推荐）

```bash
python streaming_processor.py \
    --mode prediction \
    --data-source file \
    --file-path hdfs://spark01:9000/home/spark/pyspark_code/final_hw/streaming_data \
    --model-path file:///home/spark/pyspark_code/final_hw/models/rf_classifier \
    --db-enabled
```

### 指定所有参数

```bash
python streaming_processor.py \
    --mode prediction \
    --data-source file \
    --file-path hdfs://spark01:9000/home/spark/pyspark_code/final_hw/streaming_data \
    --model-path file:///home/spark/pyspark_code/final_hw/models/rf_classifier \
    --db-enabled \
    --db-url "jdbc:mysql://localhost:3306/user_behavior?useSSL=false&characterEncoding=utf8" \
    --db-user root \
    --db-password 你的密码
```

## 步骤5：验证数据写入

```bash
# 登录MySQL查看数据
mysql -u root -p

# 在MySQL中执行
USE user_behavior;
SELECT COUNT(*) FROM user_predictions;
SELECT * FROM user_predictions ORDER BY prediction_time DESC LIMIT 10;
SELECT * FROM high_prob_users ORDER BY prob_1 DESC LIMIT 10;
```

## 完整工作流程示例

### 终端1：生成数据

```bash
python streaming_processor.py --generate \
    --generate-path /home/spark/pyspark_code/final_hw/streaming_data \
    --generate-count 100 \
    --generate-interval 1.0 \
    --generate-loop
```

### 终端2：运行预测并写入数据库

```bash
# 先删除checkpoint（如果需要重新处理）
hdfs dfs -rm -r hdfs://spark01:9000/checkpoints/streaming

# 运行预测
python streaming_processor.py \
    --mode prediction \
    --data-source file \
    --file-path hdfs://spark01:9000/home/spark/pyspark_code/final_hw/streaming_data \
    --model-path file:///home/spark/pyspark_code/final_hw/models/rf_classifier \
    --db-enabled
```

## 常见问题

### 1. 驱动找不到

如果报错 `No suitable driver found`，需要添加MySQL驱动：

```bash
# 方法1：添加到Spark jars目录
sudo cp /path/to/mysql-connector-java-8.x.x.jar /usr/local/spark/jars/

# 方法2：在代码中添加jars配置（需要修改代码）
```

### 2. 连接被拒绝

检查MySQL服务是否运行：

```bash
sudo systemctl status mysql
# 或
sudo service mysql status
```

### 3. 权限错误

确保数据库用户有INSERT权限：

```sql
GRANT INSERT, SELECT ON user_behavior.* TO 'root'@'localhost';
FLUSH PRIVILEGES;
```

