-- 创建流式处理系统所需的数据库表
-- 执行方式: mysql -u root -p < create_tables.sql

-- 创建数据库（如果不存在）
CREATE DATABASE IF NOT EXISTS user_behavior DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

USE user_behavior;

-- 1. 用户预测结果表
DROP TABLE IF EXISTS user_predictions;
CREATE TABLE user_predictions (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    prediction INT NOT NULL COMMENT '预测结果: 0=不购买, 1=购买',
    prob_1 DOUBLE NOT NULL COMMENT '购买概率 (0-1)',
    prediction_time TIMESTAMP NOT NULL COMMENT '预测时间',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id),
    INDEX idx_prediction_time (prediction_time),
    INDEX idx_prob (prob_1)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户购买行为预测结果';

-- 2. 高概率用户表
DROP TABLE IF EXISTS high_prob_users;
CREATE TABLE high_prob_users (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id BIGINT NOT NULL,
    prob_1 DOUBLE NOT NULL COMMENT '购买概率',
    prediction_time TIMESTAMP NOT NULL COMMENT '预测时间',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_user_id (user_id),
    INDEX idx_prob (prob_1),
    INDEX idx_prediction_time (prediction_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='高概率购买用户（概率>0.7）';

-- 3. 行为统计表
DROP TABLE IF EXISTS behavior_statistics;
CREATE TABLE behavior_statistics (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    window_start TIMESTAMP NOT NULL COMMENT '窗口开始时间',
    window_end TIMESTAMP NOT NULL COMMENT '窗口结束时间',
    behavior_type VARCHAR(10) NOT NULL COMMENT '行为类型: pv, cart, fav, buy',
    count BIGINT NOT NULL COMMENT '行为数量',
    unique_users BIGINT NOT NULL COMMENT '唯一用户数',
    unique_items BIGINT NOT NULL COMMENT '唯一商品数',
    process_time TIMESTAMP NOT NULL COMMENT '处理时间',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY uk_window_behavior (window_start, window_end, behavior_type),
    INDEX idx_window_start (window_start),
    INDEX idx_behavior_type (behavior_type)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='用户行为窗口统计';

-- 查看表结构
SHOW TABLES;
DESCRIBE user_predictions;
DESCRIBE high_prob_users;
DESCRIBE behavior_statistics;

