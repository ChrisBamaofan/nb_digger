-- 行情权威：不复权日线 + 复权因子；周线(前复权)由 nb-stock-api 聚合写入同一张 bar 表
-- 在 MySQL 执行一次

CREATE TABLE IF NOT EXISTS stock_bar_raw (
  pid BIGINT NOT NULL AUTO_INCREMENT COMMENT '主键',
  stock_id VARCHAR(30) NOT NULL COMMENT '股票代码',
  trade_date DATETIME NOT NULL COMMENT '交易日期',
  scope_type VARCHAR(10) NOT NULL DEFAULT 'day' COMMENT 'day=日线权威; week=前复权周线(聚合)',
  price_type VARCHAR(10) NOT NULL DEFAULT 'raw' COMMENT 'raw=不复权; qfq=前复权',
  amount BIGINT NOT NULL DEFAULT 0 COMMENT '成交额',
  volume BIGINT NOT NULL DEFAULT 0 COMMENT '成交量',
  start_price DECIMAL(15, 6) NOT NULL DEFAULT 0 COMMENT '开盘价',
  end_price DECIMAL(15, 6) NOT NULL DEFAULT 0 COMMENT '收盘价',
  high_price DECIMAL(15, 6) NOT NULL DEFAULT 0 COMMENT '最高价',
  low_price DECIMAL(15, 6) NOT NULL DEFAULT 0 COMMENT '最低价',
  change_price DECIMAL(15, 6) NOT NULL DEFAULT 0 COMMENT '涨跌额',
  change_percent DECIMAL(15, 6) NOT NULL DEFAULT 0 COMMENT '涨跌幅%',
  turnover_ratio DECIMAL(15, 6) NOT NULL DEFAULT 0 COMMENT '换手率',
  create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
  create_user VARCHAR(100) NOT NULL DEFAULT 'system' COMMENT '创建人',
  PRIMARY KEY (pid),
  UNIQUE KEY uk_bar (stock_id, scope_type, trade_date),
  KEY idx_bar_scope_date (scope_type, trade_date),
  KEY idx_bar_stock_scope (stock_id, scope_type)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='行情K线: day=不复权权威; week=前复权聚合';

CREATE TABLE IF NOT EXISTS stock_adj_factor (
  pid BIGINT NOT NULL AUTO_INCREMENT COMMENT '主键',
  stock_id VARCHAR(30) NOT NULL COMMENT '股票代码',
  trade_date DATE NOT NULL COMMENT '交易日期',
  adj_factor DECIMAL(20, 10) NOT NULL COMMENT 'Tushare累计复权因子',
  source VARCHAR(20) NOT NULL DEFAULT 'tushare' COMMENT '数据来源',
  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP COMMENT '更新时间',
  PRIMARY KEY (pid),
  UNIQUE KEY uk_af (stock_id, trade_date),
  KEY idx_af_date (trade_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='复权因子(日频)';
