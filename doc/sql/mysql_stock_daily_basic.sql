-- Tushare daily_basic（每日指标：PE/PB/股息率等）→ MySQL
-- 执行一次即可

CREATE TABLE IF NOT EXISTS stock_daily_basic (
  pid BIGINT NOT NULL AUTO_INCREMENT COMMENT '主键',
  stock_id VARCHAR(30) NOT NULL COMMENT '股票代码(无后缀)',
  trade_date DATE NOT NULL COMMENT '交易日期',
  close_price DECIMAL(16, 4) DEFAULT NULL COMMENT '当日收盘价',
  turnover_rate DECIMAL(16, 6) DEFAULT NULL COMMENT '换手率%',
  turnover_rate_f DECIMAL(16, 6) DEFAULT NULL COMMENT '换手率(自由流通股)%',
  volume_ratio DECIMAL(16, 6) DEFAULT NULL COMMENT '量比',
  pe DECIMAL(20, 6) DEFAULT NULL COMMENT '市盈率(总市值/净利润)',
  pe_ttm DECIMAL(20, 6) DEFAULT NULL COMMENT '市盈率TTM',
  pb DECIMAL(20, 6) DEFAULT NULL COMMENT '市净率',
  ps DECIMAL(20, 6) DEFAULT NULL COMMENT '市销率',
  ps_ttm DECIMAL(20, 6) DEFAULT NULL COMMENT '市销率TTM',
  dv_ratio DECIMAL(20, 6) DEFAULT NULL COMMENT '股息率% (去年同期分红)',
  dv_ttm DECIMAL(20, 6) DEFAULT NULL COMMENT '股息率TTM%',
  total_share DECIMAL(20, 4) DEFAULT NULL COMMENT '总股本(万股)',
  float_share DECIMAL(20, 4) DEFAULT NULL COMMENT '流通股本(万股)',
  free_share DECIMAL(20, 4) DEFAULT NULL COMMENT '自由流通股本(万股)',
  total_mv DECIMAL(20, 4) DEFAULT NULL COMMENT '总市值(万元)',
  circ_mv DECIMAL(20, 4) DEFAULT NULL COMMENT '流通市值(万元)',
  limit_status TINYINT DEFAULT NULL COMMENT '涨跌停:0否1涨停-1跌停',
  source VARCHAR(20) NOT NULL DEFAULT 'tushare' COMMENT '数据源',
  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (pid),
  UNIQUE KEY uk_daily_basic (stock_id, trade_date),
  KEY idx_db_date (trade_date),
  KEY idx_db_dv (trade_date, dv_ttm)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Tushare每日指标(含股息率/估值)';
