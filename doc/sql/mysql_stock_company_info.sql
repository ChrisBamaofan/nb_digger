-- Tushare stock_company（上市公司基本信息/简介）→ MySQL 维表
-- 执行一次即可

CREATE TABLE IF NOT EXISTS stock_company_info (
  pid BIGINT NOT NULL AUTO_INCREMENT COMMENT '主键',
  stock_id VARCHAR(30) NOT NULL COMMENT '股票代码(无后缀)',
  com_name VARCHAR(200) DEFAULT NULL COMMENT '公司全称',
  com_id VARCHAR(64) DEFAULT NULL COMMENT '统一社会信用代码',
  exchange VARCHAR(16) DEFAULT NULL COMMENT '交易所 SSE/SZSE/BSE',
  chairman VARCHAR(64) DEFAULT NULL COMMENT '法人代表',
  manager VARCHAR(64) DEFAULT NULL COMMENT '总经理',
  secretary VARCHAR(64) DEFAULT NULL COMMENT '董秘',
  reg_capital DECIMAL(20, 4) DEFAULT NULL COMMENT '注册资本(万元)',
  setup_date DATE DEFAULT NULL COMMENT '注册日期',
  province VARCHAR(32) DEFAULT NULL COMMENT '省份',
  city VARCHAR(64) DEFAULT NULL COMMENT '城市',
  introduction TEXT COMMENT '公司介绍',
  website VARCHAR(255) DEFAULT NULL COMMENT '公司主页',
  email VARCHAR(255) DEFAULT NULL COMMENT '电子邮件',
  office VARCHAR(512) DEFAULT NULL COMMENT '办公地址',
  employees INT DEFAULT NULL COMMENT '员工人数',
  main_business TEXT COMMENT '主要业务及产品',
  business_scope TEXT COMMENT '经营范围',
  source VARCHAR(20) NOT NULL DEFAULT 'tushare' COMMENT '数据源',
  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (pid),
  UNIQUE KEY uk_company_stock (stock_id),
  KEY idx_company_exchange (exchange)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Tushare上市公司基本信息(含简介)';
