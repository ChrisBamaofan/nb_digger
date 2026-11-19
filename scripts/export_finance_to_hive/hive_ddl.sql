-- 在 CDH Hive / Beeline 执行
-- 库与 ODS/ADS 表（利润表试点）

CREATE DATABASE IF NOT EXISTS nb_agent_pilot
COMMENT 'Agent可理解数据底座试点库-财务域';

CREATE TABLE IF NOT EXISTS nb_agent_pilot.ods_nb_fin_income_di (
  stock_id            STRING  COMMENT '股票代码',
  src_ts              STRING  COMMENT '源库时间戳',
  load_batch          STRING  COMMENT '导入批次号',
  end_date            STRING  COMMENT '报告期YYYYMMDD',
  ann_date            STRING  COMMENT '公告日',
  f_ann_date          STRING  COMMENT '实际公告日',
  report_type         STRING  COMMENT '报告类型1合并等',
  end_type            STRING  COMMENT '期间类型',
  ts_code             STRING  COMMENT 'TS代码',
  total_revenue       DOUBLE  COMMENT '营业总收入',
  revenue             DOUBLE  COMMENT '营业收入',
  oper_cost           DOUBLE  COMMENT '营业成本',
  operate_profit      DOUBLE  COMMENT '营业利润',
  total_profit        DOUBLE  COMMENT '利润总额',
  n_income            DOUBLE  COMMENT '净利润',
  n_income_attr_p     DOUBLE  COMMENT '归属于母公司所有者的净利润',
  basic_eps           DOUBLE  COMMENT '基本每股收益',
  diluted_eps         DOUBLE  COMMENT '稀释每股收益'
)
COMMENT 'ODS-A股利润表核心字段(Tushare)'
PARTITIONED BY (dt STRING COMMENT '导入日期YYYY-MM-DD')
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
TBLPROPERTIES ('skip.header.line.count'='1');

-- 若集群默认用 ORC/Parquet 更佳：可先 TEXT 装入，再 INSERT 到 PARQUET 表。
-- 下面 ADS 用 PARQUET（从 ODS INSERT 生成）。

CREATE TABLE IF NOT EXISTS nb_agent_pilot.ads_nb_fin_income_metrics (
  stock_id            STRING  COMMENT '股票代码',
  stock_name          STRING  COMMENT '股票简称可选',
  end_date            STRING  COMMENT '报告期YYYYMMDD',
  ann_date            STRING  COMMENT '公告日',
  report_type         STRING  COMMENT '报告类型',
  end_type            STRING  COMMENT '期间类型',
  total_revenue       DOUBLE  COMMENT '营业总收入_元',
  revenue             DOUBLE  COMMENT '营业收入_元',
  operate_profit      DOUBLE  COMMENT '营业利润_元',
  total_profit        DOUBLE  COMMENT '利润总额_元',
  n_income            DOUBLE  COMMENT '净利润_元',
  n_income_attr_p     DOUBLE  COMMENT '归母净利润_元',
  basic_eps           DOUBLE  COMMENT '基本每股收益',
  diluted_eps         DOUBLE  COMMENT '稀释每股收益',
  value_basis         STRING  COMMENT '累计值cumulative默认',
  data_as_of          STRING  COMMENT '数据截止日期'
)
COMMENT 'ADS-A股利润表核心指标(Agent可读)'
PARTITIONED BY (y STRING COMMENT '报告期年YYYY')
STORED AS PARQUET;
