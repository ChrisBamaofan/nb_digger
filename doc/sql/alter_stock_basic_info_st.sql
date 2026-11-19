-- 股票列表同步：ST 标记（执行一次；若列已存在会报错，可忽略）
ALTER TABLE stock_basic_info
  ADD COLUMN is_st TINYINT(1) NOT NULL DEFAULT 0 COMMENT '是否ST/*ST等风险警示' AFTER is_new;

ALTER TABLE stock_basic_info
  ADD COLUMN st_type VARCHAR(32) NULL DEFAULT NULL COMMENT 'ST类型（如ST/*ST）' AFTER is_st;
