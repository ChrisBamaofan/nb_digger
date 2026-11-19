-- 用法：把 ${batch_date} 换成导出时的 dt，例如 2026-09-15
-- 1) 若用外部 put 到分区目录，先修复分区；或用 LOAD DATA

-- 方式 A：LOAD DATA（文件已在本地/网关机，且表为 TEXTFILE）
-- LOAD DATA LOCAL INPATH '/tmp/ods_nb_fin_income_di.csv'
-- OVERWRITE INTO TABLE nb_agent_pilot.ods_nb_fin_income_di
-- PARTITION (dt='2026-09-15');

-- 方式 B：文件已 put 到表分区目录后
-- MSCK REPAIR TABLE nb_agent_pilot.ods_nb_fin_income_di;
-- 或：
-- ALTER TABLE nb_agent_pilot.ods_nb_fin_income_di ADD IF NOT EXISTS PARTITION (dt='2026-09-15');

-- ODS → ADS
-- 先诊断再插入（把 dt 换成 SHOW PARTITIONS 看到的真实值）:
--   SELECT COUNT(*), COUNT(end_date), COLLECT_SET(report_type)
--   FROM nb_agent_pilot.ods_nb_fin_income_di WHERE dt='2026-09-15';
--   SELECT stock_id, end_date, report_type FROM ... WHERE dt='...' LIMIT 20;
-- 若 Loaded 0 partitions / y=null：要么无行，要么 end_date 为空。

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;

INSERT OVERWRITE TABLE nb_agent_pilot.ads_nb_fin_income_metrics PARTITION (y)
SELECT
  stock_id,
  CAST(NULL AS STRING) AS stock_name,
  end_date,
  ann_date,
  report_type,
  end_type,
  total_revenue,
  revenue,
  operate_profit,
  total_profit,
  n_income,
  n_income_attr_p,
  basic_eps,
  diluted_eps,
  'cumulative' AS value_basis,
  current_date() AS data_as_of,
  substr(end_date, 1, 4) AS y
FROM nb_agent_pilot.ods_nb_fin_income_di
WHERE dt = '2026-09-15'
  AND end_date IS NOT NULL
  AND length(trim(end_date)) >= 4;
  -- 确认 ODS 里 report_type 实际值后再打开下一行，避免滤成 0 行
  -- AND report_type = '1';

-- 成功应看到 Loaded N partitions (N>=1)，再验数:
-- SELECT COUNT(*) FROM nb_agent_pilot.ads_nb_fin_income_metrics;
-- SHOW PARTITIONS nb_agent_pilot.ads_nb_fin_income_metrics;
