# TDEngine → Hive：利润表导入（样例期）

## 推荐路径（一期）

```text
TDEngine nb_stock.is_tsh_{股票代码}
    → Python 导出 CSV（本机）
    → 拷到 Hive/边缘节点
    → hdfs dfs -put 或 LOAD DATA LOCAL
    → ODS 表 → INSERT 生成 ADS
```

**不要一上来就上 DataX**；先把 `000001` 跑通对拍，再考虑批量调度。

## 前置

1. `config/config.yaml` 里 `tdengine.url` 能连上（当前示例 `http://192.168.45.168:6041`，库 `nb_stock`）
2. 子表存在：`is_tsh_000001`（超表 `income_statement_tushare`）
3. 本机 Python 能 `import taosrest`，且在 `nb_digger` 工程环境里跑脚本
4. 有一台能执行 `beeline` / `hive` 且能访问 HDFS 的机器（CDH 节点或跳板）

## 步骤

### 1. 本机从 TDEngine 导出

```powershell
cd D:\nb_workspace\nb_digger
python scripts/export_finance_to_hive/export_income.py --stocks 000001
```

默认输出：

`data/hive_export/dt=YYYY-MM-DD/ods_nb_fin_income_di.csv`

可选：只要合并报表

```powershell
python scripts/export_finance_to_hive/export_income.py --stocks 000001 --report-type 1
```

### 2. 在 Hive 建表

把 `hive_ddl.sql` 拷到集群，用 beeline 执行。

### 3. 装载 ODS

**有 LOCAL 权限时（简单）：**

```sql
LOAD DATA LOCAL INPATH '/tmp/ods_nb_fin_income_di.csv'
OVERWRITE INTO TABLE nb_agent_pilot.ods_nb_fin_income_di
PARTITION (dt='2026-09-15');
```

（先把 CSV 拷到执行 beeline 那台机器的 `/tmp/`。）

**或 put 到分区目录：**

```bash
hdfs dfs -mkdir -p /user/hive/warehouse/nb_agent_pilot.db/ods_nb_fin_income_di/dt=2026-09-15
hdfs dfs -put -f ods_nb_fin_income_di.csv /user/hive/warehouse/nb_agent_pilot.db/ods_nb_fin_income_di/dt=2026-09-15/
# 然后
ALTER TABLE nb_agent_pilot.ods_nb_fin_income_di ADD IF NOT EXISTS PARTITION (dt='2026-09-15');
```

> 仓库路径以集群 `hive.metastore.warehouse.dir` 为准，可用  
> `DESCRIBE FORMATTED nb_agent_pilot.ods_nb_fin_income_di` 看 Location。

### 4. ODS → ADS

编辑 `load_ads.sql` 里的日期后执行。若 `report_type` 不是 `'1'`，先查：

```sql
SELECT DISTINCT report_type FROM nb_agent_pilot.ods_nb_fin_income_di WHERE dt='2026-09-15';
```

### 5. 对拍

Hive：

```sql
SELECT end_date, n_income_attr_p, total_revenue
FROM nb_agent_pilot.ads_nb_fin_income_metrics
WHERE stock_id='000001' ORDER BY end_date DESC LIMIT 5;
```

对照 TDEngine / API：

```sql
-- taos
SELECT end_date, n_income_attr_p, total_revenue FROM is_tsh_000001 ORDER BY end_date DESC LIMIT 5;
```

或 `GET /finance/report/list?stockId=000001&type=is`。

归母净利润、营收应对得上（允许浮点极小差）。

## 备选：走 nb-stock-api

若 TD 直连不便，可改脚本调：

`GET http://localhost:8082/finance/report/list?stockId=000001&type=is`

再落同样 CSV 列。Hive 装载步骤不变。

## 规模化以后

多股票日批、断点续传 → DataX + sjzt2 调度；样例期不必上。
