# 收盘后日更作业（Windows 11）

## 做什么

1. **增量**拉取日线 raw + 复权因子（`dig_day_raw` / `dig_adj_factor`）  
2. 调 nb-stock-api **增量聚合** week / month / quarter / year  
3. 抽样对拍，写出 `reports/daily_job_report_*.csv`

## 前置

1. MySQL 可连（`config/db_config.yaml`）  
2. **nb-stock-api 已启动**（默认 `http://127.0.0.1:8082`）  
3. 本机有 `py -3` 或仓库 `.venv\Scripts\python.exe`

可改 `config.json` 里的 `api_base`、`sample_stock_ids`。

## 手动跑一次

```powershell
cd D:\nb_workspace\nb_digger\scripts\daily_market_job
.\run_daily.ps1
```

或：

```powershell
py -3 daily_after_close.py --config config.json
```

跳过某步：

```powershell
py -3 daily_after_close.py --skip-dig
py -3 daily_after_close.py --skip-aggregate
py -3 daily_after_close.py --skip-compare
```

## 挂到「任务计划程序」（推荐）

1. 打开「任务计划程序」→ 创建基本任务  
2. 触发器：每个交易日（或每天）**15:30**（或 16:00，避开收盘拥堵）  
3. 操作：启动程序  

| 项 | 值 |
|----|-----|
| 程序 | `powershell.exe` |
| 参数 | `-NoProfile -ExecutionPolicy Bypass -File "D:\nb_workspace\nb_digger\scripts\daily_market_job\run_daily.ps1"` |
| 起始于 | `D:\nb_workspace\nb_digger\scripts\daily_market_job` |

4. 勾选「不管用户是否登录都要运行」时，需保证 nb-stock-api 也是开机/服务常驻。

也可管理员 PowerShell：

```powershell
$action = New-ScheduledTaskAction -Execute "powershell.exe" `
  -Argument '-NoProfile -ExecutionPolicy Bypass -File "D:\nb_workspace\nb_digger\scripts\daily_market_job\run_daily.ps1"' `
  -WorkingDirectory "D:\nb_workspace\nb_digger\scripts\daily_market_job"
$trigger = New-ScheduledTaskTrigger -Daily -At "15:35"
Register-ScheduledTask -TaskName "nb_digger_daily_after_close" -Action $action -Trigger $trigger
```

## 报告字段

`reports/daily_job_report_*.csv`：

- `dig`：是否成功、耗时  
- `aggregate`：各 scope 的 HTTP 结果  
- `compare`：抽样票 vs `stock_per_day_final(week)` 的 aligned / diff / PASS|DIFF|ERROR  

## 其它重复作业方案（对比）

| 方案 | 适合 | 说明 |
|------|------|------|
| **Windows 任务计划程序 + 本脚本** | 你现在这台 Win11 本机日更 | 最简单、零额外依赖，推荐先用这个 |
| **WSL cron / Linux cron** | 服务器常驻 | 同脚本改 shebang 即可 |
| **Jenkins / Airflow / Prefect** | 多任务依赖、重试、告警 | 团队化运维时再上 |
| **n8n / 其它工作流** | 要可视化编排、通知到企微/飞书 | HTTP 调本脚本或 API |
| **Cursor Automations / 定时 Agent** | Agent 做排查、写报告、改代码 | **不适合**替代稳定的 dig+聚合批处理；适合「失败后让 Agent 看日志」 |
| **「Grok Bot」类聊天机器人定时** | 对话提醒 | 不是行情作业执行器；可当通知通道 |

结论：日更作业用 **任务计划程序跑本脚本**；Agent/Bot 只适合辅助告警或异常分析，不要当核心调度。
