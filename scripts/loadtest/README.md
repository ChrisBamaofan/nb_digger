# 行情 C 端承压测试（开源方案）

完整说明（定位、组件、协作、启动步骤）：见 **[量化系统压测平台说明.md](./量化系统压测平台说明.md)**。  
容量摸界自动化设计与一键脚本：见 **[容量摸界自动化设计方案.md](./容量摸界自动化设计方案.md)**、`capacity_autofind.py`。

## 推荐工具

| 工具 | 用途 | 安装 |
|------|------|------|
| **[Locust](https://locust.io/)**（推荐） | HTTP 压测、场景脚本、Web UI 调并发 | `pip install locust` |
| [k6](https://k6.io/) | 轻量、CI 友好、阈值模型清晰 | 见官网安装包 |
| [Apache JMeter](https://jmeter.apache.org/) | 偏 GUI、报表多 | 可选 |

本目录以 **Locust** 为准，场景对准 `nb-stock-api` 的 C 端读接口（主要是 `/stock/kline`）。

## 测什么（场景矩阵）

| 场景 | 含义 | Locust 标签 / 用法 | 关注指标 |
|------|------|-------------------|----------|
| A 热点单票 | 同一票反复查（模拟 Redis/本地缓存命中后仍打 API） | `HotStockUser` | p95 延迟、错误率 |
| B 冷启动扫票 | 随机多票、多周期（缓存未命中、打 MySQL） | `ColdScanUser` | DB CPU、连接数、p95 |
| C 混合读写比 | 80% 热 + 20% 冷（更接近真实） | `MixedUser`（默认） | 整体吞吐、稳定性 |
| D 阶梯加压 | 并发从 10→50→100→200 阶梯升 | Web UI 调用户数，或 `--users`/`--spawn-rate` | 拐点（延迟陡升/错误出现） |
| E 长稳 | 中等并发跑 30～60 分钟 | `--run-time 30m` | 内存泄漏、连接泄漏 |

**不要**把全市场 `aggregate-*` 当 C 端压测目标；那是批任务，应单独测。

## 快速开始

```powershell
# 1) 启动 nb-stock-api（例如 8082）
# 2) 安装
pip install locust

# 3) 进入目录
cd D:\nb_workspace\nb_digger\scripts\loadtest

# 4) Web UI 模式（浏览器打开 http://localhost:8089）
locust -f locustfile.py --host http://127.0.0.1:8082

# 5) 无头模式示例：混合场景，50 用户，每秒起 5 个，跑 5 分钟
locust -f locustfile.py --host http://127.0.0.1:8082 MixedUser --users 50 --spawn-rate 5 --run-time 5m --headless
```

环境变量（可选）：

| 变量 | 默认 | 说明 |
|------|------|------|
| `LOADTEST_STOCKS` | `000001,600000,600519,...` | 逗号分隔股票池 |
| `LOADTEST_SCOPES` | `day,week,month` | 周期 |
| `LOADTEST_LIMIT` | `120` | kline limit |

## 建议判定标准（可按业务改）

- 错误率 &lt; 1%
- `/stock/kline` p95 &lt; 300ms（热点）、&lt; 800ms（冷扫，视机器而定）
- MySQL 连接未打满；API 机器 CPU 长时间 &lt; 80%
- 阶梯加压时找到「可接受的最大并发」，记为容量基线

## 观察侧（压测时一起看）

- API：日志里 `[kline mysql] ... total=xxms`
- MySQL：`SHOW PROCESSLIST`、连接数、慢查询
- 若已上 Redis：命中率、淘汰

## 与后续架构的关系

- 当前：压 **MySQL 直出 / 将来 Redis 前置** 的 C 端 API  
- 上 Redis 后再跑同一套 Locust，对比 p95，即可量化缓存收益  
- Hive/Iceberg/Spark **不参与** C 端压测；离线另做批作业时长评估即可
