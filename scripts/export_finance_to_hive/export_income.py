"""
从 TDEngine 导出利润表核心列 → CSV，供 Hive LOAD。

用法（在 nb_digger 根目录）:
  python scripts/export_finance_to_hive/export_income.py --stocks 000001
  python scripts/export_finance_to_hive/export_income.py --stocks 000001,600000 --out data/hive_export

依赖: 项目已有 taosrest + config/config.yaml 中的 tdengine 段。
"""
from __future__ import annotations

import argparse
import csv
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from database.tdengine_connector import tdengine  # noqa: E402

# 与 Hive ODS/ADS 对齐的核心列（超表 income_statement_tushare）
# 列名与 TDEngine 超表 income_statement_tushare 一致（营业利润是 operate_profit，不是 oper_profit）
CORE_COLS = [
    "end_date",
    "ann_date",
    "f_ann_date",
    "report_type",
    "end_type",
    "ts_code",
    "total_revenue",
    "revenue",
    "oper_cost",
    "operate_profit",
    "total_profit",
    "n_income",
    "n_income_attr_p",
    "basic_eps",
    "diluted_eps",
]


def _cell(v):
    if v is None:
        return ""
    if hasattr(v, "isoformat"):
        return v.isoformat(sep=" ", timespec="seconds")
    return str(v)


def fetch_stock(stock_id: str) -> list[dict]:
    """查子表 is_tsh_{stock_id}；失败再试超表过滤。"""
    table = f"is_tsh_{stock_id}"
    cols_sql = ", ".join(["ts"] + CORE_COLS)
    sqls = [
        f"SELECT {cols_sql} FROM {table}",
        (
            f"SELECT {cols_sql} FROM income_statement_tushare "
            f"WHERE tbname = '{table}'"
        ),
    ]
    last_err = None
    for sql in sqls:
        try:
            result = tdengine.conn.query(sql)
            rows = []
            for row in result:
                # taosrest: row 可能是 list/tuple
                values = list(row) if not isinstance(row, dict) else [row.get(c) for c in ["ts"] + CORE_COLS]
                item = {"stock_id": stock_id, "src_ts": _cell(values[0])}
                for i, name in enumerate(CORE_COLS, start=1):
                    item[name] = _cell(values[i]) if i < len(values) else ""
                rows.append(item)
            return rows
        except Exception as e:
            last_err = e
            continue
    raise RuntimeError(f"{stock_id} 查询失败: {last_err}")


def main():
    parser = argparse.ArgumentParser(description="Export TDEngine income statement to CSV for Hive")
    parser.add_argument("--stocks", default="000001", help="逗号分隔股票代码，如 000001,600000")
    parser.add_argument(
        "--out",
        default=str(ROOT / "data" / "hive_export"),
        help="输出目录",
    )
    parser.add_argument(
        "--batch-date",
        default=date.today().isoformat(),
        help="Hive 分区 dt，默认今天 YYYY-MM-DD",
    )
    parser.add_argument(
        "--report-type",
        default="",
        help="若填写则只保留该 report_type（常见合并=1）；空=全量",
    )
    args = parser.parse_args()

    stocks = [s.strip() for s in args.stocks.split(",") if s.strip()]
    out_dir = Path(args.out) / f"dt={args.batch_date}"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / "ods_nb_fin_income_di.csv"

    fieldnames = ["stock_id", "src_ts", "load_batch"] + CORE_COLS
    all_rows: list[dict] = []
    for sid in stocks:
        part = fetch_stock(sid)
        if args.report_type:
            part = [r for r in part if str(r.get("report_type", "")) == args.report_type]
        for r in part:
            r["load_batch"] = args.batch_date
        all_rows.extend(part)
        print(f"[ok] {sid}: {len(part)} rows")

    with out_file.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(all_rows)

    print(f"[done] wrote {len(all_rows)} rows -> {out_file}")
    print("Next:")
    print(f"  1) 把文件拷到能访问 HDFS 的机器")
    print(f"  2) hdfs dfs -mkdir -p /user/hive/warehouse/nb_agent_pilot.db/ods_nb_fin_income_di/dt={args.batch_date}")
    print(f"  3) hdfs dfs -put -f {out_file.name} /user/.../dt={args.batch_date}/")
    print(f"  4) 在 Hive 执行 hive_ddl.sql 与 load_ads.sql（见同目录）")


if __name__ == "__main__":
    main()
