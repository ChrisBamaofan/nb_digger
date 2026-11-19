"""
收盘后日更作业（Windows / 任意环境可直接跑）:
  1) dig_day_raw 增量 + dig_adj_factor 增量
  2) 调用 nb-stock-api 聚合 week / month / quarter / year（增量）
  3) 抽样对拍，写出对比结果表 CSV

用法:
  py -3 daily_after_close.py
  py -3 daily_after_close.py --config config.json
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List
from urllib.error import HTTPError, URLError
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parent
DEFAULT_CONFIG = ROOT / "config.json"
REPORT_DIR = ROOT / "reports"


def _load_config(path: Path) -> dict:
    with open(path, "r", encoding="utf-8") as f:
        cfg = json.load(f)
    # digger src: 默认仓库 src
    if not cfg.get("digger_src"):
        cfg["digger_src"] = str(ROOT.parents[1] / "src")
    return cfg


def _http_get(url: str, timeout: int) -> dict:
    with urlopen(url, timeout=timeout) as resp:
        body = resp.read().decode("utf-8", errors="replace")
    try:
        return json.loads(body)
    except json.JSONDecodeError:
        return {"raw": body}


def step_dig(cfg: dict) -> Dict[str, Any]:
    src = cfg["digger_src"]
    if src not in sys.path:
        sys.path.insert(0, src)
    os.chdir(src)

    from dig_bar_raw import dig_day_raw
    from dig_adj_factor import dig_adj_factor

    t0 = time.time()
    dig_day_raw(full=False)
    dig_adj_factor(full=False)
    return {"ok": True, "elapsed_sec": round(time.time() - t0, 1)}


def step_aggregate(cfg: dict) -> List[dict]:
    base = cfg["api_base"].rstrip("/")
    timeout = int(cfg.get("aggregate_timeout_sec", 7200))
    jobs = [
        ("week", f"{base}/market-bar/aggregate-week?fullHistory=false"),
        ("month", f"{base}/market-bar/aggregate-period?scope=month&fullHistory=false"),
        ("quarter", f"{base}/market-bar/aggregate-period?scope=quarter&fullHistory=false"),
        ("year", f"{base}/market-bar/aggregate-period?scope=year&fullHistory=false"),
    ]
    out = []
    for name, url in jobs:
        row = {"scope": name, "url": url, "ok": False, "message": "", "elapsed_sec": 0}
        t0 = time.time()
        try:
            data = _http_get(url, timeout=timeout)
            row["ok"] = True
            row["message"] = json.dumps(data, ensure_ascii=False)[:500]
        except (HTTPError, URLError, TimeoutError, OSError) as e:
            row["message"] = str(e)
        row["elapsed_sec"] = round(time.time() - t0, 1)
        out.append(row)
        print(f"[aggregate:{name}] ok={row['ok']} {row['elapsed_sec']}s {row['message'][:120]}")
    return out


def step_compare(cfg: dict) -> List[dict]:
    """抽样：Python 按 raw+因子聚周 vs stock_bar_raw(week) / final(week)"""
    src = cfg["digger_src"]
    if src not in sys.path:
        sys.path.insert(0, src)

    from check_week_vs_final import compare_week_with_final

    thr = float(cfg.get("price_threshold", 0.01))
    rows = []
    for sid in cfg.get("sample_stock_ids") or ["000001"]:
        try:
            r = compare_week_with_final(
                stock_id=sid,
                price_threshold=thr,
                dump_all_diffs=False,
            ) or {}
            rows.append({
                "stock_id": sid,
                "aligned": r.get("aligned"),
                "ok_vs_final": r.get("ok"),
                "diff_vs_final": r.get("diff"),
                "only_agg_weeks": r.get("only_agg_weeks"),
                "only_final_weeks": r.get("only_final_weeks"),
                "status": "PASS" if (r.get("diff") or 0) == 0 else "DIFF",
                "error": "",
            })
        except Exception as e:
            rows.append({
                "stock_id": sid,
                "aligned": "",
                "ok_vs_final": "",
                "diff_vs_final": "",
                "only_agg_weeks": "",
                "only_final_weeks": "",
                "status": "ERROR",
                "error": str(e),
            })
            traceback.print_exc()
    return rows


def _write_report(agg_rows: List[dict], cmp_rows: List[dict], dig_info: dict) -> Path:
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    path = REPORT_DIR / f"daily_job_report_{stamp}.csv"

    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["section", "key", "value"])
        w.writerow(["meta", "run_at", datetime.now().isoformat(timespec="seconds")])
        w.writerow(["dig", "ok", dig_info.get("ok")])
        w.writerow(["dig", "elapsed_sec", dig_info.get("elapsed_sec")])
        w.writerow([])
        w.writerow(["aggregate", "scope", "ok", "elapsed_sec", "message"])
        for r in agg_rows:
            w.writerow(["aggregate", r["scope"], r["ok"], r["elapsed_sec"], r["message"]])
        w.writerow([])
        w.writerow([
            "compare", "stock_id", "status", "aligned", "ok_vs_final",
            "diff_vs_final", "only_agg", "only_final", "error",
        ])
        for r in cmp_rows:
            w.writerow([
                "compare", r["stock_id"], r["status"], r.get("aligned"),
                r.get("ok_vs_final"), r.get("diff_vs_final"),
                r.get("only_agg_weeks"), r.get("only_final_weeks"), r.get("error"),
            ])
    return path


def main():
    ap = argparse.ArgumentParser(description="收盘后日更：增量 dig → 聚合 → 抽样对拍")
    ap.add_argument("--config", default=str(DEFAULT_CONFIG))
    ap.add_argument("--skip-dig", action="store_true")
    ap.add_argument("--skip-aggregate", action="store_true")
    ap.add_argument("--skip-compare", action="store_true")
    args = ap.parse_args()

    cfg = _load_config(Path(args.config))
    print("=== daily_after_close ===")
    print("config:", json.dumps({
        k: cfg[k] for k in ("api_base", "digger_src", "sample_stock_ids")
    }, ensure_ascii=False))

    dig_info: Dict[str, Any] = {"ok": None, "elapsed_sec": 0, "skipped": False}
    if args.skip_dig or cfg.get("skip_dig"):
        dig_info["skipped"] = True
        print("[dig] skipped")
    else:
        print("[dig] start incremental day + adj_factor ...")
        dig_info = step_dig(cfg)
        print(f"[dig] done {dig_info}")

    agg_rows: List[dict] = []
    if args.skip_aggregate or cfg.get("skip_aggregate"):
        print("[aggregate] skipped")
    else:
        print("[aggregate] calling nb-stock-api ...")
        print("  请确认 nb-stock-api 已在", cfg["api_base"], "启动")
        agg_rows = step_aggregate(cfg)

    cmp_rows: List[dict] = []
    if args.skip_compare or cfg.get("skip_compare"):
        print("[compare] skipped")
    else:
        print("[compare] sample stocks ...")
        cmp_rows = step_compare(cfg)
        for r in cmp_rows:
            print(f"  {r['stock_id']}: {r['status']} diff={r.get('diff_vs_final')}")

    report = _write_report(agg_rows, cmp_rows, dig_info)
    print("=== report ===", report)


if __name__ == "__main__":
    main()
