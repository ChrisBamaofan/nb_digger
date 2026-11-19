# -*- coding: utf-8 -*-
"""
容量边界自动摸测编排器。

对 user_ladder 每一档启动一次 Locust headless，读 CSV 统计，按 SLO 判定；
首次不合格则停止，输出「最大合格并发」与 JSON/Markdown 报告。

用法（先启动 nb-stock-api）:
  pip install locust pyyaml
  cd scripts/loadtest
  py -3 capacity_autofind.py
  py -3 capacity_autofind.py --config capacity_slo.yaml
"""
from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

try:
    import yaml
except ImportError:
    print("请先: pip install pyyaml", file=sys.stderr)
    sys.exit(1)

HERE = Path(__file__).resolve().parent


@dataclass
class StepResult:
    users: int
    rps: float
    fail_ratio: float
    median_ms: float
    p95_ms: float
    p99_ms: float
    grade: str  # excellent | pass | fail
    raw: Dict[str, Any]


def load_config(path: Path) -> dict:
    with path.open(encoding="utf-8") as f:
        return yaml.safe_load(f)


def grade_row(median: float, p95: float, fail_ratio: float, cfg: dict) -> str:
    slo = cfg["slo"]
    exc = cfg.get("slo_excellent") or {}
    if (
        fail_ratio > float(slo["max_fail_ratio"])
        or median > float(slo["max_median_ms"])
        or p95 > float(slo["max_p95_ms"])
    ):
        return "fail"
    if (
        fail_ratio <= float(exc.get("max_fail_ratio", 0))
        and median <= float(exc.get("max_median_ms", 0))
        and p95 <= float(exc.get("max_p95_ms", 0))
    ):
        return "excellent"
    return "pass"


def parse_aggregated_stats(stats_csv: Path) -> Optional[Dict[str, float]]:
    """Locust --csv 前缀会生成 prefix_stats.csv，取 Name=Aggregated 行。"""
    if not stats_csv.exists():
        return None
    with stats_csv.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            name = (row.get("Name") or row.get("name") or "").strip()
            if name == "Aggregated" or name.lower() == "aggregated":
                # Locust 字段名随版本略有差异
                def num(*keys, default=0.0):
                    for k in keys:
                        if k in row and row[k] not in (None, ""):
                            try:
                                return float(row[k])
                            except ValueError:
                                continue
                    return default

                requests = num("Request Count", "Requests", "# requests")
                fails = num("Failure Count", "Failures", "# failures")
                fail_ratio = (fails / requests) if requests > 0 else 0.0
                return {
                    "requests": requests,
                    "fails": fails,
                    "fail_ratio": fail_ratio,
                    "median_ms": num("Median Response Time", "Median"),
                    "p95_ms": num("95%", "95%ile"),
                    "p99_ms": num("99%", "99%ile"),
                    "avg_ms": num("Average Response Time", "Average"),
                    "rps": num("Requests/s", "Current RPS", "RPS"),
                }
    return None


def run_locust_step(cfg: dict, users: int, out_prefix: Path) -> StepResult:
    locustfile = HERE / cfg.get("locustfile", "locustfile.py")
    host = cfg["host"]
    user_class = cfg.get("user_class", "MixedUser")
    spawn = int(cfg.get("spawn_rate", 10))
    steady = int(cfg.get("steady_seconds", 180))
    warmup = int(cfg.get("warmup_after_spawn_seconds", 30))
    # 升满时间 ≈ users/spawn，再加上 warmup + steady
    ramp_sec = max(1, int((users + spawn - 1) / spawn))
    run_time_sec = ramp_sec + warmup + steady

    cmd = [
        sys.executable,
        "-m",
        "locust",
        "-f",
        str(locustfile),
        "--host",
        host,
        user_class,
        "--headless",
        "--users",
        str(users),
        "--spawn-rate",
        str(spawn),
        "--run-time",
        f"{run_time_sec}s",
        "--csv",
        str(out_prefix),
        "--only-summary",
    ]
    print(f"\n===== STEP users={users} run_time={run_time_sec}s =====")
    print(" ".join(cmd))
    proc = subprocess.run(cmd, cwd=str(HERE))
    if proc.returncode not in (0, 1):
        # Locust 在有失败时也可能非 0；仍尝试读 CSV
        print(f"warn: locust exit code={proc.returncode}")

    stats = parse_aggregated_stats(Path(str(out_prefix) + "_stats.csv"))
    if not stats:
        raise RuntimeError(f"无法解析 {out_prefix}_stats.csv，请检查 Locust 版本与 CSV 输出")

    g = grade_row(stats["median_ms"], stats["p95_ms"], stats["fail_ratio"], cfg)
    return StepResult(
        users=users,
        rps=stats["rps"],
        fail_ratio=stats["fail_ratio"],
        median_ms=stats["median_ms"],
        p95_ms=stats["p95_ms"],
        p99_ms=stats["p99_ms"],
        grade=g,
        raw=stats,
    )


def write_reports(results: List[StepResult], boundary: Optional[int], out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    payload = {
        "generated_at": ts,
        "boundary_max_pass_users": boundary,
        "steps": [asdict(r) for r in results],
    }
    json_path = out_dir / f"capacity_report_{ts}.json"
    json_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    lines = [
        f"# 容量摸界报告 {ts}",
        "",
        f"- **最大合格并发（边界）**: `{boundary}`" if boundary is not None else "- **最大合格并发**: 未找到（首档即不合格或未跑通）",
        "",
        "| Users | RPS | Fail% | Median | p95 | p99 | 等级 |",
        "|------:|----:|------:|-------:|----:|----:|------|",
    ]
    for r in results:
        lines.append(
            f"| {r.users} | {r.rps:.1f} | {r.fail_ratio*100:.2f}% | "
            f"{r.median_ms:.0f} | {r.p95_ms:.0f} | {r.p99_ms:.0f} | {r.grade} |"
        )
    lines.append("")
    lines.append("等级: `excellent` 优秀 / `pass` 合格 / `fail` 不合格（不合格即停止阶梯）。")
    md_path = out_dir / f"capacity_report_{ts}.md"
    md_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"\n报告已写入:\n  {json_path}\n  {md_path}")


def main() -> int:
    ap = argparse.ArgumentParser(description="自动阶梯压测，按 SLO 找最大合格并发")
    ap.add_argument("--config", default=str(HERE / "capacity_slo.yaml"))
    ap.add_argument("--out-dir", default=str(HERE / "reports"))
    args = ap.parse_args()

    cfg = load_config(Path(args.config))
    ladder: List[int] = list(cfg.get("user_ladder") or [100, 200])
    results: List[StepResult] = []
    boundary: Optional[int] = None
    run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    raw_dir = Path(args.out_dir) / "raw" / run_id
    raw_dir.mkdir(parents=True, exist_ok=True)

    for users in ladder:
        prefix = raw_dir / f"u{users}"
        try:
            step = run_locust_step(cfg, users, prefix)
        except Exception as e:
            print(f"ERROR users={users}: {e}", file=sys.stderr)
            break
        results.append(step)
        print(
            f">>> users={step.users} grade={step.grade} "
            f"rps={step.rps:.1f} median={step.median_ms:.0f} p95={step.p95_ms:.0f} "
            f"fail={step.fail_ratio*100:.2f}%"
        )
        if step.grade == "fail":
            print(f"首次不合格 @ {users}，停止阶梯。")
            break
        boundary = users
        time.sleep(2)

    write_reports(results, boundary, Path(args.out_dir))
    if boundary is None:
        print("结论: 无合格档位，请检查服务是否启动或放宽 capacity_slo.yaml")
        return 2
    print(f"\n结论: 当前配置下最大合格并发 ≈ {boundary} 用户（见报告）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
